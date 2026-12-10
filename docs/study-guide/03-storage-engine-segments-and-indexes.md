# 第 3 章：存储引擎——段文件、统一稀疏索引与崩溃恢复

## 3.1 背景：为什么消息流存储需要四层逻辑模型与只追加段文件？

在持久化消息系统中，核心矛盾在于“既要支持每秒百万级的顺序写入，又要支持按位点（Offset）或时间戳（Timestamp）的快速随机回溯，同时还要能低成本清理过期数据”。

传统关系型数据库采用 B+ 树原地更新，会导致严重的随机写放大和垃圾回收开销。现代流式存储引擎普遍采用 **Append-Only Log（只追加日志）+ 分段滚动（Segmented Log）** 模型。Apache Iggy 在此基础上引入了比 Kafka 多一层的逻辑隔离模型：**Stream -> Topic -> Partition -> Segment**。

- **Stream（流）**：最高层级的业务/租户命名空间（例如 `orders`、`telemetry`），便于权限隔离与多租户管理。
- **Topic（主题）**：隶属于某个 Stream，定义保留策略（`IggyExpiry`）、压缩算法与分区数量。
- **Partition（分区）**：物理有序与并行扩展的最小单位。一个分区的全部读写由所属的分片（Shard）单核独占执行，消息在分区内获得严格单调递增的 64 位 `offset`。
- **Segment（段）**：每个分区在磁盘上被切分为若干个固定上限大小（如 1 GiB）的段文件。当前正在写入的称为活跃段（`sealed = false`）；写满后封存（`sealed = true`）并滚动创建新段。数据过期清理或分层存储卸载，均以整个封存段为单位直接删除或上传，完全避免文件内部空洞整理。

更进一步，Iggy 在 `Segment` 模型中原生融入了**分层存储（Tiered Storage）**状态机：`SegmentLocation` 清晰区分了 `Local`（仅本地 `.log`）、`Uploaded`（本地与对象存储双存）和 `Remote`（本地 `.log` 已驱逐，仅存于 S3/GCS 对象存储）。无论字节在本地还是云端，该段始终保留在分区的段列表中，使得偏移量与时间戳路由逻辑完全统一。

## 3.2 磁盘文件布局：为什么 Iggy 用一个 24 字节 `.index` 替代 Kafka 的 `.index` + `.timeindex`？

熟悉 Kafka 的读者都知道，Kafka 为每个段维护三个主要文件：`.log`（消息数据）、`.index`（offset -> position 稀疏索引，8 字节/项）和 `.timeindex`（timestamp -> offset 稀疏索引，12 字节/项）。查找时间戳时，Kafka 需要先查 `.timeindex` 得到 offset，再查 `.index` 得到文件物理位置。

Apache Iggy 做了一个非常简洁的合并优化（见 `core/partitions/src/iggy_index.rs` 与 `segment_recovery.rs`）：每个段仅维护两个核心数据文件：

1. **`.log` 文件**：连续存放已提交的消息批次字节流。
2. **`.index` 文件**：统一的 **24 字节定长稀疏索引**，每条记录直接打包了三个小端序 `u64` 字段：`offset`（8B）+ `timestamp`（8B）+ `position`（8B）。

| 对比项 | Apache Iggy 统一稀疏索引 | Apache Kafka 双索引文件 |
| :--- | :--- | :--- |
| 索引文件数（每段） | 1 个（`.index`） | 2 个（`.index` + `.timeindex`） |
| 单条索引大小（字节） | 24 字节（3 个绝对 `u64`） | 8 字节 + 12 字节 = 20 字节（相对值） |
| 按 Offset 查找路径 | 一次二分查找直接得 `.log` 物理 `position` | 一次二分查找得 `position` |
| 按 Timestamp 查找路径 | 一次二分查找直接得 `.log` 物理 `position` | 先查 `.timeindex` 得 offset，再查 `.index` |
| 索引写入粒度 | 每次批量刷盘写 1 条（重建时按 64 KiB 步长） | 默认每 4 KiB 写 1 条 |
| 文件描述符消耗 | 减半，显著降低大分区数下的 FD 压力 | 每段多占 1 个 FD |

写入磁盘时，Iggy 的数据落盘流程严格保证**数据与索引的一致性**：

```text
已提交批次 Vec<Frozen<4096>>
  │
  ├── 1. MessagesWriter::save_frozen_batches_at()
  │      └── 通过 compio io_uring write_vectored_at 分块写入 .log 指定 position
  │          （此时暂不前移 messages_size_bytes 游标！）
  ├── 2. IggyIndexWriter 写入对应的 24 字节稀疏索引项到 .index
  │      （记录本批的 offset、timestamp 与 batch 起始 position）
  └── 3. 两半部均落盘成功后，调用 MessagesWriter::advance(bytes)
         └── 原子递增游标（Ordering::Release），对外暴露新持久化的边界
```

---

## 3.3 核心源码导读

### 3.3.1 段元数据与分层存储状态：`Segment`

在 `core/partitions/src/segment.rs` 中，可以看到 `Segment` 结构体非常克制，清晰表达了段的封存状态、分层位置、时间范围与大小上限：

代码位置：`core/partitions/src/segment.rs:22-49`

```rust
/// 标识一个段的字节当前存放在哪里（支持本地与对象存储分层）
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentLocation {
    /// 仅存于本地 .log 文件
    #[default]
    Local,
    /// 本地 .log 与远端对象存储均有一份
    Uploaded,
    /// 仅存于远端对象存储：本地 .log 已清理，由 segment chain 标记占位
    Remote,
}

#[derive(Default, Debug, Clone)]
pub struct Segment {
    pub sealed: bool,               // 是否已写满封存（封存后只读，允许过期删除或上传）
    pub location: SegmentLocation,  // 无论字节在本地还是云端，均留在段列表中统一寻址
    pub start_timestamp: u64,
    pub end_timestamp: u64,
    pub max_timestamp: u64,         // 段内最大时间戳，用于精确判断整段是否过期
    pub current_position: u64,      // .log 文件当前写入字节偏移
    pub start_offset: u64,          // 本段起始消息 offset（也是段文件名来源）
    pub end_offset: u64,
    pub size: IggyByteSize,
    pub max_size: IggyByteSize,
}
```

注意 `Segment::is_expired`（`segment.rs:92-101`）里一个很细心的防御性边界处理：如果一个段在未写入任何索引前就被封存导致 `max_timestamp == 0`，函数会直接返回 `false`，避免 `0 + duration <= now` 永远成立而误删段文件。

### 3.3.2 24 字节统一稀疏索引与二分查找：`IggyIndex` 与 `IggyIndexCache`

打开 `core/partitions/src/iggy_index.rs`，可以看到磁盘上的 24 字节索引项以及内存中的稀疏索引缓存实现。无论是按位点查还是按时间戳查，都只需要对有序 `Vec<IggyIndex>` 做一次 `O(log N)` 的 `binary_search_by_key`：

代码位置：`core/partitions/src/iggy_index.rs:18-31` & `90-120`

```rust
pub const IGGY_INDEX_SIZE: usize = std::mem::size_of::<u64>() * 3; // 24 字节

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct IggyIndex {
    pub offset: u64,
    pub timestamp: u64,
    pub position: u64, // 对应批次在 .log 文件中的起始字节偏移
}

impl IggyIndexCache {
    /// 返回 <= target offset 的最大索引项；若所有缓存项都大于目标 offset，返回 None。
    /// 调用方收到 None 时会回退到段起始位置（position = 0）开始扫描，防止漏读启动前已持久化的消息。
    #[must_use]
    pub fn offset_lower_bound(&self, offset: u64) -> Option<&IggyIndex> {
        match self
            .entries
            .binary_search_by_key(&offset, |entry| entry.offset)
        {
            Ok(idx) => self.entries.get(idx),      // 精确命中
            Err(0) => None,                        // 目标比第一条缓存项还小
            Err(idx) => self.entries.get(idx - 1), // 取前驱作为下界起点
        }
    }

    /// 按时间戳做同样的下界二分查找
    #[must_use]
    pub fn timestamp_lower_bound(&self, timestamp: u64) -> Option<&IggyIndex> {
        match self
            .entries
            .binary_search_by_key(&timestamp, |entry| entry.timestamp)
        {
            Ok(idx) => self.entries.get(idx),
            Err(0) => None,
            Err(idx) => self.entries.get(idx - 1),
        }
    }
}
```

### 3.3.3 基于 `compio` 的预分配与两阶段游标提交：`MessagesWriter`

`core/partitions/src/messages_writer.rs` 负责把 `Frozen<ALIGN>` 批次真正写入 `.log` 文件。阅读这段源码时，注意三个生产级存储工程细节：
1. **文件预分配（`preallocate_file`）**：新建段文件时可直接调用 `fallocate` 预留磁盘块，减少文件系统元数据频繁更新与磁盘碎片。
2. **启动长度强校验**：打开已有段文件时先 `sync_all()`，再比对磁盘真实长度与预期长度，若不匹配直接返回 `SegmentSizeMismatchAtOpen` 拒绝静默覆盖。
3. **写盘与游标前移解耦**：`save_frozen_batches_at` 只负责把字节写到指定 `position`（必要时 `fsync`），绝不提前推进 `messages_size_bytes`；只有等配套的 `.index` 也写入成功后，调用方才调用 `advance(bytes)` 推进可见游标。

代码位置：`core/partitions/src/messages_writer.rs:121-160`

```rust
    /// 将多个 4 KiB 对齐的 Frozen 批次写入指定文件偏移 position。
    /// 注意：此方法不会前移写入游标，调用方需在配套 .index 也写入成功后显式调用 advance()。
    pub(crate) async fn save_frozen_batches_at<const ALIGN: usize>(
        &self,
        buffers: &[Frozen<ALIGN>],
        position: u64,
        completes_save: bool,
    ) -> Result<IggyByteSize, IggyError> {
        let messages_size = buffers
            .iter()
            .try_fold(0_u64, |size, buffer| size.checked_add(buffer.len() as u64))
            .ok_or(IggyError::CannotWriteToFile)?;
        position
            .checked_add(messages_size)
            .ok_or(IggyError::CannotWriteToFile)?;

        if messages_size == 0 {
            return Ok(IggyByteSize::from(0));
        }

        // 内部按 IOV_MAX 分块，调用 compio AsyncWriteAtExt::write_vectored_at 零拷贝落盘
        write_frozen_chunked(
            &self.file,
            &self.file_path,
            position,
            self.reserved_end,
            buffers,
        )
        .await?;

        if self.fsync && completes_save {
            self.fsync().await?;
        }

        Ok(IggyByteSize::from(messages_size))
    }

    /// 只有当 .log 与 .index 双双持久化完成后，才用 Release 内存序推进可见长度
    pub(crate) fn advance(&self, bytes: u64) {
        self.messages_size_bytes.fetch_add(bytes, Ordering::Release);
    }
```

### 3.3.4 工业级崩溃恢复与预算保护：`segment_recovery.rs`

断电或进程崩溃时，磁盘上最常见的异常有两种：**撕裂写（Torn Tail）**（写了一半的残缺批次）以及 **索引与日志不同步**（例如 `.index` 多出一条或少了一条未刷完的记录）。

`core/partitions/src/segment_recovery.rs` 展示了一套极其严谨的启动恢复机制，亮点在于：
- **4 MiB 滑动扫描窗口（`SCAN_WINDOW_CAPACITY`）**：每个分区恢复只分配一次 4 MiB 读缓冲，顺序扫描 `.log` 校验每个批次的头部与校验和。
- **反拒绝服务 / 线性预算保护**：如果磁盘尾部存在损坏残留（Residue），逐字节探测合法批次头时，Iggy 严格限制探测步数（`PROBE_BUDGET_UNITS_PER_RESIDUE_BYTE = 2`）和校验和验证字节数（`PROBE_VERIFY_BUDGET_BYTES_PER_RESIDUE_BYTE = 4`），防止精心构造或严重损坏的尾部导致恢复复杂度退化为平方级 `O(N^2)`。
- **主动让出分片调度权（Reactor Yield）**：由于恢复运行在单线程 `compio` 反应堆上，每扫描 `INDEX_SCAN_YIELD_STRIDE = 1024` 条稀疏索引，恢复协程会主动调用 `yield_to_reactor().await`，防止大索引扫描霸占 CPU 导致心跳或信号处理饿死。
- **受控密度的索引重建**：当 `.index` 缺失或不一致需要重建时，按 `REBUILT_INDEX_STRIDE_BYTES = 64 * 1024`（每 64 KiB 一条）的稀疏步长重新生成，既保证二分查找后最多只需顺序扫描 64 KiB，又防止超大段的索引撑爆内存常驻上限。

代码位置：`core/partitions/src/segment_recovery.rs:62-86`

```rust
const LOG_EXTENSION: &str = "log";
const INDEX_EXTENSION: &str = "index";

/// 恢复扫描与校验的滑动窗口：每个分区加载仅分配 1 次 4 MiB 缓冲
const SCAN_WINDOW_CAPACITY: usize = 4 * 1024 * 1024;

/// 重建稀疏索引的字节步长（64 KiB）：兼顾查询速度与封存段索引内存常驻预算
const REBUILT_INDEX_STRIDE_BYTES: u64 = 64 * 1024;

/// 每扫描 1024 条索引项主动 yield 一次给 compio 反应堆，
/// 避免 MB 级大索引恢复时长时间独占物理核心（阻塞信号处理与其他协程）
const INDEX_SCAN_YIELD_STRIDE: u64 = 1024;
```

---

## 小结

本章我们深入了 Iggy 存储引擎的底层构造：四层逻辑模型配合原生分层存储状态（`Local`/`Uploaded`/`Remote`）；用单文件 24 字节稀疏索引同时服务 Offset 与 Timestamp 查找；通过 `MessagesWriter` 实现 `io_uring` 向量写盘与两阶段游标推进；并用带线性预算保护和协作式让出机制的 `segment_recovery` 守住崩溃恢复的最后一道防线。

那么，在消息落入 `.log` 段文件之前，Iggy 是如何组织消息批次、管理内存日志与刷盘策略，从而实现平稳的亚毫秒级尾延迟的？请看第 4 章。
