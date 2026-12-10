# 第 4 章：消息批处理、内存日志与超低尾延迟的秘密

## 4.1 背景：高吞吐与低尾延迟为什么常常“鱼与熊掌不可兼得”？

在存储系统中，吞吐量（Throughput）和尾延迟（Tail Latency，如 P99 / P99.9）往往存在天然张力：
- 如果每条小消息都立刻单独 `write` + `fsync`，延迟虽然可预测，但磁盘 IOPS 会瞬间打满，吞吐跌至谷底。
- 如果完全依赖操作系统异步刷盘（Page Cache 缓冲），平时写入看似只要几微秒，但当 Linux 脏页比例触及 `dirty_ratio` 阈值时，内核后台写回线程会突然把几百 MB 脏页一次性倾泻到磁盘，造成数毫秒到数十毫秒的“延迟尖刺（Latency Spike）”。

Apache Iggy 之所以能在基准测试和生产环境中同时跑出极高吞吐与极其平稳的亚毫秒级 P99.9 尾延迟，核心归功于四层协同机制：
1. **端到端不可变批处理（`IggyMessagesBatch`）**：把多条消息紧凑打包进一块连续 `Bytes` 缓冲，搭配定长 64 字节消息头与批内索引，减少单条消息的分配与遍历开销。
2. **分区内存日志（In-Memory Journal）+ WAL**：新写入的消息先落入 WAL（保证崩溃不丢）并直接驻留在分片内存日志中（`Frozen<4096>`），热消费者直接从内存读取，零磁盘读 I/O；后台再批量刷入 `.log` 段文件。
3. **主动控制内核脏页回写（`WriteBackCursor` & `WalWriteBack`）**：不等 Linux 内核攒出一大坨脏页再失控刷盘，而是每增长 256 KiB 就主动发起平滑的异步回写，并把超过 4 MiB 窗口的旧 WAL 页主动从 Page Cache 中驱逐。
4. **可配置的持久化刷盘策略与 Ping-Pong Superblock**：将元数据/共识状态的高频小写入隔离到双槽位原子替换的 Superblock 中，避免小元数据刷盘与大消息流互相干扰。

---

## 4.2 消息内存布局：`IggyMessageHeader` 与 `IggyMessagesBatch`

在 Iggy 中，每条消息拥有一个严格对齐、固定 **64 字节**的二进制头部（`IggyMessageHeader`），紧随其后的是可选的用户自定义头（User Headers）与消息体（Payload）：

```text
单条 IggyMessage 线格式与存储格式（Header 固定 64 字节，全小端序）：
+-------------+----------+----------+-----------+------------------+-------------+-------------+----------+
| checksum:8B | id:16B   | offset:8B| ts:8B     | origin_ts:8B     | hdr_len:4B  | pay_len:4B  | rsvd:8B  |
+-------------+----------+----------+-----------+------------------+-------------+-------------+----------+
|                         user_headers (hdr_len bytes) | payload (pay_len bytes)                          |
+---------------------------------------------------------------------------------------------------------+
```

多条这样的消息按顺序紧密排布在一块共享引用计数的连续内存 `Bytes` 中，再配上一个批内相对偏移表 `IggyIndexes`，就构成了 `IggyMessagesBatch`。因为 `Bytes` 底层基于原子引用计数，克隆或切片传递整个批次只需 `O(1)` 递增引用计数，完全不拷贝消息字节。

---

## 4.3 核心源码导读

### 4.3.1 64 字节固定消息头：`IggyMessageHeader`

在 `core/common/src/types/message/message_header.rs` 中，每个字段的字节区间都以编译期常量 `Range<usize>` 精确标定，解码与编码过程零动态分支、零中间字符串：

代码位置：`core/common/src/types/message/message_header.rs:23-46`

```rust
// 8 + 16 + 8 + 8 + 8 + 4 + 4 + 8 = 64 字节（正好占满 1 条现代 CPU Cache Line！）
pub const IGGY_MESSAGE_HEADER_SIZE: usize = 8 + 16 + 8 + 8 + 8 + 4 + 4 + 8;

pub const IGGY_MESSAGE_CHECKSUM_OFFSET_RANGE: Range<usize> = 0..8;
pub const IGGY_MESSAGE_ID_OFFSET_RANGE: Range<usize> = 8..24;
pub const IGGY_MESSAGE_OFFSET_OFFSET_RANGE: Range<usize> = 24..32;
pub const IGGY_MESSAGE_TIMESTAMP_OFFSET_RANGE: Range<usize> = 32..40;
pub const IGGY_MESSAGE_ORIGIN_TIMESTAMP_OFFSET_RANGE: Range<usize> = 40..48;
pub const IGGY_MESSAGE_HEADERS_LENGTH_OFFSET_RANGE: Range<usize> = 48..52;
pub const IGGY_MESSAGE_PAYLOAD_LENGTH_OFFSET_RANGE: Range<usize> = 52..56;
pub const IGGY_MESSAGE_RESERVED_OFFSET_RANGE: Range<usize> = 56..64;

#[derive(Debug, Serialize, Deserialize, PartialEq, Default)]
pub struct IggyMessageHeader {
    pub checksum: u64,            // 端到端数据校验和
    pub id: u128,                 // 128 位消息唯一 ID（支持 UUID/幂等去重）
    pub offset: u64,              // 分区内严格递增偏移量
    pub timestamp: u64,           // 服务端落盘时间戳（微秒）
    pub origin_timestamp: u64,    // 生产者原始时间戳
    pub user_headers_length: u32, // 自定义 Header 字节长度
    pub payload_length: u32,      // 消息体字节长度
    pub reserved: u64,            // 保留字段（当前强制为 0，用于未来无痛扩展）
}
```

64 字节正好等于 x86-64 与 ARM64 处理器的一条 L1 缓存行（Cache Line）大小——这意味着读取或校验一条消息头通常只触发一次缓存行加载。

### 4.3.2 不可变零拷贝批次容器：`IggyMessagesBatch`

在 `core/common/src/types/message/messages_batch.rs` 中，可以看到 `IggyMessagesBatch` 如何通过 `IggyMessageViewIterator` 提供只读零拷贝视图遍历：

代码位置：`core/common/src/types/message/messages_batch.rs:28-86`

```rust
/// 不可变消息批次容器：持有紧凑的消息字节缓冲与批内相对索引
#[derive(Clone, Debug, PartialEq)]
pub struct IggyMessagesBatch {
    /// 批次内的消息条数
    count: u32,
    /// 每条消息在 messages 缓冲内的相对字节位置与时间戳索引
    indexes: IggyIndexes,
    /// 存放所有消息原始字节的连续不可变缓冲区（Bytes::clone 仅 O(1) 增加引用计数）
    messages: Bytes,
}

impl IggyMessagesBatch {
    pub fn new(indexes: IggyIndexes, messages: Bytes, count: u32) -> Self {
        Self {
            count,
            indexes,
            messages,
        }
    }

    /// 返回零拷贝视图迭代器，直接按 indexes 边界切出每条消息的引用切片
    pub fn iter(&self) -> IggyMessageViewIterator<'_> {
        IggyMessageViewIterator::new_with_boundaries(
            &self.messages,
            &self.indexes,
            self.indexes.base_position(),
            self.count,
        )
    }

    /// O(1) 廉价克隆底层 Bytes，不拷贝任何消息体字节
    pub fn messages_bytes(&self) -> Bytes {
        self.messages.clone()
    }
}
```

### 4.3.3 内存热缓存与免重复哈希：`core/partitions/src/journal.rs`

在服务端分区内部，新提交的批次以 `type JournalBuffer = Frozen<4096>;` 的形式驻留在内存日志中，同时建立内存级的 Offset/Timestamp 索引。当消费者实时追赶最新消息（Tail Reading）时，请求直接命中内存中的 `Frozen<4096>` 切片，连一次磁盘 `pread` 都不需要；而一旦内存达到上限，旧批次的 Body 会被安全释放（因为它们早已刷入对应的 `.log` 段文件），只保留轻量元数据 `BodyPosition { segment_start, position }`。

代码位置：`core/partitions/src/journal.rs:52-88`

```rust
type JournalBuffer = Frozen<4096>;

/// 驻留内存日志中的 SendMessages 批次元数据，用于快速更新内存索引与段统计
#[derive(Clone, Copy)]
pub struct RetainedBatchMeta {
    pub base_offset: u64,
    pub base_timestamp: u64,
    pub total_size: u64,
    pub message_count: u32,
}

impl RetainedBatchMeta {
    /// 采用受信任解码（decode_prepare_batch_trusted），跳过重复校验和计算：
    /// 因为写入前已经由 stamp_prepare_for_persistence 验证并盖章，
    /// 避免在热路径上对 ~1 MiB 的批次反复做哈希消耗 CPU。
    fn of(header: &PrepareHeader, entry: &JournalBuffer) -> Option<Self> {
        if header.operation != Operation::SendMessages {
            return None;
        }
        let batch = decode_prepare_batch_trusted(entry.as_slice()).ok()?;
        let message_count = batch.header.message_count;
        (message_count != 0).then_some(Self {
            base_offset: batch.header.base_offset,
            base_timestamp: batch.header.base_timestamp,
            total_size: batch.body_length,
            message_count,
        })
    }
}
```

### 4.3.4 消除 P99.9 尾延迟尖刺的杀手锏：`WriteBackCursor` 与 `WalWriteBack`

这是全仓库中最能体现顶级系统工程师功底的模块之一：`core/journal/src/write_back.rs`。

在 Linux 上，即便你的程序是单核无锁的 `io_uring`，如果你往只追加的 WAL 文件里持续写入而不管理内核脏页，Linux 后台写回机制会在不可预测的时刻抢占任意 CPU 核心、连续数毫秒刷写大量脏页——被绑在那个核心上的 Shard 线程会被直接卡住，P99.9 延迟立刻飙升！

Iggy 的解法非常干脆：**把脏页写回节奏掌握在自己手里**。

代码位置：`core/journal/src/write_back.rs:23-102`

```rust
/// WAL 在发起回写后保留在 Page Cache 中的热点窗口（4 MiB），
/// 足以覆盖在途的 32 个 Prepare 流水线，防止检查点或视图切换读盘。
const CACHED_WAL_BYTES: u64 = 4 * 1024 * 1024;

/// 每次主动触发异步写回的步长（256 KiB）：
/// 足够小（占用核心远小于 1 毫秒），又正好契合主流云盘/NVMe 单次大 I/O 粒度。
const WRITE_BACK_STEP: u64 = 256 * 1024;

/// 跟踪只追加文件已发起异步写回的进度游标
#[derive(Default)]
pub struct WriteBackCursor(u64);

impl WriteBackCursor {
    /// 每当文件增长跨越完整的 256 KiB 边界，就主动发起 [start..end) 区间的异步写回。
    /// 尚未写满的尾部不发起回写，避免最后一个 4 KiB 页被重复写入两次。
    pub fn advance(&mut self, file: &impl DurableFile, length: u64) -> Option<Range<u64>> {
        let end = length / WRITE_BACK_STEP * WRITE_BACK_STEP;
        let start = self.0.max(end.saturating_sub(WRITE_BACK_BYTES_MAX));
        if start < end && file.start_write_back(start..end) {
            self.0 = end;
            Some(start..end)
        } else {
            None
        }
    }
}

/// 专用于 WAL 的回写控制器：回写完成且滑出 4 MiB 窗口的旧页，立刻主动驱逐出 Page Cache
#[derive(Default)]
pub struct WalWriteBack {
    cursor: WriteBackCursor,
    written_back: VecDeque<Range<u64>>,
}

impl WalWriteBack {
    pub fn advance(&mut self, file: &impl DurableFile, length: u64) -> bool {
        let started = self.cursor.advance(file, length);
        if let Some(range) = &started {
            self.written_back.push_back(range.clone());
        }
        // 只保留最近 4 MiB，更早且已启动写回的区间直接调用 drop_cached 释放缓存页
        let cached_from = self.cursor.0.saturating_sub(CACHED_WAL_BYTES);
        if let Some(range) = self
            .written_back
            .pop_front_if(|range| range.end <= cached_from)
        {
            file.drop_cached(range);
        }
        started.is_some()
    }
}
```

### 4.3.5 双槽位无撕裂持久化：Partition WAL Frontier 与 Ping-Pong Superblock

最后看一看 Iggy 的持久化落盘策略（`core/journal/src/partition_journal.rs` 与 `core/journal/src/superblock.rs`）：
- **Partition WAL 两槽位 Frontier（`IGGYWAL4`）**：`FRONTIER_SLOTS = 2`，每次发布新的持久化前沿（`frontier`）时，在两个 4 KiB 固定槽位之间交替原地覆盖，而非每次都创建临时文件并 `rename`，彻底消除了高频确认路径上的文件系统目录元数据锁开销。
- **Ping-Pong Superblock（`superblock.a` / `superblock.b`）**：共识状态（`view`、`log_view`、`commit_max`）写入时采用严格的“写临时文件 -> `fsync` 临时文件 -> 原子 `rename` 覆盖旧槽 -> `fsync` 目录”流程，并附带单调递增的 `sequence` 和 `XxHash3_64` 校验和。如果某次崩溃导致一个槽位损坏，另一个槽位仍完整保存上一代状态；并且它严格区分 `Empty`（全新部署）与 `Unreadable`（磁盘位翻转损坏），绝不允许损坏节点伪装成空节点引发脑裂。

---

## 小结

本章揭示了 Apache Iggy 低尾延迟的完整拼图：
- 64 字节单缓存行消息头 + `Bytes` 零拷贝 `IggyMessagesBatch` 压榨单核 CPU 效率；
- 内存 `Frozen<4096>` 日志承接实时热读，跳过重复哈希；
- `WriteBackCursor` 每 256 KiB 平滑发起异步写回并配合 4 MiB 窗口主动驱逐旧 WAL 页，彻底消灭 Linux 脏页回写引起的核内抖动；
- 双槽位 Frontier 与 Ping-Pong Superblock 保证极致耐久性的同时不拖慢热路径。

数据已经高效且安全地存入了分区，接下来第 5 章我们将转向消费侧：消费者组如何分配分区、客户端如何通过五种轮询策略拉取数据，以及消费位点如何可靠持久化。
