# 第 5 章：消费者组、位点持久化与流式拉取

## 5.1 背景：消费侧要解决的三个核心问题

对于消息队列的生产者来说，写入只需要“顺序追加、保证不丢”；但对消费者而言，业务场景要复杂得多：

1. **多实例并行消费与负载均衡（Consumer Group）**：一个 Topic 有 16 个分区，下游部署了 4 个消费服务实例。如何让 4 个实例动态瓜分这 16 个分区，并在某个实例宕机或新实例加入时自动重新平衡（Rebalance），且确保同一时刻不会有两个消费者同时改写同一个分区的消费位点（防脑裂）？
2. **灵活的消费起点定位（Polling Strategy）**：有的业务想接着上次断开的位置继续读（`Next`），有的想从头重放（`First`），有的想只看最新消息（`Last`），有的需要精确跳转到某个 `Offset`，还有的排查故障时需要按 `Timestamp` 回溯。
3. **消费位点（Consumer Offset）的高频持久化与防损坏**：如果消费者每拉取一批就提交一次位点，成千上万个消费者会产生大量细碎的 8 字节写入。如何在不打爆文件描述符（FD）上限、不引发磁盘位翻转（Bit-rot）的前提下，安全地持久化消费进度？

Apache Iggy 针对这三个问题设计了一套职责清晰、与共识层深度结合的消费引擎。

## 5.2 消费者组所有权激活与防脑裂机制

与 Kafka 早期依赖 ZooKeeper 或复杂客户端两阶段协议（JoinGroup / SyncGroup）不同，Iggy 把消费者组的成员变更（`JoinConsumerGroup`、`LeaveConsumerGroup`）与分区归属控制拆分成两个严谨的阶段：

1. **元数据层决定“待生效分配方案”**：客户端发起 Join/Leave 请求时，服务端 `core/server/src/consumer_group.rs` 会把已认证的 `client_id` 与 `session` 注入请求体，提交给元数据 VSR 共识组按全局严格顺序应用，算出新的分区分配表（Pending Assignment）。
2. **分区日志层授权“所有权正式激活”**：光有元数据分配还不够——在分布式环境下，旧消费者可能还没感知到重平衡，仍在往分区发拉取或提交位点请求。因此 Iggy 在分区状态机中引入了**所有权安装屏障（`owner_install_barrier`）**：只有当分区共识日志应用了新的所有权安装记录后，新成员的消费与位点提交才被放行，旧成员的请求会被直接拒绝（`ConsumerGroupPartitionNotOwned`）。

完整拉取与自动提交（Auto-Commit）的数据流如下：

```text
消费者发送 PollMessages(strategy, count, auto_commit)
        │
        ▼
1. 解析 PollingStrategy（Offset / Timestamp / First / Last / Next）
   └── 若为 Next：从分区内存消费位点表读取该 consumer/group 的 last_offset + 1
        │
        ▼
2. 定位数据（优先命中内存 JournalBuffer，未命中则查 24B 稀疏 .index -> 读本地 .log 或远端对象存储）
        │
        ▼
3. 磁盘 I/O 完成后回到分片主线程执行 IggyPartition::complete_poll()
   ├── 校验 poll_history 未失效、无致命错误、未发生分区删除
   ├── 若为 ConsumerGroup：校验 owner 匹配且 commit_min >= owner_install_barrier
   └── 若开启 auto_commit 且返回非空：提交消费位点复制（admit_poll_auto_commit）
        │
        ▼
4. 位点持久化（OffsetStorage）：写入 [offset:8B][checksum:8B]（共 16 字节）并由受控 FD 缓存池管理
```

---

## 5.3 核心源码导读

### 5.3.1 五种轮询策略与历史上下文防错位：`PollingStrategy`

在 `core/common/src/types/message/polling_strategy.rs` 中，Iggy 定义了客户端拉取消息的五种策略。除了基础的 `kind` 和 `value`，注意里面还携带了一个 `context: Option<PartitionContext>` 字段——它记录了分区的代际（Incarnation）与归属信息，防止分区被删除重建后，客户端拿着旧代际的续传 offset 读到完全无关的新数据。

代码位置：`core/common/src/types/message/polling_strategy.rs:29-57`

```rust
/// PollingStrategy 指定本次拉取消息的起始策略：
/// - Offset   ：从指定的精确 offset 开始拉取
/// - Timestamp：从指定时间戳（微秒）处开始拉取
/// - First    ：从分区现存的第一条消息开始拉取
/// - Last     ：从分区最后 N 条消息开始拉取
/// - Next     ：基于服务端记录的消费位点，拉取下一批未读消息
#[serde_as]
#[derive(Debug, Serialize, Deserialize, PartialEq, Copy, Clone)]
pub struct PollingStrategy {
    #[serde_as(as = "DisplayFromStr")]
    #[serde(default = "PollingStrategy::default_kind")]
    pub kind: PollingKind,

    #[serde_as(as = "DisplayFromStr")]
    #[serde(default = "PollingStrategy::default_value")]
    pub value: u64,

    /// 捕获续传位点时的分区代际（incarnation）与所有者上下文。
    /// 若分区发生重建导致上下文过期，服务端直接拒绝本次轮询，避免张冠李戴。
    #[serde_as(as = "Option<JsonString>")]
    #[serde(default, skip_serializing_if = "names_no_history")]
    context: Option<PartitionContext>,

    #[serde(skip)]
    partition_id: Option<u32>,
}
```

### 5.3.2 消费者组请求增强与单调 ID 重写：`consumer_group.rs`

在 `core/server/src/consumer_group.rs` 中，有两个非常巧妙的“请求重写（Enrichment / Rewrite）”设计：
1. `maybe_rewrite_consumer_group_request`：将客户端线协议中的 `JoinConsumerGroup` / `LeaveConsumerGroup` 改写为附带当前已认证 `client_id` 和 `session` 的内部复制请求，确保集群所有副本看到完全一致的成员身份。
2. `maybe_rewrite_consumer_offset_request`：把消费者组提交位点请求中的**组名称（字符串）**重写为该组在元数据中的**单调递增数字 ID**。为什么不直接用组名作为位点文件的 Key？因为如果用户删除了名为 `analytics` 的消费者组，随后又新建了一个同名组，用单调数字 ID 可以保证新组**绝对不会误继承旧组的残留消费位点**！

代码位置：`core/server/src/consumer_group.rs:57-91`

```rust
/// 将已认证的 client_id 与 session 注入 Join/Leave 请求体，再交由元数据共识复制。
/// 分区所有权不会在此立刻激活，而是等待分区日志安装协议完成授权。
pub fn maybe_rewrite_consumer_group_request(
    request: Message<RoutedRequestHeader>,
) -> Result<Message<RoutedRequestHeader>, IggyError> {
    let operation = request.header().operation;
    let client_id = request.header().client;
    let body = request_body(&request);
    let rewritten = match operation {
        Operation::JoinConsumerGroup => {
            let wire = WireJoinConsumerGroupRequest::decode_from(body)
                .map_err(|_| IggyError::InvalidCommand)?;
            ReplicatedJoinConsumerGroupRequest {
                stream_id: wire.stream_id,
                topic_id: wire.topic_id,
                group_id: wire.group_id,
                client_id,
                session: request.header().session,
            }
            .to_bytes()
        }
        Operation::LeaveConsumerGroup => {
            let wire = WireLeaveConsumerGroupRequest::decode_from(body)
                .map_err(|_| IggyError::InvalidCommand)?;
            ReplicatedLeaveConsumerGroupRequest {
                stream_id: wire.stream_id,
                topic_id: wire.topic_id,
                group_id: wire.group_id,
                client_id,
            }
            .to_bytes()
        }
        _ => return Ok(request),
    };

    rewrite_request_body(&request, &rewritten)
}
```

### 5.3.3 拉取完成校验与原子所有权护栏：`IggyPartition::complete_poll`

因为磁盘读（`compio` 异步 `pread`）期间，分片事件循环可能处理了视图切换、分区删除或消费者组重平衡事件，所以当异步读返回时，`core/partitions/src/iggy_partition/polls.rs` 中的 `complete_poll` 会在**单个同步轮次（不跨 `.await`）**内一次性完成历史校验、消费者组所有权校验与自动提交准入：

代码位置：`core/partitions/src/iggy_partition/polls.rs:60-120`

```rust
    /// 在单个同步执行轮次内完成校验、准入与进度推进，防止恢复或重平衡穿插其中。
    pub(crate) fn complete_poll(
        &mut self,
        result: PollReadResult,
    ) -> Result<PollCompletion, IggyError> {
        // 1. 若异步读盘期间分区历史代际变更、出现致命错误或底层日志迁移，安全拒绝本次读结果
        if result.context.history != self.poll_history
            || self.fatal.is_some()
            || self.materialization_missing
            || self.peer_log_moved_under_read(&result)
        {
            return Err(IggyError::TransientNotAccepted);
        }
        if self.history_deleted() {
            return Err(IggyError::HistoryUnavailable);
        }

        // 2. 消费者组所有权强校验：
        //    必须由当前已安装生效的合法 owner 发起，且分区共识提交点已越过 owner_install_barrier
        self.resynchronize_consumer_offset_reservations();
        if let PollingConsumer::ConsumerGroup(group_id, _) = result.context.consumer {
            if let Some(owner) = result.context.owner.filter(|owner| owner.is_unassigned()) {
                return Err(IggyError::ConsumerGroupPartitionNotOwned(
                    owner.client_id,
                    u32::try_from(self.namespace().partition_id()).unwrap_or(u32::MAX),
                ));
            }
            if result.context.owner.is_none()
                || result.context.owner != self.consumer_group_owner(group_id as u64)
                || self
                    .pending_owner_install
                    .get()
                    .is_some_and(|pending| pending.group_id == group_id as u64)
                || self.consensus.commit_min() < self.owner_install_barrier
            {
                return Err(IggyError::TransientNotAccepted);
            }
        }

        // 3. 若开启 auto_commit 且本次读到有效消息，先准入位点复制再推进内存进度，
        //    避免被拒绝的读请求导致下次轮询跳过消息
        let mut replication = None;
        if let Some(offset) = result
            .last_matching_offset
            .filter(|_| !result.fragments.is_empty())
        {
            if result.context.auto_commit {
                let pending = PendingConsumerOffsetCommit::try_from_polling_consumer(
                    result.context.consumer,
                    offset,
                )?;
                replication = self.admit_poll_auto_commit(pending.kind, pending.consumer_id, offset)?;
            }
        }
        // ...
```

### 5.3.4 带校验和与 FD 配额管控的位点存储：`offset_storage.rs`

最后来看消费位点落盘的实现（`core/partitions/src/offset_storage.rs`）。这个文件展示了两个容易被忽视但极其致命的生产问题及其解法：

1. **16 字节带校验和记录（`OFFSET_RECORD_SIZE = 16`）**：不要只往文件里写一个裸 `u64`！如果磁盘发生静默位翻转（Bit-rot），把位点改小会导致海量重复消费，改大则直接静默丢消息。Iggy 在 8 字节 `offset` 后紧跟 8 字节校验和，重启加载时严格校验，更新时写 `.tmp` 并原子 `rename`。
2. **受控的文件描述符缓存池（`RetainedOffsetFiles`）**：为了避免每次提交位点都 `open()`/`close()`，Iggy 缓存已打开的位点文件句柄；但为了防止海量消费者耗尽进程的 `RLIMIT_NOFILE`，全局上限取 `min(RLIMIT_NOFILE / 4, 1024)`，单分区最多缓存 64 个（`OFFSET_FILES_PER_PARTITION_MAX = 64`），并通过 `OffsetFilePermit` 与 `Weak` 指针确保文件失效后不会被已签出的旧写入器重新塞回缓存。

代码位置：`core/partitions/src/offset_storage.rs:48-105`

```rust
const OFFSET_SIZE: usize = core::mem::size_of::<u64>();
const CHECKSUM_SIZE: usize = core::mem::size_of::<u64>();

/// 位点文件记录固定 16 字节：[offset:8B][checksum:8B]，防止磁盘位翻转静默破坏消费进度
pub const OFFSET_RECORD_SIZE: usize = OFFSET_SIZE + CHECKSUM_SIZE;

#[cfg(unix)]
const OFFSET_FILES_TOTAL_MAX: usize = 1024;
const OFFSET_FILES_PER_PARTITION_MAX: usize = 64;
#[cfg(unix)]
const OFFSET_FILE_LIMIT_DIVISOR: u64 = 4;

/// 启动时根据 RLIMIT_NOFILE 软限制动态计算全局可保留的位点文件描述符配额
static OFFSET_FILE_LIMIT: LazyLock<usize> = LazyLock::new(|| {
    #[cfg(unix)]
    let limit = getrlimit(Resource::RLIMIT_NOFILE).map_or(0, |(soft, _)| {
        usize::try_from(soft / OFFSET_FILE_LIMIT_DIVISOR)
            .unwrap_or(OFFSET_FILES_TOTAL_MAX)
            .min(OFFSET_FILES_TOTAL_MAX)
    });
    #[cfg(not(unix))]
    let limit = 0;
    limit
});

/// 每个分区独占一个位点文件缓存管理器（单线程 RefCell/Cell，零锁竞争）
pub(crate) struct RetainedOffsetFiles<F> {
    files: RefCell<HashMap<String, OffsetFileEntry<F>>>,
    retired: RefCell<Vec<RetainedOffsetFile<F>>>,
    count: Rc<Cell<usize>>,
}
```

---

## 小结

本章完整串起了 Apache Iggy 的消费闭环：从带代际护栏的五种 `PollingStrategy`，到利用单调数字 ID 隔离重名消费者组的请求重写，再到异步读盘完成后同步校验所有权安装屏障的 `complete_poll`，最后落到带 8 字节校验和与动态 FD 配额管控的 `offset_storage`。

至此，我们已经看清了单节点内从网络到存储再到消费的全部主干。下一章（也是收官章），我们将把视野拉升到多节点集群：剖析 Iggy 如何用 Viewstamped Replication（VSR）共识引擎和 Left-Right 无锁元数据状态机实现分布式高可用，并总结这套架构带给 Rust 系统工程师的核心启示。
