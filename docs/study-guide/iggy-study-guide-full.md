# Apache Iggy 原理与源码导读（完整单页版）

> 本文件由分章文档自动汇总，方便在 GitHub 浏览器中一页到底连续阅读。需要离线或 Kindle 阅读可下载 [iggy-study-guide-zh-CN.epub](iggy-study-guide-zh-CN.epub)。

## 目录

- [Apache Iggy 深度解析：原理博客 + 核心源码导读](#part-0)
- [第 1 章：架构演进与 Thread-per-Core 分片引擎](#part-1)
- [第 2 章：网络协议与零拷贝线格式（Wire Format）](#part-2)
- [第 3 章：存储引擎——段文件、统一稀疏索引与崩溃恢复](#part-3)
- [第 4 章：消息批处理、内存日志与超低尾延迟的秘密](#part-4)
- [第 5 章：消费者组、位点持久化与流式拉取](#part-5)
- [第 6 章：集群共识（VSR）、无锁元数据与 Rust 工程启示](#part-6)
- [附录：核心术语表（Rust 习语 + 消息流系统术语）](#part-7)

---

<a id="part-0"></a>

## Apache Iggy 深度解析：原理博客 + 核心源码导读

Apache Iggy 是一个用 Rust 编写的高性能持久化消息流平台（Persistent Message Streaming Platform）。与传统基于 JVM 的消息队列不同，Iggy 从零开始围绕现代 Linux 硬件特性设计：采用 Thread-per-Core（每核一线程、无共享状态）分片架构、基于 `compio` 驱动的 Linux `io_uring` 异步 I/O、4 KiB 页对齐的零拷贝缓冲区、以及面向分布式高可用的 Viewstamped Replication（VSR）共识引擎。

本系列文档基于 Apache Iggy 真实代码仓库（`/core/` 工作空间）逐层拆解其核心原理与关键源码，旨在帮助读者从“为什么这样设计”到“代码具体怎么写”全面掌握现代 Rust 流式存储系统的工程实践。

---

## 阅读路线图

建议按以下顺序循序渐进阅读；如果你更关心某个特定子系统，也可以直接跳转：

| 章节 | 文件 | 核心主题 |
| :--- | :--- | :--- |
| 第 1 章 | [01-architecture-and-thread-per-core.md](01-architecture-and-thread-per-core.md) | 架构演进、Thread-per-Core 与 `compio`/`io_uring` 线程启动全流程 |
| 第 2 章 | [02-network-protocol-and-zero-copy-wire.md](02-network-protocol-and-zero-copy-wire.md) | 客户端二进制协议、内部共识帧、`Frozen`/`Owned` 零拷贝与 TCP/QUIC 传输 |
| 第 3 章 | [03-storage-engine-segments-and-indexes.md](03-storage-engine-segments-and-indexes.md) | Stream/Topic/Partition/Segment 层级、统一 24 字节稀疏索引与崩溃恢复 |
| 第 4 章 | [04-message-batching-caching-and-io.md](04-message-batching-caching-and-io.md) | `IggyMessagesBatch` 批处理、分区内存日志、主动脏页回写与超低尾延迟秘诀 |
| 第 5 章 | [05-consumer-groups-offsets-and-streaming.md](05-consumer-groups-offsets-and-streaming.md) | 消费者组、五种轮询策略（Offset/Timestamp/Next 等）与带校验和的位点持久化 |
| 第 6 章 | [06-clustering-raft-and-lessons-learned.md](06-clustering-raft-and-lessons-learned.md) | VSR 共识引擎、Left-Right 无锁元数据状态机、架构权衡与 Rust 工程启示 |
| 附录 | [glossary.md](glossary.md) | 本书涉及的 Rust 核心习语与消息系统高频术语速查表 |

---

## 仓库核心目录地图

在深入源码前，先建立整个工作空间（`Cargo.toml`）的全局地图。Iggy 将服务端拆分为职责清晰的多 Crate 架构，核心组件均位于 `core/` 目录下：

```text
iggy/
├── Cargo.toml                  # Rust workspace 定义（compio, io-uring, left-right, mimalloc 等）
├── core/
│   ├── server/                 # 服务端主二进制（boot 启动编排、dispatch 分发、HTTP、消费者组）
│   ├── shard/                  # 单核分片运行时（IggyShard、ShardZeroCoordinator 连接分发）
│   ├── message_bus/            # 基于 compio 的异步传输层（TCP/TLS/QUIC/WS 与共识帧编解码）
│   ├── binary_protocol/        # 稳定线协议定义（Sans-IO RequestFrame/ResponseFrame、命令码）
│   ├── partitions/             # 分区存储引擎（Segment、24B 稀疏索引、MessagesWriter、崩溃恢复）
│   ├── journal/                # 持久化 WAL、Ping-Pong Superblock 与主动回写游标（WriteBackCursor）
│   ├── consensus/              # Viewstamped Replication（VSR）共识状态机与视图切换
│   ├── metadata/               # 基于 left-right 的双缓冲无锁元数据状态机（Streams/Users/Groups）
│   ├── server_common/          # 执行器工厂（create_shard_executor）、4 KiB 对齐缓冲 Owned/Frozen
│   ├── common/                 # 跨客户端/服务端共享类型（IggyMessagesBatch、PollingStrategy）
│   ├── cpu_allocation/         # CPU 拓扑探测与 NUMA 绑核分配
│   ├── object_store/           # 分层存储（S3/GCS 远端对象段）
│   ├── simulator/              # 确定性仿真测试框架（注入虚拟时钟验证共识正确性）
│   └── sdk/                    # 官方 Rust 客户端 SDK
└── gateways/kafka/             # Kafka 协议兼容网关
```

---

## 横向对比：Apache Iggy vs. Kafka / Redpanda / Rudis

在消息流与存储系统光谱中，不同项目为了不同的核心诉求做出了截然不同的技术选型。下表从运行时、I/O 模型、内存管理、集群共识和典型延迟特征五个维度，直观展示 Iggy 的架构定位：

| 维度 | Apache Iggy | Apache Kafka | Redpanda | Rudis（轻量 Redis 风格） |
| :--- | :--- | :--- | :--- | :--- |
| 实现语言 | Rust | Java / Scala（JVM） | C++20 | Rust |
| 并发架构 | Thread-per-Core（每核独立 `compio` 运行时） | 多线程池 + 锁竞争 | Thread-per-Core（Seastar） | 单线程或轻量 Tokio 多线程 |
| 底层 I/O 模型 | Linux `io_uring`（禁用阻塞回退线程池） | `epoll` + 传统阻塞/零拷贝 `sendfile` | Linux `io_uring` / `aio` + `O_DIRECT` | `epoll` / `kqueue`（Tokio） |
| 缓存与内存策略 | `mimalloc` + 4 KiB 对齐 `AVec` + 主动回写驱逐脏页 | 强依赖 OS Page Cache + JVM 堆（GC 停顿） | 自管内存池，绕过 OS Page Cache | 纯内存结构 + 可选 AOF/RDB |
| 索引结构 | 统一 24 字节稀疏 `.index`（同时含 offset 与 timestamp） | 拆分为 `.index` 与 `.timeindex` 两个文件 | 稀疏索引 + 分段日志 | 内存哈希表 / 跳表 |
| 共识与集群 | 自研 Viewstamped Replication（VSR）+ Left-Right 元数据 | KRaft（Raft 元数据）+ ISR 数据复制 | Raft（元数据与分区数据统一 Raft） | 主从异步复制 / 单机为主 |
| 传输协议 | 自定义二进制 TCP/TLS、QUIC、WebSocket、HTTP | 自定义 Kafka 二进制 TCP | 兼容 Kafka 二进制 TCP | RESP 文本/二进制协议 |
| 尾延迟（P99.9）表现 | 亚毫秒级，极度平稳（无 GC、无脏页尖刺） | 毫秒至数十毫秒（易受 GC 与 Page Cache 刷盘抖动影响） | 亚毫秒级，平稳 | 微秒级（受限于内存容量与单机持久化） |

### 为什么需要阅读 Apache Iggy 的源码？

1. **现代异步 I/O 范式的教科书**：市面上绝大多数 Rust 网络服务使用 Tokio（基于 `epoll` 的就绪模型，工作窃取多线程）。Iggy 完整展示了如何用 `compio` + `io_uring`（完成模型，单核单线程无锁）构建真正的生产级存储引擎。
2. **直面硬件与操作系统细节**：从 `RLIMIT_NOFILE` 提升、NUMA 内存绑定、4 KiB 内存对齐，到用 `WriteBackCursor` 主动控制 Linux 内核脏页回写以避免核内抖动，每一处设计都能在源码中看到清晰的工程权衡。
3. **罕见的 Rust 工业级 VSR 实现**：相比遍地可见的 Raft 教学代码，Iggy 的 `core/consensus/` 和 `core/journal/src/superblock.rs` 呈现了受 TigerBeetle 启发的 Viewstamped Replication、Ping-Pong Superblock 与确定性仿真测试，含金量极高。

准备好后，请进入第 1 章，看看 Iggy 如何通过 Thread-per-Core 架构打破传统消息队列的性能瓶颈。


---

<a id="part-1"></a>

## 第 1 章：架构演进与 Thread-per-Core 分片引擎

## 1.1 背景：传统消息队列（以 Kafka 为例）为什么会遇到瓶颈？

在过去十余年中，Apache Kafka 几乎定义了分布式消息流平台的标准范式。但在现代多核 NVMe 服务器（64 核以上、百万级 IOPS、微秒级 SSD 延迟）环境下，Kafka 诞生于 2011 年的经典架构逐渐暴露出三类根源性瓶颈：

1. **JVM 运行时与垃圾回收（GC）抖动**：Kafka 运行在 JVM 之上。即便采用 G1 或 ZGC，在高吞吐写入与海量连接场景下，对象分配和周期性 GC 停顿仍会拉高 P99 与 P99.9 尾延迟。
2. **过度依赖操作系统 Page Cache**：Kafka 为了规避 JVM 堆内存开销，将磁盘缓存完全交给 Linux Page Cache。这在顺序读写的稳态下表现优秀，但一旦出现慢消费者回溯历史数据（Cache Pollution），或内核后台 `pdflush` 线程突然集中刷写数百 MB 脏页，就会在任意 CPU 核心上引发数毫秒甚至数十毫秒的停顿。
3. **跨线程共享状态与锁竞争**：传统多线程 Broker 模型中，网络线程、I/O 线程、副本拉取线程之间需要频繁通过队列与互斥锁交换数据。核心数越多，跨核缓存一致性（Cache Coherency）与上下文切换开销占比越高，吞吐无法随 CPU 核数线性扩展。

## 1.2 Apache Iggy 的破局之道：Thread-per-Core 与 `io_uring`

Apache Iggy 采取了与 Redpanda（C++ Seastar）一脉相承的 **Thread-per-Core（每核一线程、无共享状态）** 架构，但在 Rust 生态中走出了独特的实现路径：

- **一核一分片（Shard）**：进程启动时，Iggy 根据 CPU 拓扑与配置，为每个分配到的物理核心创建一个独立的 OS 线程，并将其绑定到对应的 CPU 核心和 NUMA 内存节点（`bind_cpu` + `bind_memory`）。
- **每核独立的 `compio` 运行时**：不同于 Tokio 的多线程工作窃取（Work-Stealing）调度器，每个 Shard 线程内部构建一个单线程的 `compio::runtime::Runtime`，底层直接驱动 Linux `io_uring` 完成队列（Completion-based I/O）。
- **禁用阻塞回退线程池**：在 Linux 平台上，Iggy 显式将 `compio` 的阻塞线程池上限设为 `0`（`thread_pool_limit(0)`）。这意味着任何热路径上的文件或网络 I/O 都不能偷偷退化为阻塞线程调用，强迫整个引擎 100% 走原生 `io_uring`。
- **单线程免锁编程**：因为一个 `IggyShard` 实例永远只被所属的那一个 OS 线程访问，分片内部的数据结构完全不需要 `Arc<Mutex<T>>`，而是大量使用零同步开销的 `Rc<T>`、`Cell<T>` 和 `RefCell<T>`。
- **Shard 0 协调者与 FD 移交**：为了避免多核争抢 `accept()` 队列或复杂的路由表同步，Shard 0 充当唯一的连接监听协调者（`ShardZeroCoordinator`）。每当收到新的客户端或副本 TCP 连接，Shard 0 复制文件描述符（`dup`），将封装后的 `LifecycleFrame` 投递到目标分片的收件箱（Inbox），然后释放自己手中的 `TcpStream`。此后该连接的全部读写、解码与状态更新都完全闭环在目标分片所属的 CPU 核心内执行。

整个进程的启动与分片拓扑流转如下图所示：

```text
main() [单线程初始化阶段]
  ├── 初始化日志、加载 .env、采集允许的 CPU 列表 (capture_allowed_cpus)
  ├── 提升 RLIMIT_NOFILE 文件描述符上限 (raise_open_file_limit)
  ├── 创建临时 bootstrap_runtime -> 加载配置、准备数据目录、join_cluster、初始化 MemoryPool
  └── 销毁临时 bootstrap_runtime
        │
        ▼
bootstrap() [多线程分片编排阶段]
  ├── ShardAllocator 解析 cpu_allocation -> 生成 N 个 ShardInfo（含 CPU/NUMA 绑定信息）
  └── 为 0..N 每个分片 spawn 独立 OS 线程：
        ├── assignment.bind_cpu() + assignment.bind_memory()
        ├── create_shard_executor()  --> 构建专属 compio::runtime::Runtime (io_uring)
        └── runtime.block_on(Box::pin(shard_main(...)))
              ├── Shard 0: 拥有 ShardZeroCoordinator + 元数据 WriteHandle + 监听器
              └── Shard 1..N-1: 拥有元数据只读 ReadHandle + 各自负责的分区与客户端连接
```

---

## 1.3 核心源码导读

### 1.3.1 入口与单线程前置初始化

我们从服务端二进制入口 `core/server/src/main.rs` 开始。注意这里有一个非常严谨的 Rust 系统工程细节：所有修改环境变量或采集进程级 CPU 掩码的操作，都必须在任何工作线程被创建之前完成。

代码位置：`core/server/src/main.rs:84-136`

```rust
    // SAFETY: 此时尚未派生任何子线程，修改环境变量（set_var）是线程安全的
    unsafe { apply_default_root_credentials(args.with_default_root_credentials) };

    // 必须在分片线程绑核之前采集允许使用的 CPU 集合，否则绑核后只能看到单个核心
    capture_allowed_cpus();

    // 必须在引导阶段前拉高 RLIMIT_NOFILE：分区持久化层会根据软限制计算偏移量文件缓存配额
    match raise_open_file_limit() {
        Ok(limit) => info!(
            soft_before = limit.soft_before,
            soft = limit.soft,
            hard = limit.hard,
            "open-file limit (RLIMIT_NOFILE) set"
        ),
        Err(error) => warn!(error = %error, "open-file limit (RLIMIT_NOFILE) left unchanged"),
    }

    let bootstrap_runtime = match server_common::create_shard_executor() {
        Ok(rt) => rt,
        Err(e) => {
            let e = server_common::diagnostics::enrich_runtime_create_error(e);
            panic!("Cannot create server bootstrap executor: {e}");
        }
    };

    // 使用临时运行时完成配置加载、目录准备、集群加入与内存池初始化，
    // 随后立刻 drop 掉它，让后续每个分片线程在自己的 CPU 上构建独立的 compio Runtime
    let bootstrap_result: Result<(ServerConfig, Option<JoinRecord>), ServerError> =
        bootstrap_runtime.block_on(async {
            let mut config = load_boot_config(args.replica_id, args.fresh).await?;
            prepare_runtime_dirs(&config, &mut logging, args.fresh).await?;
            let admission = join_cluster(&config, args.replica_id).await?;
            if let Some(record) = &admission {
                record.restore_formation(&mut config)?;
            }
            let memory_pool_settings = server_common::MemoryPoolSettings::from(&config.memory_pool);
            server_common::MemoryPool::init_pool(&memory_pool_settings);

            Ok((config, admission))
        });
    let (config, admission) = bootstrap_result?;
    drop(bootstrap_runtime);

    // 正式派生并启动所有分片 OS 线程
    let shards = bootstrap(
        config,
        args.replica_id,
        admission.as_ref(),
        &args.lost_voters,
    )?;
```

同时，在 `main.rs:75-78` 中可以看到，Iggy 默认启用了 `mimalloc` 内存分配器替代系统默认的 `glibc malloc`，以减少多线程与小对象频繁分配带来的锁争用和内存碎片。

### 1.3.2 打造纯粹的 `io_uring` 执行器：`create_shard_executor`

每个分片的核心心脏由 `core/server_common/src/executor.rs` 中的 `create_shard_executor` 创建。这段代码虽然不到 30 行，却集中了 Iggy 对 Linux 内核低延迟调优的精髓：

代码位置：`core/server_common/src/executor.rs:70-94`

```rust
pub fn create_shard_executor() -> Result<Runtime, std::io::Error> {
    let mut proactor = compio::driver::ProactorBuilder::new();

    proactor
        .capacity(shard_capacity_from_env()) // 默认 SQ/CQ 环形队列容量 4096
        .coop_taskrun(true)                  // 启用 IORING_SETUP_COOP_TASKRUN，避免内核异步中断打断用户态执行
        .taskrun_flag(true);                 // 配合 coop_taskrun，仅在用户态轮询时顺带收割内核完成事件

    // 关键设计：在非 macOS（即 Linux io_uring）平台上彻底禁用阻塞回退线程池！
    // 若意外调用了不支持 io_uring 的阻塞操作，运行时会直接 panic 暴露问题，绝不静默降级。
    #[cfg(not(target_os = "macos"))]
    proactor.thread_pool_limit(0);

    compio::runtime::RuntimeBuilder::new()
        .with_proactor(proactor.to_owned())
        .event_interval(shard_event_interval_from_env()) // 默认每轮询 128 个任务再做一次 io_uring 收割
        .build()
}
```

这里有三个值得细品的内核级参数：
- `coop_taskrun(true)` 与 `taskrun_flag(true)`：在早期 `io_uring` 中，内核完成 I/O 后可能通过进程间中断（IPI）强行打断正在运行用户代码的 CPU，破坏 L1/L2 缓存局部性。开启协作式任务运行（Cooperative Taskrun）后，内核只设置一个标志位，等待分片线程自然进入下一次事件循环收割时再批量处理，显著降低延迟抖动。
- `thread_pool_limit(0)`：彻底杜绝隐式线程池带来的跨核调度。
- `event_interval(128)`：在“高连接数下摊薄系统调用开销”与“及时响应新到达的 I/O 事件”之间取得平衡。

### 1.3.3 分片线程入口：绑核、绑内存与堆上固定 Future

进入 `core/server/src/boot/threads.rs`，我们可以看到每个分片 OS 线程启动后的完整动作序列：先绑定 CPU 与 NUMA 内存，再创建 `compio` 执行器，最后运行 `shard_main`。

代码位置：`core/server/src/boot/threads.rs:781-835`

```rust
    // 守卫模式（RAII）：只要本线程提前返回 Err 或发生 panic，析构时自动翻转全局 shutdown_flag，
    // 防止兄弟分片永远阻塞等待。
    let mut shutdown_guard = ShutdownOnDrop::new(Arc::clone(&shutdown_flag));
    let _peer_exit_guard = (shard_id != 0).then(|| PeerExitGuard::new(Arc::clone(&peer_exit)));

    // 1. 绑定物理 CPU 核心与 NUMA 本地内存，消除跨 NUMA 节点访存延迟
    assignment
        .bind_cpu()
        .map_err(|source| ServerError::CpuAffinityFailed { shard_id, source })?;
    assignment
        .bind_memory()
        .map_err(|source| ServerError::MemoryAffinityFailed { shard_id, source })?;

    // 2. 在已绑核的线程上下文中构建专属 io_uring 运行时
    let runtime = create_shard_executor().map_err(|source| {
        let source = server_common::diagnostics::enrich_runtime_create_error(source);
        ServerError::ShardRuntimeCreateFailed { shard_id, source }
    })?;

    // 3. 在单线程运行时中驱动分片主循环
    // 使用 Box::pin 将庞大的顶层状态机 Future 放到堆上，防止栈溢出（启动时仅分配一次）
    let result = runtime.block_on(async move {
        Box::pin(shard_main(
            shard_id,
            total_shards,
            replica_id,
            admission,
            senders,
            inbox,
            reply_inbox,
            &config,
            shutdown_flag,
            metadata_handoff,
            barrier,
            owner_table,
            partition_memory,
            roster_cells,
            metadata_applied_frontier,
            shard_metrics_all,
            peer_exit,
            shutdown_deadline,
            tiered_store,
            geo_peer_statuses,
            geo_peer_auth,
            primary_handoff,
        ))
        .await
    });
```

### 1.3.4 分片核心结构 `IggyShard` 与 Shard 0 协调者

看一眼 `core/shard/src/lib.rs` 中 `IggyShard` 的结构体定义，就能直观体会“单核免锁”在 Rust 类型系统上的直接体现：

代码位置：`core/shard/src/lib.rs:2351-2387`

```rust
pub struct IggyShard<B, MJ, S, M, T = (), SB = PingPongSuperblock>
where
    B: MessageBus,
{
    pub id: u16,
    pub name: String,
    pub plane: ShardPlane<B, MJ, S, M, SB>,

    /// 本地消息总线句柄，供路由器直接访问连接安装器
    pub bus: B,

    /// 宿主回调接口：处理客户端请求、提交元数据等。注意使用 Rc 而非 Arc！
    host: Rc<dyn ShardHost>,

    on_replica_message: MessageHandler,
    on_client_request: RequestHandler,

    /// 元数据修复与状态传输会话：全部采用单线程内部可变性 RefCell / Cell，零原子锁开销
    metadata_repair: RefCell<Option<MetadataRepairSession>>,
    metadata_cut_pull: Cell<Option<metadata_cut_repair::CutPull>>,
    metadata_transfer: RefCell<Option<MetadataTransferSession>>,
    // ... 其余状态字段同样基于 RefCell / Cell 构建
}
```

而在 Shard 0 上，还有一个独一无二的组件 `ShardZeroCoordinator`（`core/shard/src/coordinator.rs`）。它负责统一接收新连接，按轮询策略（`client_rr`）或副本归属关系挑选目标分片，并为每个客户端签发一个 128 位的全局唯一 `client_id`：

代码位置：`core/shard/src/coordinator.rs:65-106`

```rust
/// client_id 位布局（共 128 bit）：
/// - 高 16 bit [127..112]：归属分片 ID（target_shard），任意分片可直接从 ID 解析出回复目标
/// - 中 64 bit [111..48] ：本次启动随机生成的 boot_nonce，防止重启后与历史去重表冲突
/// - 低 48 bit [47..0]   ：单调递增的连接序列号
const CLIENT_ID_SHARD_SHIFT: u32 = 112;
const CLIENT_ID_NONCE_SHIFT: u32 = 48;
const CLIENT_SEQUENCE_MASK: u128 = (1 << CLIENT_ID_NONCE_SHIFT) - 1;

pub struct ShardZeroCoordinator {
    /// 按 shard_id 索引的跨分片通道发送端列表（启动时断言 senders[i].shard_id() == i）
    senders: Rc<Vec<TaggedSender>>,
    metrics: crate::metrics::ShardMetrics,
    total_shards: u16,
    cfg: CoordinatorConfig,
    /// 轮询游标与连接序列号，仅 Shard 0 访问，用 Cell 即可实现零开销修改
    client_rr: Cell<u16>,
    client_seq: Cell<u128>,
    boot_nonce: u64,
}
```

把 `target_shard` 直接编码进 `client_id` 的高 16 位是一个极其优雅的无状态路由技巧：无论一个请求在集群或分片之间流转了多少跳，最终产生响应的分片根本不需要查任何全局“客户端 -> 分片”映射表，只需一次位运算 `client_id >> 112` 就能精准把回复投递回持有该 TCP 连接的分片。

---

## 小结

本章我们梳理了 Apache Iggy 脱离传统多线程 Broker 模型的架构选择：以物理核心为边界，为每个分片配备独立的 OS 线程、NUMA 亲和性、禁用回退线程池的 `compio`/`io_uring` 运行时，以及全量 `Rc`/`Cell`/`RefCell` 的免锁状态机。

在下一章中，我们将沿着数据包进入网卡的路径，深入剖析 Iggy 的双层二进制线协议、TCP/QUIC 传输实现以及 4 KiB 页对齐的零拷贝缓冲区设计。


---

<a id="part-2"></a>

## 第 2 章：网络协议与零拷贝线格式（Wire Format）

## 2.1 背景：为什么网络协议与内存拷贝决定消息队列的吞吐天花板？

在高频消息流系统中，数据从生产者发往服务端，再从服务端落盘并推送给消费者，如果协议设计不当，CPU 往往会消耗大量周期在“解析变长字段、反序列化对象、拼接临时缓冲区、多次内存拷贝”上。

以经典的 Kafka 二进制协议为例，其历史上为了向后兼容不断叠加版本号、紧凑字符串（Compact String）、Tagged Fields 与嵌套 RecordBatch，解析路径分支繁多；同时在标准多线程网络框架中，数据常需经历“内核 Socket 缓冲区 -> 用户态临时 `Vec<u8>` -> 业务对象反序列化 -> 重新序列化入盘”的多次拷贝。

Apache Iggy 的网络层围绕两个核心原则重构了整条链路：

1. **多传输协议解耦，核心二进制帧极简**：Iggy 原生支持 TCP（明文与 TLS）、QUIC、WebSocket（WS/WSS）和 HTTP REST 四类传输通道，但在二进制核心路径上采用完全定长头部、小端序（Little-Endian）、Sans-IO（无 I/O 依赖）的帧编码器。
2. **所有权转移式的零拷贝缓冲（Completion-based Zero-Copy）**：Linux `io_uring` 要求提交给内核的缓冲区在 I/O 完成前内存地址绝对不能移动或释放（因此 `compio` 接收缓冲的所有权，完成后再连同结果一起归还）。Iggy 在 `core/server_common/` 中专门设计了按 4 KiB（`MESSAGE_ALIGN = 4096`）对齐的 `Owned<4096>`（可写）和 `Frozen<4096>`（只读共享）缓冲区，数据从网卡读入 `Owned` 后冻结为 `Frozen`，一路穿过共识层、写盘层、响应发送层，全程无需再次拷贝字节。

## 2.2 Iggy 的两套二进制线帧设计

阅读 Iggy 源码时，一个非常容易混淆但至关重要的事实是：Iggy 内部同时存在**两套各司其职的二进制帧格式**：

| 维度 | 客户端线协议（`core/binary_protocol`） | 内部总线与共识帧（`core/message_bus`） |
| :--- | :--- | :--- |
| 适用场景 | SDK 客户端与服务端通信（请求/响应） | 副本间 VSR 共识复制、内部消息总线流转 |
| 帧头大小 | 16 字节固定头 | 256 字节固定 `GenericHeader`（4 KiB 对齐） |
| 请求头布局 | `[length:4 LE][code:4 LE][request_id:8 LE]` | 固定 `#[repr(C)]` 结构，含 `checksum`、`view`、`op`、`size` 等 |
| 响应头布局 | `[status:4 LE][length:4 LE][request_id:8 LE]` | 同 256 字节定长头（`ReplyHeader`） |
| 内存承载 | 零拷贝切片 `&'a [u8]`（Sans-IO 解析） | `Owned<4096>` -> `Frozen<4096>`（`AVec` 4 KiB 对齐） |
| 单帧上限 | 受 `u32` 长度与配置约束 | `MAX_MESSAGE_SIZE = 64 MiB` |

下面展示一帧客户端请求从网卡到达业务处理器的完整零拷贝路径：

```text
客户端发送二进制字节流: [length:4][code:4][request_id:8][payload:N]
        │
        ▼
TCP / QUIC / WS Transport (compio io_uring)
  ├── 1. 分配 Owned<4096>（4 KiB 对齐），直接递给 io_uring 读取
  ├── 2. 若包含 body，在同一块 Owned 尾部原地扩容并 read_exact（总计仅 1 次分配）
  ├── 3. 转为不可变 Frozen<4096>（或借用 &'a [u8] 进行 Sans-IO 帧头解析）
  └── 4. 通过跨分片/内部通道将句柄送入共识与存储引擎
        │
        ▼
写回响应时 (TcpTransportConn 写任务)
  └── 批量收集最多 max_batch 个 Frozen<4096> 响应帧
      --> 单次 write_vectored_all (writev 系统调用) 直接送出，零中间拼接拷贝
```

---

## 2.3 核心源码导读

### 2.3.1 Sans-IO 客户端帧编解码：`RequestFrame` 与 `ResponseFrame`

在 `core/binary_protocol/src/framing.rs` 中，请求帧和响应帧的解析完全不涉及任何异步 I/O 或堆内存分配。解码器仅校验边界、按小端序读取固定偏移的整数字段，然后把原始字节切片 `&'a [u8]` 直接切出来返回给调用方。

代码位置：`core/binary_protocol/src/framing.rs:38-91`

```rust
/// 客户端请求帧：带 request_id 用于请求-响应关联及共识层幂等去重
/// 线格式：[length:4 LE][code:4 LE][request_id:8 LE][payload:N]
/// 其中 length = 4 (code) + 8 (request_id) + N (payload)
#[derive(Debug)]
pub struct RequestFrame<'a> {
    pub code: u32,
    pub request_id: u64,
    pub payload: &'a [u8], // 零拷贝借用底层缓冲，生命周期绑定到输入 buf
}

impl<'a> RequestFrame<'a> {
    /// 固定帧头大小：4 + 4 + 8 = 16 字节
    pub const HEADER_SIZE: usize = 16;

    pub fn payload_length(frame_length: u32) -> Result<u32, WireError> {
        // 使用 checked_sub 防止恶意构造 length < 12 触发无符号整数下溢
        frame_length
            .checked_sub(12)
            .ok_or(WireError::Validation(Cow::Borrowed(
                "request frame length must be at least 12 (code + request_id)",
            )))
    }

    pub fn decode(buf: &'a [u8]) -> Result<(Self, usize), WireError> {
        let frame_length = read_u32_le(buf, 0)?;
        let payload_len = Self::payload_length(frame_length)? as usize;
        let code = read_u32_le(buf, 4)?;
        let request_id = read_u64_le(buf, 8)?;
        let payload = read_bytes(buf, Self::HEADER_SIZE, payload_len)?;
        let total = Self::HEADER_SIZE + payload_len;
        Ok((
            Self {
                code,
                request_id,
                payload,
            },
            total,
        ))
    }
}
```

所有协议命令码统一定义在 `core/binary_protocol/src/codes.rs` 中（如 `POLL_MESSAGES_CODE = 100`、`SEND_MESSAGES_CODE = 101`、`GET_PARTITION_ROUTE_CODE = 105`、`FETCH_MESSAGES_CODE = 109`）。源码注释中特别强调：**已废弃的命令码（如 102、103、104）永不复用**，以确保旧版客户端发来废弃命令时能被准确识别，而不会误触发新语义。

### 2.3.2 4 KiB 页对齐的零拷贝共识帧读取：`read_message`

再来看 `core/message_bus/src/framing.rs`。这里展示了 `compio` 风格的异步读取函数如何把整帧（256 字节定长头 + 可选 Body）放进**同一块 4 KiB 对齐的 `Owned<4096>` 内存**中，彻底消除拼包拷贝：

代码位置：`core/message_bus/src/framing.rs:107-160`

```rust
#[allow(clippy::future_not_send)] // compio 单线程任务不需要 Send 约束
pub async fn read_message<S: AsyncReadExt>(
    stream: &mut S,
    max_message_size: usize,
) -> Result<Message<GenericHeader>, IggyError> {
    // 第一阶段：分配一块按 MESSAGE_ALIGN (4096B) 对齐的 Owned 缓冲，先读入 256 字节帧头。
    // 注意 compio 的 BufResult(result, buf) 范式：把缓冲所有权交给内核，读完后连同结果一起拿回。
    let owned = Owned::<MESSAGE_ALIGN>::with_capacity(HEADER_SIZE);
    let BufResult(result, owned) = stream.read_exact(owned).await;
    result.map_err(|e| to_read_error(&e))?;

    let total_size = read_size_field(owned.as_slice()).ok_or(IggyError::InvalidCommand)? as usize;

    // 防御性校验：拒绝小于头长或超过 64 MiB 上限的非法帧
    if !(HEADER_SIZE..=max_message_size).contains(&total_size) {
        return Err(IggyError::InvalidCommand);
    }

    if total_size == HEADER_SIZE {
        return Message::<GenericHeader>::try_from(owned).map_err(|_| IggyError::InvalidCommand);
    }

    let body_size = total_size - HEADER_SIZE;

    // 第二阶段：在同一个 Owned 缓冲尾部原地扩容，再读取 body。
    // 由于初始分配按 4096 字节对齐，绝大多数小于 4 KiB 的消息甚至不会触发重新分配！
    let mut owned = owned;
    IoBufMut::reserve_exact(&mut owned, body_size).map_err(|e| {
        error!(
            ?e,
            body_size, "framing reserve_exact failed; dropping connection"
        );
        IggyError::TcpError
    })?;
    // ... 随后读取 body 到 owned 尾部，并直接构造 Message<GenericHeader>
```

而在发送端（`core/message_bus/src/framing.rs:59-70`），`write_message` 直接调用 `message.into_frozen()` 把只读共享缓冲 `Frozen<4096>` 交给 `stream.write_all(buf).await`；在热路径上，`TcpTransportConn` 的写任务更进一步，将多个待发 `Frozen<4096>` 组成向量，用一次 `write_vectored_all`（底层对应 Linux `writev`）批量提交给内核。

### 2.3.3 TCP 连接循环与 `io_uring` 取消安全（Cancel-Safety）陷阱

在用 Tokio 写服务器时，开发者习惯用 `tokio::select!` 同时监听“Socket 读取”和“关闭信号”。但使用 `io_uring` 时，直接 `select!` 取消一个正在内核执行中的 `read_exact` 会引发严重的**取消安全问题**：内核可能已经读走了一部分字节，Future 被 drop 后这些字节连同缓冲所有权一起丢失，导致协议流错位。

`core/message_bus/src/transports/tcp.rs` 展示了一个非常教科书式的解决方案：

代码位置：`core/message_bus/src/transports/tcp.rs:132-160`

```rust
impl TransportConn for TcpTransportConn {
    #[allow(clippy::future_not_send)]
    async fn run(self, ctx: ActorContext) {
        let Self {
            stream,
            replica_read,
        } = self;
        // 关键技巧：在 into_split 拆分读写半部之前，先获取一个带引用计数的 PollFd。
        // 优雅停机时，看门狗任务不会用 select! 强行取消读任务，而是调用
        // libc::shutdown(fd, SHUT_RD)，让内核中挂起的 io_uring 读操作自然返回 Ok(0) (EOF)！
        let poll_fd = stream.to_poll_fd().ok();
        let (read_half, write_half) = stream.into_split();
        let ActorContext {
            in_tx,
            rx,
            shutdown,
            conn_shutdown,
            max_batch,
            max_message_size,
            label,
            peer,
        } = ctx;

        if let Some(poll_fd) = poll_fd {
            // 启动 SHUT_RD 看门狗，负责监听 shutdown 信号并温和唤醒读半部
```

### 2.3.4 QUIC 原生传输：`compio-quic` 与每请求独立双向流

除了 TCP，Iggy 还通过 `compio-quic` 将 `quinn-proto` 直接绑定到 `compio` 运行时（无需引入 Tokio 桥接层）。阅读 `core/message_bus/src/transports/quic.rs:18-64` 的架构文档注释，可以看到三个清晰的设计决策：

1. **一请求一双向流（One Bidi Stream per Request）**：客户端每发送一个命令，在已建立的 QUIC 连接上轻量开启一条双向流，写完请求后调用 `send.finish()`，服务端通过 `ReplyRouter` 将对应 `request_id` 的回复路由回该双向流并关闭。这样彻底消除了 TCP 队头阻塞（Head-of-Line Blocking）。
2. **同样零拷贝，但权衡明确**：`compio_quic::SendStream::write` 直接接收 `Frozen<4096>`（实现 `IoBuf`），但 QUIC 没有类似 TCP `writev` 的批量提交接口，每个回复帧单独触发一次写操作。因此源码注释明确指出：极小包、超高 QPS 场景优先使用 TCP，而弱网、多路复用或需内置 TLS 1.3 加密的场景优先使用 QUIC。
3. **默认关闭 0-RTT 防重放**：在 `rustls` 层默认将 `max_early_data_size` 设为 `0`，并在 `accept_bi` 循环中二次检查 `RecvStream::is_0rtt()`，若收到 0-RTT 数据直接以 `QUIC_PROTOCOL_VIOLATION` 断开连接，防止非幂等写命令被网络重放。

---

## 小结

本章我们拆解了 Apache Iggy 的网络通信层：客户端侧采用 16 字节定长头与 Sans-IO 零拷贝切片；内部总线采用 256 字节定长头与 4 KiB 对齐的 `Owned`/`Frozen` 缓冲；在 `io_uring` 传输层用 `write_vectored_all` 批量发送，用 `SHUT_RD` 规避取消安全隐患，并在 QUIC 上实现了无 Tokio 桥接的原生多路复用。

当消息帧顺利通过网络层进入目标分片后，它如何被安全、有序、高吞吐地持久化到磁盘？下一章我们将深入 Iggy 的存储引擎核心。


---

<a id="part-3"></a>

## 第 3 章：存储引擎——段文件、统一稀疏索引与崩溃恢复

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


---

<a id="part-4"></a>

## 第 4 章：消息批处理、内存日志与超低尾延迟的秘密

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


---

<a id="part-5"></a>

## 第 5 章：消费者组、位点持久化与流式拉取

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


---

<a id="part-6"></a>

## 第 6 章：集群共识（VSR）、无锁元数据与 Rust 工程启示

## 6.1 背景：分布式消息队列的元数据与数据一致性难题

当消息流平台从单机走向多节点高可用集群，必须解决两个层面的共识问题：

1. **控制面（Metadata Plane）**：Stream、Topic、Partition 拓扑、用户权限、消费者组成员等全局元数据，必须在集群所有节点间强一致复制，且在任意分片线程处理高频读写请求时能以极低延迟被查询。
2. **数据面（Partition Plane）**：每个分区的多副本消息写入，如何在保证主副本宕机不丢已确认消息（强持久性）的同时，把网络复制延迟压到最低？

Apache Kafka 早期依赖外部 ZooKeeper，后来演进为基于 Raft 的 KRaft（但数据面仍沿用基于 ISR 的主从拉取复制）；Redpanda 则选择在控制面和数据面全面统一使用 Raft。

而读完 Apache Iggy 的真实仓库源码（`core/consensus/` 与 `core/metadata/`），你会发现它做出了一项极具特色的选择：**采用受 TigerBeetle 启发的 Viewstamped Replication（VSR）协议，同时服务于元数据平面与分区数据平面，并在单节点内用 `left-right` 双缓冲状态机实现跨分片无锁元数据读取！**

---

## 6.2 VSR 共识引擎与双平面架构

### 6.2.1 为什么选择 VSR（Viewstamped Replication）？

VSR（最初由 Brian Oki 和 Barbara Liskov 于 1988 年提出，2012 年 Revisiting 论文完善，近年因 TigerBeetle 在高性能金融账本中的成功实践而复兴）与 Raft 在理论安全性上等价，但在工程实现上有几个特别契合高性能流存储的特点：

- **确定性主节点映射（无随机选主投票风暴）**：在 VSR 中，给定视图编号 `view` 和集群副本数 `replica_count`，谁是主节点由纯数学公式 `view % replica_count` 决定（见 `core/consensus/src/vsr_state.rs:97`）。发生故障切换时不需要像 Raft 那样经历随机超时、RequestVote 竞争与潜在活锁，直接进入视图切换（View Change：`StartViewChange` -> `DoViewChange` -> `StartView`）。
- **天然适配流水线批量复制（Pipeline）**：主节点无需等待上一条 `Prepare` 提交即可连续下发多条在途 `Prepare`（默认支持并行流水线窗口），由备节点并行落盘 WAL 并回复 `PrepareOk`，凑齐法定人数（Quorum）后推进 `commit_max`。
- **端到端确定性仿真友好**：Iggy 的 `core/consensus/` 与 `core/simulator/` 彻底剥离了真实系统时钟与网络 I/O（通过 `ConsensusClock(Rc<dyn Clock>)` 注入虚拟时钟），允许测试框架用单一随机种子（Seed）在单进程内确定性重演网络分区、丢包、乱序、节点崩溃与视图切换。

### 6.2.2 跨分片无锁读取：`left-right` 双缓冲元数据状态机

在 Thread-per-Core 架构中，有一个经典难题：元数据共识组运行在 Shard 0 上，但 Shard 1 到 Shard N-1 每处理一条客户端读写请求，都需要查询“这个 Topic 存不存在？用户有没有权限？这个分区归谁管？”。如果用 `RwLock` 共享元数据，多核高频读取缓存行乒乓（Cache Line Bouncing）会瞬间毁掉 Thread-per-Core 的扩展性。

Iggy 在 `core/metadata/src/stm/mod.rs` 中引入了 **`left-right` 双缓冲并发原语**：
- 内存中维护完全相同的两份元数据副本（左副本与右副本）。
- **唯一写者（Shard 0）**：持有 `WriteCell`（包装 `left_right::WriteHandle`）。每当元数据 VSR 组提交一批操作，Shard 0 在“后台副本”上应用变更，调用 `hdl.publish()` 原子切换读指针，再把变更同步到另一份副本。
- **任意多读者（Shard 0..N-1）**：各自持有一个 `ReadHandle`，读取时完全免锁、无等待（Wait-free），且永不阻塞写者或彼此争抢缓存行。

```text
Shard 0 (元数据共识主/备 + 唯一写者)
  └── VsrConsensus 提交元数据 op
        └── WriteCell::apply_all() -> 写入后台副本 -> hdl.publish() 原子切换读指针
                                                         │
        ┌────────────────────────┬───────────────────────┴──────────────────────┐
        ▼                        ▼                                              ▼
Shard 1 ReadHandle        Shard 2 ReadHandle                             Shard N-1 ReadHandle
(本地无锁读 Streams/Users)  (本地无锁读 Streams/Users)                      (本地无锁读 Streams/Users)
```

---

## 6.3 核心源码导读

### 6.3.1 持久化共识状态与防脑裂约束：`VsrState` 与 `VsrConsensus`

在 `core/consensus/src/vsr_state.rs` 中，定义了每次视图切换或检查点时必须落入 Ping-Pong Superblock 的核心共识字段。注意其中每一条注释背后都是一次真实分布式故障场景的防护：

代码位置：`core/consensus/src/vsr_state.rs:85-116`

```rust
/// 单个共识组在单个副本上的持久化状态。
/// 凡是副本参与过的视图（view）必须先落盘持久化，否则崩溃重启后可能回到旧视图引发脑裂。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VsrState {
    pub storage_recovering: bool,
    /// 集群全局唯一标识：防止运维误拷贝其他集群的数据目录导致数据错乱
    pub cluster: u128,
    /// 本副本在集群中的节点 ID
    pub replica_id: u8,
    /// 写入时的集群副本总数：法定人数与 view % replica_count 选主映射均依赖它
    pub replica_count: u8,
    /// 当前视图编号
    pub view: u32,
    /// 本副本最后一次更新日志头部的视图编号（满足 log_view <= view）
    pub log_view: u32,
    /// 已知被集群提交的最高操作号（commit_max），作为崩溃恢复时的下界基准
    pub commit_max: u64,
    /// 配套元数据快照的操作号与校验和，用于检测快照与 Superblock 之间的撕裂不匹配
    pub checkpoint_op: u64,
    pub checkpoint_checksum: u128,
    // ...
}
```

再看 `core/consensus/src/impls.rs` 中的 `VsrConsensus` 核心结构，特别留意 `view` 与 `view_durable` 的分离——这是防止“未落盘视图承诺被提前发往网络”的黄金不变量：

代码位置：`core/consensus/src/impls.rs:1454-1491`

```rust
pub struct VsrConsensus<B = IggyMessageBus, P = LocalPipeline>
where
    B: MessageBus,
    P: Pipeline,
{
    cluster: u128,
    replica: Cell<u8>,
    replica_count: Cell<u8>,
    members: Cell<ReplicaSet>,
    installed: RefCell<Option<Box<InstalledConfiguration>>>,
    group: u64,
    partition_incarnation: Cell<u64>,

    /// 内存中的当前视图与日志视图
    view: Cell<u32>,
    log_view: Cell<u32>,

    /// 已经安全落盘到 Ping-Pong Superblock 的持久化视图。
    /// 严格不变量：view_durable <= view。在两者相等前，禁止向外发送任何视图作用域内的共识消息，
    /// 避免“发出承诺后立刻断电、重启后忘记该承诺”引发脑裂！
    view_durable: Cell<u32>,
    log_view_durable: Cell<u32>,
    // ...
}
```

### 6.3.2 `left-right` 无锁元数据写入包装器：`WriteCell`

在 `core/metadata/src/stm/mod.rs` 中，可以看到 Shard 0 如何用极其精简的 30 行代码封装 `left_right::WriteHandle`，实现批量原子提交（读者要么看到整批变更，要么一条都看不到）：

代码位置：`core/metadata/src/stm/mod.rs:67-116`

```rust
/// 仅由 Shard 0 独占持有的元数据写句柄封装（单线程访问，内部用 UnsafeCell 避免多余 RefCell 检查）
pub struct WriteCell<T, O>
where
    T: Absorb<O>,
{
    inner: UnsafeCell<WriteHandle<T, O>>,
}

impl<T, O> WriteCell<T, O>
where
    T: Absorb<O>,
{
    pub const fn new(write: WriteHandle<T, O>) -> Self {
        Self {
            inner: UnsafeCell::new(write),
        }
    }

    /// 顺序应用整批已提交元数据命令，并一次性调用 publish() 原子切换读指针
    pub fn apply_all(&self, cmds: impl IntoIterator<Item = O>) {
        let hdl = unsafe {
            self.inner
                .get()
                .as_mut()
                .expect("[apply]: called on uninit writer")
        };
        hdl.extend(cmds);
        hdl.publish();
    }
}
```

### 6.3.3 面向确定性仿真的时钟抽象：`ConsensusClock`

代码位置：`core/consensus/src/impls.rs:98-115`

```rust
/// 注入式时间源：共识核心代码严禁直接读取系统墙钟（SystemTime::now），
/// 生产环境默认注入 IggySystemClock；确定性仿真器（core/simulator）注入虚拟时钟，
/// 让所有 Prepare 时间戳与超时触发都成为随机种子的纯函数。
#[derive(Clone)]
pub struct ConsensusClock(Rc<dyn Clock<Realtime = IggyTimestamp>>);

impl ConsensusClock {
    #[must_use]
    pub fn new(clock: Rc<dyn Clock<Realtime = IggyTimestamp>>) -> Self {
        Self(clock)
    }

    #[must_use]
    pub fn system() -> Self {
        Self(Rc::new(IggySystemClock))
    }

    fn realtime(&self) -> IggyTimestamp {
        self.0.realtime()
    }
}
```

---

## 6.4 架构权衡：Iggy vs. Kafka vs. Redpanda vs. Rudis

没有任何架构是银弹。下表总结了 Apache Iggy 的核心取舍以及与同类系统的工程对比：

| 设计维度 | Apache Iggy 的选择 | 带来的核心收益 | 付出的工程代价 / 权衡 |
| :--- | :--- | :--- | :--- |
| 运行时与 I/O | `compio` + `io_uring`（禁用回退池） | 零工作窃取开销、极致尾延迟、单核无锁 | 强绑定较新 Linux 内核（需支持 `COOP_TASKRUN`）；需注意 `RLIMIT_MEMLOCK` 配额与取消安全 |
| 元数据共享 | `left-right` 双缓冲 | 跨分片读取完全无锁、零缓存行竞争 | 内存占用翻倍（元数据通常较小，可接受）；依赖精确版本行为（`Cargo.toml` 锁定 `=0.11.8`） |
| 集群共识 | 自研 VSR + Ping-Pong Superblock | 确定性选主无投票风暴、适合流水线批复制与确定性仿真 | 协议状态机与视图切换修复逻辑复杂度高，社区现成资料少于 Raft |
| 生态兼容性 | 原生自研极简二进制协议 + 独立 `gateways/kafka` | 原生路径摆脱 Kafka 历史协议包袱，单核解析极快 | 存量 Kafka 客户端无法零改直连核心端口，需经过网关或迁移至 Iggy SDK |
| 对比 Rudis 等内存型引擎 | WAL + 段文件 + 分层对象存储 | TB/PB 级持久化与多副本强一致 | 写入延迟受磁盘/共识 RTT 约束，无法像纯内存 KV 那样达到纯微秒级 |

---

## 6.5 给 Rust 系统工程师的 6 条核心启示

通读 Apache Iggy 源码后，有六条极具普遍价值的 Rust 系统编程经验可以直接复用到你自己的基础设施项目中：

1. **能用 Thread-per-Core，就别盲目上 `Arc<Mutex<T>>`**：在明确以分区/连接为自然切分边界的存储与网络服务中，单线程执行器 + `Rc`/`Cell`/`RefCell` 不仅性能更好，还能用 Rust 类型系统（`!Send`）在编译期杜绝意外的跨线程状态共享。
2. **用类型系统编码不变量，而不是靠文档祈祷**：从 `TaggedSender` 在构造时校验 `senders[i].shard_id() == i`，到 `SuperblockContents` 区分 `Empty` 与 `Unreadable` 防止损坏节点伪装成新节点，再到 `Owned<4096>` 与 `Frozen<4096>` 的所有权状态机——把非法状态变成无法通过编译或无法构造的类型。
3. **不要迷信操作系统默认策略**：Iggy 用 `WriteBackCursor` 每 256 KiB 主动平滑回写脏页并驱逐 4 MiB 外的旧 WAL 页，直接消除了 Linux 内核后台写回导致的毫秒级毛刺；用 `mimalloc` 替代默认分配器；启动时先测算并拉高 `RLIMIT_NOFILE`。真正的高性能系统永远要与 OS 内核对话。
4. **永远为崩溃恢复与最坏输入设预算**：在 `segment_recovery.rs` 中，Iggy 为损坏尾部探测设置了线性预算上限，并每 1024 条索引主动 `yield_to_reactor()`。系统在正常路径上跑得快只是及格线，在磁盘损坏、网络抖动、重启恢复时不雪崩、不饿死核心才是生产级标准。
5. **在 `io_uring` 下敬畏取消安全（Cancel-Safety）**：不要把 Tokio 里 `select!` 取消读 Future 的习惯照搬到 `compio`/`io_uring`。学会用 `SHUT_RD` 这类温和关闭语义让内核自然结束挂起的读请求。
6. **把“确定性仿真”作为架构设计的第一公民**：把时钟（`ConsensusClock`）、存储（`DurableStorage`）和消息总线（`MessageBus`）抽象为可替换边界，配合 `Miri` 检查 `unsafe` 内存操作，是攻克分布式共识 Bug 最具性价比的武器。

---

至此，Apache Iggy 全六章核心原理与源码导读已全部完成。如果你在阅读过程中对某些 Rust 习语或消息队列专有名词仍有疑问，请随时查阅附录 [glossary.md](glossary.md)。


---

<a id="part-7"></a>

## 附录：核心术语表（Rust 习语 + 消息流系统术语）

本术语表用通俗中文解释本书高频出现的 Rust 语言特性、底层 Linux 机制以及分布式消息流概念，方便阅读源码时随时对照查阅。

---

## 一、Rust 语言与异步底层术语

### `io_uring`
Linux 5.1+ 引入的现代异步 I/O 接口。与传统 `epoll`（仅通知“文件描述符就绪”，仍需用户态再发起 `read`/`write` 系统调用）不同，`io_uring` 在用户态与内核态之间共享一对无锁环形队列——提交队列（SQ）与完成队列（CQ）。应用程序把读写请求批量放进 SQ，内核异步执行完（包括真正的磁盘文件读写）后把结果放进 CQ，大幅减少系统调用次数与上下文切换。

### `compio`
Rust 生态中面向完成模型（Completion-based）的异步运行时，底层在 Linux 上原生驱动 `io_uring`。与 Tokio 最大的区别在于：`compio` 原生支持单线程 Thread-per-Core 模式，且每次异步读写需要把缓冲区的所有权移交给内核，I/O 完成后通过 `BufResult(result, buf)` 将缓冲区归还给调用方，以保证内核访问内存期间地址绝对安全。

### `IORING_SETUP_COOP_TASKRUN`（协作式任务运行）
Linux `io_uring` 的一项低延迟优化标志。开启后，内核在 I/O 完成时不再发送进程间中断（IPI）强行打断正在运行用户代码的 CPU 核心，而是仅设置标志位，等用户线程进入下一次事件循环收割完成队列时顺带处理，保护 CPU L1/L2 缓存并降低尾延迟抖动。

### `Rc<T>` 与 `Arc<T>`
Rust 的引用计数智能指针，用于在多个所有者之间共享同一份只读数据。
- `Rc<T>`（Reference Counted）：非线程安全，增减计数使用普通整数指令，零原子锁开销。Iggy 在单核分片（`IggyShard`）内部广泛使用 `Rc`。
- `Arc<T>`（Atomically Reference Counted）：线程安全，使用 CPU 原子指令维护计数，仅在跨分片/跨线程共享（如 `ServerConfig`、`shutdown_flag`）时使用。

### `Cell<T>` 与 `RefCell<T>`
Rust 的单线程“内部可变性（Interior Mutability）”容器，允许在仅持有不可变引用 `&self` 时修改内部数据（完全无需互斥锁）：
- `Cell<T>`：适用于 `Copy` 类型（如 `u32`、`u64`、`bool`），通过按值替换实现零运行时开销修改（如 `VsrConsensus` 中的 `view: Cell<u32>`）。
- `RefCell<T>`：适用于非 `Copy` 类型（如 `HashMap`、`Vec`），在运行时以极低成本检查借用规则（允许多个只读借用或单个可变借用）。

### `Bytes` 与 `BytesMut`
来自 `bytes` crate 的高效字节缓冲区类型。`Bytes` 是不可变的、带引用计数的连续内存块，调用 `.clone()` 或 `.slice()` 都是 `O(1)` 零拷贝操作（仅递增引用计数并调整起止指针），非常适合承载 `IggyMessagesBatch`。`BytesMut` 是其可变构建版本，写完后可调用 `.freeze()` 零开销转换为 `Bytes`。

### `Owned<ALIGN>` 与 `Frozen<ALIGN>`
Apache Iggy 在 `core/server_common/src/iobuf.rs` 中基于 `aligned_vec::AVec` 自定义的对齐 I/O 缓冲区（默认按 4096 字节对齐，即 `MESSAGE_ALIGN = 4096`）。
- `Owned<4096>`：独占可写，用于直接承接 `io_uring` 从网卡或磁盘读入的字节。
- `Frozen<4096>`：不可变共享，实现 `compio::buf::IoBuf`，可直接零拷贝交给 `io_uring` 的 `write_vectored_all` 或 `write_vectored_at` 写出。

### `Pin<P>` 与 `Box::pin(...)`
Rust 中用于保证某个值在内存中的地址永不再移动（Unmovable）的包装类型。异步状态机（`Future`）内部可能包含自引用指针，因此被轮询前必须被固定（Pinned）。在 Iggy 的 `boot/threads.rs` 中，使用 `Box::pin(shard_main(...))` 既满足了 `Pin` 要求，又把体积较大的顶层状态机移到堆上，防止撑爆线程栈。

### Sans-IO（无 I/O 设计模式）
一种将“协议编解码与状态机逻辑”同“底层网络/磁盘 I/O 操作”彻底解耦的设计模式。例如 `core/binary_protocol/src/framing.rs` 中的 `RequestFrame::decode(&[u8])` 只操作内存切片，不依赖任何 Socket 或异步运行时，因此既易于编写单元测试，又能被 TCP、QUIC、WebSocket 甚至 Miri 内存检测工具直接复用。

### `left-right`（双缓冲并发原语）
一种针对“单写者、多读者、读远多于写”场景的无锁并发数据结构。内部维护两份状态副本：写者修改后台副本后通过原子指针交换（`publish()`）让新读者立刻看到最新状态，读者全程无锁且不阻塞写者。Iggy 用它实现了 Shard 0 写元数据、所有分片无锁读元数据。

### `mimalloc`
微软开源的高性能通用内存分配器。相比 Linux 默认的 `glibc malloc`，它在小对象高频分配、多线程隔离与减少内存碎片方面表现更优，Iggy 服务端默认启用它。

### Cancel-Safety（取消安全）
在异步 Rust 中，如果一个 `Future` 在尚未完成时被提前丢弃（例如在 `select!` 分支中被另一分支抢先完成），不会造成数据丢失或状态损坏，就称其为“取消安全”。`io_uring` 的多段读操作通常不具备协议级取消安全，因此 Iggy 的 TCP 传输层避免用 `select!` 取消读任务，而是通过 `libc::shutdown(SHUT_RD)` 温和唤醒内核读操作。

---

## 二、消息流与分布式系统术语

### Thread-per-Core（每核一线程架构）
一种面向现代多核硬件的共享无状态（Shared-Nothing）并发架构：每个物理 CPU 核心绑定一个专属 OS 线程、独立事件循环和本地内存，线程间不共享可变状态、不争抢锁，仅通过轻量消息通道（Inbox）通信。代表项目包括 Redpanda（Seastar）、ScyllaDB 和 Apache Iggy。

### NUMA（非统一内存访问）
多路服务器中，每个 CPU 插槽都有离自己物理距离最近的“本地内存”。跨插槽访问远端内存延迟会显著升高。Iggy 在启动分片线程时调用 `bind_cpu()` 和 `bind_memory()`，确保分片线程只分配和使用所在 CPU 的本地内存。

### Stream / Topic / Partition / Segment
Apache Iggy 的四层数据组织模型：
- **Stream**：顶层租户/业务命名空间。
- **Topic**：逻辑消息分类，配置过期时间与分区数。
- **Partition**：物理顺序追加与水平扩展的最小单元，消息在分区内拥有单调递增的 64 位 `offset`。
- **Segment**：分区在磁盘上的物理切片（`.log` + `.index`），写满后封存（`sealed`）并滚动新建，方便整段过期删除或上传至对象存储。

### 稀疏索引（Sparse Index）
并非为每一条消息都建索引，而是每隔一批消息（或每 64 KiB）记录一条索引项。查找目标消息时，先在稀疏索引中做 `O(log N)` 二分查找定位到略小于目标的物理偏移量，再从该位置顺序扫描极少量字节即可精准命中。Iggy 的每条稀疏索引固定 24 字节，同时包含 `offset`、`timestamp` 和 `.log` 物理 `position`。

### 撕裂写（Torn Write / Torn Tail）
系统在写磁盘中途遭遇断电或进程崩溃，导致文件尾部只写入了一半的残缺记录。Iggy 通过校验和、线性探测预算恢复（`segment_recovery`）以及双槽位原子替换（Ping-Pong Superblock / 两槽位 WAL Frontier）确保撕裂写永远不会破坏已确认的数据。

### Page Cache 脏页回写（Dirty Page Writeback）
Linux 写入普通文件时，数据先进入内存中的 Page Cache 成为“脏页（Dirty Page）”，随后由内核后台线程异步刷盘。如果脏页积压过多触发内核集中强制回写，会导致应用程序出现数毫秒至数十毫秒的延迟尖刺。Iggy 通过 `WriteBackCursor` 每 256 KiB 主动发起平滑异步写回，并用 `drop_cached` 及时释放 4 MiB 窗口外的旧 WAL 缓存页，从根源消除尾延迟抖动。

### Viewstamped Replication（VSR）
一种经典的分布式强一致共识协议，与 Paxos、Raft 理论安全性等价。在 VSR 中，集群按单调递增的视图（View）推进，每个视图的主节点由确定性公式 `view % replica_count` 决定；正常路径通过 `Prepare` -> `PrepareOk` -> `Commit` 流水线复制日志，主节点故障时通过视图切换协议（`StartViewChange` -> `DoViewChange` -> `StartView`）选出新主并合并日志。

### Ping-Pong Superblock（乒乓超级块）
一种保证小体积关键元数据（如 VSR 的 `view`、`log_view`、`commit_max`）在任意时刻断电都不损坏的持久化技术：在磁盘上维护 `superblock.a` 和 `superblock.b` 两个槽位，每次更新交替写入较旧的槽位（写临时文件 -> `fsync` -> 原子 `rename` -> 目录 `fsync`），并附带递增序列号与 `XxHash3_64` 校验和。重启时读取两个槽位，取校验通过且序列号更大的一份。

### 分层存储（Tiered Storage）
将冷热数据分离存储的架构。在 Iggy 中，热数据留在本地 NVMe `.log` 段中提供超低延迟读写；封存后的历史段可异步上传至 S3/GCS 等廉价对象存储（`SegmentLocation::Uploaded`），本地磁盘空间紧张时再清理本地副本（转为 `SegmentLocation::Remote`），消费者仍可透明回溯历史数据。

### Consumer Group（消费者组）与 Offset（消费位点）
多个消费者实例组成一个逻辑消费者组共同订阅同一个 Topic，组内每个分区同一时刻只分配给一个活跃成员，实现并行消费与故障自动转移。每个消费者或消费者组在每个分区上维护一个 64 位整数 `offset` 记录已消费位置；Iggy 将其连同 8 字节校验和（共 16 字节）持久化到磁盘，防止位翻转损坏进度。

