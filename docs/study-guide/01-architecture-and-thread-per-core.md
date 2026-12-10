# 第 1 章：架构演进与 Thread-per-Core 分片引擎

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
