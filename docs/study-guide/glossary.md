# 附录：核心术语表（Rust 习语 + 消息流系统术语）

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
