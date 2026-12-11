> **零门槛先修**：如果直接读源码较吃力，建议先读 [原理与架构设计博客系列（通俗入门版）](../blog-zh-CN/README.md) · [原理博客单页版](../blog-zh-CN/iggy-blog-full.md) · [原理博客 EPUB](../blog-zh-CN/iggy-blog-zh-CN.epub)

> **在线阅读**：[单页完整版 Markdown（浏览器直接预览）](iggy-study-guide-full.md) · [Kindle EPUB 下载（2:1 等宽字体）](iggy-study-guide-zh-CN.epub)

# Apache Iggy 深度解析：原理博客 + 核心源码导读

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
