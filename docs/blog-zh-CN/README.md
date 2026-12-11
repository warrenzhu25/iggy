> **在线阅读**：[单页完整版 Markdown（浏览器直接预览）](iggy-blog-full.md) · [Kindle EPUB 下载（2:1 等宽字体）](iggy-blog-zh-CN.epub) · [进阶：源码导读系列](../study-guide/README.md)

# Apache Iggy 原理与架构设计：零门槛通关现代高性能消息流平台

欢迎来到 **Apache Iggy 原理与架构设计** 系列博客！

如果你平时用过消息队列（比如 Kafka、RabbitMQ、RocketMQ 或 Redis Streams），但从未真正拆解过它们底层是如何把每秒数百万条消息写进磁盘、又在亚毫秒内稳稳送给消费者的；或者你正准备阅读 Apache Iggy 的 Rust 源码，却被 `io_uring`、Thread-per-Core、稀疏索引、Page Cache 脏页抖动、Raft 与 VSR 共识这些术语劝退——这套小书就是为你写的。

## 这套书适合谁？

- **通用后端工程师与架构师**：不需要提前懂 Rust、不需要懂 Linux 内核异步 I/O，也不需要背过 Kafka 或 Raft 源码。每一章都会从零门槛的生活类比和计算机基础讲起。
- **想看懂现代高性能存储引擎的人**：相比十多年前基于 JVM 的经典架构，以 Apache Iggy 和 Redpanda 为代表的新一代系统是如何针对现代多核 CPU 与 NVMe 固态硬盘重新设计的？这套书帮你把背后的工程权衡彻底讲透。
- **准备深入 Iggy 源码的读者**：在读代码之前，先建立完整的“为什么这样设计”的心智地图，再去对照 [Apache Iggy 源码导读](../study-guide/README.md)，效率会高出一个数量级。

## 写作风格与每章结构

为了避免一上来就贴满源码让人云里雾里，本系列**不堆砌源码、不逐行翻译符号**，每一章都严格按照五个环节展开：

1. **前置背景知识**（零门槛）：用到任何底层术语之前，先用大白话和直观类比讲清楚它是什么。
2. **现有方案的痛点与竞品对比**：横向对比 Apache Kafka、Redpanda、Apache Pulsar 与 Redis Streams，看清旧方案踩过哪些坑。
3. **核心设计原理与架构权衡**：用简洁的 ASCII 架构图、数据流图和对比表，讲透 Iggy 的解法以及它主动放弃了什么。
4. **性能收益与适用边界**：给出机制级的典型收益指标，同时诚实指出它的局限和适用场景。
5. **下一步看源码**：精准指向对应的源码导读章节，方便你随时无缝衔接。

## 推荐阅读顺序

| 章节 | 文件 | 核心主题 | 你将搞懂的问题 |
| :--- | :--- | :--- | :--- |
| 第 0 章 | [00-why-iggy.md](00-why-iggy.md) | 为什么需要 Apache Iggy | 消息队列演进史、Kafka 的五大痛点、Redpanda / Pulsar / Redis Streams / Iggy 架构全景对比 |
| 第 1 章 | [01-thread-per-core-and-io-uring.md](01-thread-per-core-and-io-uring.md) | Thread-per-Core 与 `io_uring` | 为什么“每核一线程、无共享无锁”加上完成式异步 I/O，能比传统多线程加锁快一个数量级 |
| 第 2 章 | [02-zero-copy-binary-protocol.md](02-zero-copy-binary-protocol.md) | 零拷贝二进制协议 | 为什么自定义定长二进制协议能碾压 JSON / gRPC，以及数据从网卡到磁盘如何尽量零拷贝 |
| 第 3 章 | [03-append-only-segments-and-indexes.md](03-append-only-segments-and-indexes.md) | 分段日志与稀疏索引 | 如何在百万 TPS 顺序追加下，用 24 字节统一稀疏索引快速定位任意 Offset 与时间戳 |
| 第 4 章 | [04-batching-caching-and-direct-io.md](04-batching-caching-and-direct-io.md) | 批处理、应用层缓存与 I/O 驯服 | 操作系统 Page Cache 为什么会引发延迟尖刺，Iggy 如何靠批处理、内存日志与主动写回稳住 P99.9 |
| 第 5 章 | [05-consumer-groups-raft-and-tradeoffs.md](05-consumer-groups-raft-and-tradeoffs.md) | 消费组、共识与选型边界 | 消费组如何防脑裂、Raft 与 VSR 共识的异同，以及什么时候该用 Iggy、什么时候继续用 Kafka |

## 与源码导读的配合方式

建议先通读本系列的 6 篇文章，建立完整的系统直觉；如果对某一章的底层实现产生了兴趣，直接点击该章末尾的链接，跳转到 [Apache Iggy 核心源码导读](../study-guide/README.md) 查看真实 Rust 仓库中的数据结构与关键路径。

准备好出发了吗？让我们从 [第 0 章：为什么需要 Apache Iggy](00-why-iggy.md) 开始。
