# Apache Iggy 全面架构解析、Kafka 对比与社区路线图
# Apache Iggy: Architecture, Kafka Comparison, Implemented Features & Community Roadmap

> **版本基线 / Baseline**: 基于本地仓库（`server-0.10.0` 之后的最新 `master` 分支）及 `apache/iggy` 社区活跃 RFC 与 Issue（截至 2026 年 12 月）。
> **Baseline**: Grounded in the current repository (`master` post-`server-0.10.0`) and active `apache/iggy` GitHub RFCs, PRs, and tracking issues (as of Dec 2026).

---

## 目录 / Table of Contents

1. [项目定位与核心理念 / Project Overview & Philosophy](#1-项目定位与核心理念--project-overview--philosophy)
2. [整体架构解析 / Overall Architecture](#2-整体架构解析--overall-architecture)
3. [Apache Iggy vs. Apache Kafka 核心差异 / Key Differences from Apache Kafka](#3-apache-iggy-vs-apache-kafka-核心差异--key-differences-from-apache-kafka)
4. [当前已实现的功能 / Currently Implemented Features](#4-当前已实现的功能--currently-implemented-features)
5. [之后的重点方向与社区主要优先级 / Future Focus & Current Community Priorities](#5-之后的重点方向与社区主要优先级--future-focus--current-community-priorities)
6. [代码导航 / Codebase Navigation](#6-代码导航--codebase-navigation)

---

## 1. 项目定位与核心理念 / Project Overview & Philosophy

**中文**
**Apache Iggy** 是一个使用 **Rust** 从零构建的持久化消息流平台（Persistent Message Streaming Platform）。它并非建立在 Kafka 或数据库之上的封装，而是面向现代 Linux 硬件（多核 CPU、NVMe SSD、`io_uring`）重新设计的底层日志流引擎。其核心目标是在极低的资源占用下，实现**数百万条/秒的吞吐量**与**亚毫秒级（微秒级）的稳定尾延迟（p99+）**。

**English**
**Apache Iggy** is a persistent message streaming platform built from the ground up in **Rust**. Rather than layering on top of Kafka or an external database, it is engineered directly for modern Linux hardware (many-core CPUs, NVMe SSDs, `io_uring`). Its primary goal is delivering **millions of messages per second** with **predictable, sub-millisecond (microsecond-range) p99+ tail latency** and minimal CPU/memory footprint.

---

## 2. 整体架构解析 / Overall Architecture

### 2.1 高层架构图 / High-Level Architecture

```mermaid
flowchart TB
    subgraph Clients["Clients & Gateways / 客户端与网关"]
        SDKs["Native SDKs (9 Languages)<br/>Rust, Go, Java, C#, Python, Node, C++, PHP, Swift"]
        CLI["CLI & Web UI<br/>core/cli, web/"]
        KafkaGW["Kafka Wire Gateway<br/>gateways/kafka"]
        MCP["MCP Server (LLM)<br/>core/ai/mcp"]
        Conn["Connectors Runtime<br/>core/connectors (dlopen .so)"]
    end

    subgraph Transports["Multi-Protocol Listeners / 多协议接入层"]
        TCP["TCP (Custom Binary)"]
        QUIC["QUIC"]
        WS["WebSocket"]
        HTTP["HTTP REST"]
    end

    subgraph Server["iggy-server (Single Binary, Thread-per-Core + io_uring / compio)"]
        subgraph Shard0["Shard 0 (CPU Core 0)"]
            MetaVSR["Metadata VSR Consensus<br/>(Single Writer STM)"]
            Part0["Owned Partitions<br/>(Per-Partition VSR + WAL + Segments)"]
        end
        subgraph ShardN["Shard N (CPU Core N)"]
            MetaMirror["Metadata Read Mirror<br/>(left-right lock-free)"]
            PartN["Owned Partitions<br/>(Per-Partition VSR + WAL + Segments)"]
        end
        Bus["Inter-Shard & Inter-Replica Message Bus<br/>core/message_bus"]
    end

    subgraph Storage["Storage & Replication / 存储与复制"]
        LocalDisk["Local Append-Only Segments<br/>streams/topics/partitions/ (.log + .index + .timeindex)"]
        ObjStore["Object Storage (S3 / GCS / Azure)<br/>Backup / Archiving / Tiered & Geo (In Progress)"]
    end

    SDKs & CLI & KafkaGW & MCP & Conn --> Transports
    Transports --> Shard0 & ShardN
    Shard0 <--> Bus <--> ShardN
    MetaVSR -.->|"left-right mirror"| MetaMirror
    Part0 & PartN --> LocalDisk
    LocalDisk -.->|"Archive / Tiered / Geo"| ObjStore
```

### 2.2 五大核心架构支柱 / Five Core Architectural Pillars

#### 1) Thread-per-Core Shared-Nothing + `io_uring` (`compio`)
- **中文**：
  - `iggy-server` 采用类似 Seastar / Redpanda / ScyllaDB 的 **Thread-per-Core（每核一线程）无共享架构**，底层基于 `compio` 异步运行时直接驱动 Linux `io_uring`。
  - 每个 Shard（[`core/shard/`](../core/shard)）绑定到特定 CPU 核心，拥有独立的数据结构与事件循环，避免了跨线程锁竞争和上下文切换；跨 Shard 通信通过异步消息总线（[`core/message_bus/`](../core/message_bus)）完成。
  - 元数据状态机（[`core/metadata/`](../core/metadata)）采用 **Shard 0 单写者 + 其他 Shard `left-right` 无锁读镜像** 模式，确保高频读写路径上的元数据查询极低开销。
- **English**:
  - `iggy-server` uses a **thread-per-core, shared-nothing** execution model powered by the `compio` runtime over Linux `io_uring`.
  - Each shard ([`core/shard/`](../core/shard)) pins to a core with its own event loop and partition ownership, eliminating cross-thread lock contention. Cross-shard and cross-replica traffic flows through [`core/message_bus/`](../core/message_bus).
  - The metadata state machine ([`core/metadata/`](../core/metadata)) runs as a **single writer on Shard 0** with lock-free `left-right` read mirrors on peer shards.

#### 2) 分层数据模型与零拷贝存储 / Hierarchical Data Model & Zero-Copy Storage
- **中文**：
  - 数据层级为 **`Stream（流） -> Topic（主题） -> Partition（分区） -> Segment（段）`**。`Stream` 是天然的多租户/命名空间隔离边界（支持按 Stream 配置独立 AES-256-GCM 加密密钥与细粒度权限）。
  - 磁盘目录布局固定为 `streams/<stream>/topics/<topic>/partitions/<partition>`，每个 Segment 包含数据日志、偏移量索引（offset index）与时间戳索引（time index）。
  - 消息载荷以原始二进制存储，不强制 Schema；自定义二进制协议（[`core/binary_protocol/`](../core/binary_protocol)）实现零拷贝（Zero-Copy）序列化与反序列化。
- **English**:
  - The hierarchy is **`Stream -> Topic -> Partition -> Segment`**. `Stream` acts as a first-class multi-tenant isolation boundary (with per-stream AES-256-GCM encryption keys and granular RBAC permissions).
  - On-disk layout is `streams/<stream>/topics/<topic>/partitions/<partition>`, with append-only segments, offset indexes, and timestamp indexes.
  - Payloads are opaque binary bytes (no mandatory schema). The custom wire format ([`core/binary_protocol/`](../core/binary_protocol)) uses zero-copy (de)serialization.

#### 3) 基于 Viewstamped Replication (VSR) 的原生集群 / Native Clustering via Viewstamped Replication (VSR)
- **中文**：
  - 单机与集群使用**同一个 `iggy-server` 二进制**（通过 `cluster.enabled` 切换），无需外部协调服务（无 ZooKeeper）。
  - 共识层（[`core/consensus/`](../core/consensus)）采用 **VSR（Viewstamped Replication）** 协议（类似 TigerBeetle 风格）：包含一个 **Metadata 共识组** + **每个 Partition 独立的 VSR 共识组**。
  - **双维度持久化策略（Durability Policies）**：建 Topic 时可分别独立配置 `durability`（消息写入）和 `consumer_offset_durability`（消费位点提交）：
    - `replicated`（默认）：VSR Quorum 多数派确认即可返回，不等待 `fsync`，吞吐极高（容忍少于 `q` 个副本同时崩溃）。
    - `persisted`：要求 Quorum 副本落盘到稳定存储后才确认，可抵御整集群断电或全量同时崩溃。
  - 当前阶段**每个节点都保存所有分区的副本**，但 Partition Primary 角色会在各健康节点间自动均衡（按数量均衡）。
- **English**:
  - Standalone and clustered deployments run the **exact same `iggy-server` binary** (`cluster.enabled`), with no external coordinator (no ZooKeeper).
  - Consensus ([`core/consensus/`](../core/consensus)) implements **Viewstamped Replication (VSR)**: one VSR group for cluster metadata and one independent VSR group per partition namespace.
  - **Independent Durability Policies**: Topics independently configure `durability` (message writes) and `consumer_offset_durability` (offset commits):
    - `replicated` (default): commits on VSR quorum without waiting for stable-storage flush (survives `< q` simultaneous unflushed crashes).
    - `persisted`: requires stable-storage persistence on quorum before ack (survives full-cluster power loss or simultaneous crashes).
  - Currently, **every replica stores every partition**, while partition primaries are automatically balanced across healthy replicas.

#### 4) 确定性仿真测试（Deterministic Simulation Testing）
- **中文**：
  - 受 FoundationDB / TigerBeetle 启发，Iggy 内置了单线程确定性仿真器（[`core/simulator/`](../core/simulator)）。
  - 它直接运行真实的 `IggyShard`、`VsrConsensus`、`metadata` 与 `partitions` 代码，仅将时钟、网络、WAL 存储与调度器替换为基于固定种子（`--seed`）的内存确定性实现，用于高强度注入丢包、乱序、分区、主节点崩溃等故障，并持续验证线性一致性与历史不变量。
- **English**:
  - Inspired by FoundationDB and TigerBeetle, [`core/simulator/`](../core/simulator) runs the real `IggyShard`, `VsrConsensus`, metadata STM, and partition engine inside a single-threaded deterministic executor.
  - Clock, network, WAL, and task scheduling are driven by a reproducible PRNG seed (`--seed`), injecting packet drops, partitions, and replica crashes while checking commit-prefix agreement and consensus invariants every tick.

#### 5) 模块化生态：动态 FFI 插件 Connectors、Kafka 网关与 MCP
- **中文**：
  - **Connectors Runtime**（[`core/connectors/`](../core/connectors)）：独立 Rust 运行时，通过 `dlopen` 动态加载编译为 `.so`/`.dylib` 的 Rust Sink/Source 插件，内置数据转换（Transforms）与原子状态持久化。
  - **Kafka Gateway**（[`gateways/kafka/`](../gateways/kafka)）：Kafka 协议兼容层，监听 Kafka 端口并将请求桥接到 Iggy，让现有 Kafka 客户端与监控工具（如 `kcat`、Java/Python 客户端、`kminion`、Burrow）平滑接入。
  - **MCP Server**（[`core/ai/mcp/`](../core/ai/mcp)）：原生实现 Model Context Protocol，为 LLM/Agent 提供实时流式上下文。
- **English**:
  - **Connectors Runtime** ([`core/connectors/`](../core/connectors)): Standalone Rust runtime that dynamically `dlopen`s statically typed Rust Sink/Source plugins (`.so`/`.dylib`) with built-in transforms and atomic state persistence.
  - **Kafka Gateway** ([`gateways/kafka/`](../gateways/kafka)): A Kafka wire-protocol listener bridging standard Kafka clients and tooling (`kcat`, Java/Python clients, `kminion`, Burrow) to Iggy.
  - **MCP Server** ([`core/ai/mcp/`](../core/ai/mcp)): Native Model Context Protocol server exposing streaming data to LLMs and AI agents.

---

## 3. Apache Iggy vs. Apache Kafka 核心差异 / Key Differences from Apache Kafka

| 维度 / Dimension | Apache Iggy | Apache Kafka |
| --- | --- | --- |
| **实现语言与运行时**<br/>**Language & Runtime** | **Rust**（无 GC），Thread-per-Core 无共享架构，`compio` + `io_uring` | **Java / Scala (JVM)**，多线程池模型，依赖 OS Page Cache 与 NIO (`epoll`) |
| **性能与资源特征**<br/>**Performance & Footprint** | 极低内存/CPU 占用，微秒级稳定 p99+ 尾延迟，单机可达 5000+ MB/s（数百万 msg/s） | 高吞吐成熟稳定，但受 JVM GC 停顿与 Page Cache 抖动影响，资源开销与调优成本较高 |
| **共识与复制协议**<br/>**Consensus & Replication** | **VSR（Viewstamped Replication）** 统一管理元数据与每个分区的强一致 Quorum 复制 | **KRaft（Raft 变体）** 管理元数据；分区数据采用 **Leader/Follower + ISR（In-Sync Replicas）** 异步拉取复制 |
| **数据层级与多租户**<br/>**Data Model & Multi-tenancy** | 4 层：**`Stream -> Topic -> Partition -> Segment`**，`Stream` 原生提供多租户命名空间、独立加密与权限边界 | 3 层：**`Topic -> Partition -> Segment`**，扁平命名空间（多租户通常靠前缀/ACL/多集群模拟） |
| **传输协议**<br/>**Transport Protocols** | 原生内置 **4 种协议**：TCP 自定义二进制、**QUIC**、**WebSocket**、**HTTP REST**（均支持 TLS） | 单一 **Kafka 自定义 TCP 二进制协议**（HTTP 需额外部署 REST Proxy） |
| **持久化与确认语义**<br/>**Durability Semantics** | Topic 级独立配置 `durability` 和 `consumer_offset_durability`（`replicated` vs `persisted`） | 生产端 `acks=0/1/all` 配合 `min.insync.replicas`，通常依赖 OS Page Cache 刷盘而非每次 `fsync` |
| **消费模式**<br/>**Polling & Consumption** | 支持按 **Offset、Timestamp、First/Last N、Next N** 拉取；支持独立 Consumer 和 Consumer Group | 主要基于 Consumer Group（Classic / KIP-848）按 Offset 拉取（支持通过 `offsetsForTimes` 查时间戳） |
| **水平扩展与副本分布**<br/>**Horizontal Scaling** | **演进中（RFC-2）**：当前每个节点存全量分区，仅均衡 Primary 角色；在线扩缩容与分区迁移正在建设 | **高度成熟**：支持数百节点水平扩展、自定义副本因子、分区重分配（Reassignment）、Cruise Control |
| **分层存储与跨区域复制**<br/>**Tiered Storage & Geo** | **积极推进中（RFC-1 & Geo Topics）**：内置 S3/磁盘归档；原生 compio 对象存储分层与跨 DC Geo Topic 正在合入 | **成熟生态**：KIP-405 Tiered Storage、MirrorMaker 2、Confluent Cluster Linking |
| **压缩 / 事务 / 压缩清理**<br/>**Compression / Txn / Compaction** | 服务端消息压缩**尚未实现**（`#18`）；**不支持**跨分区事务 / EOS 与 Log Compaction | 完整支持 LZ4/Snappy/Zstd/Gzip 压缩、幂等与事务（EOS）、Log Compaction |
| **连接器与流处理生态**<br/>**Connectors & Ecosystem** | Rust FFI 动态插件（16 Sinks + 6 Sources），轻量低开销；无内置流计算引擎；提供 **Kafka 网关**与 **MCP** | 极其庞大的生态：Kafka Connect（数百插件）、Kafka Streams、Flink/Spark 深度集成、Schema Registry |
| **部署与运维成熟度**<br/>**Deployment & Maturity** | **单二进制部署**（零外部依赖）；但目前**不支持滚动升级（Rolling Upgrade）**，协议与存储格式仍在快速演进（0.10.x） | 部署与调优较重，但具备**滚动升级**、严格向后兼容的 Wire Protocol 与十余年大规模生产验证 |

### 核心选型洞察 / Key Takeaway
- **中文**：Iggy 的核心优势在于**极致的性能密度（性能/硬件成本比）、亚毫秒尾延迟、单二进制极简部署、多协议原生支持（尤其是 QUIC/WS/HTTP）以及统一的 VSR 共识模型**。但它目前处于 **0.10.x 快速演进期**，在在线水平扩缩容、滚动升级、服务端压缩、事务/EOS 及生态广度上仍在追赶 Kafka（并通过 Kafka Gateway 降低迁移门槛）。
- **English**: Iggy excels in **performance-per-core efficiency, predictable microsecond-range tail latency, single-binary simplicity, native multi-protocol access (TCP/QUIC/WS/HTTP), and unified VSR consensus**. However, as a fast-moving **0.10.x** platform, it is still building out online horizontal scaling, rolling upgrades, server-side compression, and broader ecosystem parity (while offering a Kafka Gateway to ease adoption).

---

## 4. 当前已实现的功能 / Currently Implemented Features

### 4.1 核心流引擎与存储 / Core Streaming & Storage
- **持久化追加日志 / Persistent Append-Only Log**：`Stream -> Topic -> Partition -> Segment`，支持按时间/大小的保留策略（Retention & Message Expiry）与自动清理。
- **多样化拉取与消费组 / Flexible Polling & Consumer Groups**：按 Offset、Timestamp、First/Last N、Next N 拉取；服务端消费位点存储；Consumer Group 分区均衡与自动/手动提交；支持外部消费组位点（供 Kafka Gateway 使用）。
- **数据完整性与去重 / Deduplication & Encryption**：服务端消息去重；可选客户端与服务端 **AES-256-GCM 加密**（服务端支持按 Stream 独立数据密钥 + 两阶段密钥轮换）；消息头（Message Headers）。
- **备份与归档 / Backup & Archiving**：支持将已封存的 Segment 归档到本地磁盘或 S3 兼容对象存储。
- **元数据变更流 / Metadata Change Log**：支持具备 `manage_servers` 权限的客户端通过 `metadata.changes` / `GET /metadata/changes` 订阅集群元数据变更。

### 4.2 集群与共识 / Clustering & Consensus
- **VSR 集群模式 / Native VSR Clustering**：同一二进制支持单机与多节点集群，自动 Leader 选举与 Quorum 提交。
- **Partition Primary 自动均衡 / Primary Balancing**：健康节点集合稳定后自动将各分区 Primary 角色均匀分布。
- **HTTP 请求转发与背压 / HTTP Relay & Backpressure**：非主节点收到 HTTP 读写请求时，通过 HMAC-SHA256 签名中继转发至对应分区 Primary，并具备并发限流与重试语义（503 vs 502/504）。
- **确定性仿真器 / Deterministic Simulator**：[`core/simulator/`](../core/simulator) 支持单线程故障注入与不变量检查。

### 4.3 安全与多租户 / Security & Multi-Tenancy
- **认证与鉴权 / AuthN & AuthZ**：基于用户名/密码（Argon2 哈希）、**Personal Access Tokens (PAT)**、HTTP JWT（含外部 Trusted Issuers）及细粒度全局/Stream/Topic 级权限控制。
- **全协议 TLS / TLS Everywhere**：TCP、QUIC、WebSocket、HTTPS 均支持 TLS。
- **跨连接会话绑定 / Session Binding**：支持 `BindSession` 跨连接共享逻辑会话与重试回执保护。

### 4.4 多语言 SDK / Client SDKs
- **已发布 / Published (6)**：Rust、C# (.NET)、Java、Python、Node.js (TypeScript)、Go。
- **开发中 / WIP (3)**：C++、PHP、Swift（均在 [`foreign/`](../foreign) 目录下活跃推进）。

### 4.5 Connectors 生态 / Connectors Ecosystem
位于 [`core/connectors/`](../core/connectors)，支持 TOML 本地配置与远程 HTTP 配置中心、Prometheus 指标、OpenTelemetry 日志与链路追踪，以及字段增删改等内置 Transforms：
- **16 个 Sink 插件 / 16 Sinks**：`bigquery`, `clickhouse`, `delta` (Delta Lake), `doris` (Apache Doris), `elasticsearch`, `http`, `iceberg` (Apache Iceberg), `influxdb`, `meilisearch`, `mongodb`, `postgres`, `quickwit`, `rabbitmq`, `redshift`, `s3`, `stdout`, `surrealdb`（共 17 个目录，含调试用 `stdout`）。
- **6 个 Source 插件 / 6 Sources**：`elasticsearch`, `http`, `influxdb`, `mqtt`, `postgres`, `random`。

### 4.6 Kafka 协议网关 / Kafka Gateway (`gateways/kafka`)
- **已接通 Iggy 桥接（`IGGY_KAFKA_BRIDGE_ENABLED=true`）**：`Produce`, `Fetch`, `ListOffsets`, `Metadata`, `CreateTopics`, `DeleteTopics`, `CreatePartitions`, `DescribeConfigs`, `AlterConfigs`, `IncrementalAlterConfigs`, `InitProducerId`。
- **真实消费组协调 / Real Consumer Groups**：`FindCoordinator`, `JoinGroup`, `Heartbeat`, `LeaveGroup`, `SyncGroup`, `DescribeGroups`, `ListGroups`, `OffsetCommit`, `OffsetFetch`, `DeleteGroups`, `OffsetDelete`（位点持久化到 Iggy）；支持 `kminion` / Burrow 监控。
- **安全特性 / Security**：支持 `PLAINTEXT`, `SSL`（含 mTLS 客户端证书映射）, `SASL_PLAINTEXT`, `SASL_SSL`（SASL/PLAIN）。
- **明确限制 / Current Limitations**：仅提供 **at-least-once**（幂等 Producer 仅分配 ID 未去重）；**不支持事务**（且明确不计划支持）；仅支持 Classic 消费组协议（不支持 KIP-848）；多网关模式下组协调集中在最低 Node ID 节点内存。

### 4.7 运维、AI 与基准测试工具 / Ops, AI & Benchmarking
- **CLI (`iggy-cli`)**：交互式/命令行管理工具，支持 Stream/Topic/Partition/User/PAT/Message/Timestamp Poll 等操作。
- **Web UI (`web/`)**：管理控制台（支持独立 Docker 镜像 `apache/iggy-web-ui`）。
- **MCP Server (`core/ai/mcp`)**：为 LLM 提供实时流上下文访问。
- **Benchmark 平台 (`core/bench/`)**：内置 `iggy-bench` 压测工具与公开可对比的 Dashboard（`benchmarks.iggy.apache.org`）。
- **容器化与 K8s**：官方 Docker 镜像（`latest`/`edge`）与 Helm Chart（[`helm/charts/iggy/`](../helm/charts/iggy)）。

---

## 5. 之后的重点方向与社区主要优先级 / Future Focus & Current Community Priorities

通过对 `apache/iggy` 当前最新合并 PR（2026 年 12 月）和核心 Tracking Issue / RFC 的分析，社区的研发重心高度集中在以下 **7 个明确方向**（按优先级排序）：

Based on active RFCs, tracking issues, and recently merged PRs (Dec 2026), community priorities are tightly organized around **7 major tracks**:

### P0 — 三大核心 RFC 与跨区域复制 / Core Architectural RFCs & Geo-Replication

1. **RFC-1: 分层存储（Tiered Storage）— `#4686`**
   - **中文**：将已封存的本地 Segment 自动上传至对象存储（优先 S3 及兼容存储，同一抽象下支持 GCS/Azure Blob），通过本地 Chunk Cache 透明服务历史数据读取，且不改变客户端语义。
   - **关键设计**：分区 Primary 上传后向独立的分区控制日志提交 `tiered_up_to_offset` 水位；各副本按本地保留策略淘汰旧文件但保留轻量本地标记（索引查询不走网络）；使用 **Iggy 自研的 `compio` 原生 HTTP 传输与轻量签名器**，避免在 Server 中引入第三方存储库或 Tokio 运行时。
   - **English**: Offload sealed segments to object storage (S3 first, then GCS/Azure) served transparently via a local chunk cache. Uses a replicated `tiered_up_to_offset` floor in a partition control log, local markers for zero-network offset/timestamp lookup, and a `compio`-native HTTP transport (zero Tokio dependency in `iggy-server`).

2. **跨数据中心 Geo Topics（Geo-Replication over Object Storage）— `#4958`（近期最活跃开发方向！）**
   - **中文**：基于对象存储实现跨数据中心集群的数据复制。近期（2026-12）连续合入 `#5182`、`#5221`、`#5232`、`#5235`（支持 IAM Assumed Role 读取对端 Bucket、对象存储内直接服务端拷贝 Segment、按 Topic 粒度选择 `keep_copy`）。
   - **模式设计**：引入独立的 `geo` Topic 类型，包含两种模式：`geo`（先上传对象存储，共识仅携带对象指针）与 `geo_tiered`（先本地 VSR 复制，后上传对象存储）。
   - **English**: Cross-datacenter cluster replication via object stores—currently the most actively landing feature area (Dec 2026 PRs `#5182`, `#5221`, `#5232`, `#5235`). Introduces a dedicated `geo` topic type with two modes: `geo` (upload-first, consensus carries pointers) and `geo_tiered` (replicate-first, upload-later).

3. **RFC-2: 在线水平扩缩容与动态成员变更（Horizontal Scaling）— `#5110`**
   - **中文**：突破当前“所有节点存全量分区”的限制，支持集群在运行中**在线添加、移除、替换节点**（例如 3 节点 3 副本扩容到 5 节点仍保持 3 副本），并实现分区副本迁移与平滑交接（无投票追赶 -> 最终点提交 -> 切主 -> 安全退盘）。同时规划**滚动升级（Rolling Upgrades）**验证。
   - **English**: Move beyond the "every node stores every partition" model by enabling online node add/remove/replace with configurable replication factor, non-voting catch-up, clean handover, safe disk retirement, and rolling-upgrade testing across all 9 SDKs.

4. **RFC-3: 全语言 SDK 一致性测试套件（SDK Conformance Suite）— `#5120`**
   - **中文**：构建统一的 YAML 测试语料库 + Rust 编排器（`iggy-conformance`）+ 故障注入 TCP 代理（模拟丢包/丢失回执等边界场景），覆盖全部 9 种语言 SDK，逐步替代分散的 `bdd/` 测试并消除各语言 SDK 与 Rust SDK 的行为差异（原型阶段在 55 个用例中发现了 39 处跨语言不一致）。同时推进 Python (`#3893`)、PHP (`#3302`)、C++ (`#2100`)、Swift (`#4001`) 的 API 对齐。
   - **English**: A unified YAML test corpus, Rust orchestrator (`iggy-conformance`), and fault-injecting TCP proxy validating all 9 SDKs against canonical behavior (the prototype caught 39 cross-SDK divergences across 55 tests), gradually replacing `bdd/` while closing feature parity gaps in Python, PHP, C++, and Swift.

---

### P1 — 生态兼容、存储性能与稳定性加固 / Compatibility, Performance & Hardening

5. **Kafka Gateway 协议对齐与生产化 — `#3560`, `#4527`, `#4508`, `#4531`**
   - **中文**：补齐更高版本的 Kafka Wire Protocol 与 Topic IDs、兼容主流框架发出的 Topic 配置、建立 CI 多客户端兼容性矩阵（`librdkafka` / Java / Python / Go 等），让 Kafka 用户可以更平滑地评估与迁移到 Iggy。
   - **English**: Newer Kafka protocol versions & topic IDs, framework topic-config compatibility, and an automated CI client compatibility matrix.

6. **磁盘读取性能、Direct I/O 与服务端压缩 — `#4174`–`#4179`, `#1420`, `#18`**
   - **中文**：
     - **磁盘轮询（Disk Polling）专项优化（`#4174`–`#4179`）**：排查并发写入下的尾延迟抖动、重复批次校验与记录扫描开销、小响应的过度读取问题。
     - **Direct I/O（`#1420`）**：绕过内核 Page Cache，实现更可控的内存与 I/O 延迟。
     - **服务端消息压缩（`#18`）**：长期高关注度需求，目前 Topic 压缩字段仅为预留。
   - **English**:
     - **Disk Polling Performance (`#4174`–`#4179`)**: Eliminating tail-latency spikes under concurrent writes, redundant batch verification/scanning, and excess read bytes.
     - **Direct I/O (`#1420`)**: Bypassing the kernel page cache for deterministic memory and I/O behavior.
     - **Server-side Compression (`#18`)**: Implementing wire/disk compression (currently reserved).

7. **集群鲁棒性、CLI 体验与数据治理 — `#4942`, `#4950`, `#4445`–`#4462`, `#2207`**
   - **中文**：
     - 完善仿真器对 Partition WAL Checkpoint 的支持（`#4942`），修复优雅重启与清理交互、节点健康状态上报（`#4498`）及多分区切主抖动（`#4436`）等边界问题，引入 `cargo-mutants` 变异测试提升质量。
     - 补强 `iggy-cli`（消费者组 Lag 展示、Offset 重置、Follow 模式、JSON/Raw 输出、Connectors 管理命令）及发布预编译二进制/插件包（`#4038`）。
     - 远期规划：Schema Registry（`#2207`）、外部鉴权回调（`#3929`）以及更多连接器（如 Spark Structured Streaming Source `#4127`）。
   - **English**:
     - Consensus/cluster hardening (simulator WAL checkpoints `#4942`, accurate node health `#4498`, primary-divergence routing `#4436`, mutation testing via `cargo-mutants`).
     - CLI polish (lag inspection, offset reset, follow mode, JSON output, connectors commands) and downloadable release binaries (`#4038`).
     - Longer-term governance & ecosystem: Schema Registry (`#2207`), external auth callouts (`#3929`), and additional connectors (e.g., Spark Structured Streaming `#4127`).

---

## 6. 代码导航 / Codebase Navigation

如果你想进一步阅读源码，建议按以下顺序切入：

| 模块 / Module | 路径 / Path | 职责说明 / Responsibility |
| --- | --- | --- |
| **服务器入口与配置** | [`core/server/`](../core/server) | `iggy-server` 启动、配置、HTTP/TCP/QUIC/WS 接入与升级说明（[`README.md`](../core/server/README.md)） |
| **Shard 运行时** | [`core/shard/`](../core/shard) | Thread-per-Core 事件循环、请求路由、Shard 间分发 |
| **VSR 共识引擎** | [`core/consensus/`](../core/consensus) | Viewstamped Replication 状态机、View Change、Quorum 提交 |
| **元数据状态机** | [`core/metadata/`](../core/metadata) | Shard 0 单写者元数据 STM 与 `left-right` 读镜像 |
| **分区与存储引擎** | [`core/partitions/`](../core/partitions) & [`core/journal/`](../core/journal) | WAL、Segment 追加写、索引与磁盘轮询 |
| **确定性仿真器** | [`core/simulator/`](../core/simulator) | 单线程确定性集群故障测试框架（[`README.md`](../core/simulator/README.md)） |
| **二进制协议** | [`core/binary_protocol/`](../core/binary_protocol) | 零拷贝线协议定义 |
| **Connectors 运行时** | [`core/connectors/`](../core/connectors) | 动态 FFI 插件宿主、SDK、16+ Sinks & 6 Sources（[`README.md`](../core/connectors/README.md)） |
| **Kafka 协议网关** | [`gateways/kafka/`](../gateways/kafka) | Kafka Wire 监听器、桥接映射与消费组协调（[`README.md`](../gateways/kafka/README.md)） |
| **多语言 SDK** | [`core/sdk/`](../core/sdk) & [`foreign/`](../foreign) | Rust 原生 SDK 及 Go/Java/C#/Python/Node/C++/PHP/Swift SDK |
