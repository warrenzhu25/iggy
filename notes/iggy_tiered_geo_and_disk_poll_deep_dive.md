# Apache Iggy 深度专题：Tiered Storage / Geo Topics 架构设计与磁盘读取性能优化
# Apache Iggy Deep Dive: Tiered Storage, Geo Topics & Disk Polling Performance Optimization

> **说明 / Scope**：本篇聚焦两个当前最核心的系统工程专题，提供中英文对照解析：
> 1. **Part I**：Tiered Storage（RFC-1 `#4404` / `#4686`）与 Geo Topics 跨数据中心复制（`#4958` 及近期已合入的 `#4831`–`#5235` 系列）
> 2. **Part II**：磁盘读取（Disk Polling）全链路性能优化全景（`#4174`–`#4179` + `#1420` Direct I/O），并衔接你已完成的 `#4177` / `#4178` 实测结论

---

## Part I: Tiered Storage (RFC-1) & Geo Topics 深度设计

### 1.1 设计哲学与核心权衡 / Design Philosophy & Trade-offs

**中文**
在云原生消息队列领域，对象存储集成通常有三条路线：
1. **Diskless / Object-Storage-First**（如 WarpStream、AutoMQ）：写入直接攒批写 S3，无本地持久化日志，依赖外部协调器定序（写延迟通常数百毫秒）。
2. **Local Log + Async Tiering**（如 Kafka KIP-405）：本地日志负责低延迟写入与复制，Segment 封存后再异步上传对象存储，本地按策略淘汰旧段。
3. **Hybrid Cloud Topics**（如 Redpanda Cloud Topics）：写入直接落对象存储确认，本地共识日志只记录对象指针。

**Apache Iggy 的选择非常清晰且务实**：
- **Tiered Storage (RFC-1)** 走路线 2（**Local VSR Log + 封存后异步上传**）：因为 Iggy 的核心卖点是亚毫秒尾延迟，且 VSR 已经完成了定序与复制，写入 ACK **绝不等待对象存储**。
- **Geo Topics (`#4958`)** 则在同一套对象存储抽象、Bucket 布局和缓存之上，进一步支持两种跨区模式：
  - `geo` 模式（类似路线 3）：**先上传对象存储，VSR 共识只携带上传对象的指针**；
  - `geo_tiered` 模式（类似路线 2 延伸）：**先本地 VSR 复制，后异步上传对象存储**。
- **零 Tokio 污染原则**：`iggy-server` 全程运行在 `compio` + `io_uring` 上，**不引入 Tokio 运行时，也不引入第三方重型对象存储 SDK**，而是基于已有的 `compio` 原生 HTTP 客户端（`cyper`）+ 自研轻量签名器支持 S3/兼容存储（MinIO/R2/Ceph）、GCS、Azure Blob 和本地 `fs` 后端。

**English**
Iggy deliberately separates local ultra-low-latency streaming from object-storage-backed infinite retention and cross-DC replication:
- **Tiered Storage (RFC-1)** uses a **replicated local VSR log + async offload of sealed segments**. Write acknowledgements never wait on object storage.
- **Geo Topics (`#4958`)** builds directly on the same tier service, bucket layout, and cache, introducing two modes: `geo` (upload-first, consensus carries object pointers, similar to Redpanda Cloud Topics) and `geo_tiered` (replicate-first, upload-later).
- **Zero-Tokio Server Invariant**: Object-store access uses an Iggy-owned abstraction over `cyper` (`compio`-native HTTP) with lightweight per-provider signers (S3/S3-compatible, GCS, Azure Blob, `fs`), keeping Tokio and third-party storage SDKs out of `iggy-server`.

---

### 1.2 Tiered Storage 架构与数据流 / Tiered Storage Architecture & Data Flow

```mermaid
flowchart TB
    subgraph Primary["Partition Primary (Shard N)"]
        WAL["Active Segment + VSR Data Log<br/>(Hot Writes & Resident Reads)"]
        Seal["Segment Sealed (Read-Only)"]
        TierSvc["Per-Shard Tier Service<br/>(cyper / compio HTTP)"]
        SMLog["Partition State-Machine Log<br/>(Commits tiered_up_to_offset)"]
        Cache["In-Memory Chunk Read Cache"]
        Marker["Local Marker Files<br/>(No network for offset/time lookup)"]
    end

    subgraph Follower["Partition Follower"]
        FMarker["Local Marker + Evict Local .log<br/>(under local retention policy)"]
        FSMLog["Apply tiered_up_to_offset<br/>& TruncatePartition watermark"]
    end

    subgraph ObjStore["Object Store (S3 / GCS / Azure / fs)"]
        Identity["Store Identity Object (cluster_uid)"]
        SegObj["{prefix}/{s}/{t}/{p}/{rev}/{offset:020}.log & .index<br/>(Immutable + User Metadata)"]
        Manifest["{prefix}/meta/{s}/{t}/{p}/{rev}/manifest.bin"]
    end

    WAL --> Seal
    Seal -->|"1. Async Upload .log + .index"| TierSvc
    TierSvc -->|"2. PUT immutable objects"| SegObj & Manifest
    TierSvc -->|"3. Commit floor"| SMLog
    SMLog -->|"VSR Replicate"| FSMLog
    FSMLog --> FMarker
    Marker -.->|"Cold Poll: 1 Range GET"| Cache
    Cache <-->|"Read missing chunks"| SegObj
```

#### 核心机制拆解 / Key Mechanisms

1. **不可变对象布局与防误覆盖守卫（Object Layout & `cluster_uid` Guard）**
   ```text
   {prefix}/{stream_id}/{topic_id}/{partition_id}/{created_revision}/{start_offset:020}.log
   {prefix}/{stream_id}/{topic_id}/{partition_id}/{created_revision}/{start_offset:020}.index
   {prefix}/meta/{stream_id}/{topic_id}/{partition_id}/{created_revision}/manifest.bin
   ```
   - **中文**：由于删除重建会复用 `stream_id`/`topic_id`/`partition_id`，路径中嵌入集群唯一的 `created_revision` 区分分区代际（Incarnation）；对象一旦写入完全不可变（加密流直接上传与磁盘相同的密文）；`.log` 对象的 User Metadata 携带 offsets、timestamps、size 与 checksum，仅靠 `LIST + HEAD` 即可无下载重建元数据。
   - **防脑裂/防误指 Bucket 保护（`#4880`）**：启动时校验 Bucket 内的 Store Identity 对象（绑定元数据变更日志首条提交的 `cluster_uid`，而非可重复的 `cluster_id`）。若新集群或空盘重建集群误指向已有数据的 prefix，节点直接拒绝读写，杜绝覆盖历史数据。
   - **English**: `created_revision` prevents key collisions across reused IDs. Objects are immutable (encrypted streams store identical ciphertext). User metadata on `.log` enables metadata rebuild via `LIST + HEAD`. A `cluster_uid` store-identity object prevents another cluster from accidentally overwriting or deleting an occupied prefix.

2. **分区状态机日志（Partition State-Machine Log）与双保留策略**
   - **中文**：
     - Primary 上传完封存段后，在分区共识组的**状态机日志**（与数据日志共享 op 序列但不存消息载荷）中提交 `tiered_up_to_offset` 水位，复制到所有副本。
     - 各副本独立根据 **本地保留策略（Local Retention）** 淘汰已上传的本地 `.log`，并在本地保留轻量 **Local Marker**。因此，**Offset 与 Timestamp 定位完全在本地完成，不触发任何网络请求**。
     - **全局总保留策略（Total Retention）** 由 Primary 统一计算本地+远端数据，通过现有的 `TruncatePartition` 水位复制执行清理。
   - **English**:
     - After uploading a sealed segment, the primary commits `tiered_up_to_offset` to the partition's state-machine log (sharing the consensus op sequence without message bytes).
     - Each replica evicts local `.log` copies under its per-topic local retention policy while keeping a tiny local marker—so offset/timestamp resolution **never touches the network**.
     - Total retention is evaluated by the primary over local + remote segments via `TruncatePartition`.

3. **冷数据读取与缓存（Cold Reads & In-Memory Chunk Cache）**
   - **中文**：客户端完全无感知。读热数据走内存/本地磁盘；读远端分层数据时，命中内存 Chunk Cache 为 **0 次网络请求**，未命中仅需 **1 次小范围 Range GET**（若本地 `.index` 也被淘汰则为 2 次）。
   - **English**: Transparent to clients. Warm reads hit the in-memory chunk cache (0 object-store calls); cold reads need 1 small range GET (2 if `.index` was also evicted).

---

### 1.3 Geo Topics 跨数据中心复制设计 / Geo Topics Cross-DC Architecture

Geo Topics 是近期（2026 年 11–12 月）`apache/iggy` 合入最密集的子系统（已关闭 `#4957`、`#4959`、`#4964`、`#4982`、`#4983`、`#4997`、`#5000`、`#5010`、`#5012`、`#5024`，近期继续合入 `#5182`、`#5221`、`#5232`、`#5235`）：

```mermaid
flowchart LR
    subgraph DC_A["Cluster A (Origin DC)"]
        TopicA["Geo Topic (normal write path)<br/>mode: geo or geo_tiered"]
        PubA["Publish Topic Metadata,<br/>Manifests & Offsets"]
    end

    subgraph BucketA["Cluster A Object Store"]
        DataA["Segments + Manifests<br/>+ Consumer Positions"]
    end

    subgraph DC_B["Cluster B (Peer DC)"]
        FollowB["Peer Follower<br/>(IAM Assumed Role #5182)"]
        ShadowB["Read-Only Shadow Stream<br/>__shadow_{origin}_{stream}"]
        KeepCopy["Optional keep_copy (#5221/#5232/#5235)<br/>Server-side Bucket Copy"]
        ClientB["Iggy SDK / Kafka Gateway (#5024)<br/>Seamless Failover Read"]
    end

    subgraph BucketB["Cluster B Object Store"]
        DataB["Local Replicated Segments"]
    end

    TopicA --> PubA --> DataA
    DataA -->|"Follow manifests (#4983)"| FollowB
    FollowB --> ShadowB --> ClientB
    DataA -.->|"Server-side copy (#5232)"| KeepCopy --> DataB
```

- **中文核心特性**：
  1. **只读 Shadow Streams（`#4982`）**：Cluster B 自动发现对端发布的 Geo Topic，通过本地元数据共识创建只读影子流 `__shadow_{origin}_{stream}`（保留源端 Topic/Partition ID），服务端严格拒绝客户端向影子流写入/修改/删除。
  2. **跨区消费位点同步（`#5012`）**：同时同步三类读者的消费进度——**Iggy 消费组**、**Kafka 消费组（`kafka.cg.<group>` 外部位点）**以及**普通独立消费者（Plain Consumer）**。冲突合并规则为：`higher reset wins, then higher offset`，保证跨 DC 故障切换后不从头重放。
  3. **多桶容灾与零带宽拷贝（`#5182`, `#5221`, `#5232`, `#5235`）**：支持通过 IAM Assumed Role 跨账号读对端 Bucket；开启 `keep_copy` 后（支持按 Topic 过滤），可将对端数据复制到本集群 Bucket，且当对象存储支持时直接使用**服务端内拷贝（Server-Side Copy）**，避免数据经由 Iggy 节点中转。
  4. **Kafka 网关打通（`#5024`）**：Kafka 客户端可直接通过 `iggy-gateway-kafka` 消费 Geo Topics 与 Shadow Streams。
- **English Highlights**:
  1. **Read-Only Shadow Streams (`#4982`)**: Peers discover published geo topics and materialize read-only `__shadow_{origin}_{stream}` streams via local metadata consensus, rejecting client mutations.
  2. **Cross-DC Offset Sync (`#5012`)**: Carries positions for Iggy consumer groups, Kafka groups (`kafka.cg.<group>`), and plain consumers (`higher reset wins, then higher offset`).
  3. **Cross-Bucket Resilience (`#5182`, `#5221`, `#5232`, `#5235`)**: Supports IAM assumed-role reads and per-topic `keep_copy` with store-native server-side segment copies.
  4. **Kafka Gateway Support (`#5024`)**: Kafka clients can transparently consume geo topics and shadow streams.

---

## Part II: 磁盘读取性能优化全景 / Disk Polling Performance Optimization (`#4174`–`#4179` & `#1420`)

### 2.1 问题全景：5 阶段链路与 6 个子课题 / The 5-Stage Pipeline & 6 Optimization Tracks

在 Iggy 的 **Thread-per-Core (`compio` + `io_uring`)** 模型中，未命中内存常驻区（Resident）的历史读取必须走 **Off-pump 异步磁盘读取路径**。任何一个环节的放大或抖动都会直接拉高单核 CPU 占用与 p99/p99.9 尾延迟：

```mermaid
flowchart LR
    S1["1. Dispatch & Reserve<br/>PollCompletionLane<br/>(#4179 Task Cost)"] --> S2["2. io_uring Chunk Read<br/>Default 1 MiB Chunk<br/>(#4175 Read Amp / #1420 Direct I/O)"]
    S2 --> S3["3. Decode & xxHash<br/>Full Batch Verify + Scan<br/>(#4176 Repeated Verify)"]
    S3 --> S4["4. PollCompletionLane<br/>Wait for Owner Pump<br/>(#4177 Drain / #4178 Tail)"]
    S4 --> S5["5. Owner Accept & Reply<br/>Validate + Commit<br/>(1-8 µs)"]
```

结合社区 `#4174` 总单、历史 Profile 数据以及 `iggy_4177_4178_investigation.md`（见 `notes/4177-4178-investigation` 分支）中在原生 64 核 Linux 7.1.6 上跑出的精确 5 阶段拆解，各子课题的瓶颈权重与优化价值一目了然：

| Issue | 聚焦环节 / Target Stage | 核心瓶颈机理 / Root Cause | 实测 / Profile 量化信号 / Measured Signal | 优化优先级与方向 / Priority & Direction |
| --- | --- | --- | --- | --- |
| **`#4175`** | **阶段 2：磁盘读取大小**<br/>`DiskReadPlan::read_disk` | 默认按 **1 MiB** 固定 chunk 读取（受限于剩余持久化字节），完全不参考请求的 `message_count`；小消息单条拉取导致严重读放大与内核拷贝（`__arch_copy_to_user`） | 历史 profile：`__arch_copy_to_user` 占 **46–62 µs/poll**；你本地实测 `avg_req=608 KB / avg_srv=560 B`（**1,086 倍读放大**，`1.50` 次 chunk read/poll） | **最高 ROI（P0）**：结合 `.index` 稀疏索引精确估算字节范围，按需缩小初始 read chunk，避免无意义的 1 MiB 分配与跨内核拷贝 |
| **`#4176`** | **阶段 3：批次校验与扫描**<br/>`walk_disk_chunk` & `select_batch_slice` | 即使只需 1 条消息，也必须解码并 **xxHash 校验整个 Batch**，再线性扫描定位目标记录；相邻小 poll 会**反复读取并重复校验同一个 Batch** | 历史 profile：checksum/hash 占 **100–110 µs/poll**（最大单一 CPU 消耗）；你的 `c16` 实测单核 CPU 彻底打满在 `read_io_us` | **最高 ROI（P0）**：为最近已校验的磁盘 Batch 引入轻量读缓存 / 共享已校验批次切片（与 RFC-1 内存读缓存高度协同！），避免相邻 poll 重复 hash |
| **`#4178`** | **并发写下的尾延迟**<br/>Segment Rotation + Storage | 并发 50 MB/s 写下存在两类尾延迟：(1) 每 ~335 ms 的 **Segment Rotation**（16 MiB / 50 MB/s）2–4 ms 尖刺；(2) 单核独占下仍存在的 **13–15 ms `read_io_us` p99.9** 尖刺；(3) 若整进程 `taskset -c 0` 会额外叠加 **3.0 ms Linux CFS 抢占** | 你的实测：独占 `shard-0` 消除 CFS 抢占后 `total_us` p99 降 **-45.8%**，但 `read_io_us` p99.9 仍有 **13–15.5 ms** | **高优先级（P1）**：隔离 Segment Rotation 封存/建新文件的阻塞路径，追踪 13–15 ms `read_io_us` p99.9 是 `io_uring` 提交/完成队列、文件系统元数据锁还是 flush 竞争 |
| **`#4177`** | **阶段 4：Owner 完成队列**<br/>`router.rs` `select_biased!` | `router.rs` 每消费 1 条极快（1–8 µs）的 completion 就 `self.cooperate().await` 让步，导致队列里其余 completion 多等一整轮 `read_poll` 同步计算 | 你的 AB/BA 实测：`K=8` 有界批量 drain 在 `c8_with_writes` 上 3/3 稳定提升（**p99 -6.29%，吞吐 +2.13%**）；在 `c16` 上因 `read_io_us` 打满单核 CPU 而持平 | **中等 ROI（P1，已验证）**：`K=8` 改动小且在非 CPU 饱和并发度下稳定降尾延迟，适合先独立提交确认，再把重心转向 `#4175`/`#4176`/`#4178` |
| **`#4179`** | **阶段 1：任务构造与装箱**<br/>`read_poll` & `Box<PollCompleted>` | 派发 detached future 时移动 `PollPlan` 以及装箱 `Box<PollCompleted>` 的拷贝/分配开销 | 历史 profile 仅 **1.8–2.0 µs/poll**，且后续已精简携带状态 | **低优先级（P2）**：大头解决前不值得为了 <2 µs 做复杂重构 |
| **`#1420`** | **底层 I/O 模式**<br/>**Direct I/O (`O_DIRECT`)** | 当前依赖 OS Page Cache，大吞吐混合读写下易受内核回写（dirty page writeback）与 Page Cache 抖动影响 | 社区长期性能规划项 | **中长期架构升级（P1/P2）**：配合 `io_uring` + 用户态自管理缓存（对齐缓冲区），彻底消除 Page Cache 不可控抖动 |

---

### 2.2 两个专题的内在交汇点 / How Tiered Storage & Disk Polling Intersect

**中文**
看似独立的两个方向，其实在**读路径架构**上高度耦合，非常适合统筹思考：
1. **统一的用户态读缓存（Unified Read Cache）**：
   - RFC-1 为 Tiered Storage 引入了 **In-Memory Chunk Read Cache** 来缓存对象存储拉回来的冷数据块；
   - `#4175`（减少 1,086x 读放大）和 `#4176`（消除相邻小 poll 对同一 Batch 的重复 xxHash 校验）本质上也需要一层**以已校验 Batch/Chunk 为粒度的局部读缓存**。两者如果共用同一套缓存抽象，不仅能加速冷读，还能把本地磁盘的小批量顺序 poll 性能提升一个数量级。
2. **Thread-per-Core 下的非阻塞契约**：
   - 无论是本地 `io_uring` 读盘还是 `cyper` 拉取 S3 对象，都在**同一颗 Shard 线程**上以 off-pump 协程执行，并通过同一个有界 `PollCompletionLane` 返回给 Owner Pump。因此 `#4177` 的有界批量 drain 与 `#4178` 的尾延迟隔离，对 Tiered Storage 冷读混合负载同样直接生效。
3. **Direct I/O（`#1420`）与 Tiered Cache 的自然演进**：
   - 当本地磁盘读切换到 `O_DIRECT` 绕过内核 Page Cache 后，用户态 Chunk Cache 就从“Tiered Storage 专属组件”自然升级为“本地热/温盘 + 远端对象存储统一的页面缓存层”（类似 ScyllaDB / Redpanda 的架构终点）。

**English**
Tiered Storage and Disk Polling converge directly on the read path:
1. **Unified User-Space Read Cache**: RFC-1 introduces an in-memory chunk cache for remote segments, while `#4175` (1,086x read amplification) and `#4176` (repeated batch xxHash) suffer from re-reading and re-verifying the same local batches. Sharing a verified chunk/batch cache solves both.
2. **Shared Off-Pump Shard Execution**: Both local `io_uring` disk reads and `cyper` object-store fetches run as off-pump tasks on the same shard thread and return via `PollCompletionLane`—so `#4177`/`#4178` scheduling and tail-latency improvements directly benefit tiered reads too.
3. **Path to Direct I/O (`#1420`)**: Once `O_DIRECT` bypasses the OS page cache, that user-space chunk cache naturally unifies local NVMe and object-store caching.

---

### 2.3 如果你要继续贡献代码，推荐切入顺序 / Recommended Contribution Path

1. **短期快速收口（基于你已有工作）**：
   - 继续推进 **`#4177`**（发布你准备好的实验报告，等分配后做 LTO 完整配对验证）和 **`#4178`**（重点抓出独占核下剩余 13–15 ms `read_io_us` p99.9 尖刺的根因——对比关闭/放大 Segment Size 看是否仍与 Segment Rotation 或 `io_uring` flush 相关）。
2. **最高性能收益（最容易出亮眼数据）**：
   - **`#4175` + `#4176`**：这两项直接对应你实测到的 **1,086x 读放大** 与 **100+ µs/poll 的重复 xxHash**，一旦优化（按稀疏索引精确收紧读取范围 + 缓存最近已校验 Batch），单核磁盘读吞吐和尾延迟都会有非常显著的提升。
3. **架构深度参与（社区最活跃主线）**：
   - 关注 **`#4686` (RFC-1 Tiered Storage)** 与 **`#4958` (Geo Topics)** 下新拆出的子 Issue，这两条线目前合入速度最快，能直接接触到 `core/partitions`、`core/shard` 和 `compio` 原生对象存储层的核心设计。
