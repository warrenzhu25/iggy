# Apache Iggy `#4177` & `#4178` 深度性能调查报告 / Technical Investigation Report

> **仓库 / Repo:** `apache/iggy` (fork: `warrenzhu25/iggy`, branch: `diag/4177-poll-stage-timestamps`)  
> **环境 / Environment:** Native Linux 7.1.6 (x86_64), 64 cores, single shard (`IGGY_SHARDING_CPU_ALLOCATION=1`)  
> **相关 Issues / Related Issues:** [#4174](https://github.com/apache/iggy/issues/4174) (Parent), [#4177](https://github.com/apache/iggy/issues/4177) (Owner completion service), [#4178](https://github.com/apache/iggy/issues/4178) (Tail latency under concurrent writes)

---

## 0. 零基础速懂 Apache Iggy / Zero-Background Iggy Primer

### 中文速成（假设你没接触过 Iggy，用 Redis / Kafka 类比秒懂）
1. **Apache Iggy 是什么？**
   * 可以把它理解为 **用 Rust 重写、追求极致低延迟的持久化消息队列（类似 Kafka）**，但内部线程模型非常像 **Redis / Seastar / ScyllaDB**。
2. **数据怎么组织？（4 层目录结构）**
   * **Stream（流） → Topic（主题） → Partition（分区） → Segment（文件段）**。
   * 每个 Partition 在磁盘上是一个追加写日志（append-only log），按大小切成多个 **Segment** 文件（比如每 `16 MiB` 一个 `.log` + 稀疏索引 `.index`）：
     * **Active Segment（活跃段）**：当前正在写入的最新段。
     * **Sealed Segment（封存段）**：写满 `16 MiB` 后封存为只读的历史段；每写满一次就发生一次 **Segment Rotation（段轮转：创建新段 + 封存旧段）**。
   * 写入时，客户端通常把多条消息打包成一个 **Batch（批次，带 xxHash 校验和）** 追加落盘。消费（**Poll**）时，即使客户端只拉 1 条消息，磁盘读路径也必须读出并校验包含该消息的完整 Batch（这就是我们测出 1,086 倍读放大的来源）。
   * 最新刚写入、还在内存环形日志里的消息叫 **Resident（内存常驻）**，读取不碰磁盘；已经刷盘淘汰出内存的消息必须走 **Disk Poll（磁盘读取路径）**。
3. **线程模型为什么像 Redis？（Thread-per-Core + `io_uring`）**
   * 传统多线程服务（如 Java/Go 常见写法）用线程池 + 锁共享数据；Iggy 和 **Redis 单线程事件循环** 很像：把所有 Partition 分片给固定数量的 **Shard**，**每个 Shard 绑定 1 颗 CPU 核，跑 1 个单线程异步事件循环（基于 `compio` + Linux `io_uring`）**，核内无锁。
   * **关键副作用（和 Redis 阻塞主线程一模一样）**：既然一个 Shard 只有 **1 条线程**，那该线程上发生的**任何同步重计算（如大 Batch xxHash 校验）、文件轮转/刷盘卡顿、或者操作系统把别的线程调度到同一颗 CPU 核抢占它（Linux CFS 抢占）**，都会让这颗核上所有正在排队的读/写请求一起卡住，直接打爆 p99 / p99.9 尾延迟！
4. **这次查的 4 个核心组件分别是什么？**
   * **Owner Pump（主循环，[router.rs](core/shard/src/router.rs)）**：Shard 线程里最核心的 `loop { select_biased! { ... } }`，按固定优先级处理：`tick`（定时共识/清理）→ `redispatch` → `inbox`（客户端写入/读请求）→ `reply_inbox` → `partition_io`（写盘完成）→ `poll_completions`（读盘完成）。
   * **Off-pump Disk Read（离泵异步读盘，[poll.rs](core/shard/src/poll.rs)）**：为了不让慢速读盘堵死主循环，owner 收到磁盘 poll 后，先拍一张只读快照（`PollPlan`），然后把 `read_poll` 协程派发给同一线程的 `compio` 调度器通过 `io_uring` 异步读盘。
   * **`PollCompletionLane`（完成通道，[completion.rs](core/shard/src/poll/completion.rs)）**：一个带容量上限（默认 `1024`）的内部有界队列。派发读盘前先预占一个槽位；读盘完成后把结果塞进这个队列，等 Owner Pump 取出做合法性校验、推进消费位点（offset）并回复客户端。
   * **`self.cooperate().await`（协作让步）**：因为 `Owner Pump` 和所有 `read_poll` 协程共享同一条线程，主循环每干一点活就调用 `cooperate().await` 主动交出 CPU，让其他协程有机会运行。但这也意味着：**如果每消费 1 条极快（2 µs）的读完成就立刻让步，队列里剩下的 10 条读完成就要多等整整一轮其他协程跑完**。

### English Primer (No Prior Iggy Background Required)
1. **What is Apache Iggy?**
   * A persistent, high-throughput message streaming broker written in Rust (Kafka-like concepts, Redis/Seastar-like execution model).
2. **Storage Hierarchy:**
   * **Stream → Topic → Partition → Segment** (`.log` data file + `.index` sparse offset index, e.g., `16 MiB` each).
   * Writes append **Batches** (groups of messages with an xxHash checksum) to the **Active Segment**. When a segment reaches `segment_size`, **Segment Rotation** seals it (read-only **Sealed Segment**) and creates a fresh segment.
   * Recent writes still in memory are served via the **Resident** fast path; older data requires a **Disk Poll**, which must read and checksum-verify full on-disk batches even if the consumer only asks for 1 message.
3. **Thread-per-Core (`compio` + `io_uring`) — The Redis Analogy:**
   * Instead of a lock-heavy thread pool, Iggy shards partitions across CPU cores: **1 Shard = 1 pinned OS thread running 1 single-threaded async event loop** (`compio` on Linux `io_uring`).
   * Just like Redis's single-threaded event loop, **anything that stalls that thread** — synchronous CPU work (batch xxHash), segment rotation/flushing, or another OS thread preempting the same core under Linux CFS (~3 ms timeslice) — immediately inflates p99/p99.9 tail latency for every concurrent reader and writer on that shard.
4. **Key Moving Parts in `#4177` & `#4178`:**
   * **Owner Pump ([router.rs](core/shard/src/router.rs)):** The shard's `select_biased!` loop prioritizing `tick` → `redispatch` → `inbox` → `reply_inbox` → `partition_io` → `poll_completions`.
   * **Off-Pump Disk Read ([poll.rs](core/shard/src/poll.rs)):** Snapshots file handles into a `PollPlan` and spawns `read_poll` on the same thread's `compio` executor so disk I/O does not hold partition borrows.
   * **`PollCompletionLane` ([completion.rs](core/shard/src/poll/completion.rs)):** Bounded lane (default capacity `1024`) tracking in-flight disk reads + queued completions waiting for owner validation and reply.
   * **`self.cooperate().await`:** Cooperative yield back to the `compio` executor so other tasks run. Yielding after every single ~2 µs completion forces remaining queued completions to wait another full round of concurrent `read_poll` CPU work.

---

## 1. 磁盘 Poll 5 阶段链路 / 5-Stage Disk Poll Pipeline

### 中文说明
Iggy 采用 **thread-per-core（每核单线程共享无锁）+ `io_uring` (`compio`)** 架构。单 shard 上的磁盘 poll 完整生命周期分为 5 个阶段：
1. **Dispatch（派发预占）**：owner pump 在 [completion.rs](core/shard/src/poll/completion.rs#L76-L95) 中向 `PollCompletionLane`（默认容量 `1024`）原子预占一个槽位，并通过 `self.bus.spawn(read_poll(...))` 派发异步读盘协程。
2. **Spawn Wait（协程启动等待）**：从派发到 `read_poll` 真正开始执行（`read_started_at - dispatched_at`）。
3. **Disk Read + Verify（读盘与校验）**：在 [poll_plan.rs](core/partitions/src/poll_plan.rs#L959-L1071) 中异步 `io_uring` 读段文件，并同步解码 + xxHash 校验整个 batch。
4. **Queue Wait（完成队列等待）**：读盘完成后结果写入 `PollCompletionLane`，等待 owner pump 在 [router.rs](core/shard/src/router.rs#L541-L556) 的 `select_biased!` 主循环中取走。
5. **Owner Acceptance（owner 验收回复）**：[poll.rs](core/shard/src/poll.rs#L518-L635) 校验 partition history、更新 consumer 进度并发送回复。

### English Summary
Iggy uses a **thread-per-core shared-nothing + `io_uring` (`compio`)** runtime. Every disk-backed poll on a shard traverses 5 stages:
1. **Dispatch & Reservation** ([completion.rs](core/shard/src/poll/completion.rs#L76-L95)): Owner pump atomically reserves a slot in `PollCompletionLane` (default capacity `1024`) and spawns `read_poll` on the shard's `compio` executor.
2. **Spawn Wait**: Time from dispatch until `read_poll` begins executing.
3. **Disk Read + Verify** ([poll_plan.rs](core/partitions/src/poll_plan.rs#L959-L1071)): `io_uring` chunk read, batch decode, and xxHash checksum verification.
4. **Queue Wait** ([router.rs](core/shard/src/router.rs#L541-L556)): Time a completed read sits in `PollCompletionLane` waiting for the owner pump's `select_biased!` loop.
5. **Owner Acceptance** ([poll.rs](core/shard/src/poll.rs#L518-L635)): History validation, progress admission, and reply send.

```mermaid
flowchart LR
    A["1. Dispatch & Reserve<br/>PollCompletionLane"] -->|"spawn_wait_us"| B["2. read_poll Start"]
    B -->|"read_io_us<br/>(io_uring + xxHash)"| C["3. Enqueue Result"]
    C -->|"queue_wait_us<br/>(waiting for pump)"| D["4. Owner Dequeue"]
    D -->|"accept_us<br/>(validate + reply)"| E["5. Reply Sent"]
```

---

## 2. Step 1：归档数据 `pr-4119` 分析 / Archived `pr-4119` Evidence Analysis (`#4178`)

### 中文说明
分析了维护者公开的 `pr-4119-final-review-evidence-2026-09-13` 中 `comparison-v3-memory-controlled/results/campaign/offset/disk-offset-writes` 原始 `polls.csv` 时间线，发现并发写（50 MB/s）下的尾延迟由**两种独立机制**叠加而成：
1. **每 ~335 ms 一次的时钟级 2–4 ms 尖刺**：在安静的 `10-baseline` 中，超过 1.2 ms 的慢请求间隔高度规律（`1009.7 ms → 1343.8 ms → 1679.7 ms → 2014.7 ms → 2349.8 ms`，间隔 `334–335 ms`），精确对应 `16 MiB segment / 50 MB/s ≈ 335.5 ms` 的 **segment rotation（段轮转/封存）**。
2. **不规则的多秒突发慢请求群**：在 `04-baseline`、`04-candidate`、`05-baseline`、`10-candidate` 中均出现过单个 decile（约 1 秒窗口）内暴增 30–46 次 `>=1 ms` 慢请求（最高 101 ms），**baseline 和 candidate 双方都会随机撞上**（导致 `pair 5` 出现 `-10.3%` 而 `pair 4 / 10` 出现 `+15.8% / +16.1%`），这直接解释了 `#4178` 宽置信区间 `[-0.62%, +7.63%]` 的成因（高度疑似 Docker Desktop VM 宿主机/内存抖动）。

### English Summary
Inspecting the raw `polls.csv` timelines from `pr-4119-final-review-evidence-2026-09-13` (`disk-offset-writes`, 50 MB/s background writes) revealed **two distinct tail mechanisms**:
1. **Clockwork 2–4 ms spikes every ~335 ms:** In quiet runs (`10-baseline`), `>=1.2 ms` spikes occur every `334–335 ms` (`1009.7 → 1343.8 → 1679.7 → 2014.7 → 2349.8 ms`), matching `16 MiB segment / 50 MB/s = 335.5 ms` **segment rotation**.
2. **Irregular multi-second bursts (30–46 `>=1 ms` polls per decile, up to 101 ms):** Occurred on *both* baseline and candidate runs (`pair 5`: `-10.3%`, `pair 4/10`: `+15.8% / +16.1%`), explaining the wide `[-0.62%, +7.63%]` p99 interval in the Docker Desktop VM campaign.

---

## 3. Step 2：原生 Linux 7.1.6 5 阶段拆解与 CFS 3 ms 抢占发现 / Native Linux 5-Stage Breakdown & CFS Preemption Discovery

在本地分支 `diag/4177-poll-stage-timestamps` 上，我们扩展了 `#[cfg(feature = "poll-diagnostics")]` 埋点（[poll.rs](core/shard/src/poll.rs)、[completion.rs](core/shard/src/poll/completion.rs)、[router.rs](core/shard/src/router.rs)），记录全部 5 阶段耗时、`PollCompletionLane` 实时深度与 `>=500 µs` pump stall。

### 关键方法学发现：同核 CFS 抢占 vs `shard-0` 独占核
| 场景 / Case | `queue_wait_us` p50 | `queue_wait_us` p99 | `queue_wait_us` p99.9 | `read_io_us` p99 | `total_us` p99 | `read_io_us` p99.9 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `c8_with_writes` (`taskset -c 0`) | 113 µs | 377 µs | 3,123 µs | 3,520 µs | 3,754 µs | 9,268 µs |
| `c8_with_writes_pin` (`taskset -c 0-3` + pin) | 109 µs | 323 µs | **734 µs (-76.5%)** | **1,391 µs (-60.5%)** | **1,589 µs (-57.7%)** | 13,002 µs |
| `c16_with_writes` (`taskset -c 0`) | 239 µs | 769 µs | 3,318 µs | 5,377 µs | 5,809 µs | 11,977 µs |
| `c16_with_writes_pin` (`taskset -c 0-3` + pin) | 219 µs | 640 µs | **775 µs (-76.6%)** | **2,766 µs (-48.6%)** | **3,150 µs (-45.8%)** | 15,454 µs |

### 中文解读
1. **CFS 3.0 ms 抢占陷阱**：沿用 `#4174` 的 `taskset -c 0 iggy-server` 会把 `shard-0` 和 `iggy-server` 进程内的非 shard 线程（`main`、监控、`io-wq`）全挤在 CPU 0 上，触发 Linux CFS `~3.0 ms` 时间片抢占，导致 `queue_wait_us` p99.9 虚高 4 倍。改用 `taskset -c 0-3` + `IGGY_SHARDING_PIN_CORES=true`（仍是 1 个 shard，但 `shard-0` 独占核）后，3 ms 假尖刺立刻消失（`-76.6%`）。
2. **各阶段真实占比（独占核 `c16_with_writes_pin`）**：
   * `spawn_wait_us` = **0 µs**（`compio` 立即执行到首个 `.await`，无派发延迟）。
   * `accept_us` = **1 µs (p50) / 8 µs (p99)**（owner 验收本身极快）。
   * `queue_wait_us` = **219 µs (p50) / 640 µs (p99) / 775 µs (p99.9)**，`max_reserved = 16`（远小于 `1024`），`p99_queue_len = 11`。成因是同一批 `io_uring` CQE 唤醒的多个 `read_poll` 协程各自同步执行 ~25–40 µs 的 xxHash 校验，叠加 `router.rs` 每消费 1 条 completion 就 `self.cooperate().await` 让出调度。
   * **`read_io_us` 是绝对主大头**：`1,006 µs (p50) / 2,766 µs (p99) / 15,454 µs (p99.9)`。配合 `read_accounting` 观测到 `avg_req=608 KB / avg_srv=560 B`（**1,086 倍读放大**，`avg_chunk_reads=1.50`），16 并发下单核 CPU 被读盘+校验彻底打满。

### English Interpretation
1. **CFS 3.0 ms Preemption Artifact:** Pinning the entire server process to CPU 0 (`taskset -c 0`, as in `#4174`) forces non-shard threads (`main`, metrics, `io-wq`) to share CPU 0 with `shard-0`, causing ~3.0 ms Linux CFS preemption stalls. Isolating `shard-0` (`taskset -c 0-3` + `IGGY_SHARDING_PIN_CORES=true`, still 1 shard) eliminates those stalls (`queue_wait_us` p99.9 `-76.6%`, `total_us` p99 `-45.8%`).
2. **True Stage Breakdown (`c16_with_writes_pin`, isolated `shard-0`):**
   * `spawn_wait_us` = **0 µs** (zero spawn scheduling overhead).
   * `accept_us` = **1 µs p50 / 8 µs p99** (owner validation is negligible).
   * `queue_wait_us` = **219 µs p50 / 640 µs p99 / 775 µs p99.9** (`max_reserved = 16 << 1024`, `p99_queue_len = 11`). Driven by batches of `read_poll` futures running ~25–40 µs CPU verification each plus `router.rs` calling `self.cooperate().await` after every single completion.
   * **`read_io_us` dominates:** `1,006 µs p50 / 2,766 µs p99 / 15,454 µs p99.9`, driven by **1,086x read amplification** (`608 KB` requested to serve `560 B` on 1,000-record batches, `1.50` chunk reads/poll) plus genuine 13–15 ms storage/rotation p99.9 spikes.

---

## 4. Step 3：有界小批量 Drain (`K=8`) 配对 AB/BA 实验 / Bounded Drain (`K=8`) Paired Experiment (`#4177`)

**改动点 / Change:** 在 [router.rs](core/shard/src/router.rs#L696-L742) 中将每次 pump turn 消费 1 条 completion 后即 `cooperate().await`，改为最多连续消费有界小批量 `POLL_COMPLETION_DRAIN_BATCH = 8` 条后再让出调度。  
**脚本 / Harness:** [run_paired.py](file:///usr/local/google/home/warrenzhu/.gemini/jetski/brain/3a67964f-d4c0-48a2-a72a-77b6a0be1a58/scratch/run_paired.py)（无埋点干净二进制，3 组 AB/BA 平衡配对，独占核 `shard-0` + 50 MB/s 并发写）。

| 场景 / Case | 指标 / Metric | `stock` | `drain8` | 变化 / Delta | 结论 / Verdict |
| --- | --- | ---: | ---: | ---: | --- |
| **`c8_with_writes`** | Throughput (msg/s) | 2,871.3 | 2,932.4 | **+2.13%** | 3/3 pairs improved |
| | p50 (µs) | 2,735.6 | 2,665.4 | **-2.57%** | 3/3 pairs improved |
| | p95 (µs) | 4,461.9 | 4,221.4 | **-5.39%** | 3/3 pairs improved |
| | **p99 (µs)** | 7,289.6 | 6,831.3 | **-6.29%** | 3/3 pairs improved |
| **`c16_with_writes`** | Throughput (msg/s) | 3,088.1 | 3,096.9 | +0.28% | Flat (CPU-bound in `read_io_us`) |
| | p50 (µs) | 5,161.5 | 5,140.2 | -0.41% | Flat |
| | p99 (µs) | 11,875.8 | 12,081.2 | +1.73% | Noise (`+9.0% / +4.7% / -7.9%`) |

---

## 5. 面试与简历亮点提炼 / Resume & Interview Talking Points

### 中文（简历要点参考）
* **深度性能诊断与尾延迟归因（Apache Iggy / Rust / `io_uring`）**：构建 5 阶段低开销时间戳诊断框架，拆解 thread-per-core 事件循环下并发磁盘读写的延迟组成；通过归档时间线分析定位每 335 ms 的 segment rotation 尖刺，并在原生 64 核 Linux 7.1.6 上隔离出同核 CFS 3.0 ms 线程抢占（修复后 `queue_wait_us` p99.9 下降 76.6%，端到端 p99 下降 45.8%）。
* **有界事件循环调度优化**：在 `select_biased!` 主循环中设计并验证有界小批量 completion drain（`K=8`），在 8 并发消费者 + 50 MB/s 并发写下实现 3/3 配对一致收益（吞吐 `+2.1%`，p95 `-5.4%`，p99 `-6.3%`），并定量证明 16 并发下真实瓶颈转移至 `read_io_us` 的 1,086x 读放大与 batch 校验。

### English (Resume Bullet Draft)
* **Tail Latency & Event-Loop Scheduling Investigation (Apache Iggy, Rust / `io_uring`):** Built feature-gated 5-stage latency instrumentation across a thread-per-core shard pump; isolated periodic 335 ms segment-rotation spikes from archived timelines and identified a 3.0 ms Linux CFS single-core preemption artifact (`-76.6%` completion queue p99.9, `-45.8%` shard p99 once `shard-0` was core-isolated).
* **Bounded Completion Drain Evaluation:** Implemented and AB/BA-benchmarked bounded completion draining (`K=8`) under 50 MB/s concurrent writes, improving 8-consumer p99 by `-6.3%` and throughput by `+2.1%` (3/3 pairs), while proving 16-consumer saturation is CPU-bound in disk read amplification (`1,086x`) rather than owner completion acceptance (`8 µs` p99).

---

## 6. 待发往 `#4177` 的英文更新草稿 / Ready-to-Post GitHub Update for `#4177`

> Quick initial findings from Step 1 (archived `pr-4119` timelines) + native Linux 7.1.6 (64-core) diagnostics on current `master` while waiting for assignment:
>
> 1. **Archived `pr-4119` `disk-offset-writes` timelines:** Two distinct tail patterns appear in `polls.csv`:
>    - Clockwork 2–4 ms spikes every **~335 ms** (matching `16 MiB segment / 50 MB/s = 335.5 ms` segment rotation).
>    - Irregular multi-second bursts (30–46 `>=1 ms` polls in one decile) hitting both baseline and candidate, which drove the wide `[-0.62%, +7.63%]` p99 CI.
>
> 2. **Native Linux 7.1.6 5-stage breakdown (`c8` and `c16` concurrent TCP consumers + 50 MB/s writes, 1 shard):**
>    - Pinning the entire server process to CPU 0 (`taskset -c 0`, matching `#4174`) introduces ~3.0 ms CFS preemption spikes from non-shard server threads sharing CPU 0. Isolating `shard-0` (`taskset -c 0-3` + `IGGY_SHARDING_PIN_CORES=true`, still 1 shard) dropped `queue_wait_us` p99.9 from **3,318 → 775 µs (-76.6%)** and shard `total_us` p99 from **5,809 → 3,150 µs (-45.8%)**.
>    - With `shard-0` isolated at `c16_with_writes`: `spawn_wait_us = 0 µs`, `accept_us` p99 = `8 µs`, `queue_wait_us` = `219 µs` p50 / `640 µs` p99 / `775 µs` p99.9 (`max_reserved = 16`, `p99_queue_len = 11`), while `read_io_us` dominates at `1,006 µs` p50 / `2,766 µs` p99 / `15,454 µs` p99.9.
>
> 3. **Pilot of one bounded policy change (draining up to `K=8` ready completions per pump turn before `cooperate().await`):**
>    - 3 AB/BA pairs on `c8_with_writes`: **+2.13% throughput, -5.39% p95, -6.29% p99** (all 3/3 pairs improved).
>    - 3 AB/BA pairs on `c16_with_writes`: **flat** (`+0.28%` throughput, `+1.73%` p99 within noise) because single-core CPU is saturated in `read_io_us` (~608 KB requested / 560 B served per poll on 1,000-record batches).
>
> Happy to wait for assignment before opening any PR — would you like me to (a) run full LTO paired confirmation + write/tick guardrails for `#4177` (and optionally upstream the feature-gated 5-stage `poll-diagnostics` fields), and (b) continue into `#4178` to isolate the remaining 13–15 ms `read_io_us` p99.9 spikes?

---

## 7. 相关脚本与代码索引 / File & Script Index
* **本地分支代码 / Branch Edits (`diag/4177-poll-stage-timestamps`):** [poll.rs](core/shard/src/poll.rs), [completion.rs](core/shard/src/poll/completion.rs), [router.rs](core/shard/src/router.rs)
* **压测与分析脚本 / Benchmark Scripts (scratch):** [run_baseline.py](file:///usr/local/google/home/warrenzhu/.gemini/jetski/brain/3a67964f-d4c0-48a2-a72a-77b6a0be1a58/scratch/run_baseline.py), [run_concurrent.py](file:///usr/local/google/home/warrenzhu/.gemini/jetski/brain/3a67964f-d4c0-48a2-a72a-77b6a0be1a58/scratch/run_concurrent.py), [run_diag_v2.py](file:///usr/local/google/home/warrenzhu/.gemini/jetski/brain/3a67964f-d4c0-48a2-a72a-77b6a0be1a58/scratch/run_diag_v2.py), [run_paired.py](file:///usr/local/google/home/warrenzhu/.gemini/jetski/brain/3a67964f-d4c0-48a2-a72a-77b6a0be1a58/scratch/run_paired.py)
