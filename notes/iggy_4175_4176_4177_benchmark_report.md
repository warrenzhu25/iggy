# Apache Iggy `#4175` / `#4176` / `#4177` 磁盘读取性能优化实验报告
# Apache Iggy `#4175` / `#4176` / `#4177` Disk Polling Performance Benchmark Report

> **环境 / Environment**: Native Linux 7.1.6 (x86_64, 64 cores), single shard (`IGGY_SHARDING_CPU_ALLOCATION=1`, `IGGY_SHARDING_PIN_CORES=true`, server on `taskset -c 0-3`, consumers on `4-19`, background 50 MB/s producer on `21-24`).
> **基线 / Baseline**: `master` (`f9ba48a`) clean release binary（`CARGO_PROFILE_RELEASE_LTO=false`，36 MiB，无 `poll_diagnostics` 埋点）.
> **原型分支 / Prototype Branch**: [`warrenzhu25/iggy@exp/4175-4176-verified-batch-cache`](https://github.com/warrenzhu25/iggy/commit/7af8a7e)（与基线完全相同编译参数，36 MiB，无埋点）.

---

## 1. `#4177` Owner Completion Service 结论 / Conclusion for `#4177`

**中文**
在 5 阶段拆解下，独占 `shard-0` 消除同核 3.0 ms CFS 抢占后（`c16_with_writes`）：
- `spawn_wait_us` = `0 µs`
- `accept_us` = `1 µs (p50) / 8 µs (p99)`
- `queue_wait_us` = `219 µs (p50) / 640 µs (p99) / 775 µs (p99.9)`（`max_reserved = 16 << 1024`，0 次拒绝）
- **`read_io_us` = `1,006 µs (p50) / 2,766 µs (p99) / 15,454 µs (p99.9)`（占总耗时 80%+）**

进一步对 `drain8`（每次 quiet-inbox turn 最多连续消费 8 条 completion）与 `stock` 进行 4 组平衡 AB/BA 配对验证（含 95% bootstrap 置信区间）：
- **`c1_with_writes`**：tps `-4.34%`（95% CI `[-9.35%, +2.67%]`），p50 `+4.48%`（CI `[-1.07%, +10.25%]`），p99 `+2.16%`（CI `[-4.01%, +9.01%]`），均跨零。
- **`c8_no_writes`**：tps `-13.66%`（CI `[-32.60%, +1.00%]`），p99 `+28.53%`（CI `[-15.36%, +97.93%]`），无稳定收益。

**结论**：`#4177` 对应的 owner completion 验收本身不是瓶颈，不建议为此改动 `router.rs` 的调度策略；核心优化应当聚焦在占 80%+ 耗时的 `read_io_us`（`#4175` + `#4176`）。

**English**
With `shard-0` isolated from non-shard threads on native Linux 7.1.6 (`c16_with_writes`):
- `spawn_wait_us = 0 µs`, `accept_us = 1 µs p50 / 8 µs p99`, `max_reserved = 16` (capacity `1024`, 0 rejections).
- `read_io_us` accounts for >80% of total latency (`1,006 µs p50 / 2,766 µs p99 / 15,454 µs p99.9`).
- Expanding paired AB/BA testing of `drain8` vs `stock` across `c1_with_writes` and `c8_no_writes` showed 95% CIs spanning zero with no robust win. Owner completion service (`#4177`) is not a material bottleneck; the real headroom is in `#4175` and `#4176`.

---

## 2. `#4175` + `#4176` 优化方案：Verified Batch Cache + O(1) Record Slice Index

**中文**
在 `core/partitions/src/poll_plan.rs` 中，每个 `DiskSegment` 已经通过同线程 `Rc<SealedSegmentReadState>` 共享 `fd`、`index` 与 `offset_cursor`，并受 `SEALED_READ_STATE_CAP` LRU 与 `invalidate_sealed_read_state()` / `reset_read_state()` 生命周期管理。

本原型在 `SealedSegmentReadState` 中增加了有界 `VerifiedBatchCache`（每段最多 4 个 Batch / 2 MiB 上限）：
1. **消除重复读盘与重复 xxHash 校验（`#4175` + `#4176`）**：磁盘 Batch 一旦通过 `BatchIntegrity::Verify` 校验，即将其不可变 `Frozen<4096>` 切片缓存（大 chunk 中的小 batch 单独拷贝避免 pin 住整个 chunk）。同一 Batch 内的后续顺序或并发小拉取直接命中缓存：**0 次 `io_uring` 读盘、0 次内核拷贝、0 次重复 xxHash**。
2. **消除 O(N) 线性记录扫描（`#4176`）**：缓存时对连续 `offset_delta == index` 的 Batch 一次性构建 `contiguous_record_starts: Option<Vec<u32>>`，后续按偏移切片为 **O(1)** 查表（非连续则自动回退 `select_batch_slice`）。
3. **严格契约保障**：`validate_checksum = true` 严禁命中 `checksum_verified = false` 的条目；`invalidate_sealed_read_state()` 同步清空缓存；全部 23 个 `poll_plan`（含 `--all-features`）与 7 个 `log::tests` 单元测试及 `clippy --all-features --all-targets -D warnings` 均通过。

**English**
Reusing the existing same-thread `Rc<SealedSegmentReadState>` (bounded by `SEALED_READ_STATE_CAP` and wiped by `invalidate_sealed_read_state` / `reset_read_state`), we added a bounded `VerifiedBatchCache` (max 4 batches / 2 MiB per segment handle):
1. **Zero redundant disk I/O & xxHash (`#4175` + `#4176`)**: Verified on-disk batches are cached as immutable `Frozen<4096>` slices (copying out small batches from wide chunks to avoid chunk pinning). Subsequent sequential or concurrent polls into the same batch hit memory directly.
2. **O(1) record slicing (`#4176`)**: Builds `contiguous_record_starts: Option<Vec<u32>>` once on insert when `offset_delta == index`, turning per-poll O(N) record scans into O(1) indexing (falling back to `select_batch_slice` otherwise).
3. **Integrity preserved**: `validate_checksum = true` never hits an unverified entry; `invalidate_sealed_read_state()` clears all entries; 23/23 `poll_plan` tests (`--all-features`), 7/7 `log::tests`, and `clippy --all-features --all-targets -D warnings` pass.

---

## 3. 严格同源配对基准数据 / Exact Same-Flags Paired AB/BA Results (`master-exact` vs `vbc`)

所有数据均使用**完全一致编译参数**构建的干净 release 二进制（36 MiB，无埋点）进行平衡 AB/BA 配对，全部消费者报告均校验收到精确消息数与字节数（零丢消息/零短读），服务端 RSS 内存稳定在 `84–101 MiB`：

| 场景 / Workload | 吞吐 Throughput (`msg/s`) | p50 (µs) | p95 (µs) | p99 (µs) | p99.9 (µs) | 配对数 / Pairs |
| --- | ---: | ---: | ---: | ---: | ---: | :---: |
| **`c1_with_writes` (`count=1`, +50 MB/s 写)** | **+68.97%**<br/>`1,522.2 → 2,572.0`<br/>`CI [+58.23%, +80.69%]` | **-44.87%**<br/>`526.7 → 290.3`<br/>`CI [-45.40%, -44.28%]` | **-38.33%**<br/>`1,537.3 → 948.0` | **-28.76%**<br/>`4,025.7 → 2,868.0` | **-25.04%**<br/>`7,676.3 → 5,754.0` | **3 / 3** |
| **`c8_with_writes` (`count=1`, +50 MB/s 写)** | **+156.01% (2.56×)**<br/>`3,610.0 → 9,242.0`<br/>`CI [+140.17%, +167.29%]` | **-67.87%**<br/>`2,190.3 → 703.8`<br/>`CI [-69.19%, -66.56%]` | **-49.75%**<br/>`3,565.2 → 1,791.5` | **-21.88%**<br/>`5,995.8 → 4,684.0` | **-16.12%**<br/>`17,159.1 → 14,393.3` | **3 / 3** |
| **`c1_count100` (90% 命中, 2,000 次拉取)** | **+170.04% (2.70×)**<br/>`111.0k → 299.8k` | **-60.16%**<br/>`570.7 → 227.3` | — | **-47.00%**<br/>`4,924.3 → 2,610.0` | — | **3 / 3** |
| **`c1_count1000` (0% 命中, 整批跳过缓存)** | `-5.94%`（160ms 短跑噪声，`[-18.5%, +24.2%]`） | `+7.27%`（4 组 2 胜 2 负：`+51.8% / +38.1% / -35.7% / -6.1%`） | — | `+13.03%` | — | 2 / 4（无缓存插入） |

> 注：在 commit `7af8a7e` 中增加了 `sel.end < batch.blob().len()` 守卫，当单次 poll 已完整消费至 Batch 尾部时跳过缓存插入（零分配、零索引构建），并通过单元测试 `verified_batch_cache_skips_full_batch_selection` 验证。全部 24 个 `poll_plan`（含 `--all-features`）和 7 个 `log::tests` 单元测试与 `clippy --all-features --all-targets -D warnings` 均通过。
