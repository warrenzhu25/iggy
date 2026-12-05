# Apache Iggy `#4175` / `#4176` / `#4177` 磁盘读取性能优化实验报告
# Apache Iggy `#4175` / `#4176` / `#4177` Disk Polling Performance Benchmark Report

> **环境 / Environment**: Native Linux 7.1.6 (x86_64, 64 cores), single shard (`IGGY_SHARDING_CPU_ALLOCATION=1`, `IGGY_SHARDING_PIN_CORES=true`, server on `taskset -c 0-3`, consumers on `4-19`, background 50 MB/s producer on `21-24`).
> **基线 / Baseline**: `master` (`f9ba48a`) clean release binary.
> **原型分支 / Prototype Branch**: [`warrenzhu25/iggy@exp/4175-4176-verified-batch-cache`](https://github.com/warrenzhu25/iggy/commit/a7be4e1)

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

## 3. 实测配对基准数据 / Paired AB/BA Benchmark Results (`stock` vs `vbc`)

每组场景执行 4 组平衡 AB/BA 配对（共 16 组配对，每消费者 5,000 次 `count=1` 磁盘 poll，预加载 33 个 1,000-msg × 256B batch，写负载为 50 MB/s 并发写）：

| 场景 / Workload | 吞吐 Throughput (`msg/s`) | p50 (µs) | p95 (µs) | p99 (µs) | p99.9 (µs) | 胜出配对 / Pairs |
| --- | ---: | ---: | ---: | ---: | ---: | :---: |
| **`c1_with_writes`** | **+52.87%**<br/>`1,755.8 → 2,684.1`<br/>`CI [+49.12%, +56.43%]` | **-39.12%**<br/>`478.0 → 291.0`<br/>`CI [-40.04%, -38.20%]` | **-34.73%**<br/>`1,166.8 → 761.5` | **-15.15%**<br/>`3,141.0 → 2,665.0`<br/>`CI [-18.07%, -12.78%]` | **-15.60%**<br/>`7,018.2 → 5,923.2`<br/>`CI [-26.82%, -5.21%]` | **4 / 4** |
| **`c8_no_writes`** | **+204.84% (3.05×)**<br/>`4,942.9 → 15,067.9`<br/>`CI [+197.73%, +211.90%]` | **-71.25%**<br/>`1,629.1 → 468.4`<br/>`CI [-71.64%, -70.83%]` | **-71.81%**<br/>`2,446.5 → 689.7` | **-40.60%**<br/>`3,416.1 → 2,029.1`<br/>`CI [-44.78%, -36.61%]` | **-15.08%**<br/>`10,449.5 → 8,873.3` | **4 / 4** |
| **`c8_with_writes`** | **+152.66% (2.53×)**<br/>`3,924.4 → 9,915.4`<br/>`CI [+146.07%, +159.31%]` | **-66.21%**<br/>`2,018.6 → 682.0`<br/>`CI [-66.71%, -65.57%]` | **-54.91%**<br/>`3,094.4 → 1,395.2` | **-36.35%**<br/>`5,736.9 → 3,651.6`<br/>`CI [-40.10%, -31.50%]` | **-16.22%**<br/>`17,047.2 → 14,281.7`<br/>`CI [-19.38%, -13.33%]` | **4 / 4** |
| **`c16_no_writes`** | **+244.63% (3.45×)**<br/>`4,822.6 → 16,619.9`<br/>`CI [+240.92%, +248.55%]` | **-74.09%**<br/>`3,328.2 → 862.2`<br/>`CI [-74.58%, -73.60%]` | **-71.12%**<br/>`5,251.2 → 1,516.5` | **-55.86%**<br/>`6,881.7 → 3,037.3`<br/>`CI [-59.44%, -52.02%]` | **-25.56%**<br/>`19,600.1 → 14,590.0`<br/>`CI [-30.07%, -19.35%]` | **4 / 4** |
