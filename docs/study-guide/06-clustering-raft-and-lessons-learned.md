# 第 6 章：集群共识（VSR）、无锁元数据与 Rust 工程启示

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
