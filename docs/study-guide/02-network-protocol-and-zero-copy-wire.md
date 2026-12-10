# 第 2 章：网络协议与零拷贝线格式（Wire Format）

## 2.1 背景：为什么网络协议与内存拷贝决定消息队列的吞吐天花板？

在高频消息流系统中，数据从生产者发往服务端，再从服务端落盘并推送给消费者，如果协议设计不当，CPU 往往会消耗大量周期在“解析变长字段、反序列化对象、拼接临时缓冲区、多次内存拷贝”上。

以经典的 Kafka 二进制协议为例，其历史上为了向后兼容不断叠加版本号、紧凑字符串（Compact String）、Tagged Fields 与嵌套 RecordBatch，解析路径分支繁多；同时在标准多线程网络框架中，数据常需经历“内核 Socket 缓冲区 -> 用户态临时 `Vec<u8>` -> 业务对象反序列化 -> 重新序列化入盘”的多次拷贝。

Apache Iggy 的网络层围绕两个核心原则重构了整条链路：

1. **多传输协议解耦，核心二进制帧极简**：Iggy 原生支持 TCP（明文与 TLS）、QUIC、WebSocket（WS/WSS）和 HTTP REST 四类传输通道，但在二进制核心路径上采用完全定长头部、小端序（Little-Endian）、Sans-IO（无 I/O 依赖）的帧编码器。
2. **所有权转移式的零拷贝缓冲（Completion-based Zero-Copy）**：Linux `io_uring` 要求提交给内核的缓冲区在 I/O 完成前内存地址绝对不能移动或释放（因此 `compio` 接收缓冲的所有权，完成后再连同结果一起归还）。Iggy 在 `core/server_common/` 中专门设计了按 4 KiB（`MESSAGE_ALIGN = 4096`）对齐的 `Owned<4096>`（可写）和 `Frozen<4096>`（只读共享）缓冲区，数据从网卡读入 `Owned` 后冻结为 `Frozen`，一路穿过共识层、写盘层、响应发送层，全程无需再次拷贝字节。

## 2.2 Iggy 的两套二进制线帧设计

阅读 Iggy 源码时，一个非常容易混淆但至关重要的事实是：Iggy 内部同时存在**两套各司其职的二进制帧格式**：

| 维度 | 客户端线协议（`core/binary_protocol`） | 内部总线与共识帧（`core/message_bus`） |
| :--- | :--- | :--- |
| 适用场景 | SDK 客户端与服务端通信（请求/响应） | 副本间 VSR 共识复制、内部消息总线流转 |
| 帧头大小 | 16 字节固定头 | 256 字节固定 `GenericHeader`（4 KiB 对齐） |
| 请求头布局 | `[length:4 LE][code:4 LE][request_id:8 LE]` | 固定 `#[repr(C)]` 结构，含 `checksum`、`view`、`op`、`size` 等 |
| 响应头布局 | `[status:4 LE][length:4 LE][request_id:8 LE]` | 同 256 字节定长头（`ReplyHeader`） |
| 内存承载 | 零拷贝切片 `&'a [u8]`（Sans-IO 解析） | `Owned<4096>` -> `Frozen<4096>`（`AVec` 4 KiB 对齐） |
| 单帧上限 | 受 `u32` 长度与配置约束 | `MAX_MESSAGE_SIZE = 64 MiB` |

下面展示一帧客户端请求从网卡到达业务处理器的完整零拷贝路径：

```text
客户端发送二进制字节流: [length:4][code:4][request_id:8][payload:N]
        │
        ▼
TCP / QUIC / WS Transport (compio io_uring)
  ├── 1. 分配 Owned<4096>（4 KiB 对齐），直接递给 io_uring 读取
  ├── 2. 若包含 body，在同一块 Owned 尾部原地扩容并 read_exact（总计仅 1 次分配）
  ├── 3. 转为不可变 Frozen<4096>（或借用 &'a [u8] 进行 Sans-IO 帧头解析）
  └── 4. 通过跨分片/内部通道将句柄送入共识与存储引擎
        │
        ▼
写回响应时 (TcpTransportConn 写任务)
  └── 批量收集最多 max_batch 个 Frozen<4096> 响应帧
      --> 单次 write_vectored_all (writev 系统调用) 直接送出，零中间拼接拷贝
```

---

## 2.3 核心源码导读

### 2.3.1 Sans-IO 客户端帧编解码：`RequestFrame` 与 `ResponseFrame`

在 `core/binary_protocol/src/framing.rs` 中，请求帧和响应帧的解析完全不涉及任何异步 I/O 或堆内存分配。解码器仅校验边界、按小端序读取固定偏移的整数字段，然后把原始字节切片 `&'a [u8]` 直接切出来返回给调用方。

代码位置：`core/binary_protocol/src/framing.rs:38-91`

```rust
/// 客户端请求帧：带 request_id 用于请求-响应关联及共识层幂等去重
/// 线格式：[length:4 LE][code:4 LE][request_id:8 LE][payload:N]
/// 其中 length = 4 (code) + 8 (request_id) + N (payload)
#[derive(Debug)]
pub struct RequestFrame<'a> {
    pub code: u32,
    pub request_id: u64,
    pub payload: &'a [u8], // 零拷贝借用底层缓冲，生命周期绑定到输入 buf
}

impl<'a> RequestFrame<'a> {
    /// 固定帧头大小：4 + 4 + 8 = 16 字节
    pub const HEADER_SIZE: usize = 16;

    pub fn payload_length(frame_length: u32) -> Result<u32, WireError> {
        // 使用 checked_sub 防止恶意构造 length < 12 触发无符号整数下溢
        frame_length
            .checked_sub(12)
            .ok_or(WireError::Validation(Cow::Borrowed(
                "request frame length must be at least 12 (code + request_id)",
            )))
    }

    pub fn decode(buf: &'a [u8]) -> Result<(Self, usize), WireError> {
        let frame_length = read_u32_le(buf, 0)?;
        let payload_len = Self::payload_length(frame_length)? as usize;
        let code = read_u32_le(buf, 4)?;
        let request_id = read_u64_le(buf, 8)?;
        let payload = read_bytes(buf, Self::HEADER_SIZE, payload_len)?;
        let total = Self::HEADER_SIZE + payload_len;
        Ok((
            Self {
                code,
                request_id,
                payload,
            },
            total,
        ))
    }
}
```

所有协议命令码统一定义在 `core/binary_protocol/src/codes.rs` 中（如 `POLL_MESSAGES_CODE = 100`、`SEND_MESSAGES_CODE = 101`、`GET_PARTITION_ROUTE_CODE = 105`、`FETCH_MESSAGES_CODE = 109`）。源码注释中特别强调：**已废弃的命令码（如 102、103、104）永不复用**，以确保旧版客户端发来废弃命令时能被准确识别，而不会误触发新语义。

### 2.3.2 4 KiB 页对齐的零拷贝共识帧读取：`read_message`

再来看 `core/message_bus/src/framing.rs`。这里展示了 `compio` 风格的异步读取函数如何把整帧（256 字节定长头 + 可选 Body）放进**同一块 4 KiB 对齐的 `Owned<4096>` 内存**中，彻底消除拼包拷贝：

代码位置：`core/message_bus/src/framing.rs:107-160`

```rust
#[allow(clippy::future_not_send)] // compio 单线程任务不需要 Send 约束
pub async fn read_message<S: AsyncReadExt>(
    stream: &mut S,
    max_message_size: usize,
) -> Result<Message<GenericHeader>, IggyError> {
    // 第一阶段：分配一块按 MESSAGE_ALIGN (4096B) 对齐的 Owned 缓冲，先读入 256 字节帧头。
    // 注意 compio 的 BufResult(result, buf) 范式：把缓冲所有权交给内核，读完后连同结果一起拿回。
    let owned = Owned::<MESSAGE_ALIGN>::with_capacity(HEADER_SIZE);
    let BufResult(result, owned) = stream.read_exact(owned).await;
    result.map_err(|e| to_read_error(&e))?;

    let total_size = read_size_field(owned.as_slice()).ok_or(IggyError::InvalidCommand)? as usize;

    // 防御性校验：拒绝小于头长或超过 64 MiB 上限的非法帧
    if !(HEADER_SIZE..=max_message_size).contains(&total_size) {
        return Err(IggyError::InvalidCommand);
    }

    if total_size == HEADER_SIZE {
        return Message::<GenericHeader>::try_from(owned).map_err(|_| IggyError::InvalidCommand);
    }

    let body_size = total_size - HEADER_SIZE;

    // 第二阶段：在同一个 Owned 缓冲尾部原地扩容，再读取 body。
    // 由于初始分配按 4096 字节对齐，绝大多数小于 4 KiB 的消息甚至不会触发重新分配！
    let mut owned = owned;
    IoBufMut::reserve_exact(&mut owned, body_size).map_err(|e| {
        error!(
            ?e,
            body_size, "framing reserve_exact failed; dropping connection"
        );
        IggyError::TcpError
    })?;
    // ... 随后读取 body 到 owned 尾部，并直接构造 Message<GenericHeader>
```

而在发送端（`core/message_bus/src/framing.rs:59-70`），`write_message` 直接调用 `message.into_frozen()` 把只读共享缓冲 `Frozen<4096>` 交给 `stream.write_all(buf).await`；在热路径上，`TcpTransportConn` 的写任务更进一步，将多个待发 `Frozen<4096>` 组成向量，用一次 `write_vectored_all`（底层对应 Linux `writev`）批量提交给内核。

### 2.3.3 TCP 连接循环与 `io_uring` 取消安全（Cancel-Safety）陷阱

在用 Tokio 写服务器时，开发者习惯用 `tokio::select!` 同时监听“Socket 读取”和“关闭信号”。但使用 `io_uring` 时，直接 `select!` 取消一个正在内核执行中的 `read_exact` 会引发严重的**取消安全问题**：内核可能已经读走了一部分字节，Future 被 drop 后这些字节连同缓冲所有权一起丢失，导致协议流错位。

`core/message_bus/src/transports/tcp.rs` 展示了一个非常教科书式的解决方案：

代码位置：`core/message_bus/src/transports/tcp.rs:132-160`

```rust
impl TransportConn for TcpTransportConn {
    #[allow(clippy::future_not_send)]
    async fn run(self, ctx: ActorContext) {
        let Self {
            stream,
            replica_read,
        } = self;
        // 关键技巧：在 into_split 拆分读写半部之前，先获取一个带引用计数的 PollFd。
        // 优雅停机时，看门狗任务不会用 select! 强行取消读任务，而是调用
        // libc::shutdown(fd, SHUT_RD)，让内核中挂起的 io_uring 读操作自然返回 Ok(0) (EOF)！
        let poll_fd = stream.to_poll_fd().ok();
        let (read_half, write_half) = stream.into_split();
        let ActorContext {
            in_tx,
            rx,
            shutdown,
            conn_shutdown,
            max_batch,
            max_message_size,
            label,
            peer,
        } = ctx;

        if let Some(poll_fd) = poll_fd {
            // 启动 SHUT_RD 看门狗，负责监听 shutdown 信号并温和唤醒读半部
```

### 2.3.4 QUIC 原生传输：`compio-quic` 与每请求独立双向流

除了 TCP，Iggy 还通过 `compio-quic` 将 `quinn-proto` 直接绑定到 `compio` 运行时（无需引入 Tokio 桥接层）。阅读 `core/message_bus/src/transports/quic.rs:18-64` 的架构文档注释，可以看到三个清晰的设计决策：

1. **一请求一双向流（One Bidi Stream per Request）**：客户端每发送一个命令，在已建立的 QUIC 连接上轻量开启一条双向流，写完请求后调用 `send.finish()`，服务端通过 `ReplyRouter` 将对应 `request_id` 的回复路由回该双向流并关闭。这样彻底消除了 TCP 队头阻塞（Head-of-Line Blocking）。
2. **同样零拷贝，但权衡明确**：`compio_quic::SendStream::write` 直接接收 `Frozen<4096>`（实现 `IoBuf`），但 QUIC 没有类似 TCP `writev` 的批量提交接口，每个回复帧单独触发一次写操作。因此源码注释明确指出：极小包、超高 QPS 场景优先使用 TCP，而弱网、多路复用或需内置 TLS 1.3 加密的场景优先使用 QUIC。
3. **默认关闭 0-RTT 防重放**：在 `rustls` 层默认将 `max_early_data_size` 设为 `0`，并在 `accept_bi` 循环中二次检查 `RecvStream::is_0rtt()`，若收到 0-RTT 数据直接以 `QUIC_PROTOCOL_VIOLATION` 断开连接，防止非幂等写命令被网络重放。

---

## 小结

本章我们拆解了 Apache Iggy 的网络通信层：客户端侧采用 16 字节定长头与 Sans-IO 零拷贝切片；内部总线采用 256 字节定长头与 4 KiB 对齐的 `Owned`/`Frozen` 缓冲；在 `io_uring` 传输层用 `write_vectored_all` 批量发送，用 `SHUT_RD` 规避取消安全隐患，并在 QUIC 上实现了无 Tokio 桥接的原生多路复用。

当消息帧顺利通过网络层进入目标分片后，它如何被安全、有序、高吞吐地持久化到磁盘？下一章我们将深入 Iggy 的存储引擎核心。
