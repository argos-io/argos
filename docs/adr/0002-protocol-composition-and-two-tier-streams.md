# ADR-0002：协议自由组装模型、两级流与两阶段解码

- **状态**：Accepted
- **日期**：2026-12-14

## 背景

在初期方案评审与红队压测中，单一的 `Packet.Payload []byte` 与“一请求绑定一双向 Stream”模型暴露出 6 类无法无损覆盖真实协议的缺陷：
1. HTTP/REST 需要将 Path / Query / Header 与 Body 多源绑定到同一强类型请求结构体；
2. 大负载流式场景不能强制把消息全量缓冲成单一 `[]byte`；
3. 自定义二进制 TCP 与 JSON-RPC/MCP 的多路复用 ID 藏在编解码帧内部，且服务端经常需要在同一连接上**反向调用**客户端；
4. 有状态协议（MCP `initialize`、MQTT `CONNECT`、心跳 `PING/PONG`）需要连接级上下文与控制帧隔离；
5. 非对称双通道协议（HTTP+SSE、MQ `req-topic`/`reply-topic`）收发不在同一物理连接句柄上；
6. 消息队列需要规范的 `Ack` / `Nack(Requeue/Delay)` / `Extend` / `DeadLetter` 投递控制原语。

## 决策

1. **两级显式流原语**：在 `core/transport` 明确区分原生字节流 **`ByteStream`** 与帧边界流 **`PacketStream`**；`Framer` 归属协议层并通过 `transport.Frame(bs, framer, maxRecv, maxSend)` 适配器按需提升，确保 `http`/`tcp` 等底层传输插件不泄漏任何上层协议帧假设。
2. **两阶段解码与零反射 `ParamBinder`**：`EnvelopeCodec.DecodeRequest` 接收 `contract.OperationLookup`，先解析路由获取 `OperationSpec` 实例化强类型目标，再完成反序列化与多源 `ParamBinder` 注入（热路径零反射）。
3. **协议组装三大引擎（`core/protocol`）**：
   - `Negotiator`：基于 `StreamHead` 或受限 `bufio.Reader` Peek 支持单端口多协议分流；
   - `Correlator`：提供单连接 ID 乱序复用、FIFO 配对与双通道 `CorrelationID` 异步关联；
   - `Handshaker` + `ControlHandler` + `core/peer`：支持连接初始化产出只读 `message.SessionView`、在 L2 直接消化心跳等控制帧、以及对称双向 `Peer` 互调。
4. **内存与解压上限强制约束**：所有 `Framer` 与 `Compressor` 强制执行 `MaxRecvMsgSize`、`MaxSendMsgSize` 与 `MaxDecompressedSize`（越界返回 `CodeResourceExhausted`）。
5. **明确三层覆盖边界**：同步/流式 RPC、双向 `Peer`/Agent 协议、异步 MQ/事件为 Tier 1 一等公民；私有长连接/KV 协议可在 Wire/Session 层扩展（Tier 2）；音视频媒体流与数据库驱动不硬塞入消息路由内核（Tier 3）。

## 备选方案

- **一刀切强行将所有物理传输包装为单一 `Stream` 接口**：会导致 HTTP 传输耦合具体协议 framer 或强制全量读取 Body，引发流式 OOM 与分片损失，故否决。

## 影响与约束

- `core/transport` 接口数量略微增加（显式分成 `ByteStream` 与 `PacketStream`），但每个具体传输插件只需实现其中一侧，概念极其清晰，无隐藏陷阱。
- 详见 [协议组装蓝图](../protocol-composition.md)。
