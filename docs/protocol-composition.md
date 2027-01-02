# 协议自由组装规范与原生组装蓝图

本文档阐述 Argos 如何通过正交原语组装任意消息协议，明确协议全覆盖的三层边界，并给出 **6 组重点参考协议栈**（包括原生零包装的 **gRPC** 与 **Connect RPC**）的线级（Wire-level）组装蓝图。

---

## 1. 协议覆盖地图（三层边界）

Argos 通过 **两级流模型 + 协议自持 Framer + 可选会话/关联引擎 + 对称 Peer** 实现高通用性，同时诚实划定边界避免过度抽象：

- **Tier 1 — 原生一等公民全覆盖（完整享受 DSL/IR + 正交组装 + 治理 + OTel + Agent 双向映射）**：
  - **同步/流式 RPC**：gRPC (HTTP/2 / h2c)、gRPC-Web、Connect RPC（Unary POST/GET、Streaming、可选 WebSocket）、HTTP/REST+SSE、自定义二进制 TCP/TLS/UDS RPC、JSON-RPC 2.0、Thrift；
  - **双向对等 / Agent 协议**：MCP（Stdio NDJSON / Streamable HTTP / Legacy HTTP+SSE）、A2A、LSP；
  - **异步事件与消息队列**：Kafka、NATS（Pub/Sub 与 Request-Reply）、RabbitMQ/AMQP、MQTT、CloudEvents、Webhook；
  - **本地测试通道**：In-Memory BytePipe / PacketBus、Record/Replay。
- **Tier 2 — Wire / Session 层可扩展覆盖**：
  - 文本/二进制 KV 协议（如 RESP）、私有长连接 IoT 设备协议（通过 `Handshaker` + `ControlHandler` + `Framer` 接入 Client/网关）。
- **Tier 3 — 明确不纳入消息路由内核**：
  - 实时音视频媒体流（RTP/WebRTC Media）、内核级拥塞控制、强游标事务型数据库 Wire 协议（MySQL/PostgreSQL 驱动应作为业务依赖或存储插件接入）。

---

## 2. 六大核心组装机制

### 2.1 两级显式流模型：`ByteStream` 与 `PacketStream`

- **`transport.ByteStream`**：代表字节流物理通道（TCP、TLS、UDS、Stdio、In-Memory Pipe，以及 HTTP/1.1、HTTP/2、h2c、HTTP/3 的请求/响应流）。传输插件**只负责字节与传输头/尾（Head/Trailers）读写，不感知业务消息边界**。
- **`transport.PacketStream`**：代表天然按帧/消息边界传输的通道（WebSocket、UDP、Kafka、NATS、MemBus），以及通过 **`transport.Frame(bs ByteStream, framer Framer, maxRecv, maxSend)`** 提升后的字节流。
- **内存边界硬约束**：所有 `Framer.ReadPacket` / `WritePacket` 与 `Compressor.Decompress` 必须强制校验 `MaxRecvMsgSize`、`MaxSendMsgSize` 与 `MaxDecompressedSize`（默认例如 4 MiB / 16 MiB，可配），越界立即返回 `CodeResourceExhausted` 错误，杜绝 OOM 与解压炸弹。

### 2.2 两阶段解码与零反射 `ParamBinder`

为了同时满足 **自定义二进制/JSON-RPC 的帧内路由** 与 **HTTP/REST 的多源参数绑定**：

1. **阶段 1（路由识别与请求实例化）**：`EnvelopeCodec.DecodeRequest` 从 `PacketStream.Head()`（如 HTTP Path）或 `Packet.Payload` 外层信封头解析出 `Service` / `Method`，调用 `contract.OperationLookup` 获取 `*contract.OperationSpec`，并调用 `spec.NewRequest()` 创建强类型空请求结构体（在动态/代理模式 `spec.NewRequest == nil` 时解码为 `DynamicValue` 并保留 `Envelope.Raw`）。
2. **阶段 2（多源绑定与反序列化）**：
   - 先使用按 `Content-Type` 从 `codec.Registry` 匹配出的 `Serializer`（以及按 `Content-Encoding` 匹配出的 `Compressor`）反序列化 Body；
   - 若目标实现 `codec.ParamBinder`，则零反射地将 Path 参数、Query 参数、HTTP Header、Cookie 按 IR 绑定规则注入对应字段。

### 2.3 单端口多协议协商器（`protocol.Negotiator`）

`Server` 允许在同一个 `transport.ServerTransport`（例如同一个监听 `:8080` 的 HTTP 服务或 TCP 服务）上挂载多个 `protocol.Protocol`：

- **HTTP 通道**：检查 `StreamHead` 的 `Method`、`Path`、`Headers["content-type"]`、`Headers["upgrade"]`、`Headers["accept"]`：
  - `Content-Type: application/grpc*` → 路由至 **gRPC** 或 **gRPC-Web**；
  - 存在 `Connect-Protocol-Version` 或 `Content-Type: application/connect+*` 或 GET 带 `connect=v1` → 路由至 **Connect RPC**；
  - `Path == "/mcp"` → 路由至 **MCP Streamable HTTP**；
  - 其他标准路径/媒体类型 → 路由至 **HTTP/REST + SSE**。
- **TCP/UDS 字节通道**：`Negotiator` 使用受限大小的可回放 `bufio.Reader` Peek 首部若干字节（如自定义二进制魔数 `"ARG1"` 或 HTTP/2 Preface `"PRI * HTTP/2.0"`），命中对应 `Protocol` 后将该连接（带完整已 Peek 字节）移交对应协议处理。

### 2.4 `protocol.Correlator`（关联引擎）

内置于 `core/protocol`，为不同交互模型提供可复用并发安全关联：

- **单连接 ID 乱序关联（ID Multiplexing）**：通过请求/响应携带的 `ReqID` / `JSON-RPC id` 在单条长连接上并发收发乱序响应（用于自定义二进制 TCP、MCP/LSP over Stdio 或 WebSocket）。
- **单连接 FIFO 关联**：按发送顺序配对响应（用于无并发复用 ID 的串行请求）。
- **双通道非对称关联（Split-Channel）**：发送端通过通道 A（如 HTTP `POST` 或 MQ `req-topic`）投递并附带 `CorrelationID`，关联器在独立通道 B（如长驻 `SSE` 流或 MQ `reply-topic`）按 `CorrelationID` 唤醒对应的挂起请求（并严格支持 `ctx.Done()` 超时清理）。

### 2.5 `Session` 与对称双向 `Peer`

- **有状态握手（`Handshaker`）**：在业务请求到达前完成连接初始化（如 MCP `initialize` / `notifications/initialized`），产出只读 `message.SessionView` 注入后续每个 `Envelope.Session`。
- **控制帧隔离（`ControlHandler`）**：心跳 `PING/PONG`、连接保活、流控重置帧在 L2 直接消费响应，绝不进入 L3 业务拦截器链，避免污染业务指标、鉴权与 Trace。
- **双向 `Peer` 模型**：`core/peer` 将入站 Dispatch 与出站 Invoke 合二为一，使服务端可以在同一条已握手会话上反向调用客户端暴露的方法（如 MCP `sampling/createMessage`）。

### 2.6 `codec.Registry` 逐请求动态协商

每个协议栈配置一组可用的 `Serializer`（如 `proto`、`protojson`、`json`）与 `Compressor`（`identity`、`gzip`、`zstd`）：
- Server 侧自动根据入站请求的 `Content-Type` / `Content-Encoding` 选择解压与反序列化器，并按请求可接受编码（`Accept-Encoding` / `Grpc-Accept-Encoding`）或响应协商规则回写；遇到不支持的编码返回规范错误码（如 Connect GET 返回 `unimplemented`）。

---

## 3. 六组参考协议栈线级组装蓝图

| 验收栈 | DSL / IR | Codec Pipeline + Session | Transport / Wire | 重点验证目标 |
| :--- | :--- | :--- | :--- | :--- |
| **1. 自定义二进制 RPC** | Protobuf | `BinaryCodec` + `LengthPrefixed` + `ID Correlator` + 心跳控制帧 | TCP / TLS / UDS / In-Memory | 乱序多路复用、控制帧隔离、正交替换 |
| **2. Web API + SSE** | 同一份 IR | `HTTP-REST` + `ParamBinder` + `SSE` + `JSON` | `plugin/transport/http` (H1/H2) | 多源参数绑定、流式推送、HTTP 错误映射 |
| **3. Agent 双向协议 (MCP)** | 同一份 IR → Tool Schema | `MCP (JSON-RPC 2.0)` + `Handshaker` + `Peer` | `Stdio (NDJSON)` & `Streamable HTTP` | 双向契约投影、Server→Client 反向调用、会话管理 |
| **4. 原生 gRPC & gRPC-Web** | 同一份 IR | `gRPC / gRPC-Web` + `envelope5` + `proto`/`protojson` + `gzip` | `plugin/transport/http` (H2/h2c) | 4 种流模式、Trailers-Only、与官方 grpc-go 黑盒互通 |
| **5. 原生 Connect RPC** | 同一份 IR | `Connect` (Unary POST/GET + `envelope5` Stream) + `proto`/`protojson` | `http` (H1/H2) & `ws` | GET 幂等校验、`EndStreamResponse`、与官方 connect-go 黑盒互通 |
| **6. 异步事件与队列 (MQ)** | Protobuf / JSON Schema | `CloudEvents` + `Delivery` + MQ Request-Reply | In-Memory Broker & NATS / Kafka | `OneWay` Pub/Sub、`Ack/Nack/Extend/DeadLetter`、停机排空 |

### 3.1 栈 1：自定义二进制 RPC（TCP / TLS / UDS / In-Memory）

- **DSL / IR**：`.proto`（`Service/Method` + `Pattern`）
- **Transport**：`plugin/transport/{tcp,tls,uds}` 或内存 `BytePipe`，客户端 `binary.NewMuxClientTransport` + 服务端 `binary.WrapMuxServerTransport`
- **Framer**：`LengthPrefixedFramer`（4 字节魔数 `"ARG1"` + 版本/标志 + FrameType 区分 `Request`/`Response`/`Ping`/`Pong` 与 `StreamOpen`/`StreamChunk`/`StreamCloseWrite`/`StreamEnd`/`StreamCancel`）
- **Session & Correlator**：`ControlHandler` 处理心跳 `PING/PONG` 帧；单连接多路复用引擎按 uint32 `StreamID` 在同一条连接上并发承载乱序 `Unary` RPC 与 `ServerStream` / `ClientStream` / `BidiStream` 全双工流（支持半关闭、单流独立取消与向普通单流 TCP 服务端平滑回退）
- **Codec Pipeline**：`BinaryCodec` + 可热插拔 `Serializer`（`proto` ↔ `json`）+ 可热插拔 `Compressor`（`none` ↔ `gzip`）

### 3.2 栈 2：HTTP/REST + SSE

- **DSL / IR**：同一份 `.proto`（附 HTTP Binding 注解：Method、Path 模板、显式 `HTTP.Params` 映射）或 JSON Schema
- **Transport**：`plugin/transport/http`（Go 1.27 `net/http`，默认配置安全 `ReadHeaderTimeout`/`IdleTimeout`/`MaxHeaderBytes`，可通过 `WithReadHeaderTimeout`/`WithIdleTimeout`/`WithMaxHeaderBytes` 调整）
- **Framer**：Unary 使用 `WholeBodyFramer`（受 `MaxRecvMsgSize` 保护）；`ServerStream` 使用 `SSEFramer`（按 `event:` / `id:` / `data:` 帧切分并在每帧执行 `Flush()`）
- **Codec Pipeline**：`HTTPJSONCodec` + 零反射 `ParamBinder` + `json`/`protojson` Serializer；将 Argos 16 规范错误码映射为标准 HTTP Status（`400/401/403/404/409/429/499/500/501/503/504`）与结构化 JSON 错误体，并屏蔽保留/逐跳响应头防止头注入。
- **严格声明式参数绑定边界**：仅绑定在契约 `HTTP.Params` 中显式声明的参数（支持 `ParamPath` / `ParamQuery` / `ParamHeader` / `ParamCookie`），按两阶段顺序执行——先绑定 `header`/`cookie`/`query`，最后绑定 `path` 确保路径参数始终高于 Body/Query/Header 优先级；若契约未声明 `HTTP.Params`，仅绑定路由模板中的路径参数，**绝不允许未声明的 Query 或 HTTP Header 覆盖 JSON Body 字段**。
- **未声明路由回退与内部协议隔离**：未声明显式 `HTTPBinding` 时的 `/{service}/{method}` 回退仅接受 `POST`（非空请求体须为 `application/json` 或 `+json`，否则返回 HTTP `415`），并拒绝 `_mcp` / `_mcp/*` 内部操作。

### 3.3 栈 3：Agent 双向协议（MCP）

- **DSL / IR**：同一份业务 IR 按默认投影规则生成 MCP `tools/list` 清单（JSON Schema + Annotations + `Remediation` 错误说明；未声明 `side_effect` 且非幂等的操作保守标记 `destructiveHint: true`）
- **Transport 与 Framer 组合**：
  - 本地进程模式：`plugin/transport/stdio` + `NDJSONFramer`（换行符分隔 JSON，Strict 禁用嵌入式裸换行）
  - 远程 HTTP 模式：`plugin/transport/http` + `Streamable HTTP`（`POST /mcp` 按需返回 `application/json`；`GET /mcp` 校验 `Mcp-Session-Id` 与 `Accept: text/event-stream` 后打开会话绑定的长驻 SSE 服务端推送通道，由 `(*Protocol).NotifySession` / `BroadcastNotification` 有界推送 JSON-RPC 2.0 通知；`DELETE /mcp` 终止指定会话、优雅关闭活跃 SSE 推送流并返回 `204 No Content`）
- **版本协商与会话元信息**：默认 `MCPProtocolVersion = "2025-11-25"`，兼容协商 `2025-11-25` / `2025-06-18` / `2025-03-26`；Streamable HTTP `GET` / `DELETE` / 非 `initialize` `POST /mcp` 校验 `MCP-Protocol-Version` 头（缺省兼容，不支持版本返回 HTTP `400`）；保留并经由只读 `SessionInfo(ctx)` / `SessionInfoByID(sid)` 暴露客户端 `clientInfo`、`capabilities`（兼容 `{"elicitation": {}}` = 仅 `form`）与协商版本。
- **Streamable HTTP 会话安全、鉴权与 Origin 校验（实例自有，零全局单例）**：
  - **有状态会话表与请求格式约束**：`initialize` 创建会话并签发 `Mcp-Session-Id`，内置空闲过期 `WithSessionIdleTTL`（默认 `30m`）与容量上限 `WithMaxSessions`（默认 `10_000`，满额先驱逐过期会话，仍满则返回 HTTP `503`）；客户端携带未知或已过期 `Mcp-Session-Id` 时返回 HTTP `404`；可选 `WithRequireSession(true)` 强制后续请求必须携带有效会话 ID；`GET /mcp` 与 `DELETE /mcp` 缺头返回 `400`、无效会话返回 `404`；`POST /mcp` 强制要求 `Content-Type: application/json`（否则返回 HTTP `415 Unsupported Media Type`）；`_mcp/*` 内部操作严格隔离至 `mcp-http` / `mcp-stdio`（`grpc`/`connect`/`httpjson`/`binary`/`cloudevents` 一律拒绝）；`errors.CodeUnauthenticated` 在 `POST`/`GET`/`DELETE /mcp`（含收集式流式工具）统一映射为 HTTP `401 Unauthorized`（`tools/call` 业务 `CodePermissionDenied` 仍保持 `CallToolResult{isError:true}`）。
  - **防 DNS Rebinding / CSRF 的 Origin 策略（`validateOrigin`）**：支持 `WithAllowedOrigins(...)` 显式白名单；未显式配置时，回环 `Host` 允许本地回环端口 `Origin` 并拒绝非回环 `Origin`（HTTP `403`），**非回环 `Host` 强制严格同源**（校验请求 TLS scheme 与 `Host` 头一致，否则返回 HTTP `403`）。
- **双向请求、Elicitation、动态工具与取消（`Session` / `Peer` / `SessionCloser` / `RequestScopeHook`）**：
  - `MCPCodec`（JSON-RPC 2.0 路由与 `id` 关联）+ `Handshaker`（`initialize` 能力协商）+ `NotifySession` / `BroadcastNotification`（同时覆盖 Streamable HTTP 与 Stdio）+ `WithToolsListChanged(true)` / `NotifyToolsListChanged(ctx)`。
  - **反向请求与 Elicitation**：`(*Protocol).RequestClient` 与强类型 `(*Protocol).Elicit`（支持 `form` / `url` 模式、`NotifyElicitationComplete` 与 `-32042 URLElicitationRequiredError`）。Streamable HTTP 优先在显式携带 `Accept: text/event-stream` 的 `POST /mcp` 上升级 SSE 流发送请求，否则回退投递至**单个**活跃 `GET /mcp` SSE 订阅者（避免重复投递）；客户端回传的 JSON-RPC 响应经受协议隔离与鉴权拦截器保护的 `_mcp/client/response` 关联唤醒（返回 `202 Accepted`）。Stdio 下通过 `ControlHandler` 与 `argos-srv-*` 前缀同 `core/peer.Peer`（`p-*`）无冲突共存，并借助 `protocol.SessionCloser` 在 `connWg.Wait()` 前释放挂起请求防止 EOF 死锁。
  - **双向取消**：基于 `protocol.RequestScopeHook` 追踪在途请求，双向支持 `notifications/cancelled`（出站 `ctx` 取消/超时主动发送取消通知并丢弃迟到响应；入站取消对应 Handler，Stdio 按规范抑制响应，HTTP 正常结束 POST）。

### 3.4 栈 4：原生 gRPC & gRPC-Web（零引入 `google.golang.org/grpc`）

基于 Go 1.27 标准库 `net/http` 原生能力与 `core/protocol/envelope5` 组装：

- **HTTP/2 与明文 `h2c` 配置**：
  - Server 与 Client 传输层均使用 Go 1.27 原生 `http.Protocols` 配置 `SetHTTP1(true)`、`SetHTTP2(true)` 与 `SetUnencryptedHTTP2(true)`（仅在配置启用明文 h2c 时开启）。
- **帧封装**：复用共享的 `core/protocol/envelope5`（1 字节标志位 + 4 字节大端长度；默认强制 `DefaultMaxRecvMsgSize` 并采用增量扩容防伪造超大 length 前缀触发单次巨额内存分配）：
  - gRPC：`bit0`（`0x01`）表示负载由 `Grpc-Encoding` 压缩；
  - gRPC-Web：`bit7`（`0x80`）帧表示内嵌 HTTP Trailers 文本帧（解决浏览器/HTTP1.1 无法读取 HTTP Trailer 的限制）。
- **编解码与元数据**：
  - `Content-Type` 动态识别 `application/grpc` / `application/grpc+proto` / `application/grpc+json` / `application/grpc-web*`；
  - 二进制头（`-bin` 后缀）统一调用 `core/protocol/binmeta`（发射无填充 Base64，接收兼容有/无填充）；响应头导出遵循保留头黑名单过滤（不覆盖 `content-type`、`grpc-status` 等协议关键头）；
  - `Grpc-Timeout` 按协议单位（`H`/`M`/`S`/`m`/`u`/`n`）双向无损换算 `context.Deadline()`。
- **Go 1.27 `net/http` 关键工程坑点与标准解法**：
  1. **Client 流式防死锁**：`http.Client.Do(req)` 会阻塞直到服务端发回响应头，但 BidiStream / ClientStream 下服务端可能先读请求消息再写头。`plugin/transport/http` 的 Client 实现**必须使用 `io.Pipe()` 作为 `req.Body` 并在独立 goroutine 异步调用 `http.Client.Do(req)`**，通过 `respReady` channel 懒等待响应头到达（在首条 `ReadPacket` 或 `CloseWrite` 之后触发）。
  2. **禁用隐式传输解压**：`http.Transport` **必须设置 `DisableCompression: true`**，确保由 `gRPCCodec` 依据 `Grpc-Encoding` 显式执行消息级解压，并严格避免对空响应体执行解压。
  3. **全双工与实时 Flush**：Server 端对流式响应通过 `http.NewResponseController(w).EnableFullDuplex()`（若支持）开启全双工，并在每写入一帧 `envelope5` 后立即调用 `Flush()`。
  4. **Trailers-Only 与普通 Trailers**：
     - 处理错误发生在尚未写任何响应 Body 之前时，gRPC Server 必须支持 **Trailers-Only** 响应：直接在响应 Header 中写入 `Grpc-Status`、`Grpc-Message`（Percent-Encoded）、`Grpc-Status-Details-Bin` 而不写任何 Body；
     - 正常响应之后发送 Trailers 时，Server 通过 `http.TrailerPrefix`（`"Trailer:"` 预声明）写入并在结束前 Flush。
  5. **无损 Error Details（`google.rpc.Status`）**：`plugin/codec/grpc` 内置零依赖的最小 Protobuf Wire 编解码器处理 `google.rpc.Status`（`code=1, message=2, details=3`）与 `errors.Detail{Type, Value}` 互转；引入 `plugin/codec/proto` 后可进一步将标准 `google.rpc.*` Detail 自动解析填充到 `Detail.Debug`。

### 3.5 栈 5：原生 Connect RPC（零引入 `connectrpc.com/connect`）

与 gRPC 共用同一个 `http` 传输、同一个 `envelope5` Framer 与同一个 `binmeta` 工具，完整覆盖 Connect 协议规范：

- **Unary POST 与 Unary GET**：
  - POST：Path 为 `/pkg.Service/Method`，请求体为裸消息（`Bare-Message`，无需 5 字节帧头）；压缩使用标准 `Content-Encoding` / `Accept-Encoding`（空 Body 严禁尝试解压）。
  - GET：仅当 IR 方法显式声明 `idempotent = true`（`side_effect == read_only`）时允许启用；从 Query 参数读取 `message`、`encoding`、`base64`、`compression` 与强制校验 `connect=v1`，超时仍读取 `Connect-Timeout-Ms` Header。
  - 错误响应：非 `200 OK` 状态码，`Content-Type: application/json`，Body 为 Connect 规范 JSON `{"code":"...","message":"...","details":[{"type":"...","value":"<base64>","debug":{...}}]}`——与 Argos `errors.Error` + `[]errors.Detail` 模型精确 1:1 映射。
- **Connect Streaming（HTTP/1.1 & HTTP/2）**：
  - `Content-Type` 为 `application/connect+proto` 或 `application/connect+json`；超时头 `Connect-Timeout-Ms`（非负整数毫秒，禁止 `+`/`-`/小数点；收到 `0` 时不执行 Handler 直接返回 `deadline_exceeded` + HTTP 504）；逐帧压缩头 `Connect-Content-Encoding`；
  - 复用 `envelope5` Framer：`bit0`（`0x01`）表示帧级压缩；`bit1`（`0x02`）表示 `EndStreamResponse`（流式响应固定返回 HTTP `200 OK`，并在末尾发送 1 帧携带 `error` 与尾部 `metadata` 的 `EndStreamResponse`）。
- **JSON Fidelity（`protojson`）与 RPC Preset**：
  - 对 Protobuf 服务，JSON 模式默认选用 `plugin/codec/proto/protojson`（严格遵守 Proto3 JSON 规范：`camelCase` 字段名、`int64` 字符串化、`google.protobuf.Timestamp`/`Duration`/`Any`/`oneof` 规范格式），确保与官方 `connect-go` 客户端/服务端 100% 字节级语义互通；同时 `plugin/codec/proto` 提供一行式的 RPC Preset/Bundle 辅助函数，一键装配 gRPC/Connect + `proto`/`protojson`/`gzip` 栈，与 `protoc-gen-go` 生成的 `.pb.go` 无缝衔接。
- **可选 WebSocket Streaming（`plugin/transport/ws`）**：
  - 针对浏览器环境或仅有 HTTP/1.1 基础设施的 ClientStream / BidiStream，协议子协议协商 `connectrpc.1+proto` / `connectrpc.1+json`，单连接承载单次 RPC，支持单字节帧前缀（`M` Leading Metadata JSON 数组、`B` 业务帧［`+proto` 为 Binary 帧、`+json` 为 Text 帧］、`C` Client End-of-Stream、`S` Server `EndStreamResponse` JSON）；服务端支持 `WithAllowedOrigins` 跨站 Origin 白名单控制。

### 3.6 栈 6：异步事件与消息队列（MQ / CloudEvents）

- **Transport**：`testing/argostest` In-Memory Broker（M2）与 `plugin/transport/{nats,kafka}`（M4），入站帧统一受 `transport.LimitRecv` 大小边界保护。
- **Codec Pipeline**：`CloudEventsCodec`（`structured` 或 `binary` 模式，规范映射 `ce_id`, `ce_source`, `ce_type`, `ce_traceparent`）+ `proto`/`json` Serializer
- **投递语义、水位线提交与回复安全边界**：
  - 入站 `Envelope.Delivery` 绑定底层 `Ack`/`Nack(Requeue/Delay)`/`Extend`/`DeadLetter`，并受 `WithMaxRedeliveries` 保护避免毒丸无限重投；停机期间未准入消息通过 `message.DrainReleaser` 无损归还；`Ack` 内置 3 次有界退避重试（`20ms/50ms/100ms`）；对于未成功结算且未移交责任的强类型 `OneWay` Handler 及解码/路由异常，`core/server` 自动执行默认结算（成功 → `Ack`；`IsRetryable(err)` → `Nack(Requeue: true)`；不可重试或解码异常 → `DeadLetter`，无 DLQ 配置返回 `CodeFailedPrecondition` 时回退为 `Nack(Requeue: false)`，而 `CodeUnavailable` 保留未结算重试语义；明确返回 `UNIMPLEMENTED` 时亦回退为 `Nack(Requeue: false)`），手动成功结算后不重复结算，单独 Extend 不算结算；
  - 可选的 [OneWay 延迟结算](developer-guide.md#异步处理与消息结算) 只对显式声明 `message.DeferredDeliverySource` 的 Transport 生效。原生支持 Kafka Consumer Group（撤销分区使旧句柄失效）及 JetStream（按需 Extend）；Core NATS 和无分组 Kafka 不提供该可靠性语义。传输必须在 PacketStream 回调结束前保持结算资源可用；停止接收不能提前关闭 Broker Client。
  - **Kafka 分区连续水位线提交与有界反压**：`plugin/transport/kafka` 内置按 `(Topic, Partition)` 追踪的 `watermarkTracker`，允许消息并发乱序处理，但**仅提交从最低未完成 offset 起连续已确认的前缀**（并在分区 Rebalance `OnPartitionsRevoked` 时清理状态），且受 `WithMaxPendingPerPartition`（默认 `1024`）有界反压保护防止慢消息卡住水位线引发无界积压；
  - **NATS JetStream 校验不覆盖**：启动时若目标 Stream 已存在，默认仅校验其 `Subjects` 是否覆盖当前订阅主题（不覆盖则以 `CodeFailedPrecondition` + `Remediation` 快速失败），**绝不静默调用 `UpdateStream` 覆盖运维侧保留策略/副本数**（仅当显式配置 `WithStreamUpdate(true)` 时才自动更新）；
  - **服务端 `reply_to` 目标前缀白名单（防消息重定向滥用）**：Request-Reply 模式下，服务端向 `mq.reply_to` 回包前强制校验目标主题是否命中 `WithAllowedReplyPrefixes`（Kafka 默认 `<Topic>.reply`，NATS 默认 `_INBOX.` 与 `<Subject>.reply`），未命中目标将被拒绝并记告警日志，防止恶意生产者把响应重定向到任意内部命令主题。

---

## 4. 正交替换证明矩阵

下表说明协议各层如何在**不改动任何一行业务 Handler 与治理/OTel 代码**的前提下独立替换：

| 替换维度 | 保持不变的部分 | 仅替换的插件组件 | 验证结果 |
| :--- | :--- | :--- | :--- |
| **替换 Transport** | IR + Business Handler + BinaryCodec + Proto | `tcp` ↔ `uds` ↔ `tls` ↔ `argostest.MemPipe` | 全量测试通过，0 业务修改 |
| **替换 Serializer** | IR + Business Handler + Connect/Binary Codec + HTTP/TCP | `proto` ↔ `protojson` ↔ `json` | 全量测试通过，0 业务修改 |
| **替换 Compressor** | IR + Business Handler + Codec + Transport | `identity` ↔ `gzip` ↔ `zstd` | 仅报文压缩形态变化，行为一致 |
| **同端口多协议暴露** | 1 份 `.proto` + 1 份业务 Handler + 1 套 Auth/OTel | 挂载 `Negotiator(Connect, gRPC, gRPC-Web, HTTP-REST, MCP)` | 单 HTTP 端口同时响应 5 类客户端 |
