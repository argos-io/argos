# ADR-0009：运行时加固——连接生命周期、资源边界与错误卫生

- **状态**：Accepted
- **日期**：2026-12-15

## 背景

全量项目评审发现内核运行时（`core/server`、`core/client`、`core/peer`、`core/transport`、`core/errors`）在生产负载与对抗输入下存在若干缺口：

1. `Server.Drain` 只等待在途请求，空闲长连接与握手阶段卡住的连接无法被回收，停机可能无限挂起；
2. 单连接上的请求并发无上限，慢处理器 + 高频小包即可放大内存与 goroutine；
3. `Client.OpenStream` 返回的流没有确定的释放点，调用方忘记读到 EOF 会泄漏底层连接；
4. 服务端流在 `Recv` 期间不处理控制帧（心跳/取消），也不能把同连接上其他关联 ID 的一元请求分派出去；
5. 未成帧的 `PacketStream`（如消息队列、整包 HTTP）缺少统一的接收大小上限；
6. 处理器 panic 会直接终止进程；连接断开后处理器 ctx 不取消；
7. `INTERNAL`/`UNKNOWN`/`DATA_LOSS` 错误把内部 `Cause`、调试信息原样返回给远端；
8. Admin 自省端口无鉴权入口，`config explain` 只按 Schema 标记脱敏。

## 决策

1. **连接生命周期（`core/server`）**
   - 新增 `DefaultHandshakeTimeout`（10s）与 `WithHandshakeTimeout(d)`：协议协商/握手期间超时即关闭底层流，握手 ctx 同步受限。
   - Server 持有 `baseCtx` 并跟踪所有活跃连接。`Drain(ctx)`：先等待在途请求 → 强制关闭剩余空闲连接 → 等待所有 `Serve` 循环退出；`ctx` 到期时强制关闭并返回 `DEADLINE_EXCEEDED`。`Serve` 的 ctx 取消同样强制关闭连接；Drain/Shutdown 之后再 `Serve` 返回 `FAILED_PRECONDITION`。
   - 新增 `DefaultMaxConcurrentRequestsPerConn`（1024）与 `WithMaxConcurrentRequestsPerConn(n)`：达到上限时读循环阻塞形成背压，而非无界派生 goroutine。
   - 截止时间统一钳制到 100 年以内，避免溢出。
2. **流语义**
   - `Client.OpenStream` 返回的流实现 `io.Closer`，在 `Close`、ctx 取消或 `Recv` 返回终结错误（含 `io.EOF`）时释放底层连接；新增 `client.CloseStream(s)` 便捷函数。已向调用方交付数据之后发生的错误不再可重试。
   - 服务端流 `Recv` 期间应用 `ControlHandler`；同连接上非本流的非空关联 ID 被分派到一元处理路径；流占用连接期间的嵌套流请求返回可重试 `UNAVAILABLE`。
3. **资源边界**
   - 新增 `transport.LimitRecv(ps, max)`：对未自带等价上限的 `PacketStream` 施加接收上限，超限返回 `RESOURCE_EXHAUSTED`。Server、Client、Peer 统一套用。
   - `envelope5` 在 `maxBytes <= 0` 时回落到 `transport.DefaultMaxRecvMsgSize`，载荷按实际到达字节渐进扩容，仅凭帧头无法钉住大块内存。
   - `pipeline.FilterChain` 解析缓存仅缓存命中操作，且上限 4096 项。
   - HTTP 传输新增 `WithReadHeaderTimeout` / `WithIdleTimeout` / `WithMaxHeaderBytes`（默认 10s / 2m / 1 MiB）。
4. **故障隔离**
   - Server 与 Peer 恢复处理器 panic：记录堆栈，向对端返回 `INTERNAL "internal error"`；`peer.WithLogger` 注入日志器。
   - 连接出现**非 `io.EOF`** 的读错误时取消该连接上全部处理器 ctx。`io.EOF` 被刻意排除：客户端在一元/OneWay 请求发送后会 `CloseWrite` 半关闭，读到 EOF 并不代表对端离开。
   - Client 在读到意外 `io.EOF` 时返回可重试 `UNAVAILABLE`；Peer 每次尝试克隆 Envelope 并独立捕获关联 ID。
   - `PacketFilter` 入站返回 `(nil, nil)` 表示丢弃该报文（未配置时仍为零包装零开销路径）。
   - FIFO `Correlator` 中被取消的等待者保留其槽位，避免后续响应错配。
5. **错误卫生（`core/errors`）**
   - 新增 `errors.PublicMessage(code)`、`errors.IsOpaque(code)`（`UNKNOWN`/`INTERNAL`/`DATA_LOSS`）与 `errors.Sanitize(err)`：剥离 `Cause` 与 `Detail.Debug`；不透明错误码的消息替换为通用文案并清空 `Remediation`。
   - Server 与 Peer 在所有写回远端的路径上默认脱敏；`server.WithExposeInternalErrors(true)` / `peer.WithExposeInternalErrors(true)` 仅建议用于本地调试。
   - 需要跨线传递的机器可读信息必须放入 `Detail.Value`（例如 MCP JSON-RPC 错误码），不得依赖 `Detail.Debug`。
   - `errors.From` / `errors.IsRetryable` 对 typed-nil 安全。
6. **运维面安全**
   - `admin.Options.Auth func(*http.Request) error`：保护除 `/healthz`、`/readyz` 外的全部端点（`UNAUTHENTICATED` → 401，其他 → 403）；非回环地址监听且未配置 `Auth` 时输出告警。Admin HTTP 服务设置 `ReadHeaderTimeout`/`IdleTimeout`。
   - `config.IsSensitiveName(path)`：末段命名形如 `key`、`*_key`、`*-key` 或包含 token/password/secret/credential/hmac 等即视为敏感；`config.Store.MarkSensitive(paths...)` 标记路径及其子树；`App.Start` 自动把插件 `Descriptor.ConfigSchema` 中 `writeOnly: true` 或 `x-sensitive: true` 的属性标记为敏感。`Explain` 对三者统一脱敏。

## 备选方案

- **Drain 仅等待、不强制关闭**：长连接客户端可无限期阻止停机，否决。
- **读到 EOF 即取消处理器 ctx**：会误杀半关闭后的正常一元请求，否决。
- **默认透传内部错误、由用户自行脱敏**：违背“禁止暴露底层内部错误或敏感 PII”的约束，否决。
- **始终包装 PacketFilter 以支持丢弃**：破坏未配置时的零开销保证，改为在已配置链内部支持 nil 丢弃。

## 影响与约束

- 依赖 `OpenStream` 后“不读到 EOF 也保持连接”的调用方必须显式 `Close`/`client.CloseStream`。
- 依赖错误消息中内部细节的远端测试需改为断言错误码，或在测试中开启 `WithExposeInternalErrors`。
- 新增/修改 `Transport`、`Framer` 时，必须保证在 `LimitRecv` 之外自身仍执行 `MaxRecvMsgSize` 校验。
