# ADR-0015：操作注销、会话/请求生命周期钩子、MCP 双向 Elicitation 与预计算哈希 API Key

- **状态**：Accepted
- **日期**：2027-01-02

## 背景

随着 Argos 支撑动态能力控制面（如按需加载/卸载 schema 工具）与交互式 Agent 协议（MCP `2025-11-25`），现有核心与内置插件暴露出以下通用能力缺口：

1. **动态操作注销**：`contract.Registry`、`server.Server` 与 `peer.Peer` 仅支持注册操作，无法在运行时卸载工具或路由并安全回收空前缀节点。
2. **协议层会话终止与请求作用域取消**：`server.Server` 在清洁 `io.EOF` 半关闭时不取消在途 Handler，且 `protocol.Protocol` 缺乏可选钩子来在 `connWg.Wait()` / `inFlight.Wait()` 之前解除挂起的双向请求，导致 Stdio EOF 场景存在死锁风险；同时无法在不破坏 `FilterChain` 热更语义的前提下追踪按 `(sessionID, reqID)` 索引的请求取消作用域。
3. **MCP 协议版本、能力与双向请求/Elicitation**：`plugin/codec/mcp` 默认停留在旧版且未校验 `MCP-Protocol-Version` HTTP 头，未保留客户端 `clientInfo` / `capabilities`，也不支持服务端反向发起 `elicitation/create`（`form` / `url` 模式）、双向 `notifications/cancelled`、`tools/list_changed`、`CodeUnauthenticated` → HTTP `401` 映射及认证后的 `POST /mcp` 客户端响应关联。
4. **API Key 明文存储风险**：`plugin/security/apikey` 仅接受明文 `key`，配置文件与内存条目难以避免明文密钥落盘。

## 决策

1. **内核层安全注销（`core/contract`、`core/server`、`core/peer`）**
   - 新增 `(*contract.Registry).Unregister(service, method string) bool`，原子移除操作与路由前缀树叶子并自底向上裁剪空节点（`pruneTrie`）；已进入执行路径的在途请求不受影响。
   - 新增 `(*server.Server).Unregister(service, method string) bool`（同步移除 `unaryHandlers` / `streamHandlers` 与 `contracts` 条目）与 `(*peer.Peer).Unhandle(service, method string) bool`。

2. **可选协议钩子（`core/protocol`、`core/server`、`core/peer`）**
   - 保持 `protocol.Protocol` 现有签名兼容不变，新增两个可选接口：
     - `SessionCloser`（`CloseSession(session message.SessionView, err error)`）：在 `servePacketStream` 与 `Peer.Run` 中以 LIFO `defer` 顺序保证**先于** `connWg.Wait()` / `inFlight.Wait()` 触发，且在排空/读错误/控制帧错误路径显式调用，及时唤醒挂起的反向调用并避免 Stdio EOF 死锁。
     - `RequestScopeHook`（`StartRequest(ctx context.Context, env *message.Envelope) (context.Context, func())`）：在流头解析、流式分发与 Unary goroutine 内包裹请求上下文与清理函数，支持按请求粒度的 `notifications/cancelled` 取消追踪及 HTTP 调用通道释放，不侵入 `FilterChain` 热更语义。
   - 在 `core/peer` 的响应路径补齐 `codec.WithRequestMeta`、`RequestScopeHook`、`encCtx`/`writeCtx` 分离及 `http.skip_empty_write` 语义。

3. **MCP 版本协商、会话元信息与动态工具列表（`plugin/codec/mcp`）**
   - 声明 `MCPProtocolVersion20251125`（设为默认 `MCPProtocolVersion`）、`MCPProtocolVersion20250618` 与 `MCPProtocolVersion20250326`，在 `initialize` 协商并回显最匹配版本（未知版本回退最新支持版本），并在 Streamable HTTP `GET` / `DELETE` / 非 `initialize` `POST /mcp` 上校验 `MCP-Protocol-Version` 头（缺失保持向后兼容，不支持的值返回 HTTP `400`）。
   - 解析并保留客户端 `clientInfo`、`capabilities`（兼容 `{"elicitation": {}}` 仅表示 `form` 模式、`form` / `url` 显式声明）与协商版本，通过只读 `(*Protocol).SessionInfo(ctx)` / `(*Protocol).SessionInfoByID(sid)` 暴露。
   - 新增 `WithToolsListChanged(bool)` 与 `(*Protocol).NotifyToolsListChanged(ctx)`，并将 `NotifySession` / `BroadcastNotification` 扩展支持 `ModeStdio`。

4. **MCP 双向请求、Elicitation、取消与 HTTP 401 鉴权（`plugin/codec/mcp`）**
   - 新增 `(*Protocol).RequestClient(ctx, method, params)`、`(*Protocol).Elicit(ctx, req)`（支持 `form` / `url` 双模式与客户端能力前置校验）、`(*Protocol).NotifyElicitationComplete(ctx, sid, eid)` 与 `URLElicitationRequiredError`（JSON-RPC `-32042` + `data.elicitations`）。
   - **Streamable HTTP**：当 `POST /mcp` 显式携带 `Accept: text/event-stream` 且发出反向请求时，按需将当前响应升级为 SSE 流；否则回退投递至**单个**活跃 `GET /mcp` SSE 订阅者（避免重复投递，同时保持通知广播语义不变）。客户端回传的 JSON-RPC 2.0 响应帧路由至受协议隔离与认证拦截器保护的隐藏操作 `_mcp/client/response`，完成鉴权后再按会话关联唤醒挂起请求并返回 `202 Accepted`（杜绝未鉴权伪造响应注入）。
   - **Stdio 与 `Peer` 共存**：`server.Server` 路径通过 `ControlHandler` 拦截客户端响应与 `notifications/cancelled`，使用 `argos-srv-*` ID 前缀与 `core/peer.Peer` 的 `p-*` 关联 ID 互不干扰；被取消或超时的出站请求丢弃迟到响应。
   - **双向取消与 HTTP 401**：`ctx` 取消/超时主动向客户端发送 `notifications/cancelled`；客户端发来 `notifications/cancelled` 时取消对应在途 Handler（Stdio 按规范静默抑制响应，HTTP 正常结束 POST）；Streamable HTTP 将 `errors.CodeUnauthenticated` 映射为 HTTP `401 Unauthorized`（覆盖 `POST`/`GET`/`DELETE /mcp` 与收集式流式工具），而 `tools/call` 的业务 `CodePermissionDenied` 仍保持 `CallToolResult{isError:true}`。

5. **预计算 SHA-256 API Key（`plugin/security/apikey`）**
   - 新增 `HashKey(key string) string` 与 `KeyEntry.KeySHA256`（配置项 `key_sha256`，兼容可选 `sha256:` 前缀，大小写不敏感 64 位十六进制校验）。
   - `compileEntries` 与 `Reload` 强制 `key` 与 `key_sha256` 二选一互斥且校验摘要格式；`Inspect` 仅返回计数，不泄露明文或摘要。

## 影响与约束

- `core/go.mod` 与根 `plugin/go.mod` 维持 **0 第三方依赖**，零包级可变运行时单例，零隐式环境变量读取，满足 `argos doctor` 全项门禁。
- Streamable HTTP 客户端若发送 `MCP-Protocol-Version` 头，必须使用 `2025-11-25`、`2025-06-18` 或 `2025-03-26`。
- 使用 `apikey` 或 `jwt` 保护的 Streamable HTTP 服务端会将未认证请求（含 `tools/call`、`GET /mcp` 与客户端响应帧 `POST /mcp`）统一拒绝为 HTTP `401`。
- 涉及 `core/` 与协议组装的公共变更已同步至 `docs/protocol-composition.md` 与 `docs/api-reference.md`。
