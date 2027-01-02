# 服务治理、可观测性、运行时自省与安全设计

本文档阐述 Argos 如何以**可插拔拦截器与专用插件**的方式提供生产级服务治理、OpenTelemetry 全信号可观测性、运行时自省平面（Admin/Introspection）以及端到端安全防护。

---

## 1. 服务治理与韧性（Governance & Resilience）

所有核心治理能力均首先在 `plugin/governance/` 以 **0 第三方依赖**方式提供标准实现，并通过 `core/pipeline.Interceptor` 挂载到 Client/Server/Peer 对称管道中。

### 1.1 命名发现、路由与负载均衡（Client Per-Attempt 层）

- **`naming.Registry`**：发现可用后端 `Endpoint` 列表，支持流式 Watch 增量更新。标准内置 `static`（直连/列表 + `Set` 实时推送）与 `dns`；扩展模块提供 `k8s`、`etcd`。
- **`naming.Selector`**：内置惰性 `Watch` 驱动的内存端点快照缓存（`Close()` 释放；当自定义 `Registry` 未实现 `Watch` 时自动降级单次 `Resolve`），消除热路径逐次 RPC 同步网络查询。
- **`naming.Router`**：基于请求 `Envelope.Meta`（如环境标、灰度标签 `x-canary`、区域亲和标签）过滤候选实例集合。
- **`naming.LoadBalancer`**：从过滤后的集合挑选单个目标端点，默认内置：
  - `RoundRobin`（平滑轮询）
  - `P2C-EWMA`（Power of Two Choices + 指数加权移动平均延迟/错误率，默认生产推荐）
  - `ConsistentHash`（一致性哈希，按端点快照原子缓存已排序的 FNV-1a 虚拟节点环，支持按 Meta/Request Key 做 $O(\log(N \cdot R))$ 零分配亲和路由）
- **闭环反馈**：每次 Per-Attempt 请求结束后向 `Selector` 回传耗时与是否故障（含是否 `Retryable`），实时调节 P2C-EWMA 权重。

### 1.2 推荐拦截器执行顺序（Server & Client）

- **Server 入站链（从外到内）**：
  1. `Recovery`：捕获 Panic 转化为 `CodeInternal`（附带脱敏堆栈日志），防止单请求崩溃整个进程；
  2. `Telemetry (OTel / slog)`：提取上游 TraceContext/Baggage、创建 Server Span、记录指标与结构化日志；
  3. `DeadlineClamp`：读取跨协议透传的剩余超时预算并收窄本机 `ctx`（受服务端上限配置限制）；
  4. `AuthN & AuthZ`：验证凭据注入 `security.Identity` 至 `context.Context`，结合 RBAC/ABAC 与 IR `side_effect` 执行权限检查；
  5. `RateLimit / ConcurrencyLimit`：基于令牌桶 / 并发度 / 自适应背压限流（超限返回 `CodeResourceExhausted` + `RetryAfter`）；
  6. `Validate`：执行零反射 DSL 规则校验（失败返回 `CodeInvalidArgument` + `Remediation`）；
  7. `ErrorMapper (plugin/governance/errmap)`：对采用 DDD 分层的业务应用，在边界集中将纯 Domain 哨兵/类型错误映射为规范 `*errors.Error`（含 `WithFallback` 内部错误脱敏与 `GenericMessage` 通用安全文案），保持 `internal/domain` 零框架耦合；
  8. `Redact(out)`：在日志/Trace/录制出口前脱敏标记 `sensitive` 的字段。
- **Client 出站链（Logical Call vs Per-Attempt）**：
  - **外层 Logical Call（每次业务调用执行 1 次）**：`OTel Logical Span → DeadlineClampAndPropagate (min(parent, defaultTimeout)) → Service RateLimit / Breaker → Retry / Hedging`；
  - **内层 Per-Attempt（每次重试/对冲尝试执行 1 次）**：`Selector (Watch Cache→Router→LB) → CallInfo Inject(Endpoint, Attempt) → Instance Breaker → Validate → OTel Attempt Span + Trace Inject → Codec + Transport → Selector Feedback`。
- **可配置 Filter 编排与低层 `PacketFilter` 边界**：
  - 上述所有拦截器均可通过 `pipeline.FilterSpec` / `filters.<stage>`（YAML 或 `--set`）按 `services`、`methods`、`exclude_methods`、`protocols`、`patterns` 与 IR `side_effects`（如针对 `destructive` 操作统一注入审计/审批）动态匹配与热更新；所有业务路径（含 `Client.OpenStream`/`DoStream`、`DecodeRequest` 失败、`Unimplemented` 与 `Peer` OneWay 通知）均经过 Filter 链并在 `/introspect/manifest` 可观测。
  - 若需拦截尚未解码的原始字节（如原始 Body HMAC 验签、心跳/握手控制帧审计或抓包），通过 `core/transport.PacketFilter`（配置块 `filters.packet`，按 `Priority` 稳定排序并按 `protocols` / `directions` 匹配）显式挂载，未配置时零开销。

### 1.3 关键韧性边界

- **级联超时收窄与透传（Timeout）**：`timeout.ClientInterceptor(d)` 对 Unary 与 Stream 均取 `min(调用方现有剩余 Deadline, d)` 收窄超时并通过 `x-argos-deadline-ms` 跨协议透传；`timeout.ServerInterceptor(default, max)` 解析入站剩余预算并在 `[0, max]` 内收窄执行。
- **幂等保护的重试与对冲（Retry / Hedging）**：仅当错误满足 `err.Retryable == true` **且**操作在 IR 中声明 `idempotent == true`（或调用方显式授权允许非幂等重试）时才触发自动重试；严格遵守剩余 `Deadline` 预算、指数退避 + Jitter，且 `RetryAfter` 上限受 `Policy.MaxRetryAfter`（默认 `DefaultMaxRetryAfter = 1m`）封顶，防止恶意或异常远端诱导长休眠。
- **分桶滑动窗口熔断器（Circuit Breaker）**：支持按 `Service/Method` 维度（Logical 层）或按 `Endpoint` 维度（Per-Attempt 层，自动隔离单台坏节点）以**多子桶滑动窗口**（默认 `Buckets=10`）平滑统计错误率，消除固定窗口边界倍增；`CodeCanceled` 视为中性不计入故障；在 `Half-Open` 探测发生 panic 时通过 `defer` 释放 `halfOpenInFlight` 槽位避免卡死；并通过 LRU 上限（默认 `MaxKeys=10_000`）+ `IdleTTL`（默认 `10m`）防止高基数键 OOM（永不驱逐处于有效 `Open` 冷却期或存在在途探测的 `Half-Open` 键）。
- **分键限流器（RateLimit）**：支持全局或按 `Policy.KeyFunc` / `AllowKey(key)` 分维度令牌桶与并发度限流，同样具备 `MaxKeys=10_000` LRU 与 `IdleTTL=10m` 自动回收（且永不驱逐存在在途请求 `inFlight > 0` 的键）。

---

## 2. 可观测性（Observability）

### 2.1 内核零重依赖桥接（`core/telemetry`）

- `core/` 不引入任何 OpenTelemetry SDK，仅在 `core/telemetry` 定义极简的观察回调接口与 Go 标准库 **`log/slog`** 处理器。
- 当未挂载 OTel 插件时，默认使用极轻量 `slog` 结构化日志且零分配空转 Tracing；挂载 `plugin/telemetry/otel` 后自动接管全部信号。

### 2.2 `plugin/telemetry/otel`（独立子 `go.mod`）

- **零隐式 `OTEL_*` 环境变量读取**：`NewProvider(Options{...})` 显式装配 `Sampler`（默认 `ParentBased(AlwaysSample)`）、`SpanLimits`（基于 SDK 常量构造而非读取环境的 `NewSpanLimits()`）、`ExemplarFilter` 与 `BatchSpanProcessor` 参数，确保行为完全由代码/显式配置决定。
- **Traces（跨异构协议不断链）**：
  - 自动在所有协议（gRPC `Grpc-Metadata`、Connect Headers、HTTP Headers、自定义二进制 Meta、MCP `_meta.traceparent`、CloudEvents `traceparent` 扩展属性）中注入与提取 **W3C TraceContext**（`traceparent`、`tracestate`）和 `baggage`；
  - 支持将跨 2~3 跳异构协议调用（如 `HTTP/REST → 自定义二进制 TCP → MQ Bus`）拼成完整单一 Trace 树。
- **Metrics（遵循 OTel RPC/Messaging 语义约定）**：
  - 核心指标覆盖请求计数、耗时直方图（Server/Client 按 protocol、service、method、code 分维）、当前在途请求数/活跃流数、流收发帧计数与字节数、重试次数、熔断与限流拒绝次数。
  - 实现可选 `telemetry.ContextMeter`（`RecordCounter`/`RecordHistogram`/`RecordUpDown`）并在拦截器中传入活跃 Span `ctx`，以 `TraceBasedFilter` 绑定 OTel Exemplar；未匹配路由统一收敛至 `_unmatched` 防止指标标签基数爆炸。
- **Logs（Trace 关联结构化日志与 Body 安全控制）**：
  - 自定义 `slog.Handler` 自动从 `ctx` 提取 `trace_id`、`span_id`、`service`、`method`、`caller_kind` 并注入每条日志记录，支持 OTLP Export 与配置热更新日志级别（`dynamic`）。
  - 请求体调试日志默认关闭，仅在显式配置 `otel.WithRequestBodyLogging(true)` 时于 `Debug` 级别输出经 `Redactor` 脱敏后的 Body。

---

## 3. 运行时自省平面（`plugin/admin`）

`admin` 插件默认绑定独立隔离端口或 UDS 监听（不与业务流量混用），并具备安全加固能力：
- **鉴权钩子（`Options.Auth`）**：支持为 `/debug/pprof/*` 与 `/introspect/*` 挂载认证/鉴权回调（未认证映射 `401`，无权限映射 `403`）；健康探针 `/healthz` 与 `/readyz` 默认豁免以便 K8s kubelet 探测（`/readyz` 对外仅暴露脱敏后的规范错误码状态）。
- **非回环监听告警与超时防护**：当 `ListenAddr` 绑定非 loopback 地址（如 `:9090` / `0.0.0.0:9090`）且未配置 `Auth` 时启动即打印 `Warn` 安全告警；底层 HTTP Server 默认配置 `ReadHeaderTimeout` 与 `IdleTimeout`。

| 端点 | 用途与返回值 |
| :--- | :--- |
| `GET /healthz` | 进程存活探针（Liveness，豁免 `Auth`） |
| `GET /readyz` | 就绪探针（Readiness，豁免 `Auth`）：汇总所有 `ReadyChecker` 插件的逐项就绪状态 JSON；停机摘流期间立即返回 `503` |
| `GET /debug/pprof/*` | 标准 Go 性能与 goroutine 剖析（支持 Go 1.27 goroutine leak profile） |
| `GET /introspect/manifest` | 返回当前 `app.App` 完整的运行快照：已加载插件及 DAG 依赖、生效协议栈、注册服务与路由表、以及关联的 Agent Tool Manifest |
| `GET /introspect/config` | 返回当前生效的配置全文及逐字段来源溯源（Defaults/YAML/Flags/Overrides），匹配 `Sensitive`、`IsSensitiveName`、`MarkSensitive` 或插件 `ConfigSchema`（`writeOnly`/`x-sensitive`）的字段强制脱敏 |
| `GET /introspect/governance` | 返回各端点实时健康评分、熔断器开闭/分桶/追踪键数状态与限流剩余配额/追踪键数 |

---

## 4. 安全与数据保护（Security）

1. **传输加密与证书热轮转**：
   - **`plugin/security/mtls`**：提供统一 TLS 1.3 配置与基于 `GetCertificate` / `GetConfigForClient` 及动态 Root CA 校验的证书无感热轮转，供 `tcp/tls`、`http`、`ws` 等全部传输插件共享；并提供 `ServerInterceptor` 从 `security.PeerCertFromContext(ctx)` 读取已校验对端叶证书注入 `security.Identity`（`PrincipalService`）。
2. **主体模型（`security.Identity`）**：
   - 严格通过 `context.Context` 传递，区分 **`PrincipalType`：`Human` / `Service` / `Agent`**，并携带 `SubjectID`、`Scopes`、`DelegatedBy`（当 Agent 代表某个人类用户发起委托调用时保留双主体审计上下文）。
3. **插件化认证（AuthN）与细粒度授权（AuthZ）**：
   - **`plugin/security/apikey`**：预哈希 SHA-256 常数时间校验 + 动态热轮转（`Reload` 基于 `baseOpts` 全量重建以即时吊销已移除 Key）。推荐使用 `KeyEntry.KeySHA256`（配置项 `key_sha256`，支持可选 `sha256:` 前缀与大小写不敏感 64 位十六进制校验）及 `apikey.HashKey(key)` 避免明文密钥落盘；`key` 与 `key_sha256` 在同一条目中严格互斥，且 `Inspect()` 仅返回计数不泄露明文或摘要。默认**不信任**客户端自带的 `x-delegated-by` 委托头，仅在显式配置 `WithTrustedDelegationHeader(true)`（用于受信任网关后置）时才采纳。
   - **`plugin/security/jwt`**：独立 `go.mod`，使用隔离 `&http.Transport{Proxy: proxy}`（零 `http.DefaultTransport`），支持静态公钥与 RFC 7517 JWKS 自动刷新（内置 `context.WithoutCancel` 解耦、刷新冷却 `WithJWKSRefreshCooldown` 与指数退避 `WithJWKSFailureBackoff` 防击穿）；支持显式 `HS*` 与 `RS*/ES*/EdDSA` 算法白名单校验、Token 长度上限与 JWK `alg` 绑定；配置热更新严格校验证书/密钥/时长合法性。
   - **`plugin/security/rbac`**：支持基于路径/角色及 IR 语义注解授权；**默认遵循安全优先的 Fail-Closed 策略（规则集为空时默认拒绝 `PermissionDenied`，即使显式开启 `WithAllowEmptyRules(true)` 仍对全部主体 `Anonymous`/`Human`/`Service`/`Agent` 拒绝 `SideEffectDestructive` 操作并输出 `Warn` 告警）**；针对 `PrincipalAgent` 主体实行**保守破坏性保护**——不仅 `side_effect == destructive`，连未显式声明 `side_effect` 且 `idempotent == false` 的操作也视为潜在破坏性操作，必须显式授权并通过 `WithAgentApprovalHook` 审批钩子。`Reload` 基于 `baseOpts` 全量重建以即时撤销已删除规则。
4. **基于 DSL 与安全边界的自动脱敏（PII Redaction & Error Hygiene）**：
   - 凡在 DSL/IR 中标注 `sensitive = true` 的字段，`plugin/security/redact` 确保其在结构化日志（含敏感 `WithGroup` 子树全量掩码与 `error` 属性脱敏）、OTel Span 属性、错误 `Detail.Debug`、以及 `argostest` 流量录制文件（含 JSON 字节载荷 `UseNumber` 保留精度）中 100% 脱敏掩码。
   - `core/server` 与 `core/peer` 在线级错误出口默认通过 `errors.Sanitize` 清理 `CodeOK`/`CodeInternal`/`CodeUnknown`/`CodeDataLoss` 及越界错误码的内部详情与原始 `Detail.Debug`（开发调试可显式开启 `WithExposeInternalErrors(true)`）。
