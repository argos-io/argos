# ADR-0010：零环境变量依赖、配置/治理语义收紧与协议安全边界

- **状态**：Accepted
- **日期**：2026-12-15

## 背景

继 [ADR-0009](0009-runtime-hardening-lifecycle-limits-and-error-hygiene.md) 收紧内核运行时边界之后，全量评审进一步暴露了配置、容器启停、治理韧性、Agent 安全与多协议实现中的隐式行为与风险：

1. 隐式环境变量（`ARGOS_*`、`KUBERNETES_SERVICE_HOST/PORT`、`HTTP_PROXY`、`OTEL_*`）导致同一二进制在不同宿主机环境下产生不可预期行为，违背“显式配置、零隐藏全局状态”的工程原则；
2. `config.Decoder.Duration()` 把裸整数当作纳秒（例如 `timeout: 5` 变成 `5ns`），极易误配；
3. `App.Reload` 传入临时 `draft` 的 `Sub` 句柄，若插件缓存了该句柄，后续再次热更时读到旧快照；
4. `WithEnabledPlugins` 切换为显式白名单后不会自动纳入其 `DependsOn` 传递依赖，导致易错的隐式缺依赖；
5. 熔断器采用固定（翻转）窗口且按 key map 无容量上限，高基数 key 可无界增长；
6. 未声明 `side_effect` 的操作对 Agent 默认被视为非破坏性；RBAC 空规则集静默放行；
7. MCP Streamable HTTP 未校验已签发会话 ID 与 Origin（本地回环存在 DNS Rebinding 风险）；
8. `httpjson` 在未声明 `HTTP.Params` 时自动把全部 Query/Header 绑定覆盖到请求体；
9. Kafka 并发处理直接提交单条 offset 导致实质上的 at-most-once；NATS/Kafka 服务端会向任意 `reply_to` 回包；JetStream 启动时直接覆写已有 Stream 配置。

## 决策

1. **全仓零环境变量依赖**
   - 移除 `core/config` 的 `SourceEnv` 与 `Store.LoadEnv`；固定配置优先级更新为：`Code Defaults < Optional YAML (--config) < CLI Flags (--set / flags) < Explicit Go Overrides`（同步修订 [ADR-0005](0005-zero-config-first-and-single-yaml-format.md)）。
   - `cmd/argos`（`config explain`）与 `examples/multiprotocol` 不再读取 `os.Environ()`。
   - `plugin/naming/k8s` 不再读取 `KUBERNETES_SERVICE_HOST/PORT`（未显式指定 `APIServer` 时默认使用集群标准 DNS `https://kubernetes.default.svc`，保留 ServiceAccount 文件读取）；`k8s`、`etcd`、`jwt` 与 `ws` 不再克隆 `http.DefaultTransport`，统一构造隔离的 `&http.Transport{Proxy: nil, ...}` 并支持显式 `WithProxy(...)`（已按 [ADR-0014](0014-security-hardening-and-broker-test-isolation.md) 彻底移除 `http.DefaultTransport` 引用）。
   - `plugin/telemetry/otel` 总是显式传入 `Sampler`（默认 `ParentBased(AlwaysSample)`）、常量构造的 `SpanLimits`（不调用读 env 的 `sdktrace.NewSpanLimits()`）与 `BatchSpanProcessor` 默认参数，避免隐式读取 `OTEL_*`。

2. **严格 Duration 解析、活视图 Reload 句柄与传递依赖拉起**
   - `config.Decoder.Duration(key, def)` 签名改为 `(time.Duration, error)`（同步提供 `config.ParseDuration`），`cfgval.Duration` 与 `plugin/security/jwt` 统一遵守：**接受带单位时长字符串（如 `"5s"`）、`time.Duration` 与数字 `0`（表示禁用），任何非零裸数字返回 `CodeInvalidArgument` + `Remediation`**。
   - `config.Store.Reload` 的 `draft` 在热更完成（提交或中止）后自动将派生的 `Decoder` 切换回父 `Store` 活视图，保证插件无论在 `Start` 还是 `Reload` 保存的句柄均持续读取最新已提交快照；`App.Reload` 维持 `prepare → onApply → commit` 尽力语义（单插件失败即中止 `Store` 提交，已成功插件不自动回滚）。
   - `App` 保持 `WithEnabledPlugins` 显式白名单语义，同时自动拉起白名单插件的 `DependsOn` 传递依赖；缺失依赖在 `Start` 时返回 `CodeFailedPrecondition` 并给出包含缺失 Ref 的 `Remediation`。

3. **Agent 保守安全边界与 RBAC 告警**
   - `core/contract` 新增 `(*Operation).IsPotentiallyDestructiveForAgent()`：`SideEffectDestructive` 恒返回 `true`；未声明 `SideEffect`（`""`）且未标注 `Idempotent: true` 的操作同样视为可能破坏性。`schema/ir`、`plugin/codec/mcp`（`destructiveHint`）与 `plugin/security/rbac`（`PrincipalAgent` 审批门禁，配合 `security.Action.Idempotent`）统一执行该规则。
   - `plugin/security/rbac` 默认 Fail-Closed（空规则拒绝）；若显式开启 `WithAllowEmptyRules(true)`，按 [ADR-0014](0014-security-hardening-and-broker-test-isolation.md) 修订：对**全部主体**（`Anonymous`/`Human`/`Service`/`Agent`）仍拒绝 `SideEffectDestructive`，并在构造时通过可注入 `WithLogger` 输出一次 `Warn` 告警。

4. **治理窗口与有界内存**
   - `plugin/governance/breaker` 升级为分桶滑动窗口（`Buckets`，默认 `10` 桶）；`breaker` 与 `ratelimit`（新增 `AllowKey` / `Policy.KeyFunc`）的按 key 映射均增加 LRU 上限（`MaxKeys` 默认 `10_000`）与空闲 TTL 淘汰（`IdleTTL` 默认 `10m`），且绝不淘汰冷却期内的 `Open` / 在途 `HalfOpen` 熔断器或在途 `inFlight > 0` 的限流桶。
   - 配套治理与安全加固：`apikey` 默认忽略 `x-delegated-by`（需 `WithTrustedDelegationHeader` 显式开启）、`jwt` 严格重载与 JWKS 退避、`otel` 请求日志降级为 Debug 且脱敏 Header、`errmap` 统一 `GenericMessage`、`retry` 上限 `MaxRetryAfter` 1m、CLI 严格 Flag 校验与 `ExitInternal=1`。

5. **协议与 MQ 安全边界**
   - **MCP Streamable HTTP（`plugin/codec/mcp`）**：实例级会话表校验已签发 `Mcp-Session-Id`（未知/过期返回 HTTP `404`）、`DELETE /mcp` 终止会话返回 `204`、空闲 TTL 默认 `30m`、上限默认 `10_000`（满额清理过期后返回 `503` 保护现有会话）；支持 `WithAllowedOrigins` 白名单，未配置时在回环监听/Host 下默认拒绝非本地 `Origin` 返回 `403` 防护 DNS Rebinding。
   - **HTTP/REST 参数绑定（`plugin/codec/httpjson`）**：仅绑定契约声明的 `HTTP.Params`（未写 `Params` 时仅绑定路由模板路径占位符）；未声明的 Query/Header 绝不覆盖 JSON 请求体；同名冲突时 Path 参数恒优先生效。
   - **Kafka（`plugin/transport/kafka`）**：引入按分区连续水位线提交器（`watermarkTracker`），仅提交此前全部 offset 均已结案的最大连续 offset（乱序 Ack 缓冲、未结案/非重入队 Nack 阻挡水位线、分区撤销自动清理），提供严格 at-least-once 语义。
   - **NATS / Kafka `reply_to` 与 JetStream Stream**：服务端回包仅允许目标匹配 `WithAllowedReplyPrefixes`（NATS 默认 `_INBOX.` + `<subject>.reply`，Kafka 默认 `<topic>.reply`），越权目标打 `Warn` 日志并丢弃；JetStream 已有 Stream 默认仅校验 Subject 覆盖不覆盖原配置（不匹配返回 `CodeFailedPrecondition`），需显式 `WithStreamUpdate(true)` 才追加更新。
   - **通用协议加固**：`httpjson`/`grpc`/`connect` 响应头禁止反射敏感/hop-by-hop 头；`framer` 统一默认上限与 SSE `\r`/`\n` 防注入；`yaml` 拒绝多文档与超 16 MiB 输入；`ws`/`etcd`/`k8s`/`static`/`binary`/`cloudevents` 全量韧性修复。

## 备选方案

- **保留 `ARGOS_*` 环境变量层**：仍会引入隐式环境耦合与 YAML 键名映射歧义，经用户确认彻底移除。
- **为 `App.Reload` 引入两阶段 `Prepare/Commit` 插件接口**：显著增加所有插件实现复杂度，改为统一活视图 `Decoder` + 明确文档化尽力语义。
- **MCP 会话满额时执行 LRU 驱逐**：易遭 `initialize` 洪泛驱逐合法活跃会话，故采用先清理过期再返回 `503` 拒绝新会话。

## 影响与约束

- 调用方不再能通过 `ARGOS_*`、`KUBERNETES_SERVICE_HOST/PORT`、`HTTP_PROXY` 或 `OTEL_*` 隐式影响框架行为，应通过显式 Go Option、CLI `--set`/Flags 或可选 YAML 传递。
- 使用 `config.Decoder.Duration` 的调用方需处理新增的 `error` 返回值，且所有时长配置必须带单位（如 `"5s"`）或为 `0`。
- 使用 NATS/Kafka 自定义非默认命名 `reply_to` 主题的服务端需显式调用 `WithAllowedReplyPrefixes(...)`。
