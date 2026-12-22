# ADR-0014：纵深安全加固、协议/代码生成边界收敛与重依赖 Broker 测试隔离

- **状态**：Accepted
- **日期**：2026-12-22

## 背景

全仓深度评审识别出以下需要明确架构边界的事项（对应已确认的 A1–A7 决策）：

1. `httpjson` 路由回退接受任意 HTTP 方法且未隔离 `_mcp/*` 内部操作；MCP HTTP 非回环请求缺乏同源 `Origin` 与 `application/json` 校验。
2. `rbac` 在 `allow_empty_rules == true` 时仅拦截 `PrincipalAgent` 的破坏性操作，与文档及 schema 描述的纵深防御语义不完全一致。
3. `core/telemetry.Meter` 不接收 `context.Context`，无法在 OpenTelemetry 指标上绑定当前活跃 Span 的 Exemplar。
4. 多文件同包代码生成时 `ContractDocument()` / `Empty` 冲突；`tool.stream_mode`（`collect_last` / `collect_array`）未端到端贯通至 MCP 适配器。
5. 独立 Go 代码生成中必填字段带 `,omitempty` 且非可选标量滥用指针，影响契约保真度。
6. 停机期间未准入 MQ 消息直接落入 `Nack`/DLQ 消耗重试配额；无 DLQ 配置时 `DeadLetter` 返回 `CodeFailedPrecondition` 容易滞留消息；多个 `Server` 串行 `Drain` 拉长停机耗时。
7. `plugin/transport/{nats,kafka}/go.mod` 因内嵌 Broker 集成测试间接拉入重依赖 `nats-server/v2` 与 `franz-go/pkg/kfake`，且 `argos doctor` 尚未覆盖 `http.DefaultTransport`、`os.ExpandEnv`、包级可变全局状态与重依赖测试边界。

## 决策

1. **A1 — HTTP/JSON 与 MCP 安全隔离**
   - `httpjson` `/{service}/{method}` 回退仅允许 `POST`（非空请求体需 `application/json` 或 `+json`）并拒绝 `_mcp`。
   - `_mcp/*` 处理器仅允许 `mcp-http` / `mcp-stdio` 协议调用；`grpc`/`connect`/`binary`/`cloudevents` 一律拒绝 `_mcp`。
   - MCP `POST /mcp` 强制 `application/json`（否则返回 HTTP `415`）；`validateOrigin` 在回环 `Host` 下保持允许本地端口 `Origin`，在非回环 `Host` 下未显式配置白名单时强制严格同源（匹配 TLS scheme 与 `r.Host`）。

2. **A2 — RBAC 空规则纵深防御收紧**
   - 修订 [ADR-0010](0010-zero-env-config-governance-and-protocol-security.md)：当 `len(rules) == 0 && allow_empty_rules == true` 时，对**全部主体**（`Anonymous`/`Human`/`Service`/`Agent`）均拒绝 `SideEffectDestructive`；同时保留 `PrincipalAgent` 对潜在破坏性操作的审批钩子门禁。

3. **A3 — 兼容式 `telemetry.ContextMeter`**
   - 保持 `core/telemetry.Meter` 原签名不变；新增可选接口 `ContextMeter`（`CounterContext` / `HistogramContext` / `UpDownContext`）与辅助函数 `RecordCounter` / `RecordHistogram` / `RecordUpDown`。`plugin/telemetry/otel` 实现该接口并在拦截器中传入活跃 Span `ctx`。

4. **A4 — 多文件代码生成与 MCP `tool.stream_mode`**
   - 每文件生成 `<Prefix>ContractDocument()`（以 `sync.OnceValue` 缓存）；检测到同包兄弟 `.gen.go` 时自动去重未加前缀的 `ContractDocument()` 与 `Empty`。
   - 端到端实现 `tool.stream_mode`（`collect_last` / `collect_array`）与 `tool.max_items`（默认 `1024`）解析、校验、`IsToolExposed()` 与 MCP `ServerStream` 同步聚合适配器（受 `EffectiveMaxRecvSize()` 累计字节限制）。

5. **A5 — 独立代码生成指针与必填语义**
   - 独立 Go 结构体仅对 `Validate.Required == true` 字段移除 `,omitempty`；非指针数值/布尔类型不因零值（`0`/`false`）触发必填失败。
   - 仅对 Proto3 `optional`、JSON Schema 可空类型（含 `"null"`）及消息字段生成 `*T` 指针。`--external-types` 模式保持 `protoc-gen-go` 生成结构体不变。

6. **A6 — 沿用 ADR-0012 / ADR-0013 并加固边界**
   - 保留 `DeferredDelivery` 超时阻挡水位线、`Server.Drain` 先于 `plugin.Drainer.Drain` 与 `App.Reload` 尽力语义。
   - 多 `Server` 并发 `Drain`；新增 `message.DrainReleaser` 供未准入 MQ 投递无损归还；`Ack` 执行 3 次有界退避重试（`20ms/50ms/100ms`）；无 DLQ 配置时 `DeadLetter` 返回 `CodeFailedPrecondition` 允许回退 `Nack(Requeue: false)`，而 `CodeUnavailable` 继续保留重试语义。

7. **A7 — 保持 17 模块拓扑并隔离重依赖 Broker 测试**
   - 维持 `go.work` 17 模块结构不变（保留 `plugin/naming/{etcd,k8s}` 独立 `go.mod`）。
   - 将依赖 `github.com/nats-io/nats-server/v2` 与 `github.com/twmb/franz-go/pkg/kfake` 的集成测试迁入 `test/interop/{nats,kafka}`，确保运行时 `plugin/transport/{nats,kafka}/go.mod` 仅包含轻量客户端 SDK。
   - 全仓彻底移除 `http.DefaultTransport` 克隆（`jwt`、`ws`、`etcd`、`k8s` 统一构造隔离 `&http.Transport{Proxy: nil, ...}`），并在 `argos doctor` 增加 `os.ExpandEnv`、`http.DefaultTransport`、`http.{Get,Head,Post,PostForm}`、包级可变运行时单例、空工作区、标准库模块传递依赖与重依赖 Broker 测试门禁。

## 影响与约束

- 使用非 `POST` 访问未声明 `HTTPBinding` 路由的客户端需声明明确路由或改用 `POST`。
- 独立 `plugin/transport/{nats,kafka}` 仅运行轻量单元测试；内嵌 Broker 集成测试统一在 `test/interop/` 中运行。
- CI 与本地门禁以 `go run ./cmd/argos doctor --json`、全 17 模块工作区及 `GOWORK=off` 竞态测试为准。
