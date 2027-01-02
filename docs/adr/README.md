# 架构决策记录（ADR）索引

本目录记录 Argos 架构设计中的关键不可逆或高影响权衡，以及相应的边界门禁约束。

| 编号 | 决策主题 | 状态 | 核心结论 |
| :--- | :--- | :--- | :--- |
| [ADR-0001](0001-stdlib-core-and-module-boundaries.md) | 零依赖标准库内核与按依赖边界分仓 | Accepted | `core/`、`plugin/`（根 `go.mod`）、`testing/argostest/` 仅依赖 Go 标准库；重依赖按嵌套子 `go.mod` 边界隔离并由 `go.work` 统一协作 |
| [ADR-0002](0002-protocol-composition-and-two-tier-streams.md) | 协议自由组装模型、两级流与两阶段解码 | Accepted | 显式区分 `ByteStream` 与 `PacketStream`；`Framer` 归属协议层；通过 `OperationLookup`、`ParamBinder`、`Negotiator`、`Correlator` 与 `Peer` 实现全覆盖 |
| [ADR-0003](0003-native-grpc-and-connect-without-framework-wrappers.md) | 原生组装 gRPC 与 Connect RPC（零框架包装） | Accepted | 基于 Go 1.27 `net/http` 与 Argos 原语原生组装 gRPC/gRPC-Web/Connect RPC，禁止运行时引入 `grpc-go` / `connect-go` |
| [ADR-0004](0004-static-plugins-and-zero-global-singletons.md) | 纯编译期静态插件与零运行时全局单例 | Accepted | 仅允许无状态 `Descriptor` 静态注册；运行时状态严格隔离在 `*app.App` 并按 DAG 启停与逆序排空 |
| [ADR-0005](0005-zero-config-first-and-single-yaml-format.md) | 零配置文件一等公民与单一 YAML 格式 | Accepted (Amended) | 配置文件 100% 可选，支持 `--set`/Flags/Go Options 替代（已按 ADR-0010 移除环境变量层）；若用文件仅支持 YAML（`plugin/config/yaml`），明确 `static`/`dynamic` 变更边界 |
| [ADR-0006](0006-canonical-ir-and-dual-human-agent-contracts.md) | Canonical IR 与人/Agent 契约双向投影 | Accepted | 一份 DSL 经 IR 同时派生微服务 Stub/Validator 与 Agent Tool Schema；`Unary` 默认暴露，流式显式 opt-in；CLI 全命令支持 `--json` |
| [ADR-0007](0007-go-latest-and-deterministic-testing.md) | 采用 Go 1.27 Latest 与确定性测试门禁 | Accepted | 全仓采用 Go 1.27+；强制使用 `testing/synctest` 消除时序抖动，以 `argostest` 一致性套件与 `test/interop/` 验证协议保真度 |
| [ADR-0008](0008-configurable-filter-and-packet-filter.md) | 可配置 Filter 编排体系、Plugin 级结合与低层 PacketFilter | Accepted | 基于 `pipeline.Interceptor` 构建可匹配/可热更的 `FilterChain` 与 `HookFilter`，提供 `FilterProvider`/`FilterFactory` 插件绑定，并以 `transport.PacketFilter` 覆盖原始报文层 |
| [ADR-0009](0009-runtime-hardening-lifecycle-limits-and-error-hygiene.md) | 运行时加固：连接生命周期、资源边界与错误卫生 | Accepted | 规范握手超时/停机强关、单连接并发背压、`OpenStream` 释放、流内控制帧/解复用、`LimitRecv`、Panic 恢复、断连取消、错误脱敏与 Admin 鉴权/敏感配置脱敏 |
| [ADR-0010](0010-zero-env-config-governance-and-protocol-security.md) | 零环境变量依赖、配置/治理语义收紧与协议安全边界 | Accepted (Amended) | 全仓移除隐式/显式环境变量读取（ADR-0014 进一步禁止 `http.DefaultTransport`）；严格 `Duration` 单位；热更活视图句柄；传递依赖自动拉起；Agent 保守破坏性策略（ADR-0014 收紧为空规则对全主体拒绝破坏性操作）；滑动窗口与 LRU/TTL 治理；MCP 会话/Origin、`httpjson` 声明式绑定、Kafka 水位线与 MQ `reply_to`/Stream 校验 |
| [ADR-0011](0011-comprehensive-review-hardening-and-wire-compliance.md) | 全仓架构审校加固——流式早返观测、协议线级合规、配置热更与零环境变量静态门禁 | Accepted | 引入 `ByteStreamFramer`/`EarlyResponseObserver` 闭合 HTTP 流式错误解码；配置 64 位精度与递归脱敏；`Selector` `Watch` 快照缓存、`Frame` 流级缓冲、MCP `GET /mcp` SSE 推送、`binary` 单连接流多路复用、RBAC 默认 Fail-Closed、MQ 自动结算、`.proto` 多文件导入与 WKT、以及 `argos doctor` 零环境变量 AST 守卫 |
| [ADR-0012](0012-runtime-ownership-and-failure-semantics.md) | 运行时资源归属及失败语义 | Accepted | 显式托管客户端、分阶段排空、Mux 准入、流收尾、消息结算及配置隔离 |
| [ADR-0013](0013-background-drain-and-handoff.md) | 后台排空、请求所有权与 MQ 结算移交 | Accepted | 自动识别 Drainer；普通 PacketStream 复用单并发；Kafka Group / JetStream 显式两阶段移交，超时不主动结算 |
| [ADR-0014](0014-security-hardening-and-broker-test-isolation.md) | 纵深安全加固、协议/代码生成边界收敛与重依赖 Broker 测试隔离 | Accepted | `httpjson` 仅 `POST` 回退与 `_mcp` 协议隔离、MCP 非回环同源与 `415`、RBAC 空规则全主体拒绝破坏性操作、可选 `ContextMeter`、多文件 `<Prefix>ContractDocument()` 与 MCP `tool.stream_mode`、`DrainReleaser` 与 `CodeFailedPrecondition` DLQ 回退、`nats-server`/`kfake` 迁入 `test/interop` 与 `doctor` 门禁增强 |
| [ADR-0015](0015-mcp-elicitation-bidirectional-and-hashed-apikeys.md) | 操作注销、会话/请求生命周期钩子、MCP 双向 Elicitation 与预计算哈希 API Key | Accepted | `Registry.Unregister`/`Server.Unregister`/`Peer.Unhandle`、可选 `SessionCloser`/`RequestScopeHook`、MCP `2025-11-25` 版本协商与 `SessionInfo`、双向 `RequestClient`/`Elicit`（POST SSE 升级 + 单订阅 GET 回退 + 鉴权后 `_mcp/client/response` 关联 + Stdio `ControlHandler`/EOF 解阻塞）、双向 `notifications/cancelled`、`CodeUnauthenticated`→HTTP `401`、`tools/list_changed`、`apikey` `key_sha256` |
