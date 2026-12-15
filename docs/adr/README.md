# 架构决策记录（ADR）索引

本目录记录 Argos 架构设计中的关键不可逆或高影响权衡，以及相应的边界门禁约束。

| 编号 | 决策主题 | 状态 | 核心结论 |
| :--- | :--- | :--- | :--- |
| [ADR-0001](0001-stdlib-core-and-module-boundaries.md) | 零依赖标准库内核与按依赖边界分仓 | Accepted | `core/`、`plugin/`（根 `go.mod`）、`testing/argostest/` 仅依赖 Go 标准库；重依赖按嵌套子 `go.mod` 边界隔离并由 `go.work` 统一协作 |
| [ADR-0002](0002-protocol-composition-and-two-tier-streams.md) | 协议自由组装模型、两级流与两阶段解码 | Accepted | 显式区分 `ByteStream` 与 `PacketStream`；`Framer` 归属协议层；通过 `OperationLookup`、`ParamBinder`、`Negotiator`、`Correlator` 与 `Peer` 实现全覆盖 |
| [ADR-0003](0003-native-grpc-and-connect-without-framework-wrappers.md) | 原生组装 gRPC 与 Connect RPC（零框架包装） | Accepted | 基于 Go 1.27 `net/http` 与 Argos 原语原生组装 gRPC/gRPC-Web/Connect RPC，禁止运行时引入 `grpc-go` / `connect-go` |
| [ADR-0004](0004-static-plugins-and-zero-global-singletons.md) | 纯编译期静态插件与零运行时全局单例 | Accepted | 仅允许无状态 `Descriptor` 静态注册；运行时状态严格隔离在 `*app.App` 并按 DAG 启停与逆序排空 |
| [ADR-0005](0005-zero-config-first-and-single-yaml-format.md) | 零配置文件一等公民与单一 YAML 格式 | Accepted | 配置文件 100% 可选，支持 `--set`/Flags/`ARGOS_*` 替代；若用文件仅支持 YAML（`plugin/config/yaml`），明确 `static`/`dynamic` 变更边界 |
| [ADR-0006](0006-canonical-ir-and-dual-human-agent-contracts.md) | Canonical IR 与人/Agent 契约双向投影 | Accepted | 一份 DSL 经 IR 同时派生微服务 Stub/Validator 与 Agent Tool Schema；`Unary` 默认暴露，流式显式 opt-in；CLI 全命令支持 `--json` |
| [ADR-0007](0007-go-latest-and-deterministic-testing.md) | 采用 Go 1.27 Latest 与确定性测试门禁 | Accepted | 全仓采用 Go 1.27+；强制使用 `testing/synctest` 消除时序抖动，以 `argostest` 一致性套件与 `test/interop/` 验证协议保真度 |
| [ADR-0008](0008-configurable-filter-and-packet-filter.md) | 可配置 Filter 编排体系、Plugin 级结合与低层 PacketFilter | Accepted | 基于 `pipeline.Interceptor` 构建可匹配/可热更的 `FilterChain` 与 `HookFilter`，提供 `FilterProvider`/`FilterFactory` 插件绑定，并以 `transport.PacketFilter` 覆盖原始报文层 |
