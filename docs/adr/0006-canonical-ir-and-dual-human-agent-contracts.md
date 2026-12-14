# ADR-0006：Canonical IR 与人/Agent 契约双向投影

- **状态**：Accepted
- **日期**：2026-12-14

## 背景

在现代软件系统中，一个核心服务往往既要提供给人类开发团队的微服务/前端调用（gRPC / Connect / REST），又要提供给 AI Agent 作为 Tool 调用（MCP / JSON Schema Function Calling）。若两端各自手写接口契约，极易迅速发生参数、校验规则、错误说明与权限边界的漂移。

## 决策

1. **Canonical IR（`contract.Document`）作为单一事实来源**：
   - `.proto`（附轻量扩展注解）与 JSON Schema 等前端均编译为统一的 `contract.Document`；
   - 同一套语义注解（`description`、`examples`、`side_effect`、`idempotent`、`sensitive`、`validate`）同时驱动代码生成与 Agent Tool 描述。
2. **双端对称产物**：
   - **微服务与人类开发者**：生成强类型 Go Stub、零反射 `ParamBinder`、零反射 `Validator`、Typed Mock，以及挂载到运行时的 `OperationLookup`；
   - **AI Agent**：生成 JSON Schema Draft 2020-12 与 MCP `tools.manifest.json`（含 `readOnlyHint`/`destructiveHint`/`idempotentHint`），并将 `*errors.Error.Remediation` 投影为可行动的自愈提示。
3. **明确的 MCP 默认暴露策略**：
   - `Unary` 操作默认暴露为 Agent Tool（除非显式标记 `tool.hidden = true`）；
   - `OneWay` 与 Streaming 操作默认 `tool.exposed = false`，仅在显式配置聚合/异步进度适配器后暴露，防止流式长连接阻塞 Agent 对话轮次。
4. **全链路确定性 CLI（`--json`）**：`cmd/argos` 所有子命令提供稳定的 JSON 输出信封与退出码，且禁止隐式阻塞交互提示。
5. **代码生成双模式（Route A）**：Protobuf 服务推荐由标准 `protoc-gen-go` 生成实现 `proto.Message` 的 `.pb.go` 消息体，而 `argos gen` 围绕这些外部消息类型生成 Argos Service/Client Stub、零反射 `ParamBinder`/`Validator`、Canonical IR 与 `tools.manifest.json`，直接配套 `plugin/codec/proto`；轻量级非 Protobuf 服务（纯 JSON/MCP/自定义二进制）继续由 `argos gen` 生成零依赖纯 Go 结构体。

## 备选方案

- **由开发者在代码侧单独注册一层 MCP Wrapper**：必然造成契约漂移与双倍维护工作量，且丢失 `validate` / `sensitive` / `idempotent` 的统一语义复用，故否决。

## 影响与约束

- `schema/` 模块必须提供生成幂等性检查（`argos gen --check`），确保提交仓库的契约文件与生成产物完全同步。
- 详见 [Canonical IR 与 Agent DX 规范](../contract-and-agent-dx.md)。
