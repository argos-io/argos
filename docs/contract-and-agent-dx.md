# Canonical IR、契约双向映射与 Agent DX 规范

本文档定义 Argos 如何实现 **“一份 DSL 契约同时服务人类开发者与 AI Agent”** 的双向映射模型（Dual Contract Projection）、MCP 暴露边界，以及确定性 `argos` CLI 工具链规范。

---

## 1. Canonical IR：唯一事实来源（Single Source of Truth）

为了避免“微服务手写一套 Proto/接口，再为 AI Agent 单独维护一套 Tool JSON Schema”导致的漂移与维护成本翻倍，Argos 引入标准库无第三方依赖的 **Canonical IR（`contract.Document`）**：

```mermaid
flowchart LR
    DSL1[".proto + argos 扩展注解"] --> Parser["schema 前端解析器"]
    DSL2["JSON Schema / AsyncAPI (可扩展)"] --> Parser
    Parser --> IR["Canonical IR (contract.Document)"]

    IR --> G1["人类/微服务产物: Go Server & Client Stub"]
    IR --> G2["零反射产物: ParamBinder & Validator"]
    IR --> G3["测试产物: Typed Mock & Fixture"]
    IR --> A1["Agent 产物: JSON Schema Draft 2020-12"]
    IR --> A2["MCP 产物: tools.manifest.json & Annotations"]
    IR --> R1["运行时注入: OperationLookup & /introspect/manifest"]
```

### 1.1 IR 核心结构与语义注解

无论输入来自 Protobuf 还是 JSON Schema，均统一归一化为 `contract.Document`：

- **服务与操作（`Service` / `Operation`）**：
  - `FullName`（如 `acme.order.v1.OrderService/CreateOrder`）
  - `Pattern`（`Unary` / `OneWay` / `ServerStream` / `ClientStream` / `BidiStream`）
  - `Bindings`（HTTP Method/Path 模板/Query/Header 映射、MQ Topic/Subject 映射）
- **统一语义注解（一次标注，多端消费）**：

| 注解字段 | 作用到人类与微服务侧 | 作用到 AI Agent 侧 |
| :--- | :--- | :--- |
| `description` / `examples` | 生成 Go Doc 注释与 OpenAPI 文档 | 直接投影为 Tool Description 与 Few-shot 示例，提升模型调用准确率 |
| `side_effect` (`read_only` / `mutating` / `destructive`) | 驱动 AuthZ 审计策略与高危操作审批钩子 | 映射为 MCP Tool Annotations (`readOnlyHint`, `destructiveHint`)；**保守安全默认**：当 `side_effect` 留空且 `idempotent == false` 时，`IsPotentiallyDestructiveForAgent()` 返回 `true`（`destructiveHint: true`），避免未声明写操作绕过 Agent 审批保护 |
| `idempotent` (`bool`) | 决定 Retry/Hedging 是否安全自动重试，以及是否允许 Connect HTTP GET | 映射为 MCP `idempotentHint`，告知 Agent 重试是否安全 |
| `sensitive` (`bool`) | 触发 `plugin/security/redact` 在日志、OTel、流量录制中自动脱敏 | 阻止敏感凭证/PII 在 Agent 调试摘要与诊断返回中明文回显 |
| `validate`（长度、正则、枚举、数值范围） | 生成**零反射**强类型 `Validator` 在入口直接拦截非法参数 | 同步导出为 JSON Schema 的 `minLength` / `pattern` / `enum` / `minimum` 约束 |
| `tool.exposed` / `tool.hidden` / `tool.name` | 无影响 | 控制是否投影为 Agent Tool 及别名覆盖 |

### 1.2 代码生成双模式与 Protobuf 生态衔接

为同时兼顾 Protobuf Wire 级互通与零第三方依赖的轻量场景，代码生成分为两种明确模式：

1. **Protobuf 生态模式（gRPC / Connect / 标准 Proto3 推荐）**：
   - 消息结构体由标准 `protoc-gen-go` 生成 `.pb.go`（实现 `google.golang.org/protobuf/proto.Message`，完整保留 `oneof`、Unknown Fields 与 Well-Known Types 语义）；
   - `argos gen`（通过 `--external-types` 参数）围绕这些外部消息类型生成 Argos Service/Client Stub、零反射 `ParamBinder`、`Validator`、Canonical IR 与 `tools.manifest.json`，与 `plugin/codec/proto` 无缝衔接。
2. **零依赖轻量模式（JSON Schema / 纯 HTTP-JSON / MCP / 自定义二进制）**：
   - 无需安装 `protoc` 时，`argos gen` 直接从 `.proto` 或 JSON Schema 生成零第三方依赖的纯 Go 结构体，并配套生成 Stub、`ParamBinder`、`Validator` 与 `tools.manifest.json`；
   - 仅对 Proto3 `optional` 与 JSON Schema 可空类型（如 `type: ["string", "null"]`）以及消息字段生成 `*T` 指针；仅对 `validate.required == true` 字段移除 `,omitempty`，值类型数值/布尔零值（`0`/`false`）不触发必填失败；
   - 多文件同包代码生成时按文件前缀导出 `<Prefix>ContractDocument()`（使用 `sync.OnceValue` 缓存）并在检测到同包兄弟 `.gen.go` 时自动去重未加前缀的 `ContractDocument()` 与 `Empty`。
3. **多文件 `.proto` `import` 解析与内置 Well-Known Types（WKT）**：
   - `schema.LoadFile(path, schema.LoadOptions{ImportPaths})`（对应 CLI `-I` / `--import-path` 可重复参数，强制 16 MiB 单文件上限）原生支持多文件 `import`、`import public`（仅传递 `public` 导入可见性）与 `import weak`，支持跳过 `extend` 块并内置导入环路检测；
   - 内置全套 18 个 `google.protobuf.*` Well-Known Types（`Timestamp`、`Duration`、`Empty`、`Struct`、`Value`、`ListValue`、`Any`、`FieldMask` 与 9 个 Wrapper 类型），在零依赖模式下直接投影为对应 JSON Schema 2020-12（如 `date-time`、开放对象、标量包装）与纯标准库 Go 类型，在 `--external-types` 模式下自动绑定 `google.golang.org/protobuf/types/known/*` 标准包。

---

## 2. 契约双向投影与 MCP 暴露默认规则

由于微服务 RPC 范式（包含双向流、高吞吐事件流）与当前 LLM Tool Calling 模型存在天然差异，Argos 制定明确、零意外的默认投影规则：

1. **`Unary` 操作**：
   - **默认自动暴露为 Agent Tool**（`tool.exposed = true`），除非显式标注 `tool.hidden = true`（如内部健康检查、大文件直传接口或极高权限运维方法）。
   - 同时生成标准的 `inputSchema`（JSON Schema Draft 2020-12）与可选 `outputSchema`；若操作未显式声明 `side_effect` 且非幂等（`!idempotent`），Tool 注解保守标注 `destructiveHint: true`（由 [`Operation.IsPotentiallyDestructiveForAgent`](../core/contract/contract.go) 统一判定）。
2. **`ServerStream` / `ClientStream` / `BidiStream` / `OneWay` 操作**：
   - **默认不自动暴露为同步 Agent Tool（`tool.exposed = false`）**，避免模型调用流式/异步长连接接口时语义阻塞或结果截断；
   - `ServerStream` 若显式声明 `tool.stream_mode = "collect_last" | "collect_array"`（`plugin/codec/mcp` 原生提供有界同步聚合适配器，默认上限 `tool.max_items = 1024` 且受 `EffectiveMaxRecvSize()` 累计字节限制），则自动暴露为同步 Agent Tool；`OneWay` 或其他流式操作仍须显式配置异步/聚合适配器。
3. **Agent 友好的结构化错误（Remediation Hint）**：
   - 当校验失败或业务拒绝时，`*errors.Error` 自动序列化为面向模型自愈的结构化错误输出：包含稳定 `code`、`retryable`、`retry_after` 与可行动的 `remediation` 提示（例如 `"字段 currency 必须为 ISO-4217 三位大写字母，如 USD"`），使 Agent 能在下一轮直接修正参数而无需猜测。
4. **动态工具列表与交互式 Elicitation（MCP `2025-11-25`）**：
   - 运行期可通过 `(*server.Server).Unregister` 安全卸载操作，并配合 `mcp.WithToolsListChanged(true)` / `(*mcp.Protocol).NotifyToolsListChanged(ctx)` 主动推送 `notifications/tools/list_changed`；
   - 服务端可通过 `(*mcp.Protocol).RequestClient` 与 `(*mcp.Protocol).Elicit`（支持 `form`/`url` 模式及 `-32042 URLElicitationRequiredError`）在工具执行期间反向请求用户输入或确认，并通过双向 `notifications/cancelled` 及时终止在途调用。

---

## 3. `argos` CLI 确定性工具链规范（`cmd/argos`）

为了同时服务于人类终端操作与 Coding Agent / 运维 Agent 的自动化脚本集成，`argos` CLI 遵守以下硬规范：

1. **全命令支持 `--json` 与 `--help`/`-h`**：`--json` 输出统一的机器可读 JSON 信封；顶层与任意子命令传入 `--help` 或 `-h` 均返回退出码 `0`：
   ```json
   {
     "schema_version": "argos.cli/v1",
     "command": "validate",
     "ok": true,
     "exit_code": 0,
     "data": {},
     "diagnostics": []
   }
   ```
2. **确定性退出码（Exit Codes）**：
   - `0`：成功（含 `--help` / `-h`）；
   - `1`：`ExitInternal`（未分类内部错误或 I/O 失败）；
   - `2`：`ExitUsageOrConfig`（CLI 参数或配置文件语法/Schema 错误）；
   - `3`：`ExitValidation`（DSL 契约、依赖 DAG 或代码生成一致性检查失败）；
   - `4`：`ExitCallError`（远端调用返回业务或协议错误）；
   - `5`：`ExitDoctorFailed`（工具链环境与架构门禁自检 `doctor` 失败）。
3. **无交互式挂起**：任何命令默认禁止弹交互式确认提示（需额外确认时显式通过参数指定，避免 Agent 执行进程卡死）。

### 核心子命令清单

| 命令 | 核心功能 | 人与 Agent 典型用法 |
| :--- | :--- | :--- |
| `argos init` | 初始化标准 Go 1.27 脚手架（支持 `--layout=flat\|ddd`：扁平单服务或 `domain/application/interfaces/infrastructure` DDD 分层） | 快速创建符合 Argos 约束（含可选 DDD 分层）的新服务 |
| `argos gen` | 从 `.proto`（支持 `-I` / `--import-path` 多目录导入与内置 WKT）或 JSON Schema 生成 Canonical IR、Go Stub、`ParamBinder`、`Validator`、Typed Mock 与 `tools.manifest.json` | 修改 `.proto` 后一键重生成全套双端产物并校验 `--check` 幂等性 |
| `argos validate` | 校验 DSL/Canonical IR 契约合法性（含 `-I` / `--import-path` 跨文件导入）、字段类型/Map 键值约束、HTTP 绑定冲突、GET 幂等性规范与 Tool 投影冲突 | CI 与 Agent 修改契约后的静态门禁 |
| `argos inspect` | 离线检查 IR/契约文件（含 `-I`），或在线拉取 `/introspect/manifest`（支持可重复 `--header` 鉴权头与 `--timeout`）展示插件 DAG、协议栈、路由表与 Tool Schema | Agent 无需阅读全仓库源码即可获取系统全貌 |
| `argos call` | 通过动态调用路径直接向目标服务发起请求（支持 `--protocol httpjson\|connect\|grpc\|grpc-web\|mcp-http\|binary`、可重复 `--header` 与 `--timeout`） | 人类调试与 Agent 单端口全协议端到端冒烟验证 |
| `argos config schema` | 导出当前框架与内置声明式插件（治理、安全、传输）的完整配置 JSON Schema | 辅助 IDE 自动补全与 Agent 生成合法配置或 `--set` 参数 |
| `argos config explain` | 通过 `plugin/config/yaml` 真实加载 `--config <file.yaml>` 并合并可重复 `--set` 参数（无隐式环境变量层），输出生效配置及逐字段来源（自动脱敏） | 排查“为什么某个参数没有生效” |
| `argos doctor` | 检查 Go 版本（`1.27+`）、全工作区依赖边界门禁与依赖图（含 `core`/`plugin`/`argostest`/`schema`/`naming/{k8s,etcd}` 零外部依赖及约束模块）、禁止 `grpc-go`/`connect-go` 包装与 `nats-server/v2`/`kfake` 测试依赖外泄（仅限 `test/interop`）、零包级可变运行时单例、零隐式环境变量及 `http.DefaultTransport`/`http.{Get,Head,Post,PostForm}` AST 扫描、`core/` 无环 DAG（含测试导入）与 DDD `internal/domain` 边界隔离 | 环境诊断与 CI 前置检查 |
