# AGENTS.md — Argos 工程约束与协作规范

本文件为所有 **Coding Agent** 与 **人类开发者** 在 `github.com/argos-io/argos` 仓库工作时必须遵守的硬性架构约束、工具链规范与验收门禁。任何代码或设计修改不得违背以下不变量。

---

## 1. 核心架构不变量（绝对红线）

1. **零运行时全局可变单例（Zero Runtime Singletons）**
   - 严禁在运行时保存包级可变全局状态（如全局 `defaultServer`、全局 `defaultClient`、全局 `defaultConfig`、全局连接池或全局注册表实例）。
   - 若使用 `init()` 或包级变量，**仅允许向无状态 `plugin.Catalog` 注册不可变的 `plugin.Descriptor`（工厂函数与静态元数据）**。
   - 所有运行时状态（插件实例、连接、熔断器、配置、OTel Provider、生命周期句柄）必须严格归属于显式的 `*app.App` 容器，确保同进程可并行启动任意多个完全隔离的实例。

2. **依赖边界隔离（Dependency Gates）**
   - `core/` 模块：**必须保持 0 个第三方依赖（100% Go 标准库）**，不得引入任何外部库（含 YAML、Protobuf、OTel、gRPC 等）。
   - `plugin/` 根模块（`plugin/go.mod`）：**必须保持 0 个第三方依赖（100% Go 标准库）**，按能力域统一承担内置 HTTP/TCP/Stdio 传输（`plugin/transport/*`）、JSON/Gzip/HTTP-REST/SSE/Binary/MCP/CloudEvents/gRPC/Connect 编解码（`plugin/codec/*`）、帧（`plugin/framer/*`）、治理含领域错误映射 `errmap`（`plugin/governance/*`）、基础安全（`plugin/security/*`）、基础命名（`plugin/naming/*`）及 Admin 自省（`plugin/admin`）；含外部重依赖的扩展则通过嵌套子 `go.mod` 隔离（如 `plugin/transport/{ws,nats,kafka}`、`plugin/codec/proto`、`plugin/config/yaml`、`plugin/security/jwt`、`plugin/telemetry/otel`）。
   - `testing/argostest/` 模块：**必须保持 0 个第三方依赖（100% Go 标准库 + `testing/synctest`）**。
   - `plugin/codec/proto/` 模块：仅允许依赖 `google.golang.org/protobuf`，**严禁**引入任何 RPC 框架。

3. **禁止包装第三方 RPC 框架（Native Protocol Assembly Only）**
   - 所有运行时模块与插件（包括 `core/`、`plugin/`、`plugin/codec/proto/` 及所有其他 `plugin/*` 子模块）的 `go.mod` 与源码中，**严禁直接或间接引入 `google.golang.org/grpc` 或 `connectrpc.com/connect`**。
   - gRPC、gRPC-Web、Connect RPC 必须完全基于 `core/` 原语与标准库 `net/http`（+ `plugin/codec/proto` 的序列化器）原生组装实现。
   - 唯一允许引入官方 `google.golang.org/grpc` 与 `connectrpc.com/connect` 的模块是 **`test/interop/`**，且仅作为外部黑盒客户端/服务端测试对端使用。

4. **内核严格无环包依赖（Acyclic `core/` Import DAG）**
   - `core/` 内部严格遵循 Level 0 → Level 5 单向无环依赖（详见 [docs/architecture.md](docs/architecture.md)）：
     - **Level 0**：`errors`、`message`（含 `SessionView` 与 `Delivery`）、`contract`、`security`（`Identity` 仅通过 `context.Context` 传递，禁止耦合入 `message.Envelope`）。
     - **Level 1**：`config`、`telemetry`、`naming`。
     - **Level 2**：`transport`、`codec`、`pipeline`。
     - **Level 3**：`protocol`（`Negotiator`、`Correlator`、`Session`、`envelope5`、`binmeta`）。
     - **Level 4**：`peer`、`server`、`client`。
     - **Level 5**：`plugin`、`app`。
   - 严禁反向导入、循环导入，禁止在 `core/` 内引入 `core/internal` 之外的跨层捷径。

5. **两级显式流模型与内存边界**
   - 物理传输按能力显式区分 `transport.ByteStream` 与 `transport.PacketStream`；`Framer` 归属协议层而非 `http` 等底层传输插件。
   - 所有 `Framer` 与 `Compressor` 实现**必须强制校验并执行** `MaxRecvMsgSize`、`MaxSendMsgSize` 与 `MaxDecompressedSize`（超出必须返回规范错误码 `RESOURCE_EXHAUSTED`），严禁无界 `io.ReadAll` 或不受限解压导致 OOM。

6. **零配置文件一等公民、零环境变量依赖与单一 YAML 配置**
   - 任何核心能力不得强制要求存在配置文件，且全仓框架与插件**不得隐式读取进程环境变量**（含 `ARGOS_*`、`KUBERNETES_SERVICE_*`、`HTTP_PROXY`、`OTEL_*` 等）；必须完全通过 Go Options、`--set` / CLI 执行参数与可选 YAML 显式配置运行。
   - 仓库仅支持 **YAML** 作为唯一可选配置文件格式，解析逻辑严格隔离在 `plugin/config/yaml/`（单文档、16 MiB 上限）。
   - 配置覆盖优先级严格固定为：`代码默认值 < 可选 YAML 文件 (--config) < CLI 参数 (--set / flags) < 代码显式 Override`；时长配置必须使用带单位字符串（如 `"5s"`）或 `0`，非零裸数字返回 `INVALID_ARGUMENT`。

---

## 2. Go 工具链与编码规范

- **Go 版本**：使用 **Go 最新稳定版（当前为 Go 1.27+，`go1.27.5`）**。`go.work` 与各子模块 `go.mod` 统一声明 `go 1.27`。
- **并发与确定性测试**：
  - 凡涉及超时传播、退避重试、熔断时间窗、心跳保活、优雅停机排空的测试，**必须使用 Go 1.27 标准库 `testing/synctest`** 实现毫秒级确定性测试，禁止使用不稳定的长 `time.Sleep` 等待。
  - 所有单元测试必须支持 `t.Parallel()`，并通过 `go test -race ./...`。
- **性能与内存分配**：
  - 生成代码路径中的 `ParamBinder` 与 `Validator` 禁止使用运行时反射（热路径零反射）；动态调用路径显式分离。
  - HTTP `http.Client` 必须设置 `DisableCompression: true` 并对流式请求使用异步 `Do()` + `io.Pipe()`，避免连接握手死锁与错误解压。
- **错误规范**：
  - 一律返回 `*errors.Error`（包含 16 个与 gRPC/Connect 对齐的规范码、`Domain`、`Retryable`、`Remediation` 与 `[]errors.Detail`），禁止直接暴露未包装的底层内部错误或敏感 PII 数据。

---

## 3. 契约、CLI 与 Agent DX 规范

- **Canonical IR 单一事实来源**：新增或修改 RPC/流/事件契约，必须以 DSL（`.proto` / JSON Schema）→ `contract.Document` 为唯一来源，同时派生 Go 代码与 Agent Tool Schema，禁止手写独立分叉的 Tool 描述。
- **代码生成双模式边界**：标准 Protobuf/gRPC/Connect 服务使用 `protoc-gen-go` 生成实现 `proto.Message` 的 `.pb.go` 消息体，并由 `argos gen` 围绕这些消息类型生成 Argos Service/Client Stub、零反射 `ParamBinder`/`Validator`、Canonical IR 与 Agent Tool Schema，直接配套 `plugin/codec/proto`；轻量级非 Protobuf（纯 JSON / MCP / 自定义二进制）服务继续由 `argos gen` 直接生成零第三方依赖的 Go 结构体。
- **MCP 暴露默认规则**：`Unary` 操作默认投影为 Agent Tool（除非显式标注 `tool.hidden = true`）；`OneWay` 与各类 Streaming 默认不暴露为同步 Tool（除非配置了聚合/进度适配器）。
- **CLI 机器可读契约**：`cmd/argos` 下**每一个子命令**（`init`、`gen`、`validate`、`inspect`、`call`、`config explain`、`config schema`、`doctor`）都必须支持 `--json` 输出统一信封结构与确定性退出码。

---

## 4. 变更与验收工作流

### 每次提交/PR 必须执行的检查（实施代码阶段起生效）

1. **依赖守卫**：校验 `core/`、`plugin/`（根 `plugin/go.mod`）、`testing/argostest/` 的 `go.mod` 不包含任何第三方 require；校验除 `test/interop/` 外的全仓模块不存在 `google.golang.org/grpc` 或 `connectrpc.com/connect`。
2. **工作区构建与竞态测试**：对受影响模块及全仓运行 `go vet ./...` 与 `go test -race ./...`。
3. **协议一致性套件**：凡新增或修改 `Transport`、`Framer`、`EnvelopeCodec`、`Serializer`、`Compressor`，必须接入 `testing/argostest` 一致性测试套件并通过全部断言。
4. **文档与 ADR 同步**：任何改动 `core/` 公开接口、协议装配边界或配置优先级的变更，必须同步更新 `docs/` 对应文档并追加或更新 `docs/adr/`。

---

## 5. 架构与开发文档导航

- 文档导航中心：[docs/README.md](docs/README.md)
- 开发者实战手册（单端口多协议 / DDD / Filter / 扩展 / 避坑）：[docs/developer-guide.md](docs/developer-guide.md)
- 核心接口与全模块速查：[docs/api-reference.md](docs/api-reference.md)
- AI Agent 上下文与协作手册：[docs/agent-context.md](docs/agent-context.md)
- 总体架构与核心接口：[docs/architecture.md](docs/architecture.md)
- 协议组装、原生 gRPC/Connect/MCP/MQ 蓝图：[docs/protocol-composition.md](docs/protocol-composition.md)
- 静态插件、DAG 生命周期与零配置体系：[docs/plugin-and-config.md](docs/plugin-and-config.md)
- Canonical IR、Agent 契约投影与 CLI：[docs/contract-and-agent-dx.md](docs/contract-and-agent-dx.md)
- 治理、OTel 可观测、Admin 自省与安全：[docs/governance-observability-security.md](docs/governance-observability-security.md)
- 测试基础设施与 M0–M4 验收矩阵：[docs/testing-and-acceptance.md](docs/testing-and-acceptance.md)
- 架构决策记录索引：[docs/adr/README.md](docs/adr/README.md)
