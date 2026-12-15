# ADR-0001：零依赖标准库内核与按依赖边界分仓

- **状态**：Accepted
- **日期**：2026-12-14

## 背景

通用消息与协议框架极易陷入两个极端：
1. 把 Protobuf、YAML、OTel、Kafka、K8s 等全部塞进单一 `go.mod`，导致只使用基础 HTTP/TCP 的业务被迫拉入上百个传递依赖，编译慢且供应链漏洞面大；
2. 过度拆分成几十个微服务级小模块（如每个几百行的小插件一个独立 `go.mod`），导致跨插件重构、版本升级与 `go.mod` 维护极其痛苦，不利于人类与 Coding Agent 协同。

## 决策

1. **`core/`、`plugin/`（根 `plugin/go.mod`）、`testing/argostest/` 严格保持 0 第三方依赖**：
   - `core/` 仅包含领域抽象、契约类型、管道模型与容器生命周期，100% 使用 Go 标准库；
   - `plugin/` 根模块（`plugin/go.mod`）按能力域统一承载所有仅依赖 Go 标准库的内置插件（`plugin/transport/{http,tcp,stdio}`、`plugin/codec/{binary,cloudevents,connect,grpc,gzip,httpjson,json,mcp}`、`plugin/framer/*`、`plugin/governance/*`［含 `errmap`］、`plugin/naming/{dns,static}`、`plugin/security/{apikey,mtls,rbac,redact}`、`plugin/admin`）；
   - `testing/argostest/` 仅使用 Go 标准库（含 `testing/synctest`），不向使用者引入任何外部测试库污染。
2. **仅在发生重第三方依赖边界或独立演化需求时拆分嵌套子 `go.mod`**：
   - 借助 Go 嵌套子模块最长前缀匹配规则，在同一能力目录树下隔离重依赖子模块：`plugin/codec/proto/`（仅引入 `google.golang.org/protobuf`）、`plugin/config/yaml/`、`plugin/telemetry/otel/`、`plugin/transport/{ws,nats,kafka}/`、`plugin/security/jwt/`、`plugin/naming/{k8s,etcd}/`、`schema/`、`cmd/argos/`、`examples/`、`test/bench/`、`test/interop/`；`plugin/go.mod` 不会拉入任何嵌套子模块的第三方依赖。
   - 根目录通过 Go `go.work` 统一编排本地开发与全仓 CI 检查。
3. **`core/` 内部严格遵循 Level 0 → Level 5 单向无环导入 DAG**（详见 [架构文档](../architecture.md)）。

## 备选方案

- **单模块 Monorepo**：前期改动略省事，但无法防止重依赖渗透入 `core/`，放弃。
- **单插件单 `go.mod`**：几十个小 `go.mod` 维护成本过高，改为按“依赖边界”高内聚分组。
- **独立子模块聚合（平级子目录聚合模式）**：曾用独立子目录模块聚合零依赖内置插件，但导致同能力域（如 HTTP 传输 vs WebSocket 传输）命名与路径分裂，已通过方案 A 统一升格至 `plugin/` 根模块 + 嵌套子 `go.mod`。

## 影响与约束

- CI 必须通过检查保证 `core/go.mod`、`plugin/go.mod`、`testing/argostest/go.mod` 无外部 `require`。
- 因为 `core/errors` 零外部依赖，Rich Error Details 采用 `Detail{Type string, Value []byte, Debug map[string]any}` 载体（由 `plugin/codec/proto` 在需要时负责标准 Protobuf `Any` 解析填充）。
