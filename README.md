<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/banner-dark.svg" />
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/banner-light.svg" />
  <img alt="Argos — Pluggable Go Multi-Protocol & AI Agent Framework" src="docs/assets/banner-light.svg" width="100%" />
</picture>

**一份契约，一套业务代码，同时服务人类开发者、微服务集群与 AI Agent。**

*One contract, one Go codebase — native gRPC, Connect, REST/SSE, MCP, TCP Binary & CloudEvents.*

[![Argos CI](https://github.com/argos-io/argos/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/argos-io/argos/actions/workflows/ci.yml)
[![Go 1.27+](https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go&logoColor=white)](go.work)
[![Core Zero-Dep](https://img.shields.io/badge/Core-0%20Third--Party%20Deps-2ea44f)](docs/architecture.md)
[![Native Protocols](https://img.shields.io/badge/Protocols-gRPC%20%7C%20Connect%20%7C%20REST%20%7C%20MCP%20%7C%20MQ-6f42c1)](docs/protocol-composition.md)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

**简体中文** · [English](README.en.md)

</div>

**Argos** 是一个基于 **Go 1.27+** 的通用插件化消息与协议开发框架。只需定义一次契约（`.proto` / JSON Schema）并编写一次业务逻辑，就能在**同一端口**上同时对外提供 **Connect RPC**、**原生 gRPC / gRPC-Web**、**HTTP/REST + SSE** 与 **MCP（AI Agent 双向工具协议）**，并无缝拓展至 **TCP 二进制多路复用**与 **CloudEvents 异步事件总线（NATS / Kafka）**。

---

## 核心特性

- **单端口多协议统一交付**：业务逻辑注册一次即可同时响应 Connect RPC、原生 gRPC / gRPC-Web、HTTP/REST + SSE 与 `/mcp`，无需维护多套网关、路由或拦截器，并可无缝扩展至 TCP 二进制多路复用与 CloudEvents 消息队列。
- **人与 AI Agent 双一等公民**：同一份契约自动生成**零反射**服务端/客户端 Go 代码与 **MCP Tool Schema / Annotations**；结构化错误携带机器可读 `Code`、`Retryable` 与 `Remediation` 自愈提示；`argos` CLI 全子命令支持 `--json` 输出。
- **零依赖标准库内核，拒绝重型框架包装**：`core/`、`plugin/` 根模块与 `testing/argostest/` **100% 仅依赖 Go 标准库**；基于 `net/http` 原生组装 gRPC 与 Connect RPC（零引入 `grpc-go` / `connect-go`）；重依赖扩展按嵌套子 `go.mod` 按需引入。
- **零配置优先、零环境变量、零运行时全局单例**：无需任何配置文件或进程环境变量即可通过 Go Options 与 `--set` 直接启动（可选仅支持 YAML）；所有运行期状态严格归属独立 `*app.App` 容器，同进程支持任意并发隔离实例。
- **生产级治理、安全与可观测开箱即用**：内置 Recovery、Timeout、幂等保护 Retry / Hedging、熔断、限流、mTLS / APIKey（支持预计算 SHA-256 哈希）/ JWT(JWKS) / RBAC、PII 自动脱敏、`errmap` 领域错误映射、OpenTelemetry 全链路追踪与可鉴权独立 Admin 自省端口。
- **面向演进的工程体验**：提供 `flat` 与 `ddd` 双模式脚手架、`testing/argostest` 确定性测试工具包（基于 `testing/synctest`），以及 `argos doctor` 自动化架构与依赖边界门禁。

---

## 能力全景

| 能力域 | 核心支持 | 深入文档 |
| :--- | :--- | :--- |
| **Web 与微服务 RPC** | Connect RPC（POST/GET/Stream/WS）、原生 gRPC / gRPC-Web（h2c / Trailers-Only）、HTTP/REST + SSE | [协议组装蓝图](docs/protocol-composition.md) |
| **AI Agent 双向协议** | MCP `2025-11-25`（Stdio NDJSON / Streamable HTTP + SSE 推送）、契约自动投影 Tool Schema、动态工具注销（`tools/list_changed`）与双向 `Peer` / `Elicitation` 反向请求 | [契约与 Agent DX](docs/contract-and-agent-dx.md) |
| **内网高性能与异步事件** | TCP / TLS / UDS 二进制乱序多路复用、CloudEvents 显式 `Ack` / `Nack` / `Extend` / `DeadLetter`（NATS / Kafka / MemBus） | [协议组装蓝图](docs/protocol-composition.md) |
| **治理、安全与可观测** | 服务发现（Static / DNS / K8s / Etcd）、熔断/限流/重试/Hedging、mTLS/JWT/RBAC/Redact、OTel、`/introspect/*` | [治理·观测·安全](docs/governance-observability-security.md) |
| **开发与测试工具链** | `argos` CLI（`init` / `gen` / `validate` / `inspect` / `call` / `config` / `doctor`）、`testing/argostest` 一致性套件与回放/故障注入 | [开发者手册](docs/developer-guide.md) |

---

## 典型适用场景

| 场景 | Argos 如何解决 | 可运行参考 |
| :--- | :--- | :--- |
| **统一 API 与 Agent 服务网关** | 单 HTTP 端口同时响应 Connect、原生 gRPC（h2c）、HTTP/REST+SSE 与 `/mcp`，`Unary` 接口自动投影为 Agent 工具 | [examples/multiprotocol/](examples/multiprotocol/) |
| **DDD / 六边形核心业务系统** | 纯净 `internal/domain` 零框架入侵，边界 `errmap` 统一翻译错误，`argos doctor` 自动守护领域边界隔离 | [examples/ddd_order/](examples/ddd_order/) |
| **AI Agent 双向工具与协作** | 支持 MCP `2025-11-25` Stdio / Streamable HTTP 与动态工具变更通知（`tools/list_changed`），除正向调用外支持双向 `Peer` 与 `Elicitation`（`form`/`url` 模式）让 Server 主动反向请求客户端输入、采样或通知 | [docs/protocol-composition.md](docs/protocol-composition.md) |
| **内网高性能 RPC 与事件驱动** | TCP 二进制乱序多路复用 + CloudEvents 显式投递确认（NATS JetStream / Kafka / MemBus） | [examples/binary_and_mq/](examples/binary_and_mq/) |

---

## 5 分钟快速上手

前置要求：**Go 1.27+**（已在 [go.work](go.work) 配置 `toolchain go1.27.5`）。

### 1. 运行多协议单端口示例并立即体验

启动示例服务（单端口 `8080` 同时承载 Connect / 原生 gRPC h2c / HTTP REST+SSE / MCP，`9090` 提供独立 Admin 自省）：

```bash
go run ./examples/multiprotocol --listen=127.0.0.1:8080 --admin-listen=127.0.0.1:9090
```

在另一个终端直接向**同一个 `8080` 端口**发送不同协议请求：

```bash
# 1) HTTP/REST（路径参数绑定 + 业务校验）
curl -sS -X POST http://127.0.0.1:8080/v1/orgs/acme/orders \
  -H "Content-Type: application/json" \
  -d '{"item":"argos-book"}'

# 2) Connect RPC（JSON 模式）
curl -sS -X POST http://127.0.0.1:8080/acme.order.v1.OrderService/CreateOrder \
  -H "Content-Type: application/json" \
  -H "Connect-Protocol-Version: 1" \
  -d '{"org_id":"acme","item":"argos-book"}'

# 3) MCP Streamable HTTP（自动投影的工具清单）
curl -sS -X POST http://127.0.0.1:8080/mcp \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}'

# 4) 独立 Admin 自省端口
curl -sS http://127.0.0.1:9090/introspect/manifest
```

> 更多场景示例可直接运行：`go run ./examples/ddd_order`（DDD + `errmap` + 领域事件闭环）与 `go run ./examples/binary_and_mq`（TCP Binary 多路复用 + CloudEvents 投递确认）。

### 2. 最小核心代码

```go
// 1. 绑定统一业务端口（同时启用 HTTP/1.1、HTTP/2 与明文 h2c）
httpTr, _ := httptransport.Listen("127.0.0.1:8080", httptransport.WithProtocols(true, true, true))
mcpProto := mcp.NewStreamableHTTPProtocol(mcp.WithServerInfo("orders-svc", "1.0.0"))

srv := server.New(
    server.WithTransports(httpTr),
    server.WithProtocols(
        grpccodec.NewProtocol(),
        connectcodec.NewProtocol(),
        mcpProto,
        httpjson.NewProtocol(), // REST/SSE 回落匹配器必须放在最后
    ),
)

// 2. 注册一次业务逻辑，四类协议零修改共享
_ = server.RegisterTypedUnary(srv, &contract.Operation{
    Service:     "acme.order.v1.OrderService",
    Name:        "CreateOrder",
    Description: "Create an order across Connect, gRPC, REST, and MCP",
    Pattern:     contract.PatternUnary,
    Idempotent:  true,
    HTTP:        &contract.HTTPBinding{Method: "POST", Path: "/v1/orgs/{org_id}/orders"},
}, createOrderHandler)

mcpProto.BindServer(srv)
application := app.New(app.WithName("orders"), app.WithServers(srv))
_ = application.Start(ctx)
```

### 3. 使用 `argos` CLI 脚手架与代码生成

```bash
# 一键初始化新工程（支持 --layout=flat 轻量布局 或 --layout=ddd 分层布局）
go run ./cmd/argos init --dir /tmp/my-order-svc --name orders --layout=ddd --json

# 校验契约并生成零反射代码与 MCP Tool Schema
go run ./cmd/argos validate --input ./proto/order.proto --json
go run ./cmd/argos gen --input ./proto/order.proto --out ./gen/orderv1 --pkg orderv1 --json

# 运行架构与工程门禁体检（依赖边界 / 无框架包装 / core DAG / DDD 领域隔离）
go run ./cmd/argos doctor --json
```

---

## 性能与互操作性亮点

- **零反射热路径**：`ParamBinder` 与 `Validator` 实测 `~104 ns/op`、`0 B/op`、`0 allocs/op`；拦截链调度 `~307 ns/op`、`48 B/op`。
- **官方黑盒互通验证**：原生 gRPC / gRPC-Web 与 Connect RPC 在 `test/interop/` 中与官方 `grpc-go`、`connect-go` 完成四向交叉互通测试。
- **全仓自动化门禁**：17 个模块均通过 `go vet`、`go test -race`、`GOWORK=off` 独立隔离测试与 `argos doctor` 体检。

完整性能基准实测基线、一致性测试套件、全仓验证命令与 M0–M4 交付状态见 [docs/testing-and-acceptance.md](docs/testing-and-acceptance.md)。

---

## 文档导航

| 文档 | 内容说明 |
| :--- | :--- |
| **[docs/README.md](docs/README.md)** | 按开发角色路由的全量文档导航中心 |
| **[docs/developer-guide.md](docs/developer-guide.md)** | 端到端实战手册：心智模型、单端口组装、DDD + `errmap`、Filter/PacketFilter、扩展与避坑 |
| **[docs/api-reference.md](docs/api-reference.md)** | `core/`（L0–L5）、`plugin/` 根模块与嵌套扩展子模块、`testing/argostest` 完整导出符号速查 |
| **[docs/architecture.md](docs/architecture.md)** | 四层架构与全景图、核心设计原则、无环 DAG 与 17 模块 Monorepo 结构 |
| **[docs/protocol-composition.md](docs/protocol-composition.md)** | 6 组参考协议栈总览与线级组装蓝图（Binary、REST/SSE、MCP、原生 gRPC/Web、Connect/WS、MQ） |
| **[docs/plugin-and-config.md](docs/plugin-and-config.md)** | 静态插件模型、Kahn 拓扑 DAG 生命周期、零配置优先级与 `static`/`dynamic` 热更新 |
| **[docs/contract-and-agent-dx.md](docs/contract-and-agent-dx.md)** | Canonical IR、代码生成双模式、MCP 暴露默认规则与 `argos` CLI 契约 |
| **[docs/governance-observability-security.md](docs/governance-observability-security.md)** | 命名与负载均衡、拦截器顺序、OTel 全信号、`/introspect/*` 自省与 mTLS/JWT/RBAC/Redact |
| **[docs/testing-and-acceptance.md](docs/testing-and-acceptance.md)** | `testing/argostest`、全仓验证命令、官方黑盒互通、`test/bench` 性能基准基线与 M0–M4 验收矩阵 |
| **[docs/adr/README.md](docs/adr/README.md)** | 架构决策记录总览（ADR-0001 ~ ADR-0015） |
| **[AGENTS.md](AGENTS.md)** · **[docs/agent-context.md](docs/agent-context.md)** | 面向 AI Coding / 运维 Agent 的硬性架构红线、上下文路由表与 CLI `--json` 契约 |

---

## 开源协议与参与贡献

- **开源协议**：本项目采用 [MIT License](LICENSE) 开源。
- **参与贡献**：提交 Issue 或 Pull Request 前，请阅读组织级 [贡献指南（CONTRIBUTING）](https://github.com/argos-io/.github/blob/main/CONTRIBUTING.md) 与 [AGENTS.md](AGENTS.md)。
- **安全漏洞反馈**：请勿在公开 Issue 中披露安全漏洞，详见 [安全政策（SECURITY）](https://github.com/argos-io/.github/blob/main/SECURITY.md)。

