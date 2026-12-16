# Argos

> **一份契约，一套业务代码，同时服务人类开发者、微服务集群与 AI Agent。**

**Argos** 是一个基于 **Go 1.27+** 的通用插件化消息与协议开发框架。它让你只需编写一次业务逻辑与契约（`.proto` / JSON Schema），就能在**同一端口**上同时对外提供 **Connect RPC**、**原生 gRPC / gRPC-Web**、**HTTP/REST + SSE**、**MCP（AI Agent Tool 双向协议）**，并无缝拓展至 **TCP 二进制多路复用**与 **CloudEvents 异步事件总线（NATS / Kafka）**——同时具备零配置开箱启动、DDD 工程化脚手架、OpenTelemetry 全链路追踪与自动化架构门禁。

---

## 为什么选择 Argos？

- **一次编写，全协议同端口交付**：业务逻辑只需注册一次，无需为微服务客户端、浏览器/H1、第三方 gRPC、Webhooks 或 AI Agent 重复搭建网关与多套拦截器。
- **人与 AI Agent 双一等公民**：同一份契约自动生成**零反射**服务端/客户端 Go 代码与 **MCP Tool Schema / Annotations**；结构化错误携带机器可读 `Code`、`Retryable` 与 `Remediation` 自愈提示；`argos` CLI 全子命令支持 `--json` 输出。
- **极简零依赖内核，零框架强绑定**：核心 `core/`、`plugin/` 根模块与 `testing/argostest/` **100% 仅依赖 Go 标准库**；原生基于 `net/http` 组装 gRPC 与 Connect RPC（零引入 `grpc-go`/`connect-go`）；重依赖按能力域嵌套子 `go.mod` 按需引入。
- **开箱生产级治理与零配置启动**：不写任何配置文件、不依赖任何进程环境变量即可直接通过 Go Options / `--set` 运行（可选仅支持 YAML）；内置 Recovery、Timeout、幂等保护 Retry/Hedging、滑动窗口熔断、LRU/TTL 限流、mTLS/APIKey/JWT(JWKS)/RBAC、PII 自动脱敏、`errmap` 领域错误翻译与可鉴权独立 Admin 自省端口。

---

## 典型适用场景

| 场景 | Argos 如何解决 | 参考入口 |
| :--- | :--- | :--- |
| **统一API与Agent服务网关** | 单 HTTP 端口同时响应 Connect、原生 gRPC（h2c）、HTTP/REST+SSE 与 `/mcp`，`Unary` 接口自动投影为 Agent 工具 | [examples/multiprotocol/](examples/multiprotocol/) |
| **DDD / 六边形核心业务系统** | 纯净 `internal/domain` 零框架入侵，边界 `errmap` 统一映射错误，`argos doctor` 自动守护领域边界隔离 | [examples/ddd_order/](examples/ddd_order/) |
| **AI Agent 双向工具与协作** | 支持 MCP Stdio / Streamable HTTP，除正向调用外支持双向 `Peer` 让 Server 主动反向请求客户端采样或通知 | [docs/protocol-composition.md](docs/protocol-composition.md) |
| **内网高性能RPC与事件驱动** | TCP 二进制乱序多路复用 + CloudEvents `Ack`/`Nack`/`DeadLetter` 显式投递确认（NATS JetStream / Kafka / MemBus） | [examples/binary_and_mq/](examples/binary_and_mq/) |

---

## 5 分钟快速上手

### 1. 代码体验：单端口同时暴露 Connect / gRPC / REST / MCP

```go
// 1. 绑定统一业务端口（同时启用 HTTP/1.1, HTTP/2 与明文 h2c）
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

### 2. 直接运行内置示例与 CLI

要求 **Go 1.27+**（已在 [go.work](go.work) 中配置 `toolchain go1.27.5`）。

```bash
# 运行多协议单端口示例（Connect + 原生 gRPC h2c + HTTP/REST + MCP + Admin 自省）
go run ./examples/multiprotocol --listen=127.0.0.1:8080 --admin-listen=127.0.0.1:9090

# 运行 DDD + 六边形订单参考工程（含 errmap 与 CloudEvents 领域事件闭环）
go run ./examples/ddd_order

# 运行 TCP Binary 并发多路复用 + CloudEvents 投递确认示例
go run ./examples/binary_and_mq

# 一键初始化新工程（支持 --layout=flat 轻量布局 或 --layout=ddd 分层布局）
go run ./cmd/argos init --dir /tmp/my-order-svc --name orders --layout=ddd --json

# 运行架构与工程门禁体检（依赖边界 / 无框架包装 / core DAG / DDD 领域隔离）
go run ./cmd/argos doctor --json
```

---

## 文档导航

| 阅读对象 | 推荐入口 | 说明 |
| :--- | :--- | :--- |
| **快速索引** | [docs/README.md](docs/README.md) | 按开发角色路由的全量文档导航中心 |
| **应用与插件开发者** | [docs/developer-guide.md](docs/developer-guide.md) | 心智模型、单端口组装、DDD + `errmap`、Filter/PacketFilter、零配置、插件扩展与避坑清单 |
| **接口与模块速查** | [docs/api-reference.md](docs/api-reference.md) | `core/`（L0–L5）、`plugin/`（根模块与嵌套扩展）与 `testing/argostest` 完整导出符号速查 |
| **AI Coding / 运维 Agent** | [AGENTS.md](AGENTS.md) · [docs/agent-context.md](docs/agent-context.md) | 硬性架构红线、最小上下文加载路由表、5 套 SOP Playbook 与 CLI `--json` 契约 |
| **深度设计文档** | [docs/architecture.md](docs/architecture.md) · [docs/adr/README.md](docs/adr/README.md) | 总体分层图、协议组装、插件 DAG、配置系统、治理安全与 ADR-0001 ~ ADR-0010 |

---

<details>
<summary><strong>以下为技术架构深潜、基准测试实测与仓内工程规范（展开阅读或继续向下浏览）</strong></summary>
</details>

## 技术架构与工程细节

### 总体架构图

```mermaid
flowchart TB
    subgraph DX["Human & Agent 工程层"]
        DSL["DSL 前端 (Protobuf / JSON Schema)"]
        IR["Canonical IR (contract.Document)"]
        CODE["Go Stub / ParamBinder / Validator / Mock"]
        AGENT["Agent Tool Schema / MCP Manifest"]
        CLI["argos CLI (全命令支持 --json)"]
        DSL --> IR
        IR --> CODE
        IR --> AGENT
        IR --> CLI
    end

    subgraph App["app.App 运行时容器 (零全局单例)"]
        CFG["Config Store (零配置优先 / YAML / --set)"]
        DAG["Plugin DAG 管理器 (拓扑启动 / 逆序停机)"]
        ADM["Admin & Introspection (/healthz /readyz /introspect/*)"]

        subgraph Core["对称消息处理内核 (Client / Server / Peer)"]
            ENTRY["Typed Generic [Req, Resp] + Dynamic Call"]
            PIPE["两级拦截器 (Logical Call / Per-Attempt & Server Stream)"]
            ENV["Envelope + Delivery + 16 规范 Error & Detail"]
            ENTRY --> PIPE --> ENV
        end

        subgraph Proto["协议组装与传输层"]
            NEG["protocol.Negotiator (HTTP Header / TCP Peek)"]
            COR["Codec Pipeline + Session / Correlator + Framer"]
            TRANS["ByteStream (TCP/TLS/UDS/Stdio/HTTP) & PacketStream (WS/MQ/Mem)"]
            NEG --> COR --> TRANS
        end

        subgraph Ext["插件化治理 / 安全 / 可观测"]
            GOV["Naming / Router / LB / Retry / Breaker / RateLimit / ErrMap"]
            OTEL["Telemetry (slog Hooks / OTel Trace·Metric·Log)"]
            SEC["Security (mTLS / Identity / AuthN·AuthZ / Redact)"]
        end

        ENV <--> NEG
        PIPE -. "挂载" .-> Ext
        CFG -. "驱动与热更" .-> DAG
        DAG -. "托管" .-> Core
        DAG -. "托管" .-> Proto
        DAG -. "托管" .-> Ext
        ADM -. "只读自省" .-> DAG
    end

    CODE --> ENTRY
    AGENT -. "嵌入运行时 Descriptor" .-> ADM
```

### 核心设计原则

1. **协议无关、正交可组合**：两级显式流模型（`ByteStream` 与 `PacketStream`）+ 协议自持 `Framer` + `Session`/`Correlator`/`Negotiator`，支撑任意 RPC、流式通信、双向对等 `Peer` 与 MQ `Delivery`（`Ack`/`Nack`/`Extend`/`DeadLetter`）。
2. **原生组装 gRPC 与 Connect RPC**：基于 Go 1.27 `net/http`（HTTP/1.1 + HTTP/2 + `h2c` + 全双工流 + Trailers）原生组装；所有运行时与插件模块**严禁引入** `google.golang.org/grpc` 与 `connectrpc.com/connect`（仅 `test/interop/` 引入做官方四向黑盒互通测试）。
3. **纯编译期静态插件 + 零运行时全局单例**：包级仅保留无状态 `plugin.Descriptor`；运行时组件全部归属独立 `*app.App` 容器，支持拓扑启停、逆序优雅排空与同进程任意并发隔离（`t.Parallel()`）。
4. **轻量标准库内核 + 按能力域分仓**：`core/`、`plugin/` 根模块、`testing/argostest/` **0 第三方依赖**；重依赖组件（Protobuf/`protojson`、YAML、OTel、WS、NATS、Kafka、JWT）通过嵌套子 `go.mod` 隔离，统一由 `go.work` 编排。
5. **零配置文件一等公民与零环境变量依赖**：任何服务均无需配置文件或环境变量即可运行；优先级固定为 `默认值 < 可选 YAML (--config) < CLI (--set/flags) < Go Override`。

### 6 组参考协议栈（验证全覆盖边界）

| 验收栈 | DSL / IR | Codec Pipeline + Session | Transport / Wire | 重点验证目标 |
| :--- | :--- | :--- | :--- | :--- |
| **1. 自定义二进制 RPC** | Protobuf | `BinaryCodec` + `LengthPrefixed` + `ID Correlator` + 心跳控制帧 | TCP / TLS / UDS / In-Memory | 乱序多路复用、控制帧隔离、正交替换 |
| **2. Web API + SSE** | 同一份 IR | `HTTP-REST` + `ParamBinder` + `SSE` + `JSON` | `plugin/transport/http` (H1/H2) | 多源参数绑定、流式推送、HTTP 错误映射 |
| **3. Agent 双向协议 (MCP)** | 同一份 IR → Tool Schema | `MCP (JSON-RPC 2.0)` + `Handshaker` + `Peer` | `Stdio (NDJSON)` & `Streamable HTTP` | 双向契约投影、Server→Client 反向调用、会话管理 |
| **4. 原生 gRPC & gRPC-Web** | 同一份 IR | `gRPC / gRPC-Web` + `envelope5` + `proto`/`protojson` + `gzip` | `plugin/transport/http` (H2/h2c) | 4 种流模式、Trailers-Only、与官方 grpc-go 黑盒互通 |
| **5. 原生 Connect RPC** | 同一份 IR | `Connect` (Unary POST/GET + `envelope5` Stream) + `proto`/`protojson` | `http` (H1/H2) & `ws` | GET 幂等校验、`EndStreamResponse`、与官方 connect-go 黑盒互通 |
| **6. 异步事件与队列 (MQ)** | Protobuf / JSON Schema | `CloudEvents` + `Delivery` + MQ Request-Reply | In-Memory Broker & NATS / Kafka | `OneWay` Pub/Sub、`Ack/Nack/Extend/DeadLetter`、停机排空 |

### 性能基准实测基线（`test/bench`）

基于 Linux x86_64（`Intel Xeon @ 2.30GHz`、`go1.27.5`、`-benchmem -benchtime=200ms`）采集的回归基准：

| 基准项 | 耗时（ns/op） | 内存分配（B/op） | 分配次数（allocs/op） |
| :--- | :--- | :--- | :--- |
| `BenchmarkZeroReflectParamBinderAndValidator` | `103.6 ns/op` | `0 B/op` | `0 allocs/op` |
| `BenchmarkFilterChainDispatch` | `307.0 ns/op` | `48 B/op` | `3 allocs/op` |
| `BenchmarkEnvelope5Framing` | `527.9 ns/op` | `645 B/op` | `4 allocs/op` |
| `BenchmarkCloudEventsMemBusThroughput` | `18,869 ns/op` | `2,514 B/op` | `33 allocs/op` |
| `BenchmarkBinaryTCPLoopback` | `129,265 ns/op` | `8,608 B/op` | `88 allocs/op` |
| `BenchmarkNativeConnectUnaryLoopback` | `216,999 ns/op` | `20,753 B/op` | `243 allocs/op` |
| `BenchmarkNativeGRPCUnaryLoopback` | `298,515 ns/op` | `28,237 B/op` | `299 allocs/op` |

### 模块结构（Go 1.27 `go.work` 17 模块）

```text
argos/
├── go.work                         # 多模块本地工作区 (Go 1.27+)
├── AGENTS.md                       # 面向 Coding Agent 与开发者的硬约束与验收门禁
├── README.md
├── docs/                           # 文档中心、开发手册、API 速查、Agent 上下文与 ADR
├── core/                           # [go.mod] 0 第三方依赖（L0-L5 无环内核）
├── plugin/                         # [go.mod] 0 第三方依赖根模块（内置传输/编解码/帧/治理/安全/Admin）
│   ├── transport/{http,tcp,stdio}/ # 零依赖内置传输（嵌套子模块：ws/nats/kafka）
│   ├── codec/{binary,cloudevents,connect,grpc,gzip,httpjson,json,mcp}/ #（嵌套子模块：proto）
│   ├── framer/{lengthprefixed,ndjson,sse,wholebody}/
│   ├── governance/{breaker,errmap,hedging,ratelimit,recovery,retry,timeout}/
│   ├── naming/{dns,static}/       #（嵌套子模块：k8s/etcd，均 0 外部依赖）
│   ├── security/{apikey,mtls,rbac,redact}/ #（嵌套子模块：jwt）
│   ├── admin/                      # 运行时自省与探针
│   ├── config/yaml/                # [go.mod] 唯一可选配置文件格式 YAML 解析器
│   └── telemetry/otel/             # [go.mod] OpenTelemetry Traces / Metrics / Logs
├── schema/                         # [go.mod] Canonical IR 解析与双端代码/Schema 生成器
├── cmd/argos/                      # [go.mod] 确定性 CLI（全命令支持 --json 与 --layout=flat|ddd）
├── testing/argostest/              # [go.mod] 0 第三方依赖（In-Memory、一致性套件、Replay、Fault）
├── test/
│   ├── bench/                      # [go.mod] 核心微基准与 testing/synctest 混沌回归套件
│   └── interop/                    # [go.mod] 唯一允许引入官方 grpc/connect 做黑盒互通测试的模块
├── examples/                       # [go.mod] multiprotocol / binary_and_mq / ddd_order 参考示例
└── .github/workflows/ci.yml        # GitHub Actions CI（门禁 + vet + race + 独立模块测试 + 基准）
```

### 全仓验证与测试命令

```bash
# 全工作区 17 模块静态检查与竞态测试
go vet \
  ./cmd/argos/... ./core/... ./examples/... \
  ./plugin/... ./plugin/codec/proto/... ./plugin/config/yaml/... \
  ./plugin/naming/etcd/... ./plugin/naming/k8s/... ./plugin/security/jwt/... \
  ./plugin/telemetry/otel/... ./plugin/transport/kafka/... ./plugin/transport/nats/... ./plugin/transport/ws/... \
  ./schema/... ./test/bench/... ./test/interop/... ./testing/argostest/...

go test -race -timeout=180s -count=1 \
  ./cmd/argos/... ./core/... ./examples/... \
  ./plugin/... ./plugin/codec/proto/... ./plugin/config/yaml/... \
  ./plugin/naming/etcd/... ./plugin/naming/k8s/... ./plugin/security/jwt/... \
  ./plugin/telemetry/otel/... ./plugin/transport/kafka/... ./plugin/transport/nats/... ./plugin/transport/ws/... \
  ./schema/... ./test/bench/... ./test/interop/... ./testing/argostest/...

# 性能基准测试
go test -run=^$ -bench=. -benchmem -benchtime=200ms ./test/bench/...
```

### 演进路线图与交付状态（M0–M4 全部已完成）

- **M0（已完成）**：完整架构设计文档、`AGENTS.md` 与 ADR-0001 ~ ADR-0008 落盘审校。
- **M1（已完成）**：Go 1.27 标准库内核 `core/`、`testing/argostest/`（In-Memory + 一致性套件 + `testing/synctest`）与基础 `plugin/` 组件。
- **M2（已完成）**：`schema/` 代码与 Tool Schema 生成器、`cmd/argos`（`--json`），以及 TCP Binary、HTTP/REST+SSE、MCP（Stdio + Streamable HTTP）与 MemBus CloudEvents。
- **M3（已完成）**：原生 gRPC / gRPC-Web / Connect RPC、`plugin/codec/proto`、`plugin/telemetry/otel`、`plugin/admin`、全套治理/安全插件、YAML 可选配置与 `test/interop/` 四向官方黑盒互通。
- **M4（已完成）**：NATS / Kafka / WebSocket（RFC 008 Connect WebSocket 互通）、零依赖 K8s/Etcd 发现、JWT/JWKS、性能基准与混沌套件、统一 `plugin/` 根模块、DDD 工程化能力（`errmap`、`--layout=ddd`、`examples/ddd_order`）与 GitHub Actions CI。

---

## 全量文档索引

- 工程与 Agent 规范：[AGENTS.md](AGENTS.md)
- 文档导航中心：[docs/README.md](docs/README.md)
- 开发者实战手册：[docs/developer-guide.md](docs/developer-guide.md)
- 核心接口与全模块速查：[docs/api-reference.md](docs/api-reference.md)
- AI Agent 上下文与协作手册：[docs/agent-context.md](docs/agent-context.md)
- 总体分层与核心接口：[docs/architecture.md](docs/architecture.md)
- 协议自由组装与原生 gRPC / Connect / MCP 蓝图：[docs/protocol-composition.md](docs/protocol-composition.md)
- 静态插件体系与零配置优先设计：[docs/plugin-and-config.md](docs/plugin-and-config.md)
- Canonical IR、Agent 契约投影与 CLI 规范：[docs/contract-and-agent-dx.md](docs/contract-and-agent-dx.md)
- 服务治理、OTel 可观测、Admin 自省与安全：[docs/governance-observability-security.md](docs/governance-observability-security.md)
- 测试设施与分阶段验收门禁：[docs/testing-and-acceptance.md](docs/testing-and-acceptance.md)
- 架构决策记录总览：[docs/adr/README.md](docs/adr/README.md)
