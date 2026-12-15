# Argos

**Argos** 是一个面向**人类开发者与 AI Agent** 的 Go 通用插件化消息与协议开发框架（基于 **Go 1.27+**）。

它以 tRPC-Go 的分层与插件化思想为启发，进一步将通信语义、协议编解码、物理传输与运行时容器彻底正交解耦：内核不预设任何具体协议，通过 **`Contract (DSL/IR)` + `Codec Pipeline` + `Session/Correlator` + `Transport`** 自由组装出 RPC、流式通信、原生 gRPC / Connect RPC、HTTP/REST+SSE、Agent 协议（MCP/A2A）及异步事件总线（MQ），并同时提供人类工程体验与 Agent 一等公民能力。

---

## 核心设计原则

1. **协议无关、正交可组合**：
   - 两级显式流模型（`ByteStream` 与 `PacketStream`）+ 协议自持 `Framer` + 可选 `Session`/`Correlator`/`Negotiator`，支撑任意同步 RPC、双向流、双向对等 `Peer`（Server 反向调用 Client）、双通道关联与 MQ `Delivery`（`Ack`/`Nack`/`Extend`/`DeadLetter`）。
   - 单端口支持多协议共存协商（如同一 HTTP 端口同时暴露 Connect RPC、gRPC、gRPC-Web、HTTP/REST+SSE 与 MCP Streamable HTTP）。
2. **原生一等公民支持 gRPC 与 Connect RPC（零外部 RPC 框架包装）**：
   - 基于 Go 1.27 标准库 `net/http`（原生 HTTP/1.1 + HTTP/2 + 明文 `h2c` + 全双工流式 + Trailers）与 Argos 自有原语原生组装 gRPC、gRPC-Web 与 Connect RPC。
   - 任何运行时与插件模块**严禁引入** `google.golang.org/grpc` 与 `connectrpc.com/connect`（这两个库仅允许在黑盒互通测试模块 `test/interop/` 中作为外部测试对端出现）。
3. **纯编译期静态插件 + 零运行时全局单例**：
   - 静态注册只保存无状态 `plugin.Descriptor` 工厂与元数据，**禁止运行时可变全局单例**。
   - 所有运行时组件归属独立的 `app.App` 容器，通过依赖拓扑排序（DAG）启动并按逆序优雅停机；同进程可并行运行多个隔离实例，原生支持 `t.Parallel()` 与精确静态分析。
4. **轻量标准库内核 + 依赖边界分仓（Monorepo）**：
   - `core/`、`plugin/`（根模块 `plugin/go.mod`）、`testing/argostest/` **100% 仅依赖 Go 标准库（0 第三方依赖）**。
   - 重依赖组件（Protobuf、`protojson`、YAML、OpenTelemetry、WebSocket、NATS、Kafka、JWT 等）通过嵌套子 `go.mod` 按相同能力目录隔离，并通过根目录 `go.work` 统一协作。
5. **零配置文件一等公民 + 单一可选 YAML 格式**：
   - 任何服务与客户端均可**不带任何配置文件**直接运行；同一份强类型配置 Struct 自动派生 Go Options、CLI 执行参数（含 `--set key.path=val`）、`ARGOS_*` 环境变量及唯一可选配置文件格式 **YAML**（由 `plugin/config/yaml` 提供）。
6. **人与 Agent 双一等公民**：
   - **契约双向映射**：同一份 DSL（Protobuf / JSON Schema）编译为 Canonical IR，同时生成强类型 Go Stub / zero-reflection `ParamBinder` / `Validator` / Mock，以及 Agent Tool Schema（JSON Schema Draft 2020-12 / MCP Tool Manifest）。
   - **确定性工具链与测试闭环**：`argos` CLI 全部命令支持 `--json` 机器可读契约；`testing/argostest` 提供 In-Memory 传输、协议一致性套件（Conformance Suite）、Go 1.27 `testing/synctest` 确定性并发验证、流量录制回放与故障注入。

---

## 总体架构概览

```mermaid
flowchart TB
    subgraph DX["Human & Agent 工程层"]
        DSL["DSL 前端 (Protobuf / JSON Schema / AsyncAPI)"]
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
        CFG["Config Store (零配置优先 / YAML / Env / --set)"]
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
            GOV["Naming / Router / LB / Retry / Breaker / RateLimit"]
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

---

## 模块结构（Go 1.27 `go.work`）

```text
argos/
├── go.work                         # 多模块本地工作区 (Go 1.27+)
├── AGENTS.md                       # 面向 Coding Agent 与开发者的硬约束与验收门禁
├── README.md
├── docs/                           # 完整架构设计与 ADR 文档
├── core/                           # [go.mod] 0 第三方依赖（仅 Go 标准库）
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

---

## Quick Start（快速开始）

要求：**Go 1.27+**（见 [go.work](go.work) 中 `toolchain go1.27.5`）。

```bash
# 1. 运行架构、依赖边界与 DDD 领域隔离门禁自检
go run ./cmd/argos doctor --json

# 2. 初始化 DDD 分层脚手架（可选，默认 --layout=flat）
go run ./cmd/argos init --dir /tmp/my-order-svc --name orders --layout=ddd --json

# 3. 运行 DDD + Hexagonal 黄金示例 & Stack 1/6 参考示例
go run ./examples/ddd_order
go run ./examples/binary_and_mq

# 4. 启动单端口多协议示例（Connect + 原生 gRPC h2c + HTTP/REST + MCP + Admin）
go run ./examples/multiprotocol --listen=127.0.0.1:8080 --admin-listen=127.0.0.1:9090

# 5. 运行全工作区竞态测试（17 个模块）
go test -race -timeout=180s -count=1 \
  ./cmd/argos/... ./core/... ./examples/... \
  ./plugin/... ./plugin/codec/proto/... ./plugin/config/yaml/... \
  ./plugin/naming/etcd/... ./plugin/naming/k8s/... ./plugin/security/jwt/... \
  ./plugin/telemetry/otel/... ./plugin/transport/kafka/... ./plugin/transport/nats/... ./plugin/transport/ws/... \
  ./schema/... ./test/bench/... ./test/interop/... ./testing/argostest/...

# 6. 运行性能基准测试
go test -run=^$ -bench=. -benchmem -benchtime=200ms ./test/bench/...
```

---

## 6 组参考协议栈（验证全覆盖边界）

| 验收栈 | DSL / IR | Codec Pipeline + Session | Transport / Wire | 重点验证目标 |
| :--- | :--- | :--- | :--- | :--- |
| **1. 自定义二进制 RPC** | Protobuf | `BinaryCodec` + `LengthPrefixed` + `ID Correlator` + 心跳控制帧 | TCP / TLS / UDS / In-Memory | 乱序多路复用、控制帧隔离、正交替换 |
| **2. Web API + SSE** | 同一份 IR | `HTTP-REST` + `ParamBinder` + `SSE` + `JSON` | `plugin/transport/http` (H1/H2) | 多源参数绑定、流式推送、HTTP 错误映射 |
| **3. Agent 双向协议 (MCP)** | 同一份 IR → Tool Schema | `MCP (JSON-RPC 2.0)` + `Handshaker` + `Peer` | `Stdio (NDJSON)` & `Streamable HTTP` | 双向契约投影、Server→Client 反向调用、会话管理 |
| **4. 原生 gRPC & gRPC-Web** | 同一份 IR | `gRPC / gRPC-Web` + `envelope5` + `proto`/`protojson` + `gzip` | `plugin/transport/http` (H2/h2c) | 4 种流模式、Trailers-Only、与官方 grpc-go 黑盒互通 |
| **5. 原生 Connect RPC** | 同一份 IR | `Connect` (Unary POST/GET + `envelope5` Stream) + `proto`/`protojson` | `http` (H1/H2) & `ws` | GET 幂等校验、`EndStreamResponse`、与官方 connect-go 黑盒互通 |
| **6. 异步事件与队列 (MQ)** | Protobuf / JSON Schema | `CloudEvents` + `Delivery` + MQ Request-Reply | In-Memory Broker & NATS / Kafka | `OneWay` Pub/Sub、`Ack/Nack/Extend/DeadLetter`、停机排空 |

---

## 演进路线图（Milestones）

- **M0（已完成）**：完整架构设计文档、`AGENTS.md` 与 ADR-0001 ~ ADR-0008（含可配置 `Filter` / `PacketFilter` 机制）落盘与审校。
- **M1（已完成）**：升级工具链至 Go 1.27；落地 0 外部依赖 `core/`、`testing/argostest/`（In-Memory + 一致性套件 + `testing/synctest` 确定性测试）、`plugin/` 核心传输与标准库组件。
- **M2（已完成）**：落地 `schema/`、`cmd/argos`（`--json`）、原生自定义二进制 TCP、HTTP/REST+SSE、MCP（Stdio + Streamable HTTP）及内存 MQ 栈，验证同一服务多协议暴露与正交替换矩阵。
- **M3（已完成）**：落地原生 gRPC、gRPC-Web、Connect RPC、`plugin/codec/proto`（`proto` + `protojson` + RPC Preset）、`plugin/telemetry/otel`、`plugin/admin` 自省、全套治理/安全插件、YAML 可选配置与 `test/interop/` 四向官方黑盒互通。
- **M4（已完成）**：落地 NATS / Kafka / WebSocket（含 RFC 008 Connect WebSocket 与官方对端互通）、零外部依赖 K8s/Etcd Naming、JWT/JWKS 安全插件、端到端性能基准与混沌验证、统一 `plugin/` 模块与 DDD 工程化套件（`plugin/governance/errmap`、`--layout=ddd`、`examples/ddd_order`）及 CI。

---

## 文档索引

- 工程与 Agent 规范：[AGENTS.md](AGENTS.md)
- 总体分层与核心接口：[docs/architecture.md](docs/architecture.md)
- 协议自由组装与原生 gRPC / Connect / MCP 蓝图：[docs/protocol-composition.md](docs/protocol-composition.md)
- 静态插件体系与零配置优先设计：[docs/plugin-and-config.md](docs/plugin-and-config.md)
- Canonical IR、Agent 契约投影与 CLI 规范：[docs/contract-and-agent-dx.md](docs/contract-and-agent-dx.md)
- 服务治理、OTel 可观测、Admin 自省与安全：[docs/governance-observability-security.md](docs/governance-observability-security.md)
- 测试设施与分阶段验收门禁：[docs/testing-and-acceptance.md](docs/testing-and-acceptance.md)
- 架构决策记录总览：[docs/adr/README.md](docs/adr/README.md)
