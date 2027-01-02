# 测试基础设施与分阶段验收门禁

本文档定义 Argos 作为一等公民的测试基础设施（`testing/argostest`）、工程红线门禁，以及与协议全覆盖分析严格对齐的 **M0–M4 分阶段验收范围**（含原生 gRPC 与 Connect RPC 的官方双向黑盒互通测试）。

---

## 1. 一等公民测试设施：`testing/argostest`（0 第三方依赖）

`testing/argostest` 与 `core/` 一样仅依赖 Go 标准库，使任何开发者与 Coding Agent 都能在无外部网络、无 Docker 的环境下快速、确定性地验证整套协议栈与治理逻辑：

1. **全内存传输模拟（In-Memory Transports）**：
   - `MemPipeTransport`（`ByteStream` 内存双向管道）：支持精确注入延迟（`WithPipeLatency`）、半关闭（`CloseWrite`）、并发安全的 Header/Trailer 双向透传，并实现 `transport.AcceptStopper`（`StopAccept`）支持无损 `Server.Drain` 验证；
   - `MemBusBroker`（`PacketStream` 内存消息队列）：支持 Topic Pub/Sub、Consumer Group 轮询竞争消费、模拟 `Ack`/`Nack(requeue)`/`Extend`/`DeadLetter` 与延迟投递，支持完整验证 MQ 语义。
2. **协议插件一致性测试套件（Conformance Suite）**：
   任何人类或 Agent 新增或修改传输、帧、协议编解码、序列化或压缩插件，必须通过对应测试套件的自动化验证：
   - `argostest.VerifyByteTransport(t, factory)`：测试并发流创建、大数据流背压、半关闭 EOF 传递、Header/Trailer 透传与无 goroutine 泄漏；
   - `argostest.VerifyPacketTransport(t, factory)`：测试分片与整包完整性、`Delivery` 确认语义、并发安全；
   - `argostest.VerifyDeferredDelivery(t, ...)`：验证可选 `DeferredDeliverySource` 的预留、激活、`Ack`/`Nack`/`DeadLetter`、超时与撤销语义；
   - `argostest.VerifyFramer(t, framer)`：测试粘包/半包拆包（每次仅 `Read` 1 字节的极端边界）、`MaxRecvMsgSize`/`MaxSendMsgSize` 越界拒绝返回 `CodeResourceExhausted`、往返零损坏；
   - `argostest.VerifyCodec(t, stack, ...)`：测试请求/响应/规范错误码往返与 `-bin` 二进制头透传；
   - `argostest.VerifySerializer(t, ser, ...)` 与 `argostest.VerifyCompressor(t, comp)`：测试序列化往返一致性与压缩解压炸弹上限（`MaxDecompressedSize` 返回 `CodeResourceExhausted`）。
3. **Go 1.27 `testing/synctest` 确定性并发验证**：
   - 凡涉及时间推进（级联超时与服务端收窄、指数退避重试、Hedging 延迟触发、熔断器 `Open → Half-Open` 冷却窗、连接心跳超时、优雅停机 `PreDrainWait` 与 `DrainTimeout`），**统一使用 `synctest.Test` 在虚拟时钟内毫秒级执行**，彻底消除脆弱的 `time.Sleep` 竞态。
4. **流量录制与回放（Record & Replay）**：
   - 作为标准 `pipeline.Interceptor` 挂载，在自动执行 PII 脱敏后将入站/出站 `Envelope` 与错误序列录制为确定性 NDJSON 黄金样本文件，支持离线回放回归验证。
5. **可编程故障注入（Fault Injection）**：
   - 作为标准 `Interceptor` 或装饰器 `Transport` 挂载，按规则注入固定/抖动延迟、指定规范错误码（可测试重试与熔断）、或流中途异常断连。

---

## 2. 全局持续工程门禁（CI Gates）

在每个 PR 与里程碑验收时必须 100% 自动化通过：

1. **零外部依赖门禁**：检查 `core/go.mod`、`plugin/go.mod`、`testing/argostest/go.mod`、`schema/go.mod`、`plugin/naming/k8s/go.mod` 与 `plugin/naming/etcd/go.mod`，严禁出现任何第三方依赖（`require` 块仅允许 Argos 内部模块）。
2. **零框架包装与重依赖 Broker 测试隔离门禁**：全仓静态扫描 `go.mod`、`.go` 导入与工作区依赖图（仅排除 `test/interop/`），确认 `google.golang.org/grpc`、`connectrpc.com/connect`、`github.com/nats-io/nats-server/v2` 与 `github.com/twmb/franz-go/pkg/kfake` 出现次数严格为 **0**。
3. **无环导入、零全局状态与零隐式环境门禁**：静态检测 `core/` 内部依赖（含测试导入）严格满足 Level 0 → Level 5 单向无环 DAG；AST 扫描确认零包级可变运行时单例、零隐式环境变量及 `http.DefaultTransport`/`http.DefaultClient`/`http.{Get,Head,Post,PostForm}` 使用；多 `*app.App` 实例在同一测试进程 `t.Parallel()` 并发运行且 `go test -race ./...` 零数据竞争。
4. **安全边界门禁**：Framer 越界截断、Compressor 解压炸弹拦截（`MaxDecompressedSize`）、`sensitive` 字段在日志/Trace/录制样本零泄漏。

### 全仓验证与测试命令

```bash
# 架构、依赖、包装器与 DDD 边界门禁
go run ./cmd/argos doctor --json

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

# 独立模块隔离测试（GOWORK=off，覆盖全仓 17 个模块）
for d in \
  cmd/argos core examples plugin \
  plugin/codec/proto plugin/config/yaml plugin/naming/etcd plugin/naming/k8s \
  plugin/security/jwt plugin/telemetry/otel \
  plugin/transport/kafka plugin/transport/nats plugin/transport/ws \
  schema test/bench test/interop testing/argostest; do
  echo "=== standalone $d ==="
  GOWORK=off go test -C "$d" -race -count=1 ./... || exit 1
done

# 性能基准测试
go test -run=^$ -bench=. -benchmem -benchtime=200ms ./test/bench/...
```

---

## 3. 原生 gRPC 与 Connect RPC 双向黑盒互通测试（`test/interop/`）

为**铁证证明** Argos 原生组装的 gRPC、gRPC-Web 与 Connect RPC 完全符合工业规范而非“自己跟自己通”，在独立测试模块 `test/interop/` 中引入官方 `google.golang.org/grpc` 与 `connectrpc.com/connect`，构建**四向交叉黑盒互通矩阵**：

| 测试组合 | 覆盖场景清单（必须 100% 通过） |
| :--- | :--- |
| **官方 `grpc-go` Client → Argos gRPC Server** | ① Unary（`proto` & `json`）；② Server / Client / Bidi Streaming（验证半关闭与防死锁）；③ `gzip` 压缩与 `Grpc-Accept-Encoding`；④ `Trailers-Only` 错误（未发 Body 直接回传 `Grpc-Status`）；⑤ 正常尾部 Trailers 与 `-bin` 二进制 Metadata；⑥ `google.rpc.Status` Rich Error Details（含 `RetryInfo`）；⑦ `Grpc-Timeout` 传播与 Client 主动 `Cancel` 取消服务端 Context |
| **Argos gRPC Client → 官方 `grpc-go` Server** | 上述 7 项全部反向验证（含验证 `http.Client.Do` 异步 + `io.Pipe` 在 Server 先读后写场景无死锁） |
| **官方 `connect-go` Client → Argos Connect Server** | ① Unary `POST`（`application/json` & `application/proto`）；② Unary `GET`（含 `connect=v1`、`base64=1`、非幂等方法拒绝对照测试）；③ `Connect-Timeout-Ms`（含 `0` 超时快速失败 504）；④ Connect Streaming（`application/connect+proto` & `+json` + `envelope5` 帧级 `gzip` + 末尾 `0x02` `EndStreamResponse`）；⑤ 非 200 JSON 错误体与 `Error.details` 透传；⑥ 验证 `protojson` `camelCase` / `int64` 字符串 / `Timestamp` / `oneof` 严格一致 |
| **Argos Connect Client → 官方 `connect-go` Server** | 上述 6 项全部反向验证（含 HTTP/1.1 与 HTTP/2 / h2c 两种模式） |

> 除上述四向矩阵外，`test/interop/` 同时托管 Connect WebSocket RFC 008 互通测试（`connect_ws_interop_test.go`）以及内嵌真实 Broker 的集成测试套件（`test/interop/nats` 使用 `nats-server/v2`、`test/interop/kafka` 使用 `kfake`），确保运行时 `plugin/transport/{nats,kafka}` 仅保留轻量客户端 SDK。

---

## 4. 性能基准实测基线（`test/bench`）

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

复测命令：

```bash
go test -run=^$ -bench=. -benchmem -benchtime=200ms ./test/bench/...
```

---

## 5. 演进路线图与 M0–M4 分阶段验收范围

| 阶段 | 核心交付范围 | 关键验收准出条件（Exit Criteria） |
| :--- | :--- | :--- |
| **M0（已完成）** | 完整架构设计与决策文档 | `README.md`、`AGENTS.md`、`docs/` 与 `ADR-0001`~`0008` 审校定稿且内部逻辑完全一致 |
| **M1（已完成：内核与测试闭环）** | 升级工具链至 Go 1.27 latest；完成 `core/` 全套 L0–L5 包、`testing/argostest/` 与基础 `plugin/` | ① 零外部依赖门禁通过；② 插件 DAG 拓扑启停与 `synctest` 优雅停机全通过；③ 零配置文件（仅参数/Go Options）成功启动并支持 `--set` 与来源溯源；④ `argostest` 四大 Conformance Suite 可运行 |
| **M2（已完成：DSL/IR + 协议自由组装）** | 完成 `schema/`、CLI `cmd/argos`（`--json`），落地 **栈 1（TCP Binary）**、**栈 2（HTTP/REST+SSE）**、**栈 3（MCP Stdio & Streamable HTTP 双向 Peer）** 与 **栈 6 内存版（MemBus CloudEvents）** | ① 1 份 `.proto` 生成 Go Stub / `ParamBinder` / `Validator` / MCP Tool Schema；② **正交替换矩阵测试**（换 Transport / Serializer / Compressor 0 业务修改）全部通过；③ MCP Server→Client 反向调用通过；④ CLI 全部子命令 `--json` 黄金测试通过 |
| **M3（已完成：原生 gRPC/Connect + 治理与观测）** | 落地 **栈 4（原生 gRPC / gRPC-Web）**、**栈 5（原生 Connect RPC）**、`plugin/codec/proto`、`plugin/telemetry/otel`、`plugin/admin`、`plugin/governance`、`plugin/security`、`plugin/config/yaml` | ① **“一服务多协议单端口同暴露”** 端到端通过（单端口同时响应 Connect、gRPC、gRPC-Web、HTTP/REST、MCP Streamable HTTP）；② `test/interop/` 四向官方黑盒互通测试 100% 通过；③ 跨异构协议 2 跳 OTel Trace 不断链与 PII 100% 脱敏；④ `synctest` 验证重试/熔断/限流/超时全通过；⑤ `/introspect/*` 与 YAML 热更 `dynamic/static` 策略通过 |
| **M4（已完成：真实 MQ + 性能压测 + 工程化）** | 落地 `plugin/transport/{nats,kafka,ws}`、`plugin/naming/{k8s,etcd}`、`plugin/security/jwt`、统一 `plugin/` 根模块、DDD 工程化能力（`errmap`、`--layout=ddd`、`examples/ddd_order`）、压测/混沌套件与 GitHub Actions CI | ① 真实 Broker 上验证 CloudEvents `Delivery`（`Ack`/`Nack`/`DeadLetter`）与异步 Request-Reply 关联及停机零丢消息；② Connect WebSocket 流式（RFC 008）与官方对端互通；③ 建立标准性能基准与混沌回归基线；④ 全 17 模块 CI 门禁自动化通过 |

> **M4 之后演进记录**：运行时加固、零环境变量依赖、MQ 延迟结算与后台排空、纵深安全加固、操作动态注销、MCP `2025-11-25` 双向 `Elicitation` 与预计算哈希 API Key 等持续演进能力统一记录在 [ADR-0009 ~ ADR-0015](adr/README.md)。
