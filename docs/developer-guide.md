# Argos 开发者实战手册

本文档面向基于 Argos 进行业务开发或插件扩展的工程师与 AI Coding Agent，系统说明**心智模型、开发规范、协议装配、DDD 分层、治理安全挂载、配置管理、扩展编写及高频避坑事项**。

---

## 1. 核心心智模型

基于 Argos 开发时，只需理解 6 个正交概念：

1. **契约（`contract.Operation` / `OperationSpec`）**：统一描述 RPC/流/事件的方法名、交换模式（`Unary` / `OneWay` / `ServerStream` / `ClientStream` / `BidiStream`）、语义（`SideEffect`、`Idempotent`）、HTTP 路径绑定及请求/响应工厂函数。
2. **统一信封（`message.Envelope`）**：所有业务处理函数、拦截器、Server/Client/Peer 传递的标准消息单元，携带 `Service`、`Method`、`Pattern`、`Meta`、`Body`、`Raw`、`Delivery`（MQ `Ack`/`Nack`/`Extend`/`DeadLetter`）与 `Session`（只读会话状态）。`security.Identity` 严格放在 `context.Context` 中传递。
3. **协议组装（`protocol.Protocol`）**：由 `Match`（单端口嗅探识别）+ `Framer`（帧边界切分与大小限流）+ `EnvelopeCodec`（报文↔Envelope 转换）+ 可选 `Handshaker` / `ControlHandler` 自由组合而成。
4. **物理传输（`transport.ServerTransport` / `ClientTransport`）**：显式区分为流式字节通道 `ByteStream`（HTTP/TCP/TLS/Stdio）与有界报文通道 `PacketStream`（WS/NATS/Kafka/MemBus）。
5. **双向拦截链（`pipeline.FilterSpec`）与可选报文拦截（`transport.PacketFilter`）**：业务层拦截统一使用 `FilterSpec`（按 `Stage`、`Priority`、`Matcher` 编排并支持热更新）；仅需在解包前操作原始字节/帧头时挂载 `PacketFilter`。
6. **隔离容器（`*app.App`）**：所有运行期实例归属显式 `*app.App`（零包级全局单例），负责配置分层加载、插件 DAG 拓扑启停、Filter 自动装配与逆序优雅停机。

---

## 2. 快速起步：从 DSL 契约到运行服务

### 2.1 初始化脚手架

```bash
# 轻量扁平布局（默认，适合小型工具、MCP Tool Server、单一 RPC 服务）
go run ./cmd/argos init --dir ./myservice --name echo --layout=flat --json

# DDD + 六边形分层布局（适合复杂领域模型与多协议长期演进微服务）
go run ./cmd/argos init --dir ./myorders --name orders --layout=ddd --json
```

### 2.2 校验契约并生成强类型代码

```bash
# 1. 静态校验 .proto / JSON Schema（HTTP 绑定冲突、GET 幂等性等）
go run ./cmd/argos validate --input ./proto/echo.proto --json

# 2. 生成 Canonical IR、零反射 ParamBinder/Validator、Stub 与 MCP Tool Schema
# 若业务消息体已由 protoc-gen-go 生成，追加 --external-types 参数
go run ./cmd/argos gen --input ./proto/echo.proto --out ./gen/echov1 --pkg echov1 --json

# 3. CI 中校验生成代码无漂移（若有差异则退出码 3）
go run ./cmd/argos gen --input ./proto/echo.proto --out ./gen/echov1 --pkg echov1 --check --json
```

### 2.3 手写注册与客户端调用（最小闭环）

参考可运行示例：[examples/multiprotocol/main.go](../examples/multiprotocol/main.go)：

- **Unary / OneWay Handler**：优先使用零反射泛型 [`server.RegisterTypedUnary`](../core/server/server.go)；若处理 OneWay MQ 消息或动态 Body，使用 `srv.RegisterUnary(spec, handler)`，并可通过 `pipeline.CallInfoFromContext(ctx)` 获取当前实际接入的 `Protocol`、`Operation`、`Attempt`、`PeerAddr` 等上下文。
- **Streaming Handler**：使用 `srv.RegisterStream(spec, streamHandler)`，通过 `pipeline.Stream` 的 `Send` / `Recv` / `CloseSend` 处理 `ServerStream`、`ClientStream` 或 `BidiStream`。
- **动态注销**：运行期卸载工具或路由时，可调用 `srv.Unregister(service, method)` 或 `peer.Unhandle(service, method)`（自动裁剪空 HTTP 前缀树节点，在途请求不受影响）；若挂载了 MCP，可配合 `mcpProto.NotifyToolsListChanged(ctx)` 主动通知客户端刷新工具清单。
- **强类型 Client 调用**：使用 [`client.Call`](../core/client/client.go)；流式交互使用 `cli.OpenStream`（配合 `defer client.CloseStream(st)` 释放底层流资源）或 `cli.DoStream`。

---

## 3. 单端口多协议组装规范

一个 [`server.Server`](../core/server/server.go) 可以同时绑定多个传输监听器（例如 1 个 HTTP 监听器 + 1 个 TCP 监听器 + 1 个 MQ Broker），并在同一个 HTTP 端口上按优先级共存多种协议。

**关键装配规则：**

1. **协议匹配顺序**：`httpjson.NewProtocol()` 会匹配任意 HTTP Method，**必须放在 `server.WithProtocols(...)` 的最后一位**作为 REST/SSE 回落匹配器：
   ```go
   httpTr, err := httptransport.Listen("127.0.0.1:8080", httptransport.WithProtocols(true, true, true))
   mcpProto := mcp.NewStreamableHTTPProtocol(mcp.WithServerInfo("my-svc", "1.0.0"))

   srv := server.New(
       server.WithTransports(httpTr),
       server.WithProtocols(
           grpccodec.NewProtocol(),     // 或 protocodec.NewGRPCProtocol()（Protobuf 生态）
           connectcodec.NewProtocol(),  // 或 protocodec.NewConnectProtocol()（Protobuf 生态）
           mcpProto,                    // 匹配 /mcp
           httpjson.NewProtocol(),      // 必须放在最后！匹配 HTTP/REST + SSE
       ),
   )
   // 注册所有业务 Operation 后绑定 MCP 系统方法（initialize, tools/list, tools/call）
   mcpProto.BindServer(srv)
   ```
2. **Protobuf 服务的预设组装**：若请求/响应为 `protoc-gen-go` 生成的 `proto.Message`，请使用 [`plugin/codec/proto`](../plugin/codec/proto/proto.go) 提供的预设函数 `protocodec.NewGRPCProtocol()`、`protocodec.NewGRPCWebProtocol()` 与 `protocodec.NewConnectProtocol()`，自动激活 `proto` 二进制与严格遵循 Proto3 JSON 规范的 `protojson`。
3. **明文 HTTP/2（`h2c`）Client 配置**：原生 gRPC 客户端走非 TLS 端口时，须显式开启 `httptransport.NewClientTransport(httptransport.WithForceH2C(true))`。
4. **MCP Streamable HTTP 与双向 `Elicitation`**：需要动态工具列表或反向向客户端发起交互请求时，开启 `mcp.WithToolsListChanged(true)` 并通过 `mcpProto.NotifyToolsListChanged(ctx)` 通知刷新；在工具 Handler 中可通过 `mcpProto.SessionInfo(ctx)` 读取客户端 `clientInfo` / `capabilities`，并调用 `mcpProto.Elicit(ctx, req)` 或 `mcpProto.RequestClient(ctx, method, params)` 反向请求客户端输入或采样。未认证请求（`CodeUnauthenticated`）在 `POST`/`GET`/`DELETE /mcp` 统一映射为 HTTP `401`。

---

## 4. DDD + 六边形业务分层指南

Argos 本身在架构上已经践行端口与适配器分离，但针对业务工程，提供**扁平（`flat`）与 DDD（`ddd`）**双模式选择：

- **何时选 `flat`**：原型工具、轻网关、MCP 工具集或纯透传代理。
- **何时选 `ddd`**：存在复杂聚合不变量、多入站协议同时驱动同一用例、或需要隔离数据库/外部 MQ 的中大型服务。

### 4.1 推荐目录结构与依赖方向

```text
my-order-service/
├── api/proto/order/v1/order.proto              # 对外契约唯一事实来源
├── gen/order/v1/                               # argos gen 产物（DTO/Binder/Validator/Stub/MCP）
├── cmd/server/main.go                          # Composition Root：唯一装配 *app.App 的位置
└── internal/
    ├── domain/order/                           # 【纯领域层】仅允许 Go 标准库（及无传输依赖值对象）
    │   └── order.go                            # 聚合根、Domain Events、Repository 端口、哨兵错误
    ├── application/order/                      # 【应用层】CQRS CommandService / QueryService + 出站端口
    │   └── service.go
    ├── interfaces/                             # 【入站适配器 Driving Adapters】
    │   ├── rpc/handler.go                      # 绑定 gRPC/Connect/REST/MCP，并用 errmap 翻译领域错误
    │   └── subscriber/subscriber.go            # 消费 CloudEvents 并显式执行 req.Delivery.Ack/Nack
    └── infrastructure/                         # 【出站适配器 Driven Adapters】
        ├── persistence/                        # Repository 数据库实现
        └── publisher/                          # 基于 Argos Client + CloudEvents 的事件发布器
```

完整端到端黄金示例见：[examples/ddd_order/](../examples/ddd_order/main.go)。

### 4.2 用 `plugin/governance/errmap` 保持领域层零框架耦合

领域层无需 `import "github.com/argos-io/argos/core/errors"`，只需返回标准 Go 错误（如 `ErrOrderNotFound`）或自定义错误结构体；在入口层通过 [`errmap`](../plugin/governance/errmap/errmap.go) 集中翻译：

```go
mapper := errmap.New(
    errmap.Is(domain.ErrInvalidOrder, errors.CodeInvalidArgument,
        errmap.WithRemediation("Provide non-empty customer_id and item."),
    ),
    errmap.Is(domain.ErrOrderNotFound, errors.CodeNotFound),
    errmap.Is(domain.ErrOrderAlreadyCanceled, errors.CodeFailedPrecondition),
    errmap.As(func(ve domain.ValidationErr) *errors.Error {
        return errors.Newf(errors.CodeInvalidArgument, "%s: %s", ve.Field, ve.Reason)
    }),
).WithFallback(errors.CodeInternal, "internal order service error") // 未知底层错误自动脱敏兜底

// 挂载到 Server 或 *app.App：
application := app.New(
    app.WithFilters(mapper.Filters()...),
    app.WithServers(srv),
)
```

### 4.3 `argos doctor` 自动领域边界门禁

运行 `go run ./cmd/argos doctor --root <你的项目根目录> --json` 时，只要检测到 `internal/domain/` 目录，CLI 会自动执行 `ddd_domain_isolation` 检查：一旦发现领域代码反向导入 `internal/application`、`internal/interfaces`、`internal/infrastructure`、`plugin/*` 或 `core/{app,client,protocol,server,transport}`，直接返回退出码 `5` 并定位到具体违例文件。

---

## 5. Filter、PacketFilter 与治理安全挂载

### 5.1 业务级 `pipeline.FilterSpec` 与 `HookFilter`

需要编写审计、鉴权、参数校验、指标等通用逻辑时，优先使用 [`pipeline.HookFilter`](../core/pipeline/filter.go) 或 `pipeline.FuncInterceptor` 并组装成 `pipeline.FilterSpec`：

- **标准 `Priority` 波段（越小越靠外层）**：
  `PriorityRecovery (100)` < `PriorityTelemetry (200)` < `PriorityTimeout (300)` < `PriorityAuthN (400)` < `PriorityAuthZ (450)` < `PriorityRateLimit (500)` < `PriorityBreaker (520)` < `PriorityRetry (550)` < `PriorityValidate (600)` < `PriorityBusiness (700)` < `PriorityRedact (800)`。
- **精细化匹配（`pipeline.Matcher`）**：可按 `Services`、`Methods`、`ExcludeMethods`、`Protocols`、`Patterns`、`SideEffects`（如仅对 `destructive` 操作追加审计或审批）。
- **执行阶段（`pipeline.Stage`）**：`StageServer`、`StageClientLogical`、`StageClientAttempt`、`StagePeerInbound`、`StagePeerOutbound`。

### 5.2 低层 `transport.PacketFilter`

仅当你需要在 `EnvelopeCodec` 解码之前/编码之后直接审计、校验或统计原始报文字节时，通过 `server.WithPacketFilters` / `client.WithPacketFilters` / `app.WithPacketFilters` 挂载 `transport.FuncPacketFilter{Read, Write}`。未配置时开销为 0。

### 5.3 内置治理与安全组件

| 场景 | 推荐插件与核心做法 |
| :--- | :--- |
| 认证与主体传递 | `plugin/security/apikey`（Constant-time + 预计算 `KeySHA256` / `key_sha256` / `apikey.HashKey`，与明文 `key` 互斥，支持热轮转）或 `plugin/security/jwt`（静态公钥 / RFC 7517 JWKS 轮换 / `act.sub` 委托），自动向 `ctx` 注入 `*security.Identity` |
| 细粒度授权 & Agent 审批 | `plugin/security/rbac.NewAuthorizer`（默认 0 规则 Fail-Closed，开发期可显式 `WithAllowEmptyRules(true)`）+ `WithAgentApprovalHook`（`PrincipalAgent` 执行 `destructive` 操作需显式审批） |
| PII 脱敏 | `plugin/security/redact.NewRedactor(...)` 在结构化日志、OTel Span 与录制回放样本自动掩码为 `***REDACTED***` |
| 韧性治理 | Client Logical 层挂载 `timeout.ClientInterceptor`（自动收敛至 `min(callerDeadline, d)`）、`breaker.Interceptor`、`retry.ClientInterceptor`（仅对 `Idempotent` + `Retryable` 错误触发）、`hedging.ClientInterceptor` |
| OTel 全信号观测 | 挂载 `plugin/telemetry/otel.NewProvider(...)` + `otel.ServerInterceptor` / `otel.ClientInterceptor`，自动传播 W3C `traceparent` 与关联 `slog` 日志 |

---

## 6. 零配置优先、零环境变量依赖与 Admin 自省

Argos 遵循**无配置文件、无进程环境变量依赖即可生产启动**原则，且配置文件仅支持 **YAML**（[`plugin/config/yaml`](../plugin/config/yaml/yaml.go)，16 MiB 上限且仅允许单文档）。

1. **配置优先级（高覆盖低）**：
   `code_default`（默认值）< `file`（可选 `--config foo.yaml`）< `flag`（`--set key.path=val` 与注册别名）< `code_override`（Go 显式 `SetOverride`）。全仓框架与插件不读取 `ARGOS_*`、`HTTP_PROXY`、`OTEL_*`、`KUBERNETES_SERVICE_*` 等环境变量，需要代理或观测参数请通过显式 Option 传入。
2. **严格时长单位与字段变更边界（`static` vs `dynamic`）**：
   - 所有时长配置必须显式带单位（如 `"5s"`、`"250ms"`，仅 `0` 豁免），非零裸数字会直接返回 `CodeInvalidArgument`；
   - 运行期调用 `yamlconfig.ReloadFile(ctx, app, path)` 或 `app.Reload(...)` 时，若修改了标记 `MutabilityStatic`（如监听端口）的字段，框架会原子拒绝该次重载并返回错误；只有 `MutabilityDynamic` 字段（如限流阈值、Filter 列表、日志级别）允许热更新，且缓存的 `config.Decoder` 自动保持指向最新已提交配置的活视图。
3. **隔离且可鉴权的 Admin 端口（`plugin/admin`）**：
   建议始终为 [`admin.NewServer`](../plugin/admin/admin.go) 绑定回环地址（如 `127.0.0.1:9090`），若需跨主机访问则配置 `Options.Auth`（未配置 `Auth` 且监听非回环地址时会输出 `Warn` 告警；`/healthz` 与 `/readyz` 默认豁免 `Auth`）：
   - `GET /healthz`：存活探针
   - `GET /readyz`：就绪探针（停机摘流期间立即返回 `503`）
   - `GET /debug/pprof/*`：Go 运行时性能剖析
   - `GET /introspect/manifest`：返回已加载插件 DAG、生效协议、注册服务与路由、Filter 链与 Agent Tool Manifest
   - `GET /introspect/config`：返回生效配置全文与每字段来源（匹配 `Sensitive`、`IsSensitiveName`、`MarkSensitive` 或插件 `ConfigSchema` `writeOnly`/`x-sensitive` 的字段自动掩码）
   - `GET /introspect/governance`：返回熔断器状态与限流实时快照

---

## 7. 扩展开发规范（编写新插件或协议）

新增传输、编解码、治理或命名插件时，请遵守以下规范：

1. **零全局可变单例与零环境变量读取**：包级变量/函数仅允许提供无状态 `Descriptor()` 或构造器 `New(...)`，全部运行期状态（连接、缓存、计数器、后台 goroutine）必须封装在实例结构体内部，由 `*app.App` 托管生命周期；插件不得隐式调用 `os.Getenv` 或 `http.ProxyFromEnvironment`。
2. **依赖隔离选型**：
   - 纯 Go 标准库可实现的扩展，直接放进 `plugin/` 根模块对应能力目录（保持 `plugin/go.mod` 零第三方依赖）；
   - 需要第三方驱动/SDK 的扩展，放在 `plugin/<能力>/<名称>/` 下并创建独立嵌套 `go.mod`，同时将该路径加入根目录 `go.work` 与 `.github/workflows/ci.yml`。
3. **有界内存硬门禁**：所有自定义 `Framer` 与 `Compressor` 必须严格执行 `MaxRecvMsgSize`、`MaxSendMsgSize` 与 `MaxDecompressedSize`（默认 `4 MiB`），超限立即返回 `errors.CodeResourceExhausted`，禁止无界 `io.ReadAll`。
4. **生命周期接口按需实现**：在自定义实例上按需实现 `plugin.Starter`、`plugin.ReadyChecker`、`plugin.Reloader`、`plugin.Drainer`、`plugin.Stopper`、`plugin.Inspector`、`plugin.FilterProvider` 或 `plugin.FilterFactory`。
5. **接入 `argostest` 一致性测试套件**：
   - `ByteStream` 传输 → `argostest.VerifyByteTransport`
   - `PacketStream` 传输 → `argostest.VerifyPacketTransport`
   - 帧切分器 → `argostest.VerifyFramer`
   - 协议栈 → `argostest.VerifyCodec`
   - 序列化器 → `argostest.VerifySerializer`
   - 压缩器 → `argostest.VerifyCompressor`

---

## 8. 测试规范与高频避坑清单

1. **并发与时间确定性**：
   - 单元测试统一调用 `t.Parallel()` 并通过 `go test -race ./...`；
   - 涉及超时、退避重试、熔断恢复窗口、对冲延迟、优雅停机的并发测试，使用 Go 1.27 标准库 **`testing/synctest.Test`**，禁止依赖脆弱的 `time.Sleep`。
2. **高频避坑清单**：
   - **HTTP 协议协商顺序**：`httpjson.NewProtocol()` 一定要放 `server.WithProtocols` 的最后，否则会抢占 Connect/gRPC/MCP 流量。
   - **HTTP/REST 严格参数绑定**：`httpjson` 仅绑定契约 `HTTP.Params` 中显式声明的 query/header/cookie/path 字段（未声明 `HTTP.Params` 时仅绑定路由路径参数），如需从 query/header 注入请求字段请在契约中明确声明 `HTTP.Params`。
   - **Client `OpenStream` 资源释放**：手动调用 `cli.OpenStream(...)` 打开的流务必配合 `defer client.CloseStream(st)` 释放底层连接/传输资源（`cli.DoStream` 会自动回收）。
   - **线级错误卫生**：`core/server` 与 `core/peer` 默认通过 `errors.Sanitize` 隐藏 `CodeInternal`/`CodeUnknown`/`CodeDataLoss` 的内部错误详情；本地排查如需原样透出，可显式开启 `WithExposeInternalErrors(true)`。
   - **HTTP 流式防死锁与压缩控制**：自定义 HTTP Client 必须设置 `http.Transport{DisableCompression: true}`，让 Codec 层显式掌控 `Content-Encoding` / `Grpc-Encoding` 并在空 Body 时跳过解压；双向/Client 流式使用异步 `Do()` + `io.Pipe()`。
   - **非幂等操作保护与 Agent 安全默认**：除非 IR 明确声明 `Idempotent: true`（或调用方显式传 `client.WithIdempotent(true)`），`retry` / `hedging` 拦截器与 Connect GET 都会拒绝放行；同时未声明 `side_effect` 且非幂等的操作对 `PrincipalAgent` 保守视为潜在破坏性操作。
   - **MQ Request-Reply 回复路由与白名单**：服务端回包路由到 `mq.reply_to` 且须匹配 `WithAllowedReplyPrefixes` 白名单（Kafka 默认 `<Topic>.reply`，NATS 默认 `_INBOX.` 与 `<Subject>.reply`）；客户端发送请求必须写往目标主题 `mq.topic` / `subject`，不能在客户端误用 `mq.reply_to`（见 `plugin/transport/{nats,kafka}`）。
   - **多模块工作区通配符**：根目录无 `go.mod`，因此 `go test ./plugin/...` 必须指向实际在 `go.work` 中注册的具体模块路径或配合各模块目录运行。
   - **`httpjson` 回退路由限制**：未声明显式 `HTTPBinding` 时的 `/{service}/{method}` 回退仅接受 `POST` 且非空请求体须为 `application/json` 或 `+json`（否则返回 HTTP `415`）；非 `POST` 请求必须在契约中显式声明 `HTTPBinding`。
   - **MCP Streamable HTTP 请求头与跨域 Origin**：`POST /mcp` 须携带 `Content-Type: application/json`；若携带 `MCP-Protocol-Version` 头，须为 `2025-11-25`、`2025-06-18` 或 `2025-03-26`；非回环监听下的跨域浏览器请求须通过 `mcp.WithAllowedOrigins(...)` 显式放行（否则默认严格同源校验返回 `403`）。
   - **`apikey` 预哈希配置互斥**：生产环境优先使用 `key_sha256`（`apikey.HashKey` 生成）替代明文 `key`，且同一条目不得同时设置 `key` 与 `key_sha256`。

## 异步处理与消息结算

### 消息所有权与执行顺序

- Handler 借用请求数据，PacketFilter 借用 Packet。异步入队前构造独立业务命令，复制需要的切片、映射和会话属性。`Envelope.Clone()` 只独立复制 Meta、Raw；Body、Session、Delivery 仍共享。Handler 返回后不要使用原始 Stream、Session 或 Delivery。请求 Context 可能已取消；后台任务使用组件自己的、有界且随组件停止的 Context。
- 传输读取顺序不等于 Handler 启动、完成、响应或异步任务执行顺序。Server 默认并发；普通非复用 PacketStream 上 `server.WithMaxConcurrentRequestsPerConn(1)` 让已准入的 Unary/OneWay Handler 链按读取顺序串行执行，但会暂停读取。这不涵盖解码/路由错误、独立流、跨连接、Peer、Binary Mux 或异步工作。Mux 的 1 是物理连接限额，超限会拒绝请求，不是 FIFO。Peer 需要持续读取关联响应，不要用限额 1 实现依赖反向调用的有序协议。
- 严格业务顺序由业务用序列号、分区或单流串行读取保证。后台队列有界；需要等待业务执行结果时直接在 Handler 等待，通常不需要移交结算责任。

### 需要 Handler 先返回、Worker 再确认 MQ 消息时

默认情况下，OneWay Handler 返回成功意味着可以 Ack，**仅放入内存队列不代表可靠交付**。显式给 `server.New` 添加以下 Option，三个值必须为正，否则 Serve 返回 INVALID_ARGUMENT：

```go
server.WithDeferredDelivery(server.DeferredDeliveryOptions{
    MaxPending: 1024,               // 单个 Server 的预留和已激活总上限
    MaxWait: 30 * time.Second,      // 自预留起算，包含排队和 Filter 收尾
    SettleTimeout: 5 * time.Second, // 每次 Broker 调用的 Context 预算
})
```

强类型 OneWay Handler 中使用 `server.DeferDelivery(ctx)`。原始 Handler 也可对 `env.Delivery` 做 `message.DeferrableDelivery` 类型断言后调用 `DeferSettlement()`，二者共享同一份预留。下面的示例中，队列、业务处理和 Worker 都由应用提供：

```go
type job struct {
    orderID string
    delivery message.DeferredDelivery
}

func enqueue(ctx context.Context, jobs chan<- job, id string) error {
    d, err := server.DeferDelivery(ctx)
    if err != nil { return err }
    select {
    case jobs <- job{id, d}:
        return nil
    default:
        return errors.New(errors.CodeResourceExhausted, "queue full").WithRetryable(true)
    }
}

func process(ctx context.Context, j job, apply func(context.Context, string) error) error {
    d := j.delivery
    if err := d.WaitReady(ctx); err != nil { return err }
    if err := apply(ctx, j.orderID); err != nil {
        if errors.IsRetryable(err) {
            return d.Nack(ctx, message.NackOptions{Requeue: true, Reason: err})
        }
        return d.DeadLetter(ctx, err)
    }
    return d.Ack(ctx)
}
```

1. **先预留，再激活**：不要在 Handler 内等待 WaitReady 或等待 Worker 完成。必须等整个 Filter 链成功退出后 Worker 才能开始副作用。Handler/Filter 出错或 Panic 会撤销尚有效的预留并执行常规错误结算。超过 MaxPending 返回可重试的 RESOURCE_EXHAUSTED；未启用或无相应能力返回 UNIMPLEMENTED。
2. **结算与重试**：`Done()` 关闭不代表成功。处理期间监听 Done 及时停止工作；失败时在有效期内只重试同一种结算操作，不要因为提交结果不明而切换 Ack/Nack/DLQ 或重复执行业务。一次成功后同类终结操作幂等，冲突操作拒绝。SettleTimeout 通过 Context 传递，无法强制中断不支持取消的底层调用。
3. **超时与撤销**：MaxWait 到期、分区撤销或强制停机不触发自动 Ack、主动重发或 DLQ。已发出的 Broker 操作无法撤销。Kafka 未确认的消息可能阻塞分区水位线直至重新分配；JetStream 可能在 AckWait 到期重投。业务按需在 AckWait 前调用 Extend（JetStream InProgress，不按参数秒数延长）；不会自动续期，也不会延长 MaxWait。业务仍需幂等。
4. **停机**：预留成功后，Handler 返回会释放连接并发名额，但 Server 仍会等待结算，保持 PacketStream 和消费资源可用。Worker 必须持续消费，不能等到插件 Drain 才开始 Flush，否则 Server 会等到排空超时。普通异步任务可通过 [plugin.Drainer](plugin-and-config.md#22-优雅停机状态机reverse-order-graceful-shutdown) 排空。
