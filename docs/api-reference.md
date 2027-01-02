# Argos 核心接口与全模块插件速查手册

本文档索引当前仓库真实导出的 `core/` 内核接口（Level 0 → Level 5）、`plugin/` 根模块与嵌套扩展子模块、以及 `testing/argostest` 测试基础设施，供人类开发与 AI Coding Agent 快速检索准确导入路径与函数签名。

> 依赖检查：所有运行时路径已统一为 `github.com/argos-io/argos/plugin/...`（`plugin/go.mod` 保持 0 第三方依赖）。

---

## 1. Core 内核接口（`github.com/argos-io/argos/core/*`，0 第三方依赖）

### Level 0（纯抽象与值对象）

| 包路径 | 核心类型 / 接口 | 主要导出函数与常量 |
| :--- | :--- | :--- |
| `core/errors` | `Code`、`Domain`、`Detail`、`Error` | `CodeOK` ~ `CodeUnauthenticated`（16 个规范码对齐 gRPC/Connect）、`DomainFramework`、`DomainProtocol`、`DomainBusiness`、`New`、`Newf`、`Wrap`、`From`、`CodeOf`、`IsRetryable`、`ParseCode`、`PublicMessage`、`IsOpaque`、`Sanitize` |
| `core/message` | `Pattern`、`Metadata`、`SessionView`、`Delivery`、`DrainReleaser`、`DeferredDeliverySource`、`DeferrableDelivery`、`DeferredDelivery`、`NackOptions`、`Envelope` | `PatternUnary` / `PatternOneWay` / `PatternServerStream` / `PatternClientStream` / `PatternBidiStream`、`EnsureMetadata` |
| `core/contract` | `ParamSource`、`SideEffect`、`Pattern`、`ParamBinding`、`HTTPBinding`、`MQBinding`、`ToolAnnotations`、`Operation`、`Service`、`Document`、`OperationSpec`、`OperationLookup`、`Registry` | `ParamPath`/`ParamQuery`/`ParamHeader`/`ParamCookie`/`ParamBody`、`SideEffectReadOnly`/`Mutating`/`Destructive`、`NewRegistry`、`(*Registry).Unregister`、`(*Operation).IsPotentiallyDestructiveForAgent` |
| `core/security` | `PrincipalType`、`Identity`、`Action`（含 `Idempotent`）、`Authenticator`、`Authorizer`、`Redactor` | `PrincipalAnonymous` / `PrincipalHuman` / `PrincipalService` / `PrincipalAgent`、`WithIdentity`、`IdentityFromContext`、`WithPeerCert`、`PeerCertFromContext` |

### Level 1（配置、可观测与命名抽象）

| 包路径 | 核心类型 / 接口 | 主要导出函数与常量 |
| :--- | :--- | :--- |
| `core/config` | `SourceKind`、`Mutability`、`FieldMeta`、`Entry`、`Decoder`（`Duration` 返回 `(time.Duration, error)`）、`Parser`、`Store` | `SourceDefault` / `SourceFile` / `SourceFlag` / `SourceOverride`（零环境变量层）、`MutabilityStatic` / `MutabilityDynamic`、`MaxConfigFileSize`、`NewStore`、`NewMapDecoder`、`NewMapDecoderChecked`（拒绝重复路径）、`ParseDuration`、`IsSensitiveName`、`(*Store).MarkSensitive`、`MaxListIndex` |
| `core/telemetry` | `SpanKind`、`Attr`、`SpanContext`、`Span`、`Tracer`、`Meter`、`ContextMeter`、`Propagator`、`Provider` | `WithSpanContext`、`SpanContextFromContext`、`RecordCounter`、`RecordHistogram`、`RecordUpDown`、`WrapSlogHandler`、`NoopProvider` |
| `core/naming` | `Endpoint`、`Event`、`Feedback`、`Registry`、`Router`、`LoadBalancer`、`Selector` | `(*Selector).Select`（惰性 `Watch` 内存快照缓存 + `Resolve` 回退） / `(*Selector).Report` / `(*Selector).Close` |

### Level 2（传输、编解码与对称管道）

| 包路径 | 核心类型 / 接口 | 主要导出函数与常量 |
| :--- | :--- | :--- |
| `core/transport` | `StreamHead`、`Packet`、`ByteStream`、`PacketStream`、`Framer`、`ByteStreamFramer`、`EarlyResponseObserver`、`Target`、`ServerTransport`、`AcceptStopper`、`MultiplexedServer`、`ClientTransport`、`PacketDirection`、`PacketInfo`、`PacketHandler`、`PacketFilter`、`FuncPacketFilter`、`PacketMatcher`、`PacketFilterSpec`、`PacketFilterChain` | `DefaultMaxRecvMsgSize` / `DefaultMaxSendMsgSize` / `DefaultMaxDecompressedSize`、`WithStreamHead`、`StreamHeadFromContext`、`HasEarlyResponse`、`Frame`（流级惰性 `*bufio.Reader` 封装）、`LimitRecv`、`LimitSend`、`PeekByteStream`、`PacketDirectionInbound`/`Outbound`、`SortPacketFilterSpecs`、`NewPacketFilterChain`（`Replace` 按 `Priority` 升序稳定排序） |
| `core/codec` | `Serializer`、`Compressor`、`ParamBinder`、`Registry`、`EnvelopeCodec`、`ResolvedHead`、`IdentityCompressor`、`RawSerializer`<br>可选流扩展：`StreamHeadResolver`、`StreamFinalizer`、`StreamEOFHandler`、`StreamHeadPreparer` | `NewRegistry`、`WithResolvedHead`、`ResolvedHeadFromContext`、`WithRequestMeta`、`RequestMetaFromContext` |
| `core/pipeline` | `Handler`、`Middleware`、`Stream`、`StreamHandler`、`StreamMiddleware`、`Interceptor`、`FuncInterceptor`<br>编排扩展：`Stage`、`CallInfo`、`Matcher`、`FilterSpec`、`FilterChain`、`HookFilter` | `StageServer`、`StageClientLogical`、`StageClientAttempt`、`StagePeerInbound`、`StagePeerOutbound`、`PriorityRecovery`..`PriorityRedact`、`WithStreamContext`、`WithCallInfo`、`CallInfoFromContext`、`Chain`、`ChainStream`、`NewFilterChain` |

### Level 3（协议组装原语）

| 包路径 | 核心类型 / 接口 | 主要导出函数与常量 |
| :--- | :--- | :--- |
| `core/protocol` | `Handshaker`、`ControlHandler`、`Protocol`、`HeadFramerProvider`、`SessionCloser`、`RequestScopeHook`、`Stack`、`Negotiator`、`Correlator[K]`、`FIFOCorrelator`、`FIFOPending`（含 `Abort`）、`SimpleSession` | `NewNegotiator`、`NewCorrelator`、`NewFIFOCorrelator` |
| `core/protocol/envelope5` | `Framer` | `FlagCompressed (0x01)`、`FlagEndStream (0x02)`、`FlagGRPCWebTrailer (0x80)` |
| `core/protocol/binmeta` | `-bin` Base64 头工具 | `IsBinaryKey`、`EncodeValue`、`DecodeValue` |

### Level 4（运行期端点）

| 包路径 | 核心类型 / 接口 | 主要导出函数 |
| :--- | :--- | :--- |
| `core/server` | `Option`、`DeferredDeliveryOptions`、`Server`（支持 `OneWay` 与解码异常对未决 `message.Delivery` 的自动 `Ack`/`Nack`/`DeadLetter` 结算） | `New`、`RegisterTypedUnary[Req, Resp]`、`(*Server).RegisterUnary`、`(*Server).RegisterStream`、`(*Server).Unregister`、`(*Server).Drain`、`WithContracts`、`WithTransports`、`WithProtocols`、`WithInterceptors`、`WithFilters`、`WithFilterChain`、`WithPacketFilters`、`WithPacketFilterChain`、`WithHandshakeTimeout`、`WithDeferredDelivery`、`DeferDelivery(ctx)`、`WithMaxConcurrentRequestsPerConn`、`WithExposeInternalErrors`、`WithLogger`、`WithTelemetry` |
| `core/client` | `Option`、`Client`、`CallOption` | `New`、`Call[Req, Resp]`、`(*Client).Close`、`WithStreamSpec`、`CloseStream`、`WithTarget`、`WithTransport`、`WithProtocol`、`WithSelector`、`WithContracts`、`WithLogicalInterceptors`、`WithAttemptInterceptors`、`WithLogicalFilters`、`WithAttemptFilters`、`WithLogicalFilterChain`、`WithAttemptFilterChain`、`WithPacketFilters`、`WithPacketFilterChain`、`WithTelemetry`、`WithMeta`、`WithIdempotent`、`WithPattern`、`ContextWithIdempotent`、`IdempotentFromContext` |
| `core/peer` | `Role`、`Classifier`、`Option`、`Peer` | `New`、`(*Peer).Unhandle`、`DefaultMaxConcurrentRequestsPerConn`、`WithRole`、`WithContracts`、`WithInboundInterceptors`、`WithOutboundInterceptors`、`WithInboundFilters`、`WithOutboundFilters`、`WithInboundFilterChain`、`WithOutboundFilterChain`、`WithPacketFilters`、`WithPacketFilterChain`、`WithMaxConcurrentRequestsPerConn`、`WithClassifier`、`WithLogger`、`WithExposeInternalErrors` |

### Level 5（静态插件与容器）

| 包路径 | 核心类型 / 接口 | 主要导出函数与常量 |
| :--- | :--- | :--- |
| `core/plugin` | `Kind`、`Ref`、`Instance`、`Resolver`、`Factory`、`Descriptor`、`Catalog`<br>生命周期/扩展：`Starter`、`ReadyChecker`、`Reloader`、`Drainer`、`Stopper`、`Inspector`、`FilterProvider`、`FilterFactory`、`PacketFilterProvider`、`PacketFilterFactory` | `KindTransport`/`Framer`/`Codec`/`Serializer`/`Compressor`/`Interceptor`/`Filter`/`Registry`/`Router`/`LoadBalancer`/`ConfigSource`/`Telemetry`/`Security`/`Admin`、`NewCatalog`、`TopoSort` |
| `core/app` | `Option`、`ReadyStatus`、`Manifest`、`PluginManifest`、`App` | `New`、`FromConfig`、`WithName`、`WithVersion`、`WithConfig`、`WithCatalog`、`WithPluginDescriptors`（仅注册不隐式切白名单）、`WithEnabledPlugins`（白名单过滤并自动拉起传递 `DependsOn` 依赖）、`WithPluginInstance`（预绑定实例与 `WithEnabledPlugins` 正交叠加）、`WithServers`、`WithClient`（借用）、`WithManagedClient`（接管资源）、`RegisterDescriptorFields`、`WithPeers`、`WithFilters`、`WithPacketFilters`、`WithTelemetry`、`WithDeregisterHook`、`WithDrainTimings` |

---

## 2. 内置零依赖插件（根模块 `github.com/argos-io/argos/plugin`）

> 根模块 `plugin/go.mod` 仅依赖 `core` 与 `testing/argostest`，**0 第三方依赖**。

| 能力域 | Import 路径 | 核心导出 |
| :--- | :--- | :--- |
| **Transport** | `plugin/transport/http` | `Listen`、`NewClientTransport`、`Descriptor()`、`WithProtocols(http1, http2, h2c)`、`WithTLS`、`WithReadHeaderTimeout`、`WithIdleTimeout`、`WithMaxHeaderBytes`、`WithClientTLS`、`WithForceH2C` |
| | `plugin/transport/tcp` | `Listen(network, addr)`、`NewClientTransport(defaultNetwork)`、`Descriptor()`（支持 TCP 与 UDS） |
| | `plugin/transport/stdio` | `NewServer(r, w)`、`NewClient(r, w)`（共享 `*bufio.Reader` 保障帧间不丢字节） |
| **Codec** | `plugin/codec/grpc` | `NewProtocol(opts...)`（原生支持 gRPC + gRPC-Web；`WithRegistry`、`WithWebMode`、`WithCodecName`、`WithCompressor`、`WithForceH2C`） |
| | `plugin/codec/connect` | `NewProtocol(opts...)`（Connect Unary POST/GET + Connect Streaming） |
| | `plugin/codec/httpjson` | `NewProtocol(opts...)`（严格声明式 `HTTP.Params` + `ParamBinder` + `WithClientSSE()`） |
| | `plugin/codec/mcp` | `MCPProtocolVersion`（默认 `2025-11-25`）、`MCPProtocolVersion20250326`/`20250618`/`20251125`、`HeaderMCPProtocolVersion`、`NewStdioProtocol`、`NewStreamableHTTPProtocol`、`BindServer`、`PeerClassifier`、`(*Protocol).SessionInfo` / `SessionInfoByID`、`(*Protocol).RequestClient`、`(*Protocol).Elicit`、`(*Protocol).NotifyElicitationComplete`、`URLElicitationRequiredError`（`-32042`）、`(*Protocol).NotifyToolsListChanged`、`(*Protocol).NotifySession`、`(*Protocol).BroadcastNotification`（HTTP SSE + Stdio）、`WithServerInfo`、`WithToolLookup`、`WithToolsListChanged`、`WithClientInfo`、`WithClientCapabilities`、`WithMaxPendingServerRequests`、`WithSessionIdleTTL`、`WithMaxSessions`、`WithAllowedOrigins`、`WithRequireSession`、`ClientInfo`、`ClientCapabilities`、`ElicitationCapability`、`SessionInfo`、`ElicitationMode`、`ElicitationAction`、`ElicitationRequest`、`ElicitationResult` |
| | `plugin/codec/binary` | `NewProtocol(opts...)`、`WithMuxClient`、`NewMuxClientTransport`、`WrapMuxServerTransport`（单连接多路复用 Unary + `ServerStream`/`ClientStream`/`BidiStream`） |
| | `plugin/codec/cloudevents` | `NewProtocol(source, reg)`、`NewRequestReplyClient` |
| | `plugin/codec/json` / `gzip` | `jsoncodec.Serializer{}` / `gzipcodec.Compressor{}`（含 `MaxDecompressedSize` 防护） |
| **Framer** | `plugin/framer/{lengthprefixed,ndjson,sse,wholebody}` | 各协议帧切分器（统一强制执行 `MaxRecvMsgSize` / `MaxSendMsgSize`；`ndjson`/`sse` 内置 `io.ByteReader` 快路径） |
| **Governance** | `plugin/governance/recovery` | `New(logger)`、`Descriptor()` |
| | `plugin/governance/timeout` | `ClientInterceptor(defaultTimeout)`（收敛至 `min(callerDeadline, d)`，覆盖 Unary 与 Stream）、`ServerInterceptor(defaultTimeout, maxTimeout)`、`Descriptor()` |
| | `plugin/governance/retry` | `ClientInterceptor(Policy{..., PerAttemptTimeout, MaxRetryAfter})`、`DefaultMaxRetryAfter`、`Descriptor()` |
| | `plugin/governance/hedging` | `ClientInterceptor(Policy{...})`、`Descriptor()` |
| | `plugin/governance/breaker` | `New(Policy{..., Buckets, MaxKeys, IdleTTL})`、`Descriptor()`、`(*Breaker).Interceptor()`、`(*Breaker).StateOf` |
| | `plugin/governance/ratelimit` | `New(Policy{..., KeyFunc, MaxKeys, IdleTTL})`、`Descriptor()`、`(*Limiter).AllowKey`、`(*Limiter).UpdatePolicy`、`(*Limiter).Reload` |
| | `plugin/governance/errmap` | `Is`、`As[T]`、`Func`、`GenericMessage`、`New(rules...)`、`(*Mapper).WithFallback`、`Map`、`Interceptor`、`Filters` |
| **Naming** | `plugin/naming/static` | `NewRegistry`、`(*Registry).Set`、`RoundRobin{}`、`NewP2CEWMA()`、`NewMetadataRouter(rules...)`、`NewConsistentHash(metaKey, replicas)`（内置原子排序虚拟节点环缓存） |
| | `plugin/naming/dns` | `NewRegistry(opts...)` |
| **Security** | `plugin/security/apikey` | `NewAuthenticator(opts...)`、`HashKey`、`KeyEntry`（`Key` / `KeySHA256` 互斥，配置 `key_sha256` 支持 `sha256:` 前缀）、`WithTrustedDelegationHeader`、`ServerInterceptor(auth)`、`Descriptor()` |
| | `plugin/security/mtls` | `NewReloader(cert, cas)` |
| | `plugin/security/rbac` | `NewAuthorizer(opts...)`（默认 0 规则 Fail-Closed）、`WithRules`、`WithAllowEmptyRules`、`WithAgentApprovalHook`、`WithLogger`、`ServerInterceptor`、`Descriptor()` |
| | `plugin/security/redact` | `Mask`、`NewRedactor(extraFields...)` |
| **Admin** | `plugin/admin` | `NewServer(Options{ListenAddr, App, GovernanceProviders, EnablePprof, Auth, Logger})` |

---

## 3. 按依赖隔离的嵌套扩展子模块

| 模块目录 & Import 前缀 | 外部依赖约束 | 核心导出 |
| :--- | :--- | :--- |
| `plugin/codec/proto` | 仅 `google.golang.org/protobuf` | `Serializer{}`、`JSONSerializer{}`、`NewRegistry()`、`NewGRPCProtocol`、`NewGRPCWebProtocol`、`NewConnectProtocol`、Detail/Any 编解码助手 |
| `plugin/config/yaml` | 仅 `gopkg.in/yaml.v3` | `MaxConfigSize`、`Parser{}`（`config.Parser`，16 MiB 上限 + 单文档校验）、`ReloadFile(ctx, target, path)` |
| `plugin/telemetry/otel` | OpenTelemetry SDK (`v1.48.0`) | `NewProvider(Options{..., Sampler, SpanLimits, Logger})`、`WithRequestBodyLogging`、`ServerInterceptor(tp, redactor, opts...)`、`ClientInterceptor(tp, redactor)`（实现 `ContextMeter` / `TraceBasedFilter` Exemplar 绑定、未匹配路由 `_unmatched` 基数保护、零 `OTEL_*` 环境变量隐式读取） |
| `plugin/transport/ws` | `github.com/coder/websocket` | `Listen`、`WithAllowedOrigins`、`NewClientTransport`、`Descriptor()`、`NewConnectProtocol`（RFC 008 `connectrpc.1+proto`/`+json`） |
| `plugin/transport/nats` | `nats.go`（内嵌 Broker 测试在 `test/interop/nats`） | `NewServerTransport`、`NewClientTransport`、`WithMaxRedeliveries`、`WithAllowedReplyPrefixes`、`WithStreamUpdate`、`WithLogger`、`Descriptor()`（Core NATS + JetStream `Delivery` / `DrainReleaser`） |
| `plugin/transport/kafka` | `franz-go`（内嵌 Broker 测试在 `test/interop/kafka`） | `NewServerTransport`、`NewClientTransport`、`DefaultMaxPendingPerPartition`、`WithMaxPendingPerPartition`、`WithMaxRedeliveries`、`WithAllowedReplyPrefixes`、`WithLogger`、`Descriptor()`（Consumer Group 连续水位线提交与有界反压 `Delivery` / `DrainReleaser`） |
| `plugin/naming/k8s` | **0 第三方依赖（仅标准库）** | `New(opts...)`、`NewInCluster(opts...)`、`DefaultInClusterAPIServer`、`WithProxy`、`Descriptor()`（K8s `EndpointSlice` List + Watch，零环境变量读取） |
| `plugin/naming/etcd` | **0 第三方依赖（仅标准库）** | `New(opts...)`、`WithProxy`、`Descriptor()`（etcd v3 HTTP/JSON KV/Lease/Watch，零环境变量读取） |
| `plugin/security/jwt` | 仅 `github.com/golang-jwt/jwt/v5` | `NewAuthenticator`、`NewFromConfig`、`WithJWKSRefreshCooldown`、`WithJWKSFailureBackoff`、`ServerInterceptor`、`Descriptor()`、`(*Authenticator).RefreshJWKS`、`(*Authenticator).Filters` |

---

## 4. 测试基础设施（`github.com/argos-io/argos/testing/argostest`，0 第三方依赖）

| 能力类别 | 核心导出 | 用途说明 |
| :--- | :--- | :--- |
| 内存传输 | `NewMemPipeTransport(WithPipeLatency(d))` | 纯内存双向 `ByteStream`（实现 `transport.AcceptStopper` / `StopAccept` 支持无损 `Drain` 验证），兼容 `t.Parallel()` 与 `testing/synctest` |
| 内存 Broker | `NewMemBusBroker()` | 支持 Pub/Sub、Consumer Group、`Ack`/`Nack(Requeue,DelayMS)`/`Extend`/`DeadLetter` 与 `WaitSubscriber` |
| 故障注入 | `NewFaultInterceptor(rules ...FaultRule)` | 按 Service/Method 注入固定延迟、可重试错误或 `FailFirst` 次数故障 |
| 录制回放 | `NewRecordInterceptor(out, redactor, sensitiveByMethod)`、`LoadRecordings(r)`、`ReplayHandler(entries)` | 自动执行 PII 脱敏的 NDJSON 流量录制与离线确定性回放 |
| 一致性套件 | `VerifyByteTransport`、`VerifyPacketTransport`、`VerifyDeferredDelivery`、`VerifyFramer`、`VerifyCodec`、`VerifySerializer`、`VerifyCompressor` | 任何传输/帧/协议/序列化/压缩插件的自动化验收测试矩阵 |
