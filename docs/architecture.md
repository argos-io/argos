# Argos 总体架构与核心接口设计

本文档定义 Argos（v2.2）的总体分层架构、内核包依赖拓扑（`core/` 无环 DAG）、核心 Go 接口规范、请求/流全链路执行模型，以及按依赖边界划分的多模块 Monorepo 结构。

---

## 1. 总体四层架构

Argos 将通用消息与协议处理拆解为 **4 个正交层** 与 **1 个运行时容器（`app.App`）**，通过标准接口把协议差异隔离在 L1–L2，使 L3–L4 的业务逻辑、治理策略、可观测性与 Agent 工具暴露完全复用：

```mermaid
flowchart TB
    subgraph L4["L4 · Contract 契约层 (DSL -> Canonical IR)"]
        IR["contract.Document (Operation / Pattern / Schema / Binding / ToolHints / Errors)"]
    end

    subgraph L3["L3 · 对称消息处理内核 (Client / Server / Peer 统一)"]
        API["强类型泛型入口 [Req, Resp] + 动态调用 InvokeDynamic"]
        PIPE["对称拦截器 (Logical Call / Per-Attempt / Server Stream)"]
        ENV["Envelope + Delivery + 16 规范 Error & Detail"]
        API --> PIPE --> ENV
    end

    subgraph L2["L2 · 可组合协议层 (按需挂载, 简单协议零开销)"]
        NEG["protocol.Negotiator (单端口多协议识别)"]
        CODEC["Codec Pipeline (EnvelopeCodec + ParamBinder + Serializer + Compressor)"]
        SESS["Optional Session (Handshaker / ControlHandler / ID·FIFO Correlator / Peer)"]
        NEG --> CODEC <--> SESS
    end

    subgraph L1["L1 · 两级显式传输原语 (ByteStream & PacketStream)"]
        BS["ByteStream (TCP / TLS / UDS / Stdio / MemPipe / HTTP1·H2·h2c·H3)"]
        FR["protocol.Framer + transport.Frame 适配器"]
        PS["PacketStream (WebSocket / UDP / Kafka / NATS / RabbitMQ / MemBus)"]
        BS --> FR --> PS
    end

    L4 -. "编译期生成 Stub·ParamBinder·Validator·ToolManifest" .-> L3
    L4 -. "运行期 OperationLookup & Binding 规则" .-> L2
    L3 <--> L2
    L2 <--> PS
    L2 <--> BS
```

### 1.1 运行时容器与工程全景图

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

### 1.2 核心设计原则

1. **协议无关、正交可组合**：两级显式流模型（`ByteStream` 与 `PacketStream`）+ 协议自持 `Framer` + `Session`/`Correlator`/`Negotiator`，支撑任意 RPC、流式通信、双向对等 `Peer` 与 MQ `Delivery`（`Ack`/`Nack`/`Extend`/`DeadLetter`）。
2. **原生组装 gRPC 与 Connect RPC**：基于 Go 1.27 `net/http`（HTTP/1.1 + HTTP/2 + `h2c` + 全双工流 + Trailers）原生组装；所有运行时与插件模块**严禁引入** `google.golang.org/grpc` 与 `connectrpc.com/connect`（仅 `test/interop/` 引入做官方四向黑盒互通测试）。
3. **纯编译期静态插件 + 零运行时全局单例**：包级仅保留无状态 `plugin.Descriptor`；运行时组件全部归属独立 `*app.App` 容器，支持拓扑启停、逆序优雅排空与同进程任意并发隔离（`t.Parallel()`）。
4. **轻量标准库内核 + 按能力域分仓**：`core/`、`plugin/` 根模块、`testing/argostest/` **0 第三方依赖**；重依赖组件（Protobuf/`protojson`、YAML、OTel、WS、NATS、Kafka、JWT）通过嵌套子 `go.mod` 隔离，统一由 `go.work` 编排。
5. **零配置文件一等公民与零环境变量依赖**：任何服务均无需配置文件或环境变量即可运行；优先级固定为 `默认值 < 可选 YAML (--config) < CLI (--set/flags) < Go Override`。

---

## 2. `core/` 内核无环包依赖（Acyclic Import DAG）

`core/` 保持 **0 个第三方依赖（100% Go 标准库）**。为防止大型框架常见的循环依赖与接口污染，`core/` 内部严格划分 **Level 0 → Level 5** 六个单向层级，**仅允许高层包依赖低层包，严禁同层互导或反向依赖**：

```mermaid
flowchart TD
    L0["Level 0 叶子包: errors / message / contract / security"]
    L1["Level 1 基础支撑: config / telemetry / naming"]
    L2["Level 2 载体与管道: transport / codec / pipeline"]
    L3["Level 3 协议组装引擎: protocol (Negotiator · Correlator · Session · envelope5 · binmeta)"]
    L4["Level 4 端点抽象: peer / server / client"]
    L5["Level 5 容器与装配: plugin / app"]

    L0 --> L1
    L0 --> L2
    L1 --> L2
    L2 --> L3
    L3 --> L4
    L1 --> L4
    L4 --> L5
    L1 --> L5
```

| 层级 | 包路径 | 核心职责 | 允许依赖的包 |
| :- | :--- | :--- | :--- |
| **L0** | `core/errors` | 16 个规范错误码（对齐 gRPC/Connect）、`Domain`、`Detail{Type, Value, Debug}` | 仅 Go 标准库 |
| **L0** | `core/message` | `Pattern`、`Metadata`、`Envelope`、`Delivery`、`DrainReleaser`、`SessionView`（只读视图） | 仅 Go 标准库 |
| **L0** | `core/contract` | `Document`、`Service`、`Operation`、`Binding`、`OperationLookup`、`OperationSpec`（基数树 HTTP 路由匹配、动态 `Registry.Unregister` 与前缀树裁剪） | 仅 Go 标准库 |
| **L0** | `core/security` | `Identity`（`Human`/`Service`/`Agent`）与 `Context` 存取辅助（含 `WithPeerCert`/`PeerCertFromContext`）、RBAC/Redact 接口 | 仅 Go 标准库 |
| **L1** | `core/config` | 强类型配置 Struct 绑定、Schema 元数据、CLI Flag (`--set`) 覆盖（零环境变量层）、严格 `Duration` 单位解析、敏感路径掩码与 `Source` 溯源 | L0 |
| **L1** | `core/telemetry` | 极简可观测钩子、`Meter` 与可选 `ContextMeter`（`Record*` 辅助）及 `log/slog` 原生注入接口（不绑定任何具体观测 SDK） | L0 |
| **L1** | `core/naming` | `Endpoint`、`Registry`、`Router`、`LoadBalancer`、`Selector` 接口 | L0 |
| **L2** | `core/transport` | `ByteStream`、`PacketStream`、`StreamHead`、`Packet`、`Framer`/`ByteStreamFramer`、`EarlyResponseObserver`、`Frame()`、`LimitRecv()` 与 `LimitSend()` 适配器、可选低层 `PacketFilter`/`PacketFilterChain`、`ServerTransport`、`ClientTransport` | L0 (`errors`, `message`) |
| **L2** | `core/codec` | `Serializer`、`Compressor`、`ParamBinder`、`EnvelopeCodec`、`Registry`（含大小上限保护） | L0 (`errors`, `message`, `contract`), L2 (`transport`) |
| **L2** | `core/pipeline` | `Handler`、`Stream`、`Interceptor`、`CallInfo`、`Matcher`、`FilterSpec`、`FilterChain`、`HookFilter`、`WithStreamContext` | L0 (`errors`, `message`, `contract`), L1 (`naming`) |
| **L3** | `core/protocol` | `Stack`、`Protocol`、`Negotiator`、`Correlator`、`Handshaker`、`ControlHandler`、`SessionCloser`、`RequestScopeHook`、`envelope5`、`binmeta` | L0–L2 |
| **L4** | `core/peer` | 对称双向端点抽象（同时支持发起调用 `Invoke`/单向通知与注册 `Handle`/`Unhandle` 响应反向请求，集成 `SessionCloser`/`RequestScopeHook`，内置单连接并发上限、panic 兜底与错误卫生 `errors.Sanitize`） | L0–L3 |
| **L4** | `core/server` | `Server`、方法路由注册与动态 `Unregister`、`OperationLookup` 实现、多协议绑定、集成 `SessionCloser`/`RequestScopeHook`、握手超时/单连接并发上限、错误卫生与 Graceful Drain（超时强关活跃流） | L0–L3, `core/peer` |
| **L4** | `core/client` | `Client`、外层 Logical Call 与内层 Per-Attempt 管道分离（含 `OpenStream`/`DoStream`/`CloseStream`）、强类型泛型 `Call` 与 `InvokeDynamic` | L0–L3 |
| **L5** | `core/plugin` | `Kind`（含 `KindFilter`）、`Ref`、`Descriptor`、`Factory`、`Catalog`、生命周期接口及 `FilterProvider`/`FilterFactory`/`PacketFilter*` | L0–L4 |
| **L5** | `core/app` | `*app.App` 运行时隔离容器、插件 DAG 拓扑排序启动（自动拉起传递 `DependsOn`）、`ConfigSchema` 敏感字段自动注册、Filter/PacketFilter 动态编排与热更、`WithManagedClient` 资源接管、多 `Server` 并发 `Drain` 与逆序优雅停机、Admin/自省绑定 | L0–L5 (`plugin`) |

> **关键设计约束**：`security.Identity` 严格通过 `context.Context` 传递，**不写入 `message.Envelope`**；连接级只读状态通过 `core/message.SessionView` 接口挂接，避免 L0 `message` 与 L0 `security`/L3 `protocol` 产生循环依赖。

---

## 3. 核心 Go 接口规范

以下接口构成 `core/` 的公共 API 契约。

### 3.1 `core/errors`：16 规范错误码与无损详情

```go
package errors

import "time"

type Code uint8

const (
	CodeOK Code = iota
	CodeCanceled
	CodeUnknown
	CodeInvalidArgument
	CodeDeadlineExceeded
	CodeNotFound
	CodeAlreadyExists
	CodePermissionDenied
	CodeResourceExhausted
	CodeFailedPrecondition
	CodeAborted
	CodeOutOfRange
	CodeUnimplemented
	CodeInternal
	CodeUnavailable
	CodeDataLoss
	CodeUnauthenticated
)

type Domain uint8

const (
	DomainFramework Domain = iota + 1
	DomainProtocol
	DomainBusiness
)

// Detail 以标准库零依赖方式兼容 gRPC google.rpc.Status (protobuf Any) 与 Connect Error.details，
// 同时提供可读的 Debug 视图供人类日志与 Agent 修复使用。
type Detail struct {
	Type  string         // 规范类型 URI 或 Protobuf FullName，如 "google.rpc.RetryInfo"
	Value []byte         // 可选：原始序列化的结构字节（用于无损透传与 protobuf Any 互转）
	Debug map[string]any // 可选：脱敏后的可读调试字段（JSON / Agent 消费）
}

type Error struct {
	Code        Code
	Domain      Domain
	Message     string
	Retryable   bool
	RetryAfter  time.Duration
	Remediation string // 面向人类开发者与 AI Agent 的可行动修复建议
	Details     []Detail
	Cause       error
}

func (e *Error) Error() string { /* ... */ }
func (e *Error) Unwrap() error { return e.Cause }
```

### 3.2 `core/message`：统一消息载体、投递控制与只读会话视图

```go
package message

import "context"

type Pattern uint8

const (
	PatternUnary Pattern = iota + 1
	PatternOneWay
	PatternServerStream
	PatternClientStream
	PatternBidiStream
)

// Metadata 为协议无关的多值键值对（key 规范化为小写；二进制值遵循 "-bin" 约定）。
type Metadata map[string][]string

// SessionView 暴露经过握手协商的只读连接/会话上下文（位于 L0 避免循环依赖）。
type SessionView interface {
	ID() string
	Protocol() string
	RemoteAddr() string
	LocalAddr() string
	Capabilities() map[string]any
	Attribute(key string) (any, bool)
}

type NackOptions struct {
	Requeue bool
	DelayMS int64 // 毫秒级重投延迟（若底层 Broker 支持）
	Reason  error
}

// Delivery 抽象 MQ / 事件总线的显式消息投递确认语义。
type Delivery interface {
	Ack(ctx context.Context) error
	Nack(ctx context.Context, opts NackOptions) error
	Extend(ctx context.Context, seconds int64) error
	DeadLetter(ctx context.Context, reason error) error
}

// Envelope 是流经 Client / Server / Peer 管道的标准消息信封。
type Envelope struct {
	Service  string
	Method   string
	Pattern  Pattern
	Meta     Metadata
	Body     any         // 强类型对象、ParamBinder 实例或 DynamicValue
	Raw      []byte      // 可选原始负载（签名校验、流量录制、零拷贝透传）
	Delivery Delivery    // MQ / 可靠投递场景非 nil，普通 RPC 为 nil
	Session  SessionView // 有状态连接或双向 Peer 场景非 nil
}
```

### 3.3 `core/contract`：两阶段解码的运行时契约查询

```go
package contract

type ParamSource uint8

const (
	ParamPath ParamSource = iota + 1
	ParamQuery
	ParamHeader
	ParamCookie
	ParamBody
)

type SideEffect string

const (
	SideEffectReadOnly    SideEffect = "read_only"
	SideEffectMutating    SideEffect = "mutating"
	SideEffectDestructive SideEffect = "destructive"
)

type OperationSpec struct {
	Operation   *Operation
	NewRequest  func() any // 返回强类型空请求实例（可实现 codec.ParamBinder），动态模式可为 nil
	NewResponse func() any // 返回强类型空响应实例
}

// OperationLookup 允许协议编解码器在识别出路由后按契约实例化目标请求对象（两阶段解码）。
type OperationLookup interface {
	LookupOperation(service, method string) (*OperationSpec, bool)
	MatchHTTPRoute(httpMethod, path string) (*OperationSpec, map[string]string, bool)
}
```

### 3.4 `core/transport`：两级显式流模型与适配器

```go
package transport

import (
	"context"
	"io"

	"github.com/argos-io/argos/core/message"
)

// StreamHead 描述物理流/请求建立时的传输级首部信息（HTTP Method/Path/Content-Type、TCP Peek 等）。
type StreamHead struct {
	Scheme      string            // "http", "https", "h2c", "tcp", "uds", "stdio", "ws", "nats", "kafka", "mem"
	Method      string            // HTTP Method 等传输动词
	Path        string            // HTTP Path、MQ Topic/Subject 或服务路径
	Query       map[string][]string
	Headers     message.Metadata  // 传输头信息
	Attrs       map[string]string // 传输原生属性，如 remote_addr, mq.partition, ws.subprotocol
	PeekedBytes []byte            // TCP 等字节流协议嗅探预读前缀（仅用于 Negotiator 判定）
}

// Packet 是 PacketStream 之间传递的单个完整消息帧。
type Packet struct {
	Headers  message.Metadata
	Attrs    map[string]string
	Payload  []byte
	Trailers message.Metadata
	Flags    uint8 // 保留给协议帧标志（如 envelope5 压缩/尾帧标志）
	More     bool  // 为 true 表示大负载分片未结束，后续仍有同消息分片帧
	Delivery message.Delivery
	Extra    []*Packet // 可选附加控制/尾帧（如 gRPC-Web 0x80 尾帧或 Connect EndStreamResponse）
}

// WithStreamHead 与 StreamHeadFromContext 将入站 StreamHead 绑定至 context，使编码响应可感知请求头（如 h2c / Connect / gRPC 模式）。
func WithStreamHead(ctx context.Context, head StreamHead) context.Context
func StreamHeadFromContext(ctx context.Context) (StreamHead, bool)

// ByteStream 抽象原生字节流传输（TCP/TLS/UDS/Stdio/MemPipe 及 HTTP1/H2/h2c/H3 Body 流）。
type ByteStream interface {
	Context() context.Context
	Head() StreamHead
	WriteHead(ctx context.Context, head StreamHead) error
	Reader() io.Reader
	Writer() io.Writer
	Flush() error
	Trailers() message.Metadata
	WriteTrailers(trailers message.Metadata) error
	CloseWrite() error
	Close() error
}

// PacketStream 抽象天然以消息帧为边界的传输（WS/UDP/MQ/MemBus）或 ByteStream+Framer 适配后的流。
type PacketStream interface {
	Context() context.Context
	Head() StreamHead
	WriteHead(ctx context.Context, head StreamHead) error
	ReadPacket(ctx context.Context) (*Packet, error)
	WritePacket(ctx context.Context, pkt *Packet) error
	Trailers() message.Metadata
	WriteTrailers(trailers message.Metadata) error
	CloseWrite() error
	Close() error
}

// Framer 归属协议层，负责在 ByteStream 上切分与封装 Packet（必须严格执行大小上限）。
type Framer interface {
	Name() string
	ReadPacket(r io.Reader, maxBytes int) (*Packet, error)
	WritePacket(w io.Writer, pkt *Packet, maxBytes int) error
}

// Frame 将 ByteStream 与协议指定的 Framer 组合为 PacketStream，避免 transport 层泄漏协议帧细节。
func Frame(bs ByteStream, framer Framer, maxRecvBytes, maxSendBytes int) PacketStream { /* ... */ }
```

```go
type Target struct {
	Address  string
	Network  string
	Metadata map[string]string
}

type ServerTransport interface {
	Serve(ctx context.Context, onStream func(ctx context.Context, bs ByteStream)) error
	ServePackets(ctx context.Context, onPacketStream func(ctx context.Context, ps PacketStream)) error
	Addr() string
	Close(ctx context.Context) error
}

type ClientTransport interface {
	OpenByteStream(ctx context.Context, target Target, head StreamHead) (ByteStream, error)
	OpenPacketStream(ctx context.Context, target Target, head StreamHead) (PacketStream, error)
	IsSingleSession() bool // 区分池化/无状态端点（HTTP/2, TCP Mux）与单会话端点（Stdio 子进程, 有状态 WS）
	Close(ctx context.Context) error
}
```

> **说明**：实际传输插件只需实现其原生能力组（例如 `http`、`tcp`、`stdio` 实现 `ByteStream` 侧方法；`kafka`、`nats`、`ws` 实现 `PacketStream` 侧方法），不支持的一侧返回明确的 `CodeUnimplemented`。

### 3.5 `core/codec`：编解码管线、动态协商与零反射 `ParamBinder`

```go
package codec

import (
	"context"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
)

type Serializer interface {
	Name() string        // "proto", "protojson", "json", "raw"
	ContentType() string // "application/proto", "application/json" 等
	Marshal(v any) ([]byte, error)
	Unmarshal(data []byte, v any) error
}

type Compressor interface {
	Name() string // "identity", "gzip", "zstd"
	Compress(src []byte) ([]byte, error)
	Decompress(src []byte, maxDecompressedBytes int) ([]byte, error) // 强制解压炸弹上限
}

// ParamBinder 由代码生成器为包含 Path/Query/Header 绑定的强类型请求体生成（零反射）。
type ParamBinder interface {
	BindParam(source contract.ParamSource, name string, values []string) error
}

// Registry 保存某协议栈支持的编解码组合，支持逐请求按 Content-Type / Encoding 动态协商。
type Registry struct {
	DefaultSerializer   Serializer
	Serializers         map[string]Serializer // key 为规范 Content-Type 或短名
	DefaultCompressor   Compressor
	Compressors         map[string]Compressor
	MaxRecvMsgSize      int
	MaxSendMsgSize      int
	MaxDecompressedSize int
}

// EnvelopeCodec 负责外层信封解析、两阶段目标实例化（通过 OperationLookup）、错误码映射与多源绑定。
type EnvelopeCodec interface {
	Name() string
	DecodeRequest(ctx context.Context, ps transport.PacketStream, pkt *transport.Packet, lookup contract.OperationLookup, reg *Registry) (*message.Envelope, *contract.OperationSpec, error)
	EncodeResponse(ctx context.Context, env *message.Envelope, err error, spec *contract.OperationSpec, reg *Registry) (*transport.Packet, error)
	EncodeRequest(ctx context.Context, env *message.Envelope, spec *contract.OperationSpec, reg *Registry) (*transport.Packet, error)
	DecodeResponse(ctx context.Context, ps transport.PacketStream, pkt *transport.Packet, spec *contract.OperationSpec, reg *Registry) (*message.Envelope, error)
}

// 以下为可选流式扩展接口（如 gRPC Trailers-Only / Connect EndStreamResponse / 0-message 流）：
type StreamHeadResolver interface {
	ResolveStreamHead(ctx context.Context, ps transport.PacketStream, lookup contract.OperationLookup, reg *Registry) (*message.Envelope, *contract.OperationSpec, error)
}

type StreamFinalizer interface {
	EncodeStreamEnd(ctx context.Context, ps transport.PacketStream, headWritten bool, streamErr error, spec *contract.OperationSpec, reg *Registry) (*transport.Packet, error)
}

type StreamEOFHandler interface {
	HandleEOF(ctx context.Context, ps transport.PacketStream, spec *contract.OperationSpec, reg *Registry) (*message.Envelope, error)
}

type StreamHeadPreparer interface {
	PrepareStreamHead(ctx context.Context, env *message.Envelope, spec *contract.OperationSpec, reg *Registry, head *transport.StreamHead) error
}
```

### 3.6 `core/protocol`：多协议协商、关联引擎、会话与握手

```go
package protocol

import (
	"context"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
)

type Protocol interface {
	Name() string
	Match(head transport.StreamHead) bool
	NewFramer() transport.Framer // 若使用 PacketStream 原生帧则返回 nil
	Codec() codec.EnvelopeCodec
	CodecRegistry() *codec.Registry
	Handshaker() Handshaker         // 可选：如 MCP initialize / MQTT CONNECT
	ControlHandler() ControlHandler // 可选：如心跳 PING/PONG，直接消费不进入业务管道
}

// Handshaker 在会话建立初期执行协议级能力协商，产出只读 SessionView。
type Handshaker interface {
	ServerHandshake(ctx context.Context, ps transport.PacketStream) (message.SessionView, error)
	ClientHandshake(ctx context.Context, ps transport.PacketStream) (message.SessionView, error)
}

// ControlHandler 在 L2 层拦截并处理控制帧；返回 handled=true 时帧不会流入 L3 业务中间件链。
type ControlHandler interface {
	HandleControl(ctx context.Context, ps transport.PacketStream, pkt *transport.Packet) (handled bool, err error)
}

// HeadFramerProvider 允许 Protocol 基于 StreamHead 动态选择 Framer（如 Connect Unary 与 Streaming 分用不同 Framer）。
type HeadFramerProvider interface {
	NewFramerForHead(head transport.StreamHead) transport.Framer
}

// SessionCloser 在有状态连接读循环终止（含清洁 io.EOF）时于等待在途 Handler 之前触发，解除双向挂起请求并回收会话。
type SessionCloser interface {
	CloseSession(session message.SessionView, err error)
}

// RequestScopeHook 包裹每次入站请求执行上下文并在编码写回后执行清理（如按请求粒度支持 MCP notifications/cancelled）。
type RequestScopeHook interface {
	StartRequest(ctx context.Context, env *message.Envelope) (context.Context, func())
}
```

`core/protocol` 同时提供通用的 **`Negotiator`**（按优先级与 `Match(head)` 在单传输端口分流）与 **`Correlator`**（支持单连接 ID 乱序多路复用、FIFO 队列匹配、以及双通道非对称绑定）。

### 3.7 `core/pipeline`：对称管道与 Client 两级分离

```go
package pipeline

import (
	"context"

	"github.com/argos-io/argos/core/message"
)

type Handler func(ctx context.Context, req *message.Envelope) (*message.Envelope, error)
type Middleware func(next Handler) Handler

type Stream interface {
	Context() context.Context
	Meta() message.Metadata
	Session() message.SessionView
	Send(msg *message.Envelope) error
	Recv() (*message.Envelope, error)
	CloseSend() error
}

type StreamHandler func(ctx context.Context, s Stream) error
type StreamMiddleware func(next StreamHandler) StreamHandler

type Interceptor interface {
	WrapUnary(next Handler) Handler
	WrapStream(next StreamHandler) StreamHandler
}
```

在此之上，`core/pipeline` 提供统一的可配置 Filter 编排抽象（共享同一条 `Interceptor` 执行链，不设第二套并行链）：
- `Stage`（`server` / `client.logical` / `client.attempt` / `peer.inbound` / `peer.outbound`）与 `Priority` 规范频段；
- `CallInfo`（含 `Protocol`、`Operation`、`Session`、`Endpoint`、`Attempt` 等，通过 `context.Context` 注入与读取）及 `WithStreamContext`（自动将上游拦截器更新的 `ctx` 同步到 `Stream.Context()`）；
- `Matcher`（支持 `services`/`methods`/`exclude_methods`/`protocols`/`patterns`/`side_effects` 匹配）、`FilterSpec`、`FilterChain`（原子快照热更 + 按操作维度缓存预组合链）与 `HookFilter`（`Before`/`After`/`OnStreamStart`/`OnRecv`/`OnSend`/`OnStreamEnd`）。

对于需要在 `DecodeRequest` 之前拦截未解码原始报文（如原始 Body HMAC 验签、心跳控制帧审计或抓包）的场景，`core/transport` 另提供独立可选的 `PacketFilter` / `PacketFilterChain`（未配置时零开销）。

---

## 4. 全链路执行模型

### 4.1 Server 入站（含单端口多协议协商与控制帧隔离）

```mermaid
sequenceDiagram
    autonumber
    participant Net as "ServerTransport (HTTP / TCP / Stdio / MQ)"
    participant Neg as "protocol.Negotiator"
    participant Sess as "Handshaker & ControlHandler"
    participant Codec as "EnvelopeCodec + Framer"
    participant Pipe as "Server Interceptor Chain"
    participant Biz as "Typed Handler"

    Net->>Neg: "交付 ByteStream 或 PacketStream"
    Neg->>Neg: "HTTP Head 匹配 或 TCP Peek 嗅探"
    Neg->>Sess: "选中 Protocol 并绑定 Framer"
    opt "有状态协议 (如 MCP / 二进制心跳)"
        Sess->>Sess: "执行 Handshaker 产出 SessionView"
        Sess->>Sess: "拦截 ControlFrame (PING/PONG)"
    end
    Sess->>Codec: "读取 Packet 并解析外层头/路由"
    Codec->>Codec: "查 OperationLookup -> ParamBinder/Serializer 解码"
    Codec->>Pipe: "构建 Envelope -> 执行 Recovery/OTel/Auth/RateLimit/Validate"
    Pipe->>Biz: "触发强类型业务方法 (Unary/Stream/OneWay)"
    Biz-->>Pipe: "返回结果或 *errors.Error"
    Pipe-->>Codec: "脱敏 Redact + 记录 OTel"
    Codec-->>Net: "EncodeResponse (含 Trailers / HTTP Status / EndStreamResponse)"
```

### 4.2 Client 出站（逻辑调用与单次尝试两级分离）

将 Client 管道明确拆分为 **外层 Logical Call（逻辑调用）** 与 **内层 Per-Attempt（单次网络尝试）**，彻底解决重试与熔断/负载均衡叠加时的时序错乱问题：

```mermaid
flowchart LR
    Call["Typed Call / InvokeDynamic"] --> Outer

    subgraph Outer["外层 Logical Call 管道 (每次业务调用执行 1 次)"]
        O1["OTel Client Root Span"] --> O2["DeadlinePropagate"] --> O3["Service RateLimit / Breaker"] --> O4["Retry / Hedging 控制器"]
    end

    O4 -->|"第 1..N 次 Attempt"| Inner

    subgraph Inner["内层 Per-Attempt 管道 (每次重试均独立执行)"]
        I1["Selector 选点 (Registry -> Router -> LB)"] --> I2["Instance Breaker"] --> I3["Validate & Outgoing Redact"] --> I4["OTel Attempt Span + TraceContext 注入"] --> I5["EnvelopeCodec + Transport.OpenStream"] --> I6["Selector 反馈延迟与成败"]
    end
```

---

## 5. 按依赖边界划分的多模块 Monorepo 结构

为避免“每个小插件一个 `go.mod` 导致的版本维护爆炸”，采用 **高内聚、按依赖边界分仓** 的模块组织（统一受根目录 `go.work` 管理）：

```text
argos/
├── go.work                         # Go 1.27+ 本地工作区（17 个模块）
├── LICENSE                         # MIT 开源许可证
├── AGENTS.md                       # 面向人类开发者与 Coding Agent 的工程约束
├── README.md                       # 产品介绍、核心特性与快速上手指南（简体中文）
├── README.en.md                    # English product overview and quickstart
├── docs/                           # 文档中心、开发手册、API 速查、Agent 上下文、资产与 ADR
│   ├── README.md
│   ├── assets/                     # 暗亮自适应中/英文 SVG 品牌 Banner
│   ├── developer-guide.md
│   ├── api-reference.md
│   ├── agent-context.md
│   ├── architecture.md
│   ├── protocol-composition.md
│   ├── plugin-and-config.md
│   ├── contract-and-agent-dx.md
│   ├── governance-observability-security.md
│   ├── testing-and-acceptance.md
│   └── adr/                        # ADR-0001 ~ ADR-0015
├── core/                           # [go.mod] 0 第三方依赖（仅标准库）
│   ├── errors/
│   ├── message/
│   ├── contract/
│   ├── security/
│   ├── config/
│   ├── telemetry/
│   ├── naming/
│   ├── transport/                  # ByteStream, PacketStream, Framer, PacketFilter
│   ├── codec/
│   ├── pipeline/                   # Interceptor, FilterSpec, FilterChain, HookFilter
│   ├── protocol/                   # Negotiator, Correlator, Session, envelope5, binmeta
│   ├── peer/
│   ├── server/
│   ├── client/
│   ├── plugin/
│   └── app/
├── plugin/                         # [go.mod] 0 第三方依赖根模块 + 嵌套重依赖子 go.mod
│   ├── transport/{tcp,stdio,http}/ # 内置零依赖传输（嵌套子模块：ws, nats, kafka）
│   ├── codec/{json,gzip,httpjson,binary,mcp,cloudevents,grpc,connect}/ #（嵌套子模块：proto）
│   ├── framer/{lengthprefixed,ndjson,sse,wholebody}/
│   ├── governance/{recovery,timeout,retry,breaker,ratelimit,hedging,errmap}/
│   ├── naming/{static,dns}/       #（嵌套子模块：k8s, etcd，均 0 外部依赖）
│   ├── security/{mtls,apikey,rbac,redact}/ #（嵌套子模块：jwt）
│   ├── admin/                      # /healthz, /readyz, /debug/pprof/*, /introspect/*
│   ├── config/yaml/                # [go.mod] 唯一可选配置文件格式 YAML 解析器
│   └── telemetry/otel/             # [go.mod] OpenTelemetry Traces / Metrics / Logs
├── schema/                         # [go.mod] Canonical IR 解析、校验与 Go / Tool Schema 生成
├── cmd/argos/                      # [go.mod] 确定性 CLI（支持 --json 与 --layout=flat|ddd）
├── testing/argostest/              # [go.mod] 0 第三方依赖（In-Memory、Conformance Suite、Replay、Fault）
├── test/
│   ├── bench/                      # [go.mod] 性能微基准与 testing/synctest 混沌回归套件
│   └── interop/                    # [go.mod] 官方 grpc-go / connect-go 互通、Connect-WS 及内嵌 NATS/Kafka 测试套件
├── examples/                       # [go.mod] multiprotocol / binary_and_mq / ddd_order 示例工程
└── .github/workflows/ci.yml        # GitHub Actions CI（门禁 + vet + race + 独立模块测试 + 基准）
```

### 异步工作边界

业务自行决定执行模型。普通 PacketStream 的单并发限制约束 Handler 链，不约束脱离请求的任务。Server 持有显式移交的 MQ 结算责任直至完成或失效；App 在 Server 排空后按逆 DAG 调用插件 Drainer，再关闭托管客户端、工厂 Filter 和插件。详见 [ADR-0013](adr/0013-background-drain-and-handoff.md) 与 [异步处理指南](developer-guide.md#异步处理与消息结算)。
