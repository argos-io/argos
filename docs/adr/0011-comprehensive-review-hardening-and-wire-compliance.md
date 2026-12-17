# ADR-0011: 全仓架构审校加固——流式早返观测、协议线级合规、配置热更与零环境变量静态门禁

- **状态**：Accepted
- **日期**：2026-12-17
- **关联 ADR**：[ADR-0001](0001-stdlib-core-and-module-boundaries.md)、[ADR-0002](0002-protocol-composition-and-two-tier-streams.md)、[ADR-0003](0003-native-grpc-and-connect-without-framework-wrappers.md)、[ADR-0009](0009-runtime-hardening-lifecycle-limits-and-error-hygiene.md)、[ADR-0010](0010-zero-env-config-governance-and-protocol-security.md)

## 1. 背景

在对 `argos` 全仓（17 个 Go 模块：`core/`、`plugin/` 及其嵌套子模块、`schema/`、`cmd/argos/`、`testing/argostest/`）开展系统性架构与实现审校时，识别出若干跨层边界问题：

1. **HTTP 流式帧与早返错误冲突**：客户端在通过 `envelope5`（gRPC/Connect Streaming）或 `sse`（HTTP/JSON ServerStream）读取响应时，若对端网关或认证拦截器在建流阶段直接返回非 200 JSON/纯文本错误，固定帧切分器会尝试将错误体按二进制长度前缀或 SSE 帧解析，导致误报 `CodeDataLoss` 或 `CodeResourceExhausted`；同时若对端在客户端尚未写完请求体前提前返回 `401/413/429` 并关闭读端，客户端写管道仅能看到 `io.ErrClosedPipe`。
2. **生命周期、并发与配置精度细节**：`Peer` 握手阻塞在 Context 取消时需主动打断底层流并具备单连接并发背压；`config.Store` 在解码 64 位整数（$>2^{53}$）、递归脱敏嵌套 `Explain()` 值、合并父子 JSON Schema 路径以及零配置 `--set` 数字下标构造数组时存在边界缺陷；`*app.App` 自动拉起 `KindTelemetry` 插件时需自动绑定 `Provider` 并在停机末尾统一 Flush/Stop。
3. **协议、治理、安全与工具链防线**：OpenTelemetry SDK 默认 `MeterProvider` 与标准库默认 `http.Client` 存在隐式读取进程环境变量（`OTEL_METRICS_EXEMPLAR_FILTER`、`HTTP_PROXY`）的路径；`argos doctor` 需具备有状态 `go.mod` 解析与零隐式环境变量 AST 静态守卫。

## 2. 决策

1. **传输感知帧扩展与早返观测（`core/transport` + `core/client`）**：
   - 在 `core/transport` 新增可选扩展接口 `ByteStreamFramer`（`ReadByteStreamPacket(bs ByteStream, maxBytes int)`）与 `EarlyResponseObserver`（`ResponseReady() bool`）及解包辅助 `HasEarlyResponse(ps)`。
   - gRPC、Connect Streaming 与 HTTP/JSON SSE 客户端帧实现 `ByteStreamFramer`，在等待响应首部就绪后校验 `http.status` 与 `content-type`，对非协议帧错误响应自动回退到有界整包读取并解码为规范 `*errors.Error`；HTTP 客户端流实现 `EarlyResponseObserver`，使 `core/client` 在 `WritePacket` 遇早返断流时优先读取对端真实错误响应。
   - 新增 `(*protocol.FIFOPending).Abort()`，在单连接 FIFO 协议发送前编码/写失败时安全回收未上线的等待槽位。

2. **内核并发隔离与配置无损解码（`core/{config,app,server,client,peer}`）**：
   - `core/config` 统一强制 `MaxConfigFileSize`（16 MiB），采用 `json.NewDecoder` + `UseNumber()` 保留 64 位整数精度，递归脱敏 `Store.Explain()` 嵌套结构，支持 `--set key.0=val` 数组物化与严格优先级防覆盖。
   - `core/peer` 增加 `DefaultMaxConcurrentRequestsPerConn`（1024）与 `WithMaxConcurrentRequestsPerConn`，并在握手与控制帧写出路径统一加锁与绑定 Context 取消。
   - `core/app` 在未显式传入 `WithTelemetry` 时自动绑定 DAG 中实例化的 `KindTelemetry` `telemetry.Provider`，确保其在停机阶段先 Flush 再随插件生命周期单次关闭；拒绝 `Start` 前的 `Reload`（`CodeFailedPrecondition`）。

3. **全插件线级合规、安全常数时间校验与零环境变量 AST 守卫**：
   - `plugin/framer/lengthprefixed` 改为 64 KiB 起步几何扩容防恶意长度前缀 OOM；`sse` 空闲注释心跳重置累计字节计数；`kafka` `Nack(Requeue: false)` 显式推进连续水位线或转入 DLQ；`grpc-web-text`、Connect WebSocket `M[...]`/Trailers、MCP Streamable HTTP `405`、CloudEvents Binary Mode 补齐规范语义。
   - `apikey` 采用预哈希 SHA-256 摘要实现无长度侧信道的常数时间比对并支持热更；`jwt`/`etcd`/`k8s`/`ws`/`cmd/argos` 统一显式构造 `Proxy: nil` 的隔离 `*http.Transport`；`otel` 显式注入 `sdkmetric.WithExemplarFilter(exemplar.TraceBasedFilter)` 消除隐式 `OTEL_*` 读取。
   - `testing/argostest` 新增 `VerifySerializer` 与 `VerifyCompressor` 一致性套件；`cmd/argos doctor` 升级为全 17 模块有状态 `go.mod` 审计 + 非测试代码零隐式环境变量读取 AST 扫描。

4. **经确认落地的 7 项架构与性能优化决策**：
   - **`cmd/argos` YAML 配置溯源门禁**：`cmd/argos` 纳入 `argos doctor` 单依赖受控门禁（仅允许通过 `plugin/config/yaml` 引入 `gopkg.in/yaml.v3`），使 `argos config explain --config <yaml>` 原生加载 YAML 并精确追踪 `default < file < flag` 来源与敏感字段脱敏。
   - **服务发现 `Watch` 快照缓存与一致性哈希环缓存**：`core/naming.Selector` 引入惰性 `Registry.Watch` 内存快照缓存（提供 `Close()` 释放并向 `Resolve` 平滑回退，无常驻后台协程，天然兼容 `testing/synctest`）；`plugin/naming/static.ConsistentHash` 引入按端点集原子缓存的有序虚拟节点环。
   - **流级缓冲读与行式帧快路径**：`core/transport.Frame` 惰性封装流级 `*bufio.Reader`（`stdio` 传输共享传输级 `*bufio.Reader`），`ndjson` 与 `sse` 帧切分器新增 `io.ByteReader` 快路径消除逐字节 `Read(1)` 系统调用开销。
   - **MCP `GET /mcp` 会话绑定长驻 SSE 推送**：`plugin/codec/mcp` 在 `ModeStreamableHTTP` 下实现校验 `Mcp-Session-Id`、`Origin` 与 `Accept` 的 `GET /mcp` SSE 服务端推送通道（导出 `(*Protocol).NotifySession` 与 `BroadcastNotification`，随 `DELETE /mcp` 或会话空闲 TTL 自动终止）。
   - **容器启用白名单正交解耦与 `PacketFilterChain` 稳定优先级排序**：`app.WithPluginDescriptors` 仅注册描述符而不隐式激活白名单模式，`app.WithPluginInstance` 与 `WithEnabledPlugins` 正交叠加；`transport.PacketFilterChain.Replace` 统一按 `Priority` 升序稳定排序。
   - **治理、RBAC 与 MQ 投递安全默认语义**：`timeout.ClientInterceptor(d)` 收敛至 `min(callerDeadline, d)`；`rbac.NewAuthorizer` 默认 0 规则 Fail-Closed（需显式 `rbac.WithAllowEmptyRules(true)` 放宽）；`core/server` 对未显式结算的 `OneWay` 及解码异常自动按 `Ack` / `Nack(Requeue)` / `DeadLetter` 结算；`plugin/transport/kafka` 增加 `WithMaxPendingPerPartition`（默认 1024）连续水位线反压。
   - **声明式插件目录、CLI 全协议调试、多文件 `.proto` + WKT 与二进制单连接多路复用流**：补齐 `retry`/`hedging`/`timeout`/`recovery`/`apikey`/`rbac`/`http`/`tcp` 8 个插件的声明式 `Descriptor()` 与 `ConfigSchema`（同步补齐 `breaker`/`ratelimit` `ConfigSchema`）；CLI 全命令 `--help`/`-h` 退出码 `0`、`argos call` 支持 `connect|grpc|grpc-web` 与 `--header`、`argos inspect` 支持 `--header`；`schema` 支持 `-I`/`--import-path` 多文件 `import`/`import public` 及全部 18 个 `google.protobuf.*` WKT；`plugin/codec/binary` 支持 `MuxClientTransport` + `WrapMuxServerTransport` 单连接并发 Unary 与全双工流多路复用。

## 3. 后果

- **正面影响**：消除 HTTP 多协议流式早返/网关错误的错码与假死，彻底闭合全仓零隐式环境变量读取的静态门禁，补齐单连接二进制多路复用流、MCP SSE 推送、`.proto` 多文件导入与 WKT、服务发现/帧缓冲热路径优化及 RBAC/MQ 安全默认语义。
- **兼容性**：`core/`、`plugin/` 根模块、`testing/argostest/`、`schema/`、`plugin/naming/{k8s,etcd}` 严格维持 0 第三方依赖；`cmd/argos` 仅受控依赖 `gopkg.in/yaml.v3`（经 `argos doctor` 强约束校验）。

