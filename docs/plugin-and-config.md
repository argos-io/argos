# 插件体系、生命周期与零配置优先设计

本文档规范 Argos 的纯编译期静态插件模型、`app.App` 隔离容器、依赖 DAG 拓扑生命周期、优雅停机状态机，以及“零配置文件一等公民 + 单一可选 YAML 格式”的配置架构。

---

## 1. 纯编译期静态插件模型（零运行时全局单例）

参考 tRPC-Go 的分层与插件化思想，但彻底消除全局可变状态带来的并发测试污染与隐式依赖黑盒：

### 1.1 静态元数据注册表（`plugin.Catalog`）与隔离容器（`app.App`）

- **`plugin.Catalog`（无状态只读/可装配清单）**：仅保存插件的静态元数据（`Kind`、`Name`、`Version`、`Description`、`DependsOn`、`ConfigSchema`）与无状态工厂函数 `Factory`。可以通过显式调用 `catalog.Register(desc)` 组装，也允许通过可选的空白导入注册到默认目录模板后**克隆**给具体 `app.App`。
- **`*app.App`（严格隔离的运行时容器）**：每个 `app.App` 拥有完全独立的插件实例表、配置快照、Endpoint 连接池、熔断/限流状态、Telemetry Provider 与取消上下文。同一进程内可同时并行运行数十个互不干扰的 `app.App` 实例（直接支持 `t.Parallel()`）。

### 1.2 核心插件接口

```go
package plugin

type Kind string

const (
	KindTransport    Kind = "transport"
	KindFramer       Kind = "framer"
	KindCodec        Kind = "codec"
	KindSerializer   Kind = "serializer"
	KindCompressor   Kind = "compressor"
	KindInterceptor  Kind = "interceptor"
	KindFilter       Kind = KindInterceptor
	KindRegistry     Kind = "registry"
	KindRouter       Kind = "router"
	KindLoadBalancer Kind = "loadbalancer"
	KindConfigSource Kind = "config_source"
	KindTelemetry    Kind = "telemetry"
	KindSecurity     Kind = "security"
	KindAdmin        Kind = "admin"
)

type Ref struct {
	Kind Kind
	Name string
}

type Descriptor struct {
	Ref          Ref
	Version      string
	Description  string
	ConfigPrefix string
	DependsOn    []Ref           // 启动拓扑排序与停机逆序销毁依据
	ConfigSchema json.RawMessage // 机器可读 JSON Schema（支持静态/动态标记、CLI 补全与 Agent 校验）
	New          Factory
}

type Factory func(ctx context.Context, cfg config.Decoder, resolver Resolver) (Instance, error)

// 插件实例按需实现以下可选生命周期能力：
type Instance interface{}

type Starter interface{ Start(ctx context.Context) error }
type ReadyChecker interface{ Ready(ctx context.Context) error }
type Reloader interface{ Reload(ctx context.Context, cfg config.Decoder) error }
type Drainer interface{ Drain(ctx context.Context) error }
type Stopper interface{ Stop(ctx context.Context) error }
type Inspector interface{ Inspect() any }

// Plugin 级 Filter / PacketFilter 编排扩展（全部实例归属隔离的 *app.App 容器）：
type FilterProvider interface{ Filters() []pipeline.FilterSpec }
type FilterFactory interface {
	NewFilter(ctx context.Context, cfg config.Decoder) (pipeline.Interceptor, error)
}
type PacketFilterProvider interface{ PacketFilters() []transport.PacketFilterSpec }
type PacketFilterFactory interface {
	NewPacketFilter(ctx context.Context, cfg config.Decoder) (transport.PacketFilter, error)
}
```

> **生命周期 DAG ≠ 请求 Filter 顺序**：插件 `DependsOn` 仅控制初始化/停机拓扑序（例如 `telemetry` 先于 `recovery` 启动）；Filter 请求链默认按 `(Priority, Name)` 合并排序（例如 `recovery Priority=100` 包裹在 `telemetry Priority=200` 外层），或由配置 `filters.<stage>` 显式序列覆盖。

### 1.3 三种等价装配方式（混合解耦）

1. **纯代码显式装配（Go Idiomatic）**：
   适合库嵌入、测试及强类型直觉构建，完全无需 `init()` 或配置文件：
   ```go
   application := app.New(
       app.WithServers(srv),
       app.WithFilters(auditFilterSpec),
       app.WithPacketFilters(hmacPacketFilterSpec),
       app.WithTelemetry(otelPlugin),
   )
   ```
2. **命令行参数 / 可选 YAML 配置驱动装配**：
   `app.FromConfig(cfgStore, app.WithCatalog(catalog), app.WithServers(srv))` 自动解析启用的插件列表以及 `filters.<stage>` / `filters.packet` 规则，按 `DependsOn` 构建完整实例图并自动桥接至 Server/Client/Peer 管道。
3. **混合装配**：
   通过执行参数或 YAML 控制治理阈值、端口、日志、Filter 匹配规则与 OTel 开关；通过 Go 代码注册强类型业务 Handler、自定义中间件或测试 Stub。

---

## 2. DAG 拓扑初始化与优雅停机状态机

`app.App` 在启动与关闭期间维护严格的状态机和拓扑顺序：

### 2.1 启动阶段（Topological Initialization）

1. **目标集合与传递依赖展开**：若通过 `app.WithEnabledPlugins(refs...)` 显式指定启用清单，容器保持严格 allow-list 语义，同时沿 `DependsOn` 边做广度优先搜索自动拉起所需传递依赖（支持从预绑定实例或 `plugin.Catalog` 解析）；若缺失任何依赖，启动立即失败并返回 `CodeFailedPrecondition` 与明确指向缺失 `Ref` 的 `Remediation`。
2. 解析所有目标插件的 `DependsOn` 边，使用 Kahn 算法执行拓扑排序；若检测到环依赖，启动立即失败并返回精确依赖环路径与修复建议。
3. **自动敏感字段注册**：遍历所有插件的 `Descriptor.ConfigSchema` JSON，递归提取标注了 `"writeOnly": true` 或 `"x-sensitive": true` 的属性路径并调用 `config.Store.MarkSensitive(...)`，确保敏感配置在 `Explain()` 与 `/introspect/config` 中自动脱敏。
4. 按拓扑正序逐个调用 `Factory` 实例化，然后按同顺序执行 `Starter.Start(ctx)`（确保 Config/Telemetry/Security 先于 Transport 和业务对外服务就绪）。
5. 收集并编排 `FilterProvider`、`FilterFactory`、`PacketFilterProvider`、`PacketFilterFactory` 与 `KindInterceptor`/`KindFilter` 实例，按 Stage 原子绑定到所有 `Server`、`Client` 与 `Peer`（未配置 `PacketFilter` 时热路径零开销）。
6. 轮询全部实现 `ReadyChecker` 的插件，`Ready(ctx)` 全部通过后将 `/readyz` 置为 `200 OK`。

### 2.2 优雅停机状态机（Reverse-Order Graceful Shutdown）

```mermaid
flowchart TD
    S0["Running (服务正常运行中)"] -->|"收到 SIGTERM / SIGINT 或调用 App.Shutdown(ctx)"| S1["MarkNotReady (/readyz 返回 503)"]
    S1 --> S2["Deregister (从 Registry 摘除服务实例)"]
    S2 --> S3["PreDrainWait (等待上游客户端感知摘流窗口)"]
    S3 --> S4["StopAccept (ServerTransport 停止接收新流 / MQ 停止拉取新消息)"]
    S4 --> S5["DrainInFlight (等待所有在途 Unary / Stream / Delivery 完成)"]
    S5 --> D["等待 Serve 退出；在剩余预算内逆 DAG 调用 Drainer.Drain"]
    D --> C["关闭 Managed Client，再停止 Factory Filter"]
    C --> S6["ReverseStop (按插件 DAG 逆序调用 Stopper.Stop)"]
    S6 --> S7["FlushTelemetry (强制 Flush OTel Traces/Metrics/Logs)"]
    S7 --> S8["Stopped (释放全部资源并返回)"]
```

**升级注意**：与 Starter、Stopper 一样，App 自动识别插件已有的 `Drain(context.Context) error` 方法。请核查第三方插件的同名方法。由 WithServers 直接托管的同一 Server 不会再作为插件重复排空。仅优雅停机执行插件 Drain；启动失败仍按回滚逻辑释放资源。

`WithDrainTimings` 的排空预算（默认 5s）在 PreDrainWait 后开始，多 `Server` 实例（通过 `WithServers` 绑定）会在该共享预算内**并发执行 `Drain`**，Serve 退出与所有插件 Drain 也共享同一预算，且受 Shutdown 调用方期限限制。Drain 先停止本组件接收新任务，完成已接收任务；依赖由 Stop 释放。组件必须响应取消，不得从回调重入 App 生命周期。普通错误保留首错并继续，预算耗尽则跳过余下排空，仍使用 Shutdown 的原始上下文清理资源。框架不会强杀不遵守 ctx 的回调。

> **确定性验证保证**：上述停机时序（包括 `PreDrainWait`、`DrainTimeout` 到期强制关闭残余活跃连接与在途取消）在测试中通过 Go 1.27 `testing/synctest` 以虚拟时间精确覆盖，零等待抖动。

---

## 3. 配置架构：零配置文件优先、零环境变量依赖与单一 YAML 格式

### 3.1 核心原则

1. **零配置文件一等公民与零环境变量依赖**：框架与全仓插件在没有任何配置文件、且**不读取任何进程环境变量**（无 `ARGOS_*`、`HTTP_PROXY`、`OTEL_*`、`KUBERNETES_SERVICE_*` 隐式依赖，详见 [ADR-0010](adr/0010-zero-env-config-governance-and-protocol-security.md)）的情况下，仅靠内置合理默认值 + Go Options / CLI 执行参数即可完整确定地启动与运行。
2. **单一可选配置文件格式**：全仓仅约定 **YAML**（`.yaml` / `.yml`）作为唯一可选配置文件格式，解析器隔离在独立模块 `plugin/config/yaml/` 中（强制 16 MiB `MaxConfigSize` 上限、拒绝多文档 `---` 流，并对 YAML Alias 展开实施 `200_000` 节点上限保护以防御 Billion Laughs）。`core/config` 保持 **100% 标准库零第三方依赖**，负责树状路径索引、类型转换、CLI Flag/`--set` 解析、Schema 校验（支持递归注册嵌套 `properties` 与 `mutability`）与来源追踪。
3. **显式参数覆盖灵活性与严格时长校验**：
   - 常用顶层 CLI 快捷参数（如 `--listen`、`--log-level`、`--otel-endpoint`、`--config`）；
   - 通用点路径覆盖参数 **`--set key.path=value`**（可重复指定，支持 `filters.server[0].config.qps=100` 等数组索引路径、嵌套映射与布尔/时长解析，受 `MaxListIndex=1024` 保护防稀疏数组 OOM）；
   - **严格时长解析（`Decoder.Duration` / `config.ParseDuration`）**：返回 `(time.Duration, error)`，接受带单位的字符串（如 `"5s"`、`"250ms"`）、`time.Duration` 及数值 `0`；**拒绝任何非零无单位裸数字**（如 `5` 或 `100`），返回 `CodeInvalidArgument` 与 `Remediation`，根除秒/毫秒/纳秒单位歧义。

### 3.2 严格覆盖优先级与来源溯源

优先级由低到高严格固定：

$$\text{Code Defaults} < \text{Optional YAML File (\texttt{--config})} < \text{CLI Flags / \texttt{--set}} < \text{Explicit Go Overrides}$$

`core/config` 为每个解析出的配置项记录元信息 `{Value, SourceKind, SourceLocation, Mutability, Sensitive}`，支撑：
- CLI 指令 `argos config explain --json`；
- 运行时自省端点 `GET /introspect/config`。

敏感值自动脱敏为 `"***REDACTED***"` 的四重判定来源（命中任意一项即脱敏，且不破坏字段原有 Schema/Mutability）：
1. `FieldMeta.Sensitive == true`；
2. 字段路径经 `Store.MarkSensitive(paths...)` 显式标记（覆盖其整个子树，且随 `Clone()` 保留）；
3. 插件 `Descriptor.ConfigSchema` JSON 含 `"writeOnly": true` 或 `"x-sensitive": true`（由 `App.Start` 自动提取注册）；
4. 路径名匹配内置启发式规则 `config.IsSensitiveName(path)`（如 `password`、`secret`、`token`、`api_key`、`private_key`、`credential`、`authorization`、`cookie` 等常见凭证段）。

### 3.3 `static` 与 `dynamic` 配置变更与热更新（Hot Reload）

每个配置字段在 Schema 中明确标注变更策略：

| 变更分类 | 典型配置项 | 热更新触发时的行为 |
| :--- | :--- | :--- |
| **`dynamic`（可热更新）** | 日志级别、采样率、限流阈值、熔断阈值、超时默认值、路由权重、AuthZ 策略表、`filters.*` / `filters.packet` 编排规则 | `config.Store.Reload` 在克隆草稿上验证并计算 Diff，先验证无 `static` 冲突，再在回调中通知匹配路径且实现 `plugin.Reloader` 的插件并原子重组 `FilterChain` / `PacketFilterChain`；**未变更的 Filter 规则自动复用原实例以保留限流桶/熔断窗口**，工厂子配置变更时创建独立候选实例，全部验证通过后切链并停止旧实例；变更规则的限流桶和熔断窗口会重置 |
| **`static`（仅启动期生效）** | 监听端口/网络协议类型、启用/卸载的底层传输插件拓扑、mTLS 根运行模式 | 检测到 `static` 字段变更时，**拒绝静默生效**，在审计日志与 reload 返回错误中明确提示需重启或重建实例，确保运行时一致性 |

> **活视图 `Decoder` 与 Best-Effort 热更契约**：
> - `Store.Reload` 传入 `onApply` / `plugin.Reloader.Reload` 的 `config.Decoder` 在回调期间读取新配置草稿，一旦 `Reload` 结束（无论提交成功或中止），该 `Decoder` 自动切换为指向宿主 `Store` 的**实时活视图**——插件若在 `Start` 或 `Reload` 阶段缓存了 `Decoder` 句柄，后续读取始终看到最新已提交配置，绝不锁死在过期草稿快照。
> - 多个 `Reloader` 协同更新时遵循 **Best-Effort（尽最大努力）语义**：若靠后的 `Reloader` 失败，`Store` 保持原配置不提交并返回错误，但靠前已成功的副作用型插件不保证自动事务回滚，因此插件应在 `Reload` 中先完成全部参数与证书校验再原子切换内部状态。

