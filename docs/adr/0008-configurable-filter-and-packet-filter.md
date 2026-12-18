# ADR-0008：可配置 Filter 编排体系、Plugin 级结合与低层 PacketFilter

- **状态**：Accepted
- **日期**：2026-12-14

## 背景

Argos 初期在 `core/pipeline` 提供了对称 `Interceptor`（`WrapUnary` / `WrapStream`）与 `plugin.KindInterceptor`，但在实际工程与 Agent 运维落地中存在五类缺口：
1. 只能通过 Go 代码拼接扁平切片，缺乏按 Service、Method、Protocol、Pattern、IR `side_effect` 精准匹配或排除的声明式配置能力；
2. 能力型插件（OTel、JWT、RBAC、Redact 等）与执行管道解耦，未能在 `*app.App` 内自动注入默认 Filter；
3. 启动期静态切片不支持通过 `App.Reload` 热更与有状态实例复用；
4. 解码失败、`Unimplemented` 路由未命中、`Client.OpenStream` 与 `Peer` 单向通知（OneWay）等路径存在漏拦截或上下文（`CallInfo`、流 `Context()`、`Endpoint`）透传断裂；
5. 原始报文级诉求（如未解码 Body 的 HMAC 验签、握手/心跳控制帧审计、抓包录制）无法工作在业务 `Envelope` 层。

## 决策

1. **统一以 `core/pipeline.Interceptor` 为执行内核，拒绝第二套并行业务链**：
   - 在 Level 2 `core/pipeline` 新增 `Stage`（`server` / `client.logical` / `client.attempt` / `peer.inbound` / `peer.outbound`）、`Priority` 规范频段、`CallInfo`（经由 `context.Context` 传递）、`Matcher`（`services`/`methods`/`exclude_methods`/`protocols`/`patterns`/`side_effects`）、`FilterSpec`、`FilterChain`（`atomic.Pointer` 不可变快照 + 按操作维度缓存预编译链）与 `HookFilter`（`Before`/`After`/`OnStreamStart`/`OnRecv`/`OnSend`/`OnStreamEnd`）。
   - `ChainStream` / `ApplyStream` 通过 `pipeline.WithStreamContext` 自动同步上游更新的 `ctx` 到下游 `Stream.Context()`。

2. **补齐全部应用消息覆盖与三层上下文透传**：
   - `Server` 与 `Peer` 将解码错误和 `Unimplemented` 路径包装为终结 `Handler` 经过 `FilterChain`；
   - `Client.OpenStream` 与新增 `Client.DoStream` 完整纳入 `LogicalFilterChain` 与 `AttemptFilterChain`；`Selector.Select` 前移至 Per-Attempt 链之前并将命中的 `*naming.Endpoint` 与 `Attempt` 写入 `CallInfo`；
   - `Peer.Invoke` 支持 `PatternOneWay` 单向出站并走完 `PeerOutbound` Filter 链；
   - 所有入口统一注入包含 `Protocol`、`Operation`（IR 注解）、`SessionView`、地址等在内的 `pipeline.CallInfo`。

3. **Plugin 级双接口结合（严格隔离于 `*app.App`，零全局单例）**：
   - `core/plugin` 定义 `KindFilter`（`KindInterceptor` 别名）与可选能力接口：`FilterProvider`、`FilterFactory`、`PacketFilterProvider`、`PacketFilterFactory`。
   - **严格解耦生命周期 DAG（`DependsOn`）与请求执行序（`Priority` / 配置列表）**：例如 `recovery` 依赖 `telemetry` Logger 初始化，但请求链中 `recovery` 必须包裹在 `telemetry` 外层。
   - **有状态热更保护**：`App.Reload` 基于规则键与子配置指纹做 Diff——未变更规则直接复用实例（保留限流桶/熔断窗口），按 [ADR-0012](0012-runtime-ownership-and-failure-semantics.md)，工厂子配置变更时独立创建新实例，先原子切换 `FilterChain` 再对旧实例调用 `plugin.Stopper`。

4. **显式隔离的可选低层 `PacketFilter`（`core/transport`）**：
   - 在 Level 2 `core/transport` 提供 `PacketFilter`、`PacketMatcher`（仅匹配 `protocols` / `directions`）与 `PacketFilterChain`（未配置时零包装、零开销），由 `filters.packet` 独立配置。
   - `Server.servePacketStream` 在读取报文收到显式业务级 `*errors.Error`（而非 `io.EOF` / 取消）时，尽力经 `EncodeResponse` 返回规范协议错误响应，避免粗暴断连。

## 备选方案

- **独立创建与 `Interceptor` 并行的 `Filter` 运行时链**：会造成同一套治理逻辑维护两份签名、执行顺序混乱，故否决。
- **复用 `Filter` 处理未解码原始报文**：会导致大量业务中间件误作用于心跳帧或缺少 `Method`/`Body` 触发空指针或语义混淆，故拆分为独立的低层 `transport.PacketFilter`。

## 影响与约束

- `core/pipeline`（Level 2）可合法引入 `core/contract`（Level 0）与 `core/naming`（Level 1），仍严禁引入 `core/transport`、`core/protocol` 及以上层级。
- `core/config` 支持 `filters.<stage>` 的对象/数组动态热更路径与 `--set filters.server[0]...` 数组下标归一化。
- `App.Inspect()` 与 `/introspect/manifest` 必须暴露实际生效的 `Filters` 与 `PacketFilters` 编排快照。
