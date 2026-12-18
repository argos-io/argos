# ADR-0012：运行时资源归属及失败语义

状态：Accepted

## 背景

业务回调的结束不等于传输的结束；虚拟流不等于物理连接；配置草稿和线上状态不能共用可写对象。

## 决策

- `app.WithClient` 借用客户端。只在资源独占时使用 `WithManagedClient`；App 在服务端排空后、插件停止前调用 `Client.Close(ctx)`，释放 Selector 订阅并关闭 Transport。不要重复托管共享的底层资源。
- `transport.AcceptStopper` 是可选能力。TCP 先停止接入，等待已准入请求，再关闭闲置连接并等待连接处理器退出。未实现此能力的传输沿用 Close 路径。
- `transport.MultiplexedServer` 接收物理连接并发上限。Binary Mux 拒绝超额新请求并返回 `RESOURCE_EXHAUSTED`，不阻塞已有流的控制帧；非正数关闭限制。
- Unary 在提交响应头前检查编码结果及发送大小。错误体也超限时，HTTP 仅返回错误状态。流结束帧使用受连接取消约束的独立收尾预算，不复用已退出的超时拦截器上下文。
- Kafka 组订阅和服务端使用相同的分区窗口上限。旧分配的记录不得结算新窗口。自动结算失败记录错误并保留未确认状态；Kafka 超大消息写入 DLQ 失败时持续退避重试，直到成功或消费取消。代价是可能阻塞消费或产生重复投递，业务仍需幂等。
- Filter 和 PacketFilter 只复用同键、同插件、同子配置的实例。子配置变化时新建候选实例，失败不修改原实例，成功后重置该规则的窗口。普通插件的 Reloader 仍按尽力而为语义执行，并非跨插件事务。
- App 根据 Descriptor 顶层字段的显式 `x-mutability` 补齐缺失的字段元数据，保留调用方已有 Schema 和默认值。文件及工厂规则子配置（`NewMapDecoderChecked`）路径规范化后冲突直接报错，提交时不共享草稿的可写层。
- Registry 注册及查询使用独立契约副本。生成客户端通过 `client.WithStreamSpec` 提供流方法及消息工厂，显式注册的操作优先。

## 验证

回归覆盖官方 Connect 客户端、HTTP 超限、无外部 Registry 的生成流客户端、Kafka 重新分配、DLQ 故障、过滤器回滚、Watch、TCP 排空及 Mux 限额。路由末位命中可用 `go test ./core/contract -run '^$' -bench RouteLastMatch -benchmem` 复测。
