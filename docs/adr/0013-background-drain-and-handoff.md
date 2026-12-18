# ADR-0013：后台排空、请求所有权与 MQ 结算移交

状态：Accepted。补充 ADR-0011、ADR-0012。

## 背景

Handler 返回并不表示其派生任务完成。仅入内存队列即返回成功会导致自动 Ack；只在 Stop 中排空任务则可能发现托管 Client 已关闭。并发 Handler 也不能保证入队顺序与线序相同。

## 决策

- App 在 Server 排空后自动匹配插件的 `Drain(context.Context) error`，按逆拓扑共享剩余时间预算，再关闭托管 Client、工厂 Filter 并逆序 Stop。升级需检查同名方法。启动回滚不执行业务 Drain。Drain 不负责释放依赖。
- 消息和会话为借用；Clone 不深拷贝 Body 或延长资源寿命。普通 PacketStream 的已准入请求可用现有并发上限 1 串行处理；不改变 Mux 准入或 Peer 响应路径，不引入 Actor、Executor 或全局调度状态。
- 不扩充 Delivery 必选方法。Transport 通过 DeferredDeliverySource 声明能力；Server 只在显式开启的 OneWay 请求中接受预留。强类型入口放在 server.DeferDelivery，避免 L0 message 反向依赖 Server 或引入同层错误码依赖。Worker 等待整条调用链成功，随后独占结算。失败撤销预留；已过期或已撤销的交付不主动结算。
- 保留请求的 Server 和连接在途计数，但释放 Handler 并发槽；不另建无界等待队列。Server 必须在关闭消费资源之前等待句柄。对于已发出的操作，取消不保证 Broker 没有收到请求。
- Kafka Group 绑定分区窗口，提交失败保留该记录的水位缺口，后续 Ack 不得越过；JetStream 不自动续期。超时不重发、不确认，代价是分区可能阻塞或发生重复投递，不提供 exactly-once。Core NATS 和无分组 Kafka 不支持可靠移交。

## 验证

生命周期、单并发顺序、两阶段激活、冲突结算、预算及排空使用 synctest；Kafka kfake 和内嵌 JetStream 复用 argostest.VerifyDeferredDelivery。详细接入见[开发指南](../developer-guide.md#异步处理与消息结算)。
