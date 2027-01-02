# Argos 文档中心

欢迎来到 **Argos** 文档中心。本索引按**角色视角**组织，无论你是开发业务的微服务工程师、构建新协议的框架扩展者，还是在仓内协同编写或运维服务的 AI Agent，都可以直接定位到精准上下文。

> 项目总览：[中文 README](../README.md) · [English README](../README.en.md)

---

## 按角色快速导航

| 你的角色 / 目标 | 推荐阅读顺序 |
| :--- | :--- |
| **业务服务开发者**（写 RPC / REST / MCP / MQ 服务、配置治理与测试） | 1. [开发者实战手册](developer-guide.md) → 2. [核心接口与插件速查](api-reference.md) → 3. [可运行示例目录](../examples/) |
| **DDD 业务架构开发者**（领域隔离、`errmap`、CQRS、边界守护） | 1. [开发者实战手册 §4（DDD 分层）](developer-guide.md#4-ddd--六边形业务分层指南) → 2. [examples/ddd_order/](../examples/ddd_order/) → 3. [`errmap` 源码](../plugin/governance/errmap/errmap.go) |
| **协议与插件扩展者**（自研 Transport / Framer / Codec / Filter） | 1. [核心接口与插件速查](api-reference.md) → 2. [协议自由组装蓝图](protocol-composition.md) → 3. [插件体系与零配置](plugin-and-config.md) → 4. [测试与一致性门禁](testing-and-acceptance.md) |
| **AI Coding Agent / 运维 Agent** | 1. [AGENTS.md（工程硬约束）](../AGENTS.md) → 2. [AI Agent 上下文手册](agent-context.md) → 3. [CLI 与契约规范](contract-and-agent-dx.md) |
| **架构评审与设计溯源** | 1. [总体架构](architecture.md) → 2. [治理·可观测·安全](governance-observability-security.md) → 3. [ADR 决策记录索引](adr/README.md) |

---

## 全量文档清单

| 文档 | 定位与覆盖内容 |
| :--- | :--- |
| **[AGENTS.md](../AGENTS.md)** | 面向人类开发者与 Coding Agent 的 6 条架构红线、编码规范与提交前必检清单 |
| **[developer-guide.md](developer-guide.md)** | **端到端开发手册**：心智模型、单端口多协议、DDD 分层与 `errmap`、Filter/PacketFilter、零配置与热更新、插件扩展与高频避坑清单 |
| **[api-reference.md](api-reference.md)** | **接口与包速查**：`core/`（L0–L5）全部导出类型/接口、`plugin/` 根模块与嵌套扩展子模块、`testing/argostest` 套件完整索引 |
| **[agent-context.md](agent-context.md)** | **AI Agent 专用上下文指南**：按任务路由的最小必读文件表、5 套开发/排障 SOP Playbook、CLI `--json` 契约与退出码 |
| **[architecture.md](architecture.md)** | 四层架构、运行时容器全景图、核心设计原则、L0 → L5 无环包依赖图、运行期调用数据流与 17 模块 Monorepo 结构 |
| **[protocol-composition.md](protocol-composition.md)** | 两级显式流模型、两阶段解码、6 组参考协议栈总览矩阵与线级组装蓝图（TCP Binary、HTTP/REST+SSE、MCP、原生 gRPC/Web、Connect/WS、CloudEvents MQ） |
| **[plugin-and-config.md](plugin-and-config.md)** | `plugin.Descriptor`、Kahn 拓扑 DAG 生命周期、配置优先级覆盖与 `static`/`dynamic` 热更新规则 |
| **[contract-and-agent-dx.md](contract-and-agent-dx.md)** | Canonical IR、零反射 `ParamBinder`/`Validator`、MCP 暴露默认规则与 `argos` CLI 规范 |
| **[governance-observability-security.md](governance-observability-security.md)** | 命名与负载均衡、Client/Server 拦截器推荐顺序、OTel 全信号、`/introspect/*` 自省与 mTLS/JWT/RBAC/Redact 安全 |
| **[testing-and-acceptance.md](testing-and-acceptance.md)** | `testing/argostest` 测试基础设施、全仓验证命令、四向官方黑盒互通（`test/interop/`）、`test/bench` 性能基准实测基线与 M0–M4 交付验收矩阵 |
| **[adr/README.md](adr/README.md)** | 架构决策记录（ADR-0001 ~ ADR-0015）总览 |
