# ADR-0005：零配置文件一等公民与单一 YAML 格式

- **状态**：Accepted
- **日期**：2026-12-14

## 背景

许多框架强制依赖复杂的配置文件才能启动，不仅增加了简单工具/Agent 脚本的心智负担，也容易导致“配置格式碎片化”（同时混用 JSON、YAML、TOML）及外部解析库渗透进核心内核。

## 决策

1. **零配置文件一等公民与零环境变量依赖**：任何 Argos 服务与客户端不得强制要求提供配置文件，也不得隐式读取进程环境变量（2026-12-15 按 [ADR-0010](0010-zero-env-config-governance-and-protocol-security.md) 修订，移除原 `ARGOS_*` 环境变量层）；必须在无任何配置文件时依靠内置合理默认值、Go Options 与 CLI Flags（含通用 `--set key.path=val`）正常启动运行。
2. **全仓唯一可选配置文件格式：YAML**：
   - 若用户需要通过配置文件集中管理复杂路由、策略或参数，统一且仅支持 `.yaml` / `.yml`（受 16 MiB 体积上限与单文档限制约束）；
   - YAML 解析器严格隔离在独立子模块 `plugin/config/yaml/`，`core/config` 保持 **0 第三方依赖**。
3. **固定优先级与来源溯源**：
   - `Code Defaults < Optional YAML (--config) < CLI Flags (--set / flags) < Explicit Go Overrides`；
   - 通过 `argos config explain --json` 与 `/introspect/config` 透明展示每项配置的最终生效值、来源层级与变更类型（敏感项按 Schema / `MarkSensitive` / 名称启发式自动脱敏）。
4. **明确 `static` 与 `dynamic` 变更边界**：
   - `dynamic` 字段支持热更新并通知实现了 `plugin.Reloader` 的插件（采用活视图 `Decoder` 与尽力语义：单插件失败中止 `Store` 提交，已应用插件不自动回滚）；
   - `static` 字段（如监听地址/底层传输类型）变更在热更新阶段被明确拒绝，避免运行时出现“配置已改但端口未变”的隐性撕裂。

## 备选方案

- **以 JSON 作为唯一配置文件格式**：虽可直接复用标准库，但人类手工编辑长配置时的可读性（无注释、引号繁琐）较差；通过把 YAML 隔离在可选插件模块并允许完全零配置文件启动，兼顾了标准库内核纯粹性与人类编辑体验。

## 影响与约束

- 仓库内不引入 TOML、JSON5 等其他配置文件解析器插件，保持认知与工具链唯一性。
- 详见 [插件与配置设计](../plugin-and-config.md)。
