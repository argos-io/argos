# Argos AI Agent 上下文与协作手册

本文档面向在本仓库工作的 **AI Coding Agent** 与 **运维/测试 Agent**，用于以最小上下文消耗精准定位文件、遵守架构红线、按标准流程完成研发并执行机器可读验收。

> 开始任何编码任务前，请先阅读 [AGENTS.md](../AGENTS.md) 中的 6 条核心架构不变量。

---

## 1. 最小上下文加载路由表（避免无效读盘）

根据当前任务类型，**优先仅加载对应行给出的文件**：

| 任务类型 | 必读上下文与接口文件 | 黄金参考实现 |
| :--- | :--- | :--- |
| **新增/修改 RPC/HTTP/MCP/MQ 接口** | `docs/contract-and-agent-dx.md`、`core/contract/contract.go`、`core/server/server.go`、`core/client/client.go`、`plugin/codec/mcp/elicitation.go` | `examples/multiprotocol/main.go`、`schema/` |
| **搭建或修改 DDD 业务服务** | `docs/developer-guide.md` §4、`plugin/governance/errmap/errmap.go`、`core/errors/errors.go` | `examples/ddd_order/` |
| **编写或编排 Filter / PacketFilter** | `core/pipeline/pipeline.go`、`core/pipeline/filter.go`、`core/transport/packet_filter.go`、`docs/adr/0008-configurable-filter-and-packet-filter.md` | `core/app/filter_test.go`、`plugin/security/apikey/apikey.go` |
| **新增或修改 Transport / Framer / Codec** | `docs/api-reference.md`、`docs/protocol-composition.md`、`core/transport/transport.go`、`core/codec/codec.go`、`core/protocol/protocol.go`、`docs/adr/0015-mcp-elicitation-bidirectional-and-hashed-apikeys.md`、`testing/argostest/conformance.go` | `plugin/transport/ws/`、`plugin/codec/connect/` |
| **配置 Schema / 热更新 / Admin 自省** | `docs/plugin-and-config.md`、`core/config/config.go`、`core/app/app.go` | `plugin/admin/admin.go`、`plugin/config/yaml/yaml.go` |
| **修改 `core/` 内核或安全/门禁规则** | `docs/architecture.md`（L0→L5 DAG）、`cmd/argos/internal/cli/cli.go` | `core/*_test.go` |

---

## 2. 硬性工程不变量速查（触犯即失败）

1. **零运行时全局单例**：禁止声明全局 `defaultServer`、`defaultClient` 或可变包级连接池；包级只允许无状态 `Descriptor()` 工厂。
2. **依赖边界门禁**：
   - `core/`、`plugin/`（根 `plugin/go.mod`）、`testing/argostest/`、`schema/`、`plugin/naming/k8s/`、`plugin/naming/etcd/`：**0 第三方 require**；
   - `plugin/codec/proto/`：仅允许 `google.golang.org/protobuf`；
   - `plugin/config/yaml/` 与 `cmd/argos/`：仅允许 `gopkg.in/yaml.v3`（供唯一 YAML 配置解析与 `argos config explain --config` 使用）；
   - `plugin/security/jwt/`：仅允许 `github.com/golang-jwt/jwt/v5`。
3. **禁止引入第三方 RPC 框架与重依赖 Broker 测试库外泄**：除 `test/interop/` 外，任何 `.go` 与 `go.mod` 禁止出现 `google.golang.org/grpc` 或 `connectrpc.com/connect`，也禁止在 `test/interop/` 以外引入 `github.com/nats-io/nats-server/v2` 或 `github.com/twmb/franz-go/pkg/kfake`。
4. **`core/` 严格无环 DAG**：Level 0 → Level 5 只允许向下依赖（仅 `codec→transport`、`server→peer`、`app→plugin` 同层许可例外，详见 [architecture.md](architecture.md)）。
5. **有界传输与解压**：自定义 Framer 与 Compressor 必须执行 `MaxRecvMsgSize`/`MaxSendMsgSize`/`MaxDecompressedSize` 并返回 `errors.CodeResourceExhausted`；原生 `PacketStream` 由 `transport.LimitRecv` 统一兜底。
6. **零环境变量依赖与严格时长**：禁止在框架与插件中读取进程环境变量（含 `ARGOS_*`、`HTTP_PROXY`、`OTEL_*`、`KUBERNETES_SERVICE_*`、`os.ExpandEnv`）或使用全局 HTTP 传输/客户端（`http.DefaultTransport`、`http.DefaultClient`、`http.{Get,Head,Post,PostForm}`，`argos doctor` 自动执行 AST 守卫）；所有时长配置必须带显式单位（如 `"5s"`，`0` 除外）。
7. **DDD 领域隔离（若存在 `internal/domain/`）**：`internal/domain/` 禁止导入 `internal/{application,interfaces,infrastructure}`、`net/http`、`database/sql`、`github.com/argos-io/argos/plugin*` 及 `core/{app,client,protocol,server,transport}`。

---

## 3. 标准操作 Playbooks

### Playbook A：新增业务接口与协议暴露
1. 在 `.proto`（支持 `--import-path` 多文件导入与 `google.protobuf.*` 常用 WKT）或 JSON Schema 定义 `Service` / `Operation`，标注 `side_effect`、`idempotent`、`sensitive` 与 HTTP/MQ 绑定（注：未填写 `side_effect` 且 `idempotent == false` 的操作对 Agent 保守视为潜在破坏性操作，自动标记 `destructiveHint: true` 并在 RBAC 走破坏性保护）。
2. 执行 `go run ./cmd/argos validate --input <schema> [--import-path <dir>] --json` 确认无规则冲突。
3. 执行 `go run ./cmd/argos gen --input <schema> [--import-path <dir>] --out <dir> --pkg <pkg> --json`（Protobuf 实体使用 `--external-types`）。
4. 注册业务实现时，如需单端口暴露多协议，将 `httpjson.NewProtocol()` 置于 `server.WithProtocols(...)` **末尾**，且在注册业务后调用 `mcpProto.BindServer(srv)`。

### Playbook B：新建 DDD 微服务并验证边界
1. 执行 `go run ./cmd/argos init --dir <dir> --name <svc> --layout=ddd --json`。
2. 领域不变量与哨兵错误写在 `internal/domain/<svc>/`，保持纯标准库单测；用例编排写在 `internal/application/<svc>/`。
3. 在 `internal/interfaces/rpc/` 用 `errmap.New(...)` 集中映射领域错误并通过 `app.WithFilters(mapper.Filters()...)` 挂载。
4. 运行 `go run ./cmd/argos doctor --root <dir> --json` 确认 `"ddd_domain_isolation": "pass"`。

### Playbook C：新增协议 / 传输插件并入库
1. 决定是否需要独立嵌套 `go.mod`：零第三方依赖直接放入 `plugin/` 根模块对应域目录下；含外部库则在子目录建 `go.mod` 并加入 `go.work` 与 `.github/workflows/ci.yml`。
2. 务必编写基于 `testing/argostest` 一致性套件（`VerifyByteTransport` / `VerifyPacketTransport` / `VerifyFramer` / `VerifyCodec` / `VerifySerializer` / `VerifyCompressor`）与 `t.Parallel()` 的测试。
3. 若涉及嵌套子模块依赖新增，确保该模块 `go.mod` 与引用方都具备相对 `replace` 指向并能通过 `GOWORK=off go test -C <mod> -race -count=1 ./...`。

### Playbook D：运行时排障与配置溯源
- 排查配置未生效：`go run ./cmd/argos config explain --config <optional.yaml> --set <k=v> --json` 或请求运行中 Admin `GET /introspect/config`（若 Admin 配置了 `Auth`，附带对应凭证头）。
- 排查服务契约与 Tool Schema 投影：`GET /introspect/manifest` 或 `go run ./cmd/argos inspect --addr <admin_addr> [--header key:val] --timeout 10s --json`（在线自省支持 `--timeout` 与 `--header`，离线模式传 `--input <schema>`）。
- 快速冒烟远端服务：`go run ./cmd/argos call --protocol grpc|grpc-web|connect|httpjson|mcp-http|binary --addr <host:port> [--header key:val] --service <svc> --method <meth> --data '<json>' --timeout 10s --json`。

---

## 4. `argos` CLI 机器可读契约

**所有子命令**均支持 `--json`，输出统一信封结构：

```json
{
  "schema_version": "argos.cli/v1",
  "command": "doctor",
  "ok": true,
  "exit_code": 0,
  "data": {},
  "diagnostics": []
}
```

- 确定性退出码：
  - `0`：成功
  - `1`：`ExitInternal`（未分类内部错误或 I/O 失败）
  - `2`：`ExitUsageOrConfig`（参数或配置语法/Schema 错误）
  - `3`：`ExitValidation`（契约校验或 `--check` 代码生成一致性失败）
  - `4`：`ExitCallError`（远端 `argos call` 返回业务/协议错误）
  - `5`：`ExitDoctorFailed`（`argos doctor` 架构/依赖/DDD 边界检查失败）

---

## 5. 变更提交前必跑验收命令

> 注：若宿主机默认 `go` 版本低于 `1.27`，在各命令前加 `GOTOOLCHAIN=go1.27.5`；执行 `GOWORK=off` 测试时亦同。

```bash
# 1. 全仓架构、依赖、包装器与 DDD 边界门禁
go run ./cmd/argos doctor --json

# 2. 工作区 17 模块 vet + 竞态全量测试
go vet \
  ./cmd/argos/... ./core/... ./examples/... \
  ./plugin/... ./plugin/codec/proto/... ./plugin/config/yaml/... \
  ./plugin/naming/etcd/... ./plugin/naming/k8s/... ./plugin/security/jwt/... \
  ./plugin/telemetry/otel/... ./plugin/transport/kafka/... ./plugin/transport/nats/... ./plugin/transport/ws/... \
  ./schema/... ./test/bench/... ./test/interop/... ./testing/argostest/...

go test -race -timeout=180s -count=1 \
  ./cmd/argos/... ./core/... ./examples/... \
  ./plugin/... ./plugin/codec/proto/... ./plugin/config/yaml/... \
  ./plugin/naming/etcd/... ./plugin/naming/k8s/... ./plugin/security/jwt/... \
  ./plugin/telemetry/otel/... ./plugin/transport/kafka/... ./plugin/transport/nats/... ./plugin/transport/ws/... \
  ./schema/... ./test/bench/... ./test/interop/... ./testing/argostest/...

# 3. 独立模块隔离测试（GOWORK=off，覆盖全仓 17 个模块）
for d in \
  cmd/argos core examples plugin \
  plugin/codec/proto plugin/config/yaml plugin/naming/etcd plugin/naming/k8s \
  plugin/security/jwt plugin/telemetry/otel \
  plugin/transport/kafka plugin/transport/nats plugin/transport/ws \
  schema test/bench test/interop testing/argostest; do
  GOWORK=off go test -C "$d" -race -count=1 ./... || exit 1
done

# 4. 性能基准冒烟
go test -run=^$ -bench=. -benchmem -benchtime=200ms ./test/bench/...
```
