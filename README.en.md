<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/banner-dark-en.svg" />
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/banner-light-en.svg" />
  <img alt="Argos — Pluggable Go Multi-Protocol & AI Agent Framework" src="docs/assets/banner-light-en.svg" width="100%" />
</picture>

**One contract, one Go codebase — serving human developers, microservice fleets, and AI agents simultaneously.**

*Native gRPC / gRPC-Web, Connect RPC, HTTP/REST + SSE, MCP (2025-11-25), TCP Binary Multiplexing & CloudEvents.*

[![Argos CI](https://github.com/argos-io/argos/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/argos-io/argos/actions/workflows/ci.yml)
[![Go 1.27+](https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go&logoColor=white)](go.work)
[![Core Zero-Dep](https://img.shields.io/badge/Core-0%20Third--Party%20Deps-2ea44f)](docs/architecture.md)
[![Native Protocols](https://img.shields.io/badge/Protocols-gRPC%20%7C%20Connect%20%7C%20REST%20%7C%20MCP%20%7C%20MQ-6f42c1)](docs/protocol-composition.md)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[简体中文](README.md) · **English**

</div>

**Argos** is a universal, pluggable messaging and protocol framework built on **Go 1.27+**. Define your contract (`.proto` / JSON Schema) once and write your business logic once to serve **Connect RPC**, **native gRPC / gRPC-Web**, **HTTP/REST + SSE**, and **MCP (bidirectional AI Agent tool protocol)** on the **same port**, and seamlessly extend to **TCP binary multiplexing** and **CloudEvents asynchronous event buses (NATS / Kafka)**.

---

## Key Features

- **Single-Port Multi-Protocol Delivery**: Register business logic once to serve Connect RPC, native gRPC / gRPC-Web, HTTP/REST + SSE, and `/mcp` concurrently without maintaining separate gateways, routers, or interceptor stacks—and extend effortlessly to TCP binary multiplexing and CloudEvents message queues.
- **Human & AI Agent Dual First-Class DX**: Automatically generate **zero-reflection** Go server/client stubs and **MCP Tool Schema / Annotations** from a single contract; structured errors carry machine-readable `Code`, `Retryable`, and `Remediation` hints; every `argos` CLI subcommand supports `--json` output.
- **Zero-Dependency Stdlib Core, No Heavy RPC Wrappers**: `core/`, the root `plugin/` module, and `testing/argostest/` rely **100% on the Go standard library**. gRPC and Connect RPC are natively assembled over `net/http` (zero imports of `grpc-go` or `connect-go`). Heavy external dependencies are isolated in nested sub-`go.mod` modules pulled in on demand.
- **Zero-Config First, Zero Env Vars, Zero Runtime Singletons**: Launch directly via Go Options and `--set` flags without any config file or process environment variables (optional config supports YAML only). All runtime state is strictly scoped to an explicit `*app.App` container, enabling arbitrarily many concurrently isolated instances within one process.
- **Production Governance, Security & Observability Out of the Box**: Built-in Recovery, Timeout, idempotency-guarded Retry / Hedging, Circuit Breaker, Rate Limiter, mTLS / APIKey (with pre-computed SHA-256 hash support) / JWT (JWKS) / RBAC, automatic PII redaction, `errmap` domain error mapping, OpenTelemetry full-signal tracing, and an isolated, auth-capable Admin introspection server.
- **Evolution-Ready Engineering**: Dual `flat` and `ddd` project scaffolds, deterministic testing utilities in `testing/argostest` (built on `testing/synctest`), and automated architecture and dependency boundary gates via `argos doctor`.

---

## Capability Overview

| Domain | Core Support | Deep Dive |
| :--- | :--- | :--- |
| **Web & Microservice RPC** | Connect RPC (POST/GET/Stream/WS), native gRPC / gRPC-Web (h2c / Trailers-Only), HTTP/REST + SSE | [Protocol Composition](docs/protocol-composition.md) |
| **AI Agent Bidirectional Protocol** | MCP `2025-11-25` (Stdio NDJSON / Streamable HTTP + SSE push), automatic Tool Schema projection, dynamic tool unregistration (`tools/list_changed`), bidirectional `Peer` & `Elicitation` requests | [Contract & Agent DX](docs/contract-and-agent-dx.md) |
| **High-Perf Internal & Async Events** | TCP / TLS / UDS binary out-of-order multiplexing, CloudEvents with explicit `Ack` / `Nack` / `Extend` / `DeadLetter` (NATS / Kafka / MemBus) | [Protocol Composition](docs/protocol-composition.md) |
| **Governance, Security & Observability** | Service discovery (Static / DNS / K8s / Etcd), Breaker / RateLimit / Retry / Hedging, mTLS / APIKey / JWT / RBAC / Redact, OTel, `/introspect/*` | [Governance, Obs & Security](docs/governance-observability-security.md) |
| **Developer & Testing Toolchain** | `argos` CLI (`init` / `gen` / `validate` / `inspect` / `call` / `config` / `doctor`), `testing/argostest` conformance suite, replay & fault injection | [Developer Guide](docs/developer-guide.md) |

---

## Typical Use Cases

| Use Case | How Argos Solves It | Runnable Reference |
| :--- | :--- | :--- |
| **Unified API & Agent Service Gateway** | Serve Connect, native gRPC (h2c), HTTP/REST + SSE, and `/mcp` from one HTTP port; `Unary` operations project into Agent tools automatically | [examples/multiprotocol/](examples/multiprotocol/) |
| **DDD / Hexagonal Core Systems** | Pure `internal/domain` with zero framework coupling, boundary `errmap` error translation, and automated domain isolation via `argos doctor` | [examples/ddd_order/](examples/ddd_order/) |
| **Bidirectional AI Agent Tools & Collaboration** | MCP `2025-11-25` Stdio / Streamable HTTP with dynamic `tools/list_changed` notifications, plus bidirectional `Peer` and `Elicitation` (`form` / `url` modes) letting servers request input, sampling, or send notifications | [docs/protocol-composition.md](docs/protocol-composition.md) |
| **High-Perf Internal RPC & Event-Driven Systems** | TCP binary out-of-order multiplexing + CloudEvents explicit delivery settlement (NATS JetStream / Kafka / MemBus) | [examples/binary_and_mq/](examples/binary_and_mq/) |

---

## 5-Minute Quickstart

Prerequisite: **Go 1.27+** (`toolchain go1.27.5` configured in [go.work](go.work)).

### 1. Run the Single-Port Multi-Protocol Example

Start the example server (port `8080` serves Connect, native gRPC h2c, HTTP/REST + SSE, and MCP simultaneously; `9090` exposes the isolated Admin introspection port):

```bash
go run ./examples/multiprotocol --listen=127.0.0.1:8080 --admin-listen=127.0.0.1:9090
```

In another terminal, send requests using different protocols to the **same `8080` port**:

```bash
# 1) HTTP/REST (path parameter binding + validation)
curl -sS -X POST http://127.0.0.1:8080/v1/orgs/acme/orders \
  -H "Content-Type: application/json" \
  -d '{"item":"argos-book"}'

# 2) Connect RPC (JSON mode)
curl -sS -X POST http://127.0.0.1:8080/acme.order.v1.OrderService/CreateOrder \
  -H "Content-Type: application/json" \
  -H "Connect-Protocol-Version: 1" \
  -d '{"org_id":"acme","item":"argos-book"}'

# 3) MCP Streamable HTTP (auto-projected tool catalog)
curl -sS -X POST http://127.0.0.1:8080/mcp \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}'

# 4) Isolated Admin introspection port
curl -sS http://127.0.0.1:9090/introspect/manifest
```

> Try more runnable examples: `go run ./examples/ddd_order` (DDD + `errmap` + domain events loop) and `go run ./examples/binary_and_mq` (TCP binary multiplexing + CloudEvents delivery settlement).

### 2. Minimal Core Code

```go
// 1. Bind a single business port (enabling HTTP/1.1, HTTP/2, and cleartext h2c)
httpTr, _ := httptransport.Listen("127.0.0.1:8080", httptransport.WithProtocols(true, true, true))
mcpProto := mcp.NewStreamableHTTPProtocol(mcp.WithServerInfo("orders-svc", "1.0.0"))

srv := server.New(
    server.WithTransports(httpTr),
    server.WithProtocols(
        grpccodec.NewProtocol(),
        connectcodec.NewProtocol(),
        mcpProto,
        httpjson.NewProtocol(), // REST/SSE fallback matcher must be placed last
    ),
)

// 2. Register business logic once; share across all four protocols unchanged
_ = server.RegisterTypedUnary(srv, &contract.Operation{
    Service:     "acme.order.v1.OrderService",
    Name:        "CreateOrder",
    Description: "Create an order across Connect, gRPC, REST, and MCP",
    Pattern:     contract.PatternUnary,
    Idempotent:  true,
    HTTP:        &contract.HTTPBinding{Method: "POST", Path: "/v1/orgs/{org_id}/orders"},
}, createOrderHandler)

mcpProto.BindServer(srv)
application := app.New(app.WithName("orders"), app.WithServers(srv))
_ = application.Start(ctx)
```

### 3. Scaffold & Generate with the `argos` CLI

```bash
# Initialize a new project (--layout=flat for lightweight layout or --layout=ddd for layered layout)
go run ./cmd/argos init --dir /tmp/my-order-svc --name orders --layout=ddd --json

# Validate the contract and generate zero-reflection code + MCP Tool Schema
go run ./cmd/argos validate --input ./proto/order.proto --json
go run ./cmd/argos gen --input ./proto/order.proto --out ./gen/orderv1 --pkg orderv1 --json

# Run architecture & engineering gates (dependency boundaries / no RPC wrappers / core DAG / DDD isolation)
go run ./cmd/argos doctor --json
```

---

## Performance & Interoperability Highlights

- **Zero-Reflection Hot Path**: `ParamBinder` and `Validator` measure `~104 ns/op`, `0 B/op`, `0 allocs/op`; filter chain dispatch measures `~307 ns/op`, `48 B/op`.
- **Official Black-Box Interop**: Native gRPC / gRPC-Web and Connect RPC pass four-way cross-interop tests against official `grpc-go` and `connect-go` in `test/interop/`, alongside Connect-WS and embedded NATS/Kafka integration suites.
- **Automated Repo-Wide Gates**: All 17 modules pass `go vet`, `go test -race`, standalone `GOWORK=off` isolation tests, and `argos doctor`.

See [docs/testing-and-acceptance.md](docs/testing-and-acceptance.md) for full benchmark baselines, conformance suites, verification commands, and the M0–M4 acceptance matrix.

---

## Documentation

> Note: Deep-dive design docs under `docs/` and `AGENTS.md` are currently authored in Chinese (with Go APIs, CLI commands, and code examples in English).

| Document | Description |
| :--- | :--- |
| **[docs/README.md](docs/README.md)** | Full documentation index routed by developer role |
| **[docs/developer-guide.md](docs/developer-guide.md)** | End-to-end practical guide: mental model, single-port composition, DDD + `errmap`, Filter/PacketFilter, extensions & pitfalls |
| **[docs/api-reference.md](docs/api-reference.md)** | Complete exported symbol index for `core/` (L0–L5), `plugin/` root & nested submodules, and `testing/argostest` |
| **[docs/architecture.md](docs/architecture.md)** | Four-layer architecture, runtime container diagrams, core design principles, acyclic DAG & 17-module monorepo layout |
| **[docs/protocol-composition.md](docs/protocol-composition.md)** | Six reference protocol stacks and wire-level blueprints (Binary, REST/SSE, MCP, native gRPC/Web, Connect/WS, MQ) |
| **[docs/plugin-and-config.md](docs/plugin-and-config.md)** | Static plugin model, Kahn topological DAG lifecycle, zero-config precedence & `static`/`dynamic` hot reload |
| **[docs/contract-and-agent-dx.md](docs/contract-and-agent-dx.md)** | Canonical IR, dual codegen modes, MCP exposure defaults & `argos` CLI contract |
| **[docs/governance-observability-security.md](docs/governance-observability-security.md)** | Naming & load balancing, interceptor order, OTel signals, `/introspect/*` & mTLS/APIKey/JWT/RBAC/Redact |
| **[docs/testing-and-acceptance.md](docs/testing-and-acceptance.md)** | `testing/argostest`, repo-wide verification commands, official black-box interop, `test/bench` baselines & M0–M4 matrix |
| **[docs/adr/README.md](docs/adr/README.md)** | Architecture Decision Records index (ADR-0001 ~ ADR-0015) |
| **[AGENTS.md](AGENTS.md)** · **[docs/agent-context.md](docs/agent-context.md)** | Hard architecture guardrails, context routing table & CLI `--json` contract for AI coding / ops agents |

---

## License & Contributing

- **License**: Released under the [MIT License](LICENSE).
- **Contributing**: Before opening an Issue or Pull Request, please read the org-wide [CONTRIBUTING guide](https://github.com/argos-io/.github/blob/main/CONTRIBUTING.md) and [AGENTS.md](AGENTS.md).
- **Security**: Please do not disclose security vulnerabilities in public Issues; see the [SECURITY policy](https://github.com/argos-io/.github/blob/main/SECURITY.md).
