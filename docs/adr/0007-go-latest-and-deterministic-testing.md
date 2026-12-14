# ADR-0007：采用 Go 1.27 Latest 与确定性测试门禁

- **状态**：Accepted
- **日期**：2026-12-14

## 背景

网络与消息处理框架大量涉及并发时序控制（级联超时、指数退避重试、熔断半开冷却窗、心跳保活、优雅停机排空）。传统基于真实时钟与 `time.Sleep` 的测试不仅运行缓慢，且在 CI 高负载环境下极易产生偶发抖动（Flaky Tests）。同时，原生实现 gRPC 与 Connect RPC 也高度依赖标准库现代 HTTP/2 与流控制特性。

## 决策

1. **采用 Go 最新稳定版（Go 1.27+，`go1.27.5`）**：
   - `go.work` 与全部子模块 `go.mod` 统一基线至 `go 1.27`；
   - 原生利用 Go 1.27 标准库 `net/http`（`http.Protocols` 统一配置 HTTP/1.1 / HTTP/2 / 明文 `h2c`、`ResponseController` 全双工流式 Flush 与 Trailers 支持）、Green Tea 默认 GC（降低小信封对象分配暂停）、以及 `new(expr)` 等语言特性。
2. **强制使用 `testing/synctest` 消除时序抖动**：
   - 所有超时、重试、熔断、限流、心跳、停机排空测试统一纳入 `synctest.Test` 虚拟时钟气泡中执行，实现毫秒级、100% 确定性验证。
3. **四层验证门禁**：
   - `argostest` 内存传输与四大协议一致性套件（Conformance Suite）；
   - 正交替换矩阵测试（0 业务代码修改）；
   - `go test -race ./...` + `t.Parallel()` 多 `app.App` 并发验证；
   - `test/interop/` 与官方 `grpc-go` / `connect-go` 的四向黑盒互通测试。

## 备选方案

- **锁定较旧版本（如 Go 1.22 / 1.24）**：会缺失标准化的 `testing/synctest`、现代 `http.Protocols` h2c 简化配置与默认 Green Tea GC 收益；由于 Argos 是全新项目，无历史版本包袱，直接选用 `go latest` 收益最大。

## 影响与约束

- 进入 M1 编码实施前，需先将本地与 CI 构建镜像的 Go 工具链升级至最新 `go1.27.5`（当前环境预装为 `go1.24.3`）。
- 详见 [测试与验收门禁](../testing-and-acceptance.md)。
