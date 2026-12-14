# ADR-0003：原生组装 gRPC 与 Connect RPC（零外部 RPC 框架包装）

- **状态**：Accepted
- **日期**：2026-12-14

## 背景

若仅通过包装 `google.golang.org/grpc` 或 `connectrpc.com/connect` 来支持这两类主流 RPC 协议，会违背 Argos “通过 `DSL + Codec + Transport` 自由组装任意协议”的核心目标——不仅会导致引入双套独立的连接池、拦截器、TLS 和服务治理栈，还无法在同一端口统一调度与复用 Argos 的可观测与治理体系。

## 决策

1. **零框架包装硬约束**：全仓所有运行时与插件模块**严禁引入** `google.golang.org/grpc` 与 `connectrpc.com/connect`。
2. **基于 Argos 原语 + Go 1.27 标准库原生组装**：
   - 共用 `plugin/std/transport/http`（利用 Go 1.27 原生 `http.Protocols` 开启 HTTP/1.1 + HTTP/2 + 可选明文 `h2c`、`ResponseController` 全双工与即时 `Flush`、`http.TrailerPrefix` 与 `Trailers-Only`）；
   - 共用 `core/protocol/envelope5` 5 字节信封 Framer（gRPC 使用 `bit0` 压缩位，gRPC-Web 额外支持 `bit7` `0x80` 尾帧，Connect Streaming 额外支持 `bit1` `0x02` `EndStreamResponse`）与 `core/protocol/binmeta`（`-bin` Base64 头）；
   - 共用 `codec.Registry` 逐请求动态协商 `proto` / `protojson`（由 `plugin/codec/proto` 提供，确保 Connect JSON & gRPC JSON 符合 Proto3 JSON 严格规范；同时提供 RPC Preset/Bundle 辅助函数与 `protoc-gen-go` 生成的 `.pb.go` 消息类型配合，实现一行完成常见装配）与 `gzip` / `identity`；
   - `core/errors` 的 16 个规范错误码与 `[]errors.Detail` 对齐 gRPC `google.rpc.Status` 与 Connect `Error.details`，`plugin/std/codec/grpc` 内置零依赖最小 Protobuf Wire 编解码器确保即便不挂 `plugin/codec/proto` 也能无损透传标准错误详情；
   - Connect Unary GET 严格校验 IR 方法声明 `idempotent = true`；Client `http` 传输强制 `DisableCompression: true` 并对流式请求使用 `io.Pipe()` + 异步 `Do()` 消除流式握手死锁；
   - `core` 通过可选扩展接口按需增强流式/多模式能力而不污染基础 `EnvelopeCodec` 签名：包括 `protocol.HeadFramerProvider`（按 `StreamHead` 动态选择 Framer，区分 Connect Unary `wholebody` 与 Streaming `envelope5`）、`codec.StreamHeadResolver`、`codec.StreamFinalizer`、`codec.StreamEOFHandler`、`codec.StreamHeadPreparer`，以及 `transport.Packet.Extra` 和 `transport.WithStreamHead`/`StreamHeadFromContext`。
3. **官方黑盒互通测试作为唯一裁决标准**：
   - 仅在 `test/interop/` 测试模块中引入官方 `google.golang.org/grpc` 与 `connectrpc.com/connect`，构建四向全场景黑盒互通测试矩阵验证协议 100% 保真。

## 备选方案

- **包装 `grpc-go` / `connect-go` 为传输插件**：实现快但丧失对底层 HTTP/2 连接、拦截器、错误模型与单端口多协议协商的统一掌控，且造成重依赖膨胀，故否决。

## 影响与约束

- `plugin/std/codec/grpc` 与 `plugin/std/codec/connect` 需严格遵循官方 Wire 规范并在 CI 中接受 `test/interop/` 的自动化黑盒验证。
- 详见 [协议组装蓝图](../protocol-composition.md) 与 [测试与验收门禁](../testing-and-acceptance.md)。
