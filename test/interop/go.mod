module github.com/argos-io/argos/test/interop

go 1.27

require (
	connectrpc.com/connect v1.21.1
	github.com/argos-io/argos/core v0.0.0
	github.com/argos-io/argos/plugin/codec/proto v0.0.0
	github.com/argos-io/argos/plugin/std v0.0.0
	github.com/argos-io/argos/plugin/transport/ws v0.0.0
	github.com/coder/websocket v1.8.16
	google.golang.org/grpc v1.86.0
	google.golang.org/protobuf v1.36.12
)

require (
	golang.org/x/net v0.60.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
	golang.org/x/text v0.42.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260921155816-b14227669459 // indirect
)

replace (
	github.com/argos-io/argos/core => ../../core
	github.com/argos-io/argos/plugin/codec/proto => ../../plugin/codec/proto
	github.com/argos-io/argos/plugin/std => ../../plugin/std
	github.com/argos-io/argos/plugin/transport/ws => ../../plugin/transport/ws
	github.com/argos-io/argos/testing/argostest => ../../testing/argostest
)
