module github.com/argos-io/argos/test/interop

go 1.27

require (
	connectrpc.com/connect v1.21.1
	github.com/argos-io/argos/core v0.0.0
	github.com/argos-io/argos/plugin v0.0.0
	github.com/argos-io/argos/plugin/codec/proto v0.0.0
	github.com/argos-io/argos/plugin/transport/kafka v0.0.0
	github.com/argos-io/argos/plugin/transport/nats v0.0.0
	github.com/argos-io/argos/plugin/transport/ws v0.0.0
	github.com/argos-io/argos/testing/argostest v0.0.0
	github.com/coder/websocket v1.8.16
	github.com/nats-io/nats-server/v2 v2.15.3
	github.com/nats-io/nats.go v1.56.0
	github.com/twmb/franz-go v1.22.4
	github.com/twmb/franz-go/pkg/kfake v0.0.0-20261211165111-71d1224d973d
	google.golang.org/grpc v1.86.0
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/antithesishq/antithesis-sdk-go v0.9.0-default-no-op // indirect
	github.com/google/go-tpm v0.9.8 // indirect
	github.com/klauspost/compress v1.20.5 // indirect
	github.com/minio/highwayhash v1.0.4 // indirect
	github.com/nats-io/jwt/v2 v2.8.3 // indirect
	github.com/nats-io/nkeys v0.4.17 // indirect
	github.com/nats-io/nuid v1.0.1 // indirect
	github.com/pierrec/lz4/v4 v4.1.34 // indirect
	github.com/twmb/franz-go/pkg/kmsg v1.15.2 // indirect
	golang.org/x/crypto v0.58.0 // indirect
	golang.org/x/net v0.60.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.43.0 // indirect
	golang.org/x/time v0.16.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260921155816-b14227669459 // indirect
)

replace (
	github.com/argos-io/argos/core => ../../core
	github.com/argos-io/argos/plugin => ../../plugin
	github.com/argos-io/argos/plugin/codec/proto => ../../plugin/codec/proto
	github.com/argos-io/argos/plugin/transport/kafka => ../../plugin/transport/kafka
	github.com/argos-io/argos/plugin/transport/nats => ../../plugin/transport/nats
	github.com/argos-io/argos/plugin/transport/ws => ../../plugin/transport/ws
	github.com/argos-io/argos/testing/argostest => ../../testing/argostest
)
