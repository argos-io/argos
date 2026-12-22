module github.com/argos-io/argos/plugin/transport/nats

go 1.27

require (
	github.com/argos-io/argos/core v0.0.0
	github.com/nats-io/nats.go v1.56.0
)

require (
	github.com/klauspost/compress v1.20.4 // indirect
	github.com/nats-io/nkeys v0.4.17 // indirect
	github.com/nats-io/nuid v1.0.1 // indirect
	golang.org/x/crypto v0.58.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
)

replace (
	github.com/argos-io/argos/core => ../../../core
	github.com/argos-io/argos/plugin => ../..
	github.com/argos-io/argos/testing/argostest => ../../../testing/argostest
)
