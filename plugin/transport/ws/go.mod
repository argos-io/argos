module github.com/argos-io/argos/plugin/transport/ws

go 1.27

require (
	github.com/argos-io/argos/core v0.0.0
	github.com/argos-io/argos/plugin/std v0.0.0
	github.com/argos-io/argos/testing/argostest v0.0.0
	github.com/coder/websocket v1.8.16
)

replace (
	github.com/argos-io/argos/core => ../../../core
	github.com/argos-io/argos/plugin/std => ../../std
	github.com/argos-io/argos/testing/argostest => ../../../testing/argostest
)
