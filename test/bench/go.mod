module github.com/argos-io/argos/test/bench

go 1.27

require (
	github.com/argos-io/argos/core v0.0.0
	github.com/argos-io/argos/plugin/codec/proto v0.0.0
	github.com/argos-io/argos/plugin/std v0.0.0
	github.com/argos-io/argos/testing/argostest v0.0.0
	google.golang.org/protobuf v1.36.12
)

replace (
	github.com/argos-io/argos/core => ../../core
	github.com/argos-io/argos/plugin/codec/proto => ../../plugin/codec/proto
	github.com/argos-io/argos/plugin/std => ../../plugin/std
	github.com/argos-io/argos/testing/argostest => ../../testing/argostest
)
