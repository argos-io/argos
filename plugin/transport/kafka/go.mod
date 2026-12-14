module github.com/argos-io/argos/plugin/transport/kafka

go 1.27

require (
	github.com/argos-io/argos/core v0.0.0
	github.com/argos-io/argos/plugin/std v0.0.0
	github.com/argos-io/argos/testing/argostest v0.0.0
	github.com/twmb/franz-go v1.22.4
	github.com/twmb/franz-go/pkg/kfake v0.0.0-20261211165111-71d1224d973d
)

require (
	github.com/klauspost/compress v1.20.5 // indirect
	github.com/pierrec/lz4/v4 v4.1.34 // indirect
	github.com/twmb/franz-go/pkg/kmsg v1.15.2 // indirect
)

replace (
	github.com/argos-io/argos/core => ../../../core
	github.com/argos-io/argos/plugin/std => ../../std
	github.com/argos-io/argos/testing/argostest => ../../../testing/argostest
)
