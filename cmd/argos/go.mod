module github.com/argos-io/argos/cmd/argos

go 1.27

require (
	github.com/argos-io/argos/core v0.0.0
	github.com/argos-io/argos/plugin v0.0.0
	github.com/argos-io/argos/schema v0.0.0
)

replace (
	github.com/argos-io/argos/core => ../../core
	github.com/argos-io/argos/plugin => ../../plugin
	github.com/argos-io/argos/schema => ../../schema
	github.com/argos-io/argos/testing/argostest => ../../testing/argostest
)
