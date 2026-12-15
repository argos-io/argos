module github.com/argos-io/argos/plugin/naming/k8s

go 1.27

require (
	github.com/argos-io/argos/core v0.0.0
	github.com/argos-io/argos/plugin v0.0.0
)

replace (
	github.com/argos-io/argos/core => ../../../core
	github.com/argos-io/argos/plugin => ../..
	github.com/argos-io/argos/testing/argostest => ../../../testing/argostest
)
