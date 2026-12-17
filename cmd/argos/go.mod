module github.com/argos-io/argos/cmd/argos

go 1.27

require (
	github.com/argos-io/argos/core v0.0.0
	github.com/argos-io/argos/plugin v0.0.0
	github.com/argos-io/argos/plugin/config/yaml v0.0.0
	github.com/argos-io/argos/schema v0.0.0
)

require gopkg.in/yaml.v3 v3.0.1 // indirect

replace (
	github.com/argos-io/argos/core => ../../core
	github.com/argos-io/argos/plugin => ../../plugin
	github.com/argos-io/argos/plugin/config/yaml => ../../plugin/config/yaml
	github.com/argos-io/argos/schema => ../../schema
	github.com/argos-io/argos/testing/argostest => ../../testing/argostest
)
