module github.com/argos-io/argos/examples

go 1.27

require (
	github.com/argos-io/argos/core v0.0.0
	github.com/argos-io/argos/plugin/config/yaml v0.0.0
	github.com/argos-io/argos/plugin/std v0.0.0
	github.com/argos-io/argos/testing/argostest v0.0.0
)

require gopkg.in/yaml.v3 v3.0.1 // indirect

replace (
	github.com/argos-io/argos/core => ../core
	github.com/argos-io/argos/plugin/config/yaml => ../plugin/config/yaml
	github.com/argos-io/argos/plugin/std => ../plugin/std
	github.com/argos-io/argos/testing/argostest => ../testing/argostest
)
