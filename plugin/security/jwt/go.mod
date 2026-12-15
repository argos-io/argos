module github.com/argos-io/argos/plugin/security/jwt

go 1.27

require (
	github.com/argos-io/argos/core v0.0.0
	github.com/argos-io/argos/plugin v0.0.0
	github.com/golang-jwt/jwt/v5 v5.4.0
)

replace (
	github.com/argos-io/argos/core => ../../../core
	github.com/argos-io/argos/plugin => ../..
	github.com/argos-io/argos/testing/argostest => ../../../testing/argostest
)
