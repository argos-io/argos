// Package jsonschemadsl parses JSON Schema/contract definitions into schema/ir.Schema.
package jsonschemadsl

import (
	"encoding/json"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/schema/ir"
)

// Parse decodes a JSON contract specification into *ir.Schema.
func Parse(data []byte) (*ir.Schema, error) {
	var s ir.Schema
	if err := json.Unmarshal(data, &s); err != nil {
		return nil, errors.Wrap(errors.CodeInvalidArgument, "failed to parse JSON schema contract", err)
	}
	for _, svc := range s.Services {
		if svc.FullName == "" {
			if s.Package != "" {
				svc.FullName = s.Package + "." + svc.Name
			} else {
				svc.FullName = svc.Name
			}
		}
	}
	return &s, nil
}
