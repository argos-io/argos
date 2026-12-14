// Package jsoncodec provides a zero-dependency standard-library encoding/json Serializer.
package jsoncodec

import (
	"encoding/json"

	"github.com/argos-io/argos/core/errors"
)

// Serializer implements codec.Serializer using Go's encoding/json.
type Serializer struct{}

func (Serializer) Name() string        { return "json" }
func (Serializer) ContentType() string { return "application/json" }

func (Serializer) Marshal(v any) ([]byte, error) {
	if v == nil {
		return []byte("null"), nil
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, errors.Wrap(errors.CodeInvalidArgument, "json marshal failed", err).
			WithDomain(errors.DomainProtocol)
	}
	return b, nil
}

func (Serializer) Unmarshal(data []byte, v any) error {
	if v == nil {
		return nil
	}
	if len(data) == 0 {
		return nil
	}
	if err := json.Unmarshal(data, v); err != nil {
		return errors.Wrap(errors.CodeInvalidArgument, "json unmarshal failed", err).
			WithDomain(errors.DomainProtocol)
	}
	return nil
}
