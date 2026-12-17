package jsoncodec_test

import (
	"testing"

	"github.com/argos-io/argos/core/errors"
	jsoncodec "github.com/argos-io/argos/plugin/codec/json"
	"github.com/argos-io/argos/testing/argostest"
)

type samplePayload struct {
	Name  string   `json:"name"`
	Count int      `json:"count"`
	Tags  []string `json:"tags"`
}

func TestJSONSerializerConformance(t *testing.T) {
	t.Parallel()

	ser := jsoncodec.Serializer{}
	sample := &samplePayload{
		Name:  "argos-json",
		Count: 7,
		Tags:  []string{"native", "zero-dep"},
	}

	argostest.VerifySerializer(
		t,
		ser,
		sample,
		func() any { return &samplePayload{} },
		func(t *testing.T, got any) {
			p := got.(*samplePayload)
			if p.Name != sample.Name || p.Count != sample.Count || len(p.Tags) != len(sample.Tags) {
				t.Fatalf("decoded payload mismatch: got %+v want %+v", p, sample)
			}
		},
	)

	var out samplePayload
	if err := ser.Unmarshal([]byte(`{"broken":`), &out); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected CodeInvalidArgument on malformed JSON, got %v", err)
	}
}
