package protocodec_test

import (
	"testing"

	"github.com/argos-io/argos/core/errors"
	protocodec "github.com/argos-io/argos/plugin/codec/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestUnpackDetailRejectsEmptyType(t *testing.T) {
	t.Parallel()

	var dst wrapperspb.StringValue
	for _, typ := range []string{"", "   ", "type.googleapis.com/"} {
		err := protocodec.UnpackDetail(errors.Detail{Type: typ}, &dst)
		if errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Fatalf("UnpackDetail(type=%q): want INVALID_ARGUMENT, got %v", typ, err)
		}
	}
}
