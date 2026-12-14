package ndjson_test

import (
	"testing"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/std/framer/ndjson"
	"github.com/argos-io/argos/testing/argostest"
)

func TestNDJSONConformanceAndNewlineGuard(t *testing.T) {
	t.Parallel()

	f := ndjson.Framer{}
	argostest.VerifyFramer(t, f,
		[]byte(`{"jsonrpc":"2.0","id":1}`),
		[]byte(`{"jsonrpc":"2.0","result":{"ok":true},"id":1}`),
	)

	var discard nopWriter
	err := f.WritePacket(&discard, &transport.Packet{Payload: []byte("line1\nline2")}, 1024)
	if errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected CodeInvalidArgument for embedded newline, got %v", err)
	}
}

type nopWriter struct{}

func (nopWriter) Write(p []byte) (int, error) { return len(p), nil }
