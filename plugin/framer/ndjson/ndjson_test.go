package ndjson_test

import (
	"bytes"
	"testing"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/framer/ndjson"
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

// TestZeroMaxBytesDefaultsToBound verifies maxBytes <= 0 is not unbounded.
func TestZeroMaxBytesDefaultsToBound(t *testing.T) {
	t.Parallel()
	line := bytes.Repeat([]byte("a"), transport.DefaultMaxRecvMsgSize+1)
	_, err := ndjson.Framer{}.ReadPacket(bytes.NewReader(line), 0)
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted with maxBytes=0, got %v", err)
	}
}

// TestZeroMaxBytesWriteDefaultsToBound verifies the write side also applies
// transport.DefaultMaxSendMsgSize when maxBytes <= 0.
func TestZeroMaxBytesWriteDefaultsToBound(t *testing.T) {
	t.Parallel()
	big := bytes.Repeat([]byte("a"), transport.DefaultMaxSendMsgSize+1)
	err := ndjson.Framer{}.WritePacket(nopWriter{}, &transport.Packet{Payload: big}, 0)
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted with maxBytes=0, got %v", err)
	}
}
