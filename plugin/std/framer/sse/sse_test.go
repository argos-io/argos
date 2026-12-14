package sse_test

import (
	"bytes"
	"testing"

	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/std/framer/sse"
	"github.com/argos-io/argos/testing/argostest"
)

func TestSSEFramerConformance(t *testing.T) {
	t.Parallel()

	f := sse.Framer{}
	argostest.VerifyFramer(t, f,
		[]byte(`{"step":1}`),
		[]byte("line1\nline2"),
		bytes.Repeat([]byte("a"), 512),
	)

	var buf bytes.Buffer
	in := &transport.Packet{
		Attrs:   map[string]string{"sse.event": "progress", "sse.id": "42"},
		Payload: []byte(`{"pct":50}`),
	}
	if err := f.WritePacket(&buf, in, 4096); err != nil {
		t.Fatalf("WritePacket failed: %v", err)
	}
	out, err := f.ReadPacket(&buf, 4096)
	if err != nil {
		t.Fatalf("ReadPacket failed: %v", err)
	}
	if out.Attrs["sse.event"] != "progress" || out.Attrs["sse.id"] != "42" || string(out.Payload) != `{"pct":50}` {
		t.Fatalf("unexpected SSE packet: %+v", out)
	}
}
