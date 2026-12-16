package sse_test

import (
	"bytes"
	"testing"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/framer/sse"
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

// TestSSECarriageReturnInjection verifies lone CR in event/id/data cannot
// inject fields or terminate the event early.
func TestSSECarriageReturnInjection(t *testing.T) {
	t.Parallel()
	f := sse.Framer{}
	var buf bytes.Buffer
	in := &transport.Packet{
		Attrs:   map[string]string{"sse.event": "a\rdata: evil", "sse.id": "1\r\rid: 2"},
		Payload: []byte("x\ry\r\nz"),
	}
	if err := f.WritePacket(&buf, in, 4096); err != nil {
		t.Fatalf("WritePacket: %v", err)
	}
	if bytes.ContainsRune(buf.Bytes(), '\r') {
		t.Fatalf("encoded SSE must not contain CR: %q", buf.String())
	}
	out, err := f.ReadPacket(&buf, 4096)
	if err != nil {
		t.Fatalf("ReadPacket: %v", err)
	}
	if out.Attrs["sse.event"] != "a data: evil" || out.Attrs["sse.id"] != "1  id: 2" {
		t.Fatalf("unexpected attrs: %+v", out.Attrs)
	}
	if string(out.Payload) != "x\ny\nz" {
		t.Fatalf("unexpected payload: %q", out.Payload)
	}
}

// TestSSEReaderLoneCRTerminatesLine verifies a foreign peer using lone CR line
// terminators is parsed per spec instead of smuggling text into a field value.
func TestSSEReaderLoneCRTerminatesLine(t *testing.T) {
	t.Parallel()
	in := bytes.NewBufferString("event: a\rdata: x\r\ndata: y\r\r")
	out, err := sse.Framer{}.ReadPacket(in, 4096)
	if err != nil {
		t.Fatalf("ReadPacket: %v", err)
	}
	if out.Attrs["sse.event"] != "a" || string(out.Payload) != "x\ny" {
		t.Fatalf("unexpected packet: attrs=%+v payload=%q", out.Attrs, out.Payload)
	}
}

// TestSSEDefaultLimits verifies maxBytes <= 0 selects the transport defaults on
// both read and write instead of being unbounded.
func TestSSEDefaultLimits(t *testing.T) {
	t.Parallel()
	big := bytes.Repeat([]byte("a"), transport.DefaultMaxSendMsgSize+1)
	err := sse.Framer{}.WritePacket(&bytes.Buffer{}, &transport.Packet{Payload: big}, 0)
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("write: expected RESOURCE_EXHAUSTED, got %v", err)
	}
	in := append([]byte("data: "), bytes.Repeat([]byte("a"), transport.DefaultMaxRecvMsgSize)...)
	_, err = sse.Framer{}.ReadPacket(bytes.NewReader(in), 0)
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("read: expected RESOURCE_EXHAUSTED, got %v", err)
	}
}
