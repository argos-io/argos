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

func TestSSEKeepaliveResetAndCommentLineBound(t *testing.T) {
	t.Parallel()

	f := sse.Framer{}
	// 200 keepalive comment/blank lines (> 1600 bytes total) before a small event
	// must succeed under maxBytes=32 because idle keepalives reset totalRead.
	var stream bytes.Buffer
	for range 200 {
		stream.WriteString(": ping\r\n\n")
	}
	stream.WriteString("data: ok\n\n")

	pkt, err := f.ReadPacket(&stream, 32)
	if err != nil {
		t.Fatalf("expected keepalives to not exhaust maxBytes, got %v", err)
	}
	if string(pkt.Payload) != "ok" {
		t.Fatalf("unexpected payload after keepalives: %q", pkt.Payload)
	}

	// Single oversized comment line must still fail with CodeResourceExhausted.
	oversizedComment := append([]byte(": "), bytes.Repeat([]byte("x"), 64)...)
	_, err = f.ReadPacket(bytes.NewReader(oversizedComment), 32)
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted on oversized comment line, got %v", err)
	}

	// WritePacket must enforce maxBytes consistently on the wire-framed SSE size
	// without writing partial bytes.
	var out bytes.Buffer
	err = f.WritePacket(&out, &transport.Packet{Payload: bytes.Repeat([]byte("\n"), 20)}, 64)
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted on expanded multi-line SSE frame, got %v", err)
	}
	if out.Len() != 0 {
		t.Fatalf("expected zero partial bytes written on RESOURCE_EXHAUSTED, got %d", out.Len())
	}
}
