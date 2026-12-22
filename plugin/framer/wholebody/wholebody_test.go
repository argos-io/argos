package wholebody_test

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/framer/wholebody"
)

func TestWholeBodyFramer(t *testing.T) {
	t.Parallel()

	// Empty GET body returns one empty packet, then io.EOF.
	f := wholebody.New()
	pkt, err := f.ReadPacket(bytes.NewReader(nil), 1024)
	if err != nil || len(pkt.Payload) != 0 {
		t.Fatalf("expected empty first packet for GET body, got pkt=%+v err=%v", pkt, err)
	}
	if _, err := f.ReadPacket(bytes.NewReader(nil), 1024); err != io.EOF {
		t.Fatalf("expected io.EOF on second read, got %v", err)
	}

	// Oversized read rejected with CodeResourceExhausted.
	f2 := wholebody.New()
	if _, err := f2.ReadPacket(bytes.NewReader(bytes.Repeat([]byte("a"), 128)), 64); errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted on oversized read, got %v", err)
	}

	// Oversized write rejected with CodeResourceExhausted.
	var sink bytes.Buffer
	if err := wholebody.New().WritePacket(&sink, &transport.Packet{Payload: bytes.Repeat([]byte("b"), 128)}, 64); errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted on oversized write, got %v", err)
	}
}

// TestWholeBodyZeroMaxBytesDefaults verifies maxBytes <= 0 selects the
// transport defaults on both read and write.
func TestWholeBodyZeroMaxBytesDefaults(t *testing.T) {
	t.Parallel()
	big := bytes.Repeat([]byte("a"), transport.DefaultMaxRecvMsgSize+1)
	if _, err := wholebody.New().ReadPacket(bytes.NewReader(big), 0); errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("read: expected RESOURCE_EXHAUSTED, got %v", err)
	}
	big = bytes.Repeat([]byte("a"), transport.DefaultMaxSendMsgSize+1)
	if err := wholebody.New().WritePacket(io.Discard, &transport.Packet{Payload: big}, 0); errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("write: expected RESOURCE_EXHAUSTED, got %v", err)
	}
}

type failRW struct{ err error }

func (f failRW) Read([]byte) (int, error)  { return 0, f.err }
func (f failRW) Write([]byte) (int, error) { return 0, f.err }

func TestWholeBodyPreservesErrorCodes(t *testing.T) {
	t.Parallel()
	perm := errors.New(errors.CodePermissionDenied, "nope")
	for _, tc := range []struct {
		err  error
		code errors.Code
	}{
		{context.Canceled, errors.CodeCanceled},
		{context.DeadlineExceeded, errors.CodeDeadlineExceeded},
		{perm, errors.CodePermissionDenied},
	} {
		if _, err := wholebody.New().ReadPacket(failRW{err: tc.err}, 64); errors.CodeOf(err) != tc.code {
			t.Fatalf("read(%v): got %v, want %v", tc.err, err, tc.code)
		}
		if err := wholebody.New().WritePacket(failRW{err: tc.err}, &transport.Packet{Payload: []byte("x")}, 64); errors.CodeOf(err) != tc.code {
			t.Fatalf("write(%v): got %v, want %v", tc.err, err, tc.code)
		}
	}
}
