package lengthprefixed_test

import (
	"bytes"
	"context"
	stderrors "errors"
	"io"
	"testing"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/framer/lengthprefixed"
	"github.com/argos-io/argos/testing/argostest"
)

func TestLengthPrefixedConformance(t *testing.T) {
	t.Parallel()

	f := lengthprefixed.Framer{}
	argostest.VerifyFramer(t, f, []byte{}, []byte("argos"), bytes.Repeat([]byte{0x42}, 8192))

	// Truncated header or huge header rejects safely before allocation.
	_, err := f.ReadPacket(bytes.NewReader([]byte{0x7F, 0xFF, 0xFF, 0xFF}), 1024)
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted, got %v", err)
	}
}

// TestZeroMaxBytesDefaultsToBound verifies maxBytes <= 0 is not unbounded.
func TestZeroMaxBytesDefaultsToBound(t *testing.T) {
	t.Parallel()
	_, err := lengthprefixed.Framer{}.ReadPacket(bytes.NewReader([]byte{0x7F, 0xFF, 0xFF, 0xFF}), 0)
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted with maxBytes=0, got %v", err)
	}
}

// TestZeroMaxBytesWriteDefaultsToBound verifies the write side also applies
// transport.DefaultMaxSendMsgSize when maxBytes <= 0.
func TestZeroMaxBytesWriteDefaultsToBound(t *testing.T) {
	t.Parallel()
	big := make([]byte, transport.DefaultMaxSendMsgSize+1)
	err := lengthprefixed.Framer{}.WritePacket(&bytes.Buffer{}, &transport.Packet{Payload: big}, 0)
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted with maxBytes=0, got %v", err)
	}
}

func TestLargePayloadGeometricGrowthAndTruncatedHeaderBound(t *testing.T) {
	t.Parallel()

	f := lengthprefixed.Framer{}
	// Exercise geometric growth past the 64 KiB initial chunk.
	want := bytes.Repeat([]byte{0x5A, 0xA5, 0x3C}, 90<<10) // 270 KiB
	var wire bytes.Buffer
	if err := f.WritePacket(&wire, &transport.Packet{Payload: want}, 1<<20); err != nil {
		t.Fatalf("WritePacket large payload: %v", err)
	}
	got, err := f.ReadPacket(&wire, 1<<20)
	if err != nil {
		t.Fatalf("ReadPacket large payload: %v", err)
	}
	if !bytes.Equal(got.Payload, want) {
		t.Fatalf("large payload mismatch: got len=%d want len=%d", len(got.Payload), len(want))
	}

	// Declared 512 MiB frame (within 1 GiB maxBytes) with immediate EOF must fail
	// with CodeDataLoss after allocating only the initial 64 KiB chunk.
	hdrOnly := []byte{0x20, 0x00, 0x00, 0x00} // 512 MiB
	_, err = f.ReadPacket(bytes.NewReader(hdrOnly), 1<<30)
	if errors.CodeOf(err) != errors.CodeDataLoss {
		t.Fatalf("expected CodeDataLoss on truncated large frame, got %v", err)
	}
}

type scriptedReader struct {
	data []byte
	err  error
	sent bool
}

func (r *scriptedReader) Read(p []byte) (int, error) {
	if !r.sent && len(r.data) > 0 {
		n := copy(p, r.data)
		r.data = r.data[n:]
		if len(r.data) == 0 {
			r.sent = true
			return n, r.err
		}
		return n, nil
	}
	return 0, r.err
}

type errWriter struct{ err error }

func (w errWriter) Write([]byte) (int, error) { return 0, w.err }

func TestLengthPrefixedErrorClassification(t *testing.T) {
	t.Parallel()
	f := lengthprefixed.Framer{}

	// 0 header bytes read with non-EOF error preserves code or wraps retryable UNAVAILABLE.
	if _, err := f.ReadPacket(&scriptedReader{err: context.Canceled}, 1024); errors.CodeOf(err) != errors.CodeCanceled {
		t.Fatalf("expected CodeCanceled, got %v", err)
	}
	if _, err := f.ReadPacket(&scriptedReader{err: context.DeadlineExceeded}, 1024); errors.CodeOf(err) != errors.CodeDeadlineExceeded {
		t.Fatalf("expected CodeDeadlineExceeded, got %v", err)
	}
	permErr := errors.New(errors.CodePermissionDenied, "denied")
	if _, err := f.ReadPacket(&scriptedReader{err: permErr}, 1024); errors.CodeOf(err) != errors.CodePermissionDenied {
		t.Fatalf("expected CodePermissionDenied, got %v", err)
	}
	_, err := f.ReadPacket(&scriptedReader{err: stderrors.New("reset")}, 1024)
	if ae := errors.From(err); ae.Code != errors.CodeUnavailable || !ae.Retryable {
		t.Fatalf("expected retryable CodeUnavailable, got %v", err)
	}

	// Partial header (1..3 bytes) -> CodeDataLoss.
	if _, err := f.ReadPacket(&scriptedReader{data: []byte{0x00, 0x01}, err: io.EOF}, 1024); errors.CodeOf(err) != errors.CodeDataLoss {
		t.Fatalf("expected CodeDataLoss on partial header EOF, got %v", err)
	}
	if _, err := f.ReadPacket(&scriptedReader{data: []byte{0x00, 0x01}, err: stderrors.New("boom")}, 1024); errors.CodeOf(err) != errors.CodeDataLoss {
		t.Fatalf("expected CodeDataLoss on partial header err, got %v", err)
	}

	// Payload read: EOF/UnexpectedEOF -> CodeDataLoss; transport/context error preserved.
	if _, err := f.ReadPacket(&scriptedReader{data: []byte{0, 0, 0, 4}, err: io.EOF}, 1024); errors.CodeOf(err) != errors.CodeDataLoss {
		t.Fatalf("expected CodeDataLoss on payload EOF, got %v", err)
	}
	if _, err := f.ReadPacket(&scriptedReader{data: []byte{0, 0, 0, 4}, err: context.Canceled}, 1024); errors.CodeOf(err) != errors.CodeCanceled {
		t.Fatalf("expected CodeCanceled on payload read, got %v", err)
	}
	_, err = f.ReadPacket(&scriptedReader{data: []byte{0, 0, 0, 4}, err: stderrors.New("net down")}, 1024)
	if ae := errors.From(err); ae.Code != errors.CodeUnavailable || !ae.Retryable {
		t.Fatalf("expected retryable CodeUnavailable on payload read, got %v", err)
	}

	// WritePacket preserves *errors.Error and context errors.
	if err := f.WritePacket(errWriter{err: context.DeadlineExceeded}, &transport.Packet{Payload: []byte("hi")}, 1024); errors.CodeOf(err) != errors.CodeDeadlineExceeded {
		t.Fatalf("expected CodeDeadlineExceeded on write, got %v", err)
	}
	if err := f.WritePacket(errWriter{err: permErr}, &transport.Packet{Payload: []byte("hi")}, 1024); errors.CodeOf(err) != errors.CodePermissionDenied {
		t.Fatalf("expected CodePermissionDenied on write, got %v", err)
	}
}
