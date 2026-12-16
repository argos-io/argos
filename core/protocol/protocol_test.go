package protocol_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/protocol/binmeta"
	"github.com/argos-io/argos/core/protocol/envelope5"
	"github.com/argos-io/argos/core/transport"
)

type stubProto struct {
	name  string
	match func(transport.StreamHead) bool
}

func (s *stubProto) Name() string                            { return s.name }
func (s *stubProto) Match(h transport.StreamHead) bool       { return s.match(h) }
func (s *stubProto) NewFramer() transport.Framer             { return envelope5.Framer{} }
func (s *stubProto) Codec() codec.EnvelopeCodec              { return nil }
func (s *stubProto) CodecRegistry() *codec.Registry          { return codec.NewRegistry() }
func (s *stubProto) Handshaker() protocol.Handshaker         { return nil }
func (s *stubProto) ControlHandler() protocol.ControlHandler { return nil }

type stubByteStream struct {
	head transport.StreamHead
	r    io.Reader
}

func (s *stubByteStream) Context() context.Context                              { return context.Background() }
func (s *stubByteStream) Head() transport.StreamHead                            { return s.head }
func (s *stubByteStream) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (s *stubByteStream) Reader() io.Reader                                     { return s.r }
func (s *stubByteStream) Writer() io.Writer                                     { return io.Discard }
func (s *stubByteStream) Flush() error                                          { return nil }
func (s *stubByteStream) Trailers() message.Metadata                            { return nil }
func (s *stubByteStream) WriteTrailers(message.Metadata) error                  { return nil }
func (s *stubByteStream) CloseWrite() error                                     { return nil }
func (s *stubByteStream) Close() error                                          { return nil }

func TestNegotiatorHTTPAndTCPPeek(t *testing.T) {
	t.Parallel()

	neg := protocol.NewNegotiator(
		&stubProto{
			name: "grpc",
			match: func(h transport.StreamHead) bool {
				return strings.HasPrefix(h.Headers.Get("content-type"), "application/grpc")
			},
		},
		&stubProto{
			name: "connect",
			match: func(h transport.StreamHead) bool {
				return h.Headers.Get("connect-protocol-version") == "1"
			},
		},
		&stubProto{
			name: "argos-bin",
			match: func(h transport.StreamHead) bool {
				return bytes.HasPrefix(h.PeekedBytes, []byte("ARG1"))
			},
		},
	)

	// HTTP header negotiation does not consume body.
	bsHTTP := &stubByteStream{
		head: transport.StreamHead{
			Method:  "POST",
			Path:    "/pkg.Svc/Echo",
			Headers: message.Metadata{"content-type": []string{"application/grpc+proto"}},
		},
		r: strings.NewReader("body"),
	}
	p, _, err := neg.MatchByteStream(bsHTTP, 64)
	if err != nil || p.Name() != "grpc" {
		t.Fatalf("expected grpc match, got %v err=%v", p, err)
	}

	// Short TCP payload peek preserves full bytes for subsequent reader.
	raw := []byte("ARG1-short-frame")
	bsTCP := &stubByteStream{
		head: transport.StreamHead{Scheme: "tcp"},
		r:    bytes.NewReader(raw),
	}
	p, peekedBS, err := neg.MatchByteStream(bsTCP, 64)
	if err != nil || p.Name() != "argos-bin" {
		t.Fatalf("expected argos-bin match, got %v err=%v", p, err)
	}
	gotAll, err := io.ReadAll(peekedBS.Reader())
	if err != nil || !bytes.Equal(gotAll, raw) {
		t.Fatalf("peeked stream lost bytes: got %q want %q err=%v", gotAll, raw, err)
	}
}

func TestCorrelatorOutOfOrderAndLeakFreeCancel(t *testing.T) {
	t.Parallel()

	corr := protocol.NewCorrelator[int]()
	const total = 100
	waiters := make([]*protocol.Pending[int], total)
	for i := range total {
		p, err := corr.Register(i)
		if err != nil {
			t.Fatalf("Register(%d) failed: %v", i, err)
		}
		waiters[i] = p
	}

	var wg sync.WaitGroup
	wg.Add(total)
	for i := range total {
		go func(id int) {
			defer wg.Done()
			pkt, err := waiters[id].Wait(t.Context())
			if err != nil {
				t.Errorf("Wait(%d) err: %v", id, err)
				return
			}
			want := fmt.Sprintf("resp-%d", id)
			if string(pkt.Payload) != want {
				t.Errorf("Wait(%d) got %q want %q", id, pkt.Payload, want)
			}
		}(i)
	}

	// Resolve in reverse order.
	for i := total - 1; i >= 0; i-- {
		if !corr.Resolve(i, &transport.Packet{Payload: []byte(fmt.Sprintf("resp-%d", i))}) {
			t.Fatalf("Resolve(%d) returned false", i)
		}
	}
	wg.Wait()
	if corr.Len() != 0 {
		t.Fatalf("expected 0 pending entries, got %d", corr.Len())
	}

	// Verify canceled context cleans up entry immediately.
	ctx, cancel := context.WithCancel(t.Context())
	p, err := corr.Register(999)
	if err != nil {
		t.Fatalf("Register(999) failed: %v", err)
	}
	cancel()
	if _, err := p.Wait(ctx); errors.CodeOf(err) != errors.CodeCanceled {
		t.Fatalf("expected CodeCanceled, got %v", err)
	}
	if corr.Len() != 0 {
		t.Fatalf("canceled waiter leaked in correlator: Len=%d", corr.Len())
	}
}

func TestEnvelope5AndBinmeta(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	f := envelope5.Framer{}
	in := &transport.Packet{
		Flags:   envelope5.FlagCompressed | envelope5.FlagEndStream,
		Payload: []byte("hello"),
	}
	if err := f.WritePacket(&buf, in, 1024); err != nil {
		t.Fatalf("WritePacket failed: %v", err)
	}
	out, err := f.ReadPacket(&buf, 1024)
	if err != nil {
		t.Fatalf("ReadPacket failed: %v", err)
	}
	if out.Flags != in.Flags || !bytes.Equal(out.Payload, in.Payload) {
		t.Fatalf("envelope5 roundtrip mismatch: got %+v", out)
	}

	// Verify oversized header is rejected BEFORE allocation.
	hugeHeader := []byte{0x00, 0x7F, 0xFF, 0xFF, 0xFF} // ~2GiB length, 0 payload bytes following
	_, err = f.ReadPacket(bytes.NewReader(hugeHeader), 1024)
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted for huge header, got %v", err)
	}

	// binmeta padded & unpadded
	if !binmeta.IsBinaryKey("X-Trace-Bin") {
		t.Fatalf("expected IsBinaryKey true")
	}
	raw := []byte{0xDE, 0xAD, 0xBE, 0xEF, 0x01}
	enc := binmeta.EncodeValue(raw)
	if strings.Contains(enc, "=") {
		t.Fatalf("EncodeValue must emit unpadded base64, got %q", enc)
	}
	dec1, err := binmeta.DecodeValue(enc)
	if err != nil || !bytes.Equal(dec1, raw) {
		t.Fatalf("DecodeValue(unpadded) failed: %v", err)
	}
	dec2, err := binmeta.DecodeValue("3q2+7wE=") // padded
	if err != nil || !bytes.Equal(dec2, raw) {
		t.Fatalf("DecodeValue(padded) failed: %v", err)
	}
}
