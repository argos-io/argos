package transport_test

import (
	"bytes"
	"context"
	"io"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
)

type countingUnbufferedReader struct {
	data  []byte
	reads atomic.Int32
}

func (c *countingUnbufferedReader) Read(p []byte) (int, error) {
	c.reads.Add(1)
	if len(c.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, c.data)
	c.data = c.data[n:]
	return n, nil
}

type stubByteStream struct {
	r io.Reader
}

func (s *stubByteStream) Context() context.Context                              { return context.Background() }
func (s *stubByteStream) Head() transport.StreamHead                            { return transport.StreamHead{} }
func (s *stubByteStream) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (s *stubByteStream) Reader() io.Reader                                     { return s.r }
func (s *stubByteStream) Writer() io.Writer                                     { return io.Discard }
func (s *stubByteStream) Flush() error                                          { return nil }
func (s *stubByteStream) Trailers() message.Metadata                            { return nil }
func (s *stubByteStream) WriteTrailers(message.Metadata) error                  { return nil }
func (s *stubByteStream) CloseWrite() error                                     { return nil }
func (s *stubByteStream) Close() error                                          { return nil }

type byteReaderLineFramer struct{}

func (byteReaderLineFramer) Name() string { return "test-line" }
func (byteReaderLineFramer) ReadPacket(r io.Reader, _ int) (*transport.Packet, error) {
	br, ok := r.(io.ByteReader)
	if !ok {
		var one [1]byte
		var out []byte
		for {
			n, err := r.Read(one[:])
			if n > 0 {
				if one[0] == '\n' {
					return &transport.Packet{Payload: out}, nil
				}
				out = append(out, one[0])
			}
			if err != nil {
				return nil, err
			}
		}
	}
	var out []byte
	for {
		b, err := br.ReadByte()
		if err != nil {
			return nil, err
		}
		if b == '\n' {
			return &transport.Packet{Payload: out}, nil
		}
		out = append(out, b)
	}
}
func (byteReaderLineFramer) WritePacket(io.Writer, *transport.Packet, int) error { return nil }

func TestFrameBufferedReaderCoalescesSyscallsAndPacketFilterPrioritySort(t *testing.T) {
	t.Parallel()

	line1 := strings.Repeat("a", 1024)
	line2 := strings.Repeat("b", 1024)
	cr := &countingUnbufferedReader{data: []byte(line1 + "\n" + line2 + "\n")}
	ps := transport.Frame(&stubByteStream{r: cr}, byteReaderLineFramer{}, 0, 0)

	p1, err := ps.ReadPacket(t.Context())
	if err != nil || !bytes.Equal(p1.Payload, []byte(line1)) {
		t.Fatalf("ReadPacket 1 mismatch: err=%v", err)
	}
	p2, err := ps.ReadPacket(t.Context())
	if err != nil || !bytes.Equal(p2.Payload, []byte(line2)) {
		t.Fatalf("ReadPacket 2 mismatch: err=%v", err)
	}
	if reads := cr.reads.Load(); reads > 2 {
		t.Fatalf("expected buffered transport.Frame to coalesce 2050 bytes into <=2 underlying Read calls, got %d", reads)
	}

	// Verify PacketFilterChain.Replace sorts stably by Priority ascending while keeping tie order.
	noop := transport.FuncPacketFilter{}
	chain := transport.NewPacketFilterChain(
		transport.PacketFilterSpec{Name: "late", Priority: 300, Filter: noop},
		transport.PacketFilterSpec{Name: "tie-first", Priority: 100, Filter: noop},
		transport.PacketFilterSpec{Name: "tie-second", Priority: 100, Filter: noop},
		transport.PacketFilterSpec{Name: "mid", Priority: 200, Filter: noop},
	)
	specs := chain.Specs()
	want := []string{"tie-first", "tie-second", "mid", "late"}
	if len(specs) != len(want) {
		t.Fatalf("unexpected specs len=%d", len(specs))
	}
	for i, w := range want {
		if specs[i].Name != w {
			t.Fatalf("specs[%d].Name = %q, want %q", i, specs[i].Name, w)
		}
	}

	// Verify ByteStreams whose Reader() returns a fresh wrapper pointer per call
	// (e.g. lazy HTTP response readers) never lose prefetched frames across ReadPacket calls.
	cr2 := &countingUnbufferedReader{data: []byte("first\nsecond\n")}
	freshBS := &freshReaderWrapperStream{base: cr2}
	ps2 := transport.Frame(freshBS, byteReaderFramerAdapter{byteReaderLineFramer{}}, 0, 0)
	f1, err := ps2.ReadPacket(t.Context())
	if err != nil || string(f1.Payload) != "first" {
		t.Fatalf("expected 1st packet 'first', got %+v err=%v", f1, err)
	}
	f2, err := ps2.ReadPacket(t.Context())
	if err != nil || string(f2.Payload) != "second" {
		t.Fatalf("expected 2nd packet 'second', got %+v err=%v", f2, err)
	}
}

type freshReaderWrapperStream struct {
	stubByteStream
	base io.Reader
}

func (f *freshReaderWrapperStream) Reader() io.Reader {
	return &struct{ io.Reader }{Reader: f.base}
}

type byteReaderFramerAdapter struct {
	byteReaderLineFramer
}

func (b byteReaderFramerAdapter) ReadByteStreamPacket(bs transport.ByteStream, maxBytes int) (*transport.Packet, error) {
	return b.ReadPacket(bs.Reader(), maxBytes)
}
