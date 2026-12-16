// Package stdio provides a single-session ByteStream transport over standard I/O
// or arbitrary injectable io.Reader/io.Writer streams (ideal for MCP subprocesses and tests).
package stdio

import (
	"context"
	"io"
	"os"
	"sync"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
)

// ServerTransport serves a single ByteStream from an io.Reader/io.Writer pair (defaults to Stdin/Stdout).
type ServerTransport struct {
	r      io.Reader
	w      io.Writer
	mu     sync.Mutex
	closed bool
}

// NewServer creates a stdio ServerTransport. Nil r/w default to os.Stdin/os.Stdout.
func NewServer(r io.Reader, w io.Writer) *ServerTransport {
	if r == nil {
		r = os.Stdin
	}
	if w == nil {
		w = os.Stdout
	}
	return &ServerTransport{r: r, w: w}
}

func (s *ServerTransport) Addr() string { return "stdio://" }

func (s *ServerTransport) Serve(ctx context.Context, onStream func(ctx context.Context, bs transport.ByteStream)) error {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return nil
	}
	bs := &stdioByteStream{
		ctx: ctx,
		r:   s.r,
		w:   s.w,
		head: transport.StreamHead{
			Scheme: "stdio",
		},
	}
	onStream(ctx, bs)
	return nil
}

func (s *ServerTransport) ServePackets(context.Context, func(context.Context, transport.PacketStream)) error {
	return errors.New(errors.CodeUnimplemented, "stdio is a native ByteStream transport")
}

func (s *ServerTransport) Close(context.Context) error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	if c, ok := s.w.(io.Closer); ok && s.w != os.Stdout {
		_ = c.Close()
	}
	if c, ok := s.r.(io.Closer); ok && s.r != os.Stdin {
		_ = c.Close()
	}
	return nil
}

// ClientTransport opens a single-session ByteStream over an io.Reader/io.Writer pair.
type ClientTransport struct {
	r io.Reader
	w io.Writer
}

// NewClient creates a stdio ClientTransport. Nil r/w default to os.Stdin/os.Stdout.
func NewClient(r io.Reader, w io.Writer) *ClientTransport {
	if r == nil {
		r = os.Stdin
	}
	if w == nil {
		w = os.Stdout
	}
	return &ClientTransport{r: r, w: w}
}

func (c *ClientTransport) IsSingleSession() bool { return true }

func (c *ClientTransport) OpenByteStream(ctx context.Context, _ transport.Target, head transport.StreamHead) (transport.ByteStream, error) {
	h := head.Clone()
	if h.Scheme == "" {
		h.Scheme = "stdio"
	}
	return &stdioByteStream{
		ctx:  ctx,
		r:    c.r,
		w:    c.w,
		head: h,
	}, nil
}

func (c *ClientTransport) OpenPacketStream(context.Context, transport.Target, transport.StreamHead) (transport.PacketStream, error) {
	return nil, errors.New(errors.CodeUnimplemented, "stdio is a native ByteStream transport")
}

func (c *ClientTransport) Close(context.Context) error { return nil }

type stdioByteStream struct {
	ctx context.Context
	r   io.Reader
	w   io.Writer
	mu  sync.Mutex
	// head is the inbound head returned by Head(); WriteHead never
	// overwrites it.
	head transport.StreamHead
	// respHead records the last head passed to WriteHead. stdio has no
	// out-of-band head channel, so it is not transmitted.
	respHead transport.StreamHead
	trailers message.Metadata
}

func (s *stdioByteStream) Context() context.Context { return s.ctx }

func (s *stdioByteStream) Head() transport.StreamHead {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.head.Clone()
}

func (s *stdioByteStream) WriteHead(_ context.Context, head transport.StreamHead) error {
	s.mu.Lock()
	s.respHead = head.Clone()
	s.mu.Unlock()
	return nil
}

func (s *stdioByteStream) Reader() io.Reader { return s.r }
func (s *stdioByteStream) Writer() io.Writer { return s.w }

func (s *stdioByteStream) Flush() error {
	if fl, ok := s.w.(interface{ Flush() error }); ok {
		return fl.Flush()
	}
	return nil
}

func (s *stdioByteStream) Trailers() message.Metadata {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.trailers.Clone()
}

func (s *stdioByteStream) WriteTrailers(trailers message.Metadata) error {
	s.mu.Lock()
	s.trailers = trailers.Clone()
	s.mu.Unlock()
	return nil
}

func (s *stdioByteStream) CloseWrite() error {
	if c, ok := s.w.(io.Closer); ok && s.w != os.Stdout {
		return c.Close()
	}
	return nil
}

func (s *stdioByteStream) Close() error { return nil }
