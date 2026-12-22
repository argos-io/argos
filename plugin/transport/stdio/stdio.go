// Package stdio provides a single-session ByteStream transport over standard I/O
// or arbitrary injectable io.Reader/io.Writer streams (ideal for MCP subprocesses and tests).
package stdio

import (
	"bufio"
	"context"
	"io"
	"os"
	"sync"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
)

func ensureBufferedReader(r io.Reader) io.Reader {
	if r == nil {
		return nil
	}
	if _, ok := r.(io.ByteReader); ok {
		return r
	}
	return bufio.NewReaderSize(r, 8<<10)
}

// ServerTransport serves a single ByteStream from an io.Reader/io.Writer pair (defaults to Stdin/Stdout).
type ServerTransport struct {
	r       io.Reader
	origR   io.Reader
	w       io.Writer
	readMu  sync.Mutex
	writeMu sync.Mutex
	mu      sync.Mutex
	closed  bool
}

// NewServer creates a stdio ServerTransport. Nil r/w default to os.Stdin/os.Stdout.
func NewServer(r io.Reader, w io.Writer) *ServerTransport {
	if r == nil {
		r = os.Stdin
	}
	if w == nil {
		w = os.Stdout
	}
	return &ServerTransport{r: ensureBufferedReader(r), origR: r, w: w}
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
		ctx:     ctx,
		r:       &lockedReader{mu: &s.readMu, r: s.r},
		w:       &lockedWriter{mu: &s.writeMu, w: s.w},
		rawR:    s.r,
		rawW:    s.w,
		readMu:  &s.readMu,
		writeMu: &s.writeMu,
		shared:  true,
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

func isStdStream(v any) bool {
	return v == os.Stdin || v == os.Stdout || v == os.Stderr
}

func (s *ServerTransport) Close(context.Context) error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	if c, ok := s.w.(io.Closer); ok && !isStdStream(s.w) {
		_ = c.Close()
	}
	closeTarget := s.origR
	if closeTarget == nil {
		closeTarget = s.r
	}
	if !isStdStream(closeTarget) {
		if rd, ok := closeTarget.(interface{ SetReadDeadline(time.Time) error }); ok {
			_ = rd.SetReadDeadline(time.Now())
		}
		if c, ok := closeTarget.(io.Closer); ok {
			_ = c.Close()
		}
	}
	return nil
}

// ClientTransport opens a single-session ByteStream over an io.Reader/io.Writer pair.
// Concurrent streams opened on the same ClientTransport share readMu and writeMu so
// frames on in/out cannot interleave.
type ClientTransport struct {
	r       io.Reader
	origR   io.Reader
	w       io.Writer
	readMu  sync.Mutex
	writeMu sync.Mutex
	mu      sync.Mutex
	closed  bool
}

// NewClient creates a stdio ClientTransport. Nil r/w default to os.Stdin/os.Stdout.
func NewClient(r io.Reader, w io.Writer) *ClientTransport {
	if r == nil {
		r = os.Stdin
	}
	if w == nil {
		w = os.Stdout
	}
	return &ClientTransport{r: ensureBufferedReader(r), origR: r, w: w}
}

func (c *ClientTransport) IsSingleSession() bool { return true }

func (c *ClientTransport) OpenByteStream(ctx context.Context, _ transport.Target, head transport.StreamHead) (transport.ByteStream, error) {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return nil, errors.New(errors.CodeFailedPrecondition, "stdio client transport is closed")
	}
	h := head.Clone()
	if h.Scheme == "" {
		h.Scheme = "stdio"
	}
	return &stdioByteStream{
		ctx:     ctx,
		r:       &lockedReader{mu: &c.readMu, r: c.r},
		w:       &lockedWriter{mu: &c.writeMu, w: c.w},
		rawR:    c.r,
		rawW:    c.w,
		readMu:  &c.readMu,
		writeMu: &c.writeMu,
		shared:  true,
		head:    h,
	}, nil
}

func (c *ClientTransport) OpenPacketStream(context.Context, transport.Target, transport.StreamHead) (transport.PacketStream, error) {
	return nil, errors.New(errors.CodeUnimplemented, "stdio is a native ByteStream transport")
}

func (c *ClientTransport) Close(context.Context) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.mu.Unlock()

	var firstErr error
	if cl, ok := c.w.(io.Closer); ok && !isStdStream(c.w) {
		if err := cl.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	closeTarget := c.origR
	if closeTarget == nil {
		closeTarget = c.r
	}
	if cl, ok := closeTarget.(io.Closer); ok && !isStdStream(closeTarget) && any(closeTarget) != any(c.w) {
		if err := cl.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if firstErr != nil {
		return errors.Wrap(errors.CodeInternal, "failed closing stdio client stream", firstErr)
	}
	return nil
}

type lockedReader struct {
	mu *sync.Mutex
	r  io.Reader
}

func (l *lockedReader) Read(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.r.Read(p)
}

type lockedWriter struct {
	mu *sync.Mutex
	w  io.Writer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	written := 0
	for len(p) > 0 {
		n, err := l.w.Write(p)
		written += n
		if err != nil {
			return written, err
		}
		if n <= 0 {
			return written, io.ErrShortWrite
		}
		p = p[n:]
	}
	return written, nil
}

type stdioByteStream struct {
	ctx     context.Context
	r       io.Reader
	w       io.Writer
	rawR    io.Reader
	rawW    io.Writer
	readMu  *sync.Mutex
	writeMu *sync.Mutex
	shared  bool
	mu      sync.Mutex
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

// WithLockedReader holds the shared ClientTransport read mutex across a full
// multi-read frame decode so concurrent streams cannot tear frames.
func (s *stdioByteStream) WithLockedReader(fn func(io.Reader) (*transport.Packet, error)) (*transport.Packet, error) {
	if s.readMu == nil {
		return fn(s.r)
	}
	s.readMu.Lock()
	defer s.readMu.Unlock()
	return fn(s.rawR)
}

func (s *stdioByteStream) Flush() error {
	target := s.w
	if s.rawW != nil {
		target = s.rawW
	}
	if s.writeMu != nil {
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
	}
	if fl, ok := target.(interface{ Flush() error }); ok {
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
	if s.shared {
		return s.Flush()
	}
	if c, ok := s.w.(io.Closer); ok && !isStdStream(s.w) {
		return c.Close()
	}
	return nil
}

func (s *stdioByteStream) Close() error { return nil }
