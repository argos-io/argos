// Package argostest provides zero-dependency testing primitives for Argos:
// in-memory ByteStream/PacketStream transports, protocol conformance suites,
// redacted NDJSON traffic record/replay, and programmable fault injection.
package argostest

import (
	"context"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
)

// MemPipeOption configures a MemPipeTransport.
type MemPipeOption func(*MemPipeTransport)

// WithPipeLatency injects a simulated one-way latency on Read/Write operations (synctest-safe).
func WithPipeLatency(d time.Duration) MemPipeOption {
	return func(m *MemPipeTransport) { m.latency = d }
}

// MemPipeTransport implements both transport.ServerTransport and transport.ClientTransport
// over pure Go channel pipes (fully compatible with t.Parallel() and testing/synctest).
type MemPipeTransport struct {
	addr    string
	latency time.Duration

	mu       sync.Mutex
	closed   bool
	acceptCh chan transport.ByteStream
	doneCh   chan struct{}
}

// NewMemPipeTransport creates an isolated in-memory ByteStream transport.
func NewMemPipeTransport(opts ...MemPipeOption) *MemPipeTransport {
	m := &MemPipeTransport{
		addr:     "mempipe://local",
		acceptCh: make(chan transport.ByteStream, 32),
		doneCh:   make(chan struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(m)
		}
	}
	return m
}

func (m *MemPipeTransport) Addr() string          { return m.addr }
func (m *MemPipeTransport) IsSingleSession() bool { return false }

func (m *MemPipeTransport) Serve(ctx context.Context, onStream func(ctx context.Context, bs transport.ByteStream)) error {
	var wg sync.WaitGroup
	defer wg.Wait()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-m.doneCh:
			return nil
		case bs := <-m.acceptCh:
			if bs == nil {
				continue
			}
			wg.Add(1)
			go func(stream transport.ByteStream) {
				defer wg.Done()
				onStream(stream.Context(), stream)
			}(bs)
		}
	}
}

func (m *MemPipeTransport) ServePackets(context.Context, func(context.Context, transport.PacketStream)) error {
	return errors.New(errors.CodeUnimplemented, "MemPipeTransport is a native ByteStream transport")
}

func (m *MemPipeTransport) OpenByteStream(ctx context.Context, _ transport.Target, head transport.StreamHead) (transport.ByteStream, error) {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, errors.New(errors.CodeUnavailable, "mempipe transport closed")
	}
	m.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return nil, errors.From(err)
	}

	c2s := newChanPipe(m.latency)
	s2c := newChanPipe(m.latency)
	if head.Scheme == "" {
		head.Scheme = "mem"
	}

	srvHead := head.Clone()
	cliTr := make(message.Metadata)
	srvTr := make(message.Metadata)

	srvStream := &memByteStream{
		ctx:          ctx,
		inHead:       srvHead,
		reader:       c2s,
		writer:       s2c,
		peerTrailers: &cliTr,
		ownTrailers:  &srvTr,
	}
	cliStream := &memByteStream{
		ctx:          ctx,
		inHead:       head.Clone(),
		reader:       s2c,
		writer:       c2s,
		peerTrailers: &srvTr,
		ownTrailers:  &cliTr,
		outHeadSink:  srvStream,
	}
	srvStream.outHeadSink = cliStream

	select {
	case m.acceptCh <- srvStream:
	case <-m.doneCh:
		_ = c2s.closeAll()
		_ = s2c.closeAll()
		return nil, errors.New(errors.CodeUnavailable, "mempipe transport closed")
	case <-ctx.Done():
		_ = c2s.closeAll()
		_ = s2c.closeAll()
		return nil, errors.From(ctx.Err())
	}

	return cliStream, nil
}

func (m *MemPipeTransport) OpenPacketStream(context.Context, transport.Target, transport.StreamHead) (transport.PacketStream, error) {
	return nil, errors.New(errors.CodeUnimplemented, "MemPipeTransport is a native ByteStream transport")
}

func (m *MemPipeTransport) Close(context.Context) error {
	m.mu.Lock()
	if !m.closed {
		m.closed = true
		close(m.doneCh)
	}
	m.mu.Unlock()
	return nil
}

type memByteStream struct {
	ctx          context.Context
	inHead       transport.StreamHead
	reader       *chanPipe
	writer       *chanPipe
	trlMu        sync.Mutex
	peerTrailers *message.Metadata
	ownTrailers  *message.Metadata
	outHeadSink  *memByteStream
}

func (s *memByteStream) Context() context.Context { return s.ctx }

func (s *memByteStream) Head() transport.StreamHead {
	s.trlMu.Lock()
	defer s.trlMu.Unlock()
	return s.inHead.Clone()
}

func (s *memByteStream) WriteHead(_ context.Context, head transport.StreamHead) error {
	if s.outHeadSink != nil {
		s.outHeadSink.trlMu.Lock()
		next := head.Clone()
		if next.Scheme == "" {
			next.Scheme = s.outHeadSink.inHead.Scheme
		}
		if next.Path == "" {
			next.Path = s.outHeadSink.inHead.Path
		}
		if len(s.outHeadSink.inHead.Attrs) > 0 {
			if next.Attrs == nil {
				next.Attrs = make(map[string]string, len(s.outHeadSink.inHead.Attrs))
			}
			for k, v := range s.outHeadSink.inHead.Attrs {
				if _, exists := next.Attrs[k]; !exists {
					next.Attrs[k] = v
				}
			}
		}
		s.outHeadSink.inHead = next
		s.outHeadSink.trlMu.Unlock()
	}
	return nil
}

func (s *memByteStream) Reader() io.Reader { return s.reader }
func (s *memByteStream) Writer() io.Writer { return s.writer }
func (s *memByteStream) Flush() error      { return nil }

func (s *memByteStream) Trailers() message.Metadata {
	s.trlMu.Lock()
	defer s.trlMu.Unlock()
	return (*s.peerTrailers).Clone()
}

func (s *memByteStream) WriteTrailers(trailers message.Metadata) error {
	s.trlMu.Lock()
	defer s.trlMu.Unlock()
	*s.ownTrailers = trailers.Clone()
	return nil
}

func (s *memByteStream) CloseWrite() error {
	return s.writer.closeWrite()
}

func (s *memByteStream) Close() error {
	_ = s.writer.closeWrite()
	_ = s.reader.closeRead()
	return nil
}

type chanPipe struct {
	latency  time.Duration
	chunks   chan []byte
	writeEnd chan struct{}
	readEnd  chan struct{}

	wOnce sync.Once
	rOnce sync.Once

	rMu    sync.Mutex
	unread []byte

	closedW atomic.Bool
}

func newChanPipe(latency time.Duration) *chanPipe {
	return &chanPipe{
		latency:  latency,
		chunks:   make(chan []byte, 16),
		writeEnd: make(chan struct{}),
		readEnd:  make(chan struct{}),
	}
}

func (p *chanPipe) Write(b []byte) (int, error) {
	if p.closedW.Load() {
		return 0, io.ErrClosedPipe
	}
	if p.latency > 0 {
		time.Sleep(p.latency)
	}
	if len(b) == 0 {
		return 0, nil
	}
	cp := slices.Clone(b)
	select {
	case <-p.writeEnd:
		return 0, io.ErrClosedPipe
	case <-p.readEnd:
		return 0, io.ErrClosedPipe
	case p.chunks <- cp:
		return len(b), nil
	}
}

func (p *chanPipe) Read(dst []byte) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	p.rMu.Lock()
	defer p.rMu.Unlock()

	if len(p.unread) > 0 {
		n := copy(dst, p.unread)
		p.unread = p.unread[n:]
		return n, nil
	}

	// Non-blocking drain check first so buffered data is read even after CloseWrite.
	select {
	case chunk := <-p.chunks:
		n := copy(dst, chunk)
		if n < len(chunk) {
			p.unread = chunk[n:]
		}
		return n, nil
	default:
	}

	select {
	case chunk := <-p.chunks:
		n := copy(dst, chunk)
		if n < len(chunk) {
			p.unread = chunk[n:]
		}
		return n, nil
	case <-p.readEnd:
		return 0, io.EOF
	case <-p.writeEnd:
		// One more non-blocking drain in case a chunk raced right before closeWrite.
		select {
		case chunk := <-p.chunks:
			n := copy(dst, chunk)
			if n < len(chunk) {
				p.unread = chunk[n:]
			}
			return n, nil
		default:
			return 0, io.EOF
		}
	}
}

func (p *chanPipe) closeWrite() error {
	p.wOnce.Do(func() {
		p.closedW.Store(true)
		close(p.writeEnd)
	})
	return nil
}

func (p *chanPipe) closeRead() error {
	p.rOnce.Do(func() {
		close(p.readEnd)
	})
	return nil
}

func (p *chanPipe) closeAll() error {
	_ = p.closeWrite()
	_ = p.closeRead()
	return nil
}
