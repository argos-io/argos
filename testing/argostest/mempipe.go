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

var (
	_ transport.ServerTransport = (*MemPipeTransport)(nil)
	_ transport.ClientTransport = (*MemPipeTransport)(nil)
	_ transport.AcceptStopper   = (*MemPipeTransport)(nil)
)

// MemPipeTransport implements both transport.ServerTransport and transport.ClientTransport
// over pure Go channel pipes (fully compatible with t.Parallel() and testing/synctest).
type MemPipeTransport struct {
	addr    string
	latency time.Duration

	mu            sync.Mutex
	acceptStopped bool
	closed        bool
	acceptCh      chan transport.ByteStream
	stopAcceptCh  chan struct{}
	openers       sync.WaitGroup
	closeCtx      context.Context
	closeCancel   context.CancelFunc
	doneCh        <-chan struct{}
}

// NewMemPipeTransport creates an isolated in-memory ByteStream transport.
func NewMemPipeTransport(opts ...MemPipeOption) *MemPipeTransport {
	closeCtx, closeCancel := context.WithCancel(context.Background())
	m := &MemPipeTransport{
		addr:         "mempipe://local",
		acceptCh:     make(chan transport.ByteStream, 32),
		stopAcceptCh: make(chan struct{}),
		closeCtx:     closeCtx,
		closeCancel:  closeCancel,
		doneCh:       closeCtx.Done(),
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
	if ctx == nil {
		ctx = context.Background()
	}
	var wg sync.WaitGroup
	defer wg.Wait()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-m.stopAcceptCh:
			return nil
		case <-m.doneCh:
			return nil
		default:
		}
		select {
		case <-ctx.Done():
			return nil
		case <-m.stopAcceptCh:
			return nil
		case <-m.doneCh:
			return nil
		case bs := <-m.acceptCh:
			if bs == nil {
				continue
			}
			m.mu.Lock()
			stopped := m.closed || m.acceptStopped
			m.mu.Unlock()
			if stopped {
				_ = bs.Close()
				return nil
			}
			wg.Add(1)
			go func(stream transport.ByteStream) {
				defer wg.Done()
				srvCtx := ctx
				if ms, ok := stream.(*memByteStream); ok {
					var cancel context.CancelFunc
					srvCtx, cancel = context.WithCancel(ctx)
					stopClose := context.AfterFunc(m.closeCtx, cancel)
					ms.setContext(srvCtx, cancel)
					defer func() {
						stopClose()
						cancel()
					}()
				}
				onStream(srvCtx, stream)
			}(bs)
		}
	}
}

func (m *MemPipeTransport) ServePackets(context.Context, func(context.Context, transport.PacketStream)) error {
	return errors.New(errors.CodeUnimplemented, "MemPipeTransport is a native ByteStream transport")
}

func (m *MemPipeTransport) OpenByteStream(ctx context.Context, _ transport.Target, head transport.StreamHead) (transport.ByteStream, error) {
	m.mu.Lock()
	if m.closed || m.acceptStopped {
		m.mu.Unlock()
		return nil, errors.New(errors.CodeUnavailable, "mempipe transport closed")
	}
	m.openers.Add(1)
	m.mu.Unlock()
	defer m.openers.Done()

	if err := ctx.Err(); err != nil {
		return nil, errors.From(err)
	}

	c2s := newChanPipe(m.latency)
	s2c := newChanPipe(m.latency)
	if head.Scheme == "" {
		head.Scheme = "mem"
	}

	srvHead := head.Clone()
	cliTr := &trailerBox{}
	srvTr := &trailerBox{}

	srvStream := &memByteStream{
		ctx:          context.Background(),
		inHead:       srvHead,
		reader:       c2s,
		writer:       s2c,
		peerTrailers: cliTr,
		ownTrailers:  srvTr,
	}
	cliStream := &memByteStream{
		ctx:          ctx,
		inHead:       head.Clone(),
		reader:       s2c,
		writer:       c2s,
		peerTrailers: srvTr,
		ownTrailers:  cliTr,
		outHeadSink:  srvStream,
		peer:         srvStream,
	}
	srvStream.outHeadSink = cliStream

	select {
	case <-m.stopAcceptCh:
		_ = c2s.closeAll()
		_ = s2c.closeAll()
		return nil, errors.New(errors.CodeUnavailable, "mempipe transport closed")
	case <-m.doneCh:
		_ = c2s.closeAll()
		_ = s2c.closeAll()
		return nil, errors.New(errors.CodeUnavailable, "mempipe transport closed")
	case <-ctx.Done():
		_ = c2s.closeAll()
		_ = s2c.closeAll()
		return nil, errors.From(ctx.Err())
	default:
	}

	select {
	case m.acceptCh <- srvStream:
	case <-m.stopAcceptCh:
		_ = c2s.closeAll()
		_ = s2c.closeAll()
		return nil, errors.New(errors.CodeUnavailable, "mempipe transport closed")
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

// StopAccept stops accepting new ByteStreams and closes any unaccepted buffered
// streams without cancelling active streams, allowing core/server.Drain to
// complete in-flight work before Close cancels remaining connections.
func (m *MemPipeTransport) StopAccept(context.Context) error {
	m.mu.Lock()
	if !m.acceptStopped {
		m.acceptStopped = true
		close(m.stopAcceptCh)
	}
	m.mu.Unlock()
	m.openers.Wait()
	m.drainUnaccepted()
	return nil
}

func (m *MemPipeTransport) Close(context.Context) error {
	m.mu.Lock()
	if !m.acceptStopped {
		m.acceptStopped = true
		close(m.stopAcceptCh)
	}
	if !m.closed {
		m.closed = true
		m.closeCancel()
	}
	m.mu.Unlock()
	m.openers.Wait()
	m.drainUnaccepted()
	return nil
}

func (m *MemPipeTransport) drainUnaccepted() {
	for {
		select {
		case bs := <-m.acceptCh:
			if bs != nil {
				_ = bs.Close()
			}
		default:
			return
		}
	}
}

type trailerBox struct {
	mu sync.Mutex
	md message.Metadata
}

func (b *trailerBox) get() message.Metadata {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.md.Clone()
}

func (b *trailerBox) set(md message.Metadata) {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.md = md.Clone()
	b.mu.Unlock()
}

type memByteStream struct {
	ctxMu        sync.Mutex
	ctx          context.Context
	cancel       context.CancelFunc
	pipeClosed   bool
	headMu       sync.Mutex
	inHead       transport.StreamHead
	reader       *chanPipe
	writer       *chanPipe
	peerTrailers *trailerBox
	ownTrailers  *trailerBox
	outHeadSink  *memByteStream
	peer         *memByteStream
}

func (s *memByteStream) setContext(ctx context.Context, cancel context.CancelFunc) {
	s.ctxMu.Lock()
	s.ctx = ctx
	s.cancel = cancel
	alreadyClosed := s.pipeClosed
	s.ctxMu.Unlock()
	if alreadyClosed && cancel != nil {
		cancel()
	}
}

func (s *memByteStream) triggerCancel() {
	s.ctxMu.Lock()
	s.pipeClosed = true
	cancel := s.cancel
	s.ctxMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (s *memByteStream) Context() context.Context {
	s.ctxMu.Lock()
	defer s.ctxMu.Unlock()
	if s.ctx == nil {
		return context.Background()
	}
	return s.ctx
}

func (s *memByteStream) Head() transport.StreamHead {
	s.headMu.Lock()
	defer s.headMu.Unlock()
	return s.inHead.Clone()
}

func (s *memByteStream) WriteHead(_ context.Context, head transport.StreamHead) error {
	if s.outHeadSink != nil {
		s.outHeadSink.headMu.Lock()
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
		s.outHeadSink.headMu.Unlock()
	}
	return nil
}

func (s *memByteStream) Reader() io.Reader { return s.reader }
func (s *memByteStream) Writer() io.Writer { return s.writer }
func (s *memByteStream) Flush() error      { return nil }

func (s *memByteStream) Trailers() message.Metadata {
	return s.peerTrailers.get()
}

func (s *memByteStream) WriteTrailers(trailers message.Metadata) error {
	s.ownTrailers.set(trailers)
	return nil
}

func (s *memByteStream) CloseWrite() error {
	return s.writer.closeWrite()
}

func (s *memByteStream) Close() error {
	_ = s.writer.closeWrite()
	_ = s.reader.closeRead()
	s.triggerCancel()
	if s.peer != nil {
		s.peer.triggerCancel()
	}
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
