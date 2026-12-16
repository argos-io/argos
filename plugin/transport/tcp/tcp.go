// Package tcptransport implements stdlib net.Conn ByteStream ServerTransport and
// ClientTransport for TCP and Unix Domain Sockets (UDS).
package tcptransport

import (
	"context"
	stderrors "errors"
	"io"
	"net"
	"sync"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
)

// ServerTransport accepts TCP or UDS connections as transport.ByteStreams.
type ServerTransport struct {
	network  string
	listener net.Listener

	mu     sync.Mutex
	closed bool
	// conns tracks every accepted connection that still has a running
	// handler; the channel is closed when that handler returns.
	conns map[net.Conn]chan struct{}
	// cancelConns cancels the context handed to connection handlers.
	cancelConns context.CancelFunc
}

// Listen creates a ServerTransport immediately bound to network ("tcp", "unix", etc.) and address.
func Listen(network, address string) (*ServerTransport, error) {
	if network == "" {
		network = "tcp"
	}
	ln, err := net.Listen(network, address)
	if err != nil {
		return nil, errors.Wrap(errors.CodeUnavailable, "failed to bind listener", err)
	}
	return &ServerTransport{
		network:  network,
		listener: ln,
		conns:    make(map[net.Conn]chan struct{}),
	}, nil
}

func (s *ServerTransport) Addr() string {
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

// Serve accepts connections until ctx is cancelled or Close is called.
// Cancelling ctx is a hard stop: the listener and every open connection are
// closed immediately. Graceful draining is performed via Close(ctx).
// Serve returns only after every connection handler has returned.
func (s *ServerTransport) Serve(ctx context.Context, onStream func(ctx context.Context, bs transport.ByteStream)) error {
	if s.listener == nil {
		return errors.New(errors.CodeFailedPrecondition, "tcp ServerTransport listener is nil")
	}

	// Handler contexts keep the Serve ctx values and cancellation, and are
	// additionally cancelled when Close force-closes lingering connections.
	connCtx, cancelConns := context.WithCancel(ctx)
	defer cancelConns()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.cancelConns = cancelConns
	s.mu.Unlock()

	stopWatcher := context.AfterFunc(ctx, s.forceStop)
	defer stopWatcher()

	var wg sync.WaitGroup
	defer wg.Wait()

	for {
		conn, err := s.listener.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed || stderrors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return nil
			}
			return errors.Wrap(errors.CodeUnavailable, "accept failed", err)
		}

		done := make(chan struct{})
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return nil
		}
		s.conns[conn] = done
		s.mu.Unlock()

		wg.Add(1)
		go func(c net.Conn) {
			defer wg.Done()
			defer func() {
				s.mu.Lock()
				delete(s.conns, c)
				s.mu.Unlock()
				close(done)
			}()
			bs := &connByteStream{
				ctx:  connCtx,
				conn: c,
				head: transport.StreamHead{
					Scheme: s.network,
					Attrs: map[string]string{
						"remote_addr": c.RemoteAddr().String(),
						"local_addr":  c.LocalAddr().String(),
					},
				},
			}
			onStream(connCtx, bs)
		}(conn)
	}
}

func (s *ServerTransport) ServePackets(context.Context, func(context.Context, transport.PacketStream)) error {
	return errors.New(errors.CodeUnimplemented, "tcptransport is a native ByteStream transport")
}

// Close stops accepting new connections and waits for in-flight connection
// handlers to return until ctx is done; it then cancels handler contexts and
// force-closes the remaining connections so shutdown is always bounded by ctx.
func (s *ServerTransport) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	pending := make([]chan struct{}, 0, len(s.conns))
	for _, done := range s.conns {
		pending = append(pending, done)
	}
	s.mu.Unlock()

	var closeErr error
	if s.listener != nil {
		if err := s.listener.Close(); err != nil && !stderrors.Is(err, net.ErrClosed) {
			closeErr = errors.Wrap(errors.CodeInternal, "failed to close tcp listener", err)
		}
	}

	for _, done := range pending {
		select {
		case <-done:
		case <-ctx.Done():
			s.forceStop()
			if closeErr != nil {
				return closeErr
			}
			return errors.From(ctx.Err())
		}
	}
	return closeErr
}

// forceStop closes the listener, cancels handler contexts and closes every
// tracked connection without waiting.
func (s *ServerTransport) forceStop() {
	s.mu.Lock()
	s.closed = true
	cancel := s.cancelConns
	conns := make([]net.Conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()

	if s.listener != nil {
		_ = s.listener.Close()
	}
	if cancel != nil {
		cancel()
	}
	for _, c := range conns {
		_ = c.Close()
	}
}

// ClientTransport dials TCP or UDS connections returning transport.ByteStreams.
type ClientTransport struct {
	defaultNetwork string
	dialer         net.Dialer
}

// NewClientTransport creates a ClientTransport defaulting to network ("tcp" if empty).
func NewClientTransport(defaultNetwork string) *ClientTransport {
	if defaultNetwork == "" {
		defaultNetwork = "tcp"
	}
	return &ClientTransport{defaultNetwork: defaultNetwork}
}

func (c *ClientTransport) IsSingleSession() bool { return false }

func (c *ClientTransport) OpenByteStream(ctx context.Context, target transport.Target, head transport.StreamHead) (transport.ByteStream, error) {
	netw := target.Network
	if netw == "" {
		netw = c.defaultNetwork
	}
	conn, err := c.dialer.DialContext(ctx, netw, target.Address)
	if err != nil {
		if ae := errors.From(err); ae.Code == errors.CodeCanceled || ae.Code == errors.CodeDeadlineExceeded {
			return nil, ae
		}
		return nil, errors.Wrap(errors.CodeUnavailable, "tcp dial failed", err).WithRetryable(true)
	}
	h := head.Clone()
	if h.Scheme == "" {
		h.Scheme = netw
	}
	if h.Attrs == nil {
		h.Attrs = make(map[string]string)
	}
	h.Attrs["remote_addr"] = conn.RemoteAddr().String()
	h.Attrs["local_addr"] = conn.LocalAddr().String()

	return &connByteStream{
		ctx:  ctx,
		conn: conn,
		head: h,
	}, nil
}

func (c *ClientTransport) OpenPacketStream(context.Context, transport.Target, transport.StreamHead) (transport.PacketStream, error) {
	return nil, errors.New(errors.CodeUnimplemented, "tcptransport is a native ByteStream transport")
}

func (c *ClientTransport) Close(context.Context) error { return nil }

type connByteStream struct {
	ctx  context.Context
	conn net.Conn

	mu sync.Mutex
	// head is the inbound/connection head (addresses, scheme) returned by
	// Head(); it is never overwritten so remote_addr stays available.
	head transport.StreamHead
	// respHead records the last head passed to WriteHead. Raw TCP has no
	// out-of-band head channel, so it is not transmitted.
	respHead transport.StreamHead
	trailers message.Metadata
}

func (s *connByteStream) Context() context.Context { return s.ctx }

func (s *connByteStream) Head() transport.StreamHead {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.head.Clone()
}

func (s *connByteStream) WriteHead(_ context.Context, head transport.StreamHead) error {
	s.mu.Lock()
	s.respHead = head.Clone()
	s.mu.Unlock()
	return nil
}

func (s *connByteStream) Reader() io.Reader { return s.conn }
func (s *connByteStream) Writer() io.Writer { return s.conn }
func (s *connByteStream) Flush() error      { return nil }

func (s *connByteStream) Trailers() message.Metadata {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.trailers.Clone()
}

func (s *connByteStream) WriteTrailers(trailers message.Metadata) error {
	s.mu.Lock()
	s.trailers = trailers.Clone()
	s.mu.Unlock()
	return nil
}

func (s *connByteStream) CloseWrite() error {
	if cw, ok := s.conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}

// Close closes the connection. It is idempotent and safe to call
// concurrently with Read/Write (which then fail); closing an already-closed
// connection (e.g. force-closed by ServerTransport.Close) returns nil.
func (s *connByteStream) Close() error {
	if err := s.conn.Close(); err != nil && !stderrors.Is(err, net.ErrClosed) {
		return errors.Wrap(errors.CodeInternal, "tcp close failed", err)
	}
	return nil
}
