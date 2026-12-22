// Package tcptransport implements stdlib net.Conn ByteStream ServerTransport and
// ClientTransport for TCP and Unix Domain Sockets (UDS).
package tcptransport

import (
	"context"
	"crypto/tls"
	"encoding/json"
	stderrors "errors"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/security"
	"github.com/argos-io/argos/core/transport"
)

// ServerTransport accepts TCP or UDS connections as transport.ByteStreams.
type ServerTransport struct {
	network  string
	listener net.Listener

	mu               sync.Mutex
	closed           bool
	acceptingStopped bool
	// conns tracks every accepted connection that still has a running
	// handler; the channel is closed when that handler returns.
	conns map[net.Conn]chan struct{}
	// cancelConns cancels the context handed to connection handlers.
	cancelConns context.CancelFunc
}

func newServerTransport(network string) *ServerTransport {
	if network == "" {
		network = "tcp"
	}
	return &ServerTransport{
		network: network,
		conns:   make(map[net.Conn]chan struct{}),
	}
}

func (s *ServerTransport) bind(address string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New(errors.CodeFailedPrecondition, "tcp ServerTransport is closed")
	}
	if s.listener != nil {
		return nil
	}
	ln, err := net.Listen(s.network, address)
	if err != nil {
		return errors.Wrap(errors.CodeUnavailable, "failed to bind listener", err)
	}
	s.listener = ln
	return nil
}

// Listen creates a ServerTransport immediately bound to network ("tcp", "unix", etc.) and address.
func Listen(network, address string) (*ServerTransport, error) {
	s := newServerTransport(network)
	if err := s.bind(address); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *ServerTransport) Addr() string {
	s.mu.Lock()
	ln := s.listener
	s.mu.Unlock()
	if ln == nil {
		return ""
	}
	return ln.Addr().String()
}

// Serve accepts connections until ctx is cancelled or Close is called.
// Cancelling ctx is a hard stop: the listener and every open connection are
// closed immediately. Graceful draining is performed via Close(ctx).
// Serve returns only after every connection handler has returned.
func (s *ServerTransport) Serve(ctx context.Context, onStream func(ctx context.Context, bs transport.ByteStream)) error {
	s.mu.Lock()
	ln := s.listener
	s.mu.Unlock()
	if ln == nil {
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

	const (
		minAcceptBackoff = 5 * time.Millisecond
		maxAcceptBackoff = 1 * time.Second
	)
	var acceptBackoff time.Duration

	for {
		conn, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed || s.acceptingStopped
			s.mu.Unlock()
			if closed || stderrors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return nil
			}
			if acceptBackoff == 0 {
				acceptBackoff = minAcceptBackoff
			} else {
				acceptBackoff *= 2
				if acceptBackoff > maxAcceptBackoff {
					acceptBackoff = maxAcceptBackoff
				}
			}
			timer := time.NewTimer(acceptBackoff)
			select {
			case <-connCtx.Done():
				timer.Stop()
				return nil
			case <-timer.C:
			}
			continue
		}
		acceptBackoff = 0

		done := make(chan struct{})
		s.mu.Lock()
		if s.closed || s.acceptingStopped {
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
			streamCtx := connCtx
			if tc, ok := c.(*tls.Conn); ok {
				state := tc.ConnectionState()
				if !state.HandshakeComplete {
					if err := tc.HandshakeContext(streamCtx); err != nil {
						_ = c.Close()
						return
					}
					state = tc.ConnectionState()
				}
				if len(state.VerifiedChains) > 0 && len(state.VerifiedChains[0]) > 0 {
					streamCtx = security.WithPeerCert(streamCtx, state.VerifiedChains[0][0])
				}
			}
			bs := &connByteStream{
				ctx:  streamCtx,
				conn: c,
				head: transport.StreamHead{
					Scheme: s.network,
					Attrs: map[string]string{
						"remote_addr": c.RemoteAddr().String(),
						"local_addr":  c.LocalAddr().String(),
					},
				},
			}
			onStream(streamCtx, bs)
		}(conn)
	}
}

func (s *ServerTransport) ServePackets(context.Context, func(context.Context, transport.PacketStream)) error {
	return errors.New(errors.CodeUnimplemented, "tcptransport is a native ByteStream transport")
}

// StopAccept releases only the listener; active calls can still complete.
func (s *ServerTransport) StopAccept(context.Context) error {
	s.mu.Lock()
	s.acceptingStopped = true
	ln := s.listener
	s.mu.Unlock()
	if ln != nil {
		if err := ln.Close(); err != nil && !stderrors.Is(err, net.ErrClosed) {
			return errors.Wrap(errors.CodeInternal, "failed to stop TCP listener", err)
		}
	}
	return nil
}

func (t *Transport) StopAccept(ctx context.Context) error { return t.srv.StopAccept(ctx) }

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
	ln := s.listener
	pending := make([]chan struct{}, 0, len(s.conns))
	for _, done := range s.conns {
		pending = append(pending, done)
	}
	s.mu.Unlock()

	var closeErr error
	if ln != nil {
		if err := ln.Close(); err != nil && !stderrors.Is(err, net.ErrClosed) {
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
	ln := s.listener
	cancel := s.cancelConns
	conns := make([]net.Conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()

	if ln != nil {
		_ = ln.Close()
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

var tcpConfigSchema = json.RawMessage(`{
	"$schema": "https://json-schema.org/draft/2020-12/schema",
	"type": "object",
	"additionalProperties": false,
	"properties": {
		"network": {
			"type": "string",
			"enum": ["tcp", "unix"],
			"default": "tcp",
			"x-mutability": "static",
			"description": "Socket network family (\"tcp\" or \"unix\")."
		},
		"listen_addr": {
			"type": "string",
			"default": "127.0.0.1:0",
			"x-mutability": "static",
			"description": "TCP listen address or Unix Domain Socket filesystem path."
		}
	}
}`)

// Descriptor exposes TCP / Unix Domain Socket ByteStream transport registration metadata for plugin.Catalog.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:          plugin.Ref{Kind: plugin.KindTransport, Name: "tcp"},
		Version:      "0.1.0",
		Description:  "Stdlib net.Conn ByteStream ServerTransport and ClientTransport for TCP and Unix Domain Sockets",
		ConfigSchema: tcpConfigSchema,
		New: func(_ context.Context, cfg config.Decoder, _ plugin.Resolver) (plugin.Instance, error) {
			return newManagedTransport(cfg)
		},
	}
}

// Transport wraps a TCP/UDS ServerTransport and ClientTransport into a single
// managed plugin.Instance with coordinated App lifecycle and introspection.
type Transport struct {
	network    string
	listenAddr string
	clientOnly bool
	srv        *ServerTransport
	cli        *ClientTransport
}

var (
	_ transport.ServerTransport = (*Transport)(nil)
	_ transport.ClientTransport = (*Transport)(nil)
	_ plugin.Starter            = (*Transport)(nil)
	_ plugin.ReadyChecker       = (*Transport)(nil)
	_ plugin.Stopper            = (*Transport)(nil)
	_ plugin.Inspector          = (*Transport)(nil)
)

func newManagedTransport(cfg config.Decoder) (*Transport, error) {
	network := "tcp"
	var (
		addr      string
		hasListen bool
	)
	if cfg != nil {
		if raw, ok := cfg.Get("network"); ok && raw != nil {
			s, isStr := raw.(string)
			if !isStr {
				return nil, errors.New(errors.CodeInvalidArgument, "tcp transport: network must be a string").
					WithDomain(errors.DomainFramework)
			}
			n := strings.ToLower(strings.TrimSpace(s))
			switch n {
			case "", "tcp":
				network = "tcp"
			case "unix":
				network = "unix"
			default:
				return nil, errors.Newf(errors.CodeInvalidArgument, "tcp transport: unsupported network %q (expected \"tcp\" or \"unix\")", s).
					WithDomain(errors.DomainFramework)
			}
		}
		if raw, ok := cfg.Get("listen_addr"); ok && raw != nil {
			s, isStr := raw.(string)
			if !isStr {
				return nil, errors.New(errors.CodeInvalidArgument, "tcp transport: listen_addr must be a string").
					WithDomain(errors.DomainFramework)
			}
			hasListen = true
			addr = strings.TrimSpace(s)
		} else if raw, ok := cfg.Get("listen"); ok && raw != nil {
			s, isStr := raw.(string)
			if !isStr {
				return nil, errors.New(errors.CodeInvalidArgument, "tcp transport: listen must be a string").
					WithDomain(errors.DomainFramework)
			}
			hasListen = true
			addr = strings.TrimSpace(s)
		}
	}

	clientOnly := false
	if !hasListen {
		if network == "tcp" {
			addr = "127.0.0.1:0"
		} else {
			clientOnly = true
		}
	} else if addr == "" {
		clientOnly = true
	}

	return &Transport{
		network:    network,
		listenAddr: addr,
		clientOnly: clientOnly,
		srv:        newServerTransport(network),
		cli:        NewClientTransport(network),
	}, nil
}

// Server returns the underlying TCP/UDS ServerTransport.
func (t *Transport) Server() *ServerTransport { return t.srv }

// Client returns the underlying TCP/UDS ClientTransport.
func (t *Transport) Client() *ClientTransport { return t.cli }

func (t *Transport) Start(context.Context) error {
	if t.clientOnly {
		return nil
	}
	return t.srv.bind(t.listenAddr)
}

func (t *Transport) Ready(context.Context) error {
	if t.clientOnly {
		return nil
	}
	if t.srv.Addr() == "" {
		return errors.New(errors.CodeUnavailable, "TCP listener not bound").WithRetryable(true)
	}
	return nil
}

func (t *Transport) Addr() string {
	if a := t.srv.Addr(); a != "" {
		return a
	}
	return t.listenAddr
}

func (t *Transport) Serve(ctx context.Context, onStream func(context.Context, transport.ByteStream)) error {
	if !t.clientOnly {
		if err := t.Start(ctx); err != nil {
			return err
		}
	}
	return t.srv.Serve(ctx, onStream)
}

func (t *Transport) ServePackets(ctx context.Context, onPacketStream func(context.Context, transport.PacketStream)) error {
	return t.srv.ServePackets(ctx, onPacketStream)
}

func (t *Transport) IsSingleSession() bool { return t.cli.IsSingleSession() }

func (t *Transport) OpenByteStream(ctx context.Context, target transport.Target, head transport.StreamHead) (transport.ByteStream, error) {
	return t.cli.OpenByteStream(ctx, target, head)
}

func (t *Transport) OpenPacketStream(ctx context.Context, target transport.Target, head transport.StreamHead) (transport.PacketStream, error) {
	return t.cli.OpenPacketStream(ctx, target, head)
}

func (t *Transport) Close(ctx context.Context) error {
	srvErr := t.srv.Close(ctx)
	cliErr := t.cli.Close(ctx)
	if srvErr != nil {
		return srvErr
	}
	return cliErr
}

func (t *Transport) Stop(ctx context.Context) error {
	return t.Close(ctx)
}

func (t *Transport) Inspect() any {
	return map[string]any{
		"network":     t.network,
		"addr":        t.Addr(),
		"listen_addr": t.listenAddr,
	}
}

func (s *ServerTransport) Stop(ctx context.Context) error { return s.Close(ctx) }
func (c *ClientTransport) Stop(ctx context.Context) error { return c.Close(ctx) }
