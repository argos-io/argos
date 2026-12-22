// Package ws implements RFC 6455 WebSocket ServerTransport and ClientTransport
// plus native Connect WebSocket Streaming (RFC 008) over Argos PacketStream.
package ws

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	stderrors "errors"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/security"
	"github.com/argos-io/argos/core/transport"
	"github.com/coder/websocket"
)

const (
	// AttrMessageType indicates "text" or "binary" RFC 6455 frame type on Packet.Attrs.
	AttrMessageType = "ws.message_type"
	// MessageTypeText marks an RFC 6455 UTF-8 text frame.
	MessageTypeText = "text"
	// MessageTypeBinary marks an RFC 6455 binary frame.
	MessageTypeBinary = "binary"

	// AttrSubprotocol holds the negotiated RFC 6455 subprotocol on StreamHead.Attrs.
	AttrSubprotocol = "ws.subprotocol"
	// AttrCloseWriteText tells CloseWrite() to emit a single text marker frame (e.g. "C") once.
	AttrCloseWriteText = "ws.close_write_text"
	// AttrCloseCode sets the custom WebSocket close code when closing the PacketStream.
	AttrCloseCode = "ws.close_code"
	// AttrHeaderFraming enables per-packet JSON header envelope framing when "true" or using SubprotocolArgosPacket.
	AttrHeaderFraming = "ws.header_framing"

	// SubprotocolArgosPacket enables multiplexed Packet.Headers propagation over WebSocket frames.
	SubprotocolArgosPacket = "argos.packet.v1"
)

// ServerOption configures a WebSocket ServerTransport.
type ServerOption func(*ServerTransport)

// WithTLSConfig configures TLS for wss:// listener and dialer connections.
// The caller's config is cloned and defaults NextProtos to ["http/1.1"] when empty
// so ALPN never negotiates h2 and breaks RFC 6455 HTTP/1.1 Upgrade.
func WithTLSConfig(cfg *tls.Config) ServerOption {
	return func(s *ServerTransport) { s.tlsCfg = ensureHTTP1TLSConfig(cfg) }
}

func ensureHTTP1TLSConfig(cfg *tls.Config) *tls.Config {
	if cfg == nil {
		return nil
	}
	cp := cfg.Clone()
	if len(cp.NextProtos) == 0 {
		cp.NextProtos = []string{"http/1.1"}
	}
	return cp
}

func headerFramingReadLimit(maxRecv int64) int64 {
	const headroom = 4096
	if maxRecv <= 0 {
		return maxRecv
	}
	// Compute maxRecv + ceil(maxRecv/3) + headroom without int64 overflow (covers base64 rounding + JSON envelope).
	const maxBeforeScale = (math.MaxInt64 - headroom) / 4 * 3
	if maxRecv > maxBeforeScale {
		return math.MaxInt64
	}
	return maxRecv + (maxRecv+2)/3 + headroom
}

// WithSubprotocols restricts accepted WebSocket subprotocols (negotiated case-sensitively in client preference order).
func WithSubprotocols(protos ...string) ServerOption {
	return func(s *ServerTransport) { s.subprotocols = append([]string(nil), protos...) }
}

// WithAllowedOrigins configures permitted cross-origin Origin values or host patterns.
// Same-origin requests (matching Host header case-insensitively) and empty Origin headers are always permitted.
func WithAllowedOrigins(origins ...string) ServerOption {
	return func(s *ServerTransport) { s.allowedOrigins = append([]string(nil), origins...) }
}

// WithMaxRecvMsgSize bounds maximum WebSocket message payload bytes (defaults to transport.DefaultMaxRecvMsgSize).
func WithMaxRecvMsgSize(n int64) ServerOption {
	return func(s *ServerTransport) {
		if n > 0 {
			s.maxRecv = n
		}
	}
}

// WithMaxSendMsgSize bounds maximum outbound WebSocket message bytes written by
// server-side PacketStreams (defaults to transport.DefaultMaxSendMsgSize). With
// header framing the limit applies to the encoded (JSON + base64) frame.
func WithMaxSendMsgSize(n int64) ServerOption {
	return func(s *ServerTransport) {
		if n > 0 {
			s.maxSend = n
		}
	}
}

// ServerTransport accepts HTTP/1.1 WebSocket upgrades and emits transport.PacketStreams.
type ServerTransport struct {
	tlsCfg         *tls.Config
	subprotocols   []string
	allowedOrigins []string
	maxRecv        int64
	maxSend        int64

	mu               sync.Mutex
	ln               net.Listener
	listenAddr       string
	httpSrv          *http.Server
	acceptingStopped bool
	closed           bool
	// conns tracks hijacked WebSocket connections, which http.Server.Shutdown
	// does not manage, so Close can terminate them explicitly.
	conns map[*websocket.Conn]struct{}
}

var (
	_ transport.ServerTransport = (*ServerTransport)(nil)
	_ transport.AcceptStopper   = (*ServerTransport)(nil)
	_ plugin.Starter            = (*ServerTransport)(nil)
	_ plugin.ReadyChecker       = (*ServerTransport)(nil)
)

// newServerTransport applies options to an unbound ServerTransport.
func newServerTransport(addr string, opts ...ServerOption) *ServerTransport {
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	st := &ServerTransport{
		listenAddr: addr,
		maxRecv:    int64(transport.DefaultMaxRecvMsgSize),
		maxSend:    int64(transport.DefaultMaxSendMsgSize),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(st)
		}
	}
	return st
}

// Listen creates a WebSocket HTTP/1.1 ServerTransport immediately bound to addr.
func Listen(addr string, opts ...ServerOption) (*ServerTransport, error) {
	st := newServerTransport(addr, opts...)
	ln, err := net.Listen("tcp", st.listenAddr)
	if err != nil {
		return nil, errors.Wrap(errors.CodeUnavailable, "failed to bind WebSocket listener", err)
	}
	if st.tlsCfg != nil {
		st.tlsCfg = ensureHTTP1TLSConfig(st.tlsCfg)
		ln = tls.NewListener(ln, st.tlsCfg)
	}
	st.ln = ln
	return st, nil
}

func (s *ServerTransport) Start(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln != nil {
		return nil
	}
	if s.closed || s.acceptingStopped {
		return errors.New(errors.CodeFailedPrecondition, "WebSocket listener already stopped")
	}
	if s.listenAddr == "" {
		s.listenAddr = "127.0.0.1:0"
	}
	ln, err := net.Listen("tcp", s.listenAddr)
	if err != nil {
		return errors.Wrap(errors.CodeUnavailable, "failed to bind WebSocket listener", err)
	}
	if s.tlsCfg != nil {
		s.tlsCfg = ensureHTTP1TLSConfig(s.tlsCfg)
		ln = tls.NewListener(ln, s.tlsCfg)
	}
	s.ln = ln
	return nil
}

func (s *ServerTransport) Ready(context.Context) error {
	s.mu.Lock()
	ln := s.ln
	stopped := s.closed || s.acceptingStopped
	s.mu.Unlock()
	if ln == nil || stopped {
		return errors.New(errors.CodeUnavailable, "WebSocket listener not bound").
			WithRetryable(true)
	}
	return nil
}

func (s *ServerTransport) Addr() string {
	s.mu.Lock()
	ln := s.ln
	addr := s.listenAddr
	s.mu.Unlock()
	if ln != nil {
		return ln.Addr().String()
	}
	return addr
}

func (s *ServerTransport) Serve(context.Context, func(context.Context, transport.ByteStream)) error {
	return errors.New(errors.CodeUnimplemented, "ws transport is a native PacketStream transport")
}

// ServePackets accepts WebSocket upgrades over HTTP/1.1 and dispatches each upgraded connection as a PacketStream.
func (s *ServerTransport) ServePackets(ctx context.Context, onPacketStream func(context.Context, transport.PacketStream)) error {
	if err := s.Start(ctx); err != nil {
		return err
	}

	var p http.Protocols
	p.SetHTTP1(true)
	// RFC 6455 upgrade requires HTTP/1.1; do not advertise h2 SETTINGS_ENABLE_CONNECT_PROTOCOL.

	var wg sync.WaitGroup
	defer wg.Wait()

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !isWebSocketUpgrade(r) {
			http.Error(w, "websocket upgrade required", http.StatusUpgradeRequired)
			return
		}
		if !s.isOriginAllowed(r) {
			http.Error(w, "cross-origin WebSocket rejected", http.StatusForbidden)
			return
		}
		if len(s.subprotocols) > 0 && !s.hasMatchingSubprotocol(r) {
			http.Error(w, "unsupported or missing Sec-WebSocket-Protocol", http.StatusBadRequest)
			return
		}

		acceptOpts := &websocket.AcceptOptions{
			Subprotocols:       slices.Clone(s.subprotocols),
			InsecureSkipVerify: true, // Origin validated strictly above per Connect RFC 008 rules.
		}
		conn, err := websocket.Accept(w, r, acceptOpts)
		if err != nil {
			return
		}
		subproto := conn.Subprotocol()
		headerFraming := subproto == SubprotocolArgosPacket
		if headerFraming {
			conn.SetReadLimit(headerFramingReadLimit(s.maxRecv))
		} else {
			conn.SetReadLimit(s.maxRecv)
		}
		if !s.trackConn(conn, &wg) {
			_ = conn.Close(websocket.StatusGoingAway, "server shutting down")
			return
		}

		scheme := "ws"
		if s.tlsCfg != nil || r.TLS != nil {
			scheme = "wss"
		}
		hdrs := make(message.Metadata, len(r.Header))
		for k, vals := range r.Header {
			hdrs[strings.ToLower(k)] = slices.Clone(vals)
		}
		attrs := map[string]string{
			"remote_addr":   r.RemoteAddr,
			"local_addr":    s.Addr(),
			AttrSubprotocol: subproto,
		}
		head := transport.StreamHead{
			Scheme:  scheme,
			Method:  r.Method,
			Path:    r.URL.Path,
			Query:   r.URL.Query(),
			Headers: hdrs,
			Attrs:   attrs,
		}

		streamCtx := ctx
		if r.TLS != nil && len(r.TLS.VerifiedChains) > 0 && len(r.TLS.VerifiedChains[0]) > 0 {
			streamCtx = security.WithPeerCert(streamCtx, r.TLS.VerifiedChains[0][0])
		}
		ps := newWSPacketStream(streamCtx, conn, head, headerFraming, s.maxRecv, s.maxSend)
		go func() {
			defer wg.Done()
			defer s.untrackConn(conn)
			defer ps.Close()
			onPacketStream(streamCtx, ps)
		}()
	})

	srv := &http.Server{
		Handler:   handler,
		Protocols: &p,
		// Bounds only the upgrade handshake; hijacked WebSocket connections
		// are not subject to http.Server timeouts.
		ReadHeaderTimeout: 10 * time.Second,
	}
	s.mu.Lock()
	if s.closed || s.acceptingStopped {
		s.mu.Unlock()
		return nil
	}
	ln := s.ln
	s.httpSrv = srv
	s.mu.Unlock()

	stopWatcher := context.AfterFunc(ctx, func() {
		_ = s.Close(context.Background())
	})
	defer stopWatcher()

	err := srv.Serve(ln)
	s.mu.Lock()
	stoppedAccept := s.acceptingStopped
	closed := s.closed
	s.mu.Unlock()
	if !(stoppedAccept && !closed && ctx.Err() == nil) {
		// Ensure no new streams register (wg.Add) once we start waiting, and that
		// hijacked connections are terminated even when Serve failed on its own.
		_ = s.Close(context.Background())
	}
	if err != nil && !stoppedAccept && !closed && !stderrors.Is(err, http.ErrServerClosed) && ctx.Err() == nil {
		return errors.Wrap(errors.CodeUnavailable, "WebSocket server error", err)
	}
	return nil
}

// trackConn registers a hijacked connection and its handler goroutine. It
// returns false when the transport is already stopping accepts or closing.
func (s *ServerTransport) trackConn(conn *websocket.Conn, wg *sync.WaitGroup) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.acceptingStopped {
		return false
	}
	if s.conns == nil {
		s.conns = make(map[*websocket.Conn]struct{})
	}
	s.conns[conn] = struct{}{}
	wg.Add(1)
	return true
}

func (s *ServerTransport) untrackConn(conn *websocket.Conn) {
	s.mu.Lock()
	delete(s.conns, conn)
	s.mu.Unlock()
}

func (s *ServerTransport) isOriginAllowed(r *http.Request) bool {
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" {
		return true
	}
	if strings.EqualFold(origin, "null") {
		return slices.Contains(s.allowedOrigins, "null") || slices.Contains(s.allowedOrigins, "*")
	}
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" {
		return false
	}
	if strings.EqualFold(u.Host, r.Host) {
		if r.TLS != nil || s.tlsCfg != nil {
			if strings.EqualFold(u.Scheme, "https") || strings.EqualFold(u.Scheme, "wss") {
				return true
			}
		} else {
			return true
		}
	}
	for _, pat := range s.allowedOrigins {
		if pat == "*" || strings.EqualFold(pat, origin) || strings.EqualFold(pat, u.Host) {
			return true
		}
	}
	return false
}

func (s *ServerTransport) hasMatchingSubprotocol(r *http.Request) bool {
	var offered []string
	for _, h := range r.Header.Values("Sec-WebSocket-Protocol") {
		for _, tok := range strings.Split(h, ",") {
			if t := strings.TrimSpace(tok); t != "" {
				offered = append(offered, t)
			}
		}
	}
	for _, tok := range offered {
		if slices.Contains(s.subprotocols, tok) {
			return true
		}
	}
	return false
}

// StopAccept closes the listener / stops accepting new HTTP upgrade requests
// without terminating already-hijacked WebSocket connections until Close is called.
func (s *ServerTransport) StopAccept(ctx context.Context) error {
	s.mu.Lock()
	alreadyStopped := s.acceptingStopped
	s.acceptingStopped = true
	srv := s.httpSrv
	ln := s.ln
	s.mu.Unlock()

	var err error
	if srv != nil {
		err = srv.Shutdown(ctx)
	} else if ln != nil && !alreadyStopped {
		err = ln.Close()
	}
	if err != nil && !stderrors.Is(err, net.ErrClosed) && !stderrors.Is(err, http.ErrServerClosed) {
		return errors.From(err)
	}
	return nil
}

// Close stops accepting upgrades and terminates all active hijacked WebSocket
// connections (http.Server.Shutdown does not track hijacked connections).
// Active connections receive a 1001 Going Away close frame; if ctx expires
// before the close handshakes complete they are closed forcibly.
func (s *ServerTransport) Close(ctx context.Context) error {
	s.mu.Lock()
	alreadyStopped := s.acceptingStopped
	s.acceptingStopped = true
	s.closed = true
	srv := s.httpSrv
	ln := s.ln
	conns := make([]*websocket.Conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	var err error
	if srv != nil {
		err = srv.Shutdown(ctx)
	} else if ln != nil && !alreadyStopped {
		err = ln.Close()
	}
	closeConns(ctx, conns)
	if err != nil && !stderrors.Is(err, net.ErrClosed) && !stderrors.Is(err, http.ErrServerClosed) {
		return errors.From(err)
	}
	return nil
}

func closeConns(ctx context.Context, conns []*websocket.Conn) {
	if len(conns) == 0 {
		return
	}
	var wg sync.WaitGroup
	for _, c := range conns {
		wg.Go(func() {
			_ = c.Close(websocket.StatusGoingAway, "server shutting down")
		})
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		for _, c := range conns {
			_ = c.CloseNow()
		}
	}
}

// ClientOption configures a WebSocket ClientTransport.
type ClientOption func(*ClientTransport)

// WithClientTLSConfig configures TLS for wss:// client connections.
func WithClientTLSConfig(cfg *tls.Config) ClientOption {
	return func(c *ClientTransport) { c.tlsCfg = cfg }
}

// WithClientMaxRecvMsgSize bounds maximum inbound WebSocket payload bytes on ClientTransport.
func WithClientMaxRecvMsgSize(n int64) ClientOption {
	return func(c *ClientTransport) {
		if n > 0 {
			c.maxRecv = n
		}
	}
}

// WithClientMaxSendMsgSize bounds maximum outbound WebSocket message bytes on
// ClientTransport (defaults to transport.DefaultMaxSendMsgSize).
func WithClientMaxSendMsgSize(n int64) ClientOption {
	return func(c *ClientTransport) {
		if n > 0 {
			c.maxSend = n
		}
	}
}

// WithClientHTTPClient configures the HTTP client used by websocket.Dial.
func WithClientHTTPClient(hc *http.Client) ClientOption {
	return func(c *ClientTransport) { c.httpClient = hc }
}

// ClientTransport initiates outbound WebSocket RFC 6455 connections as PacketStreams.
type ClientTransport struct {
	tlsCfg         *tls.Config
	maxRecv        int64
	maxSend        int64
	httpClient     *http.Client
	ownsHTTPClient bool
}

var _ transport.ClientTransport = (*ClientTransport)(nil)

// NewClientTransport creates a WebSocket ClientTransport.
func NewClientTransport(opts ...ClientOption) *ClientTransport {
	c := &ClientTransport{
		maxRecv: int64(transport.DefaultMaxRecvMsgSize),
		maxSend: int64(transport.DefaultMaxSendMsgSize),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	if c.httpClient == nil {
		tr := &http.Transport{
			Proxy:               nil, // Never implicitly read HTTP_PROXY environment variables per AGENTS.md
			TLSClientConfig:     c.tlsCfg,
			ForceAttemptHTTP2:   false,
			TLSNextProto:        make(map[string]func(string, *tls.Conn) http.RoundTripper),
			MaxIdleConns:        100,
			MaxIdleConnsPerHost: 64,
			IdleConnTimeout:     90 * time.Second,
			TLSHandshakeTimeout: 10 * time.Second,
		}
		c.httpClient = &http.Client{Transport: tr}
		c.ownsHTTPClient = true
	}
	return c
}

func (c *ClientTransport) IsSingleSession() bool { return false }

func (c *ClientTransport) OpenByteStream(context.Context, transport.Target, transport.StreamHead) (transport.ByteStream, error) {
	return nil, errors.New(errors.CodeUnimplemented, "ws transport is a native PacketStream transport")
}

// OpenPacketStream opens a WebSocket PacketStream connection to target + head.Path.
func (c *ClientTransport) OpenPacketStream(ctx context.Context, target transport.Target, head transport.StreamHead) (transport.PacketStream, error) {
	scheme := strings.ToLower(head.Scheme)
	if scheme == "" {
		if c.tlsCfg != nil || target.Metadata["tls"] == "true" {
			scheme = "wss"
		} else {
			scheme = "ws"
		}
	} else if scheme == "http" {
		scheme = "ws"
	} else if scheme == "https" {
		scheme = "wss"
	}

	path := head.Path
	if path == "" {
		path = "/"
	} else if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}

	u := &url.URL{
		Scheme: scheme,
		Host:   target.Address,
		Path:   path,
	}
	if len(head.Query) > 0 {
		u.RawQuery = url.Values(head.Query).Encode()
	}

	var subprotos []string
	if head.Attrs != nil && head.Attrs[AttrSubprotocol] != "" {
		for _, tok := range strings.Split(head.Attrs[AttrSubprotocol], ",") {
			if t := strings.TrimSpace(tok); t != "" {
				subprotos = append(subprotos, t)
			}
		}
	} else if sp := head.Headers.Get("sec-websocket-protocol"); sp != "" {
		for _, tok := range strings.Split(sp, ",") {
			if t := strings.TrimSpace(tok); t != "" {
				subprotos = append(subprotos, t)
			}
		}
	}

	hdr := make(http.Header)
	isConnect := slices.ContainsFunc(subprotos, func(s string) bool {
		return strings.HasPrefix(s, SubprotocolPrefix)
	})
	for k, vals := range head.Headers {
		lk := strings.ToLower(k)
		if lk == "host" || lk == "upgrade" || lk == "connection" || strings.HasPrefix(lk, "sec-websocket-") {
			continue
		}
		if isConnect && (strings.HasPrefix(lk, "connect-") || strings.HasPrefix(lk, "x-argos-")) {
			continue
		}
		for _, v := range vals {
			hdr.Add(k, v)
		}
	}

	dialOpts := &websocket.DialOptions{
		HTTPClient:   c.httpClient,
		HTTPHeader:   hdr,
		Subprotocols: subprotos,
	}
	conn, resp, err := websocket.Dial(ctx, u.String(), dialOpts)
	if err != nil {
		return nil, mapDialError(err, resp)
	}

	negotiated := conn.Subprotocol()
	if len(subprotos) > 0 && !slices.Contains(subprotos, negotiated) {
		_ = conn.CloseNow()
		return nil, errors.Newf(errors.CodeInternal, "server echoed unoffered WebSocket subprotocol %q", negotiated).
			WithDomain(errors.DomainProtocol)
	}

	resHead := head.Clone()
	resHead.Scheme = scheme
	if resHead.Attrs == nil {
		resHead.Attrs = make(map[string]string)
	}
	resHead.Attrs[AttrSubprotocol] = negotiated

	headerFraming := negotiated == SubprotocolArgosPacket || resHead.Attrs[AttrHeaderFraming] == "true"
	if headerFraming {
		conn.SetReadLimit(headerFramingReadLimit(c.maxRecv))
	} else {
		conn.SetReadLimit(c.maxRecv)
	}
	return newWSPacketStream(ctx, conn, resHead, headerFraming, c.maxRecv, c.maxSend), nil
}

func (c *ClientTransport) Close(context.Context) error {
	if c.ownsHTTPClient && c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// Descriptor exposes WebSocket transport registration metadata for plugin.Catalog.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:         plugin.Ref{Kind: plugin.KindTransport, Name: "ws"},
		Version:     "0.1.0",
		Description: "RFC 6455 WebSocket PacketStream transport with optional Connect RFC 008 subprotocol support",
		New: func(_ context.Context, cfg config.Decoder, _ plugin.Resolver) (plugin.Instance, error) {
			addr := "127.0.0.1:0"
			var opts []ServerOption
			if cfg != nil {
				if a := cfg.String("listen", ""); a != "" {
					addr = a
				}
				if m := cfg.Int("max_recv_msg_size", 0); m > 0 {
					opts = append(opts, WithMaxRecvMsgSize(int64(m)))
				}
				if m := cfg.Int("max_send_msg_size", 0); m > 0 {
					opts = append(opts, WithMaxSendMsgSize(int64(m)))
				}
				if subs := stringList(cfg, "subprotocols"); len(subs) > 0 {
					opts = append(opts, WithSubprotocols(subs...))
				}
				if origins := stringList(cfg, "allowed_origins"); len(origins) > 0 {
					opts = append(opts, WithAllowedOrigins(origins...))
				}
			}
			return newServerTransport(addr, opts...), nil
		},
	}
}

// stringList reads a list-valued config key accepting YAML/JSON sequences or
// comma-separated strings (as supplied via --set flags).
func stringList(cfg config.Decoder, key string) []string {
	v, ok := cfg.Get(key)
	if !ok || v == nil {
		return nil
	}
	var out []string
	add := func(s string) {
		for _, tok := range strings.Split(s, ",") {
			if t := strings.TrimSpace(tok); t != "" {
				out = append(out, t)
			}
		}
	}
	switch vv := v.(type) {
	case string:
		add(vv)
	case []string:
		for _, s := range vv {
			add(s)
		}
	case []any:
		for _, e := range vv {
			if s, ok := e.(string); ok {
				add(s)
			}
		}
	}
	return out
}

type wsEnvelopePacket struct {
	Headers message.Metadata  `json:"headers,omitempty"`
	Attrs   map[string]string `json:"attrs,omitempty"`
	Payload string            `json:"payload,omitempty"`
}

type wsPacketStream struct {
	ctx            context.Context
	conn           *websocket.Conn
	headerFraming  bool
	maxRecv        int64
	maxSend        int64
	closeWriteText string

	headMu sync.RWMutex
	head   transport.StreamHead

	trailersMu sync.Mutex
	trailers   message.Metadata

	writeMu        sync.Mutex
	closeWriteOnce sync.Once
	closeOnce      sync.Once
}

func newWSPacketStream(ctx context.Context, conn *websocket.Conn, head transport.StreamHead, headerFraming bool, maxRecv, maxSend int64) *wsPacketStream {
	var closeWriteText string
	if head.Attrs != nil {
		closeWriteText = head.Attrs[AttrCloseWriteText]
	}
	return &wsPacketStream{
		ctx:            ctx,
		conn:           conn,
		headerFraming:  headerFraming,
		maxRecv:        maxRecv,
		maxSend:        maxSend,
		closeWriteText: closeWriteText,
		head:           head.Clone(),
	}
}

func (s *wsPacketStream) Context() context.Context { return s.ctx }

func (s *wsPacketStream) Head() transport.StreamHead {
	s.headMu.RLock()
	defer s.headMu.RUnlock()
	return s.head.Clone()
}

const attrReplaceHeaders = "ws.internal.replace_headers"

func (s *wsPacketStream) WriteHead(_ context.Context, head transport.StreamHead) error {
	s.headMu.Lock()
	cp := s.head.Clone()
	if head.Attrs[attrReplaceHeaders] == "true" {
		cp.Headers = head.Headers.Clone()
		if cp.Headers == nil {
			cp.Headers = make(message.Metadata)
		}
	} else if len(head.Headers) > 0 {
		cp.Headers = message.EnsureMetadata(cp.Headers)
		for k, vals := range head.Headers {
			cp.Headers.Set(k, vals...)
		}
	}
	if len(head.Attrs) > 0 {
		if cp.Attrs == nil {
			cp.Attrs = make(map[string]string, len(head.Attrs))
		}
		for k, v := range head.Attrs {
			if k == attrReplaceHeaders {
				continue
			}
			cp.Attrs[k] = v
		}
		if cw := cp.Attrs[AttrCloseWriteText]; cw != "" {
			s.closeWriteText = cw
		}
	}
	if head.Scheme != "" {
		cp.Scheme = head.Scheme
	}
	if head.Method != "" {
		cp.Method = head.Method
	}
	if head.Path != "" {
		cp.Path = head.Path
	}
	s.head = cp
	s.headMu.Unlock()
	return nil
}

func (s *wsPacketStream) Trailers() message.Metadata {
	s.trailersMu.Lock()
	defer s.trailersMu.Unlock()
	return s.trailers.Clone()
}

func (s *wsPacketStream) WriteTrailers(trailers message.Metadata) error {
	s.trailersMu.Lock()
	s.trailers = trailers.Clone()
	s.trailersMu.Unlock()
	return nil
}

func (s *wsPacketStream) ReadPacket(ctx context.Context) (*transport.Packet, error) {
	msgType, raw, err := s.conn.Read(ctx)
	if err != nil {
		return nil, mapReadError(ctx, err)
	}
	if s.headerFraming {
		if msgType != websocket.MessageText {
			return nil, errors.New(errors.CodeDataLoss, "argos.packet.v1 frame must be UTF-8 text JSON").
				WithDomain(errors.DomainProtocol)
		}
		var env wsEnvelopePacket
		if err := json.Unmarshal(raw, &env); err != nil {
			return nil, errors.Wrap(errors.CodeDataLoss, "malformed argos.packet.v1 JSON envelope", err).
				WithDomain(errors.DomainProtocol)
		}
		payload, decErr := base64.StdEncoding.DecodeString(env.Payload)
		if decErr != nil {
			return nil, errors.Wrap(errors.CodeDataLoss, "malformed argos.packet.v1 base64 payload", decErr).
				WithDomain(errors.DomainProtocol)
		}
		if s.maxRecv > 0 && int64(len(payload)) > s.maxRecv {
			return nil, errors.Newf(errors.CodeResourceExhausted, "WebSocket payload %d exceeds limit %d", len(payload), s.maxRecv).
				WithDomain(errors.DomainProtocol)
		}
		attrs := env.Attrs
		if attrs == nil {
			attrs = make(map[string]string)
		}
		if attrs[AttrMessageType] == "" {
			attrs[AttrMessageType] = MessageTypeText
		}
		return &transport.Packet{
			Headers: env.Headers,
			Attrs:   attrs,
			Payload: payload,
		}, nil
	}

	wsType := MessageTypeBinary
	if msgType == websocket.MessageText {
		wsType = MessageTypeText
	}
	return &transport.Packet{
		Attrs: map[string]string{
			AttrMessageType: wsType,
		},
		Payload: raw,
	}, nil
}

func (s *wsPacketStream) WritePacket(ctx context.Context, pkt *transport.Packet) error {
	if pkt == nil {
		return nil
	}
	payload := pkt.Payload
	if s.maxSend > 0 && int64(len(payload)) > s.maxSend {
		return errors.Newf(errors.CodeResourceExhausted, "WebSocket payload %d exceeds limit %d", len(payload), s.maxSend).
			WithDomain(errors.DomainProtocol)
	}

	msgType := websocket.MessageBinary
	if pkt.Attrs != nil && pkt.Attrs[AttrMessageType] == MessageTypeText {
		msgType = websocket.MessageText
	}
	if s.headerFraming {
		if s.maxSend > 0 && int64(base64.StdEncoding.EncodedLen(len(payload))) > s.maxSend {
			return errors.Newf(errors.CodeResourceExhausted, "WebSocket encoded payload %d exceeds limit %d",
				base64.StdEncoding.EncodedLen(len(payload)), s.maxSend).
				WithDomain(errors.DomainProtocol)
		}
		env := wsEnvelopePacket{
			Headers: pkt.Headers,
			Attrs:   pkt.Attrs,
			Payload: base64.StdEncoding.EncodeToString(payload),
		}
		b, err := json.Marshal(env)
		if err != nil {
			return errors.Wrap(errors.CodeInternal, "failed to encode WebSocket packet envelope", err).
				WithDomain(errors.DomainProtocol)
		}
		if s.maxSend > 0 && int64(len(b)) > s.maxSend {
			return errors.Newf(errors.CodeResourceExhausted, "WebSocket encoded frame %d exceeds limit %d", len(b), s.maxSend).
				WithDomain(errors.DomainProtocol)
		}
		payload = b
		msgType = websocket.MessageText
	}

	s.writeMu.Lock()
	err := s.conn.Write(ctx, msgType, payload)
	s.writeMu.Unlock()
	if err != nil {
		return mapWriteError(ctx, err)
	}
	return nil
}

func (s *wsPacketStream) CloseWrite() error {
	var writeErr error
	s.closeWriteOnce.Do(func() {
		if s.closeWriteText == "" {
			return
		}
		s.writeMu.Lock()
		err := s.conn.Write(s.ctx, websocket.MessageText, []byte(s.closeWriteText))
		s.writeMu.Unlock()
		if err != nil {
			status := websocket.CloseStatus(err)
			if status != websocket.StatusNormalClosure && !stderrors.Is(err, net.ErrClosed) && !stderrors.Is(err, io.EOF) {
				writeErr = mapWriteError(s.ctx, err)
			}
		}
	})
	return writeErr
}

func (s *wsPacketStream) Close() error {
	var closeErr error
	s.closeOnce.Do(func() {
		code := websocket.StatusNormalClosure
		s.headMu.RLock()
		if s.head.Attrs != nil && s.head.Attrs[AttrCloseCode] != "" {
			if c, err := strconv.Atoi(s.head.Attrs[AttrCloseCode]); err == nil {
				code = websocket.StatusCode(c)
			}
		}
		s.headMu.RUnlock()
		closeErr = s.conn.Close(code, "")
	})
	return closeErr
}

func isWebSocketUpgrade(r *http.Request) bool {
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		return false
	}
	for _, v := range r.Header.Values("Connection") {
		for _, tok := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(tok), "upgrade") {
				return true
			}
		}
	}
	return false
}

func mapReadError(ctx context.Context, err error) error {
	if stderrors.Is(err, io.EOF) {
		return io.EOF
	}
	status := websocket.CloseStatus(err)
	if status == websocket.StatusNormalClosure {
		return io.EOF
	}
	if stderrors.Is(err, websocket.ErrMessageTooBig) || status == websocket.StatusMessageTooBig || strings.Contains(strings.ToLower(err.Error()), "read limited") {
		return errors.Wrap(errors.CodeResourceExhausted, "WebSocket message exceeds MaxRecvMsgSize", err).
			WithDomain(errors.DomainProtocol)
	}
	if status == websocket.StatusProtocolError || status == websocket.StatusInvalidFramePayloadData || status == websocket.StatusCode(3102) {
		return errors.Newf(errors.CodeInternal, "WebSocket closed with protocol error code %d", status).
			WithDomain(errors.DomainProtocol)
	}
	if ctx != nil && ctx.Err() != nil {
		return errors.From(ctx.Err())
	}
	if stderrors.Is(err, net.ErrClosed) {
		return io.EOF
	}
	return errors.Wrap(errors.CodeUnavailable, "WebSocket read failed", err).
		WithDomain(errors.DomainProtocol)
}

func mapWriteError(ctx context.Context, err error) error {
	if ctx != nil && ctx.Err() != nil {
		return errors.From(ctx.Err())
	}
	return errors.Wrap(errors.CodeUnavailable, "WebSocket write failed", err).
		WithDomain(errors.DomainProtocol)
}

func mapDialError(err error, resp *http.Response) error {
	if resp == nil {
		return errors.Wrap(errors.CodeUnavailable, "WebSocket dial failed", err).
			WithRetryable(true)
	}
	if resp.Body != nil {
		defer resp.Body.Close()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		var cw connectErrorWire
		if len(body) > 0 && json.Unmarshal(body, &cw) == nil && (cw.Code != "" || cw.Message != "" || len(cw.Details) > 0) {
			return decodeConnectErrorWire(&cw, resp.StatusCode)
		}
	}
	ae := errors.Newf(connectHTTPStatusToCode(resp.StatusCode), "WebSocket handshake HTTP %d: %v", resp.StatusCode, err).
		WithDomain(errors.DomainProtocol)
	if resp.StatusCode == 502 || resp.StatusCode == 503 || resp.StatusCode == 504 {
		ae = ae.WithRetryable(true)
	}
	return ae
}
