// Package httptransport provides a 100% protocol-agnostic ByteStream ServerTransport
// and ClientTransport built on Go 1.27 standard library net/http (supporting
// HTTP/1.1, HTTP/2, cleartext h2c, full-duplex streaming, and Trailers).
package httptransport

import (
	"context"
	"crypto/tls"
	"encoding/json"
	stderrors "errors"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/security"
	"github.com/argos-io/argos/core/transport"
)

// ServerOption configures an HTTP ServerTransport.
type ServerOption func(*ServerTransport)

// WithTLS configures TLS on the HTTP ServerTransport.
func WithTLS(cfg *tls.Config) ServerOption {
	return func(s *ServerTransport) { s.tlsConfig = cfg }
}

// WithProtocols configures supported HTTP protocol versions (default all true).
func WithProtocols(http1, http2, h2c bool) ServerOption {
	return func(s *ServerTransport) {
		s.enableH1 = http1
		s.enableH2 = http2
		s.enableH2C = h2c
	}
}

// Default connection-level limits. ReadTimeout/WriteTimeout are deliberately
// not set because they would sever long-lived full-duplex streams; per-call
// deadlines are enforced by the protocol layer instead.
const (
	DefaultReadHeaderTimeout = 10 * time.Second
	DefaultIdleTimeout       = 2 * time.Minute
	DefaultMaxHeaderBytes    = 1 << 20
)

// WithReadHeaderTimeout bounds how long a client may take to send request
// headers (slowloris protection). Zero or negative disables the limit.
func WithReadHeaderTimeout(d time.Duration) ServerOption {
	return func(s *ServerTransport) { s.readHeaderTimeout = d }
}

// WithIdleTimeout bounds keep-alive idle time between requests. Zero or
// negative disables the limit.
func WithIdleTimeout(d time.Duration) ServerOption {
	return func(s *ServerTransport) { s.idleTimeout = d }
}

// WithMaxHeaderBytes bounds the total request header size.
func WithMaxHeaderBytes(n int) ServerOption {
	return func(s *ServerTransport) { s.maxHeaderBytes = n }
}

// ServerTransport accepts HTTP/1.1, HTTP/2, and h2c requests as transport.ByteStreams.
type ServerTransport struct {
	listener  net.Listener
	tlsConfig *tls.Config
	enableH1  bool
	enableH2  bool
	enableH2C bool

	readHeaderTimeout time.Duration
	idleTimeout       time.Duration
	maxHeaderBytes    int

	mu               sync.Mutex
	srv              *http.Server
	cancelBase       context.CancelFunc
	acceptingStopped bool
	closed           bool
}

func newServerTransport(opts ...ServerOption) *ServerTransport {
	s := &ServerTransport{
		enableH1:          true,
		enableH2:          true,
		enableH2C:         true,
		readHeaderTimeout: DefaultReadHeaderTimeout,
		idleTimeout:       DefaultIdleTimeout,
		maxHeaderBytes:    DefaultMaxHeaderBytes,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

func (s *ServerTransport) bind(address string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.acceptingStopped {
		return errors.New(errors.CodeFailedPrecondition, "http ServerTransport is closed")
	}
	if s.listener != nil {
		return nil
	}
	ln, err := net.Listen("tcp", address)
	if err != nil {
		return errors.Wrap(errors.CodeUnavailable, "failed to listen HTTP address", err)
	}
	if s.tlsConfig != nil {
		// Serve() over a raw tls.Listener does not configure ALPN the way
		// ServeTLS does, so advertise the enabled protocols explicitly;
		// otherwise HTTP/2 (and therefore gRPC) over TLS silently falls back
		// to HTTP/1.1. A caller-provided NextProtos is respected verbatim.
		cfg := s.tlsConfig.Clone()
		if len(cfg.NextProtos) == 0 {
			if s.enableH2 {
				cfg.NextProtos = append(cfg.NextProtos, "h2")
			}
			if s.enableH1 {
				cfg.NextProtos = append(cfg.NextProtos, "http/1.1")
			}
		}
		s.tlsConfig = cfg
		ln = tls.NewListener(ln, cfg)
	}
	s.listener = ln
	return nil
}

// Listen binds an HTTP ServerTransport immediately to address (e.g. "127.0.0.1:0").
func Listen(address string, opts ...ServerOption) (*ServerTransport, error) {
	s := newServerTransport(opts...)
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

func (s *ServerTransport) Serve(ctx context.Context, onStream func(ctx context.Context, bs transport.ByteStream)) error {
	s.mu.Lock()
	ln := s.listener
	tlsCfg := s.tlsConfig
	s.mu.Unlock()
	if ln == nil {
		return errors.New(errors.CodeFailedPrecondition, "http ServerTransport listener is nil")
	}

	var p http.Protocols
	p.SetHTTP1(s.enableH1)
	p.SetHTTP2(s.enableH2)
	if tlsCfg == nil {
		p.SetUnencryptedHTTP2(s.enableH2C)
	}

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rc := http.NewResponseController(w)
		_ = rc.EnableFullDuplex()

		scheme := "http"
		if r.TLS != nil {
			scheme = "https"
		} else if r.ProtoMajor == 2 {
			scheme = "h2c"
		}

		headers := fromHTTPHeader(r.Header)
		if r.Host != "" && headers.Get("host") == "" {
			headers.Set("host", r.Host)
		}

		inHead := transport.StreamHead{
			Scheme:  scheme,
			Method:  r.Method,
			Path:    r.URL.Path,
			Query:   r.URL.Query(),
			Headers: headers,
			Attrs: map[string]string{
				"remote_addr": r.RemoteAddr,
				"local_addr":  s.Addr(),
				"proto":       r.Proto,
			},
		}

		reqCtx := r.Context()
		if r.TLS != nil && len(r.TLS.VerifiedChains) > 0 && len(r.TLS.VerifiedChains[0]) > 0 {
			reqCtx = security.WithPeerCert(reqCtx, r.TLS.VerifiedChains[0][0])
		}

		bs := &httpServerByteStream{
			ctx:    reqCtx,
			w:      w,
			r:      r,
			rc:     rc,
			body:   eofTrackingReader{r: r.Body},
			inHead: inHead,
			inTrl:  fromHTTPHeader(r.Trailer),
		}
		onStream(reqCtx, bs)
		_ = bs.Close()
	})

	// Handler contexts derive from a transport-owned base context (keeping
	// Serve ctx values but not its cancellation) so a hard stop can cancel
	// long-lived streaming handlers that would otherwise pin Shutdown forever.
	baseCtx, cancelBase := context.WithCancel(context.WithoutCancel(ctx))
	srv := &http.Server{
		Handler:           handler,
		Protocols:         &p,
		TLSConfig:         tlsCfg,
		ReadHeaderTimeout: max(s.readHeaderTimeout, 0),
		IdleTimeout:       max(s.idleTimeout, 0),
		MaxHeaderBytes:    s.maxHeaderBytes,
		BaseContext:       func(net.Listener) context.Context { return baseCtx },
	}

	s.mu.Lock()
	if s.closed || s.acceptingStopped {
		s.mu.Unlock()
		cancelBase()
		return nil
	}
	s.srv = srv
	s.cancelBase = cancelBase
	s.mu.Unlock()

	// Cancelling the Serve ctx is a hard stop: graceful draining is performed
	// via Close(ctx) (core/server Drain) before the run context is cancelled.
	stopWatch := context.AfterFunc(ctx, s.forceStop)
	defer stopWatch()

	err := srv.Serve(ln)
	s.mu.Lock()
	stopped := s.closed || s.acceptingStopped
	s.mu.Unlock()
	if stopped || stderrors.Is(err, http.ErrServerClosed) || stderrors.Is(err, net.ErrClosed) || ctx.Err() != nil {
		return nil
	}
	return errors.Wrap(errors.CodeUnavailable, "HTTP server terminated", err)
}

func (s *ServerTransport) ServePackets(context.Context, func(context.Context, transport.PacketStream)) error {
	return errors.New(errors.CodeUnimplemented, "httptransport is a native ByteStream transport")
}

// StopAccept stops accepting new connections by closing the listener without
// cancelling active handlers, allowing core/server.Drain to complete in-flight work.
func (s *ServerTransport) StopAccept(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.acceptingStopped = true
	if s.listener != nil {
		if err := s.listener.Close(); err != nil && !stderrors.Is(err, net.ErrClosed) {
			return errors.Wrap(errors.CodeInternal, "failed to stop HTTP listener", err)
		}
	}
	return nil
}

// Close stops accepting new connections and gracefully waits for in-flight
// requests until ctx expires; it then cancels handler contexts and force-closes
// any remaining connections so shutdown is always bounded by ctx.
func (s *ServerTransport) Close(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	srv := s.srv
	cancelBase := s.cancelBase
	ln := s.listener
	s.mu.Unlock()

	if srv == nil {
		if ln != nil {
			if err := ln.Close(); err != nil && !stderrors.Is(err, net.ErrClosed) {
				return errors.Wrap(errors.CodeInternal, "failed to close HTTP listener", err)
			}
		}
		return nil
	}
	if err := srv.Shutdown(ctx); err != nil && !stderrors.Is(err, net.ErrClosed) {
		s.forceStop()
		return errors.From(err)
	}
	if cancelBase != nil {
		cancelBase()
	}
	return nil
}

// forceStop cancels every handler context and closes the listener and all
// connections without waiting for in-flight requests.
func (s *ServerTransport) forceStop() {
	s.mu.Lock()
	s.closed = true
	srv := s.srv
	cancelBase := s.cancelBase
	ln := s.listener
	s.mu.Unlock()

	if cancelBase != nil {
		cancelBase()
	}
	if srv != nil {
		_ = srv.Close()
		return
	}
	if ln != nil {
		_ = ln.Close()
	}
}

type eofTrackingReader struct {
	r      io.Reader
	sawEOF atomic.Bool
}

func (e *eofTrackingReader) Read(p []byte) (int, error) {
	if e.r == nil {
		e.sawEOF.Store(true)
		return 0, io.EOF
	}
	n, err := e.r.Read(p)
	if stderrors.Is(err, io.EOF) {
		e.sawEOF.Store(true)
	}
	return n, err
}

type httpServerByteStream struct {
	ctx    context.Context
	w      http.ResponseWriter
	r      *http.Request
	rc     *http.ResponseController
	body   eofTrackingReader
	inHead transport.StreamHead
	inTrl  message.Metadata

	mu          sync.Mutex
	headWritten bool
}

func (s *httpServerByteStream) Context() context.Context   { return s.ctx }
func (s *httpServerByteStream) Head() transport.StreamHead { return s.inHead.Clone() }
func (s *httpServerByteStream) Reader() io.Reader          { return &s.body }
func (s *httpServerByteStream) Writer() io.Writer          { return s }

func (s *httpServerByteStream) WriteHead(_ context.Context, head transport.StreamHead) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.headWritten {
		return nil
	}
	s.headWritten = true

	hdr := s.w.Header()
	for k, vals := range head.Headers {
		for _, v := range vals {
			hdr.Add(k, v)
		}
	}
	status := http.StatusOK
	rawStatus := head.Attrs["http.status"]
	if rawStatus == "" {
		rawStatus = head.Attrs["status"]
	}
	if rawStatus != "" {
		if code, err := strconv.Atoi(rawStatus); err == nil && code >= 100 && code <= 599 {
			status = code
		}
	}
	s.w.WriteHeader(status)
	return nil
}

func (s *httpServerByteStream) Write(p []byte) (int, error) {
	_ = s.WriteHead(s.ctx, transport.StreamHead{})
	return s.w.Write(p)
}

func (s *httpServerByteStream) Flush() error {
	return s.rc.Flush()
}

func (s *httpServerByteStream) Trailers() message.Metadata {
	if s.body.sawEOF.Load() && len(s.r.Trailer) > 0 {
		return fromHTTPHeader(s.r.Trailer)
	}
	return s.inTrl.Clone()
}

func (s *httpServerByteStream) WriteTrailers(trailers message.Metadata) error {
	s.mu.Lock()
	hdr := s.w.Header()
	for k, vals := range trailers {
		key := http.TrailerPrefix + k
		hdr[key] = append(hdr[key], vals...)
	}
	if !s.headWritten {
		s.headWritten = true
		s.w.WriteHeader(http.StatusOK)
	}
	s.mu.Unlock()
	return s.rc.Flush()
}

func (s *httpServerByteStream) CloseWrite() error {
	return s.Flush()
}

// Close unblocks any unread request body reader when EOF has not been observed.
func (s *httpServerByteStream) Close() error {
	if !s.body.sawEOF.Load() && s.rc != nil {
		_ = s.rc.SetReadDeadline(time.Now())
	}
	return nil
}

// ClientOption configures an HTTP ClientTransport.
type ClientOption func(*ClientTransport)

// WithClientTLS configures TLS for the HTTP ClientTransport.
func WithClientTLS(cfg *tls.Config) ClientOption {
	return func(c *ClientTransport) { c.tlsConfig = cfg }
}

// WithForceH2C forces cleartext HTTP/2 (h2c) for all non-TLS HTTP requests.
func WithForceH2C(force bool) ClientOption {
	return func(c *ClientTransport) { c.forceH2C = force }
}

// ClientTransport opens outbound HTTP/1.1, HTTP/2, or h2c ByteStreams using DisableCompression: true
// and async Do() + io.Pipe() to eliminate full-duplex streaming deadlocks.
type ClientTransport struct {
	tlsConfig *tls.Config
	forceH2C  bool
	stdClient *http.Client
	h2cClient *http.Client

	// mu guards active/closed: in-flight streams are tracked so Close can
	// cancel their requests instead of leaving them pinned to the transport.
	mu     sync.Mutex
	active map[*httpClientByteStream]struct{}
	closed bool
}

// NewClientTransport creates an HTTP ClientTransport obeying Argos streaming and compression invariants.
func NewClientTransport(opts ...ClientOption) *ClientTransport {
	c := &ClientTransport{}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}

	var stdProto http.Protocols
	stdProto.SetHTTP1(true)
	stdProto.SetHTTP2(true)

	noRedirect := func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

	stdTr := &http.Transport{
		Proxy:                 nil,  // Mandatory per AGENTS.md: zero implicit env reads (no HTTP_PROXY)
		DisableCompression:    true, // Mandatory per AGENTS.md: codec layer owns Content-Encoding
		Protocols:             &stdProto,
		TLSClientConfig:       c.tlsConfig,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	c.stdClient = &http.Client{Transport: stdTr, CheckRedirect: noRedirect}

	var h2cProto http.Protocols
	h2cProto.SetUnencryptedHTTP2(true)
	h2cTr := &http.Transport{
		Proxy:                 nil,
		DisableCompression:    true,
		Protocols:             &h2cProto,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	c.h2cClient = &http.Client{Transport: h2cTr, CheckRedirect: noRedirect}

	return c
}

func (c *ClientTransport) IsSingleSession() bool { return false }

func (c *ClientTransport) OpenByteStream(ctx context.Context, target transport.Target, head transport.StreamHead) (transport.ByteStream, error) {
	scheme := "http"
	useH2C := c.forceH2C || head.Scheme == "h2c" || target.Metadata["h2c"] == "true" || head.Attrs["http.h2c"] == "true"
	if c.tlsConfig != nil || head.Scheme == "https" {
		scheme = "https"
		useH2C = false
	}

	path := head.Path
	if path == "" {
		path = "/"
	}
	if !strings.HasPrefix(path, "/") {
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

	method := strings.ToUpper(head.Method)
	if method == "" {
		method = http.MethodPost
	}

	noBody := method == http.MethodGet || method == http.MethodHead || head.Attrs["http.no_body"] == "true"
	var (
		pr      *io.PipeReader
		pw      *io.PipeWriter
		reqBody io.Reader
	)
	if !noBody {
		pr, pw = io.Pipe()
		reqBody = pr
	}

	// Each stream owns a cancellable request context so Close can abort a
	// round trip whose response headers never arrive (otherwise Close would
	// wait on Do forever when ctx has no deadline).
	reqCtx, cancel := context.WithCancel(ctx)

	req, err := http.NewRequestWithContext(reqCtx, method, u.String(), reqBody)
	if err != nil {
		cancel()
		if pw != nil {
			_ = pw.Close()
		}
		return nil, errors.Wrap(errors.CodeInvalidArgument, "failed to construct HTTP request", err)
	}
	var hostHeader, authorityHeader string
	for k, vals := range head.Headers {
		lk := strings.ToLower(k)
		if lk == "host" {
			if len(vals) > 0 && vals[0] != "" {
				hostHeader = vals[0]
			}
			continue
		}
		if lk == ":authority" {
			if len(vals) > 0 && vals[0] != "" {
				authorityHeader = vals[0]
			}
			continue
		}
		for _, v := range vals {
			req.Header.Add(k, v)
		}
	}
	if hostHeader != "" {
		req.Host = hostHeader
	} else if authorityHeader != "" {
		req.Host = authorityHeader
	}

	httpCli := c.stdClient
	if useH2C {
		httpCli = c.h2cClient
	}

	bs := &httpClientByteStream{
		ctx:       ctx,
		cancel:    cancel,
		pw:        pw,
		pr:        pr,
		respReady: make(chan struct{}),
		owner:     c,
	}
	bs.reader.bs = bs
	bs.writer.bs = bs

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		cancel()
		if pw != nil {
			_ = pw.Close()
		}
		return nil, errors.New(errors.CodeFailedPrecondition, "HTTP client transport is closed")
	}
	if c.active == nil {
		c.active = make(map[*httpClientByteStream]struct{})
	}
	c.active[bs] = struct{}{}
	c.mu.Unlock()

	go func() {
		resp, doErr := httpCli.Do(req)
		if doErr != nil && pr != nil {
			_ = pr.CloseWithError(mapClientErr("HTTP request failed", doErr))
		}
		bs.mu.Lock()
		bs.resp = resp
		bs.doErr = doErr
		if resp != nil {
			bs.respHead = transport.StreamHead{
				Scheme:  scheme,
				Method:  method,
				Path:    path,
				Headers: fromHTTPHeader(resp.Header),
				Attrs: map[string]string{
					"http.status": strconv.Itoa(resp.StatusCode),
					"proto":       resp.Proto,
				},
			}
		}
		bs.mu.Unlock()
		close(bs.respReady)
	}()

	return bs, nil
}

func (c *ClientTransport) OpenPacketStream(context.Context, transport.Target, transport.StreamHead) (transport.PacketStream, error) {
	return nil, errors.New(errors.CodeUnimplemented, "httptransport is a native ByteStream transport")
}

// Close cancels every in-flight request opened through this transport (their
// readers observe CANCELED), rejects new streams and releases idle
// connections. It is idempotent.
func (c *ClientTransport) Close(context.Context) error {
	c.mu.Lock()
	c.closed = true
	active := c.active
	c.active = nil
	c.mu.Unlock()
	for bs := range active {
		bs.abort()
	}
	if tr, ok := c.stdClient.Transport.(*http.Transport); ok {
		tr.CloseIdleConnections()
	}
	if tr, ok := c.h2cClient.Transport.(*http.Transport); ok {
		tr.CloseIdleConnections()
	}
	return nil
}

func (c *ClientTransport) untrack(bs *httpClientByteStream) {
	c.mu.Lock()
	delete(c.active, bs)
	c.mu.Unlock()
}

var _ transport.EarlyResponseObserver = (*httpClientByteStream)(nil)

const closeWriteFlushGrace = 50 * time.Millisecond

type httpClientByteStream struct {
	ctx       context.Context
	cancel    context.CancelFunc
	pw        *io.PipeWriter
	pr        *io.PipeReader
	respReady chan struct{}
	owner     *ClientTransport
	reader    lazyRespReader
	writer    clientPipeWriter

	mu          sync.Mutex
	resp        *http.Response
	doErr       error
	respHead    transport.StreamHead
	outTrl      message.Metadata
	closed      bool
	writeClosed bool
}

type clientPipeWriter struct {
	bs *httpClientByteStream
}

func (w *clientPipeWriter) Write(p []byte) (int, error) {
	n, err := w.bs.pw.Write(p)
	if stderrors.Is(err, io.ErrClosedPipe) {
		w.bs.mu.Lock()
		localClosed := w.bs.closed || w.bs.writeClosed
		w.bs.mu.Unlock()
		if localClosed {
			return n, err
		}
		<-w.bs.respReady
		w.bs.mu.Lock()
		doErr := w.bs.doErr
		w.bs.mu.Unlock()
		if doErr != nil {
			return n, mapClientErr("HTTP request failed", doErr)
		}
	}
	return n, err
}

func (s *httpClientByteStream) Context() context.Context { return s.ctx }

// ResponseReady reports whether peer HTTP response headers have already arrived.
func (s *httpClientByteStream) ResponseReady() bool {
	select {
	case <-s.respReady:
		s.mu.Lock()
		ok := s.resp != nil
		s.mu.Unlock()
		return ok
	default:
		return false
	}
}

func (s *httpClientByteStream) waitResp() (*http.Response, error) {
	<-s.respReady
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.doErr != nil {
		return nil, s.doErr
	}
	return s.resp, nil
}

func (s *httpClientByteStream) Head() transport.StreamHead {
	_, _ = s.waitResp()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.respHead.Clone()
}

func (s *httpClientByteStream) WriteHead(context.Context, transport.StreamHead) error { return nil }

func (s *httpClientByteStream) Reader() io.Reader {
	return &s.reader
}

func (s *httpClientByteStream) Writer() io.Writer {
	if s.pw == nil {
		return io.Discard
	}
	return &s.writer
}

func (s *httpClientByteStream) Flush() error { return nil }

func (s *httpClientByteStream) WriteTrailers(trailers message.Metadata) error {
	s.mu.Lock()
	s.outTrl = trailers.Clone()
	s.mu.Unlock()
	return nil
}

func (s *httpClientByteStream) Trailers() message.Metadata {
	resp, err := s.waitResp()
	if err != nil || resp == nil {
		return nil
	}
	return fromHTTPHeader(resp.Trailer)
}

func (s *httpClientByteStream) CloseWrite() error {
	s.mu.Lock()
	s.writeClosed = true
	s.mu.Unlock()
	if s.pw != nil {
		return s.pw.Close()
	}
	return nil
}

// Close releases the stream. If CloseWrite was explicitly called (for example
// PatternOneWay where core/client returns right after CloseWrite) and response
// headers have not arrived yet, Close allows a brief bounded grace window so
// the request completes delivery cleanly without ever blocking indefinitely on
// an unresponsive server when s.ctx has no deadline. Otherwise Close cancels
// the per-stream request context immediately when response headers have not
// arrived yet.
func (s *httpClientByteStream) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	writeClosed := s.writeClosed
	s.mu.Unlock()

	if s.pw != nil {
		_ = s.pw.CloseWithError(errors.New(errors.CodeCanceled, "HTTP client stream closed"))
	}
	if writeClosed && s.ctx.Err() == nil {
		select {
		case <-s.respReady:
		default:
			timer := time.NewTimer(closeWriteFlushGrace)
			select {
			case <-s.respReady:
			case <-s.ctx.Done():
			case <-timer.C:
			}
			timer.Stop()
		}
	}
	select {
	case <-s.respReady:
	default:
		s.cancel()
		<-s.respReady
	}
	s.mu.Lock()
	resp := s.resp
	s.mu.Unlock()
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	s.cancel()
	if s.owner != nil {
		s.owner.untrack(s)
	}
	return nil
}

// abort cancels the in-flight request without waiting (used by
// ClientTransport.Close). Readers observe CANCELED; a later Close still
// releases the response body.
func (s *httpClientByteStream) abort() {
	if s.pw != nil {
		_ = s.pw.CloseWithError(errors.New(errors.CodeCanceled, "HTTP client transport closed"))
	}
	s.cancel()
}

type lazyRespReader struct {
	bs *httpClientByteStream
}

func (l *lazyRespReader) Read(p []byte) (int, error) {
	resp, err := l.bs.waitResp()
	if err != nil {
		return 0, mapClientErr("HTTP request failed", err)
	}
	if resp == nil || resp.Body == nil {
		return 0, io.EOF
	}
	n, err := resp.Body.Read(p)
	if err != nil && (stderrors.Is(err, context.Canceled) || stderrors.Is(err, context.DeadlineExceeded)) {
		return n, mapClientErr("HTTP response read failed", err)
	}
	return n, err
}

// mapClientErr converts a net/http client error into a canonical *errors.Error:
// caller cancellation / deadline map to CANCELED / DEADLINE_EXCEEDED (never a
// retryable outage); everything else is a retryable UNAVAILABLE.
func mapClientErr(msg string, err error) error {
	var ae *errors.Error
	if stderrors.As(err, &ae) && ae != nil {
		return ae
	}
	switch {
	case stderrors.Is(err, context.Canceled):
		return errors.Wrap(errors.CodeCanceled, msg, err)
	case stderrors.Is(err, context.DeadlineExceeded):
		return errors.Wrap(errors.CodeDeadlineExceeded, msg, err)
	}
	return errors.Wrap(errors.CodeUnavailable, msg, err).WithRetryable(true)
}

func fromHTTPHeader(h http.Header) message.Metadata {
	out := make(message.Metadata, len(h))
	for k, vals := range h {
		out[strings.ToLower(k)] = append([]string(nil), vals...)
	}
	return out
}

var httpConfigSchema = json.RawMessage(`{
	"$schema": "https://json-schema.org/draft/2020-12/schema",
	"type": "object",
	"additionalProperties": false,
	"properties": {
		"listen_addr": {
			"type": "string",
			"default": "127.0.0.1:0",
			"x-mutability": "static",
			"description": "TCP listen address for the HTTP server transport (e.g. \":8080\" or \"127.0.0.1:0\")."
		},
		"read_header_timeout": {
			"type": "string",
			"default": "10s",
			"x-mutability": "static",
			"description": "Maximum duration allowed to read HTTP request headers (e.g. \"10s\", or \"0\" to disable)."
		},
		"idle_timeout": {
			"type": "string",
			"default": "2m0s",
			"x-mutability": "static",
			"description": "Maximum idle keep-alive duration between HTTP requests (e.g. \"2m\", or \"0\" to disable)."
		},
		"max_header_bytes": {
			"type": "integer",
			"default": 1048576,
			"minimum": 0,
			"x-mutability": "static",
			"description": "Maximum permitted size in bytes of inbound HTTP request headers."
		},
		"enable_http1": {
			"type": "boolean",
			"default": true,
			"x-mutability": "static",
			"description": "Enable HTTP/1.1 protocol support."
		},
		"enable_http2": {
			"type": "boolean",
			"default": true,
			"x-mutability": "static",
			"description": "Enable HTTP/2 over TLS protocol support."
		},
		"enable_h2c": {
			"type": "boolean",
			"default": true,
			"x-mutability": "static",
			"description": "Enable cleartext HTTP/2 (h2c) server support."
		},
		"force_h2c": {
			"type": "boolean",
			"default": false,
			"x-mutability": "static",
			"description": "Force outbound cleartext HTTP/2 (h2c) on client requests."
		}
	}
}`)

// Descriptor exposes HTTP ByteStream transport registration metadata for plugin.Catalog.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:          plugin.Ref{Kind: plugin.KindTransport, Name: "http"},
		Version:      "0.1.0",
		Description:  "Stdlib net/http ByteStream ServerTransport and ClientTransport supporting HTTP/1.1, HTTP/2, and h2c",
		ConfigSchema: httpConfigSchema,
		New: func(_ context.Context, cfg config.Decoder, _ plugin.Resolver) (plugin.Instance, error) {
			return newManagedTransport(cfg)
		},
	}
}

// Transport wraps an HTTP ServerTransport and ClientTransport into a single
// managed plugin.Instance with coordinated App lifecycle and introspection.
type Transport struct {
	listenAddr string
	clientOnly bool
	srv        *ServerTransport
	cli        *ClientTransport
}

var (
	_ transport.ServerTransport = (*Transport)(nil)
	_ transport.ClientTransport = (*Transport)(nil)
	_ transport.AcceptStopper   = (*ServerTransport)(nil)
	_ transport.AcceptStopper   = (*Transport)(nil)
	_ plugin.Starter            = (*Transport)(nil)
	_ plugin.ReadyChecker       = (*Transport)(nil)
	_ plugin.Stopper            = (*Transport)(nil)
	_ plugin.Inspector          = (*Transport)(nil)
)

func newManagedTransport(cfg config.Decoder) (*Transport, error) {
	addr := "127.0.0.1:0"
	clientOnly := false
	enableH1 := true
	enableH2 := true
	enableH2C := true
	forceH2C := false
	var srvOpts []ServerOption

	if cfg != nil {
		if raw, ok := cfg.Get("listen_addr"); ok && raw != nil {
			s, isStr := raw.(string)
			if !isStr {
				return nil, invalidHTTPConfig("listen_addr", "expected a string")
			}
			addr = strings.TrimSpace(s)
			if addr == "" {
				clientOnly = true
			}
		} else if raw, ok := cfg.Get("listen"); ok && raw != nil {
			s, isStr := raw.(string)
			if !isStr {
				return nil, invalidHTTPConfig("listen", "expected a string")
			}
			if trimmed := strings.TrimSpace(s); trimmed != "" {
				addr = trimmed
			}
		}

		if raw, ok := cfg.Get("read_header_timeout"); ok && raw != nil {
			d, err := config.ParseDuration("read_header_timeout", raw)
			if err != nil {
				return nil, err
			}
			if d < 0 {
				return nil, invalidHTTPConfig("read_header_timeout", "must not be negative")
			}
			srvOpts = append(srvOpts, WithReadHeaderTimeout(d))
		}
		if raw, ok := cfg.Get("idle_timeout"); ok && raw != nil {
			d, err := config.ParseDuration("idle_timeout", raw)
			if err != nil {
				return nil, err
			}
			if d < 0 {
				return nil, invalidHTTPConfig("idle_timeout", "must not be negative")
			}
			srvOpts = append(srvOpts, WithIdleTimeout(d))
		}
		if n, ok, err := decodeHTTPInt(cfg, "max_header_bytes"); err != nil {
			return nil, err
		} else if ok {
			if n < 0 {
				return nil, invalidHTTPConfig("max_header_bytes", "must not be negative")
			}
			srvOpts = append(srvOpts, WithMaxHeaderBytes(n))
		}

		if b, ok, err := decodeHTTPBool(cfg, "enable_http1"); err != nil {
			return nil, err
		} else if ok {
			enableH1 = b
		}
		if b, ok, err := decodeHTTPBool(cfg, "enable_http2"); err != nil {
			return nil, err
		} else if ok {
			enableH2 = b
		}
		if b, ok, err := decodeHTTPBool(cfg, "enable_h2c"); err != nil {
			return nil, err
		} else if ok {
			enableH2C = b
		}
		if b, ok, err := decodeHTTPBool(cfg, "force_h2c"); err != nil {
			return nil, err
		} else if ok {
			forceH2C = b
		}
	}

	srvOpts = append(srvOpts, WithProtocols(enableH1, enableH2, enableH2C))
	var cliOpts []ClientOption
	if forceH2C {
		cliOpts = append(cliOpts, WithForceH2C(true))
	}
	return &Transport{
		listenAddr: addr,
		clientOnly: clientOnly,
		srv:        newServerTransport(srvOpts...),
		cli:        NewClientTransport(cliOpts...),
	}, nil
}

// Server returns the underlying HTTP ServerTransport.
func (t *Transport) Server() *ServerTransport { return t.srv }

// Client returns the underlying HTTP ClientTransport.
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
		return errors.New(errors.CodeUnavailable, "HTTP listener not bound").WithRetryable(true)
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

func (t *Transport) StopAccept(ctx context.Context) error { return t.srv.StopAccept(ctx) }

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
		"listen_addr":         t.Addr(),
		"read_header_timeout": t.srv.readHeaderTimeout.String(),
		"idle_timeout":        t.srv.idleTimeout.String(),
		"max_header_bytes":    t.srv.maxHeaderBytes,
		"enable_http1":        t.srv.enableH1,
		"enable_http2":        t.srv.enableH2,
		"enable_h2c":          t.srv.enableH2C,
		"force_h2c":           t.cli.forceH2C,
	}
}

func (s *ServerTransport) Stop(ctx context.Context) error { return s.Close(ctx) }
func (c *ClientTransport) Stop(ctx context.Context) error { return c.Close(ctx) }

func invalidHTTPConfig(key, msg string) error {
	return errors.Newf(errors.CodeInvalidArgument, "http transport: invalid %s: %s", key, msg).
		WithDomain(errors.DomainFramework)
}

func decodeHTTPBool(cfg config.Decoder, key string) (bool, bool, error) {
	raw, ok := cfg.Get(key)
	if !ok || raw == nil {
		return false, false, nil
	}
	switch v := raw.(type) {
	case bool:
		return v, true, nil
	case string:
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "true":
			return true, true, nil
		case "false":
			return false, true, nil
		}
	}
	return false, false, invalidHTTPConfig(key, "expected a boolean")
}

func decodeHTTPInt(cfg config.Decoder, key string) (int, bool, error) {
	raw, ok := cfg.Get(key)
	if !ok || raw == nil {
		return 0, false, nil
	}
	switch n := raw.(type) {
	case int:
		return n, true, nil
	case int8:
		return int(n), true, nil
	case int16:
		return int(n), true, nil
	case int32:
		return int(n), true, nil
	case int64:
		if n >= math.MinInt && n <= math.MaxInt {
			return int(n), true, nil
		}
	case uint:
		if uint64(n) <= math.MaxInt {
			return int(n), true, nil
		}
	case uint8:
		return int(n), true, nil
	case uint16:
		return int(n), true, nil
	case uint32:
		if uint64(n) <= math.MaxInt {
			return int(n), true, nil
		}
	case uint64:
		if n <= math.MaxInt {
			return int(n), true, nil
		}
	case float64:
		if !math.IsNaN(n) && !math.IsInf(n, 0) && n == math.Trunc(n) && n >= math.MinInt && n < math.MaxInt {
			return int(n), true, nil
		}
	case json.Number:
		if i, err := n.Int64(); err == nil && i >= math.MinInt && i <= math.MaxInt {
			return int(i), true, nil
		}
	case string:
		if i, err := strconv.ParseInt(strings.TrimSpace(n), 10, 0); err == nil {
			return int(i), true, nil
		}
	}
	return 0, false, invalidHTTPConfig(key, "expected an integer")
}

