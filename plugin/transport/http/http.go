// Package httptransport provides a 100% protocol-agnostic ByteStream ServerTransport
// and ClientTransport built on Go 1.27 standard library net/http (supporting
// HTTP/1.1, HTTP/2, cleartext h2c, full-duplex streaming, and Trailers).
package httptransport

import (
	"context"
	"crypto/tls"
	stderrors "errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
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

// ServerTransport accepts HTTP/1.1, HTTP/2, and h2c requests as transport.ByteStreams.
type ServerTransport struct {
	listener  net.Listener
	tlsConfig *tls.Config
	enableH1  bool
	enableH2  bool
	enableH2C bool

	mu     sync.Mutex
	srv    *http.Server
	closed bool
}

// Listen binds an HTTP ServerTransport immediately to address (e.g. "127.0.0.1:0").
func Listen(address string, opts ...ServerOption) (*ServerTransport, error) {
	s := &ServerTransport{
		enableH1:  true,
		enableH2:  true,
		enableH2C: true,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	ln, err := net.Listen("tcp", address)
	if err != nil {
		return nil, errors.Wrap(errors.CodeUnavailable, "failed to listen HTTP address", err)
	}
	if s.tlsConfig != nil {
		ln = tls.NewListener(ln, s.tlsConfig)
	}
	s.listener = ln
	return s, nil
}

func (s *ServerTransport) Addr() string {
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

func (s *ServerTransport) Serve(ctx context.Context, onStream func(ctx context.Context, bs transport.ByteStream)) error {
	if s.listener == nil {
		return errors.New(errors.CodeFailedPrecondition, "http ServerTransport listener is nil")
	}

	var p http.Protocols
	p.SetHTTP1(s.enableH1)
	p.SetHTTP2(s.enableH2)
	if s.tlsConfig == nil {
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
				"proto":       r.Proto,
			},
		}

		bs := &httpServerByteStream{
			ctx:     r.Context(),
			w:       w,
			r:       r,
			rc:      rc,
			inHead:  inHead,
			inTrl:   fromHTTPHeader(r.Trailer),
			closeCh: make(chan struct{}),
		}
		onStream(r.Context(), bs)
		_ = bs.Close()
	})

	srv := &http.Server{
		Handler:   handler,
		Protocols: &p,
		TLSConfig: s.tlsConfig,
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.srv = srv
	s.mu.Unlock()

	stopWatch := context.AfterFunc(ctx, func() {
		_ = s.Close(context.Background())
	})
	defer stopWatch()

	err := srv.Serve(s.listener)
	if stderrors.Is(err, http.ErrServerClosed) || stderrors.Is(err, net.ErrClosed) || ctx.Err() != nil {
		return nil
	}
	return err
}

func (s *ServerTransport) ServePackets(context.Context, func(context.Context, transport.PacketStream)) error {
	return errors.New(errors.CodeUnimplemented, "httptransport is a native ByteStream transport")
}

func (s *ServerTransport) Close(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	srv := s.srv
	ln := s.listener
	s.mu.Unlock()

	if srv != nil {
		return srv.Shutdown(ctx)
	}
	if ln != nil {
		return ln.Close()
	}
	return nil
}

type httpServerByteStream struct {
	ctx    context.Context
	w      http.ResponseWriter
	r      *http.Request
	rc     *http.ResponseController
	inHead transport.StreamHead
	inTrl  message.Metadata

	mu          sync.Mutex
	headWritten bool
	closed      bool
	closeCh     chan struct{}
}

func (s *httpServerByteStream) Context() context.Context   { return s.ctx }
func (s *httpServerByteStream) Head() transport.StreamHead { return s.inHead }
func (s *httpServerByteStream) Reader() io.Reader          { return s.r.Body }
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
	if raw := head.Attrs["http.status"]; raw != "" {
		if code, err := strconv.Atoi(raw); err == nil && code >= 100 && code <= 599 {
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
	if len(s.r.Trailer) > 0 {
		return fromHTTPHeader(s.r.Trailer)
	}
	return s.inTrl.Clone()
}

func (s *httpServerByteStream) WriteTrailers(trailers message.Metadata) error {
	_ = s.WriteHead(s.ctx, transport.StreamHead{})
	s.mu.Lock()
	defer s.mu.Unlock()
	hdr := s.w.Header()
	for k, vals := range trailers {
		hdr[http.TrailerPrefix+k] = append([]string(nil), vals...)
	}
	return nil
}

func (s *httpServerByteStream) CloseWrite() error {
	return s.Flush()
}

func (s *httpServerByteStream) Close() error {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.closeCh)
	}
	s.mu.Unlock()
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

	stdTr := &http.Transport{
		DisableCompression: true, // Mandatory per AGENTS.md: codec layer owns Content-Encoding
		Protocols:          &stdProto,
		TLSClientConfig:    c.tlsConfig,
	}
	c.stdClient = &http.Client{Transport: stdTr}

	var h2cProto http.Protocols
	h2cProto.SetUnencryptedHTTP2(true)
	h2cTr := &http.Transport{
		DisableCompression: true,
		Protocols:          &h2cProto,
	}
	c.h2cClient = &http.Client{Transport: h2cTr}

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

	req, err := http.NewRequestWithContext(ctx, method, u.String(), reqBody)
	if err != nil {
		if pw != nil {
			_ = pw.Close()
		}
		return nil, errors.Wrap(errors.CodeInvalidArgument, "failed to construct HTTP request", err)
	}
	for k, vals := range head.Headers {
		for _, v := range vals {
			req.Header.Add(k, v)
		}
	}

	httpCli := c.stdClient
	if useH2C {
		httpCli = c.h2cClient
	}

	bs := &httpClientByteStream{
		ctx:       ctx,
		pw:        pw,
		pr:        pr,
		respReady: make(chan struct{}),
	}

	go func() {
		resp, doErr := httpCli.Do(req)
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

func (c *ClientTransport) Close(context.Context) error {
	if tr, ok := c.stdClient.Transport.(*http.Transport); ok {
		tr.CloseIdleConnections()
	}
	if tr, ok := c.h2cClient.Transport.(*http.Transport); ok {
		tr.CloseIdleConnections()
	}
	return nil
}

type httpClientByteStream struct {
	ctx       context.Context
	pw        *io.PipeWriter
	pr        *io.PipeReader
	respReady chan struct{}

	mu       sync.Mutex
	resp     *http.Response
	doErr    error
	respHead transport.StreamHead
	closed   bool
}

func (s *httpClientByteStream) Context() context.Context { return s.ctx }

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
	return &lazyRespReader{bs: s}
}

func (s *httpClientByteStream) Writer() io.Writer {
	if s.pw == nil {
		return io.Discard
	}
	return s.pw
}

func (s *httpClientByteStream) Flush() error                         { return nil }
func (s *httpClientByteStream) WriteTrailers(message.Metadata) error { return nil }

func (s *httpClientByteStream) Trailers() message.Metadata {
	resp, err := s.waitResp()
	if err != nil || resp == nil {
		return nil
	}
	return fromHTTPHeader(resp.Trailer)
}

func (s *httpClientByteStream) CloseWrite() error {
	if s.pw != nil {
		return s.pw.Close()
	}
	return nil
}

func (s *httpClientByteStream) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	if s.pw != nil {
		_ = s.pw.Close()
	}
	<-s.respReady
	s.mu.Lock()
	resp := s.resp
	s.mu.Unlock()
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	return nil
}

type lazyRespReader struct {
	bs *httpClientByteStream
}

func (l *lazyRespReader) Read(p []byte) (int, error) {
	resp, err := l.bs.waitResp()
	if err != nil {
		return 0, errors.Wrap(errors.CodeUnavailable, "HTTP request failed", err).WithRetryable(true)
	}
	if resp == nil || resp.Body == nil {
		return 0, io.EOF
	}
	return resp.Body.Read(p)
}

func fromHTTPHeader(h http.Header) message.Metadata {
	out := make(message.Metadata, len(h))
	for k, vals := range h {
		out[strings.ToLower(k)] = append([]string(nil), vals...)
	}
	return out
}
