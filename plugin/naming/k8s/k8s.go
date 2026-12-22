// Package k8s implements a zero-third-party-dependency Kubernetes EndpointSlice
// naming.Registry with REST List + NDJSON streaming Watch and 410 Gone recovery.
package k8s

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/plugin"
)

const (
	defaultTokenPath     = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	defaultCAPath        = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
	defaultNamespacePath = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

	defaultResponseHeaderTimeout = 10 * time.Second
	defaultRequestTimeout        = 10 * time.Second
	defaultWatchTimeout          = 5 * time.Minute
	defaultTokenRefreshInterval  = time.Minute
	// watchdogGrace is added to WatchTimeout: a watch stream that delivers no
	// bytes (not even bookmarks) for longer than that is considered stalled.
	watchdogGrace        = 30 * time.Second
	maxResponseBytes     = 16 << 20 // 16 MiB
	maxErrorSnippetBytes = 4 << 10  // 4 KiB
)

// Options configures a Kubernetes EndpointSlice naming Registry.
type Options struct {
	APIServer      string
	Namespace      string
	Token          string
	PortName       string
	DefaultPort    int
	TLSConfig      *tls.Config
	HTTPClient     *http.Client
	Proxy          func(*http.Request) (*url.URL, error)
	TokenPath      string
	CAPath         string
	NamespacePath  string
	MinBackoff     time.Duration
	MaxBackoff     time.Duration
	RequestTimeout time.Duration
	// WatchTimeout is sent as the watch timeoutSeconds so the API server ends
	// streams periodically; a client-side watchdog also aborts streams idle
	// for longer than WatchTimeout plus a grace period (default 5m).
	WatchTimeout time.Duration
	// TokenRefreshInterval controls how often an in-cluster ServiceAccount
	// token file is re-read (projected tokens rotate); it is also re-read
	// immediately after an HTTP 401 (default 1m).
	TokenRefreshInterval time.Duration

	// tokenFromFile marks Token as loaded from TokenPath (NewInCluster), which
	// enables periodic and on-401 token reloads.
	tokenFromFile bool
}

// Option customizes a Kubernetes naming Registry.
type Option func(*Options)

// WithAPIServer sets the Kubernetes API server base URL (e.g. https://kubernetes.default.svc).
func WithAPIServer(urlStr string) Option {
	return func(o *Options) { o.APIServer = strings.TrimRight(urlStr, "/") }
}

// WithNamespace sets the default Kubernetes namespace when not specified in target.
func WithNamespace(ns string) Option {
	return func(o *Options) { o.Namespace = ns }
}

// WithToken sets the Bearer ServiceAccount token for API authentication.
func WithToken(token string) Option {
	return func(o *Options) { o.Token = token }
}

// WithPortName selects a specific named port from EndpointSlice ports[].
func WithPortName(name string) Option {
	return func(o *Options) { o.PortName = name }
}

// WithDefaultPort sets the fallback TCP port if EndpointSlice ports are omitted.
func WithDefaultPort(port int) Option {
	return func(o *Options) { o.DefaultPort = port }
}

// WithTLSConfig configures custom TLS settings for contacting the Kubernetes API server.
func WithTLSConfig(cfg *tls.Config) Option {
	return func(o *Options) { o.TLSConfig = cfg }
}

// WithHTTPClient provides a custom *http.Client for Kubernetes API requests.
func WithHTTPClient(hc *http.Client) Option {
	return func(o *Options) { o.HTTPClient = hc }
}

// WithProxy configures an explicit HTTP proxy function for the default transport.
// By default no proxy is used (HTTP_PROXY/HTTPS_PROXY environment variables are ignored).
func WithProxy(fn func(*http.Request) (*url.URL, error)) Option {
	return func(o *Options) { o.Proxy = fn }
}

// WithInClusterPaths overrides ServiceAccount file paths (used cleanly by tests and custom runtimes).
func WithInClusterPaths(tokenPath, caPath, nsPath string) Option {
	return func(o *Options) {
		if tokenPath != "" {
			o.TokenPath = tokenPath
		}
		if caPath != "" {
			o.CAPath = caPath
		}
		if nsPath != "" {
			o.NamespacePath = nsPath
		}
	}
}

// WithReconnectBackoff bounds watch reconnection backoff durations.
func WithReconnectBackoff(min, max time.Duration) Option {
	return func(o *Options) {
		if min > 0 {
			o.MinBackoff = min
		}
		if max > 0 {
			o.MaxBackoff = max
		}
	}
}

// WithRequestTimeout sets the per-request timeout applied to unary HTTP requests (default 10s).
func WithRequestTimeout(d time.Duration) Option {
	return func(o *Options) {
		if d > 0 {
			o.RequestTimeout = d
		}
	}
}

// WithWatchTimeout sets the server-side watch timeoutSeconds and the basis of
// the client-side stalled-stream watchdog (default 5m).
func WithWatchTimeout(d time.Duration) Option {
	return func(o *Options) {
		if d > 0 {
			o.WatchTimeout = d
		}
	}
}

// WithTokenRefreshInterval sets how often an in-cluster token file is re-read (default 1m).
func WithTokenRefreshInterval(d time.Duration) Option {
	return func(o *Options) {
		if d > 0 {
			o.TokenRefreshInterval = d
		}
	}
}

// Registry implements naming.Registry against Kubernetes discovery.k8s.io/v1 EndpointSlices.
type Registry struct {
	opts       Options
	client     *http.Client
	ownsClient bool

	mu      sync.Mutex
	stopCtx context.Context
	cancel  context.CancelFunc
	closed  bool

	tokenMu     sync.Mutex
	token       string
	tokenReadAt time.Time
}

var (
	_ naming.Registry     = (*Registry)(nil)
	_ plugin.ReadyChecker = (*Registry)(nil)
	_ plugin.Stopper      = (*Registry)(nil)
)

func isRFC1123Label(s string) bool {
	if len(s) == 0 || len(s) > 63 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
		if i == 0 || i == len(s)-1 {
			if !isAlphaNum {
				return false
			}
			continue
		}
		if !isAlphaNum && c != '-' {
			return false
		}
	}
	return true
}

func validateTargetLabels(ns, svc string) error {
	if !isRFC1123Label(ns) {
		return errors.Newf(errors.CodeInvalidArgument, "k8s namespace %q must be a valid RFC 1123 DNS label", ns)
	}
	if !isRFC1123Label(svc) {
		return errors.Newf(errors.CodeInvalidArgument, "k8s target service %q must be a valid RFC 1123 DNS label", svc)
	}
	return nil
}

func defaultRegistryOptions() Options {
	return Options{
		Namespace:            "default",
		DefaultPort:          80,
		TokenPath:            defaultTokenPath,
		CAPath:               defaultCAPath,
		NamespacePath:        defaultNamespacePath,
		MinBackoff:           100 * time.Millisecond,
		MaxBackoff:           5 * time.Second,
		RequestTimeout:       defaultRequestTimeout,
		WatchTimeout:         defaultWatchTimeout,
		TokenRefreshInterval: defaultTokenRefreshInterval,
	}
}

// New constructs a Kubernetes EndpointSlice naming Registry.
func New(opts ...Option) (*Registry, error) {
	o := defaultRegistryOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.APIServer == "" {
		return nil, errors.New(errors.CodeInvalidArgument, "k8s registry requires APIServer URL")
	}
	if o.Namespace == "" {
		o.Namespace = "default"
	}
	if !isRFC1123Label(o.Namespace) {
		return nil, errors.Newf(errors.CodeInvalidArgument, "k8s namespace %q must be a valid RFC 1123 DNS label", o.Namespace)
	}
	if o.RequestTimeout <= 0 {
		o.RequestTimeout = defaultRequestTimeout
	}
	if o.WatchTimeout <= 0 {
		o.WatchTimeout = defaultWatchTimeout
	}
	if o.TokenRefreshInterval <= 0 {
		o.TokenRefreshInterval = defaultTokenRefreshInterval
	}
	if o.MinBackoff <= 0 {
		o.MinBackoff = 100 * time.Millisecond
	}
	if o.MaxBackoff < o.MinBackoff {
		o.MaxBackoff = o.MinBackoff
	}

	hc := o.HTTPClient
	ownsClient := false
	if hc == nil {
		tr := &http.Transport{
			Proxy:                 o.Proxy,
			MaxIdleConns:          16,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ResponseHeaderTimeout: defaultResponseHeaderTimeout,
		}
		if o.TLSConfig != nil {
			tr.TLSClientConfig = o.TLSConfig
		}
		hc = &http.Client{Transport: tr}
		ownsClient = true
	}

	stopCtx, cancel := context.WithCancel(context.Background())
	return &Registry{
		opts:        o,
		client:      hc,
		ownsClient:  ownsClient,
		stopCtx:     stopCtx,
		cancel:      cancel,
		token:       o.Token,
		tokenReadAt: time.Now(),
	}, nil
}

// DefaultInClusterAPIServer is the standard Kubernetes cluster DNS endpoint used
// by NewInCluster when WithAPIServer is omitted (no environment variables read).
const DefaultInClusterAPIServer = "https://kubernetes.default.svc"

// NewInCluster loads ServiceAccount credentials and CA from cluster paths and constructs a Registry.
// When WithAPIServer is omitted, APIServer defaults to DefaultInClusterAPIServer
// ("https://kubernetes.default.svc") without reading process environment variables.
// A token loaded from TokenPath is re-read every TokenRefreshInterval and after any HTTP 401, so
// rotated projected ServiceAccount tokens are picked up without a restart.
func NewInCluster(opts ...Option) (*Registry, error) {
	o := defaultRegistryOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}

	if o.Token == "" {
		rawTok, err := os.ReadFile(o.TokenPath)
		if err != nil {
			return nil, errors.Wrap(errors.CodeFailedPrecondition, "failed reading Kubernetes in-cluster token", err)
		}
		o.Token = strings.TrimSpace(string(rawTok))
		o.tokenFromFile = true
	}

	if o.Namespace == "" || o.Namespace == "default" {
		if rawNS, err := os.ReadFile(o.NamespacePath); err == nil {
			if ns := strings.TrimSpace(string(rawNS)); ns != "" {
				o.Namespace = ns
			}
		}
	}

	if o.APIServer == "" {
		o.APIServer = DefaultInClusterAPIServer
	}

	if o.TLSConfig == nil && o.HTTPClient == nil {
		if caPEM, err := os.ReadFile(o.CAPath); err == nil {
			pool, err := x509.SystemCertPool()
			if err != nil || pool == nil {
				pool = x509.NewCertPool()
			}
			if !pool.AppendCertsFromPEM(caPEM) {
				return nil, errors.New(errors.CodeFailedPrecondition, "invalid Kubernetes in-cluster CA certificate PEM")
			}
			o.TLSConfig = &tls.Config{
				RootCAs:    pool,
				MinVersion: tls.VersionTLS12,
			}
		}
	}

	return New(func(dst *Options) { *dst = o })
}

func (r *Registry) Ready(ctx context.Context) error {
	reqCtx, cancel := r.unaryContext(ctx)
	defer cancel()
	resp, err := r.doGet(reqCtx, r.opts.APIServer+"/version")
	if err != nil {
		if _, ok := err.(*errors.Error); ok {
			return err
		}
		return errors.Wrap(errors.CodeUnavailable, "k8s API server unreachable", err).
			WithRetryable(true)
	}
	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	_ = resp.Body.Close()
	if readErr != nil {
		return errors.Wrap(errors.CodeUnavailable, "failed reading k8s /version response", readErr).
			WithRetryable(true)
	}
	if len(raw) > maxResponseBytes {
		return errors.Newf(errors.CodeResourceExhausted, "k8s /version response exceeded %d bytes", maxResponseBytes)
	}
	if resp.StatusCode >= 500 || resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return errors.Newf(errors.CodeUnavailable, "k8s /version returned HTTP %d: %s", resp.StatusCode, truncateErrorSnippet(raw)).
			WithRetryable(resp.StatusCode >= 500)
	}
	return nil
}

func (r *Registry) Stop(context.Context) error {
	r.mu.Lock()
	r.closed = true
	cancel := r.cancel
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if r.ownsClient && r.client != nil {
		r.client.CloseIdleConnections()
	}
	return nil
}

// Resolve performs a Kubernetes EndpointSlice List for target and filters ready, non-terminating addresses.
func (r *Registry) Resolve(ctx context.Context, target string) ([]naming.Endpoint, error) {
	ns, svc, portName := r.parseTarget(target)
	if svc == "" {
		return nil, errors.New(errors.CodeInvalidArgument, "k8s target service cannot be empty")
	}
	if err := validateTargetLabels(ns, svc); err != nil {
		return nil, err
	}
	list, err := r.listSlices(ctx, ns, svc)
	if err != nil {
		return nil, err
	}
	return extractEndpoints(list.Items, ns, svc, portName, r.opts.DefaultPort)
}

// Watch performs initial EndpointSlice List and streams incremental Watch updates with 410 Gone re-list recovery.
func (r *Registry) Watch(ctx context.Context, target string) (<-chan naming.Event, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ns, svc, portName := r.parseTarget(target)
	if svc == "" {
		return nil, errors.New(errors.CodeInvalidArgument, "k8s target service cannot be empty")
	}
	if err := validateTargetLabels(ns, svc); err != nil {
		return nil, err
	}

	initList, err := r.listSlices(ctx, ns, svc)
	if err != nil {
		return nil, err
	}

	byName := make(map[string]endpointSlice, len(initList.Items))
	for _, sl := range initList.Items {
		byName[sl.Metadata.Name] = sl
	}
	cur := extractEndpointsFromMap(byName, ns, svc, portName, r.opts.DefaultPort)
	rv := initList.Metadata.ResourceVersion

	ch := make(chan naming.Event, 8)
	ch <- naming.Event{Endpoints: cloneEndpoints(cur)}

	go func() {
		defer close(ch)

		emit := func() bool {
			next := extractEndpointsFromMap(byName, ns, svc, portName, r.opts.DefaultPort)
			if endpointsEqual(cur, next) {
				return true
			}
			cur = next
			select {
			case ch <- naming.Event{Endpoints: cloneEndpoints(cur)}:
				return true
			case <-ctx.Done():
			case <-r.stopCtx.Done():
			}
			return false
		}
		backoff := r.opts.MinBackoff
		// sleep waits for the current backoff and grows it; false means shutdown.
		sleep := func() bool {
			timer := time.NewTimer(backoff)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				return false
			case <-r.stopCtx.Done():
				return false
			}
			backoff = min(backoff*2, r.opts.MaxBackoff)
			return true
		}

		needRelist := false
		for {
			if r.isDone(ctx) {
				return
			}
			if needRelist {
				// The relist snapshot replaces all state. Until it succeeds we
				// must not watch from an empty resourceVersion: that would
				// replay existing objects as ADDED and merge them into stale
				// state, never removing slices deleted in the meantime.
				fresh, lErr := r.listSlices(ctx, ns, svc)
				if lErr != nil {
					if !sleep() {
						return
					}
					continue
				}
				clear(byName)
				for _, sl := range fresh.Items {
					byName[sl.Metadata.Name] = sl
				}
				rv = fresh.Metadata.ResourceVersion
				needRelist = false
				if !emit() {
					return
				}
			}

			watchCtx, watchCancel := r.deriveWatchCtx(ctx)
			res := r.streamWatch(watchCtx, ns, svc, rv, byName, func() { emit() })
			watchCancel()

			if r.isDone(ctx) {
				return
			}
			if res.nextRV != "" {
				rv = res.nextRV
			}
			if res.relist {
				needRelist = true
			}
			// Always pace reconnects (a server ending streams immediately must
			// not cause a hot loop); only a stream that delivered at least one
			// valid frame resets the backoff.
			if res.healthy {
				backoff = r.opts.MinBackoff
			}
			if !sleep() {
				return
			}
		}
	}()

	return ch, nil
}

// watchResult summarizes one watch stream attempt.
type watchResult struct {
	// nextRV is the resourceVersion to resume from ("" keeps the current one).
	nextRV string
	// relist reports that the resourceVersion is no longer valid (410 Gone or
	// an ERROR event): the caller must rebuild state from a fresh List.
	relist bool
	// healthy reports the stream delivered at least one valid frame.
	healthy bool
	err     error
}

func (r *Registry) streamWatch(
	ctx context.Context,
	ns, svc, resourceVersion string,
	byName map[string]endpointSlice,
	onChange func(),
) (res watchResult) {
	res.nextRV = resourceVersion

	// Watchdog: the API server ends the stream after timeoutSeconds; if no
	// bytes at all (events or bookmarks) arrive for longer than that plus a
	// grace period, the connection is considered stalled (e.g. a half-open
	// TCP connection through a dead proxy) and is torn down.
	wdCtx, wdCancel := context.WithCancel(ctx)
	defer wdCancel()
	idle := r.opts.WatchTimeout + watchdogGrace
	watchdog := time.AfterFunc(idle, wdCancel)
	defer watchdog.Stop()

	resp, err := r.doGet(wdCtx, r.buildSliceURL(ns, svc, true, resourceVersion))
	if err != nil {
		res.err = err
		return res
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusGone {
		res.nextRV = ""
		res.relist = true
		return res
	}
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorSnippetBytes+1))
		res.err = fmt.Errorf("k8s watch HTTP %d: %s", resp.StatusCode, truncateErrorSnippet(raw))
		return res
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	for scanner.Scan() {
		watchdog.Reset(idle)
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var ev watchEvent
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			res.err = err
			return res
		}
		res.healthy = true
		switch ev.Type {
		case "ERROR":
			var st k8sStatus
			if err := json.Unmarshal(ev.Object, &st); err == nil && st.Code == http.StatusGone {
				res.nextRV = ""
				res.relist = true
				return res
			}
			res.relist = true
			res.err = fmt.Errorf("k8s watch error event: %s", string(ev.Object))
			return res
		case "BOOKMARK":
			var sl endpointSlice
			if err := json.Unmarshal(ev.Object, &sl); err == nil && sl.Metadata.ResourceVersion != "" {
				res.nextRV = sl.Metadata.ResourceVersion
			}
		case "ADDED", "MODIFIED":
			var sl endpointSlice
			if err := json.Unmarshal(ev.Object, &sl); err != nil {
				res.err = err
				return res
			}
			if sl.Metadata.ResourceVersion != "" {
				res.nextRV = sl.Metadata.ResourceVersion
			}
			byName[sl.Metadata.Name] = sl
			onChange()
		case "DELETED":
			var sl endpointSlice
			if err := json.Unmarshal(ev.Object, &sl); err != nil {
				res.err = err
				return res
			}
			if sl.Metadata.ResourceVersion != "" {
				res.nextRV = sl.Metadata.ResourceVersion
			}
			delete(byName, sl.Metadata.Name)
			onChange()
		}
	}
	res.err = scanner.Err()
	if stderrors.Is(res.err, bufio.ErrTooLong) {
		// Resuming at the same resourceVersion would hit the same oversized
		// event forever: rebuild from a fresh List instead.
		res.relist = true
	}
	return res
}

func (r *Registry) unaryContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	timeout := r.opts.RequestTimeout
	if timeout <= 0 {
		timeout = defaultRequestTimeout
	}
	return context.WithTimeout(ctx, timeout)
}

func truncateErrorSnippet(raw []byte) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > maxErrorSnippetBytes {
		trimmed = trimmed[:maxErrorSnippetBytes]
	}
	return string(trimmed)
}

func (r *Registry) listSlices(ctx context.Context, ns, svc string) (*endpointSliceList, error) {
	reqCtx, cancel := r.unaryContext(ctx)
	defer cancel()
	resp, err := r.doGet(reqCtx, r.buildSliceURL(ns, svc, false, ""))
	if err != nil {
		if _, ok := err.(*errors.Error); ok {
			return nil, err
		}
		return nil, errors.Wrap(errors.CodeUnavailable, "k8s EndpointSlice list request failed", err).
			WithRetryable(true)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	_ = resp.Body.Close()
	if err != nil {
		return nil, errors.Wrap(errors.CodeUnavailable, "failed reading k8s EndpointSlice response", err).
			WithRetryable(true)
	}
	if len(raw) > maxResponseBytes {
		return nil, errors.Newf(errors.CodeResourceExhausted, "k8s EndpointSlice response exceeded %d bytes", maxResponseBytes)
	}
	if resp.StatusCode != http.StatusOK {
		code := errors.CodeUnavailable
		if resp.StatusCode == http.StatusUnauthorized {
			code = errors.CodeUnauthenticated
		} else if resp.StatusCode == http.StatusForbidden {
			code = errors.CodePermissionDenied
		} else if resp.StatusCode == http.StatusNotFound {
			code = errors.CodeNotFound
		}
		return nil, errors.Newf(code, "k8s EndpointSlice list HTTP %d: %s", resp.StatusCode, truncateErrorSnippet(raw)).
			WithRetryable(code == errors.CodeUnavailable)
	}

	var list endpointSliceList
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, errors.Wrap(errors.CodeInternal, "invalid k8s EndpointSliceList JSON", err)
	}
	return &list, nil
}

func (r *Registry) buildSliceURL(ns, svc string, watch bool, resourceVersion string) string {
	q := url.Values{}
	q.Set("labelSelector", "kubernetes.io/service-name="+svc)
	if watch {
		q.Set("watch", "true")
		if resourceVersion != "" {
			q.Set("resourceVersion", resourceVersion)
		}
		q.Set("allowWatchBookmarks", "true")
		q.Set("timeoutSeconds", strconv.Itoa(max(1, int(r.opts.WatchTimeout/time.Second))))
	}
	return fmt.Sprintf("%s/apis/discovery.k8s.io/v1/namespaces/%s/endpointslices?%s",
		r.opts.APIServer, url.PathEscape(ns), q.Encode())
}

// doGet issues an authenticated GET. When the token was loaded from a file
// and the server answers 401, the token file is re-read and the request is
// retried once (rotated projected ServiceAccount tokens).
func (r *Registry) doGet(ctx context.Context, u string) (*http.Response, error) {
	send := func(force bool) (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return nil, errors.Wrap(errors.CodeInvalidArgument, "invalid k8s API URL", err)
		}
		req.Header.Set("Accept", "application/json")
		if tok := r.bearerToken(force); tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		return r.client.Do(req)
	}
	resp, err := send(false)
	if err != nil || resp.StatusCode != http.StatusUnauthorized || !r.opts.tokenFromFile {
		return resp, err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorSnippetBytes))
	_ = resp.Body.Close()
	return send(true)
}

// bearerToken returns the current token, re-reading the token file when it
// was loaded from disk and either force is set or TokenRefreshInterval elapsed.
// A failed or empty re-read keeps the previous token.
func (r *Registry) bearerToken(force bool) string {
	r.tokenMu.Lock()
	defer r.tokenMu.Unlock()
	if r.opts.tokenFromFile && (force || time.Since(r.tokenReadAt) >= r.opts.TokenRefreshInterval) {
		if raw, err := os.ReadFile(r.opts.TokenPath); err == nil {
			if tok := strings.TrimSpace(string(raw)); tok != "" {
				r.token = tok
			}
		}
		r.tokenReadAt = time.Now()
	}
	return r.token
}

func (r *Registry) parseTarget(target string) (ns, svc, portName string) {
	t := strings.TrimSpace(target)
	if idx := strings.LastIndex(t, ":"); idx > 0 {
		portName = strings.TrimSpace(t[idx+1:])
		t = strings.TrimSpace(t[:idx])
	}
	if slash := strings.Index(t, "/"); slash >= 0 {
		ns = strings.TrimSpace(t[:slash])
		svc = strings.TrimSpace(t[slash+1:])
	} else {
		svc = t
	}
	if ns == "" {
		ns = r.opts.Namespace
	}
	if portName == "" {
		portName = r.opts.PortName
	}
	return ns, svc, portName
}

func (r *Registry) isDone(ctx context.Context) bool {
	if ctx != nil && ctx.Err() != nil {
		return true
	}
	return r.stopCtx.Err() != nil
}

func (r *Registry) deriveWatchCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		return context.WithCancel(r.stopCtx)
	}
	wCtx, wCancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.stopCtx, wCancel)
	return wCtx, func() {
		stop()
		wCancel()
	}
}

var k8sConfigSchema = json.RawMessage(`{
	"$schema": "https://json-schema.org/draft/2020-12/schema",
	"type": "object",
	"properties": {
		"api_server": {"type": "string", "description": "Kubernetes API server base URL (e.g. https://kubernetes.default.svc)."},
		"namespace": {"type": "string", "default": "default", "description": "Default Kubernetes namespace (RFC 1123 DNS label)."},
		"token": {"type": "string", "x-sensitive": true, "description": "Bearer ServiceAccount token for API authentication."},
		"password": {"type": "string", "x-sensitive": true, "description": "Optional API password (sensitive)."},
		"port_name": {"type": "string", "description": "Named port selected from EndpointSlice ports[]."},
		"default_port": {"type": "integer", "default": 80, "description": "Fallback TCP port when EndpointSlice ports are omitted."},
		"in_cluster": {"type": "boolean", "default": false, "description": "Load ServiceAccount credentials and CA from standard in-cluster paths."}
	}
}`)

// Descriptor exposes Kubernetes naming registry registration metadata for plugin.Catalog.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:          plugin.Ref{Kind: plugin.KindRegistry, Name: "k8s"},
		Version:      "0.1.0",
		Description:  "Zero-dependency Kubernetes discovery.k8s.io/v1 EndpointSlice Registry",
		ConfigSchema: append(json.RawMessage(nil), k8sConfigSchema...),
		New: func(_ context.Context, cfg config.Decoder, _ plugin.Resolver) (plugin.Instance, error) {
			var opts []Option
			if cfg != nil {
				if api := cfg.String("api_server", ""); api != "" {
					opts = append(opts, WithAPIServer(api))
				}
				if ns := cfg.String("namespace", ""); ns != "" {
					opts = append(opts, WithNamespace(ns))
				}
				if tok := cfg.String("token", ""); tok != "" {
					opts = append(opts, WithToken(tok))
				}
				if pn := cfg.String("port_name", ""); pn != "" {
					opts = append(opts, WithPortName(pn))
				}
				if dp := cfg.Int("default_port", 0); dp > 0 {
					opts = append(opts, WithDefaultPort(dp))
				}
				if cfg.Bool("in_cluster", false) {
					return NewInCluster(opts...)
				}
			}
			return New(opts...)
		},
	}
}

type k8sMetadata struct {
	Name            string            `json:"name"`
	Namespace       string            `json:"namespace"`
	ResourceVersion string            `json:"resourceVersion"`
	Labels          map[string]string `json:"labels,omitempty"`
}

type endpointSliceList struct {
	Metadata k8sMetadata     `json:"metadata"`
	Items    []endpointSlice `json:"items"`
}

type endpointSlice struct {
	Metadata    k8sMetadata   `json:"metadata"`
	AddressType string        `json:"addressType"`
	Endpoints   []k8sEndpoint `json:"endpoints"`
	Ports       []k8sPort     `json:"ports"`
}

type k8sEndpoint struct {
	Addresses  []string      `json:"addresses"`
	Conditions k8sConditions `json:"conditions"`
	NodeName   *string       `json:"nodeName,omitempty"`
	Zone       *string       `json:"zone,omitempty"`
	TargetRef  *k8sTargetRef `json:"targetRef,omitempty"`
}

type k8sConditions struct {
	Ready       *bool `json:"ready,omitempty"`
	Serving     *bool `json:"serving,omitempty"`
	Terminating *bool `json:"terminating,omitempty"`
}

type k8sTargetRef struct {
	Kind      string `json:"kind,omitempty"`
	Namespace string `json:"namespace,omitempty"`
	Name      string `json:"name,omitempty"`
	UID       string `json:"uid,omitempty"`
}

type k8sPort struct {
	Name     *string `json:"name,omitempty"`
	Port     *int32  `json:"port,omitempty"`
	Protocol *string `json:"protocol,omitempty"`
}

type watchEvent struct {
	Type   string          `json:"type"`
	Object json.RawMessage `json:"object"`
}

type k8sStatus struct {
	Status  string `json:"status"`
	Message string `json:"message"`
	Reason  string `json:"reason"`
	Code    int    `json:"code"`
}

func extractEndpointsFromMap(m map[string]endpointSlice, ns, svc, portName string, defaultPort int) []naming.Endpoint {
	items := make([]endpointSlice, 0, len(m))
	for _, sl := range m {
		items = append(items, sl)
	}
	// Slices lacking the requested named port contribute no endpoints; a
	// watcher simply observes the (possibly empty) remaining set.
	eps, _ := extractEndpoints(items, ns, svc, portName, defaultPort)
	return eps
}

// extractEndpoints returns ready endpoints. Slices without the requested
// named port are skipped; if that leaves no endpoints at all, the missing-port
// error is returned so callers can tell misconfiguration from an empty service.
func extractEndpoints(items []endpointSlice, ns, svc, portName string, defaultPort int) ([]naming.Endpoint, error) {
	var out []naming.Endpoint
	var portErr error
	seenAddr := make(map[string]struct{})
	for _, sl := range items {
		port, err := selectPort(sl.Ports, portName, defaultPort)
		if err != nil {
			if portErr == nil {
				portErr = errors.Newf(errors.CodeNotFound, "k8s EndpointSlice %s/%s has no port named %q", ns, sl.Metadata.Name, portName)
			}
			continue
		}
		for _, ep := range sl.Endpoints {
			if ep.Conditions.Ready != nil && !*ep.Conditions.Ready {
				continue
			}
			if ep.Conditions.Terminating != nil && *ep.Conditions.Terminating {
				continue
			}
			if len(ep.Addresses) == 0 {
				continue
			}
			addr := ep.Addresses[0]
			if port > 0 {
				addr = net.JoinHostPort(addr, strconv.Itoa(port))
			}
			if _, dup := seenAddr[addr]; dup {
				continue
			}
			seenAddr[addr] = struct{}{}

			md := map[string]string{
				"k8s.namespace": ns,
				"k8s.service":   svc,
				"k8s.slice":     sl.Metadata.Name,
			}
			for lk, lv := range sl.Metadata.Labels {
				md[lk] = lv
			}
			if ep.Zone != nil && *ep.Zone != "" {
				md["zone"] = *ep.Zone
			}
			if ep.NodeName != nil && *ep.NodeName != "" {
				md["node"] = *ep.NodeName
			}
			id := addr
			if ep.TargetRef != nil && ep.TargetRef.Name != "" {
				id = ep.TargetRef.Name + "@" + addr
			}
			out = append(out, naming.Endpoint{
				ID:       id,
				Address:  addr,
				Network:  "tcp",
				Weight:   1,
				Metadata: md,
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Address < out[j].Address
	})
	if len(out) == 0 && portErr != nil {
		return nil, portErr
	}
	return out, nil
}

// selectPort picks the slice port. An EndpointSlice without ports means "all
// ports" and yields defaultPort. When portName is set it must match one of
// the slice's ports; falling back to another port would silently route
// traffic to the wrong listener, so a missing named port is an error.
func selectPort(ports []k8sPort, portName string, defaultPort int) (int, error) {
	if len(ports) == 0 {
		return defaultPort, nil
	}
	if portName != "" {
		for _, p := range ports {
			if p.Name != nil && *p.Name == portName && p.Port != nil && *p.Port > 0 {
				return int(*p.Port), nil
			}
		}
		return 0, errors.Newf(errors.CodeNotFound, "named port %q not found", portName)
	}
	for _, p := range ports {
		if p.Port != nil && *p.Port > 0 {
			return int(*p.Port), nil
		}
	}
	return defaultPort, nil
}

func cloneEndpoints(eps []naming.Endpoint) []naming.Endpoint {
	out := make([]naming.Endpoint, len(eps))
	for i, ep := range eps {
		out[i] = ep.Clone()
	}
	return out
}

func endpointsEqual(a, b []naming.Endpoint) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].ID != b[i].ID || a[i].Address != b[i].Address || a[i].Network != b[i].Network || a[i].Weight != b[i].Weight {
			return false
		}
		if len(a[i].Metadata) != len(b[i].Metadata) {
			return false
		}
		for k, v := range a[i].Metadata {
			if b[i].Metadata[k] != v {
				return false
			}
		}
	}
	return true
}

var _ = slices.Equal[[]string]
