// Package etcd implements a zero-external-dep etcd v3 HTTP/JSON Registry and
// Lease-backed Registrar for Argos service discovery and graceful deregistration.
package etcd

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/plugin"
)

const (
	defaultResponseHeaderTimeout = 10 * time.Second
	defaultRequestTimeout        = 10 * time.Second
	defaultWatchIdleTimeout      = 11 * time.Minute
	maxResponseBytes             = 16 << 20 // 16 MiB
	maxErrorSnippetBytes         = 4 << 10  // 4 KiB
)

// Options configures an etcd v3 HTTP/JSON Registry and Registrar.
type Options struct {
	Endpoints         []string
	Prefix            string
	AuthToken         string
	TLSConfig         *tls.Config
	HTTPClient        *http.Client
	Proxy             func(*http.Request) (*url.URL, error)
	LeaseTTLSeconds   int64
	KeepAliveInterval time.Duration
	MinBackoff        time.Duration
	MaxBackoff        time.Duration
	RequestTimeout    time.Duration
	WatchIdleTimeout  time.Duration
}

// Option customizes etcd Registry configuration.
type Option func(*Options)

// WithEndpoints sets one or more etcd HTTP/HTTPS client URLs.
func WithEndpoints(urls ...string) Option {
	return func(o *Options) {
		o.Endpoints = make([]string, 0, len(urls))
		for _, u := range urls {
			if trimmed := strings.TrimRight(strings.TrimSpace(u), "/"); trimmed != "" {
				o.Endpoints = append(o.Endpoints, trimmed)
			}
		}
	}
}

// WithPrefix sets the key prefix used to store and discover service endpoints (default "/argos/services/").
func WithPrefix(prefix string) Option {
	return func(o *Options) {
		if prefix != "" {
			if !strings.HasSuffix(prefix, "/") {
				prefix += "/"
			}
			o.Prefix = prefix
		}
	}
}

// WithAuthToken sets the etcd v3 auth token header.
func WithAuthToken(token string) Option {
	return func(o *Options) { o.AuthToken = token }
}

// WithTLSConfig configures TLS for etcd HTTPS connections.
func WithTLSConfig(cfg *tls.Config) Option {
	return func(o *Options) { o.TLSConfig = cfg }
}

// WithHTTPClient provides a custom *http.Client for etcd API calls.
func WithHTTPClient(hc *http.Client) Option {
	return func(o *Options) { o.HTTPClient = hc }
}

// WithProxy configures an explicit HTTP proxy function for the default transport.
// By default no proxy is used (HTTP_PROXY/HTTPS_PROXY environment variables are ignored).
func WithProxy(fn func(*http.Request) (*url.URL, error)) Option {
	return func(o *Options) { o.Proxy = fn }
}

// WithLeaseTTL configures registration lease TTL in seconds (default 15s) and keepalive cadence.
func WithLeaseTTL(seconds int64, keepAliveInterval time.Duration) Option {
	return func(o *Options) {
		if seconds > 0 {
			o.LeaseTTLSeconds = seconds
		}
		if keepAliveInterval > 0 {
			o.KeepAliveInterval = keepAliveInterval
		}
	}
}

// WithRequestTimeout configures the per-request timeout applied to unary HTTP calls (default 10s).
func WithRequestTimeout(d time.Duration) Option {
	return func(o *Options) {
		if d > 0 {
			o.RequestTimeout = d
		}
	}
}

// WithWatchIdleTimeout configures the client-side stalled-stream watchdog timeout for watch streams (default 11m).
func WithWatchIdleTimeout(d time.Duration) Option {
	return func(o *Options) {
		if d > 0 {
			o.WatchIdleTimeout = d
		}
	}
}

// Registry speaks the native etcd v3 HTTP/JSON API (/v3/*) without gRPC dependencies.
type Registry struct {
	opts       Options
	client     *http.Client
	ownsClient bool
	nextEP     atomic.Uint64

	mu      sync.Mutex
	stopCtx context.Context
	cancel  context.CancelFunc
	handles []*LeaseHandle
}

var (
	_ naming.Registry     = (*Registry)(nil)
	_ plugin.ReadyChecker = (*Registry)(nil)
	_ plugin.Stopper      = (*Registry)(nil)
)

// New constructs an etcd v3 HTTP/JSON Registry.
func New(opts ...Option) (*Registry, error) {
	o := Options{
		Prefix:            "/argos/services/",
		LeaseTTLSeconds:   15,
		KeepAliveInterval: 5 * time.Second,
		MinBackoff:        100 * time.Millisecond,
		MaxBackoff:        5 * time.Second,
		RequestTimeout:    defaultRequestTimeout,
		WatchIdleTimeout:  defaultWatchIdleTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if len(o.Endpoints) == 0 {
		return nil, errors.New(errors.CodeInvalidArgument, "etcd registry requires at least one endpoint URL")
	}
	if o.RequestTimeout <= 0 {
		o.RequestTimeout = defaultRequestTimeout
	}
	if o.WatchIdleTimeout <= 0 {
		o.WatchIdleTimeout = defaultWatchIdleTimeout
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
		opts:       o,
		client:     hc,
		ownsClient: ownsClient,
		stopCtx:    stopCtx,
		cancel:     cancel,
	}, nil
}

func (r *Registry) Ready(ctx context.Context) error {
	reqBody := map[string]any{
		"key":   base64.StdEncoding.EncodeToString([]byte(r.opts.Prefix)),
		"limit": "1",
	}
	var out rangeResp
	if err := r.postJSON(ctx, "/v3/kv/range", reqBody, &out); err != nil {
		return err
	}
	return nil
}

func (r *Registry) Stop(ctx context.Context) error {
	r.mu.Lock()
	cancel := r.cancel
	handles := append([]*LeaseHandle(nil), r.handles...)
	r.handles = nil
	r.mu.Unlock()

	for _, h := range handles {
		_ = h.Deregister(ctx)
	}
	if cancel != nil {
		cancel()
	}
	if r.ownsClient && r.client != nil {
		r.client.CloseIdleConnections()
	}
	return nil
}

// Resolve queries /v3/kv/range for all instances under <Prefix><target>/.
func (r *Registry) Resolve(ctx context.Context, target string) ([]naming.Endpoint, error) {
	eps, _, err := r.resolveWithRevision(ctx, target)
	return eps, err
}

func (r *Registry) resolveWithRevision(ctx context.Context, target string) ([]naming.Endpoint, int64, error) {
	svcPrefix := r.servicePrefix(target)
	if svcPrefix == "" {
		return nil, 0, errors.New(errors.CodeInvalidArgument, "etcd target service cannot be empty")
	}
	reqBody := map[string]any{
		"key":       base64.StdEncoding.EncodeToString([]byte(svcPrefix)),
		"range_end": base64.StdEncoding.EncodeToString(prefixRangeEnd([]byte(svcPrefix))),
	}
	var out rangeResp
	if err := r.postJSON(ctx, "/v3/kv/range", reqBody, &out); err != nil {
		return nil, 0, err
	}

	byKey := make(map[string]naming.Endpoint, len(out.KVs))
	for _, kv := range out.KVs {
		keyBytes, err := base64.StdEncoding.DecodeString(kv.Key)
		if err != nil {
			continue
		}
		valBytes, err := base64.StdEncoding.DecodeString(kv.Value)
		if err != nil {
			continue
		}
		var ep naming.Endpoint
		if err := json.Unmarshal(valBytes, &ep); err == nil && ep.Address != "" {
			byKey[string(keyBytes)] = ep
		}
	}
	return sortedEndpointsFromMap(byKey), out.Header.Revision.Int64(), nil
}

// Watch performs initial Resolve then opens streaming POST /v3/watch tracking PUT and DELETE transitions.
func (r *Registry) Watch(ctx context.Context, target string) (<-chan naming.Event, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	svcPrefix := r.servicePrefix(target)
	if svcPrefix == "" {
		return nil, errors.New(errors.CodeInvalidArgument, "etcd target service cannot be empty")
	}

	initList, rev, err := r.resolveMapWithRevision(ctx, svcPrefix)
	if err != nil {
		return nil, err
	}
	startRev := rev + 1
	cur := sortedEndpointsFromMap(initList)

	ch := make(chan naming.Event, 8)
	ch <- naming.Event{Endpoints: cloneEndpoints(cur)}

	go func() {
		defer close(ch)
		backoff := r.opts.MinBackoff
		needRelist := false

		onChange := func() {
			next := sortedEndpointsFromMap(initList)
			if !endpointsEqual(cur, next) {
				cur = next
				select {
				case ch <- naming.Event{Endpoints: cloneEndpoints(cur)}:
				case <-ctx.Done():
				case <-r.stopCtx.Done():
				}
			}
		}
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

		for {
			if ctx.Err() != nil || r.stopCtx.Err() != nil {
				return
			}

			if needRelist {
				// The resume revision was compacted: rebuild state from a fresh
				// snapshot and resume right after the snapshot revision.
				fresh, rev, err := r.resolveMapWithRevision(ctx, svcPrefix)
				if err != nil {
					if !sleep() {
						return
					}
					continue
				}
				clear(initList)
				for k, v := range fresh {
					initList[k] = v
				}
				startRev = rev + 1
				needRelist = false
				onChange()
			}

			wCtx, wCancel := context.WithCancel(ctx)
			stopLink := context.AfterFunc(r.stopCtx, wCancel)
			res := r.streamWatch(wCtx, svcPrefix, startRev, initList, onChange)
			stopLink()
			wCancel()

			if ctx.Err() != nil || r.stopCtx.Err() != nil {
				return
			}
			if res.nextRev > startRev {
				startRev = res.nextRev
			}
			if res.compacted {
				needRelist = true
			}
			// Always pause before reconnecting (a server that ends streams
			// cleanly must not cause a hot loop); only a stream that actually
			// delivered valid frames resets the backoff.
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

func (r *Registry) resolveMapWithRevision(ctx context.Context, svcPrefix string) (map[string]naming.Endpoint, int64, error) {
	reqBody := map[string]any{
		"key":       base64.StdEncoding.EncodeToString([]byte(svcPrefix)),
		"range_end": base64.StdEncoding.EncodeToString(prefixRangeEnd([]byte(svcPrefix))),
	}
	var out rangeResp
	if err := r.postJSON(ctx, "/v3/kv/range", reqBody, &out); err != nil {
		return nil, 0, err
	}
	m := make(map[string]naming.Endpoint, len(out.KVs))
	for _, kv := range out.KVs {
		kb, err := base64.StdEncoding.DecodeString(kv.Key)
		if err != nil {
			continue
		}
		vb, err := base64.StdEncoding.DecodeString(kv.Value)
		if err != nil {
			continue
		}
		var ep naming.Endpoint
		if err := json.Unmarshal(vb, &ep); err == nil && ep.Address != "" {
			m[string(kb)] = ep
		}
	}
	return m, out.Header.Revision.Int64(), nil
}

// watchResult summarizes one watch stream attempt.
type watchResult struct {
	// nextRev is the revision to resume from: one past the highest event
	// mod_revision (or progress-notify revision) actually delivered.
	nextRev int64
	// compacted reports that startRev was compacted; the caller must relist.
	compacted bool
	// healthy reports the stream delivered at least one valid frame.
	healthy bool
	err     error
}

func (r *Registry) streamWatch(
	ctx context.Context,
	svcPrefix string,
	startRev int64,
	byKey map[string]naming.Endpoint,
	onChange func(),
) (res watchResult) {
	res.nextRev = startRev
	reqPayload, err := json.Marshal(map[string]any{
		"create_request": map[string]any{
			"key":             base64.StdEncoding.EncodeToString([]byte(svcPrefix)),
			"range_end":       base64.StdEncoding.EncodeToString(prefixRangeEnd([]byte(svcPrefix))),
			"start_revision":  strconv.FormatInt(startRev, 10),
			"progress_notify": true,
		},
	})
	if err != nil {
		res.err = err
		return res
	}

	wdCtx, wdCancel := context.WithCancel(ctx)
	defer wdCancel()
	idle := r.opts.WatchIdleTimeout
	if idle <= 0 {
		idle = defaultWatchIdleTimeout
	}
	watchdog := time.AfterFunc(idle, wdCancel)
	defer watchdog.Stop()

	var resp *http.Response
	var lastErr error
	for _, epURL := range r.orderedEndpoints() {
		req, rErr := http.NewRequestWithContext(wdCtx, http.MethodPost, epURL+"/v3/watch", bytes.NewReader(reqPayload))
		if rErr != nil {
			lastErr = rErr
			continue
		}
		req.Header.Set("Content-Type", "application/json")
		if r.opts.AuthToken != "" {
			req.Header.Set("Authorization", r.opts.AuthToken)
		}
		resp, lastErr = r.client.Do(req)
		if lastErr == nil {
			if resp.StatusCode == http.StatusOK {
				break
			}
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorSnippetBytes+1))
			_ = resp.Body.Close()
			lastErr = fmt.Errorf("etcd watch HTTP %d: %s", resp.StatusCode, truncateErrorSnippet(raw))
			resp = nil
		}
	}
	if resp == nil {
		res.err = lastErr
		return res
	}
	defer resp.Body.Close()
	watchdog.Reset(idle)

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	for scanner.Scan() {
		watchdog.Reset(idle)
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var frame watchResp
		if err := json.Unmarshal([]byte(line), &frame); err != nil {
			res.err = err
			return res
		}
		if frame.Error != nil {
			res.err = fmt.Errorf("etcd watch error %d: %s", frame.Error.Code, frame.Error.Message)
			return res
		}
		result := frame.Result
		if result.Canceled {
			if result.CompactRevision.Int64() > 0 {
				res.compacted = true
				res.err = fmt.Errorf("etcd watch revision %d compacted (compact_revision=%d)", startRev, result.CompactRevision.Int64())
				return res
			}
			res.err = fmt.Errorf("etcd watch canceled: %s", result.CancelReason)
			return res
		}
		res.healthy = true
		if len(result.Events) == 0 {
			// A progress notification guarantees every event up to header.revision
			// was delivered. The creation ack does not (the watcher may still be
			// catching up on history), so it never advances the resume revision.
			if !result.Created {
				if rev := result.Header.Revision.Int64(); rev >= res.nextRev {
					res.nextRev = rev + 1
				}
			}
			continue
		}
		var maxMod int64
		changed := false
		for _, ev := range result.Events {
			maxMod = max(maxMod, ev.KV.ModRevision.Int64())
			kb, kErr := base64.StdEncoding.DecodeString(ev.KV.Key)
			if kErr != nil {
				continue
			}
			kStr := string(kb)
			switch strings.ToUpper(ev.Type) {
			case "DELETE":
				if _, ok := byKey[kStr]; ok {
					delete(byKey, kStr)
					changed = true
				}
			default: // "" or "PUT" in etcd protojson
				vb, vErr := base64.StdEncoding.DecodeString(ev.KV.Value)
				if vErr != nil {
					continue
				}
				var ep naming.Endpoint
				if err := json.Unmarshal(vb, &ep); err == nil && ep.Address != "" {
					byKey[kStr] = ep
					changed = true
				}
			}
		}
		if maxMod == 0 {
			// Defensive fallback for servers omitting mod_revision.
			maxMod = result.Header.Revision.Int64()
		}
		if maxMod >= res.nextRev {
			res.nextRev = maxMod + 1
		}
		if changed {
			onChange()
		}
	}
	res.err = scanner.Err()
	if stderrors.Is(res.err, bufio.ErrTooLong) {
		// Resuming at the same revision would hit the same oversized frame
		// forever: rebuild from a fresh snapshot instead.
		res.compacted = true
	}
	return res
}

// LeaseHandle manages an active etcd service registration lease and KeepAlive loop.
type LeaseHandle struct {
	reg *Registry
	key string
	// leaseID is the current lease; the KeepAlive loop replaces it when an
	// expired lease is re-granted.
	leaseID atomic.Int64
	cancel  context.CancelFunc
	done    chan struct{}
	once    sync.Once
}

// Deregister stops KeepAlive, deletes the instance key, and revokes the etcd lease.
// Compatible directly with app.WithDeregisterHook(handle.Deregister).
func (h *LeaseHandle) Deregister(ctx context.Context) error {
	var outErr error
	h.once.Do(func() {
		if h.reg != nil {
			h.reg.removeHandle(h)
		}
		if h.cancel != nil {
			h.cancel()
		}
		if h.done != nil {
			<-h.done
		}
		delErr := h.reg.postJSON(ctx, "/v3/kv/deleterange", map[string]any{
			"key": base64.StdEncoding.EncodeToString([]byte(h.key)),
		}, &struct{}{})
		revErr := h.reg.postJSON(ctx, "/v3/lease/revoke", map[string]any{
			"ID": strconv.FormatInt(h.leaseID.Load(), 10),
		}, &struct{}{})
		if joined := stderrors.Join(delErr, revErr); joined != nil {
			outErr = errors.Wrap(errors.CodeUnavailable, "etcd deregister failed", joined).WithRetryable(true)
		}
	})
	return outErr
}

func (r *Registry) removeHandle(target *LeaseHandle) {
	if r == nil || target == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, h := range r.handles {
		if h == target {
			copy(r.handles[i:], r.handles[i+1:])
			r.handles[len(r.handles)-1] = nil
			r.handles = r.handles[:len(r.handles)-1]
			break
		}
	}
}

// Register creates an etcd lease, writes ep under <Prefix><service>/<id>, and starts background KeepAlive.
// If the lease expires (keepalive reports TTL <= 0, e.g. after a long partition) the KeepAlive loop
// re-grants a lease and re-puts the key with exponential backoff.
func (r *Registry) Register(ctx context.Context, service string, ep naming.Endpoint) (*LeaseHandle, error) {
	svcPrefix := r.servicePrefix(service)
	if svcPrefix == "" || ep.Address == "" {
		return nil, errors.New(errors.CodeInvalidArgument, "etcd Register requires non-empty service and endpoint address")
	}
	if ep.ID == "" {
		ep.ID = ep.Address
	}

	key := svcPrefix + ep.ID
	valBytes, err := json.Marshal(ep)
	if err != nil {
		return nil, errors.Wrap(errors.CodeInvalidArgument, "failed to encode etcd endpoint", err)
	}
	leaseID, err := r.grantAndPut(ctx, key, valBytes)
	if err != nil {
		return nil, err
	}

	kaCtx, kaCancel := context.WithCancel(r.stopCtx)
	handle := &LeaseHandle{
		reg:    r,
		key:    key,
		cancel: kaCancel,
		done:   make(chan struct{}),
	}
	handle.leaseID.Store(leaseID)
	go r.keepAliveLoop(kaCtx, handle, valBytes)

	r.mu.Lock()
	r.handles = append(r.handles, handle)
	r.mu.Unlock()
	return handle, nil
}

// grantAndPut grants a new lease and writes key=val attached to it.
func (r *Registry) grantAndPut(ctx context.Context, key string, val []byte) (int64, error) {
	var grantOut leaseGrantResp
	if err := r.postJSON(ctx, "/v3/lease/grant", map[string]any{
		"TTL": r.opts.LeaseTTLSeconds,
	}, &grantOut); err != nil {
		return 0, err
	}
	if err := r.postJSON(ctx, "/v3/kv/put", map[string]any{
		"key":   base64.StdEncoding.EncodeToString([]byte(key)),
		"value": base64.StdEncoding.EncodeToString(val),
		"lease": grantOut.ID.String(),
	}, &struct{}{}); err != nil {
		return 0, err
	}
	return grantOut.ID.Int64(), nil
}

// keepAlive refreshes a lease and returns its remaining TTL (<= 0 means expired).
func (r *Registry) keepAlive(ctx context.Context, leaseID int64) (int64, error) {
	var out leaseKeepAliveResp
	if err := r.postJSON(ctx, "/v3/lease/keepalive", map[string]any{
		"ID": strconv.FormatInt(leaseID, 10),
	}, &out); err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "lease not found") {
			return 0, nil
		}
		return 0, err
	}
	if out.Error != nil {
		// gRPC NOT_FOUND (5) / "lease not found": the lease is gone (expired or
		// revoked out-of-band), so report it as expired to trigger re-grant.
		if out.Error.Code == 5 || strings.Contains(strings.ToLower(out.Error.Message), "lease not found") {
			return 0, nil
		}
		return 0, errors.Newf(errors.CodeUnavailable, "etcd keepalive error %d: %s", out.Error.Code, out.Error.Message).
			WithRetryable(true)
	}
	if out.Result == nil {
		return 0, errors.New(errors.CodeUnavailable, "etcd keepalive returned no result").WithRetryable(true)
	}
	return out.Result.TTL.Int64(), nil
}

func (r *Registry) keepAliveLoop(ctx context.Context, h *LeaseHandle, val []byte) {
	defer close(h.done)
	interval := r.opts.KeepAliveInterval
	if interval <= 0 {
		interval = 5 * time.Second
	}
	minBackoff := r.opts.MinBackoff
	if minBackoff <= 0 {
		minBackoff = 100 * time.Millisecond
	}
	maxBackoff := max(r.opts.MaxBackoff, minBackoff)
	backoff := minBackoff
	needRegister := false

	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}

		reqCtx, reqCancel := context.WithTimeout(ctx, max(interval, time.Second))
		var wait time.Duration
		if needRegister {
			id, err := r.grantAndPut(reqCtx, h.key, val)
			if err == nil {
				h.leaseID.Store(id)
				needRegister = false
				backoff = minBackoff
				wait = interval
			} else {
				wait = backoff
				backoff = min(backoff*2, maxBackoff)
			}
		} else {
			ttl, err := r.keepAlive(reqCtx, h.leaseID.Load())
			switch {
			case err != nil:
				// Transient failure: retry sooner than the regular cadence so the
				// lease does not lapse, backing off on persistent errors.
				wait = min(backoff, interval)
				backoff = min(backoff*2, maxBackoff)
			case ttl <= 0:
				// Lease expired (etcd already deleted the key): re-register now.
				needRegister = true
				backoff = minBackoff
				wait = 0
			default:
				backoff = minBackoff
				wait = interval
			}
		}
		reqCancel()
		timer.Reset(wait)
	}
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

func (r *Registry) postJSON(ctx context.Context, path string, reqObj, respObj any) error {
	if ctx == nil {
		ctx = context.Background()
	}
	body, err := json.Marshal(reqObj)
	if err != nil {
		return err
	}

	var lastErr error
	for _, epURL := range r.orderedEndpoints() {
		reqCtx, cancelReq := r.unaryContext(ctx)
		req, rErr := http.NewRequestWithContext(reqCtx, http.MethodPost, epURL+path, bytes.NewReader(body))
		if rErr != nil {
			cancelReq()
			lastErr = rErr
			continue
		}
		req.Header.Set("Content-Type", "application/json")
		if r.opts.AuthToken != "" {
			req.Header.Set("Authorization", r.opts.AuthToken)
		}
		resp, doErr := r.client.Do(req)
		if doErr != nil {
			cancelReq()
			lastErr = doErr
			continue
		}
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
		_ = resp.Body.Close()
		cancelReq()
		if readErr != nil {
			lastErr = readErr
			continue
		}
		if len(raw) > maxResponseBytes {
			return errors.Newf(errors.CodeResourceExhausted, "etcd %s response exceeded %d bytes", path, maxResponseBytes)
		}
		if resp.StatusCode != http.StatusOK {
			code := errors.CodeUnavailable
			if resp.StatusCode == http.StatusUnauthorized {
				code = errors.CodeUnauthenticated
			} else if resp.StatusCode == http.StatusForbidden {
				code = errors.CodePermissionDenied
			} else if resp.StatusCode >= 400 && resp.StatusCode < 500 {
				code = errors.CodeInvalidArgument
			}
			lastErr = errors.Newf(code, "etcd %s HTTP %d: %s", path, resp.StatusCode, truncateErrorSnippet(raw)).
				WithRetryable(code == errors.CodeUnavailable)
			if code != errors.CodeUnavailable {
				return lastErr
			}
			continue
		}
		if respObj != nil && len(raw) > 0 {
			if err := json.Unmarshal(raw, respObj); err != nil {
				return errors.Wrap(errors.CodeInternal, "invalid etcd JSON response", err)
			}
		}
		return nil
	}
	if lastErr == nil {
		return errors.New(errors.CodeUnavailable, "no etcd endpoints available").WithRetryable(true)
	}
	return errors.Wrap(errors.CodeUnavailable, "all etcd endpoints failed", lastErr).WithRetryable(true)
}

func (r *Registry) orderedEndpoints() []string {
	n := len(r.opts.Endpoints)
	if n <= 1 {
		return r.opts.Endpoints
	}
	start := int((r.nextEP.Add(1) - 1) % uint64(n))
	ordered := make([]string, n)
	for i := 0; i < n; i++ {
		ordered[i] = r.opts.Endpoints[(start+i)%n]
	}
	return ordered
}

func (r *Registry) servicePrefix(target string) string {
	t := strings.Trim(strings.TrimSpace(target), "/")
	if t == "" {
		return ""
	}
	return r.opts.Prefix + t + "/"
}

var etcdConfigSchema = json.RawMessage(`{
	"$schema": "https://json-schema.org/draft/2020-12/schema",
	"type": "object",
	"properties": {
		"endpoints": {"type": "array", "items": {"type": "string"}, "description": "etcd v3 HTTP/JSON client endpoint URLs."},
		"prefix": {"type": "string", "default": "/argos/services/", "description": "Key prefix used to store and discover service endpoints."},
		"token": {"type": "string", "x-sensitive": true, "description": "etcd v3 auth token header."},
		"password": {"type": "string", "x-sensitive": true, "description": "etcd auth password (sensitive)."},
		"lease_ttl": {"type": "integer", "default": 15, "description": "Registration lease TTL in seconds."},
		"keepalive_interval": {"type": "string", "default": "5s", "description": "Lease keepalive interval duration string (e.g. \"5s\")."}
	}
}`)

// Descriptor exposes etcd naming registry registration metadata for plugin.Catalog.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:          plugin.Ref{Kind: plugin.KindRegistry, Name: "etcd"},
		Version:      "0.1.0",
		Description:  "Zero-dependency etcd v3 HTTP/JSON Registry and Lease Registrar",
		ConfigSchema: append(json.RawMessage(nil), etcdConfigSchema...),
		New: func(_ context.Context, cfg config.Decoder, _ plugin.Resolver) (plugin.Instance, error) {
			var opts []Option
			if cfg != nil {
				var dec struct {
					Endpoints []string `json:"endpoints"`
				}
				if err := cfg.Decode(&dec); err == nil && len(dec.Endpoints) > 0 {
					opts = append(opts, WithEndpoints(dec.Endpoints...))
				} else if e := cfg.String("endpoints", ""); e != "" {
					opts = append(opts, WithEndpoints(strings.Split(e, ",")...))
				}
				if p := cfg.String("prefix", ""); p != "" {
					opts = append(opts, WithPrefix(p))
				}
				if tok := cfg.String("token", ""); tok != "" {
					opts = append(opts, WithAuthToken(tok))
				}
				ttl := int64(cfg.Int("lease_ttl", 15))
				ka, err := cfg.Duration("keepalive_interval", 5*time.Second)
				if err != nil {
					return nil, err
				}
				opts = append(opts, WithLeaseTTL(ttl, ka))
			}
			return New(opts...)
		},
	}
}

func prefixRangeEnd(prefix []byte) []byte {
	end := make([]byte, len(prefix))
	copy(end, prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return end[:i+1]
		}
	}
	return []byte{0}
}

type flexInt64 int64

func (f *flexInt64) UnmarshalJSON(data []byte) error {
	s := strings.TrimSpace(string(data))
	if s == "" || s == "null" {
		*f = 0
		return nil
	}
	if strings.HasPrefix(s, `"`) && strings.HasSuffix(s, `"`) {
		unq, err := strconv.Unquote(s)
		if err != nil {
			return err
		}
		if unq == "" {
			*f = 0
			return nil
		}
		v, err := strconv.ParseInt(unq, 10, 64)
		if err != nil {
			return err
		}
		*f = flexInt64(v)
		return nil
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return err
	}
	*f = flexInt64(v)
	return nil
}

func (f flexInt64) Int64() int64   { return int64(f) }
func (f flexInt64) String() string { return strconv.FormatInt(int64(f), 10) }

type responseHeader struct {
	Revision flexInt64 `json:"revision"`
}

type etcdKV struct {
	Key         string    `json:"key"`
	Value       string    `json:"value"`
	ModRevision flexInt64 `json:"mod_revision"`
}

type rangeResp struct {
	Header responseHeader `json:"header"`
	KVs    []etcdKV       `json:"kvs"`
}

type leaseGrantResp struct {
	ID  flexInt64 `json:"ID"`
	TTL flexInt64 `json:"TTL"`
}

// leaseKeepAliveResp is the grpc-gateway stream frame for /v3/lease/keepalive.
// protojson omits zero values, so an absent TTL means the lease has expired.
type leaseKeepAliveResp struct {
	Result *struct {
		ID  flexInt64 `json:"ID"`
		TTL flexInt64 `json:"TTL"`
	} `json:"result"`
	Error *gatewayError `json:"error"`
}

type gatewayError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type watchEvent struct {
	Type string `json:"type"`
	KV   etcdKV `json:"kv"`
}

type watchResp struct {
	Result struct {
		Header          responseHeader `json:"header"`
		Created         bool           `json:"created"`
		Canceled        bool           `json:"canceled"`
		CompactRevision flexInt64      `json:"compact_revision"`
		CancelReason    string         `json:"cancel_reason"`
		Events          []watchEvent   `json:"events"`
	} `json:"result"`
	Error *gatewayError `json:"error"`
}

func sortedEndpointsFromMap(m map[string]naming.Endpoint) []naming.Endpoint {
	out := make([]naming.Endpoint, 0, len(m))
	for _, ep := range m {
		out = append(out, ep.Clone())
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Address != out[j].Address {
			return out[i].Address < out[j].Address
		}
		return out[i].ID < out[j].ID
	})
	return out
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
