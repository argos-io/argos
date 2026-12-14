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

// Options configures an etcd v3 HTTP/JSON Registry and Registrar.
type Options struct {
	Endpoints         []string
	Prefix            string
	AuthToken         string
	TLSConfig         *tls.Config
	HTTPClient        *http.Client
	LeaseTTLSeconds   int64
	KeepAliveInterval time.Duration
	MinBackoff        time.Duration
	MaxBackoff        time.Duration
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

// Registry speaks the native etcd v3 HTTP/JSON API (/v3/*) without gRPC dependencies.
type Registry struct {
	opts   Options
	client *http.Client
	nextEP atomic.Uint64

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
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if len(o.Endpoints) == 0 {
		return nil, errors.New(errors.CodeInvalidArgument, "etcd registry requires at least one endpoint URL")
	}

	hc := o.HTTPClient
	if hc == nil {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		if o.TLSConfig != nil {
			tr.TLSClientConfig = o.TLSConfig
		}
		hc = &http.Client{Transport: tr}
	}

	stopCtx, cancel := context.WithCancel(context.Background())
	return &Registry{
		opts:    o,
		client:  hc,
		stopCtx: stopCtx,
		cancel:  cancel,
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

		for {
			if ctx.Err() != nil || r.stopCtx.Err() != nil {
				return
			}

			wCtx, wCancel := context.WithCancel(ctx)
			stopLink := context.AfterFunc(r.stopCtx, wCancel)

			nextRev, wErr := r.streamWatch(wCtx, svcPrefix, startRev, initList, func() {
				next := sortedEndpointsFromMap(initList)
				if !endpointsEqual(cur, next) {
					cur = next
					select {
					case ch <- naming.Event{Endpoints: cloneEndpoints(cur)}:
					case <-ctx.Done():
					case <-r.stopCtx.Done():
					}
				}
			})
			stopLink()
			wCancel()

			if ctx.Err() != nil || r.stopCtx.Err() != nil {
				return
			}
			if nextRev > startRev {
				startRev = nextRev
				backoff = r.opts.MinBackoff
				continue
			}

			if wErr != nil {
				timer := time.NewTimer(backoff)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					return
				case <-r.stopCtx.Done():
					timer.Stop()
					return
				}
				backoff = min(backoff*2, r.opts.MaxBackoff)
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

func (r *Registry) streamWatch(
	ctx context.Context,
	svcPrefix string,
	startRev int64,
	byKey map[string]naming.Endpoint,
	onChange func(),
) (nextRev int64, err error) {
	reqPayload, err := json.Marshal(map[string]any{
		"create_request": map[string]any{
			"key":            base64.StdEncoding.EncodeToString([]byte(svcPrefix)),
			"range_end":      base64.StdEncoding.EncodeToString(prefixRangeEnd([]byte(svcPrefix))),
			"start_revision": strconv.FormatInt(startRev, 10),
		},
	})
	if err != nil {
		return startRev, err
	}

	var resp *http.Response
	var lastErr error
	for _, epURL := range r.orderedEndpoints() {
		req, rErr := http.NewRequestWithContext(ctx, http.MethodPost, epURL+"/v3/watch", bytes.NewReader(reqPayload))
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
			_ = resp.Body.Close()
			lastErr = fmt.Errorf("etcd watch HTTP %d", resp.StatusCode)
			resp = nil
		}
	}
	if resp == nil {
		return startRev, lastErr
	}
	defer resp.Body.Close()

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	nextRev = startRev

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var frame watchResp
		if err := json.Unmarshal([]byte(line), &frame); err != nil {
			return nextRev, err
		}
		if r := frame.Result.Header.Revision.Int64(); r >= nextRev {
			nextRev = r + 1
		}
		if len(frame.Result.Events) == 0 {
			continue
		}
		changed := false
		for _, ev := range frame.Result.Events {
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
		if changed {
			onChange()
		}
	}
	return nextRev, scanner.Err()
}

// LeaseHandle manages an active etcd service registration lease and KeepAlive loop.
type LeaseHandle struct {
	reg     *Registry
	key     string
	leaseID flexInt64
	cancel  context.CancelFunc
	done    chan struct{}
	once    sync.Once
}

// Deregister stops KeepAlive, deletes the instance key, and revokes the etcd lease.
// Compatible directly with app.WithDeregisterHook(handle.Deregister).
func (h *LeaseHandle) Deregister(ctx context.Context) error {
	var outErr error
	h.once.Do(func() {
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
			"ID": h.leaseID.String(),
		}, &struct{}{})
		outErr = stderrors.Join(delErr, revErr)
	})
	return outErr
}

// Register creates an etcd lease, writes ep under <Prefix><service>/<id>, and starts background KeepAlive.
func (r *Registry) Register(ctx context.Context, service string, ep naming.Endpoint) (*LeaseHandle, error) {
	svcPrefix := r.servicePrefix(service)
	if svcPrefix == "" || ep.Address == "" {
		return nil, errors.New(errors.CodeInvalidArgument, "etcd Register requires non-empty service and endpoint address")
	}
	if ep.ID == "" {
		ep.ID = ep.Address
	}

	var grantOut leaseGrantResp
	if err := r.postJSON(ctx, "/v3/lease/grant", map[string]any{
		"TTL": r.opts.LeaseTTLSeconds,
	}, &grantOut); err != nil {
		return nil, err
	}

	key := svcPrefix + ep.ID
	valBytes, err := json.Marshal(ep)
	if err != nil {
		return nil, err
	}
	if err := r.postJSON(ctx, "/v3/kv/put", map[string]any{
		"key":   base64.StdEncoding.EncodeToString([]byte(key)),
		"value": base64.StdEncoding.EncodeToString(valBytes),
		"lease": grantOut.ID.String(),
	}, &struct{}{}); err != nil {
		return nil, err
	}

	kaCtx, kaCancel := context.WithCancel(r.stopCtx)
	done := make(chan struct{})
	interval := r.opts.KeepAliveInterval
	if interval <= 0 {
		interval = 5 * time.Second
	}

	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-kaCtx.Done():
				return
			case <-ticker.C:
				reqCtx, reqCancel := context.WithTimeout(kaCtx, interval)
				_ = r.postJSON(reqCtx, "/v3/lease/keepalive", map[string]any{
					"ID": grantOut.ID.String(),
				}, &struct{}{})
				reqCancel()
			}
		}
	}()

	handle := &LeaseHandle{
		reg:     r,
		key:     key,
		leaseID: grantOut.ID,
		cancel:  kaCancel,
		done:    done,
	}
	r.mu.Lock()
	r.handles = append(r.handles, handle)
	r.mu.Unlock()
	return handle, nil
}

func (r *Registry) postJSON(ctx context.Context, path string, reqObj, respObj any) error {
	body, err := json.Marshal(reqObj)
	if err != nil {
		return err
	}

	var lastErr error
	for _, epURL := range r.orderedEndpoints() {
		req, rErr := http.NewRequestWithContext(ctx, http.MethodPost, epURL+path, bytes.NewReader(body))
		if rErr != nil {
			lastErr = rErr
			continue
		}
		req.Header.Set("Content-Type", "application/json")
		if r.opts.AuthToken != "" {
			req.Header.Set("Authorization", r.opts.AuthToken)
		}
		resp, doErr := r.client.Do(req)
		if doErr != nil {
			lastErr = doErr
			continue
		}
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
		_ = resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			continue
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
			lastErr = errors.Newf(code, "etcd %s HTTP %d: %s", path, resp.StatusCode, strings.TrimSpace(string(raw))).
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

// Descriptor exposes etcd naming registry registration metadata for plugin.Catalog.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:         plugin.Ref{Kind: plugin.KindRegistry, Name: "etcd"},
		Version:     "0.1.0",
		Description: "Zero-dependency etcd v3 HTTP/JSON Registry and Lease Registrar",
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
				ka := cfg.Duration("keepalive_interval", 5*time.Second)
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

func (f flexInt64) Int64() int64  { return int64(f) }
func (f flexInt64) String() string { return strconv.FormatInt(int64(f), 10) }

type responseHeader struct {
	Revision flexInt64 `json:"revision"`
}

type etcdKV struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type rangeResp struct {
	Header responseHeader `json:"header"`
	KVs    []etcdKV       `json:"kvs"`
}

type leaseGrantResp struct {
	ID  flexInt64 `json:"ID"`
	TTL flexInt64 `json:"TTL"`
}

type watchEvent struct {
	Type string `json:"type"`
	KV   etcdKV `json:"kv"`
}

type watchResp struct {
	Result struct {
		Header responseHeader `json:"header"`
		Events []watchEvent   `json:"events"`
	} `json:"result"`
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
