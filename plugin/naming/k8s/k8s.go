// Package k8s implements a zero-third-party-dependency Kubernetes EndpointSlice
// naming.Registry with REST List + NDJSON streaming Watch and 410 Gone recovery.
package k8s

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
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
)

// Options configures a Kubernetes EndpointSlice naming Registry.
type Options struct {
	APIServer        string
	Namespace        string
	Token            string
	PortName         string
	DefaultPort      int
	TLSConfig        *tls.Config
	HTTPClient       *http.Client
	TokenPath        string
	CAPath           string
	NamespacePath    string
	MinBackoff       time.Duration
	MaxBackoff       time.Duration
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

// Registry implements naming.Registry against Kubernetes discovery.k8s.io/v1 EndpointSlices.
type Registry struct {
	opts   Options
	client *http.Client

	mu      sync.Mutex
	stopCtx context.Context
	cancel  context.CancelFunc
	closed  bool
}

var (
	_ naming.Registry     = (*Registry)(nil)
	_ plugin.ReadyChecker = (*Registry)(nil)
	_ plugin.Stopper      = (*Registry)(nil)
)

// New constructs a Kubernetes EndpointSlice naming Registry.
func New(opts ...Option) (*Registry, error) {
	o := Options{
		Namespace:     "default",
		DefaultPort:   80,
		TokenPath:     defaultTokenPath,
		CAPath:        defaultCAPath,
		NamespacePath: defaultNamespacePath,
		MinBackoff:    100 * time.Millisecond,
		MaxBackoff:    5 * time.Second,
	}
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

// NewInCluster loads ServiceAccount credentials and CA from cluster paths and constructs a Registry.
func NewInCluster(opts ...Option) (*Registry, error) {
	o := Options{
		Namespace:     "default",
		DefaultPort:   80,
		TokenPath:     defaultTokenPath,
		CAPath:        defaultCAPath,
		NamespacePath: defaultNamespacePath,
		MinBackoff:    100 * time.Millisecond,
		MaxBackoff:    5 * time.Second,
	}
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
	}

	if o.Namespace == "" || o.Namespace == "default" {
		if rawNS, err := os.ReadFile(o.NamespacePath); err == nil {
			if ns := strings.TrimSpace(string(rawNS)); ns != "" {
				o.Namespace = ns
			}
		}
	}

	if o.APIServer == "" {
		host := os.Getenv("KUBERNETES_SERVICE_HOST")
		port := os.Getenv("KUBERNETES_SERVICE_PORT")
		if host != "" && port != "" {
			o.APIServer = "https://" + net.JoinHostPort(host, port)
		}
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
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.opts.APIServer+"/version", nil)
	if err != nil {
		return errors.Wrap(errors.CodeInvalidArgument, "invalid k8s readiness URL", err)
	}
	r.setAuthHeaders(req)
	resp, err := r.client.Do(req)
	if err != nil {
		return errors.Wrap(errors.CodeUnavailable, "k8s API server unreachable", err).
			WithRetryable(true)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 500 || resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return errors.Newf(errors.CodeUnavailable, "k8s /version returned HTTP %d", resp.StatusCode).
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
	return nil
}

// Resolve performs a Kubernetes EndpointSlice List for target and filters ready, non-terminating addresses.
func (r *Registry) Resolve(ctx context.Context, target string) ([]naming.Endpoint, error) {
	ns, svc, portName := r.parseTarget(target)
	if svc == "" {
		return nil, errors.New(errors.CodeInvalidArgument, "k8s target service cannot be empty")
	}
	list, err := r.listSlices(ctx, ns, svc)
	if err != nil {
		return nil, err
	}
	return extractEndpoints(list.Items, ns, svc, portName, r.opts.DefaultPort), nil
}

// Watch performs initial EndpointSlice List and streams incremental Watch updates with 410 Gone re-list recovery.
func (r *Registry) Watch(ctx context.Context, target string) (<-chan naming.Event, error) {
	ns, svc, portName := r.parseTarget(target)
	if svc == "" {
		return nil, errors.New(errors.CodeInvalidArgument, "k8s target service cannot be empty")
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

		backoff := r.opts.MinBackoff
		for {
			if r.isDone(ctx) {
				return
			}

			watchCtx, watchCancel := r.deriveWatchCtx(ctx)
			nextRV, relist, wErr := r.streamWatch(watchCtx, ns, svc, rv, byName, func() {
				next := extractEndpointsFromMap(byName, ns, svc, portName, r.opts.DefaultPort)
				if !endpointsEqual(cur, next) {
					cur = next
					select {
					case ch <- naming.Event{Endpoints: cloneEndpoints(cur)}:
					case <-ctx.Done():
					case <-r.stopCtx.Done():
					}
				}
			})
			watchCancel()

			if r.isDone(ctx) {
				return
			}
			rv = nextRV
			if relist {
				fresh, lErr := r.listSlices(ctx, ns, svc)
				if lErr == nil {
					clear(byName)
					for _, sl := range fresh.Items {
						byName[sl.Metadata.Name] = sl
					}
					rv = fresh.Metadata.ResourceVersion
					next := extractEndpointsFromMap(byName, ns, svc, portName, r.opts.DefaultPort)
					if !endpointsEqual(cur, next) {
						cur = next
						select {
						case ch <- naming.Event{Endpoints: cloneEndpoints(cur)}:
						case <-ctx.Done():
							return
						case <-r.stopCtx.Done():
							return
						}
					}
					backoff = r.opts.MinBackoff
					continue
				}
			}

			if wErr != nil || relist {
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

func (r *Registry) streamWatch(
	ctx context.Context,
	ns, svc, resourceVersion string,
	byName map[string]endpointSlice,
	onChange func(),
) (nextRV string, needRelist bool, err error) {
	u := r.buildSliceURL(ns, svc, true, resourceVersion)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return resourceVersion, false, err
	}
	r.setAuthHeaders(req)

	resp, err := r.client.Do(req)
	if err != nil {
		return resourceVersion, false, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusGone {
		return "", true, nil
	}
	if resp.StatusCode != http.StatusOK {
		return resourceVersion, false, fmt.Errorf("k8s watch HTTP %d", resp.StatusCode)
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	nextRV = resourceVersion

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var ev watchEvent
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			return nextRV, false, err
		}
		switch ev.Type {
		case "ERROR":
			var st k8sStatus
			if err := json.Unmarshal(ev.Object, &st); err == nil && st.Code == http.StatusGone {
				return "", true, nil
			}
			return nextRV, true, fmt.Errorf("k8s watch error event: %s", string(ev.Object))
		case "BOOKMARK":
			var sl endpointSlice
			if err := json.Unmarshal(ev.Object, &sl); err == nil && sl.Metadata.ResourceVersion != "" {
				nextRV = sl.Metadata.ResourceVersion
			}
		case "ADDED", "MODIFIED":
			var sl endpointSlice
			if err := json.Unmarshal(ev.Object, &sl); err != nil {
				return nextRV, false, err
			}
			if sl.Metadata.ResourceVersion != "" {
				nextRV = sl.Metadata.ResourceVersion
			}
			byName[sl.Metadata.Name] = sl
			onChange()
		case "DELETED":
			var sl endpointSlice
			if err := json.Unmarshal(ev.Object, &sl); err != nil {
				return nextRV, false, err
			}
			if sl.Metadata.ResourceVersion != "" {
				nextRV = sl.Metadata.ResourceVersion
			}
			delete(byName, sl.Metadata.Name)
			onChange()
		}
	}
	if scanErr := scanner.Err(); scanErr != nil {
		return nextRV, false, scanErr
	}
	return nextRV, false, nil
}

func (r *Registry) listSlices(ctx context.Context, ns, svc string) (*endpointSliceList, error) {
	u := r.buildSliceURL(ns, svc, false, "")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, errors.Wrap(errors.CodeInvalidArgument, "invalid k8s EndpointSlice URL", err)
	}
	r.setAuthHeaders(req)

	resp, err := r.client.Do(req)
	if err != nil {
		return nil, errors.Wrap(errors.CodeUnavailable, "k8s EndpointSlice list request failed", err).
			WithRetryable(true)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return nil, errors.Wrap(errors.CodeUnavailable, "failed reading k8s EndpointSlice response", err).
			WithRetryable(true)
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
		return nil, errors.Newf(code, "k8s EndpointSlice list HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw))).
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
	}
	return fmt.Sprintf("%s/apis/discovery.k8s.io/v1/namespaces/%s/endpointslices?%s",
		r.opts.APIServer, url.PathEscape(ns), q.Encode())
}

func (r *Registry) setAuthHeaders(req *http.Request) {
	req.Header.Set("Accept", "application/json")
	if r.opts.Token != "" {
		req.Header.Set("Authorization", "Bearer "+r.opts.Token)
	}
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

// Descriptor exposes Kubernetes naming registry registration metadata for plugin.Catalog.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:         plugin.Ref{Kind: plugin.KindRegistry, Name: "k8s"},
		Version:     "0.1.0",
		Description: "Zero-dependency Kubernetes discovery.k8s.io/v1 EndpointSlice Registry",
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
	Addresses  []string         `json:"addresses"`
	Conditions k8sConditions    `json:"conditions"`
	NodeName   *string          `json:"nodeName,omitempty"`
	Zone       *string          `json:"zone,omitempty"`
	TargetRef  *k8sTargetRef    `json:"targetRef,omitempty"`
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
	return extractEndpoints(items, ns, svc, portName, defaultPort)
}

func extractEndpoints(items []endpointSlice, ns, svc, portName string, defaultPort int) []naming.Endpoint {
	var out []naming.Endpoint
	seenAddr := make(map[string]struct{})
	for _, sl := range items {
		port := selectPort(sl.Ports, portName, defaultPort)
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
	return out
}

func selectPort(ports []k8sPort, portName string, defaultPort int) int {
	if len(ports) == 0 {
		return defaultPort
	}
	if portName != "" {
		for _, p := range ports {
			if p.Name != nil && *p.Name == portName && p.Port != nil && *p.Port > 0 {
				return int(*p.Port)
			}
		}
	}
	for _, p := range ports {
		if p.Port != nil && *p.Port > 0 {
			return int(*p.Port)
		}
	}
	return defaultPort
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
