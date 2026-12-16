// Package contract defines the Canonical IR types and runtime OperationLookup
// used for two-stage protocol decoding, HTTP parameter binding, and Agent tool projection.
package contract

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
)

// ParamSource identifies where a bound parameter originates on the wire.
type ParamSource uint8

const (
	ParamPath ParamSource = iota + 1
	ParamQuery
	ParamHeader
	ParamCookie
	ParamBody
)

func (s ParamSource) String() string {
	switch s {
	case ParamPath:
		return "path"
	case ParamQuery:
		return "query"
	case ParamHeader:
		return "header"
	case ParamCookie:
		return "cookie"
	case ParamBody:
		return "body"
	default:
		return "unspecified"
	}
}

// SideEffect classifies operation side effects for Retry, AuthZ, and MCP annotations.
type SideEffect string

const (
	SideEffectReadOnly    SideEffect = "read_only"
	SideEffectMutating    SideEffect = "mutating"
	SideEffectDestructive SideEffect = "destructive"
)

// Pattern mirrors message.Pattern without creating a package import between L0 leaves.
type Pattern string

const (
	PatternUnary        Pattern = "unary"
	PatternOneWay       Pattern = "one_way"
	PatternServerStream Pattern = "server_stream"
	PatternClientStream Pattern = "client_stream"
	PatternBidiStream   Pattern = "bidi_stream"
)

// ParamBinding maps a wire location to a target request field.
type ParamBinding struct {
	Name     string      `json:"name"`
	Field    string      `json:"field"`
	Source   ParamSource `json:"source"`
	Required bool        `json:"required,omitempty"`
}

// HTTPBinding describes REST/HTTP routing and multi-source parameter mapping.
type HTTPBinding struct {
	Method string         `json:"method"`
	Path   string         `json:"path"`
	Params []ParamBinding `json:"params,omitempty"`
}

// MQBinding describes message broker topic/subject mapping.
type MQBinding struct {
	Topic   string `json:"topic"`
	Subject string `json:"subject,omitempty"`
	ReplyTo string `json:"reply_to,omitempty"`
}

// ToolAnnotations controls Agent Tool Schema / MCP projection behavior.
type ToolAnnotations struct {
	Exposed    *bool  `json:"exposed,omitempty"`
	Hidden     bool   `json:"hidden,omitempty"`
	Name       string `json:"name,omitempty"`
	Title      string `json:"title,omitempty"`
	StreamMode string `json:"stream_mode,omitempty"`
	MaxItems   int    `json:"max_items,omitempty"`
}

// Operation is the Canonical IR descriptor for a single RPC, stream, or event handler.
type Operation struct {
	Service         string          `json:"service"`
	Name            string          `json:"name"`
	Description     string          `json:"description,omitempty"`
	Examples        []string        `json:"examples,omitempty"`
	Pattern         Pattern         `json:"pattern"`
	SideEffect      SideEffect      `json:"side_effect,omitempty"`
	Idempotent      bool            `json:"idempotent,omitempty"`
	SensitiveFields []string        `json:"sensitive_fields,omitempty"`
	HTTP            *HTTPBinding    `json:"http,omitempty"`
	MQ              *MQBinding      `json:"mq,omitempty"`
	Tool            ToolAnnotations `json:"tool,omitempty"`
	InputSchema     json.RawMessage `json:"input_schema,omitempty"`
	OutputSchema    json.RawMessage `json:"output_schema,omitempty"`
}

// FullMethod returns the canonical "Service/Method" key.
func (o *Operation) FullMethod() string {
	if o == nil {
		return ""
	}
	return strings.TrimPrefix(o.Service, "/") + "/" + strings.TrimPrefix(o.Name, "/")
}

// IsToolExposed applies the Argos default MCP/Agent exposure rules:
// Unary defaults to exposed unless Tool.Hidden is true;
// OneWay and Streaming default to hidden unless explicitly opted in.
func (o *Operation) IsToolExposed() bool {
	if o == nil || o.Tool.Hidden {
		return false
	}
	if o.Tool.Exposed != nil {
		return *o.Tool.Exposed
	}
	return o.Pattern == "" || o.Pattern == PatternUnary
}

// IsPotentiallyDestructiveForAgent reports whether an autonomous Agent should treat
// this operation as potentially destructive (requiring explicit approval / destructiveHint=true).
// Explicitly destructive operations always return true; operations with an unspecified
// SideEffect also return true unless explicitly marked Idempotent (or SideEffectReadOnly).
func (o *Operation) IsPotentiallyDestructiveForAgent() bool {
	if o == nil {
		return true
	}
	if o.SideEffect == SideEffectDestructive {
		return true
	}
	if o.SideEffect == "" && !o.Idempotent {
		return true
	}
	return false
}

// Service groups operations under a named service contract.
type Service struct {
	Name        string       `json:"name"`
	Description string       `json:"description,omitempty"`
	Version     string       `json:"version,omitempty"`
	Operations  []*Operation `json:"operations,omitempty"`
}

// Document is the top-level Canonical IR compiled from DSL inputs.
type Document struct {
	Version  string     `json:"version"`
	Services []*Service `json:"services,omitempty"`
}

// OperationSpec binds IR metadata with runtime zero-value factories for typed two-stage decoding.
type OperationSpec struct {
	Operation   *Operation
	NewRequest  func() any
	NewResponse func() any
}

// OperationLookup resolves service/method pairs and HTTP routes at runtime.
type OperationLookup interface {
	LookupOperation(service, method string) (*OperationSpec, bool)
	MatchHTTPRoute(httpMethod, path string) (*OperationSpec, map[string]string, bool)
}

type httpRoute struct {
	method   string
	template string
	segments []string
	spec     *OperationSpec
	literals int
}

// Registry is a concurrency-safe runtime OperationLookup container owned by a Server or App.
type Registry struct {
	mu     sync.RWMutex
	ops    map[string]*OperationSpec
	routes []httpRoute
}

// NewRegistry returns an isolated empty Operation registry.
func NewRegistry() *Registry {
	return &Registry{
		ops: make(map[string]*OperationSpec),
	}
}

// Sentinel errors returned (wrapped) by Registry.Register. core/contract is an L0 leaf
// package restricted to the Go standard library, so callers classify failures with
// errors.Is and map them onto canonical *errors.Error codes at their API boundary.
var (
	// ErrInvalidSpec reports a nil spec/operation or empty service/method names (InvalidArgument).
	ErrInvalidSpec = errors.New("contract: invalid operation spec")
	// ErrDuplicateOperation reports an already registered Service/Method key (AlreadyExists).
	ErrDuplicateOperation = errors.New("contract: operation already registered")
	// ErrDuplicateRoute reports an HTTP method + path template that is already bound to
	// another operation, including templates differing only in parameter names (AlreadyExists).
	ErrDuplicateRoute = errors.New("contract: http route already registered")
)

// Register adds an OperationSpec (and its optional HTTP route) to the registry.
// Failures wrap ErrInvalidSpec, ErrDuplicateOperation, or ErrDuplicateRoute; on error the
// registry is left unchanged.
func (r *Registry) Register(spec *OperationSpec) error {
	if spec == nil || spec.Operation == nil {
		return fmt.Errorf("%w: cannot register nil operation spec", ErrInvalidSpec)
	}
	if spec.Operation.Service == "" || spec.Operation.Name == "" {
		return fmt.Errorf("%w: operation service and name must be non-empty", ErrInvalidSpec)
	}
	key := opKey(spec.Operation.Service, spec.Operation.Name)

	var route *httpRoute
	if spec.Operation.HTTP != nil && spec.Operation.HTTP.Path != "" {
		method := strings.ToUpper(spec.Operation.HTTP.Method)
		if method == "" {
			method = "POST"
		}
		segs := splitPath(spec.Operation.HTTP.Path)
		literals := 0
		for _, s := range segs {
			if !isParamSegment(s) {
				literals++
			}
		}
		route = &httpRoute{
			method:   method,
			template: spec.Operation.HTTP.Path,
			segments: segs,
			spec:     spec,
			literals: literals,
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.ops[key]; exists {
		return fmt.Errorf("%w: %q", ErrDuplicateOperation, key)
	}
	if route != nil {
		shape := routeShape(route.segments)
		for _, existing := range r.routes {
			if existing.method == route.method && routeShape(existing.segments) == shape {
				return fmt.Errorf("%w: %s %s conflicts with %s %s (%s)", ErrDuplicateRoute,
					route.method, route.template, existing.method, existing.template,
					existing.spec.Operation.FullMethod())
			}
		}
	}
	r.ops[key] = spec

	if route != nil {
		r.routes = append(r.routes, *route)
		// Prioritize more literal segments, then longer templates, then stable template order.
		sort.SliceStable(r.routes, func(i, j int) bool {
			if r.routes[i].literals != r.routes[j].literals {
				return r.routes[i].literals > r.routes[j].literals
			}
			if len(r.routes[i].segments) != len(r.routes[j].segments) {
				return len(r.routes[i].segments) > len(r.routes[j].segments)
			}
			return r.routes[i].template < r.routes[j].template
		})
	}
	return nil
}

// routeShape normalizes a path template so templates differing only in parameter names
// (e.g. /orders/{id} vs /orders/{order_id}) compare equal.
func routeShape(segs []string) string {
	var b strings.Builder
	for _, s := range segs {
		b.WriteByte('/')
		if isParamSegment(s) {
			b.WriteString("{}")
		} else {
			b.WriteString(s)
		}
	}
	return b.String()
}

// LookupOperation resolves an OperationSpec by service and method name.
func (r *Registry) LookupOperation(service, method string) (*OperationSpec, bool) {
	if r == nil {
		return nil, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	spec, ok := r.ops[opKey(service, method)]
	return spec, ok
}

// MatchHTTPRoute matches an incoming HTTP method and path against registered HTTP bindings.
func (r *Registry) MatchHTTPRoute(httpMethod, path string) (*OperationSpec, map[string]string, bool) {
	if r == nil {
		return nil, nil, false
	}
	method := strings.ToUpper(httpMethod)
	pathSegs := splitPath(path)

	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, rt := range r.routes {
		if rt.method != method {
			continue
		}
		if params, ok := matchSegments(rt.segments, pathSegs); ok {
			return rt.spec, params, true
		}
	}
	return nil, nil, false
}

// Operations returns a snapshot list of all registered OperationSpecs sorted by full method name.
func (r *Registry) Operations() []*OperationSpec {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*OperationSpec, 0, len(r.ops))
	for _, spec := range r.ops {
		out = append(out, spec)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Operation.FullMethod() < out[j].Operation.FullMethod()
	})
	return out
}

// Document exports a Canonical IR Document snapshot of all registered operations.
func (r *Registry) Document(version string) *Document {
	specs := r.Operations()
	byService := make(map[string]*Service)
	var names []string
	for _, spec := range specs {
		svcName := spec.Operation.Service
		svc, ok := byService[svcName]
		if !ok {
			svc = &Service{Name: svcName}
			byService[svcName] = svc
			names = append(names, svcName)
		}
		svc.Operations = append(svc.Operations, spec.Operation)
	}
	sort.Strings(names)
	doc := &Document{Version: version}
	for _, name := range names {
		doc.Services = append(doc.Services, byService[name])
	}
	return doc
}

func opKey(service, method string) string {
	return strings.TrimPrefix(service, "/") + "/" + strings.TrimPrefix(method, "/")
}

func splitPath(p string) []string {
	trimmed := strings.Trim(p, "/")
	if trimmed == "" {
		return nil
	}
	return strings.Split(trimmed, "/")
}

func isParamSegment(seg string) bool {
	return len(seg) >= 2 && seg[0] == '{' && seg[len(seg)-1] == '}'
}

func matchSegments(tmpl, actual []string) (map[string]string, bool) {
	if len(tmpl) != len(actual) {
		return nil, false
	}
	var params map[string]string
	for i := range tmpl {
		t := tmpl[i]
		a := actual[i]
		if isParamSegment(t) {
			if a == "" {
				return nil, false
			}
			if params == nil {
				params = make(map[string]string)
			}
			params[t[1:len(t)-1]] = a
			continue
		}
		if t != a {
			return nil, false
		}
	}
	return params, true
}
