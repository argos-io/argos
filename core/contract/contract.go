// Package contract defines the Canonical IR types and runtime OperationLookup
// used for two-stage protocol decoding, HTTP parameter binding, and Agent tool projection.
package contract

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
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

// MarshalJSON encodes ParamSource as its canonical lowercase wire name.
func (s ParamSource) MarshalJSON() ([]byte, error) {
	switch s {
	case 0:
		return []byte(`""`), nil
	case ParamPath, ParamQuery, ParamHeader, ParamCookie, ParamBody:
		return json.Marshal(s.String())
	default:
		return nil, fmt.Errorf("contract: invalid ParamSource(%d)", uint8(s))
	}
}

// UnmarshalJSON decodes ParamSource from either a canonical string ("path", "query",
// "header", "cookie", "body") or a legacy uint8 enum code (0..5).
func (s *ParamSource) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*s = 0
		return nil
	}
	if trimmed[0] == '"' {
		var str string
		if err := json.Unmarshal(trimmed, &str); err != nil {
			return err
		}
		switch strings.ToLower(strings.TrimSpace(str)) {
		case "", "unspecified":
			*s = 0
		case "path":
			*s = ParamPath
		case "query":
			*s = ParamQuery
		case "header":
			*s = ParamHeader
		case "cookie":
			*s = ParamCookie
		case "body":
			*s = ParamBody
		default:
			return fmt.Errorf("contract: unknown ParamSource %q", str)
		}
		return nil
	}
	var code uint8
	if err := json.Unmarshal(trimmed, &code); err != nil {
		return fmt.Errorf("contract: invalid ParamSource %s: %w", string(trimmed), err)
	}
	if ParamSource(code) > ParamBody {
		return fmt.Errorf("contract: ParamSource code %d out of range", code)
	}
	*s = ParamSource(code)
	return nil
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
	return opKey(o.Service, o.Name)
}

// Clone returns a deep copy of o.
func (o *Operation) Clone() *Operation {
	if o == nil {
		return nil
	}
	cp := *o
	cp.Examples = slices.Clone(o.Examples)
	cp.SensitiveFields = slices.Clone(o.SensitiveFields)
	if o.HTTP != nil {
		h := *o.HTTP
		h.Params = slices.Clone(o.HTTP.Params)
		cp.HTTP = &h
	}
	if o.MQ != nil {
		m := *o.MQ
		cp.MQ = &m
	}
	if o.Tool.Exposed != nil {
		b := *o.Tool.Exposed
		cp.Tool.Exposed = &b
	}
	cp.InputSchema = slices.Clone(o.InputSchema)
	cp.OutputSchema = slices.Clone(o.OutputSchema)
	return &cp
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
	if o.Pattern == PatternServerStream {
		return o.Tool.StreamMode == "collect_last" || o.Tool.StreamMode == "collect_array"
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

func cloneSpec(spec *OperationSpec) *OperationSpec {
	if spec == nil {
		return nil
	}
	cp := *spec
	cp.Operation = spec.Operation.Clone()
	return &cp
}

type routeNode struct {
	literals   map[string]*routeNode
	paramChild *routeNode
	route      *httpRoute
}

type httpRoute struct {
	method     string
	template   string
	segments   []string
	paramNames []string // indexed by segment position for parameter segments
	spec       *OperationSpec
	literals   int
}

// Registry is a concurrency-safe runtime OperationLookup container owned by a Server or App.
type Registry struct {
	mu     sync.RWMutex
	ops    map[string]*OperationSpec
	routes map[string]*routeNode
	shapes map[string]map[string]*httpRoute // method -> routeShape -> route
}

// NewRegistry returns an isolated empty Operation registry.
func NewRegistry() *Registry {
	return &Registry{
		ops:    make(map[string]*OperationSpec),
		routes: make(map[string]*routeNode),
		shapes: make(map[string]map[string]*httpRoute),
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
	svc := strings.Trim(strings.TrimSpace(spec.Operation.Service), "/")
	name := strings.Trim(strings.TrimSpace(spec.Operation.Name), "/")
	if svc == "" || name == "" || strings.Contains(svc, "/") || strings.Contains(name, "//") ||
		strings.ContainsAny(svc, " \t\r\n") || strings.ContainsAny(name, " \t\r\n") {
		return fmt.Errorf("%w: operation service and name must be valid non-empty identifiers", ErrInvalidSpec)
	}
	key := opKey(svc, name)
	spec = cloneSpec(spec)

	var route *httpRoute
	if spec.Operation.HTTP != nil && spec.Operation.HTTP.Path != "" {
		method := strings.ToUpper(strings.TrimSpace(spec.Operation.HTTP.Method))
		if method == "" {
			method = "POST"
		}
		segs := splitPath(spec.Operation.HTTP.Path)
		literals := 0
		seenParams := make(map[string]struct{})
		paramNames := make([]string, len(segs))
		for i, s := range segs {
			if strings.ContainsAny(s, "{}") {
				if !isParamSegment(s) {
					return fmt.Errorf("%w: malformed route parameter segment %q in %q", ErrInvalidSpec, s, spec.Operation.HTTP.Path)
				}
				paramName := s[1 : len(s)-1]
				if strings.TrimSpace(paramName) == "" || strings.TrimSpace(paramName) != paramName || strings.ContainsAny(paramName, "{}") {
					return fmt.Errorf("%w: invalid route parameter name %q in %q", ErrInvalidSpec, s, spec.Operation.HTTP.Path)
				}
				if _, dup := seenParams[paramName]; dup {
					return fmt.Errorf("%w: duplicate route parameter %q in %q", ErrInvalidSpec, paramName, spec.Operation.HTTP.Path)
				}
				seenParams[paramName] = struct{}{}
				paramNames[i] = paramName
			} else {
				literals++
			}
		}
		route = &httpRoute{
			method:     method,
			template:   spec.Operation.HTTP.Path,
			segments:   segs,
			paramNames: paramNames,
			spec:       spec,
			literals:   literals,
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.ops[key]; exists {
		return fmt.Errorf("%w: %q", ErrDuplicateOperation, key)
	}
	var shape string
	if route != nil {
		shape = routeShape(route.segments)
		if existing, exists := r.shapes[route.method][shape]; exists {
			return fmt.Errorf("%w: %s %s conflicts with %s %s (%s)", ErrDuplicateRoute,
				route.method, route.template, existing.method, existing.template,
				existing.spec.Operation.FullMethod())
		}
	}
	r.ops[key] = spec

	if route != nil {
		if r.shapes[route.method] == nil {
			r.shapes[route.method] = make(map[string]*httpRoute)
		}
		r.shapes[route.method][shape] = route

		root := r.routes[route.method]
		if root == nil {
			root = &routeNode{}
			r.routes[route.method] = root
		}
		cur := root
		for _, s := range route.segments {
			if isParamSegment(s) {
				if cur.paramChild == nil {
					cur.paramChild = &routeNode{}
				}
				cur = cur.paramChild
			} else {
				if cur.literals == nil {
					cur.literals = make(map[string]*routeNode)
				}
				next := cur.literals[s]
				if next == nil {
					next = &routeNode{}
					cur.literals[s] = next
				}
				cur = next
			}
		}
		cur.route = route
	}
	return nil
}

// Unregister removes the OperationSpec and any associated HTTP route for service/method.
// It returns true if an operation was found and removed.
func (r *Registry) Unregister(service, method string) bool {
	if r == nil {
		return false
	}
	svc := strings.Trim(strings.TrimSpace(service), "/")
	name := strings.Trim(strings.TrimSpace(method), "/")
	if svc == "" || name == "" {
		return false
	}
	key := opKey(svc, name)

	r.mu.Lock()
	defer r.mu.Unlock()
	spec, ok := r.ops[key]
	if !ok {
		return false
	}
	delete(r.ops, key)

	if spec.Operation != nil && spec.Operation.HTTP != nil && spec.Operation.HTTP.Path != "" {
		httpMethod := strings.ToUpper(strings.TrimSpace(spec.Operation.HTTP.Method))
		if httpMethod == "" {
			httpMethod = "POST"
		}
		segs := splitPath(spec.Operation.HTTP.Path)
		shape := routeShape(segs)
		if methodShapes := r.shapes[httpMethod]; methodShapes != nil {
			delete(methodShapes, shape)
			if len(methodShapes) == 0 {
				delete(r.shapes, httpMethod)
			}
		}
		if root := r.routes[httpMethod]; root != nil {
			if pruneTrie(root, segs) {
				delete(r.routes, httpMethod)
			}
		}
	}
	return true
}

func pruneTrie(node *routeNode, segs []string) bool {
	if len(segs) == 0 {
		node.route = nil
	} else {
		s := segs[0]
		if isParamSegment(s) {
			if node.paramChild != nil && pruneTrie(node.paramChild, segs[1:]) {
				node.paramChild = nil
			}
		} else if child := node.literals[s]; child != nil {
			if pruneTrie(child, segs[1:]) {
				delete(node.literals, s)
				if len(node.literals) == 0 {
					node.literals = nil
				}
			}
		}
	}
	return node.route == nil && len(node.literals) == 0 && node.paramChild == nil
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
	spec, ok := r.ops[opKey(service, method)]
	r.mu.RUnlock()
	return cloneSpec(spec), ok
}

// MatchHTTPRoute matches an incoming HTTP method and path against registered HTTP bindings.
// At each segment position, exact literal matches take precedence over {param} matches
// regardless of parameter names or registration order.
func (r *Registry) MatchHTTPRoute(httpMethod, path string) (*OperationSpec, map[string]string, bool) {
	if r == nil {
		return nil, nil, false
	}
	method := strings.ToUpper(strings.TrimSpace(httpMethod))
	trimmed := strings.Trim(path, "/")

	r.mu.RLock()
	root := r.routes[method]
	var rt *httpRoute
	if root != nil {
		if trimmed == "" {
			rt = root.route
		} else {
			rt = matchTrie(root, trimmed)
		}
	}
	r.mu.RUnlock()
	if rt == nil {
		return nil, nil, false
	}
	var params map[string]string
	if trimmed != "" && len(rt.paramNames) > 0 {
		pos := 0
		for _, pName := range rt.paramNames {
			slash := strings.IndexByte(trimmed[pos:], '/')
			var seg string
			if slash < 0 {
				seg = trimmed[pos:]
				pos = len(trimmed)
			} else {
				seg = trimmed[pos : pos+slash]
				pos += slash + 1
			}
			if pName != "" {
				if params == nil {
					params = make(map[string]string)
				}
				params[pName] = seg
			}
		}
	}
	return cloneSpec(rt.spec), params, true
}

func matchTrie(node *routeNode, rem string) *httpRoute {
	slash := strings.IndexByte(rem, '/')
	var seg, rest string
	last := slash < 0
	if last {
		seg = rem
	} else {
		seg = rem[:slash]
		rest = rem[slash+1:]
	}
	if node.literals != nil {
		if child := node.literals[seg]; child != nil {
			var found *httpRoute
			if last {
				found = child.route
			} else {
				found = matchTrie(child, rest)
			}
			if found != nil {
				return found
			}
		}
	}
	if seg != "" && node.paramChild != nil {
		if last {
			return node.paramChild.route
		}
		return matchTrie(node.paramChild, rest)
	}
	return nil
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
		out = append(out, cloneSpec(spec))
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
		svcName := strings.Trim(strings.TrimSpace(spec.Operation.Service), "/")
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
	return strings.Trim(strings.TrimSpace(service), "/") + "/" + strings.Trim(strings.TrimSpace(method), "/")
}

func splitPath(p string) []string {
	trimmed := strings.Trim(p, "/")
	if trimmed == "" {
		return nil
	}
	return strings.Split(trimmed, "/")
}

func isParamSegment(seg string) bool {
	return len(seg) >= 3 && seg[0] == '{' && seg[len(seg)-1] == '}'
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
			continue
		}
		if t != a {
			return nil, false
		}
	}
	// Allocate parameters only once the whole template has matched.
	for i, t := range tmpl {
		if isParamSegment(t) {
			if params == nil {
				params = make(map[string]string)
			}
			params[t[1:len(t)-1]] = actual[i]
		}
	}
	return params, true
}
