// Package mcp implements Argos Stack 3: Model Context Protocol (JSON-RPC 2.0)
// over Stdio (NDJSON + Handshaker + Bidirectional Peer) and Streamable HTTP (/mcp),
// dynamically projecting Canonical IR Unary tools via Operation.IsToolExposed().
package mcp

import (
	"bytes"
	"container/list"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/peer"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	jsoncodec "github.com/argos-io/argos/plugin/codec/json"
	"github.com/argos-io/argos/plugin/framer/ndjson"
	"github.com/argos-io/argos/plugin/framer/sse"
	"github.com/argos-io/argos/plugin/framer/wholebody"
)

const (
	MCPProtocolVersion = MCPProtocolVersion20251125
	InternalService    = "_mcp"
	HeaderJSONRPCID    = "x-mcp-id"
	HeaderMCPSessionID = "mcp-session-id"
	HeaderMCPKind      = "x-mcp-kind" // "system", "tool_call", "raw_rpc", "rpc_error"
	// HeaderMCPRPCCode carries an explicit JSON-RPC error code chosen while
	// decoding a request (parse error, invalid request, invalid params, ...).
	HeaderMCPRPCCode = "x-mcp-rpc-code"

	// DefaultSessionIdleTTL is the default idle expiration for Streamable HTTP MCP sessions.
	DefaultSessionIdleTTL = 30 * time.Minute
	// DefaultMaxSessions caps concurrent Streamable HTTP MCP sessions (new initialize
	// calls past capacity after purging expired sessions fail with HTTP 503).
	DefaultMaxSessions = 10_000
)

// Standard JSON-RPC 2.0 error codes.
const (
	rpcParseError     = -32700
	rpcInvalidRequest = -32600
	rpcMethodNotFound = -32601
	rpcInvalidParams  = -32602
	rpcInternalError  = -32603
)

const kindRPCError = "rpc_error"

// notificationCorrelationID marks a decoded JSON-RPC notification. It is not
// valid JSON text, so it can never collide with a raw JSON-RPC id (which is
// always a quoted string or a number literal).
const notificationCorrelationID = "mcp:notification"

// detailRPCCode tags decode errors with their JSON-RPC error code so the code
// survives even when the response envelope is rebuilt by core.
const detailRPCCode = "argos.mcp/jsonrpc-code"

// detailHTTPStatus tags transport-level MCP errors (400/403/404/405/503) so the
// HTTP status survives core's error sanitization.
const detailHTTPStatus = "argos.mcp/http-status"

type jsonRPCMessage struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *jsonRPCError   `json:"error,omitempty"`
}

type jsonRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

// ToolDefinition matches MCP tools/list item schema.
type ToolDefinition struct {
	Name         string          `json:"name"`
	Title        string          `json:"title,omitempty"`
	Description  string          `json:"description,omitempty"`
	InputSchema  json.RawMessage `json:"inputSchema"`
	OutputSchema json.RawMessage `json:"outputSchema,omitempty"`
	Annotations  ToolHints       `json:"annotations"`
}

type ToolHints struct {
	ReadOnlyHint    bool `json:"readOnlyHint"`
	DestructiveHint bool `json:"destructiveHint"`
	IdempotentHint  bool `json:"idempotentHint"`
}

type Mode uint8

const (
	ModeStdio Mode = iota + 1
	ModeStreamableHTTP
)

// Option configures an MCP Protocol.
type Option func(*Protocol)

// WithServerInfo sets the MCP server name and version announced in initialize.
func WithServerInfo(name, version string) Option {
	return func(p *Protocol) {
		p.serverName = name
		p.serverVersion = version
	}
}

// WithToolLookup provides contract.OperationLookup for dynamic tools/list & tools/call resolution.
func WithToolLookup(contracts *contract.Registry) Option {
	return func(p *Protocol) { p.contracts = contracts }
}

// WithRegistry sets a custom codec.Registry (using reg.DefaultSerializer when available for typed tool payloads).
func WithRegistry(reg *codec.Registry) Option {
	return func(p *Protocol) {
		if reg != nil {
			p.reg = reg
		}
	}
}

// WithSessionIdleTTL configures how long an idle Streamable HTTP MCP session remains valid
// (default DefaultSessionIdleTTL = 30m).
func WithSessionIdleTTL(d time.Duration) Option {
	return func(p *Protocol) {
		if d > 0 {
			p.sessionIdleTTL = d
		}
	}
}

// WithMaxSessions sets the maximum number of active Streamable HTTP MCP sessions
// (default DefaultMaxSessions = 10000). When full after purging expired sessions,
// new initialize requests are rejected with HTTP 503 (CodeResourceExhausted) so
// active sessions are protected from flood eviction.
func WithMaxSessions(n int) Option {
	return func(p *Protocol) {
		if n > 0 {
			p.maxSessions = n
		}
	}
}

// WithAllowedOrigins configures an explicit Origin allow-list for Streamable HTTP
// requests (pass "*" to permit any Origin). When unset, requests targeting a loopback
// listener or Host reject non-local Origin headers with HTTP 403 (DNS-rebinding protection).
func WithAllowedOrigins(origins ...string) Option {
	return func(p *Protocol) {
		p.allowedOrigins = make([]string, 0, len(origins))
		for _, o := range origins {
			if norm := normalizeOrigin(o); norm != "" {
				p.allowedOrigins = append(p.allowedOrigins, norm)
			}
		}
	}
}

// WithRequireSession, when true, rejects non-initialize Streamable HTTP requests that
// omit the Mcp-Session-Id header with HTTP 400. Even when false (default), any supplied
// Mcp-Session-Id is validated and unknown/expired ids return HTTP 404.
func WithRequireSession(require bool) Option {
	return func(p *Protocol) { p.requireSession = require }
}

const (
	defaultSessionNotifyBuffer = 64
	maxSubscribersPerSession   = 8
	maxBacklogBytes            = 1 << 20
	streamNotificationsMethod  = "notifications/stream"
	kindSSEOpen                = "sse_open"
	headerMCPCollectID         = "x-mcp-collect-id"
	defaultToolStreamMaxItems  = 1024
	maxPendingMethods          = 4096
)

type sessionSubscriber struct {
	ch chan json.RawMessage
}

type sessionEntry struct {
	id              string
	lastAccess      time.Time
	lruElem         *list.Element
	closed          chan struct{}
	isShut          bool
	subs            map[*sessionSubscriber]struct{}
	backlog         []json.RawMessage
	backlogBytes    int
	protocolVersion string
	clientInfo      ClientInfo
	clientCaps      ClientCapabilities
	correlator      *protocol.Correlator[string]
}

func (e *sessionEntry) closeLocked() {
	if !e.isShut {
		e.isShut = true
		close(e.closed)
		clear(e.subs)
		e.backlog = nil
		e.backlogBytes = 0
		if e.correlator != nil {
			e.correlator.Close(errors.New(errors.CodeUnavailable, "MCP session closed or expired").WithDomain(errors.DomainProtocol))
		}
	}
}

type sessionStore struct {
	mu      sync.Mutex
	idleTTL time.Duration
	maxCap  int
	items   map[string]*sessionEntry
	lru     *list.List
}

func newSessionStore(idleTTL time.Duration, maxCap int) *sessionStore {
	return &sessionStore{
		idleTTL: idleTTL,
		maxCap:  maxCap,
		items:   make(map[string]*sessionEntry),
		lru:     list.New(),
	}
}

func (s *sessionStore) purgeExpiredLocked(now time.Time) {
	for el := s.lru.Back(); el != nil; {
		prev := el.Prev()
		e := el.Value.(*sessionEntry)
		if now.Sub(e.lastAccess) < s.idleTTL {
			break
		}
		e.closeLocked()
		s.lru.Remove(el)
		delete(s.items, e.id)
		el = prev
	}
}

func (s *sessionStore) create(now time.Time) (string, error) {
	return s.createWithInit(now, MCPProtocolVersion, ClientInfo{}, ClientCapabilities{})
}

func (s *sessionStore) createWithInit(now time.Time, protocolVersion string, clientInfo ClientInfo, clientCaps ClientCapabilities) (string, error) {
	sid, err := newSessionID()
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.purgeExpiredLocked(now)
	if len(s.items) >= s.maxCap {
		return "", errors.Newf(errors.CodeResourceExhausted,
			"MCP session limit (%d) reached", s.maxCap).
			WithDomain(errors.DomainProtocol).
			WithRetryable(true).
			WithRemediation("Terminate unused sessions via DELETE /mcp or wait for idle sessions to expire.").
			WithDetails(errors.Detail{Type: detailHTTPStatus, Value: []byte(strconv.Itoa(http.StatusServiceUnavailable))})
	}
	e := &sessionEntry{
		id:              sid,
		lastAccess:      now,
		closed:          make(chan struct{}),
		subs:            make(map[*sessionSubscriber]struct{}),
		protocolVersion: protocolVersion,
		clientInfo:      clientInfo,
		clientCaps:      cloneClientCapabilities(clientCaps),
		correlator:      protocol.NewCorrelator[string](),
	}
	e.lruElem = s.lru.PushFront(e)
	s.items[sid] = e
	return sid, nil
}

func (s *sessionStore) info(sid string, now time.Time) (SessionInfo, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.items[sid]
	if !ok || e.isShut {
		return SessionInfo{}, false
	}
	if now.Sub(e.lastAccess) >= s.idleTTL {
		e.closeLocked()
		s.lru.Remove(e.lruElem)
		delete(s.items, sid)
		return SessionInfo{}, false
	}
	return SessionInfo{
		ID:              e.id,
		ProtocolVersion: e.protocolVersion,
		ClientInfo:      e.clientInfo,
		Capabilities:    cloneClientCapabilities(e.clientCaps),
		Mode:            ModeStreamableHTTP,
	}, true
}

func (s *sessionStore) correlatorOf(sid string, now time.Time) (*protocol.Correlator[string], bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.items[sid]
	if !ok || e.isShut {
		return nil, false
	}
	if now.Sub(e.lastAccess) >= s.idleTTL {
		e.closeLocked()
		s.lru.Remove(e.lruElem)
		delete(s.items, sid)
		return nil, false
	}
	return e.correlator, true
}

func (s *sessionStore) resolveResponse(sid, normID string, pkt *transport.Packet) bool {
	if sid == "" || normID == "" {
		return false
	}
	s.mu.Lock()
	e := s.items[sid]
	var corr *protocol.Correlator[string]
	if e != nil && !e.isShut {
		corr = e.correlator
	}
	s.mu.Unlock()
	if corr == nil {
		return false
	}
	return corr.Resolve(normID, pkt)
}

func (s *sessionStore) pushRequestToSingleSubscriber(sid string, raw json.RawMessage, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.items[sid]
	if !ok || e.isShut {
		return errors.New(errors.CodeNotFound, "MCP session not found or expired").
			WithDomain(errors.DomainProtocol).
			WithRemediation("Initialize a new MCP session before retrying.")
	}
	if now.Sub(e.lastAccess) >= s.idleTTL {
		e.closeLocked()
		s.lru.Remove(e.lruElem)
		delete(s.items, sid)
		return errors.New(errors.CodeNotFound, "MCP session not found or expired").
			WithDomain(errors.DomainProtocol).
			WithRemediation("Initialize a new MCP session before retrying.")
	}
	if len(e.subs) == 0 {
		return errors.New(errors.CodeFailedPrecondition, "no active SSE stream for MCP session").
			WithDomain(errors.DomainProtocol).
			WithRemediation("Include Accept: text/event-stream on POST /mcp or open a GET /mcp SSE stream first.")
	}
	for sub := range e.subs {
		select {
		case sub.ch <- raw:
			return nil
		default:
		}
	}
	return errors.New(errors.CodeResourceExhausted, "MCP session SSE notification buffer is full").
		WithDomain(errors.DomainProtocol).
		WithRetryable(true)
}

func (s *sessionStore) validateAndTouch(sid string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.items[sid]
	if !ok {
		return false
	}
	if now.Sub(e.lastAccess) >= s.idleTTL {
		e.closeLocked()
		s.lru.Remove(e.lruElem)
		delete(s.items, sid)
		return false
	}
	e.lastAccess = now
	s.lru.MoveToFront(e.lruElem)
	return true
}

func (s *sessionStore) delete(sid string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.items[sid]
	if !ok {
		return false
	}
	alive := now.Sub(e.lastAccess) < s.idleTTL
	e.closeLocked()
	s.lru.Remove(e.lruElem)
	delete(s.items, sid)
	return alive
}

func (s *sessionStore) subscribe(sid string, now time.Time) (*sessionSubscriber, <-chan struct{}, func(), error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.items[sid]
	if !ok || e.isShut {
		return nil, nil, nil, errors.New(errors.CodeNotFound, "MCP session not found or expired").
			WithDomain(errors.DomainProtocol).
			WithRemediation("Initialize a new MCP session before retrying.").
			WithDetails(errors.Detail{Type: detailHTTPStatus, Value: []byte(strconv.Itoa(http.StatusNotFound))})
	}
	if now.Sub(e.lastAccess) >= s.idleTTL {
		e.closeLocked()
		s.lru.Remove(e.lruElem)
		delete(s.items, sid)
		return nil, nil, nil, errors.New(errors.CodeNotFound, "MCP session not found or expired").
			WithDomain(errors.DomainProtocol).
			WithRemediation("Initialize a new MCP session before retrying.").
			WithDetails(errors.Detail{Type: detailHTTPStatus, Value: []byte(strconv.Itoa(http.StatusNotFound))})
	}
	e.lastAccess = now
	s.lru.MoveToFront(e.lruElem)

	if len(e.subs) >= maxSubscribersPerSession {
		return nil, nil, nil, errors.Newf(errors.CodeResourceExhausted,
			"MCP session SSE subscriber limit (%d) reached", maxSubscribersPerSession).
			WithDomain(errors.DomainProtocol).
			WithRetryable(true).
			WithRemediation("Close an existing GET /mcp stream for this session before opening another.").
			WithDetails(errors.Detail{Type: detailHTTPStatus, Value: []byte(strconv.Itoa(http.StatusTooManyRequests))})
	}

	sub := &sessionSubscriber{
		ch: make(chan json.RawMessage, defaultSessionNotifyBuffer),
	}
	for _, msg := range e.backlog {
		sub.ch <- msg
	}
	e.backlog = nil
	e.backlogBytes = 0
	e.subs[sub] = struct{}{}

	unsub := func() {
		s.mu.Lock()
		if cur, exists := s.items[sid]; exists {
			delete(cur.subs, sub)
		}
		s.mu.Unlock()
	}
	return sub, e.closed, unsub, nil
}

func (s *sessionStore) remainingTTL(sid string, now time.Time) (time.Duration, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.items[sid]
	if !ok || e.isShut {
		return 0, false
	}
	rem := s.idleTTL - now.Sub(e.lastAccess)
	if rem <= 0 {
		e.closeLocked()
		s.lru.Remove(e.lruElem)
		delete(s.items, sid)
		return 0, false
	}
	return rem, true
}

func (s *sessionStore) pushSession(sid string, raw json.RawMessage, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.items[sid]
	if !ok || e.isShut {
		return errors.New(errors.CodeNotFound, "MCP session not found or expired").
			WithDomain(errors.DomainProtocol).
			WithRemediation("Initialize a new MCP session before pushing notifications.")
	}
	if now.Sub(e.lastAccess) >= s.idleTTL {
		e.closeLocked()
		s.lru.Remove(e.lruElem)
		delete(s.items, sid)
		return errors.New(errors.CodeNotFound, "MCP session not found or expired").
			WithDomain(errors.DomainProtocol).
			WithRemediation("Initialize a new MCP session before pushing notifications.")
	}

	if len(e.subs) == 0 {
		if len(e.backlog) >= defaultSessionNotifyBuffer || len(raw) > maxBacklogBytes-e.backlogBytes {
			return errors.New(errors.CodeResourceExhausted, "MCP session SSE notification buffer is full").
				WithDomain(errors.DomainProtocol).
				WithRetryable(true)
		}
		e.backlog = append(e.backlog, raw)
		e.backlogBytes += len(raw)
		return nil
	}
	var full bool
	for sub := range e.subs {
		select {
		case sub.ch <- raw:
		default:
			full = true
		}
	}
	if full {
		return errors.New(errors.CodeResourceExhausted, "MCP session SSE notification buffer is full").
			WithDomain(errors.DomainProtocol).
			WithRetryable(true)
	}
	return nil
}

func (s *sessionStore) broadcast(raw json.RawMessage, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.purgeExpiredLocked(now)
	var full bool
	for _, e := range s.items {
		if e.isShut {
			continue
		}
		if len(e.subs) == 0 {
			if len(e.backlog) < defaultSessionNotifyBuffer && len(raw) <= maxBacklogBytes-e.backlogBytes {
				e.backlog = append(e.backlog, raw)
				e.backlogBytes += len(raw)
			}
			continue
		}
		for sub := range e.subs {
			select {
			case sub.ch <- raw:
			default:
				full = true
			}
		}
	}
	if full {
		return errors.New(errors.CodeResourceExhausted, "MCP session SSE notification buffer is full").
			WithDomain(errors.DomainProtocol).
			WithRetryable(true)
	}
	return nil
}

type pendingMethodEntry struct {
	id     string
	method string
}

type pendingMethodStore struct {
	mu    sync.Mutex
	items map[string]*list.Element
	order *list.List
}

func newPendingMethodStore() *pendingMethodStore {
	return &pendingMethodStore{
		items: make(map[string]*list.Element),
		order: list.New(),
	}
}

func (s *pendingMethodStore) record(id, method string) {
	if s == nil || id == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if el, ok := s.items[id]; ok {
		el.Value = pendingMethodEntry{id: id, method: method}
		s.order.MoveToBack(el)
		return
	}
	if s.order.Len() >= maxPendingMethods {
		if front := s.order.Front(); front != nil {
			s.order.Remove(front)
			delete(s.items, front.Value.(pendingMethodEntry).id)
		}
	}
	el := s.order.PushBack(pendingMethodEntry{id: id, method: method})
	s.items[id] = el
}

func (s *pendingMethodStore) pop(id string) (string, bool) {
	if s == nil || id == "" {
		return "", false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	el, ok := s.items[id]
	if !ok {
		return "", false
	}
	delete(s.items, id)
	s.order.Remove(el)
	return el.Value.(pendingMethodEntry).method, true
}

type streamCollector struct {
	mu          sync.Mutex
	mode        string
	maxItems    int
	maxBytes    int
	rawID       json.RawMessage
	sessionID   string
	count       int
	totalBytes  int
	hasLast     bool
	last        json.RawMessage
	items       []json.RawMessage
	overflowErr *errors.Error
}

func isCollectStreamMode(mode string) bool {
	return mode == "collect_last" || mode == "collect_array"
}

// Protocol implements protocol.Protocol for MCP over Stdio or Streamable HTTP.
type Protocol struct {
	mode                 Mode
	serverName           string
	serverVersion        string
	clientInfo           ClientInfo
	clientCapabilities   map[string]any
	toolsListChanged     bool
	maxPendingServerReqs int
	contracts            *contract.Registry
	reg                  *codec.Registry
	sessionIdleTTL       time.Duration
	maxSessions          int
	allowedOrigins       []string
	requireSession       bool
	sessions             *sessionStore
	pending              *pendingMethodStore
	collectorsMu         sync.Mutex
	collectors           map[string]*streamCollector
	httpCallsMu          sync.Mutex
	httpCalls            map[string]*httpCallChannel
	stdioMu              sync.Mutex
	stdioSessions        map[string]*stdioSession
	inFlightMu           sync.Mutex
	inFlight             map[inFlightKey]*inFlightEntry
	// nextReqID generates per-call default JSON-RPC request ids.
	nextReqID atomic.Uint64
}

func (p *Protocol) putCollector(id string, col *streamCollector) {
	if p == nil || id == "" || col == nil {
		return
	}
	p.collectorsMu.Lock()
	if p.collectors == nil {
		p.collectors = make(map[string]*streamCollector)
	}
	p.collectors[id] = col
	p.collectorsMu.Unlock()
}

func (p *Protocol) getCollector(id string) *streamCollector {
	if p == nil || id == "" {
		return nil
	}
	p.collectorsMu.Lock()
	col := p.collectors[id]
	p.collectorsMu.Unlock()
	return col
}

func (p *Protocol) takeCollector(id string) *streamCollector {
	if p == nil || id == "" {
		return nil
	}
	p.collectorsMu.Lock()
	col := p.collectors[id]
	delete(p.collectors, id)
	p.collectorsMu.Unlock()
	return col
}

func (p *Protocol) recordPendingMethod(id, method string) {
	if p == nil || p.pending == nil {
		return
	}
	p.pending.record(id, method)
}

func (p *Protocol) popPendingMethod(id string) (string, bool) {
	if p == nil || p.pending == nil {
		return "", false
	}
	return p.pending.pop(id)
}

// NewStdioProtocol constructs an MCP Protocol over Stdio NDJSON with stateful Handshaker.
func NewStdioProtocol(opts ...Option) *Protocol {
	return newProtocol(ModeStdio, opts...)
}

// NewStreamableHTTPProtocol constructs an MCP Protocol matching "/mcp" over HTTP.
func NewStreamableHTTPProtocol(opts ...Option) *Protocol {
	return newProtocol(ModeStreamableHTTP, opts...)
}

func newProtocol(mode Mode, opts ...Option) *Protocol {
	reg := codec.NewRegistry()
	js := jsoncodec.Serializer{}
	reg.DefaultSerializer = js
	reg.RegisterSerializer(js)

	p := &Protocol{
		mode:                 mode,
		serverName:           "argos-mcp",
		serverVersion:        "0.1.0",
		clientInfo:           ClientInfo{Name: "argos-mcp-client", Version: "0.1.0"},
		clientCapabilities:   map[string]any{"sampling": map[string]any{}},
		maxPendingServerReqs: DefaultMaxPendingServerRequests,
		reg:                  reg,
		sessionIdleTTL:       DefaultSessionIdleTTL,
		maxSessions:          DefaultMaxSessions,
		pending:              newPendingMethodStore(),
		collectors:           make(map[string]*streamCollector),
		httpCalls:            make(map[string]*httpCallChannel),
		stdioSessions:        make(map[string]*stdioSession),
		inFlight:             make(map[inFlightKey]*inFlightEntry),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	p.sessions = newSessionStore(p.sessionIdleTTL, p.maxSessions)
	return p
}

func (p *Protocol) Name() string {
	if p.mode == ModeStreamableHTTP {
		return "mcp-http"
	}
	return "mcp-stdio"
}

func (p *Protocol) Match(head transport.StreamHead) bool {
	if p.mode == ModeStreamableHTTP {
		return head.Method != "" && strings.TrimSuffix(head.Path, "/") == "/mcp"
	}
	if head.Scheme == "stdio" {
		return true
	}
	return len(head.PeekedBytes) > 0 && head.PeekedBytes[0] == '{'
}

var _ protocol.HeadFramerProvider = (*Protocol)(nil)

func (p *Protocol) NewFramer() transport.Framer {
	if p.mode == ModeStreamableHTTP {
		return &httpMCPFramer{wb: wholebody.New()}
	}
	return ndjson.Framer{}
}

// NewFramerForHead selects SSE framing for Streamable HTTP GET /mcp notification streams.
func (p *Protocol) NewFramerForHead(head transport.StreamHead) transport.Framer {
	if p.mode == ModeStreamableHTTP && strings.EqualFold(head.Method, http.MethodGet) {
		return &mcpSSEFramer{wb: wholebody.New()}
	}
	return p.NewFramer()
}

func (p *Protocol) Codec() codec.EnvelopeCodec     { return &mcpCodec{proto: p} }
func (p *Protocol) CodecRegistry() *codec.Registry { return p.reg }
func (p *Protocol) ControlHandler() protocol.ControlHandler {
	if p.mode == ModeStdio {
		return &stdioControlHandler{proto: p}
	}
	return nil
}

func (p *Protocol) Handshaker() protocol.Handshaker {
	if p.mode == ModeStdio {
		return &stdioHandshaker{proto: p}
	}
	return nil
}

func (p *Protocol) encodeNotification(method string, params any) (json.RawMessage, error) {
	method = strings.TrimSpace(method)
	if method == "" {
		return nil, errors.New(errors.CodeInvalidArgument, "MCP notification method must not be empty").
			WithDomain(errors.DomainProtocol)
	}
	ser := codec.Serializer(jsoncodec.Serializer{})
	if p != nil && p.reg != nil && p.reg.DefaultSerializer != nil {
		ser = p.reg.DefaultSerializer
	}
	var paramBytes json.RawMessage
	if params != nil {
		if raw, ok := params.(json.RawMessage); ok {
			if len(bytes.TrimSpace(raw)) > 0 {
				if !json.Valid(raw) {
					return nil, errors.New(errors.CodeInvalidArgument, "invalid raw JSON notification params").
						WithDomain(errors.DomainProtocol)
				}
				paramBytes = bytes.Clone(raw)
			}
		} else {
			b, err := ser.Marshal(params)
			if err != nil {
				return nil, err
			}
			if json.Valid(b) {
				paramBytes = b
			} else {
				jb, err := json.Marshal(b)
				if err != nil {
					return nil, marshalErr(err)
				}
				paramBytes = jb
			}
		}
	}
	b, err := json.Marshal(jsonRPCMessage{
		JSONRPC: "2.0",
		Method:  method,
		Params:  paramBytes,
	})
	if err != nil {
		return nil, marshalErr(err)
	}
	return json.RawMessage(b), nil
}

// NotifySession pushes a JSON-RPC 2.0 server notification to all active GET /mcp
// SSE listeners bound to sessionID (or buffers up to queue capacity if no SSE
// listener has attached yet). Server-side notifications do not refresh the
// session's idle TTL.
func (p *Protocol) NotifySession(ctx context.Context, sessionID string, method string, params any) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return errors.From(err)
		}
	}
	raw, err := p.encodeNotification(method, params)
	if err != nil {
		return err
	}
	sid := strings.TrimSpace(sessionID)
	if p.mode == ModeStdio {
		p.stdioMu.Lock()
		ss := p.stdioSessions[sid]
		p.stdioMu.Unlock()
		if ss == nil || ss.ps == nil {
			return errors.New(errors.CodeNotFound, "MCP stdio session not found or closed").
				WithDomain(errors.DomainProtocol)
		}
		writeCtx := ctx
		if writeCtx == nil {
			writeCtx = context.Background()
		}
		return ss.ps.WritePacket(writeCtx, &transport.Packet{Payload: raw})
	}
	if p == nil || p.sessions == nil {
		return errors.New(errors.CodeFailedPrecondition, "MCP protocol sessions not initialized").
			WithDomain(errors.DomainProtocol)
	}
	return p.sessions.pushSession(sid, raw, time.Now())
}

// BroadcastNotification pushes a JSON-RPC 2.0 server notification to all active
// non-expired Streamable HTTP or Stdio sessions.
func (p *Protocol) BroadcastNotification(ctx context.Context, method string, params any) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return errors.From(err)
		}
	}
	raw, err := p.encodeNotification(method, params)
	if err != nil {
		return err
	}
	if p.mode == ModeStdio {
		p.stdioMu.Lock()
		sessions := make([]*stdioSession, 0, len(p.stdioSessions))
		for _, ss := range p.stdioSessions {
			sessions = append(sessions, ss)
		}
		p.stdioMu.Unlock()
		writeCtx := ctx
		if writeCtx == nil {
			writeCtx = context.Background()
		}
		var firstErr error
		for _, ss := range sessions {
			if ss.ps == nil {
				continue
			}
			if wErr := ss.ps.WritePacket(writeCtx, &transport.Packet{Payload: raw}); wErr != nil && firstErr == nil {
				firstErr = wErr
			}
		}
		return firstErr
	}
	if p == nil || p.sessions == nil {
		return errors.New(errors.CodeFailedPrecondition, "MCP protocol sessions not initialized").
			WithDomain(errors.DomainProtocol)
	}
	return p.sessions.broadcast(raw, time.Now())
}

func ensureMCPProtocol(ctx context.Context) error {
	if ci, ok := pipeline.CallInfoFromContext(ctx); ok && ci.Protocol != "" && ci.Protocol != "mcp-http" && ci.Protocol != "mcp-stdio" {
		return errors.Newf(errors.CodePermissionDenied, "MCP internal operation is not allowed on protocol %q", ci.Protocol).
			WithDomain(errors.DomainProtocol)
	}
	return nil
}

func unwrapInnerStream(s pipeline.Stream) pipeline.Stream {
	for s != nil {
		u, ok := s.(interface{ Unwrap() pipeline.Stream })
		if !ok {
			return s
		}
		next := u.Unwrap()
		if next == nil {
			return s
		}
		s = next
	}
	return s
}

func notificationsStreamSpec() *contract.OperationSpec {
	falseVal := false
	return &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: InternalService,
			Name:    streamNotificationsMethod,
			Pattern: contract.PatternServerStream,
			Tool:    contract.ToolAnnotations{Exposed: &falseVal, Hidden: true},
		},
	}
}

// BindServer attaches MCP system handlers (initialize, notifications/initialized,
// tools/list, ping, session/delete, notifications/stream) and shares srv.Contracts()
// so tools/list dynamically projects all exposed tools.
func (p *Protocol) BindServer(srv *server.Server) {
	if srv == nil {
		return
	}
	p.contracts = srv.Contracts()

	_ = srv.RegisterUnary(&contract.OperationSpec{
		Operation: &contract.Operation{Service: InternalService, Name: "initialize", Pattern: contract.PatternUnary, Tool: contract.ToolAnnotations{Hidden: true}},
	}, func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		if err := ensureMCPProtocol(ctx); err != nil {
			return nil, err
		}
		negotiated := MCPProtocolVersion
		var clientInfo ClientInfo
		var clientCaps ClientCapabilities
		if req != nil {
			reqVer, ci, cc := parseInitParams(req.Body)
			if reqVer == "" && len(req.Raw) > 0 {
				reqVer, ci, cc = parseInitParams(req.Raw)
			}
			negotiated = negotiateProtocolVersion(reqVer)
			clientInfo = ci
			clientCaps = cc
		}
		var sid string
		if p.mode == ModeStreamableHTTP {
			var err error
			sid, err = p.sessions.createWithInit(time.Now(), negotiated, clientInfo, clientCaps)
			if err != nil {
				return nil, err
			}
		} else if p.mode == ModeStdio {
			if ci, ok := pipeline.CallInfoFromContext(ctx); ok && ci.Session != nil {
				return nil, errors.New(errors.CodeFailedPrecondition, "MCP session is already initialized").
					WithDomain(errors.DomainProtocol).
					WithDetails(errors.Detail{Type: detailRPCCode, Value: []byte(strconv.Itoa(rpcInvalidRequest))})
			}
		}

		toolsCap := map[string]any{}
		if p.toolsListChanged {
			toolsCap["listChanged"] = true
		}

		meta := message.EnsureMetadata(nil)
		if sid != "" {
			meta.Set(HeaderMCPSessionID, sid)
		}
		meta.Set(HeaderJSONRPCID, req.Meta.Get(HeaderJSONRPCID))
		meta.Set(HeaderMCPKind, "system")
		return &message.Envelope{
			Service: InternalService,
			Method:  "initialize",
			Meta:    meta,
			Body: map[string]any{
				"protocolVersion": negotiated,
				"capabilities": map[string]any{
					"tools":    toolsCap,
					"sampling": map[string]any{},
				},
				"serverInfo": map[string]any{
					"name":    p.serverName,
					"version": p.serverVersion,
				},
			},
		}, nil
	})

	_ = srv.RegisterUnary(&contract.OperationSpec{
		Operation: &contract.Operation{Service: InternalService, Name: "session/delete", Pattern: contract.PatternUnary, Tool: contract.ToolAnnotations{Hidden: true}},
	}, func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		if err := ensureMCPProtocol(ctx); err != nil {
			return nil, err
		}
		sid := ""
		if req != nil {
			sid = req.Meta.Get(HeaderMCPSessionID)
		}
		if sid == "" {
			return nil, errors.New(errors.CodeInvalidArgument, "DELETE /mcp requires Mcp-Session-Id header").
				WithDomain(errors.DomainProtocol).
				WithDetails(errors.Detail{Type: detailHTTPStatus, Value: []byte(strconv.Itoa(http.StatusBadRequest))})
		}
		if !p.sessions.delete(sid, time.Now()) {
			return nil, errors.New(errors.CodeNotFound, "MCP session not found or expired").
				WithDomain(errors.DomainProtocol).
				WithRemediation("Initialize a new MCP session before retrying.").
				WithDetails(errors.Detail{Type: detailHTTPStatus, Value: []byte(strconv.Itoa(http.StatusNotFound))})
		}
		meta := message.EnsureMetadata(nil)
		meta.Set(HeaderMCPKind, "session_deleted")
		return &message.Envelope{
			Service: InternalService,
			Method:  "session/delete",
			Meta:    meta,
		}, nil
	})

	_ = srv.RegisterStream(notificationsStreamSpec(), func(hCtx context.Context, sw pipeline.Stream) error {
		if err := ensureMCPProtocol(hCtx); err != nil {
			return err
		}
		sid := strings.TrimSpace(sw.Meta().Get(HeaderMCPSessionID))
		if sid == "" {
			if reqHead, ok := transport.StreamHeadFromContext(hCtx); ok {
				sid = strings.TrimSpace(reqHead.Headers.Get(HeaderMCPSessionID))
			}
		}
		if sid == "" {
			return errors.New(errors.CodeInvalidArgument, "GET /mcp requires Mcp-Session-Id header").
				WithDomain(errors.DomainProtocol).
				WithDetails(errors.Detail{Type: detailHTTPStatus, Value: []byte(strconv.Itoa(http.StatusBadRequest))})
		}

		sub, closedCh, unsub, err := p.sessions.subscribe(sid, time.Now())
		if err != nil {
			return err
		}
		defer unsub()

		// Immediately commit and flush HTTP 200 OK SSE headers on the underlying
		// stream (bypassing OnSend business hooks) so HTTP clients complete handshake
		// before the first notification arrives.
		openMeta := message.EnsureMetadata(nil)
		openMeta.Set(HeaderMCPKind, kindSSEOpen)
		openMeta.Set(HeaderMCPSessionID, sid)
		if err := unwrapInnerStream(sw).Send(&message.Envelope{
			Service: InternalService,
			Method:  streamNotificationsMethod,
			Pattern: message.PatternServerStream,
			Meta:    openMeta,
		}); err != nil {
			return err
		}

		sendNotif := func(raw json.RawMessage) error {
			m := message.EnsureMetadata(nil)
			m.Set(HeaderMCPSessionID, sid)
			m.Set("sse.event", "message")
			return sw.Send(&message.Envelope{
				Service: InternalService,
				Method:  streamNotificationsMethod,
				Pattern: message.PatternServerStream,
				Meta:    m,
				Body:    raw,
				Raw:     raw,
			})
		}

		var (
			idleTimer *time.Timer
			idleCh    <-chan time.Time
		)
		if p.sessionIdleTTL > 0 {
			idleTimer = time.NewTimer(p.sessionIdleTTL)
			defer idleTimer.Stop()
			idleCh = idleTimer.C
		}

		for {
			select {
			case raw := <-sub.ch:
				if err := sendNotif(raw); err != nil {
					return err
				}
				continue
			default:
			}

			select {
			case <-hCtx.Done():
				return nil
			case <-closedCh:
				for {
					select {
					case raw := <-sub.ch:
						if err := sendNotif(raw); err != nil {
							return err
						}
					default:
						return nil
					}
				}
			case raw := <-sub.ch:
				if err := sendNotif(raw); err != nil {
					return err
				}
			case <-idleCh:
				rem, alive := p.sessions.remainingTTL(sid, time.Now())
				if !alive {
					return nil
				}
				idleTimer.Reset(rem)
			}
		}
	})

	_ = srv.RegisterUnary(&contract.OperationSpec{
		Operation: &contract.Operation{Service: InternalService, Name: "notifications/initialized", Pattern: contract.PatternUnary, Tool: contract.ToolAnnotations{Hidden: true}},
	}, func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		if err := ensureMCPProtocol(ctx); err != nil {
			return nil, err
		}
		meta := message.EnsureMetadata(nil)
		meta.Set(HeaderMCPKind, "notification_ack")
		return &message.Envelope{
			Service: InternalService,
			Method:  "notifications/initialized",
			Meta:    meta,
		}, nil
	})

	_ = srv.RegisterUnary(&contract.OperationSpec{
		Operation: &contract.Operation{Service: InternalService, Name: "tools/list", Pattern: contract.PatternUnary, Tool: contract.ToolAnnotations{Hidden: true}},
	}, func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		if err := ensureMCPProtocol(ctx); err != nil {
			return nil, err
		}
		tools := p.ProjectTools()
		meta := message.EnsureMetadata(nil)
		meta.Set(HeaderJSONRPCID, req.Meta.Get(HeaderJSONRPCID))
		meta.Set(HeaderMCPKind, "system")
		return &message.Envelope{
			Service: InternalService,
			Method:  "tools/list",
			Meta:    meta,
			Body: map[string]any{
				"tools": tools,
			},
		}, nil
	})

	_ = srv.RegisterUnary(&contract.OperationSpec{
		Operation: &contract.Operation{Service: InternalService, Name: "ping", Pattern: contract.PatternUnary, Tool: contract.ToolAnnotations{Hidden: true}},
	}, func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		if err := ensureMCPProtocol(ctx); err != nil {
			return nil, err
		}
		meta := message.EnsureMetadata(nil)
		meta.Set(HeaderJSONRPCID, req.Meta.Get(HeaderJSONRPCID))
		meta.Set(HeaderMCPKind, "system")
		return &message.Envelope{
			Service: InternalService,
			Method:  "ping",
			Meta:    meta,
			Body:    map[string]any{},
		}, nil
	})

	_ = srv.RegisterUnary(&contract.OperationSpec{
		Operation: &contract.Operation{Service: InternalService, Name: CancelledNotificationMethod, Pattern: contract.PatternUnary, Tool: contract.ToolAnnotations{Hidden: true}},
	}, func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		if err := ensureMCPProtocol(ctx); err != nil {
			return nil, err
		}
		if req != nil {
			var params struct {
				RequestID json.RawMessage `json:"requestId"`
			}
			if len(req.Raw) > 0 {
				_ = json.Unmarshal(req.Raw, &params)
			} else if m, ok := req.Body.(map[string]any); ok {
				if rid, ok := m["requestId"]; ok {
					params.RequestID, _ = json.Marshal(rid)
				}
			}
			if normID := normalizeID(params.RequestID); normID != "" {
				sid := strings.TrimSpace(req.Meta.Get(HeaderMCPSessionID))
				p.cancelInFlight(sid, normID)
			}
		}
		meta := message.EnsureMetadata(nil)
		meta.Set(HeaderMCPKind, "notification_ack")
		return &message.Envelope{
			Service: InternalService,
			Method:  CancelledNotificationMethod,
			Meta:    meta,
		}, nil
	})

	_ = srv.RegisterUnary(&contract.OperationSpec{
		Operation: &contract.Operation{Service: InternalService, Name: "client/response", Pattern: contract.PatternUnary, Tool: contract.ToolAnnotations{Hidden: true}},
	}, func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		if err := ensureMCPProtocol(ctx); err != nil {
			return nil, err
		}
		if req != nil && p.sessions != nil {
			sid := strings.TrimSpace(req.Meta.Get(HeaderMCPSessionID))
			rawIDStr := req.Meta.Get(HeaderJSONRPCID)
			if sid != "" && rawIDStr != "" && len(req.Raw) > 0 {
				p.sessions.resolveResponse(sid, normalizeID(json.RawMessage(rawIDStr)), &transport.Packet{
					Payload: bytes.Clone(req.Raw),
				})
			}
		}
		meta := message.EnsureMetadata(nil)
		meta.Set(HeaderMCPKind, "notification_ack")
		return &message.Envelope{
			Service: InternalService,
			Method:  "client/response",
			Meta:    meta,
		}, nil
	})
}

// ProjectTools exports all operations passing contract.Operation.IsToolExposed().
func (p *Protocol) ProjectTools() []ToolDefinition {
	out := make([]ToolDefinition, 0)
	if p.contracts == nil {
		return out
	}
	for _, spec := range p.contracts.Operations() {
		op := spec.Operation
		if op == nil || !op.IsToolExposed() {
			continue
		}
		if op.Pattern == contract.PatternServerStream && !isCollectStreamMode(op.Tool.StreamMode) {
			continue
		}
		name := toolNameForOp(op)
		inSchema := op.InputSchema
		if len(inSchema) == 0 {
			inSchema = json.RawMessage(`{"type":"object"}`)
		}
		out = append(out, ToolDefinition{
			Name:         name,
			Title:        op.Tool.Title,
			Description:  op.Description,
			InputSchema:  inSchema,
			OutputSchema: op.OutputSchema,
			Annotations: ToolHints{
				ReadOnlyHint:    op.SideEffect == contract.SideEffectReadOnly,
				DestructiveHint: op.IsPotentiallyDestructiveForAgent(),
				IdempotentHint:  op.Idempotent,
			},
		})
	}
	return out
}

// peerRespID derives a correlation key from a JSON-RPC response id while keeping
// string ids ("1") and numeric ids (1) distinct and preserving unprefixed core/peer
// string correlation ids (such as "p-1").
func peerRespID(raw json.RawMessage) string {
	id := normalizeID(raw)
	if strings.HasPrefix(id, "s:") {
		unprefixed := id[2:]
		if !strings.HasPrefix(unprefixed, "s:") && !strings.HasPrefix(unprefixed, "n:") {
			return unprefixed
		}
	}
	return id
}

// PeerClassifier enables bidirectional JSON-RPC multiplexing on core/peer.Peer.
func PeerClassifier(pkt *transport.Packet) (string, bool) {
	if pkt == nil {
		return "", false
	}
	var msg jsonRPCMessage
	if err := json.Unmarshal(pkt.Payload, &msg); err != nil {
		return "", false
	}
	isResp := msg.Method == "" && (len(msg.Result) > 0 || msg.Error != nil)
	if isResp {
		return peerRespID(msg.ID), true
	}
	// Inbound requests keep the raw JSON id so the reply echoes it verbatim
	// (numbers stay numbers, strings stay strings).
	return rawIDString(msg.ID), false
}

const maxHandshakePings = 32

type stdioHandshaker struct {
	proto *Protocol
}

func replyHandshakePing(ctx context.Context, ps transport.PacketStream, id json.RawMessage) error {
	if len(bytes.TrimSpace(id)) == 0 {
		return nil
	}
	pongBytes, err := json.Marshal(jsonRPCMessage{
		JSONRPC: "2.0",
		ID:      id,
		Result:  json.RawMessage(`{}`),
	})
	if err != nil {
		return marshalErr(err)
	}
	return ps.WritePacket(ctx, &transport.Packet{Payload: pongBytes})
}

func (h *stdioHandshaker) ServerHandshake(ctx context.Context, ps transport.PacketStream) (message.SessionView, error) {
	var req jsonRPCMessage
	for pings := 0; ; pings++ {
		pkt, err := ps.ReadPacket(ctx)
		if err != nil {
			return nil, err
		}
		req = jsonRPCMessage{}
		if err := json.Unmarshal(pkt.Payload, &req); err != nil {
			return nil, errors.New(errors.CodeInvalidArgument, "expected MCP initialize request").
				WithDomain(errors.DomainProtocol)
		}
		if req.JSONRPC != "2.0" {
			return nil, errors.New(errors.CodeInvalidArgument, `invalid JSON-RPC version: expected "2.0"`).
				WithDomain(errors.DomainProtocol)
		}
		if len(req.ID) > 0 && !isValidRequestID(req.ID) {
			return nil, errors.New(errors.CodeInvalidArgument, "invalid JSON-RPC id: must be a string, number or null").
				WithDomain(errors.DomainProtocol)
		}
		if req.Method == "ping" && pings < maxHandshakePings {
			if err := replyHandshakePing(ctx, ps, req.ID); err != nil {
				return nil, err
			}
			continue
		}
		if req.Method != "initialize" {
			return nil, errors.New(errors.CodeInvalidArgument, "expected MCP initialize request").
				WithDomain(errors.DomainProtocol)
		}
		if len(req.ID) == 0 {
			return nil, errors.New(errors.CodeInvalidArgument, "MCP initialize request requires an id").
				WithDomain(errors.DomainProtocol)
		}
		break
	}

	reqVer, clientInfo, clientCaps := parseInitParams(req.Params)
	negotiated := negotiateProtocolVersion(reqVer)
	toolsCap := map[string]any{}
	if h.proto != nil && h.proto.toolsListChanged {
		toolsCap["listChanged"] = true
	}

	sid, err := newSessionID()
	if err != nil {
		return nil, err
	}
	res, err := json.Marshal(map[string]any{
		"protocolVersion": negotiated,
		"capabilities": map[string]any{
			"tools":    toolsCap,
			"sampling": map[string]any{},
		},
		"serverInfo": map[string]any{
			"name":    h.proto.serverName,
			"version": h.proto.serverVersion,
		},
	})
	if err != nil {
		return nil, marshalErr(err)
	}
	respBytes, err := json.Marshal(jsonRPCMessage{
		JSONRPC: "2.0",
		ID:      req.ID,
		Result:  res,
	})
	if err != nil {
		return nil, marshalErr(err)
	}
	if err := ps.WritePacket(ctx, &transport.Packet{Payload: respBytes}); err != nil {
		return nil, err
	}

	// Read notifications/initialized while answering any pre-initialized ping requests.
	for pings := 0; ; pings++ {
		notifPkt, err := ps.ReadPacket(ctx)
		if err != nil {
			return nil, err
		}
		var notif jsonRPCMessage
		if err := json.Unmarshal(notifPkt.Payload, &notif); err != nil {
			return nil, errors.New(errors.CodeInvalidArgument, "expected notifications/initialized").
				WithDomain(errors.DomainProtocol)
		}
		if notif.JSONRPC != "2.0" {
			return nil, errors.New(errors.CodeInvalidArgument, `invalid JSON-RPC version: expected "2.0"`).
				WithDomain(errors.DomainProtocol)
		}
		if len(notif.ID) > 0 && !isValidRequestID(notif.ID) {
			return nil, errors.New(errors.CodeInvalidArgument, "invalid JSON-RPC id: must be a string, number or null").
				WithDomain(errors.DomainProtocol)
		}
		if notif.Method == "ping" && pings < maxHandshakePings {
			if err := replyHandshakePing(ctx, ps, notif.ID); err != nil {
				return nil, err
			}
			continue
		}
		if notif.Method != "notifications/initialized" {
			return nil, errors.Newf(errors.CodeInvalidArgument, "expected notifications/initialized, got %q", notif.Method).
				WithDomain(errors.DomainProtocol)
		}
		break
	}

	if h.proto != nil {
		maxPending := h.proto.maxPendingServerReqs
		if maxPending <= 0 {
			maxPending = DefaultMaxPendingServerRequests
		}
		ss := &stdioSession{
			id:              sid,
			protocolVersion: negotiated,
			clientInfo:      clientInfo,
			clientCaps:      cloneClientCapabilities(clientCaps),
			ps:              ps,
			correlator:      protocol.NewCorrelator[string](),
			maxPending:      maxPending,
			issuedIDs:       newPendingMethodStore(),
		}
		h.proto.stdioMu.Lock()
		if h.proto.stdioSessions == nil {
			h.proto.stdioSessions = make(map[string]*stdioSession)
		}
		h.proto.stdioSessions[sid] = ss
		h.proto.stdioMu.Unlock()
	}

	return &protocol.SimpleSession{
		SessionID: sid,
		ProtoName: h.proto.Name(),
		Caps:      map[string]any{"tools": toolsCap, "sampling": map[string]any{}},
		Attributes: map[string]any{
			"mcp.protocol_version":    negotiated,
			"mcp.client_info":         clientInfo,
			"mcp.client_capabilities": cloneClientCapabilities(clientCaps),
		},
	}, nil
}

func (h *stdioHandshaker) ClientHandshake(ctx context.Context, ps transport.PacketStream) (message.SessionView, error) {
	initID := "init-1"
	cliInfo := ClientInfo{Name: "argos-mcp-client", Version: "0.1.0"}
	cliCaps := map[string]any{"sampling": map[string]any{}}
	if h.proto != nil {
		initID = "init-" + strconv.FormatUint(h.proto.nextReqID.Add(1), 10)
		if h.proto.clientInfo.Name != "" {
			cliInfo = h.proto.clientInfo
		}
		if h.proto.clientCapabilities != nil {
			cliCaps = cloneAnyMap(h.proto.clientCapabilities)
		}
	}
	initIDRaw, err := json.Marshal(initID)
	if err != nil {
		return nil, marshalErr(err)
	}
	initParams, err := json.Marshal(map[string]any{
		"protocolVersion": MCPProtocolVersion,
		"capabilities":    cliCaps,
		"clientInfo":      cliInfo,
	})
	if err != nil {
		return nil, marshalErr(err)
	}
	initBytes, err := json.Marshal(jsonRPCMessage{
		JSONRPC: "2.0",
		ID:      initIDRaw,
		Method:  "initialize",
		Params:  initParams,
	})
	if err != nil {
		return nil, marshalErr(err)
	}
	if err := ps.WritePacket(ctx, &transport.Packet{Payload: initBytes}); err != nil {
		return nil, err
	}

	wantID := normalizeID(initIDRaw)
	var resp jsonRPCMessage
	for pings := 0; ; pings++ {
		respPkt, err := ps.ReadPacket(ctx)
		if err != nil {
			return nil, err
		}
		resp = jsonRPCMessage{}
		if err := json.Unmarshal(respPkt.Payload, &resp); err != nil {
			return nil, errors.New(errors.CodeUnavailable, "MCP initialize handshake failed").WithDomain(errors.DomainProtocol)
		}
		if resp.JSONRPC != "2.0" {
			return nil, errors.New(errors.CodeUnavailable, `MCP initialize handshake failed: invalid jsonrpc version`).WithDomain(errors.DomainProtocol)
		}
		if resp.Method == "ping" && pings < maxHandshakePings {
			if len(resp.ID) > 0 && !isValidRequestID(resp.ID) {
				return nil, errors.New(errors.CodeUnavailable, "MCP initialize handshake failed: invalid ping id").WithDomain(errors.DomainProtocol)
			}
			if err := replyHandshakePing(ctx, ps, resp.ID); err != nil {
				return nil, err
			}
			continue
		}
		if resp.Method != "" || resp.Error != nil || len(bytes.TrimSpace(resp.Result)) == 0 || normalizeID(resp.ID) != wantID {
			return nil, errors.New(errors.CodeUnavailable, "MCP initialize handshake failed").WithDomain(errors.DomainProtocol)
		}
		break
	}

	notifBytes, err := json.Marshal(jsonRPCMessage{
		JSONRPC: "2.0",
		Method:  "notifications/initialized",
	})
	if err != nil {
		return nil, marshalErr(err)
	}
	if err := ps.WritePacket(ctx, &transport.Packet{Payload: notifBytes}); err != nil {
		return nil, err
	}

	var caps map[string]any
	_ = json.Unmarshal(resp.Result, &caps)
	return &protocol.SimpleSession{
		SessionID: "mcp-client",
		ProtoName: h.proto.Name(),
		Caps:      caps,
	}, nil
}

type mcpCodec struct {
	proto *Protocol
}

var (
	_ codec.EnvelopeCodec      = (*mcpCodec)(nil)
	_ codec.StreamHeadResolver = (*mcpCodec)(nil)
	_ codec.StreamFinalizer    = (*mcpCodec)(nil)
	_ codec.StreamHeadPreparer = (*mcpCodec)(nil)
)

func (c *mcpCodec) Name() string { return "mcp" }

func (c *mcpCodec) payloadSerializer(reg *codec.Registry) codec.Serializer {
	if reg != nil && reg.DefaultSerializer != nil {
		return reg.DefaultSerializer
	}
	if c != nil && c.proto != nil && c.proto.reg != nil && c.proto.reg.DefaultSerializer != nil {
		return c.proto.reg.DefaultSerializer
	}
	return jsoncodec.Serializer{}
}

func (c *mcpCodec) PrepareStreamHead(_ context.Context, env *message.Envelope, _ *contract.OperationSpec, _ *codec.Registry, head *transport.StreamHead) error {
	if c == nil || c.proto == nil || c.proto.mode != ModeStreamableHTTP || head == nil {
		return nil
	}
	if env != nil && env.Service == InternalService && env.Method == streamNotificationsMethod {
		head.Method = http.MethodGet
		head.Path = "/mcp"
		head.Headers = message.EnsureMetadata(head.Headers)
		for k := range head.Headers {
			if isInternalMeta(k) {
				head.Headers.Del(k)
			}
		}
		if head.Headers.Get("accept") == "" {
			head.Headers.Set("accept", "text/event-stream")
		}
	}
	return nil
}

func (c *mcpCodec) validateGETStreamHead(head transport.StreamHead, meta message.Metadata, lookup contract.OperationLookup) (*message.Envelope, *contract.OperationSpec, error) {
	httpErr := func(status int, err *errors.Error) (*message.Envelope, *contract.OperationSpec, error) {
		meta.Set(HeaderMCPKind, kindRPCError)
		return &message.Envelope{
				Service: InternalService,
				Method:  streamNotificationsMethod,
				Pattern: message.PatternUnary,
				Meta:    meta,
			}, nil, err.WithDomain(errors.DomainProtocol).
				WithDetails(errors.Detail{Type: detailHTTPStatus, Value: []byte(strconv.Itoa(status))})
	}

	if err := c.proto.validateOrigin(head, meta); err != nil {
		return httpErr(http.StatusForbidden, err)
	}
	if err := validateMCPProtocolVersionHeader(meta); err != nil {
		return httpErr(http.StatusBadRequest, err)
	}
	if !acceptsEventStream(meta.Values("accept")) {
		return httpErr(http.StatusNotAcceptable,
			errors.New(errors.CodeInvalidArgument, "GET /mcp requires Accept: text/event-stream").
				WithRemediation("Include text/event-stream or */* in the Accept header."))
	}
	sid := strings.TrimSpace(meta.Get(HeaderMCPSessionID))
	if sid == "" {
		return httpErr(http.StatusBadRequest,
			errors.New(errors.CodeInvalidArgument, "GET /mcp requires Mcp-Session-Id header").
				WithRemediation("Call initialize first and pass the returned Mcp-Session-Id header."))
	}
	if !c.proto.sessions.validateAndTouch(sid, time.Now()) {
		return httpErr(http.StatusNotFound,
			errors.New(errors.CodeNotFound, "MCP session not found or expired").
				WithRemediation("Initialize a new MCP session before retrying."))
	}

	var spec *contract.OperationSpec
	if lookup != nil {
		spec, _ = lookup.LookupOperation(InternalService, streamNotificationsMethod)
	}
	if spec == nil {
		spec = notificationsStreamSpec()
	}
	meta.Set(HeaderMCPSessionID, sid)
	meta.Set(HeaderMCPKind, "system")
	return &message.Envelope{
		Service: InternalService,
		Method:  streamNotificationsMethod,
		Pattern: message.PatternServerStream,
		Meta:    meta,
	}, spec, nil
}

func (c *mcpCodec) ResolveStreamHead(_ context.Context, ps transport.PacketStream, lookup contract.OperationLookup, _ *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	if c == nil || c.proto == nil || c.proto.mode != ModeStreamableHTTP || ps == nil {
		return nil, nil, nil
	}
	head := ps.Head()
	if !strings.EqualFold(head.Method, http.MethodGet) {
		return nil, nil, nil
	}
	meta := message.EnsureMetadata(head.Headers.Clone())
	meta.Del(HeaderJSONRPCID)
	meta.Del(HeaderMCPKind)
	meta.Del(HeaderMCPRPCCode)
	meta.Del(headerMCPCallID)
	meta.Del(peer.HeaderCorrelationID)
	return c.validateGETStreamHead(head, meta, lookup)
}

func (c *mcpCodec) DecodeRequest(ctx context.Context, ps transport.PacketStream, pkt *transport.Packet, lookup contract.OperationLookup, reg *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	env, spec, err := c.decodeRequest(ctx, ps, pkt, lookup, reg)
	if env != nil && c.proto.mode == ModeStdio && env.Meta.Get(peer.HeaderCorrelationID) == notificationCorrelationID {
		// Over stdio a notification is fire-and-forget: OneWay makes both
		// core/server and core/peer skip the response entirely. Streamable
		// HTTP keeps the unary pattern so EncodeResponse can answer the POST
		// with 202 Accepted and no body.
		env.Pattern = message.PatternOneWay
	}
	return env, spec, err
}

func (c *mcpCodec) decodeRequest(decodeCtx context.Context, ps transport.PacketStream, pkt *transport.Packet, lookup contract.OperationLookup, reg *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	ser := c.payloadSerializer(reg)
	meta := make(message.Metadata)
	if pkt != nil {
		meta = message.EnsureMetadata(pkt.Headers.Clone())
	}
	var head transport.StreamHead
	if ps != nil {
		head = ps.Head()
		for k, vals := range head.Headers {
			if _, exists := meta[k]; !exists {
				meta[k] = append([]string(nil), vals...)
			}
		}
	} else if pkt != nil {
		head = transport.StreamHead{
			Method:  pkt.Attrs["http.method"],
			Path:    pkt.Attrs["http.path"],
			Headers: pkt.Headers,
			Attrs:   pkt.Attrs,
		}
	}
	// JSON-RPC correlation is derived exclusively from the message body; never
	// trust client-supplied transport headers for ids or internal routing.
	meta.Del(HeaderJSONRPCID)
	meta.Del(HeaderMCPKind)
	meta.Del(HeaderMCPRPCCode)
	meta.Del(headerMCPCallID)
	meta.Del(peer.HeaderCorrelationID)

	// rpcErr returns a correlatable error envelope so the JSON-RPC response
	// carries the request id and the proper JSON-RPC error code.
	rpcErr := func(rpcCode int, method string, spec *contract.OperationSpec, err *errors.Error) (*message.Envelope, *contract.OperationSpec, error) {
		meta.Set(HeaderMCPKind, kindRPCError)
		meta.Set(HeaderMCPRPCCode, strconv.Itoa(rpcCode))
		return &message.Envelope{
				Service: InternalService,
				Method:  method,
				Pattern: message.PatternUnary,
				Meta:    meta,
			}, spec, err.WithDomain(errors.DomainProtocol).
				WithDetails(errors.Detail{Type: detailRPCCode, Value: []byte(strconv.Itoa(rpcCode))})
	}

	httpErr := func(status int, method string, err *errors.Error) (*message.Envelope, *contract.OperationSpec, error) {
		meta.Set(HeaderMCPKind, kindRPCError)
		return &message.Envelope{
				Service: InternalService,
				Method:  method,
				Pattern: message.PatternUnary,
				Meta:    meta,
			}, nil, err.WithDomain(errors.DomainProtocol).
				WithDetails(errors.Detail{Type: detailHTTPStatus, Value: []byte(strconv.Itoa(status))})
	}

	// Streamable HTTP origin, method validation, GET SSE & DELETE session-termination handling.
	if c.proto.mode == ModeStreamableHTTP {
		if err := c.proto.validateOrigin(head, meta); err != nil {
			return httpErr(http.StatusForbidden, "", err)
		}
		httpMethod := head.Method
		if httpMethod == "" && pkt != nil {
			httpMethod = pkt.Attrs["http.method"]
		}
		if httpMethod != "" &&
			!strings.EqualFold(httpMethod, http.MethodGet) &&
			!strings.EqualFold(httpMethod, http.MethodPost) &&
			!strings.EqualFold(httpMethod, http.MethodDelete) {
			return httpErr(http.StatusMethodNotAllowed, "",
				errors.Newf(errors.CodeUnimplemented, "MCP Streamable HTTP method %q is not allowed", httpMethod).
					WithRemediation("Use GET /mcp for SSE notifications, POST /mcp for JSON-RPC messages, or DELETE /mcp to terminate a session."))
		}
		if strings.EqualFold(httpMethod, http.MethodGet) {
			return c.validateGETStreamHead(head, meta, lookup)
		}
		if strings.EqualFold(httpMethod, http.MethodDelete) {
			if err := validateMCPProtocolVersionHeader(meta); err != nil {
				return httpErr(http.StatusBadRequest, "session/delete", err)
			}
			var spec *contract.OperationSpec
			if lookup != nil {
				spec, _ = lookup.LookupOperation(InternalService, "session/delete")
			}
			meta.Set(HeaderMCPKind, "system")
			return &message.Envelope{
				Service: InternalService,
				Method:  "session/delete",
				Pattern: message.PatternUnary,
				Meta:    meta,
			}, spec, nil
		}
		if strings.EqualFold(httpMethod, http.MethodPost) && !isJSONContentType(meta.Get("content-type")) {
			return httpErr(http.StatusUnsupportedMediaType, "",
				errors.New(errors.CodeInvalidArgument, "POST /mcp requires Content-Type: application/json").
					WithRemediation("Set Content-Type to application/json (or a +json media type)."))
		}
	}

	if pkt == nil {
		return rpcErr(rpcInvalidRequest, "", nil, errors.New(errors.CodeInvalidArgument, "missing MCP JSON-RPC payload"))
	}
	var msg jsonRPCMessage
	if err := json.Unmarshal(pkt.Payload, &msg); err != nil {
		if json.Valid(pkt.Payload) {
			// Well-formed JSON that is not a request object (array/batch,
			// scalar, wrongly typed members) is an Invalid Request.
			return rpcErr(rpcInvalidRequest, "", nil, errors.Wrap(errors.CodeInvalidArgument, "invalid JSON-RPC request object", err))
		}
		return rpcErr(rpcParseError, "", nil, errors.Wrap(errors.CodeInvalidArgument, "invalid MCP JSON-RPC payload", err))
	}
	if len(msg.ID) > 0 && !isValidRequestID(msg.ID) {
		// JSON-RPC ids must be a string, number or null; the error is
		// reported with a null id because the id cannot be echoed.
		return rpcErr(rpcInvalidRequest, msg.Method, nil, errors.New(errors.CodeInvalidArgument, "invalid JSON-RPC id: must be a string, number or null"))
	}
	if id := rawIDString(msg.ID); id != "" {
		meta.Set(HeaderJSONRPCID, id)
		meta.Set(peer.HeaderCorrelationID, id)
	}
	// Accept client JSON-RPC 2.0 response frames on Streamable HTTP POST with 202 Accepted.
	// Route through _mcp/client/response so server auth interceptors execute before resolving.
	if c.proto.mode == ModeStreamableHTTP && msg.JSONRPC == "2.0" && msg.Method == "" && len(msg.ID) > 0 && (len(bytes.TrimSpace(msg.Result)) > 0 || msg.Error != nil) {
		if err := validateMCPProtocolVersionHeader(meta); err != nil {
			return httpErr(http.StatusBadRequest, "", err)
		}
		sid := strings.TrimSpace(meta.Get(HeaderMCPSessionID))
		if sid != "" {
			if !c.proto.sessions.validateAndTouch(sid, time.Now()) {
				return httpErr(http.StatusNotFound, "",
					errors.New(errors.CodeNotFound, "MCP session not found or expired").
						WithRemediation("Initialize a new MCP session before retrying."))
			}
		} else if c.proto.requireSession {
			return httpErr(http.StatusBadRequest, "",
				errors.New(errors.CodeInvalidArgument, "Mcp-Session-Id header is required").
					WithRemediation("Call initialize first and pass the returned Mcp-Session-Id header."))
		}
		var spec *contract.OperationSpec
		if lookup != nil {
			spec, _ = lookup.LookupOperation(InternalService, "client/response")
		}
		meta.Set(peer.HeaderCorrelationID, notificationCorrelationID)
		meta.Set(HeaderMCPKind, "notification_ack")
		return &message.Envelope{
			Service: InternalService,
			Method:  "client/response",
			Pattern: message.PatternUnary,
			Meta:    meta,
			Raw:     bytes.Clone(pkt.Payload),
		}, spec, nil
	}
	if msg.JSONRPC != "2.0" || msg.Method == "" {
		return rpcErr(rpcInvalidRequest, msg.Method, nil, errors.New(errors.CodeInvalidArgument, `invalid JSON-RPC request: requires jsonrpc "2.0" and a method`))
	}
	if len(msg.ID) == 0 {
		// Notification (no "id" member): the server must not reply, not even
		// with an error. The marker travels as the correlation id, which core
		// propagates onto response envelopes, so EncodeResponse can suppress
		// both handler results and dispatch errors.
		meta.Set(peer.HeaderCorrelationID, notificationCorrelationID)
	}

	// Streamable HTTP session validation: any supplied Mcp-Session-Id on
	// non-initialize requests MUST reference a live session issued by this
	// server (otherwise HTTP 404). Passing a live Mcp-Session-Id on initialize
	// is rejected as a duplicate initialize (CodeFailedPrecondition / -32600).
	// When WithRequireSession(true) is set, omitting the header on
	// non-initialize requests fails with HTTP 400.
	attachHTTPCall := func() {}
	if c.proto.mode == ModeStreamableHTTP {
		if msg.Method != "initialize" {
			if err := validateMCPProtocolVersionHeader(meta); err != nil {
				return httpErr(http.StatusBadRequest, msg.Method, err)
			}
		}
		sid := strings.TrimSpace(meta.Get(HeaderMCPSessionID))
		if msg.Method == "initialize" {
			if sid != "" {
				if c.proto.sessions.validateAndTouch(sid, time.Now()) {
					return rpcErr(rpcInvalidRequest, msg.Method, nil,
						errors.New(errors.CodeFailedPrecondition, "MCP session is already initialized").
							WithRemediation("Use the existing Mcp-Session-Id or omit it to initialize a new session."))
				}
				return httpErr(http.StatusNotFound, msg.Method,
					errors.New(errors.CodeNotFound, "MCP session not found or expired").
						WithRemediation("Omit Mcp-Session-Id to initialize a new MCP session."))
			}
		} else if sid != "" {
			if !c.proto.sessions.validateAndTouch(sid, time.Now()) {
				return httpErr(http.StatusNotFound, msg.Method,
					errors.New(errors.CodeNotFound, "MCP session not found or expired").
						WithRemediation("Initialize a new MCP session before retrying."))
			}
		} else if c.proto.requireSession {
			return httpErr(http.StatusBadRequest, msg.Method,
				errors.New(errors.CodeInvalidArgument, "Mcp-Session-Id header is required").
					WithRemediation("Call initialize first and pass the returned Mcp-Session-Id header."))
		}
		if ps != nil && len(msg.ID) > 0 && msg.Method != "initialize" {
			attachHTTPCall = func() {
				if callID, err := newSessionID(); err == nil {
					ch := &httpCallChannel{
						ps:         ps,
						sessionID:  sid,
						acceptsSSE: acceptsPostEventStream(meta.Values("accept")),
					}
					if decodeCtx != nil {
						ch.stopCleanup = context.AfterFunc(decodeCtx, func() {
							c.proto.deleteHTTPCall(callID)
						})
					}
					c.proto.putHTTPCall(callID, ch)
					meta.Set(headerMCPCallID, callID)
				}
			}
		}
	}

	switch msg.Method {
	case "initialize", "notifications/initialized", CancelledNotificationMethod, "tools/list", "ping":
		var spec *contract.OperationSpec
		if lookup != nil {
			spec, _ = lookup.LookupOperation(InternalService, msg.Method)
		}
		var body any
		if len(msg.Params) > 0 {
			var m map[string]any
			if err := json.Unmarshal(msg.Params, &m); err != nil {
				return rpcErr(rpcInvalidParams, msg.Method, spec, errors.Wrap(errors.CodeInvalidArgument, "invalid params for "+msg.Method, err))
			}
			body = m
		}
		meta.Set(HeaderMCPKind, "system")
		return &message.Envelope{
			Service: InternalService,
			Method:  msg.Method,
			Pattern: message.PatternUnary, // notifications: HTTP returns 202 Accepted cleanly
			Meta:    meta,
			Body:    body,
			Raw:     msg.Params,
		}, spec, nil

	case "tools/call":
		var callParams struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(msg.Params, &callParams); err != nil || callParams.Name == "" {
			return rpcErr(rpcInvalidParams, msg.Method, nil, errors.New(errors.CodeInvalidArgument, "tools/call requires non-empty name"))
		}
		spec, found := resolveToolSpec(lookup, callParams.Name)
		if !found || spec.Operation == nil || !spec.Operation.IsToolExposed() ||
			(spec.Operation.Pattern == contract.PatternServerStream && !isCollectStreamMode(spec.Operation.Tool.StreamMode)) {
			// MCP spec: unknown tools are reported as JSON-RPC invalid params.
			return rpcErr(rpcInvalidParams, msg.Method, nil, errors.Newf(errors.CodeNotFound, "MCP tool %q not found", callParams.Name).
				WithRemediation("Call tools/list to inspect available tools."))
		}
		var body any
		if spec.NewRequest != nil {
			target := spec.NewRequest()
			if len(callParams.Arguments) > 0 {
				if err := ser.Unmarshal(callParams.Arguments, target); err != nil {
					return rpcErr(rpcInvalidParams, msg.Method, spec, errors.Wrap(errors.CodeInvalidArgument, "invalid tool arguments", err))
				}
			}
			body = target
		} else if len(callParams.Arguments) > 0 {
			var m map[string]any
			if err := ser.Unmarshal(callParams.Arguments, &m); err != nil {
				return rpcErr(rpcInvalidParams, msg.Method, spec, errors.Wrap(errors.CodeInvalidArgument, "invalid tool arguments", err))
			}
			body = m
		}
		meta.Set(HeaderMCPKind, "tool_call")
		pat := message.PatternUnary
		if spec.Operation.Pattern == contract.PatternServerStream {
			pat = message.PatternServerStream
			maxItems := spec.Operation.Tool.MaxItems
			if maxItems <= 0 {
				maxItems = defaultToolStreamMaxItems
			}
			collectID, err := newSessionID()
			if err != nil {
				return rpcErr(rpcInternalError, msg.Method, spec, errors.From(err))
			}
			rawID := json.RawMessage("null")
			if idStr := rawIDString(msg.ID); idStr != "" && json.Valid([]byte(idStr)) {
				rawID = json.RawMessage(idStr)
			}
			c.proto.putCollector(collectID, &streamCollector{
				mode:      spec.Operation.Tool.StreamMode,
				maxItems:  maxItems,
				maxBytes:  reg.EffectiveMaxRecvSize(),
				rawID:     rawID,
				sessionID: meta.Get(HeaderMCPSessionID),
			})
			meta.Set(headerMCPCollectID, collectID)
		}
		attachHTTPCall()
		return &message.Envelope{
			Service: spec.Operation.Service,
			Method:  spec.Operation.Name,
			Pattern: pat,
			Meta:    meta,
			Body:    body,
			Raw:     callParams.Arguments,
		}, spec, nil

	default:
		// Direct JSON-RPC method routing (e.g. Peer reverse calls like "sampling/createMessage").
		var spec *contract.OperationSpec
		svc, meth := splitMethod(msg.Method)
		if lookup != nil {
			if s, ok := lookup.LookupOperation(svc, meth); ok {
				spec = s
			} else if s, ok := lookup.LookupOperation("", msg.Method); ok {
				spec = s
			}
		}
		var body any
		if spec != nil && spec.NewRequest != nil {
			target := spec.NewRequest()
			if len(msg.Params) > 0 {
				if err := ser.Unmarshal(msg.Params, target); err != nil {
					return rpcErr(rpcInvalidParams, msg.Method, spec, errors.Wrap(errors.CodeInvalidArgument, "invalid params for "+msg.Method, err))
				}
			}
			body = target
		} else if len(msg.Params) > 0 {
			var m map[string]any
			if err := ser.Unmarshal(msg.Params, &m); err != nil {
				return rpcErr(rpcInvalidParams, msg.Method, spec, errors.Wrap(errors.CodeInvalidArgument, "invalid params for "+msg.Method, err))
			}
			body = m
		}
		meta.Set(HeaderMCPKind, "raw_rpc")
		attachHTTPCall()
		return &message.Envelope{
			Service: svc,
			Method:  meth,
			Pattern: message.PatternUnary,
			Meta:    meta,
			Body:    body,
			Raw:     msg.Params,
		}, spec, nil
	}
}

func collectIDFromCtx(ctx context.Context, env *message.Envelope) string {
	if env != nil {
		if id := env.Meta.Get(headerMCPCollectID); id != "" {
			return id
		}
	}
	if reqMeta, ok := codec.RequestMetaFromContext(ctx); ok {
		return reqMeta.Get(headerMCPCollectID)
	}
	return ""
}

func (c *mcpCodec) encodeCollectedItem(col *streamCollector, env *message.Envelope, reg *codec.Registry) (*transport.Packet, error) {
	ser := c.payloadSerializer(reg)
	var bodyVal any
	if env != nil {
		bodyVal = env.Body
	}
	b, err := ser.Marshal(bodyVal)
	if err != nil {
		return nil, marshalErr(err)
	}
	var itemJSON json.RawMessage
	if len(bytes.TrimSpace(b)) == 0 {
		itemJSON = json.RawMessage("null")
	} else if json.Valid(b) {
		itemJSON = json.RawMessage(bytes.Clone(b))
	} else {
		jb, jerr := json.Marshal(b)
		if jerr != nil {
			return nil, marshalErr(jerr)
		}
		itemJSON = json.RawMessage(jb)
	}

	col.mu.Lock()
	defer col.mu.Unlock()
	if col.count >= col.maxItems {
		col.overflowErr = errors.Newf(errors.CodeResourceExhausted, "MCP streaming tool exceeded max_items (%d)", col.maxItems).
			WithDomain(errors.DomainProtocol)
		return nil, col.overflowErr
	}
	if len(itemJSON) > col.maxBytes-col.totalBytes {
		col.overflowErr = errors.Newf(errors.CodeResourceExhausted, "MCP streaming tool exceeded max recv size (%d bytes)", col.maxBytes).
			WithDomain(errors.DomainProtocol)
		return nil, col.overflowErr
	}
	col.count++
	col.totalBytes += len(itemJSON)
	if col.mode == "collect_last" {
		col.hasLast = true
		col.last = itemJSON
	} else {
		col.items = append(col.items, itemJSON)
	}

	respHdrs := message.Metadata{"content-type": {"application/json"}}
	if col.sessionID != "" {
		respHdrs.Set(HeaderMCPSessionID, col.sessionID)
	}
	return &transport.Packet{
		Headers: respHdrs,
		Attrs: map[string]string{
			"http.status":           "200",
			"http.skip_empty_write": "true",
		},
	}, nil
}

func (c *mcpCodec) encodeCollectedToolResult(col *streamCollector, streamErr error) (*transport.Packet, error) {
	col.mu.Lock()
	mode := col.mode
	rawID := col.rawID
	sessionID := col.sessionID
	hasLast := col.hasLast
	last := col.last
	items := col.items
	overflowErr := col.overflowErr
	col.mu.Unlock()

	if streamErr == nil && overflowErr != nil {
		streamErr = overflowErr
	}
	headers := message.Metadata{"content-type": {"application/json"}}
	if sessionID != "" {
		headers.Set(HeaderMCPSessionID, sessionID)
	}
	attrs := map[string]string{"http.status": "200"}
	if len(rawID) == 0 {
		rawID = json.RawMessage("null")
	}
	if streamErr != nil {
		return encodeToolResultPacket(rawID, headers, attrs, nil, nil, streamErr)
	}
	var resJSON []byte
	if mode == "collect_last" {
		if hasLast {
			resJSON = last
		} else {
			resJSON = []byte("{}")
		}
	} else {
		if items == nil {
			items = []json.RawMessage{}
		}
		var err error
		resJSON, err = json.Marshal(items)
		if err != nil {
			return nil, marshalErr(err)
		}
	}
	return encodeToolResultPacket(rawID, headers, attrs, resJSON, json.RawMessage(resJSON), nil)
}

func encodeToolResultPacket(rawID json.RawMessage, headers message.Metadata, attrs map[string]string, textJSON []byte, structuredVal any, respErr error) (*transport.Packet, error) {
	pkt := func(payload []byte) *transport.Packet {
		return &transport.Packet{Headers: headers, Attrs: attrs, Payload: payload}
	}
	var toolResult map[string]any
	if respErr != nil {
		ae := errors.From(respErr)
		errJSON, err := json.Marshal(map[string]any{
			"code":        ae.Code.String(),
			"message":     ae.Message,
			"retryable":   ae.Retryable,
			"remediation": ae.Remediation,
			"details":     ae.Details,
		})
		if err != nil {
			payload, encErr := encodeRPCError(rawID, rpcInternalError, marshalErr(err))
			if encErr != nil {
				return nil, encErr
			}
			return pkt(payload), nil
		}
		toolResult = map[string]any{
			"isError": true,
			"content": []map[string]any{
				{"type": "text", "text": string(errJSON)},
			},
			"structuredContent": map[string]any{
				"code":        ae.Code.String(),
				"message":     ae.Message,
				"remediation": ae.Remediation,
			},
		}
	} else {
		toolResult = map[string]any{
			"isError": false,
			"content": []map[string]any{
				{"type": "text", "text": string(textJSON)},
			},
			"structuredContent": structuredVal,
		}
	}

	resBytes, err := json.Marshal(toolResult)
	if err != nil {
		return nil, marshalErr(err)
	}
	payload, err := json.Marshal(jsonRPCMessage{
		JSONRPC: "2.0",
		ID:      rawID,
		Result:  resBytes,
	})
	if err != nil {
		return nil, marshalErr(err)
	}
	return pkt(payload), nil
}

func (c *mcpCodec) EncodeResponse(ctx context.Context, env *message.Envelope, respErr error, spec *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	if c.proto != nil && c.proto.mode == ModeStdio {
		if entry := inFlightFromCtx(ctx); entry != nil && entry.cancelled.Load() {
			return &transport.Packet{
				Attrs: map[string]string{"http.skip_empty_write": "true"},
			}, nil
		}
	}

	callCh := c.proto.getHTTPCall(callIDFromCtx(ctx, env))
	wrapUpgraded := func(p *transport.Packet) *transport.Packet {
		if p == nil || callCh == nil || !callCh.isUpgraded() {
			return p
		}
		if p.Headers == nil {
			p.Headers = make(message.Metadata)
		}
		p.Headers.Set("content-type", "text/event-stream")
		p.Headers.Set("cache-control", "no-cache")
		if p.Attrs == nil {
			p.Attrs = make(map[string]string)
		}
		p.Attrs["http.status"] = "200"
		p.Attrs["http.framing"] = "sse"
		if p.Attrs["sse.event"] == "" {
			p.Attrs["sse.event"] = "message"
		}
		delete(p.Attrs, "http.skip_empty_write")
		return p
	}

	ser := c.payloadSerializer(reg)
	var rawID json.RawMessage
	var kind string
	headers := make(message.Metadata)
	if env != nil {
		if idStr := env.Meta.Get(HeaderJSONRPCID); idStr != "" && json.Valid([]byte(idStr)) {
			rawID = json.RawMessage(idStr)
		} else if cid := env.Meta.Get(peer.HeaderCorrelationID); cid != "" {
			if isJSONScalarID(cid) {
				rawID = json.RawMessage(cid)
			} else if b, err := json.Marshal(cid); err == nil {
				rawID = b
			}
		}
		kind = env.Meta.Get(HeaderMCPKind)
		if respErr == nil {
			if sid := env.Meta.Get(HeaderMCPSessionID); sid != "" {
				headers.Set(HeaderMCPSessionID, sid)
			}
		}
	}

	var ae *errors.Error
	if respErr != nil {
		ae = errors.From(respErr)
	}
	httpErrStatus, hasHTTPStatus := httpStatusDetail(ae)
	if !hasHTTPStatus && ae != nil && c.proto != nil && c.proto.mode == ModeStreamableHTTP && ae.Code == errors.CodeUnauthenticated {
		httpErrStatus = http.StatusUnauthorized
		hasHTTPStatus = true
	}
	_, hasRPCCode := rpcCodeDetail(ae)

	if colID := collectIDFromCtx(ctx, env); colID != "" {
		if respErr != nil {
			if col := c.proto.takeCollector(colID); col != nil {
				if len(rawID) == 0 && len(col.rawID) > 0 {
					rawID = col.rawID
				}
				if headers.Get(HeaderMCPSessionID) == "" && col.sessionID != "" {
					headers.Set(HeaderMCPSessionID, col.sessionID)
				}
				if !hasHTTPStatus && !hasRPCCode {
					headers.Set("content-type", "application/json")
					if callCh != nil {
						callCh.beginResponse()
					}
					outPkt, err := encodeToolResultPacket(rawID, headers, map[string]string{"http.status": "200"}, nil, nil, respErr)
					return wrapUpgraded(outPkt), err
				}
			}
		} else if col := c.proto.getCollector(colID); col != nil {
			return c.encodeCollectedItem(col, env, reg)
		}
	}

	if len(rawID) == 0 {
		rawID = json.RawMessage("null")
	}

	if respErr == nil && spec != nil && spec.Operation != nil && spec.Operation.Pattern == contract.PatternServerStream {
		headers.Set("content-type", "text/event-stream")
		headers.Set("cache-control", "no-cache")
		attrs := map[string]string{
			"http.status":  "200",
			"http.framing": "sse",
		}
		if kind == kindSSEOpen {
			attrs["mcp.sse_open"] = "true"
			return &transport.Packet{
				Headers: headers,
				Attrs:   attrs,
			}, nil
		}
		evName := "message"
		if env != nil {
			if ev := env.Meta.Get("sse.event"); ev != "" {
				evName = ev
			}
			if id := env.Meta.Get("sse.id"); id != "" {
				attrs["sse.id"] = id
			}
		}
		attrs["sse.event"] = evName
		var payload []byte
		if env != nil {
			switch b := env.Body.(type) {
			case json.RawMessage:
				payload = bytes.Clone(b)
			case []byte:
				if json.Valid(b) {
					payload = bytes.Clone(b)
				} else {
					var err error
					payload, err = ser.Marshal(b)
					if err != nil {
						return nil, err
					}
				}
			case nil:
				if len(env.Raw) > 0 {
					payload = bytes.Clone(env.Raw)
				}
			default:
				var err error
				payload, err = ser.Marshal(b)
				if err != nil {
					return nil, err
				}
			}
		}
		return &transport.Packet{
			Headers: headers,
			Attrs:   attrs,
			Payload: payload,
		}, nil
	}

	if !hasHTTPStatus {
		if kind == "session_deleted" {
			return &transport.Packet{
				Headers: headers,
				Attrs: map[string]string{
					"http.status":           strconv.Itoa(http.StatusNoContent),
					"http.skip_empty_write": "true",
				},
			}, nil
		}
		if kind == "notification_ack" || (env != nil && env.Meta.Get(peer.HeaderCorrelationID) == notificationCorrelationID) {
			return &transport.Packet{
				Headers: headers,
				Attrs: map[string]string{
					"http.status":           "202",
					"http.skip_empty_write": "true",
				},
			}, nil
		}
	}

	headers.Set("content-type", "application/json")
	attrs := map[string]string{"http.status": "200"}
	if hasHTTPStatus {
		attrs["http.status"] = strconv.Itoa(httpErrStatus)
		if httpErrStatus == http.StatusMethodNotAllowed {
			headers.Set("allow", "GET, POST, DELETE")
		}
	}
	pkt := func(payload []byte) *transport.Packet {
		return &transport.Packet{Headers: headers, Attrs: attrs, Payload: payload}
	}

	// Protocol-level failures (decode errors, transport HTTP errors), system and direct JSON-RPC
	// responses use JSON-RPC result/error objects.
	isProtocolErr := ae != nil && (hasHTTPStatus || hasRPCCode || (kind != "tool_call" && ae.Code == errors.CodeUnimplemented))
	if isProtocolErr || kind == kindRPCError || kind == "system" || kind == "raw_rpc" || (env != nil && env.Service == InternalService) {
		if callCh != nil {
			callCh.beginResponse()
		}
		if ae != nil {
			payload, err := encodeRPCError(rawID, jsonRPCCodeFor(env, ae), ae)
			if err != nil {
				return nil, err
			}
			return wrapUpgraded(pkt(payload)), nil
		}
		resBytes := json.RawMessage(`{}`)
		if env != nil && env.Body != nil {
			b, err := ser.Marshal(env.Body)
			if err != nil {
				payload, encErr := encodeRPCError(rawID, rpcInternalError, marshalErr(err))
				if encErr != nil {
					return nil, encErr
				}
				return wrapUpgraded(pkt(payload)), nil
			}
			if json.Valid(b) {
				resBytes = b
			} else {
				jb, err := json.Marshal(b)
				if err != nil {
					return nil, marshalErr(err)
				}
				resBytes = jb
			}
		}
		payload, err := json.Marshal(jsonRPCMessage{JSONRPC: "2.0", ID: rawID, Result: resBytes})
		if err != nil {
			return nil, marshalErr(err)
		}
		return wrapUpgraded(pkt(payload)), nil
	}

	// MCP tools/call result wrapping (both success and tool-execution error).
	if callCh != nil {
		callCh.beginResponse()
	}
	var bodyVal any
	if env != nil {
		bodyVal = env.Body
	}
	var textJSON []byte
	var structuredVal any = bodyVal
	if respErr == nil {
		b, err := ser.Marshal(bodyVal)
		if err != nil {
			respErr = marshalErr(err)
		} else {
			textJSON = b
			if json.Valid(b) {
				structuredVal = json.RawMessage(b)
			}
		}
	}
	outPkt, err := encodeToolResultPacket(rawID, headers, attrs, textJSON, structuredVal, respErr)
	return wrapUpgraded(outPkt), err
}

func (c *mcpCodec) EncodeStreamEnd(ctx context.Context, _ transport.PacketStream, headWritten bool, streamErr error, spec *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	if c.proto != nil && c.proto.mode == ModeStdio {
		if entry := inFlightFromCtx(ctx); entry != nil && entry.cancelled.Load() {
			if colID := collectIDFromCtx(ctx, nil); colID != "" {
				c.proto.takeCollector(colID)
			}
			return &transport.Packet{
				Attrs: map[string]string{"http.skip_empty_write": "true"},
			}, nil
		}
	}
	if colID := collectIDFromCtx(ctx, nil); colID != "" {
		if col := c.proto.takeCollector(colID); col != nil {
			if streamErr != nil {
				ae := errors.From(streamErr)
				_, hasHTTPStatus := httpStatusDetail(ae)
				if !hasHTTPStatus && c.proto != nil && c.proto.mode == ModeStreamableHTTP && ae.Code == errors.CodeUnauthenticated {
					hasHTTPStatus = true
				}
				_, hasRPCCode := rpcCodeDetail(ae)
				if hasHTTPStatus || hasRPCCode {
					meta := make(message.Metadata)
					if len(col.rawID) > 0 {
						meta.Set(HeaderJSONRPCID, string(col.rawID))
					}
					if col.sessionID != "" {
						meta.Set(HeaderMCPSessionID, col.sessionID)
					}
					if callID := callIDFromCtx(ctx, nil); callID != "" {
						meta.Set(headerMCPCallID, callID)
					}
					return c.EncodeResponse(ctx, &message.Envelope{Meta: meta}, streamErr, spec, reg)
				}
			}
			outPkt, err := c.encodeCollectedToolResult(col, streamErr)
			if outPkt != nil {
				if callCh := c.proto.getHTTPCall(callIDFromCtx(ctx, nil)); callCh != nil && callCh.beginResponse() {
					if outPkt.Headers == nil {
						outPkt.Headers = make(message.Metadata)
					}
					outPkt.Headers.Set("content-type", "text/event-stream")
					outPkt.Headers.Set("cache-control", "no-cache")
					if outPkt.Attrs == nil {
						outPkt.Attrs = make(map[string]string)
					}
					outPkt.Attrs["http.status"] = "200"
					outPkt.Attrs["http.framing"] = "sse"
					outPkt.Attrs["sse.event"] = "message"
				}
			}
			return outPkt, err
		}
	}
	if streamErr == nil {
		return nil, nil
	}
	if !headWritten {
		return c.EncodeResponse(ctx, nil, streamErr, spec, reg)
	}
	return nil, nil
}

// jsonRPCCodeFor selects the JSON-RPC error code: an explicit code recorded
// while decoding wins; otherwise it is derived from the canonical code.
func jsonRPCCodeFor(env *message.Envelope, ae *errors.Error) int {
	if code, ok := rpcCodeDetail(ae); ok {
		return code
	}
	if env != nil {
		if raw := env.Meta.Get(HeaderMCPRPCCode); raw != "" {
			if n, err := strconv.Atoi(raw); err == nil {
				return n
			}
		}
	}
	switch ae.Code {
	case errors.CodeUnimplemented:
		return rpcMethodNotFound
	case errors.CodeInvalidArgument:
		return rpcInvalidParams
	default:
		return rpcInternalError
	}
}

// rpcCodeDetail extracts the JSON-RPC code attached by DecodeRequest.
func rpcCodeDetail(ae *errors.Error) (int, bool) {
	if ae == nil {
		return 0, false
	}
	for _, d := range ae.Details {
		if d.Type != detailRPCCode {
			continue
		}
		// The code travels in Value: Detail.Debug is stripped by core's
		// wire-error sanitization.
		if n, err := strconv.Atoi(string(d.Value)); err == nil {
			return n, true
		}
		switch v := d.Debug["code"].(type) {
		case int:
			return v, true
		case float64:
			return int(v), true
		}
	}
	return 0, false
}

func encodeRPCError(id json.RawMessage, code int, ae *errors.Error) ([]byte, error) {
	data := map[string]any{"code": ae.Code.String(), "remediation": ae.Remediation}
	for k, v := range rpcDataDetail(ae) {
		data[k] = v
	}
	b, err := json.Marshal(jsonRPCMessage{
		JSONRPC: "2.0",
		ID:      id,
		Error: &jsonRPCError{
			Code:    code,
			Message: ae.Message,
			Data:    data,
		},
	})
	if err != nil {
		return nil, marshalErr(err)
	}
	return b, nil
}

func marshalErr(err error) *errors.Error {
	return errors.Wrap(errors.CodeInternal, "failed to marshal MCP JSON-RPC message", err).WithDomain(errors.DomainProtocol)
}

// newSessionID returns a 128-bit cryptographically random hex session id.
func newSessionID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", errors.Wrap(errors.CodeInternal, "failed to generate MCP session id", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// isInternalMeta reports Argos/MCP-internal metadata keys that must never be
// sent as HTTP request headers.
func isInternalMeta(k string) bool {
	k = strings.ToLower(k)
	return strings.HasPrefix(k, "x-argos-") || strings.HasPrefix(k, "x-mcp-")
}

func isJSONContentType(ct string) bool {
	base, _, _ := strings.Cut(ct, ";")
	mt := strings.ToLower(strings.TrimSpace(base))
	return mt == "application/json" || strings.HasSuffix(mt, "+json")
}

func (c *mcpCodec) EncodeRequest(_ context.Context, env *message.Envelope, spec *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	if env == nil {
		return nil, errors.New(errors.CodeInvalidArgument, "mcp: nil request envelope").WithDomain(errors.DomainProtocol)
	}
	ser := c.payloadSerializer(reg)

	var idRaw json.RawMessage
	cid := env.Meta.Get(peer.HeaderCorrelationID)
	idStr := env.Meta.Get(HeaderJSONRPCID)
	if idStr != "" && !json.Valid([]byte(idStr)) {
		idStr = ""
	}
	if cid != "" && cid != notificationCorrelationID {
		// When core/peer registers a correlation ID in its Correlator, the wire
		// JSON-RPC id MUST normalize back to cid so concurrent Peer calls match.
		if idStr != "" && (normalizeID(json.RawMessage(idStr)) == cid || peerRespID(json.RawMessage(idStr)) == cid) {
			idRaw = json.RawMessage(idStr)
		} else {
			b, err := json.Marshal(cid)
			if err != nil {
				return nil, marshalErr(err)
			}
			idRaw = b
		}
	} else if idStr != "" {
		idRaw = json.RawMessage(idStr)
	} else if env.Pattern != message.PatternOneWay && cid != notificationCorrelationID {
		var seq uint64 = 1
		if c.proto != nil {
			seq = c.proto.nextReqID.Add(1)
		}
		b, err := json.Marshal("argos-" + strconv.FormatUint(seq, 10))
		if err != nil {
			return nil, marshalErr(err)
		}
		idRaw = b
	}

	var encodedBody json.RawMessage
	if env.Body != nil {
		b, err := ser.Marshal(env.Body)
		if err != nil {
			return nil, err
		}
		if json.Valid(b) {
			encodedBody = b
		} else {
			jb, err := json.Marshal(b)
			if err != nil {
				return nil, marshalErr(err)
			}
			encodedBody = jb
		}
	}

	method := env.Method
	var paramBytes json.RawMessage

	if env.Service == InternalService {
		method = env.Method
		paramBytes = encodedBody
	} else if env.Service != "" {
		// Wrap as MCP tools/call unless explicitly marked raw_rpc.
		if env.Meta.Get(HeaderMCPKind) != "raw_rpc" {
			toolName := strings.ReplaceAll(strings.TrimPrefix(env.Service, "/")+"."+env.Method, "/", ".")
			if spec != nil && spec.Operation != nil && spec.Operation.Tool.Name != "" {
				toolName = spec.Operation.Tool.Name
			}
			method = "tools/call"
			var argVal any
			if len(encodedBody) > 0 {
				argVal = encodedBody
			}
			pb, err := json.Marshal(map[string]any{
				"name":      toolName,
				"arguments": argVal,
			})
			if err != nil {
				return nil, marshalErr(err)
			}
			paramBytes = pb
		} else {
			method = env.Service + "/" + env.Method
			paramBytes = encodedBody
		}
	} else {
		paramBytes = encodedBody
	}

	wireBytes, err := json.Marshal(jsonRPCMessage{
		JSONRPC: "2.0",
		ID:      idRaw,
		Method:  method,
		Params:  paramBytes,
	})
	if err != nil {
		return nil, marshalErr(err)
	}
	if len(idRaw) > 0 {
		c.proto.recordPendingMethod(normalizeID(idRaw), method)
	}

	// Internal routing metadata travels in the JSON-RPC body, never as HTTP
	// headers (mcp-session-id and application headers are preserved).
	headers := make(message.Metadata, len(env.Meta))
	for k, vals := range env.Meta {
		if isInternalMeta(k) {
			continue
		}
		headers[k] = append([]string(nil), vals...)
	}
	headers.Set("content-type", "application/json")
	headers.Set("accept", "application/json, text/event-stream")
	attrs := map[string]string{
		"http.method": http.MethodPost,
		"http.path":   "/mcp",
	}
	if c.proto != nil && c.proto.mode == ModeStdio {
		attrs["argos.keep_open"] = "true"
	}
	return &transport.Packet{
		Headers: headers,
		Attrs:   attrs,
		Payload: wireBytes,
	}, nil
}

func (c *mcpCodec) DecodeResponse(_ context.Context, ps transport.PacketStream, pkt *transport.Packet, spec *contract.OperationSpec, reg *codec.Registry) (*message.Envelope, error) {
	if pkt == nil {
		return nil, errors.New(errors.CodeInternal, "mcp: nil response packet").WithDomain(errors.DomainProtocol)
	}
	ser := c.payloadSerializer(reg)
	var msg jsonRPCMessage
	if err := json.Unmarshal(pkt.Payload, &msg); err != nil {
		return nil, errors.Wrap(errors.CodeInternal, "invalid MCP response JSON", err).WithDomain(errors.DomainProtocol)
	}
	if msg.Error != nil {
		code, rem := decodeRPCErrorCode(msg.Error)
		return nil, errors.New(code, msg.Error.Message).WithDomain(errors.DomainProtocol).WithRemediation(rem)
	}

	respMeta := message.EnsureMetadata(pkt.Headers.Clone())
	if ps != nil {
		for k, vals := range ps.Head().Headers {
			respMeta.Set(k, vals...)
		}
	}

	trackedMethod, tracked := c.proto.popPendingMethod(normalizeID(msg.ID))
	isToolCall := false
	if tracked {
		isToolCall = trackedMethod == "tools/call"
	} else if spec != nil && spec.Operation != nil && spec.Operation.Service != "" && spec.Operation.Service != InternalService {
		isToolCall = true
	}

	var callRes struct {
		IsError           bool            `json:"isError"`
		StructuredContent json.RawMessage `json:"structuredContent"`
		Content           []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	if isToolCall && json.Unmarshal(msg.Result, &callRes) == nil && (callRes.IsError || len(callRes.StructuredContent) > 0 || len(callRes.Content) > 0) {
		sc := bytes.TrimSpace(callRes.StructuredContent)
		hasStructured := len(sc) > 0 && string(sc) != "null"

		if callRes.IsError {
			var errMap map[string]any
			if hasStructured {
				_ = json.Unmarshal(sc, &errMap)
			} else if len(callRes.Content) > 0 && callRes.Content[0].Text != "" {
				_ = json.Unmarshal([]byte(callRes.Content[0].Text), &errMap)
			}
			code := errors.CodeInternal
			if cs, ok := errMap["code"].(string); ok {
				if parsed, ok := errors.ParseCode(cs); ok && parsed != errors.CodeOK {
					code = parsed
				}
			}
			msgTxt, _ := errMap["message"].(string)
			if msgTxt == "" && len(callRes.Content) > 0 {
				msgTxt = callRes.Content[0].Text
			}
			if msgTxt == "" {
				msgTxt = "MCP tool returned an error"
			}
			rem, _ := errMap["remediation"].(string)
			return nil, errors.New(code, msgTxt).WithRemediation(rem)
		}

		var rawBody []byte
		if hasStructured {
			rawBody = sc
		} else if len(callRes.Content) > 0 && callRes.Content[0].Text != "" {
			rawBody = []byte(callRes.Content[0].Text)
		}

		var body any
		if spec != nil && spec.NewResponse != nil {
			target := spec.NewResponse()
			if len(rawBody) > 0 {
				if err := ser.Unmarshal(rawBody, target); err != nil {
					return nil, wrapDecodeErr(err)
				}
			}
			body = target
		} else if len(rawBody) > 0 {
			var m map[string]any
			if err := ser.Unmarshal(rawBody, &m); err == nil {
				body = m
			} else {
				var v any
				if err2 := ser.Unmarshal(rawBody, &v); err2 == nil {
					body = v
				} else if !hasStructured && len(callRes.Content) > 0 {
					body = callRes.Content[0].Text
				} else {
					return nil, wrapDecodeErr(err)
				}
			}
		}
		return &message.Envelope{Body: body, Meta: respMeta}, nil
	}

	var body any
	resTrim := bytes.TrimSpace(msg.Result)
	if len(resTrim) == 0 && msg.Method != "" {
		// Server-pushed JSON-RPC notification over GET /mcp SSE stream.
		svc, meth := splitMethod(msg.Method)
		paramsTrim := bytes.TrimSpace(msg.Params)
		if len(paramsTrim) > 0 && string(paramsTrim) != "null" {
			if spec != nil && spec.NewResponse != nil {
				target := spec.NewResponse()
				if err := ser.Unmarshal(paramsTrim, target); err != nil {
					return nil, wrapDecodeErr(err)
				}
				body = target
			} else {
				var m map[string]any
				if err := ser.Unmarshal(paramsTrim, &m); err != nil {
					return nil, wrapDecodeErr(err)
				}
				body = m
			}
		}
		if ev := pkt.Attrs["sse.event"]; ev != "" {
			respMeta.Set("sse.event", ev)
		}
		if id := pkt.Attrs["sse.id"]; id != "" {
			respMeta.Set("sse.id", id)
		}
		return &message.Envelope{
			Service: svc,
			Method:  meth,
			Pattern: message.PatternServerStream,
			Body:    body,
			Raw:     msg.Params,
			Meta:    respMeta,
		}, nil
	}
	if len(resTrim) > 0 && string(resTrim) != "null" {
		if spec != nil && spec.NewResponse != nil {
			target := spec.NewResponse()
			if err := ser.Unmarshal(resTrim, target); err != nil {
				return nil, wrapDecodeErr(err)
			}
			body = target
		} else {
			var m map[string]any
			if err := ser.Unmarshal(resTrim, &m); err != nil {
				return nil, wrapDecodeErr(err)
			}
			body = m
		}
	}
	return &message.Envelope{Body: body, Meta: respMeta}, nil
}

func wrapDecodeErr(err error) error {
	if err == nil {
		return nil
	}
	ae := errors.From(err)
	if ae.Code == errors.CodeUnknown {
		return errors.Wrap(errors.CodeInvalidArgument, "failed to decode MCP tool response payload", err).
			WithDomain(errors.DomainProtocol)
	}
	return ae
}

var _ transport.ByteStreamFramer = (*httpMCPFramer)(nil)

type httpMCPFramer struct {
	wb *wholebody.Framer
}

func (f *httpMCPFramer) Name() string { return "mcp-http" }

func (f *httpMCPFramer) ReadPacket(r io.Reader, maxBytes int) (*transport.Packet, error) {
	return f.wb.ReadPacket(r, maxBytes)
}

func (f *httpMCPFramer) ReadByteStreamPacket(bs transport.ByteStream, maxBytes int) (*transport.Packet, error) {
	ct := strings.ToLower(strings.TrimSpace(bs.Head().Headers.Get("content-type")))
	if strings.HasPrefix(ct, "text/event-stream") {
		return (sse.Framer{}).ReadByteStreamPacket(bs, maxBytes)
	}
	if f.wb == nil {
		f.wb = wholebody.New()
	}
	return f.wb.ReadPacket(bs.Reader(), maxBytes)
}

func (f *httpMCPFramer) WritePacket(w io.Writer, pkt *transport.Packet, maxBytes int) error {
	if pkt != nil && pkt.Attrs["mcp.sse_open"] == "true" {
		return nil
	}
	if pkt != nil && pkt.Attrs["http.framing"] == "sse" {
		return sse.Framer{}.WritePacket(w, pkt, maxBytes)
	}
	return f.wb.WritePacket(w, pkt, maxBytes)
}

var _ transport.ByteStreamFramer = (*mcpSSEFramer)(nil)

type mcpSSEFramer struct {
	sse.Framer
	wb *wholebody.Framer
}

func (f *mcpSSEFramer) ReadByteStreamPacket(bs transport.ByteStream, maxBytes int) (*transport.Packet, error) {
	head := bs.Head()
	rawStatus := strings.TrimSpace(head.Attrs["http.status"])
	ct := strings.ToLower(strings.TrimSpace(head.Headers.Get("content-type")))
	if (rawStatus != "" && rawStatus != "200") || (ct != "" && !strings.HasPrefix(ct, "text/event-stream")) {
		if f.wb == nil {
			f.wb = wholebody.New()
		}
		return f.wb.ReadPacket(bs.Reader(), maxBytes)
	}
	return f.Framer.ReadByteStreamPacket(bs, maxBytes)
}

func (f *mcpSSEFramer) WritePacket(w io.Writer, pkt *transport.Packet, maxBytes int) error {
	if pkt != nil && pkt.Attrs["mcp.sse_open"] == "true" {
		return nil
	}
	if pkt != nil && pkt.Attrs["http.framing"] != "sse" &&
		strings.HasPrefix(strings.ToLower(strings.TrimSpace(pkt.Headers.Get("content-type"))), "application/json") {
		if f.wb == nil {
			f.wb = wholebody.New()
		}
		return f.wb.WritePacket(w, pkt, maxBytes)
	}
	return f.Framer.WritePacket(w, pkt, maxBytes)
}

func acceptsEventStream(values []string) bool {
	hasExplicit := false
	for _, rawVal := range values {
		if strings.TrimSpace(rawVal) == "" {
			continue
		}
		hasExplicit = true
		for part := range strings.SplitSeq(rawVal, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			mediaRange, params, _ := strings.Cut(part, ";")
			mr := strings.ToLower(strings.TrimSpace(mediaRange))
			qZero := false
			for param := range strings.SplitSeq(params, ";") {
				k, v, ok := strings.Cut(param, "=")
				if !ok {
					continue
				}
				if strings.EqualFold(strings.TrimSpace(k), "q") {
					if q, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil && q <= 0 {
						qZero = true
					}
				}
			}
			if qZero {
				continue
			}
			if mr == "text/event-stream" || mr == "*/*" || mr == "text/*" {
				return true
			}
		}
	}
	return !hasExplicit
}

func toolNameForOp(op *contract.Operation) string {
	if op.Tool.Name != "" {
		return op.Tool.Name
	}
	return strings.ReplaceAll(op.FullMethod(), "/", ".")
}

func resolveToolSpec(lookup contract.OperationLookup, name string) (*contract.OperationSpec, bool) {
	if lookup == nil {
		return nil, false
	}
	// Check exact "Service/Method" first.
	if svc, meth := splitMethod(name); svc != "" {
		if spec, ok := lookup.LookupOperation(svc, meth); ok {
			return spec, true
		}
	}
	// Check "pkg.Service.Method" dot format.
	if idx := strings.LastIndex(name, "."); idx > 0 && idx < len(name)-1 {
		if spec, ok := lookup.LookupOperation(name[:idx], name[idx+1:]); ok {
			return spec, true
		}
	}
	// Fallback scan for custom Tool.Name aliases if lookup is *contract.Registry.
	if reg, ok := lookup.(*contract.Registry); ok {
		for _, spec := range reg.Operations() {
			if spec.Operation != nil && toolNameForOp(spec.Operation) == name {
				return spec, true
			}
		}
	}
	return nil, false
}

func splitMethod(m string) (string, string) {
	idx := strings.LastIndex(m, "/")
	if idx <= 0 || idx >= len(m)-1 {
		return "", m
	}
	return m[:idx], m[idx+1:]
}

// decodeRPCErrorCode maps a JSON-RPC error back to a canonical code,
// preferring the Argos code carried in error.data.
func decodeRPCErrorCode(e *jsonRPCError) (errors.Code, string) {
	var rem string
	if m, ok := e.Data.(map[string]any); ok {
		rem, _ = m["remediation"].(string)
		if cs, ok := m["code"].(string); ok {
			if c, ok := errors.ParseCode(cs); ok && c != errors.CodeOK {
				return c, rem
			}
		}
	}
	switch e.Code {
	case rpcParseError, rpcInvalidRequest, rpcInvalidParams:
		return errors.CodeInvalidArgument, rem
	case rpcMethodNotFound:
		return errors.CodeUnimplemented, rem
	default:
		return errors.CodeInternal, rem
	}
}

// rawIDString returns the compact raw JSON text of a JSON-RPC id ("" for
// absent or null ids).
func rawIDString(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return ""
	}
	return trimmed
}

// isJSONScalarID reports whether s is a JSON string or number literal (the
// raw form of a JSON-RPC id).
func isJSONScalarID(s string) bool {
	var v any
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		return false
	}
	switch v.(type) {
	case string, float64:
		return true
	}
	return false
}

func normalizeID(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return "s:" + s
	}
	return "n:" + trimmed
}

// isValidRequestID reports whether a present JSON-RPC request id is a string,
// number or null, the only id types JSON-RPC 2.0 allows.
func isValidRequestID(raw json.RawMessage) bool {
	trimmed := strings.TrimSpace(string(raw))
	return trimmed == "null" || isJSONScalarID(trimmed)
}

func httpStatusDetail(ae *errors.Error) (int, bool) {
	if ae == nil {
		return 0, false
	}
	for _, d := range ae.Details {
		if d.Type != detailHTTPStatus {
			continue
		}
		if n, err := strconv.Atoi(string(d.Value)); err == nil && n >= 100 && n <= 599 {
			return n, true
		}
	}
	return 0, false
}

func normalizeOrigin(origin string) string {
	s := strings.TrimSpace(origin)
	if s == "" {
		return ""
	}
	if s == "*" {
		return "*"
	}
	u, err := url.Parse(s)
	if err != nil || u.Scheme == "" || u.Host == "" || u.User != nil {
		return ""
	}
	return strings.ToLower(u.Scheme) + "://" + strings.ToLower(u.Host)
}

// validateOrigin enforces the Streamable HTTP Origin policy (DNS-rebinding protection).
// Requests without an Origin header (non-browser clients) are allowed.
// When WithAllowedOrigins is set, Origin must match an allowed entry (or "*").
// Otherwise, loopback Host headers allow loopback Origins on any port, while
// non-loopback Host headers enforce strict same-origin (matching request TLS scheme
// and Host header).
func (p *Protocol) validateOrigin(head transport.StreamHead, meta message.Metadata) *errors.Error {
	origin := strings.TrimSpace(meta.Get("origin"))
	if origin == "" {
		return nil
	}
	norm := normalizeOrigin(origin)
	if len(p.allowedOrigins) > 0 {
		for _, allowed := range p.allowedOrigins {
			if allowed == "*" || (norm != "" && norm == allowed) {
				return nil
			}
		}
		return errors.Newf(errors.CodePermissionDenied, "origin %q is not allowed", origin).
			WithRemediation("Add the caller origin via mcp.WithAllowedOrigins(...).")
	}

	u, err := url.Parse(origin)
	if err != nil || u.Host == "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return errors.Newf(errors.CodePermissionDenied, "invalid origin %q", origin).
			WithRemediation("Provide a valid http/https Origin or configure mcp.WithAllowedOrigins(...).")
	}
	originScheme := strings.ToLower(u.Scheme)
	if originScheme != "http" && originScheme != "https" {
		return errors.Newf(errors.CodePermissionDenied, "origin %q scheme is not allowed", origin).
			WithRemediation("Use an http or https Origin or configure mcp.WithAllowedOrigins(...).")
	}

	hostHdr := strings.TrimSpace(meta.Get("host"))
	if hostHdr == "" {
		hostHdr = strings.TrimSpace(head.Headers.Get("host"))
	}
	localAddr := head.Attrs["local_addr"]
	remoteAddr := head.Attrs["remote_addr"]
	if isLoopbackHost(hostHdr) || (hostHdr == "" && (isLoopbackHost(localAddr) || isLoopbackHost(remoteAddr))) {
		if !isLoopbackName(u.Hostname()) {
			return errors.Newf(errors.CodePermissionDenied, "non-local origin %q rejected on loopback MCP server", origin).
				WithRemediation("Use a local origin or configure mcp.WithAllowedOrigins(...).")
		}
		return nil
	}

	if hostHdr == "" {
		return errors.Newf(errors.CodePermissionDenied, "origin %q rejected without Host header", origin).
			WithRemediation("Include a matching Host header or configure mcp.WithAllowedOrigins(...).")
	}
	expectedScheme := "http"
	if strings.EqualFold(head.Scheme, "https") {
		expectedScheme = "https"
	}
	if originScheme != expectedScheme || !strings.EqualFold(u.Host, hostHdr) {
		return errors.Newf(errors.CodePermissionDenied, "cross-origin request %q rejected for host %q", origin, hostHdr).
			WithRemediation("Use a same-origin request or configure mcp.WithAllowedOrigins(...).")
	}
	return nil
}

func isLoopbackHost(hostPort string) bool {
	s := strings.TrimSpace(hostPort)
	if s == "" {
		return false
	}
	host := s
	if h, _, err := net.SplitHostPort(s); err == nil {
		host = h
	} else {
		host = strings.Trim(s, "[]")
	}
	return isLoopbackName(host)
}

func isLoopbackName(host string) bool {
	h := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	if h == "" {
		return false
	}
	if h == "localhost" || strings.HasSuffix(h, ".localhost") {
		return true
	}
	if ip := net.ParseIP(h); ip != nil {
		return ip.IsLoopback()
	}
	return false
}
