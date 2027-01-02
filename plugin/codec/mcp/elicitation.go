package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/peer"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/transport"
)

const (
	// Supported MCP protocol versions ordered newest-first.
	MCPProtocolVersion20250326 = "2025-03-26"
	MCPProtocolVersion20250618 = "2025-06-18"
	MCPProtocolVersion20251125 = "2025-11-25"

	// HeaderMCPProtocolVersion carries the negotiated MCP protocol version on Streamable HTTP requests.
	HeaderMCPProtocolVersion = "mcp-protocol-version"

	// ElicitationMethod is the server-to-client JSON-RPC method for MCP elicitation.
	ElicitationMethod = "elicitation/create"
	// ElicitationCompleteMethod notifies the client that an out-of-band URL elicitation completed.
	ElicitationCompleteMethod = "notifications/elicitation/complete"
	// CancelledNotificationMethod cancels an in-flight JSON-RPC request bidirectionally.
	CancelledNotificationMethod = "notifications/cancelled"
	// ToolsListChangedMethod notifies clients that the exposed tool list changed.
	ToolsListChangedMethod = "notifications/tools/list_changed"

	// RPCURLElicitationRequiredCode is the MCP JSON-RPC error code requiring URL-mode elicitation.
	RPCURLElicitationRequiredCode = -32042

	// DefaultMaxPendingServerRequests bounds concurrent outbound server-to-client requests per session.
	DefaultMaxPendingServerRequests = 256

	// headerMCPCallID links an inbound Streamable HTTP POST request to its active httpCallChannel.
	// It uses the "x-mcp-" prefix so isInternalMeta strips it before writing HTTP headers.
	headerMCPCallID = "x-mcp-call-id"

	// detailRPCData carries structured JSON error.data merged into JSON-RPC error responses.
	detailRPCData = "argos.mcp/jsonrpc-data"

	// serverReqIDPrefix distinguishes server-initiated RequestClient IDs from Peer.Invoke IDs ("p-*").
	serverReqIDPrefix = "argos-srv-"

	cancelWriteTimeout = 2 * time.Second
)

const supportedProtocolVersionsList = MCPProtocolVersion20251125 + ", " + MCPProtocolVersion20250618 + ", " + MCPProtocolVersion20250326

func isSupportedProtocolVersion(v string) bool {
	switch v {
	case MCPProtocolVersion20251125, MCPProtocolVersion20250618, MCPProtocolVersion20250326:
		return true
	default:
		return false
	}
}

func negotiateProtocolVersion(requested string) string {
	req := strings.TrimSpace(requested)
	if isSupportedProtocolVersion(req) {
		return req
	}
	return MCPProtocolVersion
}

// ClientInfo describes the MCP client identity reported during initialize.
type ClientInfo struct {
	Name    string `json:"name,omitempty"`
	Title   string `json:"title,omitempty"`
	Version string `json:"version,omitempty"`
}

// ElicitationCapability describes client support for MCP elicitation modes.
type ElicitationCapability struct {
	Supported bool
	Form      bool
	URL       bool
}

// ClientCapabilities summarizes the capabilities declared by the MCP client during initialize.
type ClientCapabilities struct {
	Elicitation      ElicitationCapability
	Sampling         bool
	Roots            bool
	RootsListChanged bool
	Raw              map[string]any
}

// SessionInfo exposes read-only negotiated MCP session metadata.
type SessionInfo struct {
	ID              string
	ProtocolVersion string
	ClientInfo      ClientInfo
	Capabilities    ClientCapabilities
	Mode            Mode
}

// ElicitationMode identifies the interaction mode for an elicitation/create request.
type ElicitationMode string

const (
	ElicitationModeForm ElicitationMode = "form"
	ElicitationModeURL  ElicitationMode = "url"
)

// ElicitationAction identifies the user's response action to an elicitation request.
type ElicitationAction string

const (
	ElicitationActionAccept  ElicitationAction = "accept"
	ElicitationActionDecline ElicitationAction = "decline"
	ElicitationActionCancel  ElicitationAction = "cancel"
)

// ElicitationRequest defines parameters for a server-to-client elicitation/create call.
type ElicitationRequest struct {
	Mode            ElicitationMode `json:"mode,omitempty"`
	Message         string          `json:"message"`
	RequestedSchema json.RawMessage `json:"requestedSchema,omitempty"`
	URL             string          `json:"url,omitempty"`
	ElicitationID   string          `json:"elicitationId,omitempty"`
}

// Validate checks mode-specific invariants for an ElicitationRequest.
func (r *ElicitationRequest) Validate() error {
	if r == nil {
		return errors.New(errors.CodeInvalidArgument, "elicitation request cannot be nil").WithDomain(errors.DomainProtocol)
	}
	if strings.TrimSpace(r.Message) == "" {
		return errors.New(errors.CodeInvalidArgument, "elicitation message must not be empty").WithDomain(errors.DomainProtocol)
	}
	mode := r.Mode
	if mode == "" {
		mode = ElicitationModeForm
	}
	switch mode {
	case ElicitationModeForm:
		if strings.TrimSpace(r.URL) != "" || strings.TrimSpace(r.ElicitationID) != "" {
			return errors.New(errors.CodeInvalidArgument, "form mode elicitation must not specify url or elicitationId").WithDomain(errors.DomainProtocol)
		}
		if len(bytes.TrimSpace(r.RequestedSchema)) > 0 {
			var schemaObj map[string]any
			if err := json.Unmarshal(r.RequestedSchema, &schemaObj); err != nil || schemaObj == nil {
				return errors.New(errors.CodeInvalidArgument, "elicitation requestedSchema must be a valid JSON object").WithDomain(errors.DomainProtocol)
			}
			if typ, _ := schemaObj["type"].(string); typ != "object" {
				return errors.New(errors.CodeInvalidArgument, `elicitation requestedSchema must have "type": "object"`).WithDomain(errors.DomainProtocol)
			}
		}
		return nil
	case ElicitationModeURL:
		if strings.TrimSpace(r.ElicitationID) == "" {
			return errors.New(errors.CodeInvalidArgument, "url mode elicitation requires a non-empty elicitationId").WithDomain(errors.DomainProtocol)
		}
		if len(bytes.TrimSpace(r.RequestedSchema)) > 0 {
			return errors.New(errors.CodeInvalidArgument, "url mode elicitation must not specify requestedSchema").WithDomain(errors.DomainProtocol)
		}
		u, err := url.Parse(strings.TrimSpace(r.URL))
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return errors.New(errors.CodeInvalidArgument, "url mode elicitation requires a valid http or https URL").WithDomain(errors.DomainProtocol)
		}
		return nil
	default:
		return errors.Newf(errors.CodeInvalidArgument, "unsupported elicitation mode %q", r.Mode).WithDomain(errors.DomainProtocol)
	}
}

// ElicitationResult carries the client's response to an elicitation/create request.
type ElicitationResult struct {
	Action  ElicitationAction `json:"action"`
	Content map[string]any    `json:"content,omitempty"`
}

// URLElicitationRequiredError builds a canonical *errors.Error carrying JSON-RPC code
// -32042 (URL_ELICITATION_REQUIRED) and data.elicitations per MCP 2025-11-25.
func URLElicitationRequiredError(msg string, elicitations ...ElicitationRequest) *errors.Error {
	wire := make([]ElicitationRequest, 0, len(elicitations))
	for _, el := range elicitations {
		cp := el
		cp.Mode = ElicitationModeURL
		wire = append(wire, cp)
	}
	dataBytes, _ := json.Marshal(map[string]any{"elicitations": wire})
	return errors.New(errors.CodeFailedPrecondition, msg).
		WithDomain(errors.DomainProtocol).
		WithDetails(
			errors.Detail{Type: detailRPCCode, Value: []byte(strconv.Itoa(RPCURLElicitationRequiredCode))},
			errors.Detail{Type: detailRPCData, Value: dataBytes},
		)
}

func parseInitParams(raw any) (protocolVersion string, info ClientInfo, caps ClientCapabilities) {
	if raw == nil {
		return "", ClientInfo{}, ClientCapabilities{}
	}
	var m map[string]any
	switch v := raw.(type) {
	case map[string]any:
		m = v
	case json.RawMessage:
		if len(bytes.TrimSpace(v)) == 0 {
			return "", ClientInfo{}, ClientCapabilities{}
		}
		_ = json.Unmarshal(v, &m)
	case []byte:
		if len(bytes.TrimSpace(v)) == 0 {
			return "", ClientInfo{}, ClientCapabilities{}
		}
		_ = json.Unmarshal(v, &m)
	}
	if m == nil {
		return "", ClientInfo{}, ClientCapabilities{}
	}
	if pv, ok := m["protocolVersion"].(string); ok {
		protocolVersion = strings.TrimSpace(pv)
	}
	if ci, ok := m["clientInfo"].(map[string]any); ok {
		info.Name, _ = ci["name"].(string)
		info.Title, _ = ci["title"].(string)
		info.Version, _ = ci["version"].(string)
	}
	if rawCaps, ok := m["capabilities"].(map[string]any); ok {
		caps = parseClientCapabilities(rawCaps)
	}
	return protocolVersion, info, caps
}

func parseClientCapabilities(raw map[string]any) ClientCapabilities {
	caps := ClientCapabilities{Raw: cloneAnyMap(raw)}
	if raw == nil {
		return caps
	}
	if elVal, present := raw["elicitation"]; present {
		if elMap, ok := elVal.(map[string]any); ok {
			caps.Elicitation.Supported = true
			if len(elMap) == 0 {
				// MCP 2025-11-25: empty object means form mode only.
				caps.Elicitation.Form = true
			} else {
				if v, ok := elMap["form"]; ok && v != nil {
					caps.Elicitation.Form = true
				}
				if v, ok := elMap["url"]; ok && v != nil {
					caps.Elicitation.URL = true
				}
			}
		}
	}
	if sVal, ok := raw["sampling"]; ok && sVal != nil {
		caps.Sampling = true
	}
	if rVal, ok := raw["roots"]; ok && rVal != nil {
		caps.Roots = true
		if rMap, ok := rVal.(map[string]any); ok {
			if lc, ok := rMap["listChanged"].(bool); ok {
				caps.RootsListChanged = lc
			}
		}
	}
	return caps
}

func cloneAnyMap(in map[string]any) map[string]any {
	if in == nil {
		return nil
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return maps.Clone(in)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return maps.Clone(in)
	}
	return out
}

func cloneClientCapabilities(in ClientCapabilities) ClientCapabilities {
	cp := in
	cp.Raw = cloneAnyMap(in.Raw)
	return cp
}

// WithToolsListChanged advertises tools.listChanged in initialize capabilities.
func WithToolsListChanged(enabled bool) Option {
	return func(p *Protocol) { p.toolsListChanged = enabled }
}

// WithClientInfo sets the MCP clientInfo advertised during stdio ClientHandshake.
func WithClientInfo(name, version string) Option {
	return func(p *Protocol) {
		p.clientInfo = ClientInfo{Name: name, Version: version}
	}
}

// WithClientCapabilities sets the MCP capabilities advertised during stdio ClientHandshake.
func WithClientCapabilities(caps map[string]any) Option {
	return func(p *Protocol) {
		p.clientCapabilities = cloneAnyMap(caps)
	}
}

// WithMaxPendingServerRequests limits concurrent outbound server-to-client requests per session.
func WithMaxPendingServerRequests(n int) Option {
	return func(p *Protocol) {
		if n > 0 {
			p.maxPendingServerReqs = n
		}
	}
}

type httpCallChannel struct {
	mu          sync.Mutex
	ps          transport.PacketStream
	sessionID   string
	acceptsSSE  bool
	upgradedSSE bool
	responding  bool
	stopCleanup func() bool
}

func (c *httpCallChannel) sendSSE(ctx context.Context, payload []byte) error {
	if c == nil {
		return errors.New(errors.CodeFailedPrecondition, "HTTP call channel unavailable").WithDomain(errors.DomainProtocol)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.responding {
		return errors.New(errors.CodeFailedPrecondition, "cannot emit server request after response has started").WithDomain(errors.DomainProtocol)
	}
	if !c.upgradedSSE {
		hdrs := message.Metadata{
			"content-type":  {"text/event-stream"},
			"cache-control": {"no-cache"},
		}
		if c.sessionID != "" {
			hdrs.Set(HeaderMCPSessionID, c.sessionID)
		}
		if err := c.ps.WriteHead(ctx, transport.StreamHead{
			Headers: hdrs,
			Attrs: map[string]string{
				"http.status":  "200",
				"http.framing": "sse",
			},
		}); err != nil {
			return err
		}
		c.upgradedSSE = true
	}
	return c.ps.WritePacket(ctx, &transport.Packet{
		Headers: message.Metadata{"content-type": {"text/event-stream"}},
		Attrs: map[string]string{
			"http.status":  "200",
			"http.framing": "sse",
			"sse.event":    "message",
		},
		Payload: payload,
	})
}

func (c *httpCallChannel) beginResponse() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.responding = true
	return c.upgradedSSE
}

func (c *httpCallChannel) isUpgraded() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.upgradedSSE
}

func (p *Protocol) putHTTPCall(callID string, ch *httpCallChannel) {
	if p == nil || callID == "" || ch == nil {
		return
	}
	p.httpCallsMu.Lock()
	if p.httpCalls == nil {
		p.httpCalls = make(map[string]*httpCallChannel)
	}
	p.httpCalls[callID] = ch
	p.httpCallsMu.Unlock()
}

func (p *Protocol) getHTTPCall(callID string) *httpCallChannel {
	if p == nil || callID == "" {
		return nil
	}
	p.httpCallsMu.Lock()
	ch := p.httpCalls[callID]
	p.httpCallsMu.Unlock()
	return ch
}

func (p *Protocol) deleteHTTPCall(callID string) {
	if p == nil || callID == "" {
		return
	}
	p.httpCallsMu.Lock()
	ch := p.httpCalls[callID]
	delete(p.httpCalls, callID)
	p.httpCallsMu.Unlock()
	if ch != nil && ch.stopCleanup != nil {
		ch.stopCleanup()
	}
}

func callIDFromCtx(ctx context.Context, env *message.Envelope) string {
	if env != nil {
		if id := env.Meta.Get(headerMCPCallID); id != "" {
			return id
		}
	}
	if reqMeta, ok := codec.RequestMetaFromContext(ctx); ok {
		return reqMeta.Get(headerMCPCallID)
	}
	return ""
}

type stdioSession struct {
	id              string
	protocolVersion string
	clientInfo      ClientInfo
	clientCaps      ClientCapabilities
	ps              transport.PacketStream
	correlator      *protocol.Correlator[string]
	maxPending      int
	issuedIDs       *pendingMethodStore
	closeOnce       sync.Once
}

func (s *stdioSession) close(err error) {
	if s == nil {
		return
	}
	s.closeOnce.Do(func() {
		if s.correlator != nil {
			s.correlator.Close(err)
		}
	})
}

type inFlightKey struct {
	sessionID string
	reqID     string
}

type inFlightEntry struct {
	cancel    context.CancelFunc
	cancelled atomic.Bool
}

type inFlightCtxKey struct{}

func inFlightFromCtx(ctx context.Context) *inFlightEntry {
	if ctx == nil {
		return nil
	}
	e, _ := ctx.Value(inFlightCtxKey{}).(*inFlightEntry)
	return e
}

func (p *Protocol) cancelInFlight(sessionID, normReqID string) bool {
	if p == nil || normReqID == "" {
		return false
	}
	p.inFlightMu.Lock()
	entry := p.inFlight[inFlightKey{sessionID: sessionID, reqID: normReqID}]
	p.inFlightMu.Unlock()
	if entry == nil {
		return false
	}
	entry.cancelled.Store(true)
	if entry.cancel != nil {
		entry.cancel()
	}
	return true
}

func (p *Protocol) cancelAllInFlightForSession(sessionID string) {
	if p == nil || sessionID == "" {
		return
	}
	p.inFlightMu.Lock()
	var targets []*inFlightEntry
	for k, e := range p.inFlight {
		if k.sessionID == sessionID {
			targets = append(targets, e)
		}
	}
	p.inFlightMu.Unlock()
	for _, e := range targets {
		e.cancelled.Store(true)
		if e.cancel != nil {
			e.cancel()
		}
	}
}

// StartRequest implements protocol.RequestScopeHook for per-request cancellation
// tracking (notifications/cancelled) and HTTP call channel cleanup.
func (p *Protocol) StartRequest(ctx context.Context, env *message.Envelope) (context.Context, func()) {
	if p == nil || env == nil {
		return ctx, nil
	}
	callID := env.Meta.Get(headerMCPCallID)
	rawIDStr := env.Meta.Get(HeaderJSONRPCID)
	if rawIDStr == "" || env.Meta.Get(peer.HeaderCorrelationID) == notificationCorrelationID {
		if callID == "" {
			return ctx, nil
		}
		return ctx, func() { p.deleteHTTPCall(callID) }
	}
	normID := normalizeID(json.RawMessage(rawIDStr))
	if normID == "" {
		if callID == "" {
			return ctx, nil
		}
		return ctx, func() { p.deleteHTTPCall(callID) }
	}
	sid := ""
	if p.mode == ModeStdio && env.Session != nil {
		sid = env.Session.ID()
	} else {
		sid = strings.TrimSpace(env.Meta.Get(HeaderMCPSessionID))
	}
	reqCtx, cancel := context.WithCancel(ctx)
	entry := &inFlightEntry{cancel: cancel}
	key := inFlightKey{sessionID: sid, reqID: normID}

	p.inFlightMu.Lock()
	if p.inFlight == nil {
		p.inFlight = make(map[inFlightKey]*inFlightEntry)
	}
	p.inFlight[key] = entry
	p.inFlightMu.Unlock()

	reqCtx = context.WithValue(reqCtx, inFlightCtxKey{}, entry)
	return reqCtx, func() {
		p.inFlightMu.Lock()
		if cur := p.inFlight[key]; cur == entry {
			delete(p.inFlight, key)
		}
		p.inFlightMu.Unlock()
		cancel()
		if callID != "" {
			p.deleteHTTPCall(callID)
		}
	}
}

// CloseSession implements protocol.SessionCloser to unblock pending outbound stdio
// requests and cancel in-flight inbound handlers on session termination.
func (p *Protocol) CloseSession(sess message.SessionView, err error) {
	if p == nil || sess == nil || p.mode != ModeStdio {
		return
	}
	sid := sess.ID()
	if sid == "" {
		return
	}
	p.stdioMu.Lock()
	ss := p.stdioSessions[sid]
	delete(p.stdioSessions, sid)
	p.stdioMu.Unlock()

	closeErr := errors.New(errors.CodeUnavailable, "MCP stdio session closed").WithDomain(errors.DomainProtocol)
	if err != nil {
		closeErr = errors.Wrap(errors.CodeUnavailable, "MCP stdio session closed", err).WithDomain(errors.DomainProtocol)
	}
	if ss != nil {
		ss.close(closeErr)
	}
	p.cancelAllInFlightForSession(sid)
}

var (
	_ protocol.SessionCloser    = (*Protocol)(nil)
	_ protocol.RequestScopeHook = (*Protocol)(nil)
)

type stdioControlHandler struct {
	proto *Protocol
}

func (h *stdioControlHandler) findSessionByStream(ps transport.PacketStream) *stdioSession {
	h.proto.stdioMu.Lock()
	defer h.proto.stdioMu.Unlock()
	for _, s := range h.proto.stdioSessions {
		if s.ps == ps {
			return s
		}
	}
	if len(h.proto.stdioSessions) == 1 {
		for _, s := range h.proto.stdioSessions {
			return s
		}
	}
	return nil
}

func (h *stdioControlHandler) HandleControl(_ context.Context, ps transport.PacketStream, pkt *transport.Packet) (bool, error) {
	if h == nil || h.proto == nil || pkt == nil || len(pkt.Payload) == 0 {
		return false, nil
	}
	var msg jsonRPCMessage
	if err := json.Unmarshal(pkt.Payload, &msg); err != nil {
		return false, nil
	}
	if msg.JSONRPC != "2.0" {
		return false, nil
	}

	// Client JSON-RPC 2.0 response frame (result or error).
	if msg.Method == "" && len(msg.ID) > 0 && (len(bytes.TrimSpace(msg.Result)) > 0 || msg.Error != nil) {
		normID := normalizeID(msg.ID)
		h.proto.stdioMu.Lock()
		var sessions []*stdioSession
		for _, s := range h.proto.stdioSessions {
			sessions = append(sessions, s)
		}
		h.proto.stdioMu.Unlock()
		for _, s := range sessions {
			if s.correlator != nil && s.correlator.Resolve(normID, pkt) {
				return true, nil
			}
		}
		// Drop late responses for server-initiated IDs (after timeout/cancel) so
		// server.Server does not reply -32600 to a JSON-RPC response frame.
		for _, s := range sessions {
			if s.issuedIDs != nil {
				if _, known := s.issuedIDs.pop(normID); known {
					return true, nil
				}
			}
		}
		if strings.HasPrefix(normID, "s:"+serverReqIDPrefix) {
			return true, nil
		}
		// Leave unrelated response frames (e.g. core/peer.Peer "p-1") for PeerClassifier.
		return false, nil
	}

	// Client notifications/cancelled.
	if msg.Method == CancelledNotificationMethod && len(msg.ID) == 0 {
		var params struct {
			RequestID json.RawMessage `json:"requestId"`
		}
		if err := json.Unmarshal(msg.Params, &params); err == nil {
			if normID := normalizeID(params.RequestID); normID != "" {
				sid := ""
				if ss := h.findSessionByStream(ps); ss != nil {
					sid = ss.id
				}
				h.proto.cancelInFlight(sid, normID)
			}
		}
		return true, nil
	}

	return false, nil
}

// SessionInfoByID returns read-only negotiated metadata for sessionID.
func (p *Protocol) SessionInfoByID(sessionID string) (SessionInfo, bool) {
	if p == nil {
		return SessionInfo{}, false
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return SessionInfo{}, false
	}
	if p.mode == ModeStdio {
		p.stdioMu.Lock()
		ss := p.stdioSessions[sid]
		p.stdioMu.Unlock()
		if ss == nil {
			return SessionInfo{}, false
		}
		return SessionInfo{
			ID:              ss.id,
			ProtocolVersion: ss.protocolVersion,
			ClientInfo:      ss.clientInfo,
			Capabilities:    cloneClientCapabilities(ss.clientCaps),
			Mode:            ModeStdio,
		}, true
	}
	if p.sessions == nil {
		return SessionInfo{}, false
	}
	return p.sessions.info(sid, time.Now())
}

// SessionInfo returns read-only negotiated MCP session metadata for the active request context.
func (p *Protocol) SessionInfo(ctx context.Context) (SessionInfo, bool) {
	if p == nil || ctx == nil {
		return SessionInfo{}, false
	}
	if p.mode == ModeStdio {
		if ci, ok := pipeline.CallInfoFromContext(ctx); ok && ci.Session != nil {
			return p.SessionInfoByID(ci.Session.ID())
		}
		return SessionInfo{}, false
	}
	sid := ""
	if reqMeta, ok := codec.RequestMetaFromContext(ctx); ok {
		sid = strings.TrimSpace(reqMeta.Get(HeaderMCPSessionID))
		if sid == "" {
			if callCh := p.getHTTPCall(reqMeta.Get(headerMCPCallID)); callCh != nil {
				sid = callCh.sessionID
			}
		}
	}
	return p.SessionInfoByID(sid)
}

func (p *Protocol) marshalParams(params any) (json.RawMessage, error) {
	if params == nil {
		return nil, nil
	}
	if raw, ok := params.(json.RawMessage); ok {
		if len(bytes.TrimSpace(raw)) == 0 {
			return nil, nil
		}
		if !json.Valid(raw) {
			return nil, errors.New(errors.CodeInvalidArgument, "invalid raw JSON request params").
				WithDomain(errors.DomainProtocol)
		}
		return bytes.Clone(raw), nil
	}
	ser := codec.Serializer(nil)
	if p != nil && p.reg != nil {
		ser = p.reg.DefaultSerializer
	}
	if ser != nil {
		b, err := ser.Marshal(params)
		if err != nil {
			return nil, err
		}
		if json.Valid(b) {
			return json.RawMessage(b), nil
		}
		jb, err := json.Marshal(b)
		if err != nil {
			return nil, marshalErr(err)
		}
		return json.RawMessage(jb), nil
	}
	b, err := json.Marshal(params)
	if err != nil {
		return nil, marshalErr(err)
	}
	return json.RawMessage(b), nil
}

// RequestClient sends a server-to-client JSON-RPC 2.0 request over the active MCP
// session (Streamable HTTP POST SSE upgrade or single GET SSE fallback, or Stdio)
// and awaits the correlated client response. If ctx is cancelled or expires, a
// best-effort notifications/cancelled frame is sent to the client.
func (p *Protocol) RequestClient(ctx context.Context, method string, params any) (json.RawMessage, error) {
	if p == nil {
		return nil, errors.New(errors.CodeFailedPrecondition, "MCP protocol is nil").WithDomain(errors.DomainProtocol)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.From(err)
	}
	method = strings.TrimSpace(method)
	if method == "" {
		return nil, errors.New(errors.CodeInvalidArgument, "MCP client request method must not be empty").WithDomain(errors.DomainProtocol)
	}

	paramBytes, err := p.marshalParams(params)
	if err != nil {
		return nil, err
	}
	idStr := serverReqIDPrefix + strconv.FormatUint(p.nextReqID.Add(1), 10)
	idRaw, err := json.Marshal(idStr)
	if err != nil {
		return nil, marshalErr(err)
	}
	normID := normalizeID(idRaw)
	reqBytes, err := json.Marshal(jsonRPCMessage{
		JSONRPC: "2.0",
		ID:      idRaw,
		Method:  method,
		Params:  paramBytes,
	})
	if err != nil {
		return nil, marshalErr(err)
	}

	maxPending := p.maxPendingServerReqs
	if maxPending <= 0 {
		maxPending = DefaultMaxPendingServerRequests
	}

	sendCancelled := func(deliver func(context.Context, []byte) error) {
		cancelBytes, err := p.encodeNotification(CancelledNotificationMethod, map[string]any{
			"requestId": idStr,
			"reason":    ctx.Err().Error(),
		})
		if err != nil {
			return
		}
		cCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cancelWriteTimeout)
		defer cancel()
		_ = deliver(cCtx, cancelBytes)
	}

	var (
		pending *protocol.Pending[string]
		deliver func(context.Context, []byte) error
	)

	if p.mode == ModeStdio {
		ci, ok := pipeline.CallInfoFromContext(ctx)
		if !ok || ci.Session == nil {
			return nil, errors.New(errors.CodeFailedPrecondition, "active MCP stdio session required").WithDomain(errors.DomainProtocol)
		}
		p.stdioMu.Lock()
		ss := p.stdioSessions[ci.Session.ID()]
		p.stdioMu.Unlock()
		if ss == nil || ss.correlator == nil || ss.ps == nil {
			return nil, errors.New(errors.CodeUnavailable, "MCP stdio session not found or closed").WithDomain(errors.DomainProtocol)
		}
		if ss.correlator.Len() >= maxPending {
			return nil, errors.Newf(errors.CodeResourceExhausted, "MCP pending server request limit (%d) reached", maxPending).
				WithDomain(errors.DomainProtocol).WithRetryable(true)
		}
		if ss.issuedIDs != nil {
			ss.issuedIDs.record(normID, method)
		}
		pending, err = ss.correlator.Register(normID)
		if err != nil {
			return nil, err
		}
		deliver = func(wCtx context.Context, payload []byte) error {
			return ss.ps.WritePacket(wCtx, &transport.Packet{Payload: payload})
		}
	} else {
		var sid, callID string
		if reqMeta, ok := codec.RequestMetaFromContext(ctx); ok {
			sid = strings.TrimSpace(reqMeta.Get(HeaderMCPSessionID))
			callID = reqMeta.Get(headerMCPCallID)
		}
		callCh := p.getHTTPCall(callID)
		if sid == "" && callCh != nil {
			sid = callCh.sessionID
		}
		if sid == "" {
			return nil, errors.New(errors.CodeFailedPrecondition, "active MCP session (Mcp-Session-Id) required for server-to-client request").
				WithDomain(errors.DomainProtocol).
				WithRemediation("Initialize an MCP session and pass Mcp-Session-Id on requests.")
		}
		if p.sessions == nil {
			return nil, errors.New(errors.CodeFailedPrecondition, "MCP protocol sessions not initialized").WithDomain(errors.DomainProtocol)
		}
		corr, ok := p.sessions.correlatorOf(sid, time.Now())
		if !ok {
			return nil, errors.New(errors.CodeNotFound, "MCP session not found or expired").WithDomain(errors.DomainProtocol)
		}
		if corr.Len() >= maxPending {
			return nil, errors.Newf(errors.CodeResourceExhausted, "MCP pending server request limit (%d) reached", maxPending).
				WithDomain(errors.DomainProtocol).WithRetryable(true)
		}
		pending, err = corr.Register(normID)
		if err != nil {
			return nil, err
		}
		if callCh != nil && callCh.acceptsSSE {
			deliver = func(wCtx context.Context, payload []byte) error {
				return callCh.sendSSE(wCtx, payload)
			}
		} else {
			deliver = func(_ context.Context, payload []byte) error {
				return p.sessions.pushRequestToSingleSubscriber(sid, json.RawMessage(payload), time.Now())
			}
		}
	}

	if err := deliver(ctx, reqBytes); err != nil {
		pending.Cancel()
		return nil, err
	}

	respPkt, err := pending.Wait(ctx)
	if err != nil {
		if ctx.Err() != nil {
			sendCancelled(deliver)
			return nil, errors.From(ctx.Err())
		}
		return nil, err
	}
	if respPkt == nil {
		return nil, errors.New(errors.CodeInternal, "empty MCP client response packet").WithDomain(errors.DomainProtocol)
	}
	var respMsg jsonRPCMessage
	if err := json.Unmarshal(respPkt.Payload, &respMsg); err != nil {
		return nil, errors.Wrap(errors.CodeInternal, "invalid MCP client response JSON", err).WithDomain(errors.DomainProtocol)
	}
	if respMsg.Error != nil {
		code, rem := decodeRPCErrorCode(respMsg.Error)
		return nil, errors.New(code, respMsg.Error.Message).WithDomain(errors.DomainProtocol).WithRemediation(rem)
	}
	return bytes.Clone(respMsg.Result), nil
}

// Elicit issues an MCP elicitation/create request (form or url mode) to the client
// after verifying the client declared matching elicitation capabilities during initialize.
func (p *Protocol) Elicit(ctx context.Context, req *ElicitationRequest) (*ElicitationResult, error) {
	if err := req.Validate(); err != nil {
		return nil, err
	}
	info, ok := p.SessionInfo(ctx)
	if !ok {
		return nil, errors.New(errors.CodeFailedPrecondition, "active MCP session required for elicitation").
			WithDomain(errors.DomainProtocol).
			WithRemediation("Initialize an MCP session before invoking elicitation.")
	}
	mode := req.Mode
	if mode == "" {
		mode = ElicitationModeForm
	}
	elCap := info.Capabilities.Elicitation
	if !elCap.Supported || (mode == ElicitationModeForm && !elCap.Form) || (mode == ElicitationModeURL && !elCap.URL) {
		return nil, errors.Newf(errors.CodeUnimplemented, "MCP client does not declare elicitation %s capability", mode).
			WithDomain(errors.DomainProtocol).
			WithRemediation("Client does not support the requested elicitation mode; fall back to out-of-band confirmation.")
	}

	wire := make(map[string]any, 5)
	wire["message"] = req.Message
	if mode == ElicitationModeForm {
		if info.ProtocolVersion == MCPProtocolVersion20251125 && req.Mode == ElicitationModeForm {
			wire["mode"] = string(ElicitationModeForm)
		}
		if len(bytes.TrimSpace(req.RequestedSchema)) > 0 {
			wire["requestedSchema"] = req.RequestedSchema
		} else {
			wire["requestedSchema"] = json.RawMessage(`{"type":"object","properties":{}}`)
		}
	} else {
		wire["mode"] = string(ElicitationModeURL)
		wire["url"] = req.URL
		wire["elicitationId"] = req.ElicitationID
	}

	rawRes, err := p.RequestClient(ctx, ElicitationMethod, wire)
	if err != nil {
		return nil, err
	}
	var res ElicitationResult
	if err := json.Unmarshal(rawRes, &res); err != nil {
		return nil, errors.Wrap(errors.CodeInternal, "invalid MCP elicitation response payload", err).WithDomain(errors.DomainProtocol)
	}
	switch res.Action {
	case ElicitationActionAccept, ElicitationActionDecline, ElicitationActionCancel:
		return &res, nil
	default:
		return nil, errors.Newf(errors.CodeInternal, "invalid MCP elicitation action %q", res.Action).WithDomain(errors.DomainProtocol)
	}
}

// NotifyElicitationComplete sends notifications/elicitation/complete to sessionID.
func (p *Protocol) NotifyElicitationComplete(ctx context.Context, sessionID, elicitationID string) error {
	eid := strings.TrimSpace(elicitationID)
	if eid == "" {
		return errors.New(errors.CodeInvalidArgument, "elicitationId must not be empty").WithDomain(errors.DomainProtocol)
	}
	return p.NotifySession(ctx, sessionID, ElicitationCompleteMethod, map[string]any{
		"elicitationId": eid,
	})
}

// NotifyToolsListChanged broadcasts notifications/tools/list_changed to all active sessions.
func (p *Protocol) NotifyToolsListChanged(ctx context.Context) error {
	return p.BroadcastNotification(ctx, ToolsListChangedMethod, nil)
}

func acceptsPostEventStream(values []string) bool {
	for _, rawVal := range values {
		for part := range strings.SplitSeq(rawVal, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			mediaRange, params, _ := strings.Cut(part, ";")
			if strings.ToLower(strings.TrimSpace(mediaRange)) != "text/event-stream" {
				continue
			}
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
			if !qZero {
				return true
			}
		}
	}
	return false
}

func rpcDataDetail(ae *errors.Error) map[string]any {
	if ae == nil {
		return nil
	}
	for _, d := range ae.Details {
		if d.Type != detailRPCData || len(d.Value) == 0 {
			continue
		}
		var m map[string]any
		if json.Unmarshal(d.Value, &m) == nil && len(m) > 0 {
			return m
		}
	}
	return nil
}

func validateMCPProtocolVersionHeader(meta message.Metadata) *errors.Error {
	ver := strings.TrimSpace(meta.Get(HeaderMCPProtocolVersion))
	if ver == "" || isSupportedProtocolVersion(ver) {
		return nil
	}
	return errors.Newf(errors.CodeInvalidArgument, "unsupported %s header value %q", HeaderMCPProtocolVersion, ver).
		WithRemediation("Use a supported MCP protocol version: " + supportedProtocolVersionsList + ".")
}
