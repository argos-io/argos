// Package mcp implements Argos Stack 3: Model Context Protocol (JSON-RPC 2.0)
// over Stdio (NDJSON + Handshaker + Bidirectional Peer) and Streamable HTTP (/mcp),
// dynamically projecting Canonical IR Unary tools via Operation.IsToolExposed().
package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/peer"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	jsoncodec "github.com/argos-io/argos/plugin/std/codec/json"
	"github.com/argos-io/argos/plugin/std/framer/ndjson"
	"github.com/argos-io/argos/plugin/std/framer/sse"
	"github.com/argos-io/argos/plugin/std/framer/wholebody"
)

const (
	MCPProtocolVersion = "2025-03-26"
	InternalService    = "_mcp"
	HeaderJSONRPCID    = "x-mcp-id"
	HeaderMCPSessionID = "mcp-session-id"
	HeaderMCPKind      = "x-mcp-kind" // "system", "tool_call", "raw_rpc"
)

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

// Protocol implements protocol.Protocol for MCP over Stdio or Streamable HTTP.
type Protocol struct {
	mode          Mode
	serverName    string
	serverVersion string
	contracts     *contract.Registry
	reg           *codec.Registry
	nextSess      atomic.Uint64
	mu            sync.RWMutex
	sessions      map[string]message.SessionView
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
		mode:          mode,
		serverName:    "argos-mcp",
		serverVersion: "0.1.0",
		reg:           reg,
		sessions:      make(map[string]message.SessionView),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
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

func (p *Protocol) NewFramer() transport.Framer {
	if p.mode == ModeStreamableHTTP {
		return &httpMCPFramer{wb: wholebody.New()}
	}
	return ndjson.Framer{}
}

func (p *Protocol) Codec() codec.EnvelopeCodec        { return &mcpCodec{proto: p} }
func (p *Protocol) CodecRegistry() *codec.Registry    { return p.reg }
func (p *Protocol) ControlHandler() protocol.ControlHandler { return nil }

func (p *Protocol) Handshaker() protocol.Handshaker {
	if p.mode == ModeStdio {
		return &stdioHandshaker{proto: p}
	}
	return nil
}

// BindServer attaches MCP system handlers (initialize, notifications/initialized, tools/list, ping)
// and shares srv.Contracts() so tools/list dynamically projects all Unary tools.
func (p *Protocol) BindServer(srv *server.Server) {
	if srv == nil {
		return
	}
	p.contracts = srv.Contracts()

	_ = srv.RegisterUnary(&contract.OperationSpec{
		Operation: &contract.Operation{Service: InternalService, Name: "initialize", Pattern: contract.PatternUnary, Tool: contract.ToolAnnotations{Hidden: true}},
	}, func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
		sid := fmt.Sprintf("mcp-sess-%d", p.nextSess.Add(1))
		sess := &protocol.SimpleSession{
			SessionID: sid,
			ProtoName: p.Name(),
			Caps:      map[string]any{"tools": map[string]any{}},
		}
		p.mu.Lock()
		p.sessions[sid] = sess
		p.mu.Unlock()

		meta := message.EnsureMetadata(nil)
		meta.Set(HeaderMCPSessionID, sid)
		meta.Set(HeaderJSONRPCID, req.Meta.Get(HeaderJSONRPCID))
		meta.Set(HeaderMCPKind, "system")
		return &message.Envelope{
			Service: InternalService,
			Method:  "initialize",
			Meta:    meta,
			Body: map[string]any{
				"protocolVersion": MCPProtocolVersion,
				"capabilities": map[string]any{
					"tools":    map[string]any{},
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
		Operation: &contract.Operation{Service: InternalService, Name: "notifications/initialized", Pattern: contract.PatternUnary, Tool: contract.ToolAnnotations{Hidden: true}},
	}, func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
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
	}, func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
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
	}, func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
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
}

// ProjectTools exports all operations passing contract.Operation.IsToolExposed().
func (p *Protocol) ProjectTools() []ToolDefinition {
	if p.contracts == nil {
		return nil
	}
	var out []ToolDefinition
	for _, spec := range p.contracts.Operations() {
		op := spec.Operation
		if op == nil || !op.IsToolExposed() {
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
				DestructiveHint: op.SideEffect == contract.SideEffectDestructive,
				IdempotentHint:  op.Idempotent,
			},
		})
	}
	return out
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
	id := normalizeID(msg.ID)
	isResp := msg.Method == "" && (len(msg.Result) > 0 || msg.Error != nil)
	return id, isResp
}

type stdioHandshaker struct {
	proto *Protocol
}

func (h *stdioHandshaker) ServerHandshake(ctx context.Context, ps transport.PacketStream) (message.SessionView, error) {
	pkt, err := ps.ReadPacket(ctx)
	if err != nil {
		return nil, err
	}
	var req jsonRPCMessage
	if err := json.Unmarshal(pkt.Payload, &req); err != nil || req.Method != "initialize" {
		return nil, errors.New(errors.CodeInvalidArgument, "expected MCP initialize request").
			WithDomain(errors.DomainProtocol)
	}
	sid := fmt.Sprintf("mcp-stdio-%d", h.proto.nextSess.Add(1))
	res, _ := json.Marshal(map[string]any{
		"protocolVersion": MCPProtocolVersion,
		"capabilities": map[string]any{
			"tools":    map[string]any{},
			"sampling": map[string]any{},
		},
		"serverInfo": map[string]any{
			"name":    h.proto.serverName,
			"version": h.proto.serverVersion,
		},
	})
	respBytes, _ := json.Marshal(jsonRPCMessage{
		JSONRPC: "2.0",
		ID:      req.ID,
		Result:  res,
	})
	if err := ps.WritePacket(ctx, &transport.Packet{Payload: respBytes}); err != nil {
		return nil, err
	}

	// Read notifications/initialized (tolerant if client starts sending requests immediately).
	notifPkt, err := ps.ReadPacket(ctx)
	if err != nil {
		return nil, err
	}
	var notif jsonRPCMessage
	_ = json.Unmarshal(notifPkt.Payload, &notif)
	if notif.Method != "notifications/initialized" {
		return nil, errors.Newf(errors.CodeInvalidArgument, "expected notifications/initialized, got %q", notif.Method).
			WithDomain(errors.DomainProtocol)
	}

	return &protocol.SimpleSession{
		SessionID: sid,
		ProtoName: h.proto.Name(),
		Caps:      map[string]any{"tools": map[string]any{}, "sampling": map[string]any{}},
	}, nil
}

func (h *stdioHandshaker) ClientHandshake(ctx context.Context, ps transport.PacketStream) (message.SessionView, error) {
	initParams, _ := json.Marshal(map[string]any{
		"protocolVersion": MCPProtocolVersion,
		"capabilities":    map[string]any{"sampling": map[string]any{}},
		"clientInfo":      map[string]any{"name": "argos-mcp-client", "version": "0.1.0"},
	})
	initBytes, _ := json.Marshal(jsonRPCMessage{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`"init-1"`),
		Method:  "initialize",
		Params:  initParams,
	})
	if err := ps.WritePacket(ctx, &transport.Packet{Payload: initBytes}); err != nil {
		return nil, err
	}

	respPkt, err := ps.ReadPacket(ctx)
	if err != nil {
		return nil, err
	}
	var resp jsonRPCMessage
	if err := json.Unmarshal(respPkt.Payload, &resp); err != nil || resp.Error != nil {
		return nil, errors.New(errors.CodeUnavailable, "MCP initialize handshake failed").WithDomain(errors.DomainProtocol)
	}

	notifBytes, _ := json.Marshal(jsonRPCMessage{
		JSONRPC: "2.0",
		Method:  "notifications/initialized",
	})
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

func (c *mcpCodec) Name() string { return "mcp" }

func (c *mcpCodec) DecodeRequest(_ context.Context, ps transport.PacketStream, pkt *transport.Packet, lookup contract.OperationLookup, reg *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	var msg jsonRPCMessage
	if err := json.Unmarshal(pkt.Payload, &msg); err != nil {
		return nil, nil, errors.Wrap(errors.CodeInvalidArgument, "invalid MCP JSON-RPC payload", err).
			WithDomain(errors.DomainProtocol)
	}

	meta := message.EnsureMetadata(pkt.Headers.Clone())
	if ps != nil {
		for k, vals := range ps.Head().Headers {
			if _, exists := meta[k]; !exists {
				meta[k] = append([]string(nil), vals...)
			}
		}
	}
	if len(msg.ID) > 0 {
		meta.Set(HeaderJSONRPCID, string(msg.ID))
		meta.Set(peer.HeaderCorrelationID, normalizeID(msg.ID))
	}

	switch msg.Method {
	case "initialize", "notifications/initialized", "tools/list", "ping":
		spec, _ := lookup.LookupOperation(InternalService, msg.Method)
		pat := message.PatternUnary
		if strings.HasPrefix(msg.Method, "notifications/") {
			pat = message.PatternUnary // HTTP returns 202 Accepted cleanly
		}
		var body any
		if len(msg.Params) > 0 {
			var m map[string]any
			_ = json.Unmarshal(msg.Params, &m)
			body = m
		}
		meta.Set(HeaderMCPKind, "system")
		return &message.Envelope{
			Service: InternalService,
			Method:  msg.Method,
			Pattern: pat,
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
			return nil, nil, errors.New(errors.CodeInvalidArgument, "tools/call requires non-empty name").
				WithDomain(errors.DomainProtocol)
		}
		spec, found := resolveToolSpec(lookup, callParams.Name)
		if !found || !spec.Operation.IsToolExposed() {
			return nil, nil, errors.Newf(errors.CodeNotFound, "MCP tool %q not found", callParams.Name).
				WithDomain(errors.DomainProtocol).
				WithRemediation("Call tools/list to inspect available tools.")
		}
		var body any
		if spec.NewRequest != nil {
			target := spec.NewRequest()
			if len(callParams.Arguments) > 0 {
				if err := json.Unmarshal(callParams.Arguments, target); err != nil {
					return nil, spec, errors.Wrap(errors.CodeInvalidArgument, "invalid tool arguments", err)
				}
			}
			body = target
		} else if len(callParams.Arguments) > 0 {
			var m map[string]any
			_ = json.Unmarshal(callParams.Arguments, &m)
			body = m
		}
		meta.Set(HeaderMCPKind, "tool_call")
		return &message.Envelope{
			Service: spec.Operation.Service,
			Method:  spec.Operation.Name,
			Pattern: message.PatternUnary,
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
				_ = json.Unmarshal(msg.Params, target)
			}
			body = target
		} else if len(msg.Params) > 0 {
			var m map[string]any
			_ = json.Unmarshal(msg.Params, &m)
			body = m
		}
		meta.Set(HeaderMCPKind, "raw_rpc")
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

func (c *mcpCodec) EncodeResponse(_ context.Context, env *message.Envelope, respErr error, spec *contract.OperationSpec, _ *codec.Registry) (*transport.Packet, error) {
	var rawID json.RawMessage
	var kind string
	headers := make(message.Metadata)
	if env != nil {
		if idStr := env.Meta.Get(HeaderJSONRPCID); idStr != "" {
			rawID = json.RawMessage(idStr)
		} else if cid := env.Meta.Get(peer.HeaderCorrelationID); cid != "" {
			b, _ := json.Marshal(cid)
			rawID = b
		}
		kind = env.Meta.Get(HeaderMCPKind)
		if sid := env.Meta.Get(HeaderMCPSessionID); sid != "" {
			headers.Set(HeaderMCPSessionID, sid)
		}
	}
	if len(rawID) == 0 {
		rawID = json.RawMessage("null")
	}

	if kind == "notification_ack" {
		return &transport.Packet{
			Headers: headers,
			Attrs: map[string]string{
				"http.status":           "202",
				"http.skip_empty_write": "true",
			},
		}, nil
	}

	headers.Set("content-type", "application/json")
	attrs := map[string]string{"http.status": "200"}

	// System or direct JSON-RPC response.
	if kind == "system" || kind == "raw_rpc" || (env != nil && env.Service == InternalService) {
		if respErr != nil {
			ae := errors.From(respErr)
			msgBytes, _ := json.Marshal(jsonRPCMessage{
				JSONRPC: "2.0",
				ID:      rawID,
				Error: &jsonRPCError{
					Code:    -32603,
					Message: ae.Message,
					Data:    map[string]any{"code": ae.Code.String(), "remediation": ae.Remediation},
				},
			})
			return &transport.Packet{Headers: headers, Attrs: attrs, Payload: msgBytes}, nil
		}
		var resBytes json.RawMessage
		if env != nil && env.Body != nil {
			resBytes, _ = json.Marshal(env.Body)
		} else {
			resBytes = json.RawMessage(`{}`)
		}
		msgBytes, _ := json.Marshal(jsonRPCMessage{
			JSONRPC: "2.0",
			ID:      rawID,
			Result:  resBytes,
		})
		return &transport.Packet{Headers: headers, Attrs: attrs, Payload: msgBytes}, nil
	}

	// MCP tools/call result wrapping (both success and tool-execution error).
	var toolResult map[string]any
	if respErr != nil {
		ae := errors.From(respErr)
		errJSON, _ := json.Marshal(map[string]any{
			"code":        ae.Code.String(),
			"message":     ae.Message,
			"retryable":   ae.Retryable,
			"remediation": ae.Remediation,
			"details":     ae.Details,
		})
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
		var bodyVal any
		if env != nil {
			bodyVal = env.Body
		}
		textJSON, _ := json.Marshal(bodyVal)
		toolResult = map[string]any{
			"isError": false,
			"content": []map[string]any{
				{"type": "text", "text": string(textJSON)},
			},
			"structuredContent": bodyVal,
		}
	}

	resBytes, _ := json.Marshal(toolResult)
	msgBytes, _ := json.Marshal(jsonRPCMessage{
		JSONRPC: "2.0",
		ID:      rawID,
		Result:  resBytes,
	})
	return &transport.Packet{
		Headers: headers,
		Attrs:   attrs,
		Payload: msgBytes,
	}, nil
}

func (c *mcpCodec) EncodeRequest(_ context.Context, env *message.Envelope, _ *contract.OperationSpec, _ *codec.Registry) (*transport.Packet, error) {
	idStr := env.Meta.Get(HeaderJSONRPCID)
	if idStr == "" {
		if cid := env.Meta.Get(peer.HeaderCorrelationID); cid != "" {
			b, _ := json.Marshal(cid)
			idStr = string(b)
		} else {
			idStr = `"req-1"`
		}
	}

	method := env.Method
	var params any = env.Body

	if env.Service == InternalService {
		method = env.Method
	} else if env.Service != "" {
		// Wrap as MCP tools/call unless explicitly marked raw_rpc.
		if env.Meta.Get(HeaderMCPKind) != "raw_rpc" {
			method = "tools/call"
			params = map[string]any{
				"name":      strings.ReplaceAll(strings.TrimPrefix(env.Service, "/")+"."+env.Method, "/", "."),
				"arguments": env.Body,
			}
		} else {
			method = env.Service + "/" + env.Method
		}
	}

	paramBytes, err := json.Marshal(params)
	if err != nil {
		return nil, err
	}
	wireBytes, err := json.Marshal(jsonRPCMessage{
		JSONRPC: "2.0",
		ID:      json.RawMessage(idStr),
		Method:  method,
		Params:  paramBytes,
	})
	if err != nil {
		return nil, err
	}

	headers := env.Meta.Clone()
	headers.Set("content-type", "application/json")
	headers.Set("accept", "application/json, text/event-stream")
	attrs := map[string]string{
		"http.method": http.MethodPost,
		"http.path":   "/mcp",
	}
	if c.proto.mode == ModeStdio {
		attrs["argos.keep_open"] = "true"
	}
	return &transport.Packet{
		Headers: headers,
		Attrs:   attrs,
		Payload: wireBytes,
	}, nil
}

func (c *mcpCodec) DecodeResponse(_ context.Context, ps transport.PacketStream, pkt *transport.Packet, spec *contract.OperationSpec, _ *codec.Registry) (*message.Envelope, error) {
	var msg jsonRPCMessage
	if err := json.Unmarshal(pkt.Payload, &msg); err != nil {
		return nil, errors.Wrap(errors.CodeInternal, "invalid MCP response JSON", err).WithDomain(errors.DomainProtocol)
	}
	if msg.Error != nil {
		return nil, errors.New(errors.CodeInternal, msg.Error.Message).WithDomain(errors.DomainProtocol)
	}

	respMeta := pkt.Headers.Clone()
	if ps != nil {
		for k, vals := range ps.Head().Headers {
			respMeta.Set(k, vals...)
		}
	}

	var callRes struct {
		IsError           bool            `json:"isError"`
		StructuredContent json.RawMessage `json:"structuredContent"`
		Content           []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	if json.Unmarshal(msg.Result, &callRes) == nil && (len(callRes.StructuredContent) > 0 || len(callRes.Content) > 0) {
		if callRes.IsError {
			var errMap map[string]any
			if len(callRes.StructuredContent) > 0 {
				_ = json.Unmarshal(callRes.StructuredContent, &errMap)
			}
			code := errors.CodeInternal
			if cs, ok := errMap["code"].(string); ok {
				if parsed, ok := errors.ParseCode(cs); ok {
					code = parsed
				}
			}
			msgTxt, _ := errMap["message"].(string)
			rem, _ := errMap["remediation"].(string)
			return nil, errors.New(code, msgTxt).WithRemediation(rem)
		}
		var body any
		if spec != nil && spec.NewResponse != nil && len(callRes.StructuredContent) > 0 {
			target := spec.NewResponse()
			_ = json.Unmarshal(callRes.StructuredContent, target)
			body = target
		} else if len(callRes.StructuredContent) > 0 {
			var m map[string]any
			_ = json.Unmarshal(callRes.StructuredContent, &m)
			body = m
		}
		return &message.Envelope{Body: body, Meta: respMeta}, nil
	}

	var body any
	if len(msg.Result) > 0 {
		var m map[string]any
		if json.Unmarshal(msg.Result, &m) == nil {
			body = m
		}
	}
	return &message.Envelope{Body: body, Meta: respMeta}, nil
}

type httpMCPFramer struct {
	wb *wholebody.Framer
}

func (f *httpMCPFramer) Name() string { return "mcp-http" }

func (f *httpMCPFramer) ReadPacket(r io.Reader, maxBytes int) (*transport.Packet, error) {
	return f.wb.ReadPacket(r, maxBytes)
}

func (f *httpMCPFramer) WritePacket(w io.Writer, pkt *transport.Packet, maxBytes int) error {
	if pkt != nil && pkt.Attrs["http.framing"] == "sse" {
		return sse.Framer{}.WritePacket(w, pkt, maxBytes)
	}
	return f.wb.WritePacket(w, pkt, maxBytes)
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

func normalizeID(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	return trimmed
}

var _ = maps.Clone[map[string]string]
