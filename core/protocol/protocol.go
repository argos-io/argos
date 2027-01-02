// Package protocol implements protocol stack composition, single-port protocol
// negotiation, concurrent correlation engines, and session/control hooks.
package protocol

import (
	"context"
	"maps"
	"sync"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
)

// Handshaker performs protocol-level connection negotiation before application messages flow.
type Handshaker interface {
	ServerHandshake(ctx context.Context, ps transport.PacketStream) (message.SessionView, error)
	ClientHandshake(ctx context.Context, ps transport.PacketStream) (message.SessionView, error)
}

// ControlHandler consumes L2 control frames (e.g. PING/PONG, keepalive) before L3 middleware.
// Returning handled=true suppresses forwarding the packet into the business pipeline.
type ControlHandler interface {
	HandleControl(ctx context.Context, ps transport.PacketStream, pkt *transport.Packet) (handled bool, err error)
}

// Protocol defines a complete protocol binding over transport primitives.
type Protocol interface {
	Name() string
	Match(head transport.StreamHead) bool
	NewFramer() transport.Framer
	Codec() codec.EnvelopeCodec
	CodecRegistry() *codec.Registry
	Handshaker() Handshaker
	ControlHandler() ControlHandler
}

// HeadFramerProvider allows a Protocol to select its transport.Framer dynamically from
// request or response StreamHead headers (for instance Connect Unary vs Connect Streaming).
type HeadFramerProvider interface {
	NewFramerForHead(head transport.StreamHead) transport.Framer
}

// SessionCloser is an optional Protocol extension notified when a session-bearing
// connection's read loop terminates (including clean io.EOF) so bidirectional
// protocols can unblock pending outbound requests and release session state.
type SessionCloser interface {
	CloseSession(session message.SessionView, err error)
}

// RequestScopeHook is an optional Protocol extension that wraps each inbound
// request execution context (for example to support protocol-level request
// cancellation such as MCP notifications/cancelled) and runs cleanup after
// response encoding/writing completes.
type RequestScopeHook interface {
	StartRequest(ctx context.Context, env *message.Envelope) (context.Context, func())
}

// Stack bundles a Protocol with optional Server/Client transport endpoints.
type Stack struct {
	Name     string
	Protocol Protocol
	Server   transport.ServerTransport
	Client   transport.ClientTransport
}

// Negotiator dispatches incoming streams on a shared transport to the first matching Protocol.
type Negotiator struct {
	mu        sync.RWMutex
	protocols []Protocol
}

// NewNegotiator constructs a Negotiator ordered by protocol priority.
func NewNegotiator(protocols ...Protocol) *Negotiator {
	n := &Negotiator{}
	for _, p := range protocols {
		n.Add(p)
	}
	return n
}

// Add appends a Protocol to the Negotiator.
func (n *Negotiator) Add(p Protocol) {
	if n == nil || p == nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.protocols = append(n.protocols, p)
}

// Protocols returns a snapshot slice of registered Protocols.
func (n *Negotiator) Protocols() []Protocol {
	if n == nil {
		return nil
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	out := make([]Protocol, len(n.protocols))
	copy(out, n.protocols)
	return out
}

// MatchByteStream selects a matching Protocol for bs, peeking initial bytes on non-HTTP
// raw byte streams if PeekedBytes is empty.
func (n *Negotiator) MatchByteStream(bs transport.ByteStream, maxPeek int) (Protocol, transport.ByteStream, error) {
	if n == nil {
		return nil, bs, errors.New(errors.CodeUnimplemented, "negotiator is nil").WithDomain(errors.DomainProtocol)
	}
	if bs == nil {
		return nil, nil, errors.New(errors.CodeInvalidArgument, "ByteStream is nil").WithDomain(errors.DomainProtocol)
	}
	head := bs.Head()
	if head.Method == "" && len(head.PeekedBytes) == 0 {
		n.mu.RLock()
		var direct Protocol
		if head.Scheme == "stdio" {
			for _, p := range n.protocols {
				if p.Match(head) {
					direct = p
					break
				}
			}
		} else if len(n.protocols) == 1 && n.protocols[0].Match(head) {
			direct = n.protocols[0]
		}
		n.mu.RUnlock()
		if direct != nil {
			return direct, bs, nil
		}

		var err error
		bs, _, err = transport.PeekByteStream(bs, maxPeek)
		if err != nil {
			return nil, bs, errors.Wrap(errors.CodeUnavailable, "failed to peek initial stream bytes", err).WithDomain(errors.DomainProtocol)
		}
		head = bs.Head()
	}

	n.mu.RLock()
	defer n.mu.RUnlock()
	for _, p := range n.protocols {
		if p.Match(head) {
			return p, bs, nil
		}
	}
	return nil, bs, errors.Newf(errors.CodeUnimplemented, "no registered protocol matched stream scheme=%q method=%q path=%q",
		head.Scheme, head.Method, head.Path).
		WithDomain(errors.DomainProtocol).
		WithRemediation("Verify Content-Type, protocol preface, or registered Server protocols.")
}

// MatchPacketStream selects a matching Protocol for a native PacketStream.
func (n *Negotiator) MatchPacketStream(ps transport.PacketStream) (Protocol, error) {
	if n == nil {
		return nil, errors.New(errors.CodeUnimplemented, "negotiator is nil").WithDomain(errors.DomainProtocol)
	}
	if ps == nil {
		return nil, errors.New(errors.CodeInvalidArgument, "PacketStream is nil").WithDomain(errors.DomainProtocol)
	}
	head := ps.Head()
	n.mu.RLock()
	defer n.mu.RUnlock()
	for _, p := range n.protocols {
		if p.Match(head) {
			return p, nil
		}
	}
	return nil, errors.Newf(errors.CodeUnimplemented, "no registered protocol matched packet stream scheme=%q path=%q",
		head.Scheme, head.Path).WithDomain(errors.DomainProtocol)
}

// SimpleSession is a default immutable message.SessionView implementation.
type SimpleSession struct {
	SessionID  string
	ProtoName  string
	Remote     string
	Local      string
	Caps       map[string]any
	Attributes map[string]any
}

func (s *SimpleSession) ID() string         { return s.SessionID }
func (s *SimpleSession) Protocol() string   { return s.ProtoName }
func (s *SimpleSession) RemoteAddr() string { return s.Remote }
func (s *SimpleSession) LocalAddr() string  { return s.Local }
func (s *SimpleSession) Capabilities() map[string]any {
	if s.Caps == nil {
		return nil
	}
	return maps.Clone(s.Caps)
}
func (s *SimpleSession) Attribute(key string) (any, bool) {
	if s.Attributes == nil {
		return nil, false
	}
	v, ok := s.Attributes[key]
	return v, ok
}
