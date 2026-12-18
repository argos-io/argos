// Package message defines the protocol-agnostic Envelope, Metadata, Pattern,
// Delivery acknowledgment hooks, and read-only SessionView abstraction.
package message

import (
	"context"
	"slices"
	"strings"
)

// Pattern describes the message exchange pattern of an operation.
type Pattern uint8

const (
	PatternUnary Pattern = iota + 1
	PatternOneWay
	PatternServerStream
	PatternClientStream
	PatternBidiStream
)

func (p Pattern) String() string {
	switch p {
	case PatternUnary:
		return "unary"
	case PatternOneWay:
		return "one_way"
	case PatternServerStream:
		return "server_stream"
	case PatternClientStream:
		return "client_stream"
	case PatternBidiStream:
		return "bidi_stream"
	default:
		return "unspecified"
	}
}

// Standard canonical metadata keys (lowercase).
const (
	MetaTraceParent     = "traceparent"
	MetaTraceState      = "tracestate"
	MetaBaggage         = "baggage"
	MetaRequestID       = "x-request-id"
	MetaCaller          = "x-argos-caller"
	MetaDeadline        = "x-argos-deadline-ms"
	MetaIdempotencyKey  = "idempotency-key"
	MetaContentType     = "content-type"
	MetaContentEncoding = "content-encoding"
)

// Metadata is a multi-value header/attribute map with lowercase-normalized keys.
type Metadata map[string][]string

// EnsureMetadata allocates a Metadata map if nil.
func EnsureMetadata(m Metadata) Metadata {
	if m == nil {
		return make(Metadata)
	}
	return m
}

// Get returns the first value associated with the lowercase-normalized key.
func (m Metadata) Get(key string) string {
	if len(m) == 0 {
		return ""
	}
	vals := m[strings.ToLower(key)]
	if len(vals) == 0 {
		return ""
	}
	return vals[0]
}

// Values returns a copy of all values for the given key.
func (m Metadata) Values(key string) []string {
	if len(m) == 0 {
		return nil
	}
	return slices.Clone(m[strings.ToLower(key)])
}

// Set replaces all values for the given key.
func (m Metadata) Set(key string, values ...string) {
	if m == nil {
		return
	}
	m[strings.ToLower(key)] = slices.Clone(values)
}

// Add appends values for the given key.
func (m Metadata) Add(key string, values ...string) {
	if m == nil || len(values) == 0 {
		return
	}
	k := strings.ToLower(key)
	m[k] = append(m[k], values...)
}

// Del removes all values for the given key.
func (m Metadata) Del(key string) {
	if m == nil {
		return
	}
	delete(m, strings.ToLower(key))
}

// Clone returns a deep copy of Metadata with lowercase-normalized keys.
func (m Metadata) Clone() Metadata {
	if len(m) == 0 {
		return make(Metadata)
	}
	out := make(Metadata, len(m))
	for k, vals := range m {
		out[strings.ToLower(k)] = slices.Clone(vals)
	}
	return out
}

// SessionView exposes borrowed read-only state. Copy needed attributes before returning;
// retaining this view does not keep the session open.
type SessionView interface {
	ID() string
	Protocol() string
	RemoteAddr() string
	LocalAddr() string
	Capabilities() map[string]any
	Attribute(key string) (any, bool)
}

// NackOptions controls message broker redelivery behavior.
type NackOptions struct {
	Requeue bool
	DelayMS int64
	Reason  error
}

// Delivery abstracts explicit message acknowledgment for MQ/event transports.
// Server handlers borrow the delivery until return unless explicitly handed off.
type Delivery interface {
	Ack(ctx context.Context) error
	Nack(ctx context.Context, opts NackOptions) error
	Extend(ctx context.Context, seconds int64) error
	DeadLetter(ctx context.Context, reason error) error
}

// Envelope is the canonical unit passed through Client, Server, Peer, and pipeline interceptors.
type Envelope struct {
	Service  string
	Method   string
	Pattern  Pattern
	Meta     Metadata
	Body     any
	Raw      []byte
	Delivery Delivery
	Session  SessionView
}

// FullMethod returns the canonical "/Service/Method" path.
func (e *Envelope) FullMethod() string {
	if e == nil {
		return ""
	}
	return "/" + strings.TrimPrefix(e.Service, "/") + "/" + strings.TrimPrefix(e.Method, "/")
}

// Clone independently copies Meta and Raw only. Body, Delivery and Session
// remain shared; cloning does not transfer ownership or extend their lifetime.
func (e *Envelope) Clone() *Envelope {
	if e == nil {
		return nil
	}
	cp := *e
	cp.Meta = e.Meta.Clone()
	cp.Raw = slices.Clone(e.Raw)
	return &cp
}
