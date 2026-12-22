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
// If an exact lowercase match is absent (e.g. a mixed-case map literal), it
// falls back to a case-insensitive scan.
func (m Metadata) Get(key string) string {
	if len(m) == 0 {
		return ""
	}
	lk := strings.ToLower(key)
	if vals, ok := m[lk]; ok {
		if len(vals) == 0 {
			return ""
		}
		return vals[0]
	}
	for k, vals := range m {
		if strings.EqualFold(k, lk) && len(vals) > 0 {
			return vals[0]
		}
	}
	return ""
}

// Values returns a copy of all values for the given key.
func (m Metadata) Values(key string) []string {
	if len(m) == 0 {
		return nil
	}
	lk := strings.ToLower(key)
	if vals, ok := m[lk]; ok {
		return slices.Clone(vals)
	}
	for k, vals := range m {
		if strings.EqualFold(k, lk) {
			return slices.Clone(vals)
		}
	}
	return nil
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
	lk := strings.ToLower(key)
	delete(m, lk)
	for k := range m {
		if strings.EqualFold(k, lk) {
			delete(m, k)
		}
	}
}

// Clone returns a deep copy of Metadata with lowercase-normalized keys.
// Keys that differ only in ASCII case are merged in sorted original-key order.
func (m Metadata) Clone() Metadata {
	if len(m) == 0 {
		return make(Metadata)
	}
	out := make(Metadata, len(m))
	var colliding map[string][]string
	for k, vals := range m {
		lk := strings.ToLower(k)
		if _, exists := out[lk]; !exists {
			out[lk] = slices.Clone(vals)
			continue
		}
		if colliding == nil {
			colliding = make(map[string][]string)
		}
		colliding[lk] = nil
	}
	if len(colliding) == 0 {
		return out
	}
	for k := range m {
		lk := strings.ToLower(k)
		if _, isCol := colliding[lk]; isCol {
			colliding[lk] = append(colliding[lk], k)
		}
	}
	for lk, keys := range colliding {
		slices.Sort(keys)
		var merged []string
		for _, k := range keys {
			merged = append(merged, m[k]...)
		}
		out[lk] = merged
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

// DrainReleaser is an optional Delivery extension implemented by MQ transports
// to release an unadmitted message rejected during graceful Server.Drain without
// counting toward redelivery limits, reordering to the tail, or dead-lettering.
type DrainReleaser interface {
	ReleaseOnDrain(ctx context.Context) error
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
