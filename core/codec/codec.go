// Package codec defines payload serialization, bounded compression,
// zero-reflection HTTP parameter binding, per-stream codec negotiation, and
// two-stage EnvelopeCodec contracts.
package codec

import (
	"context"
	"slices"
	"strings"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
)

// Serializer marshals and unmarshals message payloads.
type Serializer interface {
	Name() string
	ContentType() string
	Marshal(v any) ([]byte, error)
	Unmarshal(data []byte, v any) error
}

// Compressor compresses and decompresses message payloads while enforcing maxDecompressedBytes.
type Compressor interface {
	Name() string
	Compress(src []byte) ([]byte, error)
	Decompress(src []byte, maxDecompressedBytes int) ([]byte, error)
}

// ParamBinder is implemented by generated request structs to bind Path/Query/Header/Cookie
// parameters without runtime reflection.
type ParamBinder interface {
	BindParam(source contract.ParamSource, name string, values []string) error
}

// Registry holds supported Serializers, Compressors, and size bounds for a protocol stack.
type Registry struct {
	DefaultSerializer   Serializer
	Serializers         map[string]Serializer
	DefaultCompressor   Compressor
	Compressors         map[string]Compressor
	MaxRecvMsgSize      int
	MaxSendMsgSize      int
	MaxDecompressedSize int
}

// NewRegistry creates a codec Registry initialized with RawSerializer and IdentityCompressor defaults.
func NewRegistry() *Registry {
	id := IdentityCompressor{}
	raw := RawSerializer{}
	return &Registry{
		DefaultSerializer: raw,
		Serializers: map[string]Serializer{
			raw.Name():        raw,
			raw.ContentType(): raw,
		},
		DefaultCompressor: id,
		Compressors: map[string]Compressor{
			"":        id,
			id.Name(): id,
		},
		MaxRecvMsgSize:      transport.DefaultMaxRecvMsgSize,
		MaxSendMsgSize:      transport.DefaultMaxSendMsgSize,
		MaxDecompressedSize: transport.DefaultMaxDecompressedSize,
	}
}

// RegisterSerializer registers s by both its short Name() and ContentType().
func (r *Registry) RegisterSerializer(s Serializer) {
	if r == nil || s == nil {
		return
	}
	if r.Serializers == nil {
		r.Serializers = make(map[string]Serializer)
	}
	if s.Name() != "" {
		r.Serializers[strings.ToLower(s.Name())] = s
	}
	if s.ContentType() != "" {
		r.Serializers[normalizeMediaType(s.ContentType())] = s
	}
}

// RegisterCompressor registers c by its Name().
func (r *Registry) RegisterCompressor(c Compressor) {
	if r == nil || c == nil {
		return
	}
	if r.Compressors == nil {
		r.Compressors = make(map[string]Compressor)
	}
	r.Compressors[strings.ToLower(c.Name())] = c
}

// ResolveSerializer looks up a Serializer matching contentType (stripping parameters like "; charset=utf-8").
func (r *Registry) ResolveSerializer(contentType string) (Serializer, bool) {
	if r == nil {
		return nil, false
	}
	norm := normalizeMediaType(contentType)
	if norm == "" {
		return r.DefaultSerializer, r.DefaultSerializer != nil
	}
	if s, ok := r.Serializers[norm]; ok {
		return s, true
	}
	// Match "+json" / "+proto" suffix aliases if registered as base format.
	if _, suffix, ok := strings.Cut(norm, "+"); ok {
		if s, ok := r.Serializers[suffix]; ok {
			return s, true
		}
	}
	return nil, false
}

// ResolveCompressor looks up a Compressor matching encoding name (empty or "identity" returns IdentityCompressor).
func (r *Registry) ResolveCompressor(encoding string) (Compressor, bool) {
	norm := strings.ToLower(strings.TrimSpace(encoding))
	if norm == "" || norm == "identity" {
		if r != nil && r.DefaultCompressor != nil && r.DefaultCompressor.Name() == "identity" {
			return r.DefaultCompressor, true
		}
		return IdentityCompressor{}, true
	}
	if r == nil {
		return nil, false
	}
	c, ok := r.Compressors[norm]
	return c, ok
}

func (r *Registry) EffectiveMaxRecvSize() int {
	if r != nil && r.MaxRecvMsgSize > 0 {
		return r.MaxRecvMsgSize
	}
	return transport.DefaultMaxRecvMsgSize
}

func (r *Registry) EffectiveMaxSendSize() int {
	if r != nil && r.MaxSendMsgSize > 0 {
		return r.MaxSendMsgSize
	}
	return transport.DefaultMaxSendMsgSize
}

func (r *Registry) EffectiveMaxDecompressedSize() int {
	if r != nil && r.MaxDecompressedSize > 0 {
		return r.MaxDecompressedSize
	}
	return transport.DefaultMaxDecompressedSize
}

// EnvelopeCodec translates between wire Packets and canonical message.Envelopes
// using two-stage OperationLookup resolution.
type EnvelopeCodec interface {
	Name() string
	DecodeRequest(ctx context.Context, ps transport.PacketStream, pkt *transport.Packet, lookup contract.OperationLookup, reg *Registry) (*message.Envelope, *contract.OperationSpec, error)
	EncodeResponse(ctx context.Context, env *message.Envelope, respErr error, spec *contract.OperationSpec, reg *Registry) (*transport.Packet, error)
	EncodeRequest(ctx context.Context, env *message.Envelope, spec *contract.OperationSpec, reg *Registry) (*transport.Packet, error)
	DecodeResponse(ctx context.Context, ps transport.PacketStream, pkt *transport.Packet, spec *contract.OperationSpec, reg *Registry) (*message.Envelope, error)
}

// StreamHeadResolver allows an EnvelopeCodec to resolve an incoming stream's OperationSpec
// and headers from StreamHead before reading frame payloads (supporting 0-message streams
// and protocol-level head validation).
type StreamHeadResolver interface {
	ResolveStreamHead(ctx context.Context, ps transport.PacketStream, lookup contract.OperationLookup, reg *Registry) (*message.Envelope, *contract.OperationSpec, error)
}

// StreamFinalizer allows an EnvelopeCodec to emit a terminal packet or trailing metadata
// when a streaming handler finishes (e.g. gRPC trailers or Connect EndStreamResponse).
type StreamFinalizer interface {
	EncodeStreamEnd(ctx context.Context, ps transport.PacketStream, headWritten bool, streamErr error, spec *contract.OperationSpec, reg *Registry) (*transport.Packet, error)
}

// StreamEOFHandler allows a client-side EnvelopeCodec to translate io.EOF (such as empty
// Trailers-Only error responses or clean gRPC stream EOF) into an envelope or error.
type StreamEOFHandler interface {
	HandleEOF(ctx context.Context, ps transport.PacketStream, spec *contract.OperationSpec, reg *Registry) (*message.Envelope, error)
}

// StreamHeadPreparer allows a client-side EnvelopeCodec to populate protocol headers and
// transport attributes on outgoing StreamHead before opening a bidirectional stream.
type StreamHeadPreparer interface {
	PrepareStreamHead(ctx context.Context, env *message.Envelope, spec *contract.OperationSpec, reg *Registry, head *transport.StreamHead) error
}

// ResolvedHead carries the Envelope and OperationSpec already decoded by
// StreamHeadResolver so unary DecodeRequest can avoid duplicating header parsing.
type ResolvedHead struct {
	Env  *message.Envelope
	Spec *contract.OperationSpec
}

type resolvedHeadKey struct{}

// WithResolvedHead attaches a pre-resolved StreamHead result to ctx.
func WithResolvedHead(ctx context.Context, env *message.Envelope, spec *contract.OperationSpec) context.Context {
	return context.WithValue(ctx, resolvedHeadKey{}, ResolvedHead{Env: env, Spec: spec})
}

// ResolvedHeadFromContext retrieves a pre-resolved StreamHead result if present.
func ResolvedHeadFromContext(ctx context.Context) (ResolvedHead, bool) {
	if ctx == nil {
		return ResolvedHead{}, false
	}
	rh, ok := ctx.Value(resolvedHeadKey{}).(ResolvedHead)
	return rh, ok && rh.Env != nil
}

type requestMetaKey struct{}

// WithRequestMeta attaches cloned inbound request metadata to ctx so protocol
// encoders (such as CloudEvents) can preserve reply_to/correlation headers even
// for typed handlers that construct fresh response envelopes or return errors.
func WithRequestMeta(ctx context.Context, meta message.Metadata) context.Context {
	if len(meta) == 0 {
		return ctx
	}
	return context.WithValue(ctx, requestMetaKey{}, meta.Clone())
}

// RequestMetaFromContext retrieves cloned inbound request metadata from ctx, if present.
func RequestMetaFromContext(ctx context.Context) (message.Metadata, bool) {
	if ctx == nil {
		return nil, false
	}
	m, ok := ctx.Value(requestMetaKey{}).(message.Metadata)
	return m, ok && len(m) > 0
}

// IdentityCompressor performs no compression while enforcing maxDecompressedBytes bounds.
type IdentityCompressor struct{}

func (IdentityCompressor) Name() string { return "identity" }

func (IdentityCompressor) Compress(src []byte) ([]byte, error) {
	return slices.Clone(src), nil
}

func (IdentityCompressor) Decompress(src []byte, maxDecompressedBytes int) ([]byte, error) {
	if maxDecompressedBytes <= 0 {
		maxDecompressedBytes = transport.DefaultMaxDecompressedSize
	}
	if len(src) > maxDecompressedBytes {
		return nil, errors.Newf(errors.CodeResourceExhausted,
			"payload size %d exceeds max decompressed size %d", len(src), maxDecompressedBytes)
	}
	return slices.Clone(src), nil
}

// RawSerializer handles raw []byte / *[]byte payloads with zero transformation.
type RawSerializer struct{}

func (RawSerializer) Name() string        { return "raw" }
func (RawSerializer) ContentType() string { return "application/octet-stream" }

func (RawSerializer) Marshal(v any) ([]byte, error) {
	switch b := v.(type) {
	case nil:
		return nil, nil
	case []byte:
		return slices.Clone(b), nil
	case *[]byte:
		if b == nil {
			return nil, nil
		}
		return slices.Clone(*b), nil
	default:
		return nil, errors.Newf(errors.CodeInvalidArgument, "RawSerializer expects []byte, got %T", v)
	}
}

func (RawSerializer) Unmarshal(data []byte, v any) error {
	switch target := v.(type) {
	case nil:
		return nil
	case *[]byte:
		if target == nil {
			return errors.New(errors.CodeInvalidArgument, "RawSerializer received nil *[]byte target")
		}
		*target = slices.Clone(data)
		return nil
	default:
		return errors.Newf(errors.CodeInvalidArgument, "RawSerializer expects *[]byte target, got %T", v)
	}
}

func normalizeMediaType(ct string) string {
	base, _, _ := strings.Cut(ct, ";")
	return strings.ToLower(strings.TrimSpace(base))
}
