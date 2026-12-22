// Package protocodec provides Argos Protobuf Binary & ProtoJSON Serializers,
// google.rpc.* Error Detail helpers, and one-line RPC Presets backed exclusively
// by google.golang.org/protobuf (with zero third-party RPC frameworks).
package protocodec

import (
	"encoding/json"
	"strings"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/errors"
	connectcodec "github.com/argos-io/argos/plugin/codec/connect"
	grpccodec "github.com/argos-io/argos/plugin/codec/grpc"
	gzipcodec "github.com/argos-io/argos/plugin/codec/gzip"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

const typeGoogleAPIsPrefix = "type.googleapis.com/"

// Serializer implements codec.Serializer using google.golang.org/protobuf/proto.
type Serializer struct{}

func (Serializer) Name() string        { return "proto" }
func (Serializer) ContentType() string { return "application/proto" }

func (Serializer) Marshal(v any) ([]byte, error) {
	if v == nil {
		return nil, nil
	}
	msg, ok := v.(proto.Message)
	if !ok {
		return nil, errors.Newf(errors.CodeInvalidArgument, "proto serializer requires proto.Message, got %T", v).
			WithDomain(errors.DomainProtocol)
	}
	out, err := proto.Marshal(msg)
	if err != nil {
		return nil, errors.Wrap(errors.CodeInvalidArgument, "proto marshal failed", err).
			WithDomain(errors.DomainProtocol)
	}
	return out, nil
}

func (Serializer) Unmarshal(data []byte, v any) error {
	if v == nil {
		return nil
	}
	msg, ok := v.(proto.Message)
	if !ok {
		return errors.Newf(errors.CodeInvalidArgument, "proto unserializer requires proto.Message, got %T", v).
			WithDomain(errors.DomainProtocol)
	}
	if len(data) == 0 {
		return nil
	}
	if err := proto.Unmarshal(data, msg); err != nil {
		return errors.Wrap(errors.CodeInvalidArgument, "proto unmarshal failed", err).
			WithDomain(errors.DomainProtocol)
	}
	return nil
}

// JSONSerializer implements codec.Serializer using protojson for proto.Message values
// (supporting camelCase JSON mapping, int64 stringification, Timestamp, Duration, Any, and oneof)
// with transparent encoding/json fallback for non-proto Go structs/maps.
type JSONSerializer struct {
	MarshalOptions   protojson.MarshalOptions
	UnmarshalOptions protojson.UnmarshalOptions
	StrictUnknown    bool
}

func (JSONSerializer) Name() string        { return "json" }
func (JSONSerializer) ContentType() string { return "application/json" }

func (s JSONSerializer) Marshal(v any) ([]byte, error) {
	if v == nil {
		return []byte("null"), nil
	}
	if msg, ok := v.(proto.Message); ok {
		out, err := s.MarshalOptions.Marshal(msg)
		if err != nil {
			return nil, errors.Wrap(errors.CodeInvalidArgument, "protojson marshal failed", err).
				WithDomain(errors.DomainProtocol)
		}
		return out, nil
	}
	out, err := json.Marshal(v)
	if err != nil {
		return nil, errors.Wrap(errors.CodeInvalidArgument, "json marshal failed", err).
			WithDomain(errors.DomainProtocol)
	}
	return out, nil
}

func (s JSONSerializer) Unmarshal(data []byte, v any) error {
	if v == nil || len(data) == 0 {
		return nil
	}
	if msg, ok := v.(proto.Message); ok {
		opts := s.UnmarshalOptions
		if !s.StrictUnknown && !s.UnmarshalOptions.DiscardUnknown {
			opts.DiscardUnknown = true
		}
		if err := opts.Unmarshal(data, msg); err != nil {
			return errors.Wrap(errors.CodeInvalidArgument, "protojson unmarshal failed", err).
				WithDomain(errors.DomainProtocol)
		}
		return nil
	}
	if err := json.Unmarshal(data, v); err != nil {
		return errors.Wrap(errors.CodeInvalidArgument, "json unmarshal failed", err).
			WithDomain(errors.DomainProtocol)
	}
	return nil
}

// PackDetail serializes any proto.Message into an errors.Detail with protobuf wire bytes
// and protojson Debug representation.
func PackDetail(msg proto.Message) (errors.Detail, error) {
	if msg == nil {
		return errors.Detail{}, errors.New(errors.CodeInvalidArgument, "cannot pack nil proto detail")
	}
	raw, err := proto.Marshal(msg)
	if err != nil {
		return errors.Detail{}, errors.Wrap(errors.CodeInvalidArgument, "failed to marshal proto detail", err)
	}
	var debugMap map[string]any
	if jBytes, err := (protojson.MarshalOptions{}).Marshal(msg); err == nil {
		_ = json.Unmarshal(jBytes, &debugMap)
	}
	return errors.Detail{
		Type:  string(msg.ProtoReflect().Descriptor().FullName()),
		Value: raw,
		Debug: debugMap,
	}, nil
}

// UnpackDetail unmarshals an errors.Detail into dst after verifying its message type name.
func UnpackDetail(detail errors.Detail, dst proto.Message) error {
	if dst == nil {
		return errors.New(errors.CodeInvalidArgument, "cannot unpack into nil proto message")
	}
	wantName := string(dst.ProtoReflect().Descriptor().FullName())
	gotName := normalizeTypeName(detail.Type)
	if gotName == "" {
		return errors.Newf(errors.CodeInvalidArgument, "detail type is empty (want %q)", wantName)
	}
	if gotName != wantName {
		return errors.Newf(errors.CodeInvalidArgument, "detail type mismatch: got %q want %q", gotName, wantName)
	}
	if err := proto.Unmarshal(detail.Value, dst); err != nil {
		return errors.Wrap(errors.CodeInvalidArgument, "failed to unmarshal proto detail", err)
	}
	return nil
}

// DecodeDetailDebug resolves an errors.Detail's protobuf type from resolver (defaulting to
// protoregistry.GlobalTypes) and returns a decoded protojson Debug map.
func DecodeDetailDebug(detail errors.Detail, resolver protoregistry.MessageTypeResolver) (map[string]any, error) {
	if resolver == nil {
		resolver = protoregistry.GlobalTypes
	}
	name := normalizeTypeName(detail.Type)
	if name == "" {
		return nil, errors.New(errors.CodeInvalidArgument, "detail type is empty")
	}
	mt, err := resolver.FindMessageByName(protoreflect.FullName(name))
	if err != nil {
		return nil, errors.Wrap(errors.CodeNotFound, "unknown proto detail type "+name, err)
	}
	msg := mt.New().Interface()
	if err := proto.Unmarshal(detail.Value, msg); err != nil {
		return nil, errors.Wrap(errors.CodeInvalidArgument, "failed to unmarshal detail bytes", err)
	}
	jBytes, err := (protojson.MarshalOptions{}).Marshal(msg)
	if err != nil {
		return nil, errors.Wrap(errors.CodeInternal, "failed to format detail as JSON", err)
	}
	var out map[string]any
	if err := json.Unmarshal(jBytes, &out); err != nil {
		return nil, errors.Wrap(errors.CodeInvalidArgument, "failed to decode detail JSON", err)
	}
	return out, nil
}

func normalizeTypeName(t string) string {
	t = strings.TrimSpace(t)
	if t == "" {
		return ""
	}
	t = strings.TrimPrefix(t, typeGoogleAPIsPrefix)
	if idx := strings.LastIndex(t, "/"); idx >= 0 {
		t = t[idx+1:]
	}
	return t
}

// NewRegistry returns a codec.Registry preloaded with Protobuf binary ("proto") as default,
// ProtoJSON ("json"), and bounded Gzip compression ("gzip").
func NewRegistry() *codec.Registry {
	reg := codec.NewRegistry()
	ps := Serializer{}
	reg.DefaultSerializer = ps
	reg.RegisterSerializer(ps)
	reg.RegisterSerializer(JSONSerializer{})
	reg.RegisterCompressor(gzipcodec.Compressor{})
	return reg
}

// NewGRPCProtocol constructs a native gRPC Protocol configured for Protobuf + ProtoJSON + Gzip.
func NewGRPCProtocol(opts ...grpccodec.Option) *grpccodec.Protocol {
	all := make([]grpccodec.Option, 0, len(opts)+1)
	all = append(all, grpccodec.WithRegistry(NewRegistry()))
	all = append(all, opts...)
	return grpccodec.NewProtocol(all...)
}

// NewGRPCWebProtocol constructs a native gRPC-Web Protocol configured for Protobuf + ProtoJSON + Gzip.
func NewGRPCWebProtocol(opts ...grpccodec.Option) *grpccodec.Protocol {
	all := make([]grpccodec.Option, 0, len(opts)+2)
	all = append(all, grpccodec.WithRegistry(NewRegistry()), grpccodec.WithWebMode(true))
	all = append(all, opts...)
	return grpccodec.NewProtocol(all...)
}

// NewConnectProtocol constructs a native Connect RPC Protocol configured for Protobuf + ProtoJSON + Gzip.
func NewConnectProtocol(opts ...connectcodec.Option) *connectcodec.Protocol {
	all := make([]connectcodec.Option, 0, len(opts)+1)
	all = append(all, connectcodec.WithRegistry(NewRegistry()))
	all = append(all, opts...)
	return connectcodec.NewProtocol(all...)
}
