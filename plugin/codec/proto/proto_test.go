package protocodec_test

import (
	"strings"
	"testing"
	"time"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	protocodec "github.com/argos-io/argos/plugin/codec/proto"
	grpccodec "github.com/argos-io/argos/plugin/std/codec/grpc"
	"github.com/argos-io/argos/testing/argostest"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestProtoAndJSONSerializer(t *testing.T) {
	t.Parallel()

	ps := protocodec.Serializer{}
	js := protocodec.JSONSerializer{}

	// Proto binary round-trip using standard well-known proto.Message types
	inStruct, err := structpb.NewStruct(map[string]any{
		"greeting": "hello argos",
		"count":    float64(7),
	})
	if err != nil {
		t.Fatalf("NewStruct failed: %v", err)
	}
	wire, err := ps.Marshal(inStruct)
	if err != nil {
		t.Fatalf("Proto Marshal failed: %v", err)
	}
	var outStruct structpb.Struct
	if err := ps.Unmarshal(wire, &outStruct); err != nil {
		t.Fatalf("Proto Unmarshal failed: %v", err)
	}
	if !proto.Equal(inStruct, &outStruct) {
		t.Fatalf("proto round-trip mismatch: got %v want %v", &outStruct, inStruct)
	}

	// Non-proto rejected cleanly by Serializer
	if _, err := ps.Marshal(struct{ X string }{X: "plain"}); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected InvalidArgument on non-proto value, got %v", err)
	}

	// JSONSerializer protojson fidelity: Int64 stringification, Timestamp RFC3339, Duration
	i64 := wrapperspb.Int64(9007199254740993)
	jInt, err := js.Marshal(i64)
	if err != nil {
		t.Fatalf("JSONSerializer Int64 marshal failed: %v", err)
	}
	if string(jInt) != `"9007199254740993"` {
		t.Fatalf("expected stringified int64 JSON %q, got %s", `"9007199254740993"`, jInt)
	}
	var decInt wrapperspb.Int64Value
	if err := js.Unmarshal(jInt, &decInt); err != nil || decInt.Value != 9007199254740993 {
		t.Fatalf("JSONSerializer Int64 unmarshal mismatch: got %d err=%v", decInt.Value, err)
	}

	ts := timestamppb.New(time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC))
	jTS, err := js.Marshal(ts)
	if err != nil || !strings.Contains(string(jTS), "2026-12-14T10:00:00Z") {
		t.Fatalf("unexpected Timestamp protojson: %s err=%v", jTS, err)
	}

	dur := durationpb.New(2500 * time.Millisecond)
	jDur, err := js.Marshal(dur)
	if err != nil || string(jDur) != `"2.500s"` {
		t.Fatalf("unexpected Duration protojson: %s err=%v", jDur, err)
	}

	// Non-proto fallback + DiscardUnknown
	type plainObj struct {
		Name string `json:"name"`
	}
	jPlain, err := js.Marshal(&plainObj{Name: "fallback"})
	if err != nil {
		t.Fatalf("JSONSerializer fallback marshal failed: %v", err)
	}
	var outPlain plainObj
	if err := js.Unmarshal(jPlain, &outPlain); err != nil || outPlain.Name != "fallback" {
		t.Fatalf("JSONSerializer fallback unmarshal failed: %+v err=%v", outPlain, err)
	}
}

func TestDetailPackUnpackAndDecodeDebug(t *testing.T) {
	t.Parallel()

	src, err := structpb.NewStruct(map[string]any{"reason": "rate_limit", "limit": float64(100)})
	if err != nil {
		t.Fatalf("NewStruct failed: %v", err)
	}
	det, err := protocodec.PackDetail(src)
	if err != nil {
		t.Fatalf("PackDetail failed: %v", err)
	}
	if det.Type != "google.protobuf.Struct" || det.Debug["reason"] != "rate_limit" {
		t.Fatalf("unexpected packed detail: %+v", det)
	}

	var dst structpb.Struct
	if err := protocodec.UnpackDetail(det, &dst); err != nil {
		t.Fatalf("UnpackDetail failed: %v", err)
	}
	if !proto.Equal(src, &dst) {
		t.Fatalf("unpacked detail mismatch: got %v want %v", &dst, src)
	}

	// Also verify decoding with type.googleapis.com/ prefix
	det.Type = "type.googleapis.com/google.protobuf.Struct"
	dbg, err := protocodec.DecodeDetailDebug(det, nil)
	if err != nil || dbg["reason"] != "rate_limit" {
		t.Fatalf("DecodeDetailDebug failed: dbg=%v err=%v", dbg, err)
	}
}

func TestRPCPresetsConformance(t *testing.T) {
	t.Parallel()

	spec := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "preset.v1.StructService",
			Name:    "Echo",
			Pattern: contract.PatternUnary,
		},
		NewRequest:  func() any { return &wrapperspb.StringValue{} },
		NewResponse: func() any { return &wrapperspb.StringValue{} },
	}
	reqEnv := &message.Envelope{
		Service: "preset.v1.StructService",
		Method:  "Echo",
		Pattern: message.PatternUnary,
		Body:    wrapperspb.String("proto-req"),
	}
	respEnv := &message.Envelope{
		Service: "preset.v1.StructService",
		Method:  "Echo",
		Pattern: message.PatternUnary,
		Body:    wrapperspb.String("proto-resp"),
	}

	t.Run("gRPC", func(t *testing.T) {
		p := protocodec.NewGRPCProtocol(grpccodec.WithCompressor("gzip"))
		argostest.VerifyCodec(t, p, spec, reqEnv, respEnv)
	})
	t.Run("gRPC-Web", func(t *testing.T) {
		p := protocodec.NewGRPCWebProtocol()
		argostest.VerifyCodec(t, p, spec, reqEnv, respEnv)
	})
	t.Run("Connect", func(t *testing.T) {
		p := protocodec.NewConnectProtocol()
		argostest.VerifyCodec(t, p, spec, reqEnv, respEnv)
	})
}
