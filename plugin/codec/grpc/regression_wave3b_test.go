package grpccodec_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"testing"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/protocol/binmeta"
	"github.com/argos-io/argos/core/protocol/envelope5"
	"github.com/argos-io/argos/core/transport"
	grpccodec "github.com/argos-io/argos/plugin/codec/grpc"
	gzipcodec "github.com/argos-io/argos/plugin/codec/gzip"
)

type recordingStubPS struct {
	head     transport.StreamHead
	pkts     []*transport.Packet
	trailers message.Metadata
	written  []message.Metadata
}

func (s *recordingStubPS) Context() context.Context                              { return context.Background() }
func (s *recordingStubPS) Head() transport.StreamHead                            { return s.head }
func (s *recordingStubPS) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (s *recordingStubPS) WritePacket(context.Context, *transport.Packet) error  { return nil }
func (s *recordingStubPS) Trailers() message.Metadata                            { return s.trailers }
func (s *recordingStubPS) WriteTrailers(md message.Metadata) error {
	s.written = append(s.written, md.Clone())
	s.trailers = md.Clone()
	return nil
}
func (s *recordingStubPS) CloseWrite() error { return nil }
func (s *recordingStubPS) Close() error      { return nil }
func (s *recordingStubPS) ReadPacket(context.Context) (*transport.Packet, error) {
	if len(s.pkts) == 0 {
		return nil, io.EOF
	}
	p := s.pkts[0]
	s.pkts = s.pkts[1:]
	return p, nil
}

func TestGRPCWave3BRegressions(t *testing.T) {
	t.Parallel()

	p := grpccodec.NewProtocol()
	c := p.Codec()
	creg := p.CodecRegistry()
	reg, unarySpec, srvStreamSpec, _, _ := makeEchoSpecs()

	// 1. Reject _mcp service in ResolveStreamHead and DecodeRequest.
	mcpPS := &recordingStubPS{head: transport.StreamHead{
		Method:  "POST",
		Path:    "/_mcp/tools/list",
		Headers: message.Metadata{"content-type": {"application/grpc+json"}},
	}}
	if _, _, err := c.(codec.StreamHeadResolver).ResolveStreamHead(t.Context(), mcpPS, reg, creg); errors.CodeOf(err) != errors.CodeUnimplemented {
		t.Fatalf("ResolveStreamHead(_mcp): want UNIMPLEMENTED, got %v", err)
	}
	if _, _, err := c.DecodeRequest(t.Context(), mcpPS, &transport.Packet{}, reg, creg); errors.CodeOf(err) != errors.CodeUnimplemented {
		t.Fatalf("DecodeRequest(_mcp): want UNIMPLEMENTED, got %v", err)
	}

	// 2. Enforce POST method when head.Method != "".
	for _, m := range []string{"GET", "PUT"} {
		badPS := &recordingStubPS{head: transport.StreamHead{
			Method:  m,
			Path:    "/" + unarySpec.Operation.FullMethod(),
			Headers: message.Metadata{"content-type": {"application/grpc+json"}},
		}}
		if _, _, err := c.(codec.StreamHeadResolver).ResolveStreamHead(t.Context(), badPS, reg, creg); errors.CodeOf(err) != errors.CodeUnimplemented {
			t.Fatalf("ResolveStreamHead(%s): want UNIMPLEMENTED, got %v", m, err)
		}
		if _, _, err := c.DecodeRequest(t.Context(), badPS, &transport.Packet{}, reg, creg); errors.CodeOf(err) != errors.CodeUnimplemented {
			t.Fatalf("DecodeRequest(%s): want UNIMPLEMENTED, got %v", m, err)
		}
	}

	// 3. Reuse ResolvedHeadFromContext (skips re-validating invalid -bin header and lookup).
	cachedEnv := &message.Envelope{
		Service: unarySpec.Operation.Service,
		Method:  unarySpec.Operation.Name,
		Pattern: message.PatternUnary,
		Meta:    message.Metadata{"x-cached": {"yes"}},
	}
	rhCtx := codec.WithResolvedHead(t.Context(), cachedEnv, unarySpec)
	badBinPS := &recordingStubPS{head: transport.StreamHead{
		Method:  "POST",
		Path:    "/" + unarySpec.Operation.FullMethod(),
		Headers: message.Metadata{"content-type": {"application/grpc+json"}, "bad-bin": {"!!!not-base64!!!"}},
	}}
	env, spec, err := c.DecodeRequest(rhCtx, badBinPS, &transport.Packet{Payload: []byte(`{"message":"ok"}`)}, contract.NewRegistry(), creg)
	if err != nil || spec != unarySpec || env.Meta.Get("x-cached") != "yes" {
		t.Fatalf("expected ResolvedHead reuse, got env=%+v spec=%+v err=%v", env, spec, err)
	}

	// 4. Compressed 0-byte frames run through comp.Decompress.
	_, _, err = c.DecodeRequest(t.Context(), nil, &transport.Packet{
		Attrs:   map[string]string{"http.method": "POST", "http.path": "/" + unarySpec.Operation.FullMethod()},
		Headers: message.Metadata{"content-type": {"application/grpc+json"}, "grpc-encoding": {"gzip"}},
		Flags:   envelope5.FlagCompressed,
	}, reg, creg)
	if errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("compressed 0-byte request frame: want INVALID_ARGUMENT, got %v", err)
	}
	_, err = c.DecodeResponse(t.Context(), nil, &transport.Packet{
		Headers:  message.Metadata{"content-type": {"application/grpc+json"}, "grpc-encoding": {"gzip"}},
		Attrs:    map[string]string{"http.status": "200"},
		Flags:    envelope5.FlagCompressed,
		Trailers: message.Metadata{"grpc-status": {"0"}},
	}, unarySpec, creg)
	if errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("compressed 0-byte response frame: want INVALID_ARGUMENT, got %v", err)
	}

	// 5. gRPC-Web compressed trailer frame (0x81): decompress, deliver via WriteTrailers, enforce bounds.
	gz := gzipcodec.Compressor{}
	trlBytes := []byte("grpc-status: 0\r\nx-web-trl: hello\r\n")
	compTrl, err := gz.Compress(trlBytes)
	if err != nil {
		t.Fatalf("Compress trailer: %v", err)
	}
	webPS := &recordingStubPS{
		head: transport.StreamHead{
			Headers: message.Metadata{"content-type": {"application/grpc-web+json"}, "grpc-encoding": {"gzip"}},
			Attrs:   map[string]string{"http.status": "200"},
		},
		pkts: []*transport.Packet{{
			Flags:   envelope5.FlagGRPCWebTrailer | envelope5.FlagCompressed,
			Payload: compTrl,
		}},
	}
	if _, err := c.DecodeResponse(t.Context(), webPS, &transport.Packet{Payload: []byte(`{"message":"ok"}`)}, unarySpec, creg); err != nil {
		t.Fatalf("compressed gRPC-Web trailer frame failed: %v", err)
	}
	if len(webPS.written) == 0 || webPS.written[0].Get("x-web-trl") != "hello" {
		t.Fatalf("expected WriteTrailers to receive x-web-trl=hello, got %+v", webPS.written)
	}
	smallReg := *creg
	smallReg.MaxRecvMsgSize = 10
	smallPS := &recordingStubPS{head: webPS.head}
	_, err = c.DecodeResponse(t.Context(), smallPS, &transport.Packet{
		Flags:   envelope5.FlagGRPCWebTrailer | envelope5.FlagCompressed,
		Payload: compTrl,
	}, srvStreamSpec, &smallReg)
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("oversized compressed gRPC-Web trailer: want RESOURCE_EXHAUSTED, got %v", err)
	}

	// 6. Missing grpc-status must fail with CodeInternal (never silent OK).
	noStatusPS := &recordingStubPS{
		head:     transport.StreamHead{Headers: message.Metadata{"content-type": {"application/grpc+json"}}, Attrs: map[string]string{"http.status": "200"}},
		trailers: message.Metadata{"x-custom": {"only"}},
	}
	if _, err := c.DecodeResponse(t.Context(), noStatusPS, &transport.Packet{Payload: []byte(`{"message":"ok"}`)}, unarySpec, creg); errors.CodeOf(err) != errors.CodeInternal {
		t.Fatalf("unary ps without grpc-status: want INTERNAL, got %v", err)
	}
	if _, err := c.DecodeResponse(t.Context(), nil, &transport.Packet{
		Headers: message.Metadata{"content-type": {"application/grpc+json"}},
		Attrs:   map[string]string{"http.status": "200"},
		Payload: []byte(`{"message":"ok"}`),
	}, unarySpec, creg); errors.CodeOf(err) != errors.CodeInternal {
		t.Fatalf("unary pkt without grpc-status: want INTERNAL, got %v", err)
	}
	if _, err := c.DecodeResponse(t.Context(), nil, &transport.Packet{
		Headers: message.Metadata{"content-type": {"application/grpc-web+json"}},
		Attrs:   map[string]string{"http.status": "200"},
		Flags:   envelope5.FlagGRPCWebTrailer,
		Payload: []byte("x-custom: only\r\n"),
	}, srvStreamSpec, creg); errors.CodeOf(err) != errors.CodeInternal {
		t.Fatalf("gRPC-Web trailer without grpc-status: want INTERNAL, got %v", err)
	}

	// 7. EncodeStreamEnd merges custom trailers from ps.Trailers() without clobbering grpc-status.
	endPS := &recordingStubPS{
		head:     transport.StreamHead{Headers: message.Metadata{"content-type": {"application/grpc+json"}}},
		trailers: message.Metadata{"x-custom-trl": {"v1"}, "grpc-status": {"99"}},
	}
	endPkt, err := c.(codec.StreamFinalizer).EncodeStreamEnd(t.Context(), endPS, true, errors.New(errors.CodeNotFound, "missing"), srvStreamSpec, creg)
	if err != nil {
		t.Fatalf("EncodeStreamEnd: %v", err)
	}
	if endPkt.Trailers.Get("x-custom-trl") != "v1" || endPkt.Trailers.Get("grpc-status") != "5" {
		t.Fatalf("unexpected merged trailers: %+v", endPkt.Trailers)
	}
	webEndPS := &recordingStubPS{
		head:     transport.StreamHead{Headers: message.Metadata{"content-type": {"application/grpc-web+json"}}},
		trailers: message.Metadata{"x-custom-trl": {"w1"}},
	}
	webEndPkt, err := c.(codec.StreamFinalizer).EncodeStreamEnd(t.Context(), webEndPS, true, nil, srvStreamSpec, creg)
	if err != nil {
		t.Fatalf("EncodeStreamEnd(web): %v", err)
	}
	if !bytes.Contains(webEndPkt.Payload, []byte("x-custom-trl: w1")) || !bytes.Contains(webEndPkt.Payload, []byte("grpc-status: 0")) {
		t.Fatalf("unexpected gRPC-Web end trailers: %q", webEndPkt.Payload)
	}

	// 8. Clamp overflowing status code in status_wire.go decodeStatusDetails & ParseUint in statusErrorFromMeta.
	var statusWire []byte
	statusWire = binary.AppendUvarint(statusWire, 1<<3|0) // field 1, varint
	statusWire = binary.AppendUvarint(statusWire, (uint64(1)<<32)+uint64(errors.CodeNotFound))
	_, err = c.DecodeResponse(t.Context(), nil, &transport.Packet{
		Headers: message.Metadata{
			"content-type":            {"application/grpc+json"},
			"grpc-status":             {"13"},
			"grpc-status-details-bin": {binmeta.EncodeValue(statusWire)},
		},
		Attrs: map[string]string{"http.status": "200"},
	}, nil, creg)
	if errors.CodeOf(err) != errors.CodeInternal {
		t.Fatalf("status-details-bin overflow: want INTERNAL (not truncated NOT_FOUND), got %v", err)
	}
	_, err = c.DecodeResponse(t.Context(), nil, &transport.Packet{
		Headers: message.Metadata{
			"content-type": {"application/grpc+json"},
			"grpc-status":  {"18446744073709551615"},
		},
		Attrs: map[string]string{"http.status": "200"},
	}, nil, creg)
	if errors.CodeOf(err) != errors.CodeUnknown {
		t.Fatalf("uint64 max grpc-status: want UNKNOWN, got %v", err)
	}
	if _, err := c.DecodeResponse(t.Context(), nil, &transport.Packet{
		Headers: message.Metadata{"content-type": {"application/grpc+json"}, "grpc-status": {"+5"}},
		Attrs:   map[string]string{"http.status": "200"},
	}, nil, creg); errors.CodeOf(err) != errors.CodeUnknown {
		t.Fatalf("signed grpc-status +5: want UNKNOWN, got %v", err)
	}
}
