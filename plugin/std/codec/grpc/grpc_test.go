package grpccodec_test

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/protocol/binmeta"
	"github.com/argos-io/argos/core/protocol/envelope5"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	grpccodec "github.com/argos-io/argos/plugin/std/codec/grpc"
	httptransport "github.com/argos-io/argos/plugin/std/transport/http"
	"github.com/argos-io/argos/testing/argostest"
)

type echoMsg struct {
	Message string `json:"message"`
	Count   int32  `json:"count,omitempty"`
}

func makeEchoSpecs() (*contract.Registry, *contract.OperationSpec, *contract.OperationSpec, *contract.OperationSpec, *contract.OperationSpec) {
	reg := contract.NewRegistry()

	unarySpec := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "test.v1.EchoService",
			Name:    "Echo",
			Pattern: contract.PatternUnary,
		},
		NewRequest:  func() any { return &echoMsg{} },
		NewResponse: func() any { return &echoMsg{} },
	}
	srvStreamSpec := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "test.v1.EchoService",
			Name:    "ServerStream",
			Pattern: contract.PatternServerStream,
		},
		NewRequest:  func() any { return &echoMsg{} },
		NewResponse: func() any { return &echoMsg{} },
	}
	cliStreamSpec := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "test.v1.EchoService",
			Name:    "ClientStream",
			Pattern: contract.PatternClientStream,
		},
		NewRequest:  func() any { return &echoMsg{} },
		NewResponse: func() any { return &echoMsg{} },
	}
	bidiSpec := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "test.v1.EchoService",
			Name:    "BidiStream",
			Pattern: contract.PatternBidiStream,
		},
		NewRequest:  func() any { return &echoMsg{} },
		NewResponse: func() any { return &echoMsg{} },
	}

	for _, sp := range []*contract.OperationSpec{unarySpec, srvStreamSpec, cliStreamSpec, bidiSpec} {
		_ = reg.Register(sp)
	}
	return reg, unarySpec, srvStreamSpec, cliStreamSpec, bidiSpec
}

func TestGRPCAndGRPCWebConformance(t *testing.T) {
	t.Parallel()

	_, unarySpec, _, _, _ := makeEchoSpecs()
	reqEnv := &message.Envelope{
		Service: "test.v1.EchoService",
		Method:  "Echo",
		Pattern: message.PatternUnary,
		Body:    &echoMsg{Message: "hello", Count: 1},
	}
	respEnv := &message.Envelope{
		Service: "test.v1.EchoService",
		Method:  "Echo",
		Pattern: message.PatternUnary,
		Body:    &echoMsg{Message: "world", Count: 2},
	}

	t.Run("gRPC", func(t *testing.T) {
		argostest.VerifyFramer(t, grpccodec.NewProtocol().NewFramer())
		argostest.VerifyCodec(t, grpccodec.NewProtocol(), unarySpec, reqEnv, respEnv)
	})
	t.Run("gRPC-Web", func(t *testing.T) {
		p := grpccodec.NewProtocol(grpccodec.WithWebMode(true))
		argostest.VerifyFramer(t, p.NewFramer())
		argostest.VerifyCodec(t, p, unarySpec, reqEnv, respEnv)
	})
}

func TestGRPCMatchAndTimeoutAndCompression(t *testing.T) {
	t.Parallel()

	p := grpccodec.NewProtocol(grpccodec.WithCompressor("gzip"))
	if !p.Match(transport.StreamHead{Headers: message.Metadata{"content-type": []string{"application/grpc"}}}) {
		t.Fatal("expected match for application/grpc")
	}
	if !p.Match(transport.StreamHead{Headers: message.Metadata{"content-type": []string{"application/grpc+proto; charset=utf-8"}}}) {
		t.Fatal("expected match for application/grpc+proto")
	}
	if !p.Match(transport.StreamHead{Headers: message.Metadata{"content-type": []string{"application/grpc-web+json"}}}) {
		t.Fatal("expected match for application/grpc-web+json")
	}
	if p.Match(transport.StreamHead{Headers: message.Metadata{"content-type": []string{"application/connect+proto"}}}) {
		t.Fatal("should not match Connect content-type")
	}

	reg, unarySpec, _, _, _ := makeEchoSpecs()
	c := p.Codec()
	creg := p.CodecRegistry()

	// Invalid grpc-timeout
	_, _, err := c.DecodeRequest(t.Context(), nil, &transport.Packet{
		Attrs:   map[string]string{"http.method": "POST", "http.path": "/test.v1.EchoService/Echo"},
		Headers: message.Metadata{"content-type": []string{"application/grpc+json"}, "grpc-timeout": []string{"-5m"}},
	}, reg, creg)
	if errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected InvalidArgument on invalid timeout, got %v", err)
	}

	// Zero grpc-timeout -> immediate DeadlineExceeded
	_, _, err = c.DecodeRequest(t.Context(), nil, &transport.Packet{
		Attrs:   map[string]string{"http.method": "POST", "http.path": "/test.v1.EchoService/Echo"},
		Headers: message.Metadata{"content-type": []string{"application/grpc+json"}, "grpc-timeout": []string{"0n"}},
	}, reg, creg)
	if errors.CodeOf(err) != errors.CodeDeadlineExceeded {
		t.Fatalf("expected DeadlineExceeded on 0n timeout, got %v", err)
	}

	// Valid positive timeout propagates as MetaDeadline and preserves binary headers
	reqPkt, err := c.EncodeRequest(t.Context(), &message.Envelope{
		Service: "test.v1.EchoService",
		Method:  "Echo",
		Meta: message.Metadata{
			message.MetaDeadline: []string{"1500"},
			"x-bin-bin":          []string{binmeta.EncodeValue([]byte{0xDE, 0xAD, 0xBE, 0xEF})},
		},
		Body: &echoMsg{Message: "compressed", Count: 42},
	}, unarySpec, creg)
	if err != nil {
		t.Fatalf("EncodeRequest failed: %v", err)
	}
	if reqPkt.Flags&envelope5.FlagCompressed == 0 {
		t.Fatal("expected compressed flag on gzip-configured EncodeRequest")
	}
	decEnv, _, err := c.DecodeRequest(t.Context(), nil, reqPkt, reg, creg)
	if err != nil {
		t.Fatalf("DecodeRequest failed: %v", err)
	}
	gotMsg := decEnv.Body.(*echoMsg)
	if gotMsg.Message != "compressed" || gotMsg.Count != 42 {
		t.Fatalf("decoded body mismatch: %+v", gotMsg)
	}
	if decEnv.Meta.Get(message.MetaDeadline) == "" {
		t.Fatal("expected x-argos-deadline-ms converted from grpc-timeout")
	}
}

func startEchoGRPCServer(t *testing.T, opts ...grpccodec.Option) (*server.Server, string, *contract.OperationSpec, *contract.OperationSpec, *contract.OperationSpec, *contract.OperationSpec, func()) {
	t.Helper()

	st, err := httptransport.Listen("127.0.0.1:0", httptransport.WithProtocols(true, true, true))
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	_, unarySpec, srvStreamSpec, cliStreamSpec, bidiSpec := makeEchoSpecs()
	srv := server.New(
		server.WithTransports(st),
		server.WithProtocols(grpccodec.NewProtocol(opts...)),
	)

	if err := srv.RegisterUnary(unarySpec, func(ctx context.Context, env *message.Envelope) (*message.Envelope, error) {
		req := env.Body.(*echoMsg)
		if req.Message == "fail" {
			return nil, errors.New(errors.CodePermissionDenied, "access denied%check").
				WithDetails(errors.Detail{Type: "google.rpc.ErrorInfo", Value: []byte{0x0A, 0x04, 't', 'e', 's', 't'}})
		}
		if req.Message == "deadline" {
			dl, ok := ctx.Deadline()
			if !ok {
				return nil, errors.New(errors.CodeFailedPrecondition, "missing deadline on context")
			}
			return &message.Envelope{Body: &echoMsg{Message: "dl:" + time.Until(dl).Round(time.Millisecond).String(), Count: req.Count}}, nil
		}
		meta := make(message.Metadata)
		if v := env.Meta.Get("x-trace-bin"); v != "" {
			meta.Set("x-trace-bin", v)
		}
		return &message.Envelope{
			Meta: meta,
			Body: &echoMsg{Message: "echo:" + req.Message, Count: req.Count + 1},
		}, nil
	}); err != nil {
		t.Fatalf("RegisterUnary failed: %v", err)
	}

	if err := srv.RegisterStream(srvStreamSpec, func(_ context.Context, s pipeline.Stream) error {
		env, err := s.Recv()
		if err != nil {
			return err
		}
		req := env.Body.(*echoMsg)
		if req.Message == "empty" {
			return nil
		}
		for i := int32(0); i < req.Count; i++ {
			if req.Message == "fail_mid" && i == 1 {
				return errors.New(errors.CodeAborted, "midstream abort").
					WithDetails(errors.Detail{Type: "test.v1.Reason", Value: []byte("boom")})
			}
			if err := s.Send(&message.Envelope{Body: &echoMsg{Message: req.Message, Count: i}}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("RegisterStream(ServerStream) failed: %v", err)
	}

	if err := srv.RegisterStream(cliStreamSpec, func(_ context.Context, s pipeline.Stream) error {
		var total int32
		var parts string
		for {
			env, err := s.Recv()
			if err == io.EOF {
				break
			}
			if err != nil {
				return err
			}
			req := env.Body.(*echoMsg)
			total += req.Count
			if parts != "" {
				parts += ","
			}
			parts += req.Message
		}
		return s.Send(&message.Envelope{Body: &echoMsg{Message: parts, Count: total}})
	}); err != nil {
		t.Fatalf("RegisterStream(ClientStream) failed: %v", err)
	}

	if err := srv.RegisterStream(bidiSpec, func(_ context.Context, s pipeline.Stream) error {
		for {
			env, err := s.Recv()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			req := env.Body.(*echoMsg)
			if err := s.Send(&message.Envelope{Body: &echoMsg{Message: "bidi:" + req.Message, Count: req.Count * 2}}); err != nil {
				return err
			}
		}
	}); err != nil {
		t.Fatalf("RegisterStream(BidiStream) failed: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx) }()

	return srv, st.Addr(), unarySpec, srvStreamSpec, cliStreamSpec, bidiSpec, func() {
		cancel()
		_ = srv.Drain(context.Background())
		<-done
	}
}

func TestGRPCLoopbackH2CAndGRPCWeb(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		webMode bool
	}{
		{name: "NativeGRPC_H2C", webMode: false},
		{name: "GRPCWeb_HTTP1", webMode: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			srv, addr, unarySpec, srvStreamSpec, cliStreamSpec, bidiSpec, cleanup := startEchoGRPCServer(t, grpccodec.WithCompressor("gzip"))
			defer cleanup()

			ct := httptransport.NewClientTransport(httptransport.WithForceH2C(!tc.webMode))
			defer ct.Close(t.Context())
			cliProto := grpccodec.NewProtocol(
				grpccodec.WithWebMode(tc.webMode),
				grpccodec.WithCompressor("gzip"),
			)
			cli := client.New(
				client.WithTarget(addr),
				client.WithTransport(ct),
				client.WithProtocol(cliProto),
				client.WithContracts(srv.Contracts()),
				client.WithSelector(&naming.Selector{}),
			)

			// 1. Unary OK with -bin metadata & gzip
			binBytes := []byte{0x01, 0xFF, 0x42}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			resp, err := cli.Invoke(ctx, &message.Envelope{
				Meta: message.Metadata{"x-trace-bin": []string{binmeta.EncodeValue(binBytes)}},
				Body: &echoMsg{Message: "ping", Count: 9},
			}, unarySpec)
			if err != nil {
				t.Fatalf("Unary Invoke failed: %v", err)
			}
			got := resp.Body.(*echoMsg)
			if got.Message != "echo:ping" || got.Count != 10 {
				t.Fatalf("unexpected unary response: %+v", got)
			}
			rawBin, decErr := binmeta.DecodeValue(resp.Meta.Get("x-trace-bin"))
			if decErr != nil || string(rawBin) != string(binBytes) {
				t.Fatalf("binary header mismatch: %v err=%v", rawBin, decErr)
			}

			// 2. Unary Error with google.rpc.Status Details + % encoding
			_, err = cli.Invoke(ctx, &message.Envelope{
				Body: &echoMsg{Message: "fail"},
			}, unarySpec)
			ae := errors.From(err)
			if ae == nil || ae.Code != errors.CodePermissionDenied || ae.Message != "access denied%check" {
				t.Fatalf("expected PermissionDenied with decoded message, got %+v", ae)
			}
			if len(ae.Details) != 1 || ae.Details[0].Type != "google.rpc.ErrorInfo" {
				t.Fatalf("expected status details preserved, got %+v", ae.Details)
			}

			// 3. ServerStream OK & empty ServerStream
			st, err := cli.OpenStream(ctx, srvStreamSpec.Operation.Service, srvStreamSpec.Operation.Name, nil)
			if err != nil {
				t.Fatalf("OpenStream ServerStream failed: %v", err)
			}
			if err := st.Send(&message.Envelope{Body: &echoMsg{Message: "item", Count: 3}}); err != nil {
				t.Fatalf("ServerStream Send failed: %v", err)
			}
			_ = st.CloseSend()
			var count int32
			for {
				m, rErr := st.Recv()
				if rErr == io.EOF {
					break
				}
				if rErr != nil {
					t.Fatalf("ServerStream Recv failed: %v", rErr)
				}
				count++
				_ = m.Body.(*echoMsg)
			}
			if count != 3 {
				t.Fatalf("expected 3 streamed messages, got %d", count)
			}

			// Empty ServerStream (0 messages, Trailers-Only OK)
			emptySt, err := cli.OpenStream(ctx, srvStreamSpec.Operation.Service, srvStreamSpec.Operation.Name, nil)
			if err != nil {
				t.Fatalf("OpenStream empty ServerStream failed: %v", err)
			}
			_ = emptySt.Send(&message.Envelope{Body: &echoMsg{Message: "empty"}})
			_ = emptySt.CloseSend()
			if _, rErr := emptySt.Recv(); rErr != io.EOF {
				t.Fatalf("expected io.EOF for empty ServerStream, got %v", rErr)
			}

			// ServerStream midstream error with details
			errSt, err := cli.OpenStream(ctx, srvStreamSpec.Operation.Service, srvStreamSpec.Operation.Name, nil)
			if err != nil {
				t.Fatalf("OpenStream fail_mid failed: %v", err)
			}
			_ = errSt.Send(&message.Envelope{Body: &echoMsg{Message: "fail_mid", Count: 3}})
			_ = errSt.CloseSend()
			if _, rErr := errSt.Recv(); rErr != nil {
				t.Fatalf("expected 1st stream frame before error, got %v", rErr)
			}
			_, rErr := errSt.Recv()
			aeStream := errors.From(rErr)
			if aeStream == nil || aeStream.Code != errors.CodeAborted || len(aeStream.Details) != 1 {
				t.Fatalf("expected Aborted with Detail on midstream abort, got %+v", aeStream)
			}

			if !tc.webMode {
				// 4. ClientStream (full-duplex HTTP/2 h2c)
				cs, err := cli.OpenStream(ctx, cliStreamSpec.Operation.Service, cliStreamSpec.Operation.Name, nil)
				if err != nil {
					t.Fatalf("OpenStream ClientStream failed: %v", err)
				}
				for _, m := range []string{"a", "b", "c"} {
					if err := cs.Send(&message.Envelope{Body: &echoMsg{Message: m, Count: 2}}); err != nil {
						t.Fatalf("ClientStream Send failed: %v", err)
					}
				}
				if err := cs.CloseSend(); err != nil {
					t.Fatalf("ClientStream CloseSend failed: %v", err)
				}
				sumResp, err := cs.Recv()
				if err != nil {
					t.Fatalf("ClientStream Recv failed: %v", err)
				}
				if sumResp.Body.(*echoMsg).Message != "a,b,c" || sumResp.Body.(*echoMsg).Count != 6 {
					t.Fatalf("ClientStream mismatch: %+v", sumResp.Body)
				}

				// 5. BidiStream (full-duplex HTTP/2 h2c)
				bs, err := cli.OpenStream(ctx, bidiSpec.Operation.Service, bidiSpec.Operation.Name, nil)
				if err != nil {
					t.Fatalf("OpenStream BidiStream failed: %v", err)
				}
				for i := int32(1); i <= 3; i++ {
					if err := bs.Send(&message.Envelope{Body: &echoMsg{Message: "q", Count: i}}); err != nil {
						t.Fatalf("Bidi Send failed: %v", err)
					}
					r, err := bs.Recv()
					if err != nil {
						t.Fatalf("Bidi Recv failed: %v", err)
					}
					if r.Body.(*echoMsg).Count != i*2 {
						t.Fatalf("Bidi count mismatch: got %d want %d", r.Body.(*echoMsg).Count, i*2)
					}
				}
				_ = bs.CloseSend()
				if _, err := bs.Recv(); err != io.EOF {
					t.Fatalf("expected io.EOF at end of BidiStream, got %v", err)
				}
			}
		})
	}
}
