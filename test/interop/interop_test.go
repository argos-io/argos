package interop_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/contract"
	argoserr "github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/protocol/binmeta"
	"github.com/argos-io/argos/core/server"
	protocodec "github.com/argos-io/argos/plugin/codec/proto"
	connectcodec "github.com/argos-io/argos/plugin/std/codec/connect"
	grpccodec "github.com/argos-io/argos/plugin/std/codec/grpc"
	"github.com/argos-io/argos/plugin/std/codec/httpjson"
	"github.com/argos-io/argos/plugin/std/codec/mcp"
	httptransport "github.com/argos-io/argos/plugin/std/transport/http"
	echov1 "github.com/argos-io/argos/test/interop/gen/echov1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	_ "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const largeSafeInt64 int64 = 9007199254740993 // > 2^53 to verify exact protojson int64 fidelity

type argosEchoImpl struct {
	hits atomic.Int32
}

func (s *argosEchoImpl) Echo(ctx context.Context, req *echov1.EchoRequest) (*echov1.EchoResponse, error) {
	s.hits.Add(1)
	if req.Message == "fail" {
		det, _ := protocodec.PackDetail(wrapperspb.String("argos-detail"))
		return nil, argoserr.New(argoserr.CodePermissionDenied, "denied by argos").WithDetails(det)
	}
	if req.Message == "check_deadline" {
		if _, ok := ctx.Deadline(); !ok {
			return nil, argoserr.New(argoserr.CodeFailedPrecondition, "missing deadline")
		}
	}
	return &echov1.EchoResponse{
		Message: "argos:" + req.Message,
		Count:   req.Count + 1,
	}, nil
}

func (s *argosEchoImpl) ServerStream(_ context.Context, stream pipeline.Stream) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	req := first.Body.(*echov1.EchoRequest)
	for i := int64(0); i < req.Count; i++ {
		if req.Message == "fail_mid" && i == 1 {
			det, _ := protocodec.PackDetail(wrapperspb.String("stream-detail"))
			return argoserr.New(argoserr.CodeAborted, "argos midstream abort").WithDetails(det)
		}
		if err := stream.Send(&message.Envelope{
			Body: &echov1.EchoResponse{Message: req.Message, Count: i},
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *argosEchoImpl) ClientStream(_ context.Context, stream pipeline.Stream) error {
	var total int64
	var parts []string
	for {
		env, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		r := env.Body.(*echov1.EchoRequest)
		parts = append(parts, r.Message)
		total += r.Count
	}
	return stream.Send(&message.Envelope{
		Body: &echov1.EchoResponse{Message: strings.Join(parts, ","), Count: total},
	})
}

func (s *argosEchoImpl) BidiStream(_ context.Context, stream pipeline.Stream) error {
	for {
		env, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		r := env.Body.(*echov1.EchoRequest)
		if err := stream.Send(&message.Envelope{
			Body: &echov1.EchoResponse{Message: "bidi:" + r.Message, Count: r.Count * 2},
		}); err != nil {
			return err
		}
	}
}

func newHTTPClientH1() *http.Client {
	return &http.Client{}
}

func newHTTPClientH2C() *http.Client {
	var p http.Protocols
	p.SetHTTP1(false)
	p.SetHTTP2(true)
	p.SetUnencryptedHTTP2(true)
	return &http.Client{
		Transport: &http.Transport{
			DisableCompression: true,
			Protocols:          &p,
		},
	}
}

// ---------- Official grpc-go server setup ----------

type grpcGoEchoServer interface{}

func registerOfficialGRPCServer(gs *grpc.Server) {
	sd := grpc.ServiceDesc{
		ServiceName: "echo.v1.EchoService",
		HandlerType: (*grpcGoEchoServer)(nil),
		Methods: []grpc.MethodDesc{
			{
				MethodName: "Echo",
				Handler: func(_ any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
					req := new(echov1.EchoRequest)
					if err := dec(req); err != nil {
						return nil, err
					}
					if md, ok := metadata.FromIncomingContext(ctx); ok {
						if vals := md.Get("x-trace-bin"); len(vals) > 0 {
							_ = grpc.SetHeader(ctx, metadata.Pairs("x-trace-bin", vals[0]))
						}
					}
					if req.Message == "fail" {
						st, err := status.New(codes.InvalidArgument, "bad arg from grpc-go").WithDetails(wrapperspb.String("grpc-go-detail"))
						if err != nil {
							return nil, status.Error(codes.Internal, err.Error())
						}
						return nil, st.Err()
					}
					if req.Message == "check_deadline" {
						if _, ok := ctx.Deadline(); !ok {
							return nil, status.Error(codes.FailedPrecondition, "missing deadline")
						}
					}
					return &echov1.EchoResponse{Message: "grpcgo:" + req.Message, Count: req.Count + 10}, nil
				},
			},
		},
		Streams: []grpc.StreamDesc{
			{
				StreamName:    "ServerStream",
				ServerStreams: true,
				Handler: func(_ any, ss grpc.ServerStream) error {
					var req echov1.EchoRequest
					if err := ss.RecvMsg(&req); err != nil {
						return err
					}
					for i := int64(0); i < req.Count; i++ {
						if req.Message == "fail_mid" && i == 1 {
							st, _ := status.New(codes.ResourceExhausted, "grpc-go stream limit").WithDetails(wrapperspb.String("limit-det"))
							return st.Err()
						}
						if err := ss.SendMsg(&echov1.EchoResponse{Message: req.Message, Count: i}); err != nil {
							return err
						}
					}
					return nil
				},
			},
			{
				StreamName:    "ClientStream",
				ClientStreams: true,
				Handler: func(_ any, ss grpc.ServerStream) error {
					var parts []string
					var total int64
					for {
						var req echov1.EchoRequest
						err := ss.RecvMsg(&req)
						if err == io.EOF {
							break
						}
						if err != nil {
							return err
						}
						parts = append(parts, req.Message)
						total += req.Count
					}
					return ss.SendMsg(&echov1.EchoResponse{Message: strings.Join(parts, "|"), Count: total})
				},
			},
			{
				StreamName:    "BidiStream",
				ServerStreams: true,
				ClientStreams: true,
				Handler: func(_ any, ss grpc.ServerStream) error {
					for {
						var req echov1.EchoRequest
						err := ss.RecvMsg(&req)
						if err == io.EOF {
							return nil
						}
						if err != nil {
							return err
						}
						if err := ss.SendMsg(&echov1.EchoResponse{Message: "grpcgo-bidi:" + req.Message, Count: req.Count * 3}); err != nil {
							return err
						}
					}
				},
			},
		},
	}
	gs.RegisterService(&sd, struct{}{})
}

func TestInteropGRPCFourWay(t *testing.T) {
	t.Parallel()

	t.Run("OfficialGRPCClient_To_ArgosNativeGRPCServer", func(t *testing.T) {
		t.Parallel()

		st, err := httptransport.Listen("127.0.0.1:0", httptransport.WithProtocols(true, true, true))
		if err != nil {
			t.Fatalf("Listen failed: %v", err)
		}
		srv := server.New(
			server.WithTransports(st),
			server.WithProtocols(protocodec.NewGRPCProtocol(grpccodec.WithCompressor("gzip"))),
			server.WithInterceptors(pipeline.HookFilter{
				After: func(_ context.Context, env, resp *message.Envelope, err error) (*message.Envelope, error) {
					if resp != nil && env != nil {
						if v := env.Meta.Get("x-trace-bin"); v != "" {
							resp.Meta = message.EnsureMetadata(resp.Meta)
							resp.Meta.Set("x-trace-bin", v)
						}
					}
					return resp, err
				},
			}),
		)
		if err := echov1.RegisterEchoServiceServer(srv, &argosEchoImpl{}); err != nil {
			t.Fatalf("RegisterEchoServiceServer failed: %v", err)
		}

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- srv.Serve(ctx) }()
		defer func() {
			cancel()
			_ = srv.Drain(context.Background())
			<-done
		}()

		conn, err := grpc.NewClient(st.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatalf("grpc.NewClient failed: %v", err)
		}
		defer conn.Close()

		// 1. Unary + binary header + gzip + deadline
		traceBytes := []byte{0x01, 0xFE, 0x99, 0x00}
		callCtx, callCancel := context.WithTimeout(ctx, 5*time.Second)
		defer callCancel()
		outCtx := metadata.NewOutgoingContext(callCtx, metadata.Pairs("x-trace-bin", string(traceBytes)))
		var hdrMD metadata.MD
		var resp echov1.EchoResponse
		if err := conn.Invoke(outCtx, "/echo.v1.EchoService/Echo", &echov1.EchoRequest{Message: "check_deadline", Count: largeSafeInt64}, &resp,
			grpc.UseCompressor("gzip"), grpc.Header(&hdrMD)); err != nil {
			t.Fatalf("grpc.Invoke failed: %v", err)
		}
		if resp.Message != "argos:check_deadline" || resp.Count != largeSafeInt64+1 {
			t.Fatalf("unexpected unary response: %+v", &resp)
		}
		if vals := hdrMD.Get("x-trace-bin"); len(vals) != 1 || !bytes.Equal([]byte(vals[0]), traceBytes) {
			t.Fatalf("binary metadata mismatch from argos server: %v", vals)
		}

		// 2. Unary Error with google.rpc.Status Detail
		var errResp echov1.EchoResponse
		err = conn.Invoke(callCtx, "/echo.v1.EchoService/Echo", &echov1.EchoRequest{Message: "fail"}, &errResp)
		gSt, ok := status.FromError(err)
		if !ok || gSt.Code() != codes.PermissionDenied || gSt.Message() != "denied by argos" {
			t.Fatalf("unexpected grpc status error: %v", err)
		}
		dets := gSt.Details()
		if len(dets) != 1 {
			t.Fatalf("expected 1 status detail, got %+v", dets)
		}
		if sv, ok := dets[0].(*wrapperspb.StringValue); !ok || sv.Value != "argos-detail" {
			t.Fatalf("unexpected status detail payload: %T %+v", dets[0], dets[0])
		}

		// 3. ServerStream
		ss, err := conn.NewStream(callCtx, &grpc.StreamDesc{ServerStreams: true}, "/echo.v1.EchoService/ServerStream")
		if err != nil {
			t.Fatalf("NewStream ServerStream failed: %v", err)
		}
		_ = ss.SendMsg(&echov1.EchoRequest{Message: "s", Count: 3})
		_ = ss.CloseSend()
		var sCount int64
		for {
			var item echov1.EchoResponse
			if err := ss.RecvMsg(&item); err == io.EOF {
				break
			} else if err != nil {
				t.Fatalf("ServerStream RecvMsg failed: %v", err)
			}
			sCount++
		}
		if sCount != 3 {
			t.Fatalf("expected 3 ServerStream messages, got %d", sCount)
		}

		// 4. ClientStream
		cs, err := conn.NewStream(callCtx, &grpc.StreamDesc{ClientStreams: true}, "/echo.v1.EchoService/ClientStream")
		if err != nil {
			t.Fatalf("NewStream ClientStream failed: %v", err)
		}
		for _, p := range []string{"p1", "p2"} {
			_ = cs.SendMsg(&echov1.EchoRequest{Message: p, Count: 5})
		}
		_ = cs.CloseSend()
		var csResp echov1.EchoResponse
		if err := cs.RecvMsg(&csResp); err != nil {
			t.Fatalf("ClientStream RecvMsg failed: %v", err)
		}
		if csResp.Message != "p1,p2" || csResp.Count != 10 {
			t.Fatalf("ClientStream mismatch: %+v", &csResp)
		}

		// 5. BidiStream
		bs, err := conn.NewStream(callCtx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, "/echo.v1.EchoService/BidiStream")
		if err != nil {
			t.Fatalf("NewStream BidiStream failed: %v", err)
		}
		for i := int64(1); i <= 3; i++ {
			_ = bs.SendMsg(&echov1.EchoRequest{Message: "b", Count: i})
			var item echov1.EchoResponse
			if err := bs.RecvMsg(&item); err != nil {
				t.Fatalf("Bidi RecvMsg failed: %v", err)
			}
			if item.Count != i*2 {
				t.Fatalf("Bidi mismatch: %+v", &item)
			}
		}
		_ = bs.CloseSend()
		var eofItem echov1.EchoResponse
		if err := bs.RecvMsg(&eofItem); err != io.EOF {
			t.Fatalf("expected EOF on Bidi close, got %v", err)
		}
	})

	t.Run("ArgosNativeGRPCClient_To_OfficialGRPCServer", func(t *testing.T) {
		t.Parallel()

		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("net.Listen failed: %v", err)
		}
		defer ln.Close()

		gs := grpc.NewServer()
		registerOfficialGRPCServer(gs)
		go func() { _ = gs.Serve(ln) }()
		defer gs.Stop()

		ht := httptransport.NewClientTransport(httptransport.WithForceH2C(true))
		defer ht.Close(t.Context())

		cli := client.New(
			client.WithTarget(ln.Addr().String()),
			client.WithTransport(ht),
			client.WithProtocol(protocodec.NewGRPCProtocol(grpccodec.WithCompressor("gzip"))),
			client.WithContracts(contractsFromDoc()),
			client.WithSelector(&naming.Selector{}),
		)
		echoCli := echov1.NewEchoServiceClient(cli)

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		// 1. Unary OK with -bin, deadline, gzip
		binVal := []byte{0xAB, 0xCD, 0x00, 0xFF}
		resp, err := echoCli.Echo(ctx, &echov1.EchoRequest{Message: "check_deadline", Count: largeSafeInt64},
			client.WithMeta(message.Metadata{"x-trace-bin": []string{binmeta.EncodeValue(binVal)}}))
		if err != nil {
			t.Fatalf("Argos Echo against grpc-go failed: %v", err)
		}
		if resp.Message != "grpcgo:check_deadline" || resp.Count != largeSafeInt64+10 {
			t.Fatalf("unexpected unary response from grpc-go: %+v", resp)
		}

		// 2. Error + google.rpc.Status Detail decode
		_, err = echoCli.Echo(ctx, &echov1.EchoRequest{Message: "fail"})
		ae := argoserr.From(err)
		if ae == nil || ae.Code != argoserr.CodeInvalidArgument || len(ae.Details) != 1 {
			t.Fatalf("expected CodeInvalidArgument with 1 detail, got %+v", ae)
		}
		var unpacked wrapperspb.StringValue
		if err := protocodec.UnpackDetail(ae.Details[0], &unpacked); err != nil || unpacked.Value != "grpc-go-detail" {
			t.Fatalf("UnpackDetail failed: val=%q err=%v", unpacked.Value, err)
		}

		// 3. ServerStream (with midstream detail error)
		ss, err := echoCli.ServerStream(ctx)
		if err != nil {
			t.Fatalf("OpenStream ServerStream failed: %v", err)
		}
		_ = ss.Send(&message.Envelope{Body: &echov1.EchoRequest{Message: "fail_mid", Count: 3}})
		_ = ss.CloseSend()
		first, err := ss.Recv()
		if err != nil || first.Body.(*echov1.EchoResponse).Count != 0 {
			t.Fatalf("expected first streamed item, got err=%v first=%+v", err, first)
		}
		_, err = ss.Recv()
		aeMid := argoserr.From(err)
		if aeMid == nil || aeMid.Code != argoserr.CodeResourceExhausted || len(aeMid.Details) != 1 {
			t.Fatalf("expected ResourceExhausted with detail from grpc-go, got %+v", aeMid)
		}

		// 4. ClientStream
		cs, err := echoCli.ClientStream(ctx)
		if err != nil {
			t.Fatalf("OpenStream ClientStream failed: %v", err)
		}
		for _, msg := range []string{"one", "two"} {
			_ = cs.Send(&message.Envelope{Body: &echov1.EchoRequest{Message: msg, Count: 7}})
		}
		_ = cs.CloseSend()
		csResp, err := cs.Recv()
		if err != nil {
			t.Fatalf("ClientStream Recv failed: %v", err)
		}
		if r := csResp.Body.(*echov1.EchoResponse); r.Message != "one|two" || r.Count != 14 {
			t.Fatalf("ClientStream mismatch: %+v", r)
		}

		// 5. BidiStream
		bs, err := echoCli.BidiStream(ctx)
		if err != nil {
			t.Fatalf("OpenStream BidiStream failed: %v", err)
		}
		for i := int64(1); i <= 2; i++ {
			_ = bs.Send(&message.Envelope{Body: &echov1.EchoRequest{Message: "x", Count: i}})
			r, err := bs.Recv()
			if err != nil {
				t.Fatalf("Bidi Recv failed: %v", err)
			}
			if r.Body.(*echov1.EchoResponse).Count != i*3 {
				t.Fatalf("Bidi count mismatch: %+v", r.Body)
			}
		}
		_ = bs.CloseSend()
		if _, err := bs.Recv(); err != io.EOF {
			t.Fatalf("expected io.EOF at end of Bidi, got %v", err)
		}
	})
}

func TestInteropConnectFourWay(t *testing.T) {
	t.Parallel()

	t.Run("OfficialConnectClient_To_ArgosNativeConnectAndGRPCServer", func(t *testing.T) {
		t.Parallel()

		st, err := httptransport.Listen("127.0.0.1:0", httptransport.WithProtocols(true, true, true))
		if err != nil {
			t.Fatalf("Listen failed: %v", err)
		}
		impl := &argosEchoImpl{}
		srv := server.New(
			server.WithTransports(st),
			server.WithProtocols(
				protocodec.NewGRPCProtocol(grpccodec.WithCompressor("gzip")),
				protocodec.NewConnectProtocol(connectcodec.WithCompressor("gzip")),
			),
		)
		if err := echov1.RegisterEchoServiceServer(srv, impl); err != nil {
			t.Fatalf("RegisterEchoServiceServer failed: %v", err)
		}

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- srv.Serve(ctx) }()
		defer func() {
			cancel()
			_ = srv.Drain(context.Background())
			<-done
		}()

		base := "http://" + st.Addr()
		h2cCli := newHTTPClientH2C()

		// A. Connect Unary POST (Proto + JSON int64 + gzip + structured error details)
		protoCli := connect.NewClient[echov1.EchoRequest, echov1.EchoResponse](
			h2cCli, base+"/echo.v1.EchoService/Echo", connect.WithSendGzip(),
		)
		resProto, err := protoCli.CallUnary(ctx, connect.NewRequest(&echov1.EchoRequest{Message: "connect-proto", Count: largeSafeInt64}))
		if err != nil || resProto.Msg.Message != "argos:connect-proto" || resProto.Msg.Count != largeSafeInt64+1 {
			t.Fatalf("Connect Proto Unary failed: err=%v msg=%+v", err, resProto)
		}

		jsonCli := connect.NewClient[echov1.EchoRequest, echov1.EchoResponse](
			newHTTPClientH1(), base+"/echo.v1.EchoService/Echo", connect.WithProtoJSON(), connect.WithSendGzip(),
		)
		resJSON, err := jsonCli.CallUnary(ctx, connect.NewRequest(&echov1.EchoRequest{Message: "connect-json", Count: largeSafeInt64}))
		if err != nil || resJSON.Msg.Message != "argos:connect-json" || resJSON.Msg.Count != largeSafeInt64+1 {
			t.Fatalf("Connect ProtoJSON Unary failed: err=%v msg=%+v", err, resJSON)
		}

		// Structured error details
		_, err = jsonCli.CallUnary(ctx, connect.NewRequest(&echov1.EchoRequest{Message: "fail"}))
		var cErr *connect.Error
		if !errors.As(err, &cErr) || cErr.Code() != connect.CodePermissionDenied || len(cErr.Details()) != 1 {
			t.Fatalf("expected connect.CodePermissionDenied with 1 detail, got %v", err)
		}
		pbDet, err := cErr.Details()[0].Value()
		if err != nil {
			t.Fatalf("connect ErrorDetail.Value() failed: %v", err)
		}
		if sv, ok := pbDet.(*wrapperspb.StringValue); !ok || sv.Value != "argos-detail" {
			t.Fatalf("unexpected connect ErrorDetail value: %T %+v", pbDet, pbDet)
		}

		// B. Connect Unary GET on idempotent Echo
		getCli := connect.NewClient[echov1.EchoRequest, echov1.EchoResponse](
			newHTTPClientH1(), base+"/echo.v1.EchoService/Echo", connect.WithHTTPGet(), connect.WithProtoJSON(),
		)
		resGET, err := getCli.CallUnary(ctx, connect.NewRequest(&echov1.EchoRequest{Message: "via-get", Count: 5}))
		if err != nil || resGET.Msg.Message != "argos:via-get" || resGET.Msg.Count != 6 {
			t.Fatalf("Connect GET failed: err=%v res=%+v", err, resGET)
		}

		// C. Connect-Timeout-Ms: 0 -> HTTP 504 + deadline_exceeded WITHOUT invoking handler
		beforeHits := impl.hits.Load()
		toReq, _ := http.NewRequestWithContext(ctx, "POST", base+"/echo.v1.EchoService/Echo", strings.NewReader(`{"message":"skip"}`))
		toReq.Header.Set("Content-Type", "application/json")
		toReq.Header.Set("Connect-Protocol-Version", "1")
		toReq.Header.Set("Connect-Timeout-Ms", "0")
		toResp, err := http.DefaultClient.Do(toReq)
		if err != nil {
			t.Fatalf("timeout=0 request failed: %v", err)
		}
		_ = toResp.Body.Close()
		if toResp.StatusCode != 504 || impl.hits.Load() != beforeHits {
			t.Fatalf("expected HTTP 504 with 0 handler hits, got status=%d hitsDelta=%d", toResp.StatusCode, impl.hits.Load()-beforeHits)
		}

		// D. Connect Streaming (ServerStream ok & error, ClientStream, BidiStream over h2c)
		ssCli := connect.NewClient[echov1.EchoRequest, echov1.EchoResponse](h2cCli, base+"/echo.v1.EchoService/ServerStream")
		ss, err := ssCli.CallServerStream(ctx, connect.NewRequest(&echov1.EchoRequest{Message: "s", Count: 3}))
		if err != nil {
			t.Fatalf("CallServerStream failed: %v", err)
		}
		var n int
		for ss.Receive() {
			n++
		}
		if ss.Err() != nil || n != 3 {
			t.Fatalf("ServerStream failed: err=%v count=%d", ss.Err(), n)
		}
		_ = ss.Close()

		// Connect midstream error (EndStreamResponse over HTTP 200)
		ssErr, err := ssCli.CallServerStream(ctx, connect.NewRequest(&echov1.EchoRequest{Message: "fail_mid", Count: 3}))
		if err != nil {
			t.Fatalf("CallServerStream(fail_mid) failed: %v", err)
		}
		if !ssErr.Receive() {
			t.Fatalf("expected 1st item before abort, err=%v", ssErr.Err())
		}
		if ssErr.Receive() {
			t.Fatal("expected stream termination on error")
		}
		var streamCErr *connect.Error
		if !errors.As(ssErr.Err(), &streamCErr) || streamCErr.Code() != connect.CodeAborted || len(streamCErr.Details()) != 1 {
			t.Fatalf("expected CodeAborted with Detail, got %v", ssErr.Err())
		}
		_ = ssErr.Close()

		csCli := connect.NewClient[echov1.EchoRequest, echov1.EchoResponse](h2cCli, base+"/echo.v1.EchoService/ClientStream")
		cs := csCli.CallClientStream(ctx)
		_ = cs.Send(&echov1.EchoRequest{Message: "a", Count: 2})
		_ = cs.Send(&echov1.EchoRequest{Message: "b", Count: 3})
		csRes, err := cs.CloseAndReceive()
		if err != nil || csRes.Msg.Message != "a,b" || csRes.Msg.Count != 5 {
			t.Fatalf("Connect ClientStream failed: err=%v res=%+v", err, csRes)
		}

		bsCli := connect.NewClient[echov1.EchoRequest, echov1.EchoResponse](h2cCli, base+"/echo.v1.EchoService/BidiStream")
		bs := bsCli.CallBidiStream(ctx)
		for i := int64(1); i <= 2; i++ {
			_ = bs.Send(&echov1.EchoRequest{Message: "hi", Count: i})
			m, err := bs.Receive()
			if err != nil || m.Count != i*2 {
				t.Fatalf("Connect BidiStream failed: err=%v msg=%+v", err, m)
			}
		}
		_ = bs.CloseRequest()
		_, err = bs.Receive()
		if !errors.Is(err, io.EOF) {
			t.Fatalf("expected EOF on Connect BidiStream close, got %v", err)
		}
		_ = bs.CloseResponse()

		// E. connect-go WithGRPC() -> Argos Native gRPC Server
		cGRPC := connect.NewClient[echov1.EchoRequest, echov1.EchoResponse](
			h2cCli, base+"/echo.v1.EchoService/Echo", connect.WithGRPC(),
		)
		gRes, err := cGRPC.CallUnary(ctx, connect.NewRequest(&echov1.EchoRequest{Message: "c-grpc", Count: 1}))
		if err != nil || gRes.Msg.Message != "argos:c-grpc" {
			t.Fatalf("connect.WithGRPC() interop failed: err=%v res=%+v", err, gRes)
		}

		// F. connect-go WithGRPCWeb() over HTTP/1.1 -> Argos Native gRPC-Web Server
		cWeb := connect.NewClient[echov1.EchoRequest, echov1.EchoResponse](
			newHTTPClientH1(), base+"/echo.v1.EchoService/Echo", connect.WithGRPCWeb(),
		)
		wRes, err := cWeb.CallUnary(ctx, connect.NewRequest(&echov1.EchoRequest{Message: "c-web", Count: 1}))
		if err != nil || wRes.Msg.Message != "argos:c-web" {
			t.Fatalf("connect.WithGRPCWeb() Unary interop failed: err=%v res=%+v", err, wRes)
		}
		_, err = cWeb.CallUnary(ctx, connect.NewRequest(&echov1.EchoRequest{Message: "fail"}))
		var wErr *connect.Error
		if !errors.As(err, &wErr) || wErr.Code() != connect.CodePermissionDenied || len(wErr.Details()) != 1 {
			t.Fatalf("connect.WithGRPCWeb() error detail mismatch: %v", err)
		}
	})

	t.Run("ArgosNativeConnectClient_To_OfficialConnectServer", func(t *testing.T) {
		t.Parallel()

		mux := http.NewServeMux()
		mux.Handle("/echo.v1.EchoService/Echo", connect.NewUnaryHandler(
			"/echo.v1.EchoService/Echo",
			func(_ context.Context, req *connect.Request[echov1.EchoRequest]) (*connect.Response[echov1.EchoResponse], error) {
				if req.Msg.Message == "fail" {
					ce := connect.NewError(connect.CodeNotFound, errors.New("not found from connect-go"))
					if det, err := connect.NewErrorDetail(wrapperspb.String("connect-go-detail")); err == nil {
						ce.AddDetail(det)
					}
					return nil, ce
				}
				return connect.NewResponse(&echov1.EchoResponse{
					Message: "cgo:" + req.Msg.Message,
					Count:   req.Msg.Count + 20,
				}), nil
			},
			connect.WithIdempotency(connect.IdempotencyNoSideEffects),
		))
		mux.Handle("/echo.v1.EchoService/ServerStream", connect.NewServerStreamHandler(
			"/echo.v1.EchoService/ServerStream",
			func(_ context.Context, req *connect.Request[echov1.EchoRequest], ss *connect.ServerStream[echov1.EchoResponse]) error {
				for i := int64(0); i < req.Msg.Count; i++ {
					if req.Msg.Message == "fail_mid" && i == 1 {
						return connect.NewError(connect.CodeUnavailable, errors.New("connect-go unavailable"))
					}
					if err := ss.Send(&echov1.EchoResponse{Message: req.Msg.Message, Count: i}); err != nil {
						return err
					}
				}
				return nil
			},
		))
		mux.Handle("/echo.v1.EchoService/ClientStream", connect.NewClientStreamHandler(
			"/echo.v1.EchoService/ClientStream",
			func(_ context.Context, cs *connect.ClientStream[echov1.EchoRequest]) (*connect.Response[echov1.EchoResponse], error) {
				var parts []string
				var total int64
				for cs.Receive() {
					parts = append(parts, cs.Msg().Message)
					total += cs.Msg().Count
				}
				if cs.Err() != nil {
					return nil, cs.Err()
				}
				return connect.NewResponse(&echov1.EchoResponse{Message: strings.Join(parts, "+"), Count: total}), nil
			},
		))
		mux.Handle("/echo.v1.EchoService/BidiStream", connect.NewBidiStreamHandler(
			"/echo.v1.EchoService/BidiStream",
			func(_ context.Context, bs *connect.BidiStream[echov1.EchoRequest, echov1.EchoResponse]) error {
				for {
					req, err := bs.Receive()
					if errors.Is(err, io.EOF) {
						return nil
					}
					if err != nil {
						return err
					}
					if err := bs.Send(&echov1.EchoResponse{Message: "cgo-bidi:" + req.Message, Count: req.Count * 4}); err != nil {
						return err
					}
				}
			},
		))

		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("Listen failed: %v", err)
		}
		defer ln.Close()

		var p http.Protocols
		p.SetHTTP1(true)
		p.SetHTTP2(true)
		p.SetUnencryptedHTTP2(true)
		httpSrv := &http.Server{Handler: mux, Protocols: &p}
		go func() { _ = httpSrv.Serve(ln) }()
		defer httpSrv.Close()

		ht := httptransport.NewClientTransport(httptransport.WithForceH2C(true))
		defer ht.Close(t.Context())

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		// 1. Unary POST (Proto & JSON) + gzip + ErrorDetail
		for _, tc := range []struct {
			name      string
			codecName string
			useGET    bool
		}{
			{name: "POST_Proto", codecName: "proto"},
			{name: "POST_JSON", codecName: "json"},
			{name: "GET_JSON", codecName: "json", useGET: true},
			{name: "GET_Proto", codecName: "proto", useGET: true},
		} {
			cli := client.New(
				client.WithTarget(ln.Addr().String()),
				client.WithTransport(ht),
				client.WithProtocol(protocodec.NewConnectProtocol(
					connectcodec.WithCodecName(tc.codecName),
					connectcodec.WithCompressor("gzip"),
					connectcodec.WithUseGET(tc.useGET),
				)),
				client.WithContracts(contractsFromDoc()),
				client.WithSelector(&naming.Selector{}),
			)
			ec := echov1.NewEchoServiceClient(cli)
			r, err := ec.Echo(ctx, &echov1.EchoRequest{Message: tc.name, Count: largeSafeInt64})
			if err != nil || r.Message != "cgo:"+tc.name || r.Count != largeSafeInt64+20 {
				t.Fatalf("%s failed: err=%v r=%+v", tc.name, err, r)
			}
			_, err = ec.Echo(ctx, &echov1.EchoRequest{Message: "fail"})
			ae := argoserr.From(err)
			if ae == nil || ae.Code != argoserr.CodeNotFound || len(ae.Details) != 1 {
				t.Fatalf("%s error detail failed: %+v", tc.name, ae)
			}
			var unpacked wrapperspb.StringValue
			if err := protocodec.UnpackDetail(ae.Details[0], &unpacked); err != nil || unpacked.Value != "connect-go-detail" {
				t.Fatalf("%s UnpackDetail failed: val=%q err=%v", tc.name, unpacked.Value, err)
			}
		}

		// 2. Streaming (ServerStream, ClientStream, BidiStream over h2c)
		sCli := client.New(
			client.WithTarget(ln.Addr().String()),
			client.WithTransport(ht),
			client.WithProtocol(protocodec.NewConnectProtocol(
				connectcodec.WithCodecName("json"),
				connectcodec.WithCompressor("gzip"),
				connectcodec.WithForceH2C(true),
			)),
			client.WithContracts(contractsFromDoc()),
			client.WithSelector(&naming.Selector{}),
		)
		sec := echov1.NewEchoServiceClient(sCli)

		ss, err := sec.ServerStream(ctx)
		if err != nil {
			t.Fatalf("OpenStream ServerStream failed: %v", err)
		}
		_ = ss.Send(&message.Envelope{Body: &echov1.EchoRequest{Message: "fail_mid", Count: 3}})
		_ = ss.CloseSend()
		if _, err := ss.Recv(); err != nil {
			t.Fatalf("expected 1st ServerStream item, got %v", err)
		}
		if _, err := ss.Recv(); argoserr.CodeOf(err) != argoserr.CodeUnavailable {
			t.Fatalf("expected CodeUnavailable on EndStreamResponse, got %v", err)
		}

		cs, err := sec.ClientStream(ctx)
		if err != nil {
			t.Fatalf("OpenStream ClientStream failed: %v", err)
		}
		_ = cs.Send(&message.Envelope{Body: &echov1.EchoRequest{Message: "u", Count: 3}})
		_ = cs.Send(&message.Envelope{Body: &echov1.EchoRequest{Message: "v", Count: 4}})
		_ = cs.CloseSend()
		cRes, err := cs.Recv()
		if err != nil || cRes.Body.(*echov1.EchoResponse).Message != "u+v" || cRes.Body.(*echov1.EchoResponse).Count != 7 {
			t.Fatalf("ClientStream mismatch: err=%v res=%+v", err, cRes)
		}

		bs, err := sec.BidiStream(ctx)
		if err != nil {
			t.Fatalf("OpenStream BidiStream failed: %v", err)
		}
		_ = bs.Send(&message.Envelope{Body: &echov1.EchoRequest{Message: "z", Count: 5}})
		bItem, err := bs.Recv()
		if err != nil || bItem.Body.(*echov1.EchoResponse).Count != 20 {
			t.Fatalf("Bidi Recv mismatch: err=%v item=%+v", err, bItem)
		}
		_ = bs.CloseSend()
		if _, err := bs.Recv(); err != io.EOF {
			t.Fatalf("expected io.EOF at end of Bidi, got %v", err)
		}
	})
}

func TestSinglePortFiveProtocolCoexistence(t *testing.T) {
	t.Parallel()

	st, err := httptransport.Listen("127.0.0.1:0", httptransport.WithProtocols(true, true, true))
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}

	jsonReg := protocodec.NewRegistry()
	jsonReg.DefaultSerializer = protocodec.JSONSerializer{}

	mcpProto := mcp.NewStreamableHTTPProtocol()
	srv := server.New(
		server.WithTransports(st),
		server.WithProtocols(
			protocodec.NewGRPCProtocol(),
			protocodec.NewConnectProtocol(),
			mcpProto,
			httpjson.NewProtocol(httpjson.WithRegistry(jsonReg)),
		),
	)
	if err := echov1.RegisterEchoServiceServer(srv, &argosEchoImpl{}); err != nil {
		t.Fatalf("RegisterEchoServiceServer failed: %v", err)
	}
	mcpProto.BindServer(srv)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx) }()
	defer func() {
		cancel()
		_ = srv.Drain(context.Background())
		<-done
	}()

	addr := st.Addr()
	baseURL := "http://" + addr

	var wg sync.WaitGroup
	errs := make(chan error, 5)
	report := func(err error) {
		if err != nil {
			errs <- err
		}
	}

	// 1. Official grpc-go (gRPC h2c)
	wg.Go(func() {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			report(err)
			return
		}
		defer conn.Close()
		var out echov1.EchoResponse
		if err := conn.Invoke(ctx, "/echo.v1.EchoService/Echo", &echov1.EchoRequest{Message: "p1-grpc", Count: 1}, &out); err != nil {
			report(err)
			return
		}
		if out.Message != "argos:p1-grpc" || out.Count != 2 {
			report(errors.New("grpc coexistence mismatch"))
		}
	})

	// 2. Official connect-go WithGRPCWeb (gRPC-Web over HTTP/1.1)
	wg.Go(func() {
		cli := connect.NewClient[echov1.EchoRequest, echov1.EchoResponse](
			newHTTPClientH1(), baseURL+"/echo.v1.EchoService/Echo", connect.WithGRPCWeb(),
		)
		res, err := cli.CallUnary(ctx, connect.NewRequest(&echov1.EchoRequest{Message: "p2-grpcweb", Count: 10}))
		if err != nil {
			report(err)
			return
		}
		if res.Msg.Message != "argos:p2-grpcweb" || res.Msg.Count != 11 {
			report(errors.New("grpc-web coexistence mismatch"))
		}
	})

	// 3. Official connect-go (Connect POST + GET + ServerStream)
	wg.Go(func() {
		cli := connect.NewClient[echov1.EchoRequest, echov1.EchoResponse](
			newHTTPClientH1(), baseURL+"/echo.v1.EchoService/Echo", connect.WithHTTPGet(), connect.WithProtoJSON(),
		)
		res, err := cli.CallUnary(ctx, connect.NewRequest(&echov1.EchoRequest{Message: "p3-connect", Count: 20}))
		if err != nil {
			report(err)
			return
		}
		if res.Msg.Message != "argos:p3-connect" || res.Msg.Count != 21 {
			report(errors.New("connect coexistence mismatch"))
		}
	})

	// 4. Plain HTTP/REST JSON + SSE (httpjson)
	wg.Go(func() {
		httpCli := newHTTPClientH1()
		// REST POST without Connect headers
		rReq, _ := http.NewRequestWithContext(ctx, "POST", baseURL+"/echo.v1.EchoService/Echo",
			strings.NewReader(`{"message":"p4-rest","count":"30"}`))
		rReq.Header.Set("Content-Type", "application/json")
		rResp, err := httpCli.Do(rReq)
		if err != nil {
			report(err)
			return
		}
		bodyBytes, _ := io.ReadAll(rResp.Body)
		_ = rResp.Body.Close()
		if rResp.StatusCode != 200 || !strings.Contains(string(bodyBytes), `"argos:p4-rest"`) {
			report(errors.New("REST coexistence mismatch: " + string(bodyBytes)))
			return
		}

		// SSE ServerStream
		sReq, _ := http.NewRequestWithContext(ctx, "POST", baseURL+"/echo.v1.EchoService/ServerStream",
			strings.NewReader(`{"message":"p4-sse","count":"2"}`))
		sReq.Header.Set("Content-Type", "application/json")
		sResp, err := httpCli.Do(sReq)
		if err != nil {
			report(err)
			return
		}
		defer sResp.Body.Close()
		if !strings.Contains(sResp.Header.Get("Content-Type"), "text/event-stream") {
			report(errors.New("expected text/event-stream content-type, got " + sResp.Header.Get("Content-Type")))
			return
		}
		scanner := bufio.NewScanner(sResp.Body)
		var dataLines int
		for scanner.Scan() {
			if strings.HasPrefix(scanner.Text(), "data:") {
				dataLines++
			}
		}
		if dataLines != 2 {
			report(errors.New("expected 2 SSE data frames"))
		}
	})

	// 5. MCP Streamable HTTP (/mcp: initialize -> tools/list -> tools/call)
	wg.Go(func() {
		httpCli := newHTTPClientH1()
		postMCP := func(payload map[string]any, sessID string) (map[string]any, string, error) {
			b, _ := json.Marshal(payload)
			req, _ := http.NewRequestWithContext(ctx, "POST", baseURL+"/mcp", bytes.NewReader(b))
			req.Header.Set("Content-Type", "application/json")
			if sessID != "" {
				req.Header.Set("Mcp-Session-Id", sessID)
			}
			resp, err := httpCli.Do(req)
			if err != nil {
				return nil, "", err
			}
			defer resp.Body.Close()
			raw, _ := io.ReadAll(resp.Body)
			if resp.StatusCode != 200 {
				return nil, "", errors.New("MCP HTTP status " + resp.Status + ": " + string(raw))
			}
			var out map[string]any
			if err := json.Unmarshal(raw, &out); err != nil {
				return nil, "", err
			}
			return out, resp.Header.Get("Mcp-Session-Id"), nil
		}

		_, sid, err := postMCP(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "initialize",
			"params":  map[string]any{"protocolVersion": mcp.MCPProtocolVersion},
		}, "")
		if err != nil || sid == "" {
			report(errors.New("MCP initialize failed"))
			return
		}

		listRes, _, err := postMCP(map[string]any{
			"jsonrpc": "2.0",
			"id":      2,
			"method":  "tools/list",
			"params":  map[string]any{},
		}, sid)
		if err != nil {
			report(err)
			return
		}
		rawList, _ := json.Marshal(listRes)
		if !strings.Contains(string(rawList), "echo.v1.EchoService.Echo") {
			report(errors.New("MCP tools/list missing echo.v1.EchoService.Echo: " + string(rawList)))
			return
		}

		callRes, _, err := postMCP(map[string]any{
			"jsonrpc": "2.0",
			"id":      3,
			"method":  "tools/call",
			"params": map[string]any{
				"name":      "echo.v1.EchoService.Echo",
				"arguments": map[string]any{"message": "p5-mcp", "count": 40},
			},
		}, sid)
		if err != nil {
			report(err)
			return
		}
		rawCall, _ := json.Marshal(callRes)
		if !strings.Contains(string(rawCall), "argos:p5-mcp") {
			report(errors.New("MCP tools/call result mismatch: " + string(rawCall)))
		}
	})

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("5-protocol coexistence failure: %v", err)
	}
}

func contractsFromDoc() *contract.Registry {
	reg := contract.NewRegistry()
	doc := echov1.ContractDocument()
	for _, svc := range doc.Services {
		for _, op := range svc.Operations {
			opCopy := op
			_ = reg.Register(&contract.OperationSpec{
				Operation:   opCopy,
				NewRequest:  func() any { return new(echov1.EchoRequest) },
				NewResponse: func() any { return new(echov1.EchoResponse) },
			})
		}
	}
	return reg
}
