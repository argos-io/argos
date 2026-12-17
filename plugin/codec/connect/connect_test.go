package connectcodec_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	connectcodec "github.com/argos-io/argos/plugin/codec/connect"
	httptransport "github.com/argos-io/argos/plugin/transport/http"
	"github.com/argos-io/argos/testing/argostest"
)

type echoMsg struct {
	Message string `json:"message"`
	Count   int32  `json:"count,omitempty"`
}

func makeSpecs() (*contract.OperationSpec, *contract.OperationSpec, *contract.OperationSpec, *contract.OperationSpec, *contract.OperationSpec) {
	echoOp := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service:    "test.v1.EchoService",
			Name:       "Echo",
			Pattern:    contract.PatternUnary,
			Idempotent: true,
			SideEffect: contract.SideEffectReadOnly,
		},
		NewRequest:  func() any { return &echoMsg{} },
		NewResponse: func() any { return &echoMsg{} },
	}
	mutateOp := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service:    "test.v1.EchoService",
			Name:       "Mutate",
			Pattern:    contract.PatternUnary,
			Idempotent: false,
			SideEffect: contract.SideEffectMutating,
		},
		NewRequest:  func() any { return &echoMsg{} },
		NewResponse: func() any { return &echoMsg{} },
	}
	srvStreamOp := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "test.v1.EchoService",
			Name:    "ServerStream",
			Pattern: contract.PatternServerStream,
		},
		NewRequest:  func() any { return &echoMsg{} },
		NewResponse: func() any { return &echoMsg{} },
	}
	cliStreamOp := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "test.v1.EchoService",
			Name:    "ClientStream",
			Pattern: contract.PatternClientStream,
		},
		NewRequest:  func() any { return &echoMsg{} },
		NewResponse: func() any { return &echoMsg{} },
	}
	bidiOp := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "test.v1.EchoService",
			Name:    "BidiStream",
			Pattern: contract.PatternBidiStream,
		},
		NewRequest:  func() any { return &echoMsg{} },
		NewResponse: func() any { return &echoMsg{} },
	}
	return echoOp, mutateOp, srvStreamOp, cliStreamOp, bidiOp
}

func TestConnectConformanceAndMatchAndTimeout(t *testing.T) {
	t.Parallel()

	echoOp, mutateOp, _, _, _ := makeSpecs()
	p := connectcodec.NewProtocol()

	argostest.VerifyFramer(t, p.NewFramerForHead(transport.StreamHead{
		Headers: message.Metadata{"content-type": []string{"application/connect+json"}},
	}))
	if _, err := p.NewFramer().ReadPacket(strings.NewReader(strings.Repeat("x", 100)), 32); errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted from wholebody unary framer, got %v", err)
	}
	argostest.VerifyCodec(t, p, echoOp,
		&message.Envelope{Service: "test.v1.EchoService", Method: "Echo", Pattern: message.PatternUnary, Body: &echoMsg{Message: "hi", Count: 1}},
		&message.Envelope{Service: "test.v1.EchoService", Method: "Echo", Pattern: message.PatternUnary, Body: &echoMsg{Message: "ok", Count: 2}},
	)

	// Match & HeadFramerProvider matrix
	if !p.Match(transport.StreamHead{Headers: message.Metadata{"connect-protocol-version": []string{"1"}, "content-type": []string{"application/json"}}}) {
		t.Fatal("expected match on connect-protocol-version=1")
	}
	if !p.Match(transport.StreamHead{Headers: message.Metadata{"content-type": []string{"application/connect+proto"}}}) {
		t.Fatal("expected match on application/connect+proto")
	}
	if !p.Match(transport.StreamHead{Method: "GET", Query: map[string][]string{"connect": {"v1"}}}) {
		t.Fatal("expected match on GET ?connect=v1")
	}
	if p.Match(transport.StreamHead{Headers: message.Metadata{"content-type": []string{"application/grpc"}}}) {
		t.Fatal("should not match application/grpc")
	}

	sf := p.NewFramerForHead(transport.StreamHead{Headers: message.Metadata{"content-type": []string{"application/connect+json"}}})
	if sf.Name() != "envelope5" {
		t.Fatalf("expected envelope5 framer for application/connect+json, got %q", sf.Name())
	}
	if _, ok := sf.(transport.ByteStreamFramer); !ok {
		t.Fatal("expected Connect streaming framer to implement transport.ByteStreamFramer")
	}
	if p.NewFramerForHead(transport.StreamHead{Headers: message.Metadata{"content-type": []string{"application/json"}}}).Name() != "wholebody" {
		t.Fatal("expected wholebody framer for application/json")
	}

	// Strict Connect-Timeout-Ms validation
	reg := contract.NewRegistry()
	_ = reg.Register(echoOp)
	_ = reg.Register(mutateOp)
	c := p.Codec()
	creg := p.CodecRegistry()

	for _, bad := range []string{"-1", "+5", "1.5", "abc", "12345678901"} {
		_, _, err := c.DecodeRequest(t.Context(), nil, &transport.Packet{
			Attrs:   map[string]string{"http.method": "POST", "http.path": "/test.v1.EchoService/Echo"},
			Headers: message.Metadata{"content-type": []string{"application/json"}, "connect-timeout-ms": []string{bad}},
		}, reg, creg)
		if errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Fatalf("Connect-Timeout-Ms=%q expected CodeInvalidArgument, got %v", bad, err)
		}
	}

	// Connect-Timeout-Ms=0 rejects immediately with CodeDeadlineExceeded
	_, _, err := c.DecodeRequest(t.Context(), nil, &transport.Packet{
		Attrs:   map[string]string{"http.method": "POST", "http.path": "/test.v1.EchoService/Echo"},
		Headers: message.Metadata{"content-type": []string{"application/json"}, "connect-timeout-ms": []string{"0"}},
	}, reg, creg)
	if errors.CodeOf(err) != errors.CodeDeadlineExceeded {
		t.Fatalf("Connect-Timeout-Ms=0 expected CodeDeadlineExceeded, got %v", err)
	}

	// Empty body with content-encoding: gzip MUST NOT be decompressed (never crash on GET/empty POST)
	env, _, err := c.DecodeRequest(t.Context(), nil, &transport.Packet{
		Attrs:   map[string]string{"http.method": "POST", "http.path": "/test.v1.EchoService/Echo"},
		Headers: message.Metadata{"content-type": []string{"application/json"}, "content-encoding": []string{"gzip"}},
		Payload: nil,
	}, reg, creg)
	if err != nil || env == nil {
		t.Fatalf("empty POST body with gzip header must not fail decompression: err=%v", err)
	}
}

func TestConnectLoopbackPOSTGETTimeoutAndStreaming(t *testing.T) {
	t.Parallel()

	st, err := httptransport.Listen("127.0.0.1:0", httptransport.WithProtocols(true, true, true))
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	echoOp, mutateOp, srvStreamOp, cliStreamOp, bidiOp := makeSpecs()
	srv := server.New(
		server.WithTransports(st),
		server.WithProtocols(connectcodec.NewProtocol(connectcodec.WithCompressor("gzip"))),
	)

	var hits atomic.Int32
	_ = srv.RegisterUnary(echoOp, func(_ context.Context, env *message.Envelope) (*message.Envelope, error) {
		hits.Add(1)
		req := env.Body.(*echoMsg)
		if req.Message == "fail" {
			return nil, errors.New(errors.CodeNotFound, "item missing").
				WithDetails(errors.Detail{Type: "google.rpc.ErrorInfo", Value: []byte{0x0A, 0x02, 'n', 'o'}})
		}
		return &message.Envelope{
			Body: &echoMsg{Message: "connect:" + req.Message, Count: req.Count + 10},
		}, nil
	})
	_ = srv.RegisterUnary(mutateOp, func(_ context.Context, env *message.Envelope) (*message.Envelope, error) {
		hits.Add(1)
		req := env.Body.(*echoMsg)
		return &message.Envelope{Body: &echoMsg{Message: "mutated:" + req.Message}}, nil
	})
	_ = srv.RegisterStream(srvStreamOp, func(_ context.Context, s pipeline.Stream) error {
		env, err := s.Recv()
		if err != nil {
			return err
		}
		req := env.Body.(*echoMsg)
		for i := int32(0); i < req.Count; i++ {
			if req.Message == "fail_mid" && i == 1 {
				return errors.New(errors.CodeResourceExhausted, "quota reached")
			}
			if err := s.Send(&message.Envelope{Body: &echoMsg{Message: req.Message, Count: i}}); err != nil {
				return err
			}
		}
		return nil
	})
	_ = srv.RegisterStream(cliStreamOp, func(_ context.Context, s pipeline.Stream) error {
		var sum int32
		var items []string
		for {
			env, err := s.Recv()
			if err == io.EOF {
				break
			}
			if err != nil {
				return err
			}
			m := env.Body.(*echoMsg)
			sum += m.Count
			items = append(items, m.Message)
		}
		return s.Send(&message.Envelope{Body: &echoMsg{Message: strings.Join(items, "|"), Count: sum}})
	})
	_ = srv.RegisterStream(bidiOp, func(_ context.Context, s pipeline.Stream) error {
		for {
			env, err := s.Recv()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			m := env.Body.(*echoMsg)
			if err := s.Send(&message.Envelope{Body: &echoMsg{Message: "re:" + m.Message, Count: m.Count + 1}}); err != nil {
				return err
			}
		}
	})

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx) }()
	defer func() {
		cancel()
		_ = srv.Drain(context.Background())
		<-done
	}()

	// 1. Unary POST + gzip + unpadded base64 detail check
	ct := httptransport.NewClientTransport(httptransport.WithForceH2C(true))
	defer ct.Close(t.Context())
	postCli := client.New(
		client.WithTarget(st.Addr()),
		client.WithTransport(ct),
		client.WithProtocol(connectcodec.NewProtocol(connectcodec.WithCompressor("gzip"), connectcodec.WithForceH2C(true))),
		client.WithContracts(srv.Contracts()),
		client.WithSelector(&naming.Selector{}),
	)

	resp, err := postCli.Invoke(ctx, &message.Envelope{Body: &echoMsg{Message: "post", Count: 5}}, echoOp)
	if err != nil {
		t.Fatalf("Unary POST Invoke failed: %v", err)
	}
	if resp.Body.(*echoMsg).Message != "connect:post" || resp.Body.(*echoMsg).Count != 15 {
		t.Fatalf("unexpected POST response: %+v", resp.Body)
	}

	// Unary error JSON + unpadded base64 Detail + HTTP 404
	rawReq, _ := http.NewRequestWithContext(ctx, "POST", "http://"+st.Addr()+"/test.v1.EchoService/Echo", strings.NewReader(`{"message":"fail"}`))
	rawReq.Header.Set("Content-Type", "application/json")
	rawReq.Header.Set("Connect-Protocol-Version", "1")
	rawResp, err := http.DefaultClient.Do(rawReq)
	if err != nil {
		t.Fatalf("raw POST error req failed: %v", err)
	}
	rawBody, _ := io.ReadAll(rawResp.Body)
	_ = rawResp.Body.Close()
	if rawResp.StatusCode != 404 {
		t.Fatalf("expected HTTP 404 on CodeNotFound, got %d body=%s", rawResp.StatusCode, rawBody)
	}
	if strings.Contains(string(rawBody), "=") {
		t.Fatalf("Connect error detail base64 must be unpadded, got %s", rawBody)
	}
	var errJSON map[string]any
	if err := json.Unmarshal(rawBody, &errJSON); err != nil || errJSON["code"] != "not_found" {
		t.Fatalf("unexpected Connect error JSON: %s", rawBody)
	}

	// 2. Connect-Timeout-Ms: 0 must return 504 deadline_exceeded WITHOUT running handler
	beforeHits := hits.Load()
	toReq, _ := http.NewRequestWithContext(ctx, "POST", "http://"+st.Addr()+"/test.v1.EchoService/Echo", strings.NewReader(`{"message":"should-not-run"}`))
	toReq.Header.Set("Content-Type", "application/json")
	toReq.Header.Set("Connect-Protocol-Version", "1")
	toReq.Header.Set("Connect-Timeout-Ms", "0")
	toResp, err := http.DefaultClient.Do(toReq)
	if err != nil {
		t.Fatalf("timeout=0 req failed: %v", err)
	}
	_ = toResp.Body.Close()
	if toResp.StatusCode != 504 {
		t.Fatalf("expected HTTP 504 on Connect-Timeout-Ms=0, got %d", toResp.StatusCode)
	}
	if hits.Load() != beforeHits {
		t.Fatalf("handler executed despite Connect-Timeout-Ms=0")
	}

	// 3. Unary GET on idempotent Echo (with base64 + gzip) succeeds; non-idempotent Mutate rejected
	getCli := client.New(
		client.WithTarget(st.Addr()),
		client.WithTransport(ct),
		client.WithProtocol(connectcodec.NewProtocol(connectcodec.WithUseGET(true), connectcodec.WithCompressor("gzip"))),
		client.WithContracts(srv.Contracts()),
		client.WithSelector(&naming.Selector{}),
	)
	getResp, err := getCli.Invoke(ctx, &message.Envelope{Body: &echoMsg{Message: "getok", Count: 2}}, echoOp)
	if err != nil {
		t.Fatalf("Unary GET failed: %v", err)
	}
	if getResp.Body.(*echoMsg).Message != "connect:getok" {
		t.Fatalf("unexpected GET response: %+v", getResp.Body)
	}

	badGetReq, _ := http.NewRequestWithContext(ctx, "GET", "http://"+st.Addr()+"/test.v1.EchoService/Mutate?connect=v1&encoding=json&message=%7B%7D", nil)
	badGetResp, err := http.DefaultClient.Do(badGetReq)
	if err != nil {
		t.Fatalf("non-idempotent GET failed: %v", err)
	}
	_ = badGetResp.Body.Close()
	if badGetResp.StatusCode != 501 {
		t.Fatalf("expected error status on non-idempotent GET, got %d", badGetResp.StatusCode)
	}

	// 4. Streaming (ServerStream ok & midstream error, ClientStream, BidiStream over h2c)
	srvSt, err := postCli.OpenStream(ctx, srvStreamOp.Operation.Service, srvStreamOp.Operation.Name, nil)
	if err != nil {
		t.Fatalf("OpenStream ServerStream failed: %v", err)
	}
	_ = srvSt.Send(&message.Envelope{Body: &echoMsg{Message: "s", Count: 3}})
	_ = srvSt.CloseSend()
	var n int
	for {
		_, rErr := srvSt.Recv()
		if rErr == io.EOF {
			break
		}
		if rErr != nil {
			t.Fatalf("ServerStream Recv failed: %v", rErr)
		}
		n++
	}
	if n != 3 {
		t.Fatalf("expected 3 ServerStream messages, got %d", n)
	}

	// Midstream error via EndStreamResponse (HTTP 200 + 0x02 frame error)
	failSt, err := postCli.OpenStream(ctx, srvStreamOp.Operation.Service, srvStreamOp.Operation.Name, nil)
	if err != nil {
		t.Fatalf("OpenStream fail_mid failed: %v", err)
	}
	_ = failSt.Send(&message.Envelope{Body: &echoMsg{Message: "fail_mid", Count: 3}})
	_ = failSt.CloseSend()
	if _, rErr := failSt.Recv(); rErr != nil {
		t.Fatalf("expected 1st stream item, got %v", rErr)
	}
	_, rErr := failSt.Recv()
	if errors.CodeOf(rErr) != errors.CodeResourceExhausted {
		t.Fatalf("expected ResourceExhausted in EndStreamResponse, got %v", rErr)
	}

	// ClientStream
	cliSt, err := postCli.OpenStream(ctx, cliStreamOp.Operation.Service, cliStreamOp.Operation.Name, nil)
	if err != nil {
		t.Fatalf("OpenStream ClientStream failed: %v", err)
	}
	for _, msg := range []string{"x", "y"} {
		if err := cliSt.Send(&message.Envelope{Body: &echoMsg{Message: msg, Count: 4}}); err != nil {
			t.Fatalf("ClientStream Send failed: %v", err)
		}
	}
	_ = cliSt.CloseSend()
	cResp, err := cliSt.Recv()
	if err != nil {
		t.Fatalf("ClientStream Recv failed: %v", err)
	}
	if cResp.Body.(*echoMsg).Message != "x|y" || cResp.Body.(*echoMsg).Count != 8 {
		t.Fatalf("unexpected ClientStream result: %+v", cResp.Body)
	}

	// BidiStream
	bidiSt, err := postCli.OpenStream(ctx, bidiOp.Operation.Service, bidiOp.Operation.Name, nil)
	if err != nil {
		t.Fatalf("OpenStream BidiStream failed: %v", err)
	}
	for i := int32(1); i <= 2; i++ {
		if err := bidiSt.Send(&message.Envelope{Body: &echoMsg{Message: "hi", Count: i}}); err != nil {
			t.Fatalf("Bidi Send failed: %v", err)
		}
		m, err := bidiSt.Recv()
		if err != nil {
			t.Fatalf("Bidi Recv failed: %v", err)
		}
		if m.Body.(*echoMsg).Count != i+1 {
			t.Fatalf("unexpected bidi item: %+v", m.Body)
		}
	}
	_ = bidiSt.CloseSend()
	if _, err := bidiSt.Recv(); err != io.EOF {
		t.Fatalf("expected io.EOF at Bidi end, got %v", err)
	}
}
