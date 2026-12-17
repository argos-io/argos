package binary_test

import (
	"context"
	"fmt"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/codec/binary"
	tcptransport "github.com/argos-io/argos/plugin/transport/tcp"
	"github.com/argos-io/argos/testing/argostest"
)

func registerDemoStreamingHandlers(t *testing.T, srv *server.Server) {
	t.Helper()

	// 1. Unary: Echo
	unaryOp := &contract.Operation{Service: "demo.Bin", Name: "Echo", Pattern: contract.PatternUnary}
	if err := server.RegisterTypedUnary(srv, unaryOp, func(_ context.Context, req *echoReq) (*echoResp, error) {
		return &echoResp{Seq: req.Seq, Text: "unary:" + req.Text}, nil
	}); err != nil {
		t.Fatalf("RegisterTypedUnary: %v", err)
	}

	// 2. ServerStream: Countdown (1 request -> req.Seq streamed responses)
	ssSpec := &contract.OperationSpec{
		Operation:   &contract.Operation{Service: "demo.Bin", Name: "Countdown", Pattern: contract.PatternServerStream},
		NewRequest:  func() any { return new(echoReq) },
		NewResponse: func() any { return new(echoResp) },
	}
	if err := srv.RegisterStream(ssSpec, func(_ context.Context, st pipeline.Stream) error {
		env, err := st.Recv()
		if err != nil {
			return err
		}
		req := env.Body.(*echoReq)
		if req.Text == "fail-after-2" {
			for i := range 2 {
				if err := st.Send(&message.Envelope{Body: &echoResp{Seq: i, Text: "ok"}}); err != nil {
					return err
				}
			}
			return errors.New(errors.CodeInvalidArgument, "bad stream request").
				WithRemediation("Use a valid stream trigger.")
		}
		for i := range req.Seq {
			if err := st.Send(&message.Envelope{
				Body: &echoResp{Seq: i, Text: fmt.Sprintf("%s#%d", req.Text, i)},
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("RegisterStream Countdown: %v", err)
	}

	// 3. ClientStream: Sum (0..N requests -> 1 aggregated response)
	csSpec := &contract.OperationSpec{
		Operation:   &contract.Operation{Service: "demo.Bin", Name: "Sum", Pattern: contract.PatternClientStream},
		NewRequest:  func() any { return new(echoReq) },
		NewResponse: func() any { return new(echoResp) },
	}
	if err := srv.RegisterStream(csSpec, func(_ context.Context, st pipeline.Stream) error {
		total := 0
		count := 0
		var tag string
		for {
			env, err := st.Recv()
			if err == io.EOF {
				break
			}
			if err != nil {
				return err
			}
			r := env.Body.(*echoReq)
			total += r.Seq
			count++
			tag = r.Text
		}
		return st.Send(&message.Envelope{
			Body: &echoResp{Seq: total, Text: fmt.Sprintf("%s:n=%d", tag, count)},
		})
	}); err != nil {
		t.Fatalf("RegisterStream Sum: %v", err)
	}

	// 4. BidiStream: Chat (interleaved full-duplex echo)
	bidiSpec := &contract.OperationSpec{
		Operation:   &contract.Operation{Service: "demo.Bin", Name: "Chat", Pattern: contract.PatternBidiStream},
		NewRequest:  func() any { return new(echoReq) },
		NewResponse: func() any { return new(echoResp) },
	}
	if err := srv.RegisterStream(bidiSpec, func(_ context.Context, st pipeline.Stream) error {
		for {
			env, err := st.Recv()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			r := env.Body.(*echoReq)
			if err := st.Send(&message.Envelope{
				Body: &echoResp{Seq: r.Seq * 10, Text: "chat:" + r.Text},
			}); err != nil {
				return err
			}
		}
	}); err != nil {
		t.Fatalf("RegisterStream Chat: %v", err)
	}
}

func TestBinaryMuxSingleConnConcurrentStreamsAndUnary(t *testing.T) {
	t.Parallel()

	rawSrv, err := tcptransport.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	muxSrv := binary.WrapMuxServerTransport(rawSrv)
	defer muxSrv.Close(context.Background())

	srvProto := binary.NewProtocol()
	srv := server.New(server.WithTransports(muxSrv), server.WithProtocols(srvProto))
	registerDemoStreamingHandlers(t, srv)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = srv.Serve(ctx) }()

	rec := &recordingClientTransport{ClientTransport: tcptransport.NewClientTransport("tcp")}
	muxTr := binary.NewMuxClientTransport(rec)
	defer muxTr.Close(context.Background())

	// Note: deliberately omit WithContracts on a subset check later, and provide Contracts here for typed decoding.
	cli := client.New(
		client.WithTarget(muxSrv.Addr()),
		client.WithTransport(muxTr),
		client.WithProtocol(binary.NewProtocol(binary.WithMuxClient(true))),
		client.WithContracts(srv.Contracts()),
		client.WithSelector(&naming.Selector{}),
	)

	var wg sync.WaitGroup

	// 20 concurrent Unary calls
	for i := range 20 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			resp, err := client.Call[echoReq, echoResp](ctx, cli, "demo.Bin", "Echo", &echoReq{
				Seq:  idx,
				Text: fmt.Sprintf("u-%d", idx),
			})
			if err != nil || resp.Seq != idx || resp.Text != fmt.Sprintf("unary:u-%d", idx) {
				t.Errorf("Unary[%d] failed: resp=%+v err=%v", idx, resp, err)
			}
		}(i)
	}

	// 10 concurrent ServerStreams
	for i := range 10 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			const chunks = 8
			st, err := cli.OpenStream(ctx, "demo.Bin", "Countdown", nil)
			if err != nil {
				t.Errorf("ServerStream[%d] OpenStream: %v", idx, err)
				return
			}
			defer client.CloseStream(st)

			tag := fmt.Sprintf("ss-%d", idx)
			if err := st.Send(&message.Envelope{Body: &echoReq{Seq: chunks, Text: tag}}); err != nil {
				t.Errorf("ServerStream[%d] Send: %v", idx, err)
				return
			}
			if err := st.CloseSend(); err != nil {
				t.Errorf("ServerStream[%d] CloseSend: %v", idx, err)
				return
			}
			for c := range chunks {
				env, err := st.Recv()
				if err != nil {
					t.Errorf("ServerStream[%d] Recv[%d]: %v", idx, c, err)
					return
				}
				got := env.Body.(*echoResp)
				if got.Seq != c || got.Text != fmt.Sprintf("%s#%d", tag, c) {
					t.Errorf("ServerStream[%d] chunk[%d] mismatch: %+v", idx, c, got)
					return
				}
			}
			if _, err := st.Recv(); err != io.EOF {
				t.Errorf("ServerStream[%d] expected io.EOF, got %v", idx, err)
			}
		}(i)
	}

	// 10 concurrent ClientStreams
	for i := range 10 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			const chunks = 8
			st, err := cli.OpenStream(ctx, "demo.Bin", "Sum", nil)
			if err != nil {
				t.Errorf("ClientStream[%d] OpenStream: %v", idx, err)
				return
			}
			defer client.CloseStream(st)

			tag := fmt.Sprintf("cs-%d", idx)
			wantSum := 0
			for c := 1; c <= chunks; c++ {
				val := idx*10 + c
				wantSum += val
				if err := st.Send(&message.Envelope{Body: &echoReq{Seq: val, Text: tag}}); err != nil {
					t.Errorf("ClientStream[%d] Send[%d]: %v", idx, c, err)
					return
				}
			}
			if err := st.CloseSend(); err != nil {
				t.Errorf("ClientStream[%d] CloseSend: %v", idx, err)
				return
			}
			env, err := st.Recv()
			if err != nil {
				t.Errorf("ClientStream[%d] Recv: %v", idx, err)
				return
			}
			got := env.Body.(*echoResp)
			if got.Seq != wantSum || got.Text != fmt.Sprintf("%s:n=%d", tag, chunks) {
				t.Errorf("ClientStream[%d] summary mismatch: got %+v want sum=%d", idx, got, wantSum)
			}
			if _, err := st.Recv(); err != io.EOF {
				t.Errorf("ClientStream[%d] expected io.EOF, got %v", idx, err)
			}
		}(i)
	}

	// 10 concurrent BidiStreams
	for i := range 10 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			const rounds = 8
			st, err := cli.OpenStream(ctx, "demo.Bin", "Chat", nil)
			if err != nil {
				t.Errorf("BidiStream[%d] OpenStream: %v", idx, err)
				return
			}
			defer client.CloseStream(st)

			for r := 1; r <= rounds; r++ {
				tag := fmt.Sprintf("bidi-%d-%d", idx, r)
				if err := st.Send(&message.Envelope{Body: &echoReq{Seq: r, Text: tag}}); err != nil {
					t.Errorf("BidiStream[%d] Send[%d]: %v", idx, r, err)
					return
				}
				env, err := st.Recv()
				if err != nil {
					t.Errorf("BidiStream[%d] Recv[%d]: %v", idx, r, err)
					return
				}
				got := env.Body.(*echoResp)
				if got.Seq != r*10 || got.Text != "chat:"+tag {
					t.Errorf("BidiStream[%d] round[%d] mismatch: %+v", idx, r, got)
					return
				}
			}
			if err := st.CloseSend(); err != nil {
				t.Errorf("BidiStream[%d] CloseSend: %v", idx, err)
				return
			}
			if _, err := st.Recv(); err != io.EOF {
				t.Errorf("BidiStream[%d] expected io.EOF, got %v", idx, err)
			}
		}(i)
	}

	// Concurrent L2 Pings interleaved over the same TCP connection
	for range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := muxTr.SendPing(ctx, transport.Target{Address: muxSrv.Addr()}); err != nil {
				t.Errorf("SendPing failed: %v", err)
			}
		}()
	}

	wg.Wait()

	if got := rec.dials(); got != 1 {
		t.Fatalf("expected all 55 concurrent streams/RPCs/pings to share 1 TCP connection, got %d dials", got)
	}
}

func TestBinaryMuxZeroMsgServerFirstErrorsAndCancelIsolationSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		mp := argostest.NewMemPipeTransport()
		muxSrv := binary.WrapMuxServerTransport(mp)
		defer muxSrv.Close(context.Background())

		srv := server.New(server.WithTransports(muxSrv), server.WithProtocols(binary.NewProtocol()))
		registerDemoStreamingHandlers(t, srv)

		// Register a server-sends-first BidiStream and a blocking Watch stream to verify cancel isolation.
		welcomeSpec := &contract.OperationSpec{
			Operation:   &contract.Operation{Service: "demo.Bin", Name: "WelcomeBidi", Pattern: contract.PatternBidiStream},
			NewRequest:  func() any { return new(echoReq) },
			NewResponse: func() any { return new(echoResp) },
		}
		_ = srv.RegisterStream(welcomeSpec, func(_ context.Context, st pipeline.Stream) error {
			// Send welcome message BEFORE reading any client frame!
			if err := st.Send(&message.Envelope{Body: &echoResp{Seq: 100, Text: "welcome"}}); err != nil {
				return err
			}
			env, err := st.Recv()
			if err != nil {
				return err
			}
			r := env.Body.(*echoReq)
			return st.Send(&message.Envelope{Body: &echoResp{Seq: r.Seq, Text: "bye:" + r.Text}})
		})

		srvEnteredBlock := make(chan struct{}, 1)
		srvCanceledBlock := make(chan struct{}, 1)
		blockSpec := &contract.OperationSpec{
			Operation:   &contract.Operation{Service: "demo.Bin", Name: "BlockWatch", Pattern: contract.PatternServerStream},
			NewRequest:  func() any { return new(echoReq) },
			NewResponse: func() any { return new(echoResp) },
		}
		_ = srv.RegisterStream(blockSpec, func(sCtx context.Context, _ pipeline.Stream) error {
			srvEnteredBlock <- struct{}{}
			<-sCtx.Done()
			srvCanceledBlock <- struct{}{}
			return sCtx.Err()
		})

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = srv.Serve(ctx)
		}()

		rec := &recordingClientTransport{ClientTransport: mp}
		muxTr := binary.NewMuxClientTransport(rec)
		defer muxTr.Close(context.Background())

		cli := client.New(
			client.WithTarget(mp.Addr()),
			client.WithTransport(muxTr),
			client.WithProtocol(binary.NewProtocol(binary.WithMuxClient(true))),
			client.WithContracts(srv.Contracts()),
			client.WithSelector(&naming.Selector{}),
		)

		// 1. 0-message ClientStream (CloseSend immediately without Send).
		cs0, err := cli.OpenStream(ctx, "demo.Bin", "Sum", nil)
		if err != nil {
			t.Fatalf("0-msg Sum OpenStream: %v", err)
		}
		if err := cs0.CloseSend(); err != nil {
			t.Fatalf("0-msg Sum CloseSend: %v", err)
		}
		res0, err := cs0.Recv()
		if err != nil || res0.Body.(*echoResp).Seq != 0 || res0.Body.(*echoResp).Text != ":n=0" {
			t.Fatalf("0-msg Sum unexpected resp=%+v err=%v", res0, err)
		}
		_ = client.CloseStream(cs0)

		// 2. Server-sends-first BidiStream (also verify dynamic client without WithContracts!).
		noContractCli := client.New(
			client.WithTarget(mp.Addr()),
			client.WithTransport(muxTr),
			client.WithProtocol(binary.NewProtocol(binary.WithMuxClient(true))),
			client.WithSelector(&naming.Selector{}),
		)
		wb, err := noContractCli.OpenStream(ctx, "demo.Bin", "WelcomeBidi", nil)
		if err != nil {
			t.Fatalf("WelcomeBidi OpenStream: %v", err)
		}
		firstMsg, err := wb.Recv()
		if err != nil || firstMsg.Body.(map[string]any)["text"] != "welcome" {
			t.Fatalf("WelcomeBidi first msg=%+v err=%v", firstMsg, err)
		}
		if err := wb.Send(&message.Envelope{Body: &echoReq{Seq: 7, Text: "alice"}}); err != nil {
			t.Fatalf("WelcomeBidi Send: %v", err)
		}
		_ = wb.CloseSend()
		secondMsg, err := wb.Recv()
		if err != nil || secondMsg.Body.(map[string]any)["text"] != "bye:alice" {
			t.Fatalf("WelcomeBidi second msg=%+v err=%v", secondMsg, err)
		}
		_ = client.CloseStream(wb)

		// 3. Mid-stream terminal error preserves canonical code + Remediation without dropping connection.
		errSt, err := cli.OpenStream(ctx, "demo.Bin", "Countdown", nil)
		if err != nil {
			t.Fatalf("Countdown error OpenStream: %v", err)
		}
		_ = errSt.Send(&message.Envelope{Body: &echoReq{Seq: 5, Text: "fail-after-2"}})
		_ = errSt.CloseSend()
		for i := range 2 {
			if m, rerr := errSt.Recv(); rerr != nil || m.Body.(*echoResp).Seq != i {
				t.Fatalf("chunk %d before terminal error: m=%+v err=%v", i, m, rerr)
			}
		}
		_, termErr := errSt.Recv()
		if errors.CodeOf(termErr) != errors.CodeInvalidArgument || errors.From(termErr).Remediation == "" {
			t.Fatalf("expected CodeInvalidArgument with Remediation, got %+v", termErr)
		}
		_ = client.CloseStream(errSt)

		// 4. Unknown stream method returns CodeUnimplemented cleanly.
		unkSt, err := cli.OpenStream(ctx, "demo.Bin", "NoSuchStream", nil)
		if err == nil {
			_, err = unkSt.Recv()
			_ = client.CloseStream(unkSt)
		}
		if errors.CodeOf(err) != errors.CodeUnimplemented {
			t.Fatalf("expected CodeUnimplemented for unknown stream, got %v", err)
		}

		// 5. Per-stream client cancellation cancels ONLY that stream on server via FrameStreamCancel!
		watchCtx, cancelWatch := context.WithTimeout(ctx, 25*time.Millisecond)
		defer cancelWatch()
		watchSt, err := cli.OpenStream(watchCtx, "demo.Bin", "BlockWatch", nil)
		if err != nil {
			t.Fatalf("BlockWatch OpenStream: %v", err)
		}
		<-srvEnteredBlock
		time.Sleep(30 * time.Millisecond)
		_, watchErr := watchSt.Recv()
		if errors.CodeOf(watchErr) != errors.CodeDeadlineExceeded {
			t.Fatalf("expected CodeDeadlineExceeded on canceled watch stream, got %v", watchErr)
		}
		_ = client.CloseStream(watchSt)
		<-srvCanceledBlock

		// Shared connection must still be intact (1 single dial for everything above!).
		uResp, err := client.Call[echoReq, echoResp](ctx, cli, "demo.Bin", "Echo", &echoReq{Seq: 99, Text: "alive"})
		if err != nil || uResp.Text != "unary:alive" {
			t.Fatalf("post-cancel Unary failed: resp=%+v err=%v", uResp, err)
		}
		if got := rec.dials(); got != 1 {
			t.Fatalf("expected 1 shared mux connection across all cases, got %d dials", got)
		}

		cancel()
		_ = muxSrv.Close(context.Background())
		<-done
	})
}

func TestBinaryMuxPlainTCPCompatAndGracefulDrain(t *testing.T) {
	t.Parallel()

	// Part A: MuxClientTransport talking to plain tcptransport.Listen (without WrapMuxServerTransport).
	plainSrvTr, err := tcptransport.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen plain: %v", err)
	}
	defer plainSrvTr.Close(context.Background())

	plainSrv := server.New(server.WithTransports(plainSrvTr), server.WithProtocols(binary.NewProtocol()))
	registerDemoStreamingHandlers(t, plainSrv)
	plainCtx, plainCancel := context.WithCancel(t.Context())
	defer plainCancel()
	go func() { _ = plainSrv.Serve(plainCtx) }()

	muxCliTr := binary.NewMuxClientTransport(tcptransport.NewClientTransport("tcp"))
	defer muxCliTr.Close(context.Background())
	plainCli := client.New(
		client.WithTarget(plainSrvTr.Addr()),
		client.WithTransport(muxCliTr),
		client.WithProtocol(binary.NewProtocol(binary.WithMuxClient(true))),
		client.WithContracts(plainSrv.Contracts()),
		client.WithSelector(&naming.Selector{}),
	)

	// ServerStream over MuxClientTransport -> plain tcp.Listen
	if err := plainCli.DoStream(t.Context(), "demo.Bin", "Countdown", nil, func(_ context.Context, st pipeline.Stream) error {
		if err := st.Send(&message.Envelope{Body: &echoReq{Seq: 3, Text: "plain-ss"}}); err != nil {
			return err
		}
		_ = st.CloseSend()
		for i := range 3 {
			env, err := st.Recv()
			if err != nil || env.Body.(*echoResp).Seq != i {
				t.Fatalf("plain ServerStream[%d]: env=%+v err=%v", i, env, err)
			}
		}
		_, err := st.Recv()
		if err != io.EOF {
			t.Fatalf("plain ServerStream expected io.EOF, got %v", err)
		}
		return nil
	}); err != nil {
		t.Fatalf("plain ServerStream DoStream: %v", err)
	}

	// ClientStream over MuxClientTransport -> plain tcp.Listen
	if err := plainCli.DoStream(t.Context(), "demo.Bin", "Sum", nil, func(_ context.Context, st pipeline.Stream) error {
		for _, v := range []int{10, 20, 12} {
			if err := st.Send(&message.Envelope{Body: &echoReq{Seq: v, Text: "plain-cs"}}); err != nil {
				return err
			}
		}
		if err := st.CloseSend(); err != nil {
			return err
		}
		env, err := st.Recv()
		if err != nil || env.Body.(*echoResp).Seq != 42 {
			t.Fatalf("plain ClientStream summary: env=%+v err=%v", env, err)
		}
		return nil
	}); err != nil {
		t.Fatalf("plain ClientStream DoStream: %v", err)
	}

	// BidiStream over MuxClientTransport -> plain tcp.Listen
	if err := plainCli.DoStream(t.Context(), "demo.Bin", "Chat", nil, func(_ context.Context, st pipeline.Stream) error {
		for i := 1; i <= 3; i++ {
			if err := st.Send(&message.Envelope{Body: &echoReq{Seq: i, Text: "p"}}); err != nil {
				return err
			}
			env, err := st.Recv()
			if err != nil || env.Body.(*echoResp).Seq != i*10 {
				t.Fatalf("plain BidiStream[%d]: env=%+v err=%v", i, env, err)
			}
		}
		if err := st.CloseSend(); err != nil {
			return err
		}
		if _, err := st.Recv(); err != io.EOF {
			t.Fatalf("plain BidiStream expected io.EOF, got %v", err)
		}
		return nil
	}); err != nil {
		t.Fatalf("plain BidiStream DoStream: %v", err)
	}

	// Part B: Non-muxed client talking to WrapMuxServerTransport + clean Server.Drain with idle mux connection.
	rawSrv2, err := tcptransport.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen mux2: %v", err)
	}
	muxSrv2 := binary.WrapMuxServerTransport(rawSrv2)
	srv2 := server.New(server.WithTransports(muxSrv2), server.WithProtocols(binary.NewProtocol()))
	registerDemoStreamingHandlers(t, srv2)
	srv2Done := make(chan error, 1)
	go func() { srv2Done <- srv2.Serve(t.Context()) }()

	nonMuxCliTr := tcptransport.NewClientTransport("tcp")
	defer nonMuxCliTr.Close(context.Background())
	nonMuxCli := client.New(
		client.WithTarget(muxSrv2.Addr()),
		client.WithTransport(nonMuxCliTr),
		client.WithProtocol(binary.NewProtocol()),
		client.WithContracts(srv2.Contracts()),
		client.WithSelector(&naming.Selector{}),
	)
	if r, err := client.Call[echoReq, echoResp](t.Context(), nonMuxCli, "demo.Bin", "Echo", &echoReq{Seq: 5, Text: "legacy"}); err != nil || r.Text != "unary:legacy" {
		t.Fatalf("non-mux Unary -> WrapMuxServerTransport failed: r=%+v err=%v", r, err)
	}

	// Also open an idle pooled MuxClientTransport connection against muxSrv2, then Drain(ctx) must return promptly!
	idleMuxTr := binary.NewMuxClientTransport(tcptransport.NewClientTransport("tcp"))
	defer idleMuxTr.Close(context.Background())
	if err := idleMuxTr.SendPing(t.Context(), transport.Target{Address: muxSrv2.Addr()}); err != nil {
		t.Fatalf("idleMuxTr SendPing: %v", err)
	}

	drainCtx, drainCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer drainCancel()
	if err := srv2.Drain(drainCtx); err != nil {
		t.Fatalf("srv2.Drain with idle mux conn failed: %v", err)
	}
	<-srv2Done
}
