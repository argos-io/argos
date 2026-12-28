package argostest_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/testing/argostest"
)

type stdJSONSerializer struct{}

func (stdJSONSerializer) Name() string                      { return "json" }
func (stdJSONSerializer) ContentType() string               { return "application/json" }
func (stdJSONSerializer) Marshal(v any) ([]byte, error)     { return json.Marshal(v) }
func (stdJSONSerializer) Unmarshal(data []byte, v any) error { return json.Unmarshal(data, v) }

func TestVerifySerializerAndCompressorSuites(t *testing.T) {
	t.Parallel()

	type payload struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	}
	argostest.VerifySerializer(t, stdJSONSerializer{}, payload{ID: "1", Name: "argos"}, func() any {
		return &payload{}
	}, func(t *testing.T, got any) {
		p := got.(*payload)
		if p.ID != "1" || p.Name != "argos" {
			t.Fatalf("unexpected decoded payload: %+v", p)
		}
	})
	argostest.VerifyCompressor(t, codec.IdentityCompressor{})
}

func TestMemPipeConcurrentHeadRace(t *testing.T) {
	t.Parallel()

	mp := argostest.NewMemPipeTransport()
	defer mp.Close(context.Background())

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	go func() {
		_ = mp.Serve(ctx, func(sCtx context.Context, bs transport.ByteStream) {
			defer bs.Close()
			for range 20 {
				_ = bs.WriteHead(sCtx, transport.StreamHead{
					Headers: message.Metadata{"x-seq": []string{"ok"}},
				})
			}
			_ = bs.CloseWrite()
		})
	}()

	cliBS, err := mp.OpenByteStream(ctx, transport.Target{Address: mp.Addr()}, transport.StreamHead{Path: "/race"})
	if err != nil {
		t.Fatalf("OpenByteStream failed: %v", err)
	}
	defer cliBS.Close()

	var wg sync.WaitGroup
	wg.Add(4)
	for range 4 {
		go func() {
			defer wg.Done()
			for range 25 {
				h := cliBS.Head()
				if h.Path != "/race" {
					t.Errorf("expected preserved Path=/race, got %q", h.Path)
				}
			}
		}()
	}
	wg.Wait()
}

func TestMemBusReplySubUnsubscribeAndRoundRobinGroup(t *testing.T) {
	t.Parallel()

	broker := argostest.NewMemBusBroker()
	defer broker.Close(context.Background())

	// 1. OpenPacketStream reply topic delivery + unsubscribe on Close.
	ps, err := broker.OpenPacketStream(t.Context(), transport.Target{Address: "rpc.echo"}, transport.StreamHead{Path: "rpc.echo"})
	if err != nil {
		t.Fatalf("OpenPacketStream failed: %v", err)
	}
	if err := broker.Publish(t.Context(), "rpc.echo.reply", &transport.Packet{Payload: []byte("pong")}); err != nil {
		t.Fatalf("Publish reply failed: %v", err)
	}
	reply, err := ps.ReadPacket(t.Context())
	if err != nil || string(reply.Payload) != "pong" {
		t.Fatalf("expected reply=pong, got %+v err=%v", reply, err)
	}
	if err := ps.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// 2. Round-robin delivery across two members in the same consumer group.
	sub1 := broker.Subscribe(t.Context(), "jobs", "workers")
	sub2 := broker.Subscribe(t.Context(), "jobs", "workers")
	defer sub1.Close()
	defer sub2.Close()

	for i := range 4 {
		if err := broker.Publish(t.Context(), "jobs", &transport.Packet{Payload: []byte{byte('a' + i)}}); err != nil {
			t.Fatalf("Publish[%d] failed: %v", i, err)
		}
	}

	p1, err := sub1.ReadPacket(t.Context())
	if err != nil {
		t.Fatalf("sub1 first ReadPacket failed: %v", err)
	}
	p2, err := sub2.ReadPacket(t.Context())
	if err != nil {
		t.Fatalf("sub2 first ReadPacket failed: %v", err)
	}
	if bytes.Equal(p1.Payload, p2.Payload) {
		t.Fatalf("expected distinct messages across group subscribers, got %q and %q", p1.Payload, p2.Payload)
	}
}

func TestFaultPerRuleIsolationAndStreamInjection(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		fault := argostest.NewFaultInterceptor(
			argostest.FaultRule{
				Service:   "orders.Service",
				Method:    "Create",
				FailFirst: 1,
				Err:       errors.New(errors.CodeUnavailable, "orders down"),
			},
			argostest.FaultRule{
				Service:   "stream.Service",
				Method:    "Watch",
				Delay:     500 * time.Millisecond,
				FailFirst: 1,
				Err:       errors.New(errors.CodeResourceExhausted, "throttled"),
			},
		)

		unary := fault.WrapUnary(func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
			return req, nil
		})
		// Unmatched calls must NOT consume orders.Service/Create's FailFirst=1 budget.
		for range 3 {
			if _, err := unary(t.Context(), &message.Envelope{Service: "health.Service", Method: "Check"}); err != nil {
				t.Fatalf("unmatched call unexpectedly failed: %v", err)
			}
		}
		if _, err := unary(t.Context(), &message.Envelope{Service: "orders.Service", Method: "Create"}); errors.CodeOf(err) != errors.CodeUnavailable {
			t.Fatalf("expected first matching call to fail with CodeUnavailable, got %v", err)
		}
		if _, err := unary(t.Context(), &message.Envelope{Service: "orders.Service", Method: "Create"}); err != nil {
			t.Fatalf("expected second matching call to succeed, got %v", err)
		}

		// WrapStream fault injection with Delay + FailFirst=1.
		streamH := fault.WrapStream(func(_ context.Context, _ pipeline.Stream) error {
			return nil
		})
		sCtx := pipeline.WithCallInfo(t.Context(), pipeline.CallInfo{
			Service: "stream.Service",
			Method:  "Watch",
			Pattern: message.PatternServerStream,
		})
		start := time.Now()
		err := streamH(sCtx, nil)
		if errors.CodeOf(err) != errors.CodeResourceExhausted {
			t.Fatalf("expected first stream call to fail with CodeResourceExhausted, got %v", err)
		}
		if time.Since(start) < 500*time.Millisecond {
			t.Fatalf("expected >=500ms stream delay")
		}
		if err := streamH(sCtx, nil); err != nil {
			t.Fatalf("expected second stream call to succeed, got %v", err)
		}
	})
}

func TestReplayLargeLineOutOfOrderAndArrayRedaction(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	rec := argostest.NewRecordInterceptor(&buf, nil, map[string][]string{
		"users.Service/List": {"secret"},
	})
	largeBlob := strings.Repeat("x", 128<<10) // 128 KiB > default 64 KiB bufio.Scanner token limit
	biz := rec.WrapUnary(func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
		if req.Method == "List" {
			return &message.Envelope{
				Service: req.Service,
				Method:  req.Method,
				Body: []any{
					map[string]any{"user": "u1", "secret": "s1", "blob": largeBlob},
					map[string]any{"nested": []any{map[string]any{"secret": "s2"}}},
				},
			}, nil
		}
		return &message.Envelope{
			Service: req.Service,
			Method:  req.Method,
			Body:    map[string]any{"ok": true},
		}, nil
	})

	if _, err := biz(t.Context(), &message.Envelope{
		Service: "users.Service",
		Method:  "List",
		Pattern: message.PatternUnary,
		Body:    []map[string]string{{"secret": "req-secret"}},
	}); err != nil {
		t.Fatalf("List call failed: %v", err)
	}
	if _, err := biz(t.Context(), &message.Envelope{
		Service: "users.Service",
		Method:  "Ping",
		Pattern: message.PatternUnary,
	}); err != nil {
		t.Fatalf("Ping call failed: %v", err)
	}

	rawLog := buf.String()
	for _, forbidden := range []string{"req-secret", `"s1"`, `"s2"`} {
		if strings.Contains(rawLog, forbidden) {
			t.Fatalf("sensitive array field %s leaked in recording", forbidden)
		}
	}

	entries, err := argostest.LoadRecordings(strings.NewReader(rawLog))
	if err != nil || len(entries) != 2 {
		t.Fatalf("LoadRecordings (>64KiB line) failed: len=%d err=%v", len(entries), err)
	}

	// Out-of-order replay: call Ping (2nd entry) BEFORE List (1st entry).
	replay := argostest.ReplayHandler(entries)
	if _, err := replay(t.Context(), &message.Envelope{Service: "users.Service", Method: "Ping"}); err != nil {
		t.Fatalf("out-of-order Ping replay failed: %v", err)
	}
	if _, err := replay(t.Context(), &message.Envelope{Service: "users.Service", Method: "List"}); err != nil {
		t.Fatalf("out-of-order List replay failed (earlier entry skipped!): %v", err)
	}
}

func TestMemPipeSharedTrailersAndServerContextIsolation(t *testing.T) {
	t.Parallel()

	type ctxKey string
	const (
		srvKey ctxKey = "srv"
		cliKey ctxKey = "cli"
	)

	mp := argostest.NewMemPipeTransport()
	defer mp.Close(context.Background())

	srvBaseCtx, srvCancel := context.WithCancel(context.WithValue(t.Context(), srvKey, "srv-val"))
	defer srvCancel()

	cliCtx, cliCancel := context.WithCancel(context.WithValue(t.Context(), cliKey, "cli-val"))
	defer cliCancel()

	srvReady := make(chan struct{})
	srvDone := make(chan struct{})
	var srvWG sync.WaitGroup
	srvWG.Add(1)
	go func() {
		defer srvWG.Done()
		_ = mp.Serve(srvBaseCtx, func(sCtx context.Context, bs transport.ByteStream) {
			defer bs.Close()
			if got := sCtx.Value(srvKey); got != "srv-val" {
				t.Errorf("server ctx missing srv value: got %v", got)
			}
			if got := bs.Context().Value(srvKey); got != "srv-val" {
				t.Errorf("stream ctx missing srv value: got %v", got)
			}
			if got := sCtx.Value(cliKey); got != nil {
				t.Errorf("client ctx value leaked to server: %v", got)
			}
			if got := bs.Context().Value(cliKey); got != nil {
				t.Errorf("client ctx value leaked to stream ctx: %v", got)
			}
			close(srvReady)
			for range 20 {
				_ = bs.WriteTrailers(message.Metadata{"x-srv-trl": []string{"srv-done"}})
				_ = bs.Trailers()
			}
			<-sCtx.Done()
			close(srvDone)
		})
	}()
	defer func() {
		srvCancel()
		_ = mp.Close(context.Background())
		srvWG.Wait()
	}()

	cliBS, err := mp.OpenByteStream(cliCtx, transport.Target{Address: mp.Addr()}, transport.StreamHead{Path: "/trl"})
	if err != nil {
		t.Fatalf("OpenByteStream failed: %v", err)
	}
	<-srvReady

	// Concurrent bidirectional trailer reads/writes must be race-free and visible across ends.
	var trlWG sync.WaitGroup
	trlWG.Add(1)
	go func() {
		defer trlWG.Done()
		for range 20 {
			_ = cliBS.WriteTrailers(message.Metadata{"x-cli-trl": []string{"cli-done"}})
			_ = cliBS.Trailers()
		}
	}()
	trlWG.Wait()

	if got := cliBS.Trailers().Get("x-srv-trl"); got != "srv-done" {
		t.Fatalf("expected shared server trailer srv-done, got %q", got)
	}

	// Canceling client ctx alone must not leak into server stream ctx.
	cliCancel()
	select {
	case <-srvDone:
		t.Fatal("server stream context canceled prematurely when client ctx was canceled")
	default:
	}

	// Closing the client stream propagates cancellation cleanly to the server stream ctx.
	_ = cliBS.Close()
	select {
	case <-srvDone:
	case <-time.After(2 * time.Second):
		t.Fatal("expected server stream context to cancel when client stream closed")
	}
}

func TestMemBusConcurrentCloseAndDeliverySettlement(t *testing.T) {
	t.Parallel()

	t.Run("ConcurrentCloseAndPublishNoPanic", func(t *testing.T) {
		t.Parallel()
		broker := argostest.NewMemBusBroker()
		defer broker.Close(context.Background())

		sub := broker.Subscribe(t.Context(), "race.topic", "")
		readErr := make(chan error, 1)
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				_, err := sub.ReadPacket(t.Context())
				if err != nil {
					readErr <- err
					return
				}
			}
		}()

		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 40 {
					_ = broker.Publish(t.Context(), "race.topic", &transport.Packet{Payload: []byte("p")})
				}
			}()
		}

		if err := sub.Close(); err != nil {
			t.Fatalf("sub.Close failed: %v", err)
		}
		if err := sub.Close(); err != nil {
			t.Fatalf("second sub.Close failed: %v", err)
		}
		wg.Wait()

		if err := <-readErr; err != io.EOF {
			t.Fatalf("expected io.EOF from closed subscriber, got %v", err)
		}
	})

	t.Run("DeliverySettlementStateTransitions", func(t *testing.T) {
		t.Parallel()
		broker := argostest.NewMemBusBroker()
		defer broker.Close(context.Background())

		sub := broker.Subscribe(t.Context(), "settle.topic", "g1")
		defer sub.Close()
		if err := broker.Publish(t.Context(), "settle.topic", &transport.Packet{Payload: []byte("one")}); err != nil {
			t.Fatalf("Publish failed: %v", err)
		}
		pkt, err := sub.ReadPacket(t.Context())
		if err != nil {
			t.Fatalf("ReadPacket failed: %v", err)
		}

		if err := pkt.Delivery.Extend(t.Context(), 5); err != nil {
			t.Fatalf("Extend before settle failed: %v", err)
		}
		// Concurrent conflicting settlement attempts must allow exactly one winning outcome.
		var wg sync.WaitGroup
		results := make(chan error, 3)
		wg.Add(3)
		go func() {
			defer wg.Done()
			results <- pkt.Delivery.Ack(t.Context())
		}()
		go func() {
			defer wg.Done()
			results <- pkt.Delivery.Nack(t.Context(), message.NackOptions{Requeue: false})
		}()
		go func() {
			defer wg.Done()
			results <- pkt.Delivery.DeadLetter(t.Context(), errors.New(errors.CodeInvalidArgument, "bad"))
		}()
		wg.Wait()
		close(results)

		wins := 0
		for err := range results {
			if err == nil {
				wins++
				continue
			}
			if errors.CodeOf(err) != errors.CodeFailedPrecondition {
				t.Fatalf("expected CodeFailedPrecondition on losing settlement, got %v", err)
			}
		}
		if wins != 1 {
			t.Fatalf("expected exactly 1 winning settlement, got %d", wins)
		}
		if err := pkt.Delivery.Extend(t.Context(), 5); errors.CodeOf(err) != errors.CodeFailedPrecondition {
			t.Fatalf("Extend after settle expected CodeFailedPrecondition, got %v", err)
		}
		totalOutcomes := broker.AckedCount() + broker.NackedCount() + int64(len(broker.DeadLetters()))
		if totalOutcomes != 1 {
			t.Fatalf("expected exactly 1 recorded outcome, got %d", totalOutcomes)
		}
	})
}

func TestRecordInterceptorDefaultJSONAndHeaderRedaction(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	rec := argostest.NewRecordInterceptor(&buf, nil, nil)
	h := rec.WrapUnary(func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
		return &message.Envelope{
			Service: req.Service,
			Method:  req.Method,
			Body:    json.RawMessage(`{"access_token":"tok-resp","nested":[{"client_secret":"sec-resp"}],"big_id":9007199254740993}`),
		}, nil
	})

	reqBody := []byte(`{"password":"pw-1","api_key":"ak-1","cookie":"ck-1","authorization":"Bearer b1","token":"t1","secret":"s1","id":9007199254740993,"safe":"keep-me"}`)
	_, err := h(t.Context(), &message.Envelope{
		Service: "svc.Auth",
		Method:  "Exchange",
		Pattern: message.PatternUnary,
		Meta: message.Metadata{
			"Authorization":       []string{"Bearer hdr-secret"},
			"Cookie":              []string{"sid=hdr-cookie"},
			"Api_Key":             []string{"hdr-api-key"},
			"Proxy-Authorization": []string{"Basic hdr-proxy"},
			"X-Trace-Id":          []string{"trace-ok"},
		},
		Body: reqBody,
	})
	if err != nil {
		t.Fatalf("recorded call failed: %v", err)
	}

	recorded := buf.String()
	for _, secret := range []string{"pw-1", "ak-1", "ck-1", "Bearer b1", "t1", "s1", "tok-resp", "sec-resp", "hdr-secret", "hdr-cookie", "hdr-api-key", "hdr-proxy"} {
		if strings.Contains(recorded, secret) {
			t.Fatalf("sensitive value %q leaked in recording: %s", secret, recorded)
		}
	}
	if !strings.Contains(recorded, `"9007199254740993"`) && !strings.Contains(recorded, `:9007199254740993`) {
		t.Fatalf("64-bit integer precision lost in recording: %s", recorded)
	}
	if !strings.Contains(recorded, `"keep-me"`) || !strings.Contains(recorded, `"trace-ok"`) {
		t.Fatalf("non-sensitive fields missing in recording: %s", recorded)
	}

	entries, err := argostest.LoadRecordings(strings.NewReader(recorded))
	if err != nil || len(entries) != 1 {
		t.Fatalf("LoadRecordings failed: len=%d err=%v", len(entries), err)
	}
	reqMap, ok := entries[0].Request.(map[string]any)
	if !ok {
		t.Fatalf("expected byte JSON payload to preserve valid JSON object structure, got %T (%#v)", entries[0].Request, entries[0].Request)
	}
	if reqMap["password"] != "***REDACTED***" || reqMap["api_key"] != "***REDACTED***" || reqMap["safe"] != "keep-me" {
		t.Fatalf("unexpected redacted request map: %#v", reqMap)
	}
	respMap, ok := entries[0].Response.(map[string]any)
	if !ok || respMap["access_token"] != "***REDACTED***" {
		t.Fatalf("unexpected redacted response map: %#v", entries[0].Response)
	}
}

func TestMemBusServePacketsCloseAndRequeueOrdering(t *testing.T) {
	t.Parallel()

	// 1. ServePackets must exit promptly on broker.Close even while ctx remains open.
	broker := argostest.NewMemBusBroker()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- broker.ServePackets(ctx, func(context.Context, transport.PacketStream) {})
	}()

	if err := broker.WaitSubscriber(ctx, "*"); err != nil {
		t.Fatalf("WaitSubscriber failed: %v", err)
	}
	if err := broker.Close(context.Background()); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("ServePackets returned unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("ServePackets did not return promptly after broker.Close")
	}

	// 2. Concurrent consumer observing a requeued packet must already see NackedCount() == 1.
	requeueBroker := argostest.NewMemBusBroker()
	defer requeueBroker.Close(context.Background())

	sub := requeueBroker.Subscribe(t.Context(), "orders.retry", "g1")
	defer sub.Close()

	if err := requeueBroker.Publish(t.Context(), "orders.retry", &transport.Packet{Payload: []byte("job-1")}); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		p1, err := sub.ReadPacket(t.Context())
		if err != nil {
			done <- err
			return
		}
		go func() {
			_ = p1.Delivery.Nack(t.Context(), message.NackOptions{Requeue: true})
		}()
		p2, err := sub.ReadPacket(t.Context())
		if err != nil {
			done <- err
			return
		}
		if got := requeueBroker.NackedCount(); got != 1 {
			done <- errors.Newf(errors.CodeInternal, "expected NackedCount=1 upon requeue delivery, got %d", got)
			return
		}
		done <- p2.Delivery.Ack(t.Context())
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("requeue ordering check failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for requeued delivery")
	}
}

func TestMemPipeStopAcceptKeepsActiveStreamsAliveUntilClose(t *testing.T) {
	t.Parallel()

	t.Run("ActiveStreamSurvivesStopAcceptUntilClose", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			mp := argostest.NewMemPipeTransport()
			var _ transport.AcceptStopper = mp

			ctx := t.Context()
			accepted := make(chan struct{})
			afterStopAccept := make(chan struct{})
			streamCanceled := make(chan struct{})
			serveErr := make(chan error, 1)

			go func() {
				serveErr <- mp.Serve(ctx, func(sCtx context.Context, bs transport.ByteStream) {
					defer bs.Close()
					if sCtx.Err() != nil || bs.Context().Err() != nil {
						t.Errorf("stream context unexpectedly canceled on accept: sCtx=%v bsCtx=%v", sCtx.Err(), bs.Context().Err())
						return
					}
					close(accepted)
					<-afterStopAccept
					if sCtx.Err() != nil || bs.Context().Err() != nil {
						t.Errorf("stream context canceled by StopAccept: sCtx=%v bsCtx=%v", sCtx.Err(), bs.Context().Err())
						return
					}
					data, err := io.ReadAll(bs.Reader())
					if err != nil {
						t.Errorf("server ReadAll after StopAccept failed: %v", err)
						return
					}
					if _, err := bs.Writer().Write(data); err != nil {
						t.Errorf("server Write after StopAccept failed: %v", err)
						return
					}
					_ = bs.CloseWrite()
					<-sCtx.Done()
					close(streamCanceled)
				})
			}()

			cliBS, err := mp.OpenByteStream(ctx, transport.Target{Address: mp.Addr()}, transport.StreamHead{Path: "/drain"})
			if err != nil {
				t.Fatalf("OpenByteStream failed: %v", err)
			}
			<-accepted

			// StopAccept must be idempotent and keep the accepted stream alive.
			if err := mp.StopAccept(ctx); err != nil {
				t.Fatalf("first StopAccept failed: %v", err)
			}
			if err := mp.StopAccept(ctx); err != nil {
				t.Fatalf("second StopAccept failed: %v", err)
			}

			// New streams must be rejected with CodeUnavailable after StopAccept.
			if _, err := mp.OpenByteStream(ctx, transport.Target{Address: mp.Addr()}, transport.StreamHead{Path: "/rejected"}); errors.CodeOf(err) != errors.CodeUnavailable {
				t.Fatalf("expected CodeUnavailable after StopAccept, got %v", err)
			}

			close(afterStopAccept)
			if _, err := cliBS.Writer().Write([]byte("ping")); err != nil {
				t.Fatalf("client Write after StopAccept failed: %v", err)
			}
			if err := cliBS.CloseWrite(); err != nil {
				t.Fatalf("client CloseWrite after StopAccept failed: %v", err)
			}
			got, err := io.ReadAll(cliBS.Reader())
			if err != nil {
				t.Fatalf("client ReadAll after StopAccept failed: %v", err)
			}
			if string(got) != "ping" {
				t.Fatalf("echo mismatch: got %q want %q", string(got), "ping")
			}

			synctest.Wait()
			select {
			case <-streamCanceled:
				t.Fatal("active stream context canceled before Close")
			default:
			}

			if err := mp.Close(ctx); err != nil {
				t.Fatalf("Close failed: %v", err)
			}
			<-streamCanceled
			_ = cliBS.Close()
			if err := <-serveErr; err != nil {
				t.Fatalf("Serve returned unexpected error: %v", err)
			}
		})
	})

	t.Run("UnacceptedBufferedStreamClosedOnStopAccept", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			mp := argostest.NewMemPipeTransport()
			defer mp.Close(context.Background())

			cliBS, err := mp.OpenByteStream(t.Context(), transport.Target{Address: mp.Addr()}, transport.StreamHead{Path: "/queued"})
			if err != nil {
				t.Fatalf("OpenByteStream failed: %v", err)
			}
			defer cliBS.Close()

			if err := mp.StopAccept(t.Context()); err != nil {
				t.Fatalf("StopAccept failed: %v", err)
			}

			n, err := cliBS.Reader().Read(make([]byte, 16))
			if n != 0 || err != io.EOF {
				t.Fatalf("expected unaccepted buffered stream to read io.EOF after StopAccept, got n=%d err=%v", n, err)
			}

			called := false
			if err := mp.Serve(t.Context(), func(context.Context, transport.ByteStream) {
				called = true
			}); err != nil {
				t.Fatalf("Serve after StopAccept failed: %v", err)
			}
			if called {
				t.Fatal("Serve invoked handler after StopAccept")
			}
		})
	})
}
