package bench_test

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/plugin/std/codec/binary"
	"github.com/argos-io/argos/plugin/std/governance/breaker"
	"github.com/argos-io/argos/plugin/std/governance/hedging"
	"github.com/argos-io/argos/plugin/std/governance/retry"
	"github.com/argos-io/argos/plugin/std/security/redact"
	"github.com/argos-io/argos/testing/argostest"
)

func TestChaosRetryBreakerHedgingAndNonIdempotentSafety(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		// 1. Idempotent retry recovers on 3rd attempt after 2 injected transient failures.
		var retryCalls atomic.Int32
		faulty := argostest.NewFaultInterceptor(argostest.FaultRule{
			Service:   "orders.v1.OrderService",
			Method:    "GetOrder",
			Err:       errors.New(errors.CodeUnavailable, "transient overload").WithRetryable(true),
			FailFirst: 2,
		})
		retryHandler := retry.ClientInterceptor(retry.Policy{
			MaxAttempts:    4,
			InitialBackoff: 10 * time.Millisecond,
			MaxBackoff:     50 * time.Millisecond,
			JitterFraction: 0,
		}).WrapUnary(faulty.WrapUnary(func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
			retryCalls.Add(1)
			return &message.Envelope{Service: req.Service, Method: req.Method, Body: "ok"}, nil
		}))

		envGet := &message.Envelope{Service: "orders.v1.OrderService", Method: "GetOrder", Pattern: message.PatternUnary}
		resp, err := retryHandler(client.ContextWithIdempotent(t.Context(), true), envGet)
		if err != nil || resp == nil || resp.Body != "ok" {
			t.Fatalf("idempotent retry failed: resp=%+v err=%v", resp, err)
		}
		if retryCalls.Load() != 1 {
			t.Fatalf("expected terminal handler invoked once after 2 fault short-circuits, got %d", retryCalls.Load())
		}

		// 2. Non-idempotent calls MUST run strictly 1 attempt under both retry and hedging.
		var nonIdempRetryAttempts atomic.Int32
		nonIdempRetry := retry.ClientInterceptor(retry.Policy{
			MaxAttempts:    5,
			InitialBackoff: 5 * time.Millisecond,
		}).WrapUnary(func(_ context.Context, _ *message.Envelope) (*message.Envelope, error) {
			nonIdempRetryAttempts.Add(1)
			return nil, errors.New(errors.CodeUnavailable, "down").WithRetryable(true)
		})
		if _, err := nonIdempRetry(client.ContextWithIdempotent(t.Context(), false), envGet); errors.CodeOf(err) != errors.CodeUnavailable {
			t.Fatalf("expected CodeUnavailable, got %v", err)
		}
		if nonIdempRetryAttempts.Load() != 1 {
			t.Fatalf("non-idempotent call retried %d times, want strictly 1", nonIdempRetryAttempts.Load())
		}

		var nonIdempHedgeAttempts atomic.Int32
		nonIdempHedge := hedging.ClientInterceptor(hedging.Policy{
			MaxAttempts: 3,
			Delay:       5 * time.Millisecond,
		}).WrapUnary(func(_ context.Context, _ *message.Envelope) (*message.Envelope, error) {
			nonIdempHedgeAttempts.Add(1)
			return nil, errors.New(errors.CodeUnavailable, "down").WithRetryable(true)
		})
		if _, err := nonIdempHedge(client.ContextWithIdempotent(t.Context(), false), envGet); errors.CodeOf(err) != errors.CodeUnavailable {
			t.Fatalf("expected CodeUnavailable, got %v", err)
		}
		if nonIdempHedgeAttempts.Load() != 1 {
			t.Fatalf("non-idempotent call hedged %d times, want strictly 1", nonIdempHedgeAttempts.Load())
		}

		// 3. Circuit Breaker trips to StateOpen on repeated failures, short-circuits, and recovers after OpenTimeout.
		cb := breaker.New(breaker.Policy{
			Window:            5 * time.Second,
			MinRequests:       3,
			FailureRatio:      0.5,
			OpenTimeout:       2 * time.Second,
			HalfOpenMaxProbes: 1,
		})
		var upstreamHealthy atomic.Bool
		var cbBackendCalls atomic.Int32
		cbHandler := cb.Interceptor().WrapUnary(func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
			cbBackendCalls.Add(1)
			if !upstreamHealthy.Load() {
				return nil, errors.New(errors.CodeUnavailable, "backend down")
			}
			return &message.Envelope{Service: req.Service, Method: req.Method, Body: "recovered"}, nil
		})
		envPay := &message.Envelope{Service: "orders.v1.OrderService", Method: "Pay"}
		for range 3 {
			_, _ = cbHandler(t.Context(), envPay)
		}
		if st := cb.StateOf("orders.v1.OrderService/Pay"); st != breaker.StateOpen {
			t.Fatalf("expected breaker StateOpen after 3 failures, got %s", st)
		}
		callsBeforeShortCircuit := cbBackendCalls.Load()
		if _, err := cbHandler(t.Context(), envPay); errors.CodeOf(err) != errors.CodeUnavailable {
			t.Fatalf("expected open-circuit fast-fail CodeUnavailable, got %v", err)
		}
		if cbBackendCalls.Load() != callsBeforeShortCircuit {
			t.Fatalf("open circuit called backend unexpectedly (%d -> %d)", callsBeforeShortCircuit, cbBackendCalls.Load())
		}

		time.Sleep(2 * time.Second)
		upstreamHealthy.Store(true)
		probeResp, err := cbHandler(t.Context(), envPay)
		if err != nil || probeResp.Body != "recovered" {
			t.Fatalf("half-open recovery probe failed: resp=%+v err=%v", probeResp, err)
		}
		if st := cb.StateOf("orders.v1.OrderService/Pay"); st != breaker.StateClosed {
			t.Fatalf("expected breaker StateClosed after probe success, got %s", st)
		}

		// 4. Speculative hedging spawns 2nd attempt after Delay when 1st stalls, cancels 1st attempt ctx.
		var hedgeCount atomic.Int32
		var firstCanceled atomic.Bool
		hedgeHandler := hedging.ClientInterceptor(hedging.Policy{
			MaxAttempts: 2,
			Delay:       50 * time.Millisecond,
		}).WrapUnary(func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
			attempt := hedgeCount.Add(1)
			if attempt == 1 {
				<-ctx.Done()
				firstCanceled.Store(true)
				return nil, errors.From(ctx.Err())
			}
			return &message.Envelope{Service: req.Service, Method: req.Method, Body: "fast-hedged"}, nil
		})
		hedgeResp, err := hedgeHandler(client.ContextWithIdempotent(t.Context(), true), envGet)
		if err != nil || hedgeResp.Body != "fast-hedged" {
			t.Fatalf("hedging call failed: resp=%+v err=%v", hedgeResp, err)
		}
		synctest.Wait()
		if !firstCanceled.Load() {
			t.Fatalf("expected losing slow hedge attempt to observe ctx cancellation")
		}
	})
}

func TestChaosRecordReplayAndZeroPIILeakage(t *testing.T) {
	t.Parallel()

	var recordBuf bytes.Buffer
	redactor := redact.NewRedactor("password", "ssn")
	rec := argostest.NewRecordInterceptor(&recordBuf, redactor, map[string][]string{
		"billing.v1.BillingService/Charge": {"card_number", "cvv"},
	})

	handler := rec.WrapUnary(func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
		return &message.Envelope{
			Service: req.Service,
			Method:  req.Method,
			Pattern: message.PatternUnary,
			Body: map[string]any{
				"charge_id": "chg-42",
				"password":  "hunter2",
				"amount":    4200,
			},
		}, nil
	})

	secrets := []string{
		"super-secret-jwt-token",
		"ak_live_987654",
		"hunter2",
		"123-45-6789",
		"4111111111111111",
		"cvv-999",
	}

	_, err := handler(t.Context(), &message.Envelope{
		Service: "billing.v1.BillingService",
		Method:  "Charge",
		Pattern: message.PatternUnary,
		Meta: message.Metadata{
			"authorization": {"Bearer " + secrets[0]},
			"x-api-key":     {secrets[1]},
			"x-trace-id":    {"tr-001"},
		},
		Body: map[string]any{
			"password":    secrets[2],
			"ssn":         secrets[3],
			"card_number": secrets[4],
			"cvv":         secrets[5],
			"amount":      4200,
		},
	})
	if err != nil {
		t.Fatalf("recorded call failed: %v", err)
	}

	recorded := recordBuf.String()
	for _, secret := range secrets {
		if strings.Contains(recorded, secret) {
			t.Fatalf("PII secret %q leaked into NDJSON recording: %s", secret, recorded)
		}
	}
	if !strings.Contains(recorded, redact.Mask) {
		t.Fatalf("expected redaction mask %q in recording: %s", redact.Mask, recorded)
	}

	entries, err := argostest.LoadRecordings(strings.NewReader(recorded))
	if err != nil {
		t.Fatalf("LoadRecordings failed: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected 1 recording entry, got %d", len(entries))
	}

	replayer := argostest.ReplayHandler(entries)
	replayed, err := replayer(t.Context(), &message.Envelope{
		Service: "billing.v1.BillingService",
		Method:  "Charge",
		Pattern: message.PatternUnary,
	})
	if err != nil {
		t.Fatalf("ReplayHandler failed: %v", err)
	}
	respMap, ok := replayed.Body.(map[string]any)
	if !ok || respMap["charge_id"] != "chg-42" || respMap["password"] != redact.Mask {
		t.Fatalf("unexpected replayed response: %#v", replayed.Body)
	}
}

func TestChaosMemPipeConcurrentLoadAndDrainNoLeak(t *testing.T) {
	t.Parallel()

	pipe := argostest.NewMemPipeTransport(argostest.WithPipeLatency(500 * time.Microsecond))
	srv := server.New(
		server.WithTransports(pipe),
		server.WithProtocols(binary.NewProtocol()),
	)

	var inFlight atomic.Int32
	var completed atomic.Int32
	entered := make(chan struct{}, 64)
	release := make(chan struct{})

	op := &contract.Operation{
		Service: "chaos.v1.LoadService",
		Name:    "Echo",
		Pattern: contract.PatternUnary,
	}
	if err := server.RegisterTypedUnary(srv, op, func(_ context.Context, req *benchEchoReq) (*benchEchoResp, error) {
		inFlight.Add(1)
		defer inFlight.Add(-1)
		entered <- struct{}{}
		<-release
		completed.Add(1)
		return &benchEchoResp{Message: req.Message}, nil
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ctx) }()

	cli := client.New(
		client.WithTarget(pipe.Addr()),
		client.WithTransport(pipe),
		client.WithProtocol(binary.NewProtocol()),
	)

	const workers = 16
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			msg := "worker-" + string(rune('a'+id))
			resp, err := client.Call[benchEchoReq, benchEchoResp](ctx, cli, op.Service, op.Name, &benchEchoReq{Message: msg})
			if err != nil {
				errs <- err
				return
			}
			if resp.Message != msg {
				errs <- errors.Newf(errors.CodeDataLoss, "corrupted payload: want %q got %q", msg, resp.Message)
			}
		}(i)
	}

	// Wait until all 16 concurrent RPCs are actively executing inside the server handler.
	for range workers {
		<-entered
	}

	// Start lossless Drain while requests are blocked in-flight, then unblock handlers.
	drainDone := make(chan error, 1)
	drainCtx, drainCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer drainCancel()
	go func() { drainDone <- srv.Drain(drainCtx) }()

	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent RPC failed under drain: %v", err)
	}

	if err := <-drainDone; err != nil {
		t.Fatalf("srv.Drain returned error: %v", err)
	}
	cancel()
	if err := <-serveErr; err != nil {
		t.Fatalf("srv.Serve exited with error: %v", err)
	}
	if inFlight.Load() != 0 {
		t.Fatalf("expected 0 in-flight calls after drain, got %d", inFlight.Load())
	}
	if completed.Load() != workers {
		t.Fatalf("expected all %d accepted calls to complete cleanly, got %d", workers, completed.Load())
	}
}
