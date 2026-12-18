package server_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
)

type brokerDelivery struct {
	*mockDelivery
	revoked chan struct{}
}

func newBrokerDelivery() *brokerDelivery {
	return &brokerDelivery{newMockDelivery(false), make(chan struct{})}
}
func (d *brokerDelivery) DeferredSettlement() (<-chan struct{}, bool) { return d.revoked, true }

func runOneWay(t *testing.T, fn func(context.Context, *mqEvent) (*mqEmpty, error), opts ...server.Option) (*server.Server, func(message.Delivery), func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	tr := newMockMQTransport(ctx)
	srv := server.New(append([]server.Option{server.WithTransports(tr), server.WithProtocols(simpleOneWayProto{}), server.WithMaxConcurrentRequestsPerConn(1)}, opts...)...)
	if err := server.RegisterTypedUnary(srv, &contract.Operation{Service: "events.Order", Name: "Created", Pattern: contract.PatternOneWay}, fn); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx) }()
	<-tr.accepted
	return srv, func(d message.Delivery) {
			tr.stream.pkts <- &transport.Packet{Headers: message.Metadata{"x-method": {"Created"}}, Payload: []byte("{}"), Delivery: d}
		}, func() {
			cancel()
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
}

func deferredOption() server.Option {
	return server.WithDeferredDelivery(server.DeferredDeliveryOptions{MaxPending: 1, MaxWait: time.Minute, SettleTimeout: time.Second})
}

func TestDeferredDeliveryHandoff(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		handles := make(chan message.DeferredDelivery, 1)
		release := make(chan struct{})
		filter := pipeline.FuncInterceptor{Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, env *message.Envelope) (*message.Envelope, error) {
				resp, err := next(ctx, env)
				if err == nil {
					if _, e := env.Delivery.(message.DeferrableDelivery).DeferSettlement(); errors.CodeOf(e) != errors.CodeFailedPrecondition {
						t.Errorf("duplicate reserve: %v", e)
					}
					if e := env.Delivery.Ack(ctx); errors.CodeOf(e) != errors.CodeFailedPrecondition {
						t.Errorf("manual ack: %v", e)
					}
					<-release
				}
				return resp, err
			}
		}}
		srv, send, stop := runOneWay(t, func(ctx context.Context, _ *mqEvent) (*mqEmpty, error) {
			d, err := server.DeferDelivery(ctx)
			if err == nil {
				handles <- d
			}
			return nil, err
		}, deferredOption(), server.WithInterceptors(filter))
		defer stop()
		first := newBrokerDelivery()
		send(first)
		handle := <-handles
		if err := handle.Ack(t.Context()); errors.CodeOf(err) != errors.CodeFailedPrecondition {
			t.Fatalf("premature ack: %v", err)
		}
		ready := make(chan error, 1)
		go func() { ready <- handle.WaitReady(t.Context()) }()
		synctest.Wait()
		if len(ready) != 0 || first.count() != 0 {
			t.Fatal("activated before interceptor returned")
		}
		close(release)
		if err := <-ready; err != nil {
			t.Fatal(err)
		}
		// A pending handoff retains lifetime counters, not the concurrency slot.
		second := newBrokerDelivery()
		send(second)
		if got := <-second.settled; got.kind != "nack" || !got.requeue {
			t.Fatalf("capacity: %+v", got)
		}
		drained := make(chan error, 1)
		go func() { drained <- srv.Drain(t.Context()) }()
		synctest.Wait()
		if len(drained) != 0 || first.count() != 0 {
			t.Fatal("premature drain or settlement")
		}
		if err := handle.Extend(t.Context(), 1); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				if err := handle.Ack(t.Context()); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		if err := handle.Nack(t.Context(), message.NackOptions{}); errors.CodeOf(err) != errors.CodeFailedPrecondition {
			t.Fatalf("conflicting nack: %v", err)
		}
		<-handle.Done()
		if err := <-drained; err != nil {
			t.Fatal(err)
		}
		if first.count() != 1 || (<-first.settled).kind != "ack" {
			t.Fatal("expected exactly one ack")
		}
	})
}

func TestDeferredDeliveryFailurePaths(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"disabled", "unsupported", "filter error", "late error", "panic", "timeout", "drain timeout", "revoked"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				handles := make(chan message.DeferredDelivery, 1)
				opts := []server.Option{deferredOption()}
				if mode == "disabled" {
					opts = nil
				}
				if mode == "filter error" {
					opts = append(opts, server.WithInterceptors(pipeline.FuncInterceptor{Unary: func(next pipeline.Handler) pipeline.Handler {
						return func(ctx context.Context, env *message.Envelope) (*message.Envelope, error) {
							_, _ = next(ctx, env)
							return nil, errors.New(errors.CodeUnavailable, "retry").WithRetryable(true)
						}
					}}))
				}
				srv, send, stop := runOneWay(t, func(ctx context.Context, _ *mqEvent) (*mqEmpty, error) {
					d, err := server.DeferDelivery(ctx)
					if mode == "disabled" || mode == "unsupported" {
						if errors.CodeOf(err) != errors.CodeUnimplemented {
							t.Errorf("unsupported: %v", err)
						}
						return nil, nil
					}
					if err != nil {
						t.Error(err)
						return nil, err
					}
					handles <- d
					if mode == "late error" {
						<-d.Done()
						return nil, errors.New(errors.CodeUnavailable, "late failure").WithRetryable(true)
					}
					if mode == "panic" {
						panic("test")
					}
					return nil, nil
				}, opts...)
				defer stop()
				broker := newBrokerDelivery()
				if mode == "unsupported" {
					send(broker.mockDelivery)
				} else {
					send(broker)
				}
				if mode == "disabled" || mode == "unsupported" {
					if got := <-broker.settled; got.kind != "ack" {
						t.Fatal(got)
					}
					return
				}
				d := <-handles
				if mode == "late error" {
					if err := d.WaitReady(t.Context()); err == nil {
						t.Fatal("late failure activated worker")
					}
					synctest.Wait()
					if broker.count() != 0 {
						t.Fatal("late failure triggered settlement")
					}
					return
				}
				if mode == "filter error" || mode == "panic" {
					if err := d.WaitReady(t.Context()); err == nil {
						t.Fatal("failed chain activated worker")
					}
					got := <-broker.settled
					if mode == "filter error" && (!got.requeue || got.kind != "nack") || mode == "panic" && got.kind != "dlq" {
						t.Fatal(got)
					}
					return
				}
				if err := d.WaitReady(t.Context()); err != nil {
					t.Fatal(err)
				}
				switch mode {
				case "revoked":
					close(broker.revoked)
				case "drain timeout":
					ctx, cancel := context.WithTimeout(t.Context(), time.Second)
					defer cancel()
					if err := srv.Drain(ctx); errors.CodeOf(err) != errors.CodeDeadlineExceeded {
						t.Fatalf("drain: %v", err)
					}
				}
				<-d.Done()
				if err := d.Ack(t.Context()); err == nil || broker.count() != 0 {
					t.Fatalf("expired delivery settled: err=%v count=%d", err, broker.count())
				}
			})
		})
	}
}

type slowBroker struct {
	*brokerDelivery
	attempts int
}

func (b *slowBroker) Ack(ctx context.Context) error {
	b.attempts++
	if b.attempts == 1 {
		<-ctx.Done()
		return ctx.Err()
	}
	return b.mockDelivery.Ack(ctx)
}

func TestDeferredBrokerRetry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		handles := make(chan message.DeferredDelivery)
		_, send, stop := runOneWay(t, func(ctx context.Context, _ *mqEvent) (*mqEmpty, error) {
			d, err := server.DeferDelivery(ctx)
			handles <- d
			return nil, err
		}, deferredOption())
		defer stop()
		b := &slowBroker{brokerDelivery: newBrokerDelivery()}
		send(b)
		d := <-handles
		if err := d.WaitReady(t.Context()); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		if err := d.Ack(t.Context()); errors.CodeOf(err) != errors.CodeDeadlineExceeded || time.Since(start) != time.Second {
			t.Fatalf("attempt: %v", err)
		}
		if err := d.Nack(t.Context(), message.NackOptions{}); errors.CodeOf(err) != errors.CodeFailedPrecondition {
			t.Fatalf("switched action after ambiguous failure: %v", err)
		}
		if err := d.Ack(t.Context()); err != nil || b.count() != 1 {
			t.Fatalf("retry: %v", err)
		}
	})
}

func TestInvalidDeferredLimits(t *testing.T) {
	t.Parallel()
	s := server.New(server.WithDeferredDelivery(server.DeferredDeliveryOptions{}))
	if err := s.Serve(t.Context()); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("limits: %v", err)
	}
}

func TestDeferredCompetingDecisions(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		handles := make(chan message.DeferredDelivery, 1)
		_, send, stop := runOneWay(t, func(ctx context.Context, _ *mqEvent) (*mqEmpty, error) {
			d, err := server.DeferDelivery(ctx)
			handles <- d
			return nil, err
		}, deferredOption())
		defer stop()
		for range 8 {
			broker := newBrokerDelivery()
			send(broker)
			d := <-handles
			if d == nil {
				t.Fatal("handoff slot not released")
			}
			if err := d.WaitReady(t.Context()); err != nil {
				t.Fatal(err)
			}
			results := make(chan error, 2)
			start := make(chan struct{})
			go func() { <-start; results <- d.Ack(t.Context()) }()
			go func() { <-start; results <- d.Nack(t.Context(), message.NackOptions{Requeue: true}) }()
			close(start)
			a, b := <-results, <-results
			if a != nil {
				a, b = b, a
			}
			if a != nil || errors.CodeOf(b) != errors.CodeFailedPrecondition || broker.count() != 1 {
				t.Fatalf("decisions: %v, %v; broker calls=%d", a, b, broker.count())
			}
		}
	})
}
