package argostest_test

import (
	"bytes"
	"context"
	"encoding/json"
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
