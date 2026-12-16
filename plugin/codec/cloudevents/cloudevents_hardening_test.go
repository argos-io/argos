package cloudevents_test

import (
	"context"
	"encoding/json"
	"regexp"
	"testing"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/codec/cloudevents"
)

// blockingStream is a PacketStream whose ReadPacket blocks until ctx is done
// and whose writes are discarded.
type blockingStream struct{}

func (blockingStream) Context() context.Context                              { return context.Background() }
func (blockingStream) Head() transport.StreamHead                            { return transport.StreamHead{} }
func (blockingStream) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (blockingStream) WritePacket(context.Context, *transport.Packet) error  { return nil }
func (blockingStream) Trailers() message.Metadata                            { return nil }
func (blockingStream) WriteTrailers(message.Metadata) error                  { return nil }
func (blockingStream) CloseWrite() error                                     { return nil }
func (blockingStream) Close() error                                          { return nil }
func (blockingStream) ReadPacket(ctx context.Context) (*transport.Packet, error) {
	<-ctx.Done()
	return nil, errors.From(ctx.Err())
}

func TestCloudEventIDsAreRandomUUIDs(t *testing.T) {
	t.Parallel()
	proto := cloudevents.NewProtocol("urn:argos:test", nil)
	uuidV4 := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	seen := map[string]bool{}
	for range 16 {
		pkt, err := proto.Codec().EncodeRequest(t.Context(), &message.Envelope{Service: "s", Method: "m"}, nil, proto.CodecRegistry())
		if err != nil {
			t.Fatalf("EncodeRequest: %v", err)
		}
		var ev cloudevents.Event
		if err := json.Unmarshal(pkt.Payload, &ev); err != nil {
			t.Fatalf("decode event: %v", err)
		}
		if !uuidV4.MatchString(ev.ID) || pkt.Headers.Get(cloudevents.HeaderID) != ev.ID {
			t.Fatalf("event id %q is not a random v4 UUID (header %q)", ev.ID, pkt.Headers.Get(cloudevents.HeaderID))
		}
		if seen[ev.ID] {
			t.Fatalf("duplicate event id %q", ev.ID)
		}
		seen[ev.ID] = true
	}
}

func TestCloudEventsNilGuards(t *testing.T) {
	t.Parallel()
	proto := cloudevents.NewProtocol("", nil)
	c := proto.Codec()
	if _, _, err := c.DecodeRequest(t.Context(), nil, nil, nil, nil); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("nil packet: want INVALID_ARGUMENT, got %v", err)
	}
	pkt, err := c.EncodeRequest(t.Context(), nil, nil, nil)
	if err != nil {
		t.Fatalf("EncodeRequest(nil env, nil reg): %v", err)
	}
	env, _, err := c.DecodeRequest(t.Context(), nil, pkt, nil, nil)
	if err != nil || env == nil {
		t.Fatalf("DecodeRequest with nil registry: env=%v err=%v", env, err)
	}
	if _, err := c.EncodeResponse(t.Context(), nil, errors.New(errors.CodeNotFound, "x"), nil, nil); err != nil {
		t.Fatalf("EncodeResponse(nil env): %v", err)
	}

	rr := cloudevents.NewRequestReplyClient(t.Context(), nil, nil, nil, "reply")
	defer rr.Close()
	if _, err := rr.Call(t.Context(), nil, nil); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("nil envelope: want INVALID_ARGUMENT, got %v", err)
	}
	if _, err := rr.Call(t.Context(), &message.Envelope{Service: "s", Method: "m"}, nil); errors.CodeOf(err) != errors.CodeFailedPrecondition {
		t.Fatalf("nil publish stream: want FAILED_PRECONDITION, got %v", err)
	}
}

func TestCloudEventsErrorReplyPreservesCodeAndRetryable(t *testing.T) {
	t.Parallel()
	proto := cloudevents.NewProtocol("urn:argos:test", nil)
	c := proto.Codec()
	pkt, err := c.EncodeResponse(t.Context(), &message.Envelope{}, errors.New(errors.CodeUnavailable, "busy").WithRetryable(true), nil, proto.CodecRegistry())
	if err != nil {
		t.Fatalf("EncodeResponse: %v", err)
	}
	_, err = c.DecodeResponse(t.Context(), nil, pkt, nil, proto.CodecRegistry())
	if errors.CodeOf(err) != errors.CodeUnavailable || !errors.IsRetryable(err) {
		t.Fatalf("want retryable UNAVAILABLE, got %v", err)
	}
}

func TestRequestReplyClientCloseStopsReader(t *testing.T) {
	t.Parallel()
	proto := cloudevents.NewProtocol("urn:argos:test", nil)
	// Parent ctx is never canceled: only Close may stop the reader.
	rr := cloudevents.NewRequestReplyClient(context.Background(), proto, blockingStream{}, blockingStream{}, "reply")

	errCh := make(chan error, 1)
	go func() {
		_, err := rr.Call(context.Background(), &message.Envelope{Service: "s", Method: "m"}, nil)
		errCh <- err
	}()

	rr.Close() // returns only once the reader goroutine has exited
	rr.Close() // idempotent
	if err := <-errCh; errors.CodeOf(err) != errors.CodeUnavailable {
		// The Call may also race Close and see the closed correlator; both
		// paths must surface UNAVAILABLE.
		t.Fatalf("pending call after Close: want UNAVAILABLE, got %v", err)
	}
	if _, err := rr.Call(context.Background(), &message.Envelope{Service: "s", Method: "m"}, nil); errors.CodeOf(err) != errors.CodeUnavailable {
		t.Fatalf("call after Close: want UNAVAILABLE, got %v", err)
	}
}
