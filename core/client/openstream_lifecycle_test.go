package client_test

import (
	"context"
	"io"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/transport"
)

type lifecyclePS struct {
	in     chan *transport.Packet
	closed chan struct{}
	once   sync.Once
}

func (p *lifecyclePS) Context() context.Context                              { return context.Background() }
func (p *lifecyclePS) Head() transport.StreamHead                            { return transport.StreamHead{} }
func (p *lifecyclePS) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (p *lifecyclePS) Trailers() message.Metadata                            { return nil }
func (p *lifecyclePS) WriteTrailers(message.Metadata) error                  { return nil }
func (p *lifecyclePS) CloseWrite() error                                     { return nil }
func (p *lifecyclePS) Close() error {
	p.once.Do(func() { close(p.closed) })
	return nil
}
func (p *lifecyclePS) WritePacket(context.Context, *transport.Packet) error { return nil }
func (p *lifecyclePS) ReadPacket(ctx context.Context) (*transport.Packet, error) {
	select {
	case pkt, ok := <-p.in:
		if !ok {
			return nil, io.EOF
		}
		return pkt, nil
	case <-p.closed:
		return nil, io.EOF
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type lifecycleTr struct{ ps *lifecyclePS }

func (t *lifecycleTr) OpenByteStream(context.Context, transport.Target, transport.StreamHead) (transport.ByteStream, error) {
	return nil, errors.New(errors.CodeUnimplemented, "packet only")
}
func (t *lifecycleTr) OpenPacketStream(context.Context, transport.Target, transport.StreamHead) (transport.PacketStream, error) {
	return t.ps, nil
}
func (t *lifecycleTr) IsSingleSession() bool       { return false }
func (t *lifecycleTr) Close(context.Context) error { return nil }

type staticReg struct{}

func (staticReg) Resolve(context.Context, string) ([]naming.Endpoint, error) {
	return []naming.Endpoint{{ID: "a", Address: "a:1"}}, nil
}
func (staticReg) Watch(context.Context, string) (<-chan naming.Event, error) { return nil, nil }

func newLifecycleClient(ps *lifecyclePS, chainDone chan<- struct{}) *client.Client {
	endFilter := pipeline.FilterSpec{
		Name: "end-observer",
		Interceptor: pipeline.FuncInterceptor{
			Stream: func(next pipeline.StreamHandler) pipeline.StreamHandler {
				return func(ctx context.Context, s pipeline.Stream) error {
					err := next(ctx, s)
					close(chainDone)
					return err
				}
			},
		},
	}
	return client.New(
		client.WithTarget("demo.Svc"),
		client.WithTransport(&lifecycleTr{ps: ps}),
		client.WithProtocol(cliTestProto{}),
		client.WithSelector(&naming.Selector{Registry: staticReg{}}),
		client.WithLogicalFilters(endFilter),
	)
}

func newLifecyclePS() *lifecyclePS {
	return &lifecyclePS{in: make(chan *transport.Packet, 4), closed: make(chan struct{})}
}

func TestOpenStreamFilterChainSpansStreamUntilClose(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ps := newLifecyclePS()
		chainDone := make(chan struct{})
		cli := newLifecycleClient(ps, chainDone)

		st, err := cli.OpenStream(t.Context(), "demo.Svc", "Chat", nil)
		if err != nil {
			t.Fatalf("OpenStream: %v", err)
		}
		synctest.Wait()
		select {
		case <-chainDone:
			t.Fatalf("filter chain must stay active while the stream is open")
		default:
		}
		ps.in <- &transport.Packet{Payload: []byte("hello")}
		if m, err := st.Recv(); err != nil || m.Body != "hello" {
			t.Fatalf("Recv = %+v, %v", m, err)
		}
		if err := client.CloseStream(st); err != nil {
			t.Fatalf("Close: %v", err)
		}
		select {
		case <-ps.closed:
		default:
			t.Fatalf("Close must close the underlying PacketStream")
		}
		select {
		case <-chainDone:
		default:
			t.Fatalf("Close must unwind the filter chain")
		}
		if err := client.CloseStream(st); err != nil {
			t.Fatalf("second Close must be a no-op, got %v", err)
		}
	})
}

func TestOpenStreamReleasedOnRecvEOF(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ps := newLifecyclePS()
		chainDone := make(chan struct{})
		cli := newLifecycleClient(ps, chainDone)

		st, err := cli.OpenStream(t.Context(), "demo.Svc", "Watch", nil)
		if err != nil {
			t.Fatalf("OpenStream: %v", err)
		}
		close(ps.in)
		if _, err := st.Recv(); err != io.EOF {
			t.Fatalf("Recv = %v, want io.EOF", err)
		}
		<-chainDone
		<-ps.closed
	})
}

func TestOpenStreamReleasedOnContextCancel(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ps := newLifecyclePS()
		chainDone := make(chan struct{})
		cli := newLifecycleClient(ps, chainDone)

		ctx, cancel := context.WithCancel(t.Context())
		if _, err := cli.OpenStream(ctx, "demo.Svc", "Chat", nil); err != nil {
			t.Fatalf("OpenStream: %v", err)
		}
		cancel()
		<-chainDone
		<-ps.closed
	})
}
