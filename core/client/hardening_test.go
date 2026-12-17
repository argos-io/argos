package client_test

import (
	"context"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/transport"
)

// blockingEOFOnCloseByteStream blocks in Read until Close() is called, then returns io.EOF
// (simulating an HTTP/TCP stream closed by context.AfterFunc on deadline expiry).
type blockingEOFOnCloseByteStream struct {
	head   transport.StreamHead
	closed chan struct{}
	once   sync.Once
}

func newBlockingEOFStream() *blockingEOFOnCloseByteStream {
	return &blockingEOFOnCloseByteStream{closed: make(chan struct{})}
}

func (b *blockingEOFOnCloseByteStream) Context() context.Context                              { return context.Background() }
func (b *blockingEOFOnCloseByteStream) Head() transport.StreamHead                            { return b.head }
func (b *blockingEOFOnCloseByteStream) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (b *blockingEOFOnCloseByteStream) Reader() io.Reader                                     { return b }
func (b *blockingEOFOnCloseByteStream) Writer() io.Writer                                     { return io.Discard }
func (b *blockingEOFOnCloseByteStream) Flush() error                                          { return nil }
func (b *blockingEOFOnCloseByteStream) Trailers() message.Metadata                            { return nil }
func (b *blockingEOFOnCloseByteStream) WriteTrailers(message.Metadata) error                  { return nil }
func (b *blockingEOFOnCloseByteStream) CloseWrite() error                                     { return nil }
func (b *blockingEOFOnCloseByteStream) Close() error {
	b.once.Do(func() { close(b.closed) })
	return nil
}
func (b *blockingEOFOnCloseByteStream) Read([]byte) (int, error) {
	<-b.closed
	return 0, io.EOF
}

type blockingByteClientTransport struct{}

func (blockingByteClientTransport) OpenByteStream(context.Context, transport.Target, transport.StreamHead) (transport.ByteStream, error) {
	return newBlockingEOFStream(), nil
}
func (blockingByteClientTransport) OpenPacketStream(context.Context, transport.Target, transport.StreamHead) (transport.PacketStream, error) {
	return nil, errors.New(errors.CodeUnimplemented, "unused")
}
func (blockingByteClientTransport) IsSingleSession() bool       { return false }
func (blockingByteClientTransport) Close(context.Context) error { return nil }

type dummyFramer struct{}

func (dummyFramer) Name() string { return "dummy" }
func (dummyFramer) ReadPacket(r io.Reader, _ int) (*transport.Packet, error) {
	var buf [1]byte
	_, err := r.Read(buf[:])
	return nil, err
}
func (dummyFramer) WritePacket(io.Writer, *transport.Packet, int) error { return nil }

type dummyCodec struct{}

func (dummyCodec) Name() string { return "dummy" }
func (dummyCodec) DecodeRequest(context.Context, transport.PacketStream, *transport.Packet, contract.OperationLookup, *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	return &message.Envelope{}, nil, nil
}
func (dummyCodec) EncodeResponse(context.Context, *message.Envelope, error, *contract.OperationSpec, *codec.Registry) (*transport.Packet, error) {
	return &transport.Packet{}, nil
}
func (dummyCodec) EncodeRequest(context.Context, *message.Envelope, *contract.OperationSpec, *codec.Registry) (*transport.Packet, error) {
	return &transport.Packet{Payload: []byte("req")}, nil
}
func (dummyCodec) DecodeResponse(context.Context, transport.PacketStream, *transport.Packet, *contract.OperationSpec, *codec.Registry) (*message.Envelope, error) {
	return &message.Envelope{}, nil
}

type dummyFramedProto struct{}

func (dummyFramedProto) Name() string                            { return "dummy" }
func (dummyFramedProto) Match(transport.StreamHead) bool         { return true }
func (dummyFramedProto) NewFramer() transport.Framer             { return dummyFramer{} }
func (dummyFramedProto) Codec() codec.EnvelopeCodec              { return dummyCodec{} }
func (dummyFramedProto) CodecRegistry() *codec.Registry          { return codec.NewRegistry() }
func (dummyFramedProto) Handshaker() protocol.Handshaker         { return nil }
func (dummyFramedProto) ControlHandler() protocol.ControlHandler { return nil }

func TestClientDoStreamDeadlineUnblocksAndNeverReturnsFalseEOF(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		cli := client.New(
			client.WithTarget("127.0.0.1:9999"),
			client.WithTransport(blockingByteClientTransport{}),
			client.WithProtocol(dummyFramedProto{}),
		)

		callerEnv := &message.Envelope{Service: "svc", Method: "Call"}
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		_, unaryErr := cli.Invoke(ctx, callerEnv, nil, client.WithMeta(message.Metadata{"x-k": []string{"v"}}))
		if errors.CodeOf(unaryErr) != errors.CodeDeadlineExceeded {
			t.Fatalf("expected CodeDeadlineExceeded on Invoke, got %v", unaryErr)
		}
		if callerEnv.Pattern != 0 || len(callerEnv.Meta) != 0 {
			t.Fatalf("Invoke mutated caller Envelope: %+v", callerEnv)
		}

		sCtx, sCancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer sCancel()
		var recvErr error
		err := cli.DoStream(sCtx, "svc", "Stream", nil, func(_ context.Context, s pipeline.Stream) error {
			_, recvErr = s.Recv()
			return recvErr
		})
		if errors.CodeOf(err) != errors.CodeDeadlineExceeded || errors.CodeOf(recvErr) != errors.CodeDeadlineExceeded {
			t.Fatalf("DoStream must unblock with CodeDeadlineExceeded (not false io.EOF), got err=%v recvErr=%v", err, recvErr)
		}
	})
}
