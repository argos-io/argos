package binary_test

import (
	"context"
	stdbinary "encoding/binary"
	"encoding/json"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/codec/binary"
	"github.com/argos-io/argos/plugin/framer/lengthprefixed"
	"github.com/argos-io/argos/testing/argostest"
)

func buildARG1Frame(ftype, flags uint8, sid uint64, hdr any, payload []byte) []byte {
	var hdrBytes []byte
	if hdr != nil {
		hdrBytes, _ = json.Marshal(hdr)
	}
	out := make([]byte, 19+len(hdrBytes)+len(payload))
	copy(out[0:4], "ARG1")
	out[4] = 1
	out[5] = ftype
	out[6] = flags
	stdbinary.BigEndian.PutUint64(out[7:15], sid)
	stdbinary.BigEndian.PutUint32(out[15:19], uint32(len(hdrBytes)))
	copy(out[19:19+len(hdrBytes)], hdrBytes)
	copy(out[19+len(hdrBytes):], payload)
	return out
}

type binaryStubPS struct {
	head transport.StreamHead
}

func (s *binaryStubPS) Context() context.Context                              { return context.Background() }
func (s *binaryStubPS) Head() transport.StreamHead                            { return s.head }
func (s *binaryStubPS) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (s *binaryStubPS) ReadPacket(context.Context) (*transport.Packet, error) { return nil, io.EOF }
func (s *binaryStubPS) WritePacket(context.Context, *transport.Packet) error  { return nil }
func (s *binaryStubPS) Trailers() message.Metadata                            { return nil }
func (s *binaryStubPS) WriteTrailers(message.Metadata) error                  { return nil }
func (s *binaryStubPS) CloseWrite() error                                     { return nil }
func (s *binaryStubPS) Close() error                                          { return nil }

func TestBinaryWave3BRegressions(t *testing.T) {
	t.Parallel()

	p := binary.NewProtocol()
	c := p.Codec()
	reg := p.CodecRegistry()

	// 1. Reject _mcp in ResolveStreamHead and DecodeRequest.
	mcpPS := &binaryStubPS{head: transport.StreamHead{
		Attrs: map[string]string{"argos.bin.stream": "true", "argos.bin.service": "_mcp", "argos.bin.method": "tools/list"},
	}}
	if _, _, err := c.(codec.StreamHeadResolver).ResolveStreamHead(t.Context(), mcpPS, nil, reg); errors.CodeOf(err) != errors.CodeUnimplemented {
		t.Fatalf("ResolveStreamHead(_mcp): want UNIMPLEMENTED, got %v", err)
	}
	mcpFrame := buildARG1Frame(binary.FrameRequest, 0, 1, map[string]any{"service": "_mcp", "method": "tools/list", "serializer": "json"}, []byte(`{}`))
	if _, _, err := c.DecodeRequest(t.Context(), nil, &transport.Packet{Payload: mcpFrame}, nil, reg); errors.CodeOf(err) != errors.CodeUnimplemented {
		t.Fatalf("DecodeRequest(_mcp): want UNIMPLEMENTED, got %v", err)
	}

	// 2. No cross-connection "addr:remote->local" key in streamConnState.
	addrPS := &binaryStubPS{head: transport.StreamHead{
		Attrs: map[string]string{"remote_addr": "1.2.3.4:5", "local_addr": "6.7.8.9:0"},
	}}
	streamFrame := buildARG1Frame(binary.FrameStreamChunk, 0, 77, map[string]any{"service": "s", "method": "m", "serializer": "json"}, []byte(`{}`))
	if _, _, err := c.DecodeRequest(t.Context(), addrPS, &transport.Packet{Payload: streamFrame}, nil, reg); err != nil {
		t.Fatalf("DecodeRequest(addrPS): %v", err)
	}
	endPkt, err := c.(codec.StreamFinalizer).EncodeStreamEnd(t.Context(), addrPS, true, nil, nil, reg)
	if err != nil {
		t.Fatalf("EncodeStreamEnd: %v", err)
	}
	if gotSID := stdbinary.BigEndian.Uint64(endPkt.Payload[7:15]); gotSID != 0 {
		t.Fatalf("expected streamID=0 without mux conn id or correlation header, got %d", gotSID)
	}

	// 3. MuxServerTransport implements AcceptStopper.
	mp := argostest.NewMemPipeTransport()
	muxSrv := binary.WrapMuxServerTransport(mp)
	var _ transport.AcceptStopper = muxSrv

	// 4. Inline FramePing/FramePong, sid==0 & duplicate sid rejection, oneShotUnary cancel, Head().Clone(), and collateral abort.
	synctest.Test(t, func(t *testing.T) {
		pipe := argostest.NewMemPipeTransport()
		ms := binary.WrapMuxServerTransport(pipe)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		var onStreamCalls atomic.Int32
		unaryEntered := make(chan struct{}, 1)
		unaryCanceled := make(chan struct{}, 1)
		openEntered := make(chan struct{}, 1)
		openReadErr := make(chan error, 1)
		serveDone := make(chan struct{})
		go func() {
			defer close(serveDone)
			_ = ms.Serve(ctx, func(sCtx context.Context, bs transport.ByteStream) {
				onStreamCalls.Add(1)
				if bs.Head().Attrs["argos.bin.method"] == "Hold" {
					openEntered <- struct{}{}
					_, rerr := bs.Reader().Read(make([]byte, 32))
					openReadErr <- rerr
					return
				}
				unaryEntered <- struct{}{}
				<-sCtx.Done()
				unaryCanceled <- struct{}{}
			})
		}()

		rawBS, err := pipe.OpenByteStream(ctx, transport.Target{Address: pipe.Addr()}, transport.StreamHead{Scheme: "argos-bin"})
		if err != nil {
			t.Fatalf("OpenByteStream: %v", err)
		}
		defer rawBS.Close()
		ps := transport.Frame(rawBS, lengthprefixed.Framer{}, 1<<20, 1<<20)

		// Inline FramePing returns FramePong with FlagMuxServer; FramePong dropped; zero onStream calls!
		if err := ps.WritePacket(ctx, &transport.Packet{Payload: buildARG1Frame(binary.FramePing, 0, 10, nil, nil)}); err != nil {
			t.Fatalf("write Ping: %v", err)
		}
		if err := ps.WritePacket(ctx, &transport.Packet{Payload: buildARG1Frame(binary.FramePong, 0, 11, nil, nil)}); err != nil {
			t.Fatalf("write Pong: %v", err)
		}
		pongPkt, err := ps.ReadPacket(ctx)
		if err != nil || pongPkt.Payload[5] != binary.FramePong || pongPkt.Payload[6]&binary.FlagMuxServer == 0 {
			t.Fatalf("expected inline FramePong with FlagMuxServer, got pkt=%v err=%v", pongPkt, err)
		}
		synctest.Wait()
		if onStreamCalls.Load() != 0 {
			t.Fatalf("FramePing/FramePong spawned %d virtual streams, want 0", onStreamCalls.Load())
		}

		// FrameStreamOpen with sid==0 rejected with CodeInvalidArgument.
		_ = ps.WritePacket(ctx, &transport.Packet{Payload: buildARG1Frame(binary.FrameStreamOpen, 0, 0, map[string]any{"service": "s", "method": "Hold"}, nil)})
		rej0, err := ps.ReadPacket(ctx)
		if err != nil || rej0.Payload[5] != binary.FrameResponse {
			t.Fatalf("expected FrameResponse reject for sid=0, got pkt=%v err=%v", rej0, err)
		}
		var h0 map[string]any
		hdrLen0 := stdbinary.BigEndian.Uint32(rej0.Payload[15:19])
		_ = json.Unmarshal(rej0.Payload[19:19+hdrLen0], &h0)
		if h0["err_code"] != errors.CodeInvalidArgument.String() {
			t.Fatalf("sid=0 err_code=%v, want invalid_argument", h0["err_code"])
		}

		// FrameStreamOpen duplicate active sid rejected with CodeAlreadyExists.
		_ = ps.WritePacket(ctx, &transport.Packet{Payload: buildARG1Frame(binary.FrameStreamOpen, 0, 20, map[string]any{"service": "s", "method": "Hold"}, nil)})
		ack20, err := ps.ReadPacket(ctx)
		if err != nil || ack20.Payload[5] != binary.FrameStreamOpen {
			t.Fatalf("expected FrameStreamOpen ack for sid=20, got err=%v", err)
		}
		<-openEntered
		_ = ps.WritePacket(ctx, &transport.Packet{Payload: buildARG1Frame(binary.FrameStreamOpen, 0, 20, map[string]any{"service": "s", "method": "Hold"}, nil)})
		dup20, err := ps.ReadPacket(ctx)
		if err != nil || dup20.Payload[5] != binary.FrameResponse {
			t.Fatalf("expected reject for duplicate sid=20, got err=%v", err)
		}
		var hDup map[string]any
		hdrLenDup := stdbinary.BigEndian.Uint32(dup20.Payload[15:19])
		_ = json.Unmarshal(dup20.Payload[19:19+hdrLenDup], &hDup)
		if hDup["err_code"] != errors.CodeAlreadyExists.String() {
			t.Fatalf("duplicate sid=20 err_code=%v, want already_exists", hDup["err_code"])
		}

		// oneShotUnary canceled by FrameStreamCancel.
		_ = ps.WritePacket(ctx, &transport.Packet{Payload: buildARG1Frame(binary.FrameRequest, 0, 30, map[string]any{"service": "s", "method": "Wait"}, []byte(`{}`))})
		<-unaryEntered
		_ = ps.WritePacket(ctx, &transport.Packet{Payload: buildARG1Frame(binary.FrameStreamCancel, 0, 30, nil, nil)})
		<-unaryCanceled

		// muxPacketStream.Head() returns Clone().
		pipe2 := argostest.NewMemPipeTransport()
		go func() { _ = pipe2.Serve(ctx, func(context.Context, transport.ByteStream) {}) }()
		muxCli := binary.NewMuxClientTransport(pipe2)
		cliPS, err := muxCli.OpenPacketStream(ctx, transport.Target{Address: pipe2.Addr()}, transport.StreamHead{
			Headers: message.Metadata{"x-k": {"orig"}},
			Attrs:   map[string]string{"a": "orig"},
		})
		if err != nil {
			t.Fatalf("OpenPacketStream: %v", err)
		}
		hc := cliPS.Head()
		hc.Headers.Set("x-k", "mutated")
		hc.Attrs["a"] = "mutated"
		if cliPS.Head().Headers.Get("x-k") != "orig" || cliPS.Head().Attrs["a"] != "orig" {
			t.Fatalf("muxPacketStream.Head() did not return Clone()")
		}
		_ = cliPS.Close()
		_ = muxCli.Close(ctx)

		// Corrupt length triggers non-EOF read error -> collateral stream fails with retryable CodeUnavailable.
		_, _ = rawBS.Writer().Write([]byte{0xFF, 0xFF, 0xFF, 0xFF})
		rerr := <-openReadErr
		ae := errors.From(rerr)
		if ae.Code != errors.CodeUnavailable || !ae.Retryable {
			t.Fatalf("collateral mux stream on peer error: want retryable UNAVAILABLE, got %+v", ae)
		}

		_ = ms.StopAccept(ctx)
		cancel()
		<-serveDone
	})
}
