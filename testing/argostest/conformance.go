package argostest

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/protocol/binmeta"
	"github.com/argos-io/argos/core/transport"
)

// ByteTransportFactory creates an isolated ServerTransport, ClientTransport, Target, and cleanup hook.
type ByteTransportFactory func(t *testing.T) (transport.ServerTransport, transport.ClientTransport, transport.Target, func())

// VerifyByteTransport runs the Argos conformance test suite against any ByteStream transport plugin.
func VerifyByteTransport(t *testing.T, factory ByteTransportFactory) {
	t.Helper()

	t.Run("EchoAndHalfClose", func(t *testing.T) {
		srv, cli, target, cleanup := factory(t)
		defer cleanup()

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		var srvWG sync.WaitGroup
		srvWG.Add(1)
		go func() {
			defer srvWG.Done()
			_ = srv.Serve(ctx, func(sCtx context.Context, bs transport.ByteStream) {
				defer bs.Close()
				data, err := io.ReadAll(bs.Reader())
				if err != nil {
					return
				}
				_ = bs.WriteHead(sCtx, transport.StreamHead{
					Headers: message.Metadata{"x-srv-head": []string{"ok"}},
				})
				_, _ = bs.Writer().Write(bytes.ToUpper(data))
				_ = bs.Flush()
				_ = bs.WriteTrailers(message.Metadata{"x-srv-trailer": []string{"done"}})
				_ = bs.CloseWrite()
			})
		}()
		defer func() {
			cancel()
			_ = srv.Close(context.Background())
			srvWG.Wait()
		}()

		head := transport.StreamHead{
			Path:    "/conformance/Echo",
			Headers: message.Metadata{"x-cli": []string{"hello"}},
		}
		bs, err := cli.OpenByteStream(ctx, target, head)
		if err != nil {
			t.Fatalf("OpenByteStream failed: %v", err)
		}
		defer bs.Close()

		want := "argos-byte-stream-payload"
		if _, err := bs.Writer().Write([]byte(want)); err != nil {
			t.Fatalf("Write failed: %v", err)
		}
		if err := bs.Flush(); err != nil {
			t.Fatalf("Flush failed: %v", err)
		}
		if err := bs.CloseWrite(); err != nil {
			t.Fatalf("CloseWrite failed: %v", err)
		}

		got, err := io.ReadAll(bs.Reader())
		if err != nil {
			t.Fatalf("ReadAll failed: %v", err)
		}
		if string(got) != "ARGOS-BYTE-STREAM-PAYLOAD" {
			t.Fatalf("echo mismatch: got %q", string(got))
		}
		respHead := bs.Head()
		if gotHead := respHead.Headers.Get("x-srv-head"); gotHead != "" && gotHead != "ok" {
			t.Fatalf("response header x-srv-head mismatch: got %q want %q", gotHead, "ok")
		} else if (respHead.Scheme == "mem" || respHead.Scheme == "http" || respHead.Scheme == "https") && gotHead != "ok" {
			t.Fatalf("expected x-srv-head=ok on %s transport, got %q", respHead.Scheme, gotHead)
		}
		if gotTrl := bs.Trailers().Get("x-srv-trailer"); gotTrl != "" && gotTrl != "done" {
			t.Fatalf("response trailer x-srv-trailer mismatch: got %q want %q", gotTrl, "done")
		} else if respHead.Scheme == "mem" && gotTrl != "done" {
			t.Fatalf("expected x-srv-trailer=done on mem transport, got %q", gotTrl)
		}
	})

	runConcurrentEcho := func(t *testing.T, workers int, pathPrefix string) {
		t.Helper()
		srv, cli, target, cleanup := factory(t)
		defer cleanup()

		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		var srvWG sync.WaitGroup
		srvWG.Add(1)
		go func() {
			defer srvWG.Done()
			_ = srv.Serve(ctx, func(_ context.Context, bs transport.ByteStream) {
				defer bs.Close()
				data, err := io.ReadAll(bs.Reader())
				if err != nil {
					return
				}
				_, _ = bs.Writer().Write(data)
				_ = bs.Flush()
				_ = bs.CloseWrite()
			})
		}()
		defer func() {
			cancel()
			_ = srv.Close(context.Background())
			srvWG.Wait()
		}()

		var workerWG sync.WaitGroup
		defer workerWG.Wait()
		workerWG.Add(workers)
		for i := range workers {
			go func(idx int) {
				defer workerWG.Done()
				bs, err := cli.OpenByteStream(ctx, target, transport.StreamHead{Path: pathPrefix})
				if err != nil {
					t.Errorf("worker %d OpenByteStream: %v", idx, err)
					return
				}
				defer bs.Close()
				msg := fmt.Sprintf("worker-%02d", idx)
				if _, err := bs.Writer().Write([]byte(msg)); err != nil {
					t.Errorf("worker %d Write: %v", idx, err)
					return
				}
				_ = bs.CloseWrite()
				got, err := io.ReadAll(bs.Reader())
				if err != nil {
					t.Errorf("worker %d ReadAll: %v", idx, err)
					return
				}
				if string(got) != msg {
					t.Errorf("worker %d got %q want %q", idx, string(got), msg)
				}
			}(i)
		}
	}

	t.Run("ConcurrentStreams", func(t *testing.T) {
		runConcurrentEcho(t, 10, "/conformance/Concurrent")
	})

	t.Run("ConcurrentStreamStress", func(t *testing.T) {
		runConcurrentEcho(t, 24, "/conformance/Stress")
	})
}

// PacketTransportFactory returns a broker/server+client PacketStream pair for conformance verification.
type PacketTransportFactory func(t *testing.T) (sub transport.PacketStream, pub transport.PacketStream, cleanup func())

// VerifyPacketTransport verifies PacketStream framing, delivery Ack/Nack/DeadLetter, and concurrency.
func VerifyPacketTransport(t *testing.T, factory PacketTransportFactory) {
	t.Helper()

	t.Run("PublishReceiveAndDelivery", func(t *testing.T) {
		sub, pub, cleanup := factory(t)
		defer cleanup()

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		pkt := &transport.Packet{
			Headers: message.Metadata{"ce-id": []string{"evt-1"}},
			Payload: []byte(`{"ok":true}`),
		}
		if err := pub.WritePacket(ctx, pkt); err != nil {
			t.Fatalf("WritePacket failed: %v", err)
		}

		got, err := sub.ReadPacket(ctx)
		if err != nil {
			t.Fatalf("ReadPacket failed: %v", err)
		}
		if string(got.Payload) != string(pkt.Payload) {
			t.Fatalf("payload mismatch: got %q want %q", got.Payload, pkt.Payload)
		}
		if got.Headers.Get("ce-id") != "evt-1" {
			t.Fatalf("header mismatch: got %q", got.Headers.Get("ce-id"))
		}
		if got.Delivery != nil {
			if err := got.Delivery.Extend(ctx, 10); err != nil {
				t.Fatalf("Delivery.Extend failed: %v", err)
			}
			if err := got.Delivery.Ack(ctx); err != nil {
				t.Fatalf("Delivery.Ack failed: %v", err)
			}
		}
	})

	t.Run("NackAndRequeue", func(t *testing.T) {
		sub, pub, cleanup := factory(t)
		defer cleanup()

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		pkt := &transport.Packet{
			Headers: message.Metadata{"ce-id": []string{"evt-nack"}},
			Payload: []byte(`{"step":"nack"}`),
		}
		if err := pub.WritePacket(ctx, pkt); err != nil {
			t.Fatalf("WritePacket failed: %v", err)
		}
		got1, err := sub.ReadPacket(ctx)
		if err != nil {
			t.Fatalf("ReadPacket 1 failed: %v", err)
		}
		if got1.Delivery == nil {
			t.Skip("transport does not attach Delivery handles")
		}
		if err := got1.Delivery.Nack(ctx, message.NackOptions{Requeue: true}); err != nil {
			if errors.CodeOf(err) == errors.CodeUnimplemented {
				t.Skipf("Nack(requeue) not implemented on this transport: %v", err)
			}
			t.Fatalf("Delivery.Nack(requeue) failed: %v", err)
		}
		got2, err := sub.ReadPacket(ctx)
		if err != nil {
			t.Fatalf("ReadPacket 2 (requeued) failed: %v", err)
		}
		if string(got2.Payload) != string(pkt.Payload) {
			t.Fatalf("requeued payload mismatch: got %q want %q", got2.Payload, pkt.Payload)
		}
		if got2.Delivery != nil {
			if err := got2.Delivery.Ack(ctx); err != nil {
				t.Fatalf("Delivery.Ack (requeued) failed: %v", err)
			}
		}
	})

	t.Run("DeadLetter", func(t *testing.T) {
		sub, pub, cleanup := factory(t)
		defer cleanup()

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		pkt := &transport.Packet{
			Headers: message.Metadata{"ce-id": []string{"evt-dlq"}},
			Payload: []byte(`{"step":"dlq"}`),
		}
		if err := pub.WritePacket(ctx, pkt); err != nil {
			t.Fatalf("WritePacket failed: %v", err)
		}
		got, err := sub.ReadPacket(ctx)
		if err != nil {
			t.Fatalf("ReadPacket failed: %v", err)
		}
		if got.Delivery == nil {
			t.Skip("transport does not attach Delivery handles")
		}
		err = got.Delivery.DeadLetter(ctx, errors.New(errors.CodeInvalidArgument, "conformance poison pill"))
		if err != nil {
			code := errors.CodeOf(err)
			if code == errors.CodeUnimplemented || code == errors.CodeFailedPrecondition {
				_ = got.Delivery.Nack(ctx, message.NackOptions{Requeue: false})
				t.Skipf("DeadLetter not configured/supported on this transport: %v", err)
			}
			t.Fatalf("Delivery.DeadLetter failed: %v", err)
		}
	})

	t.Run("ConcurrentPackets", func(t *testing.T) {
		sub, pub, cleanup := factory(t)
		defer cleanup()

		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		const count = 16
		var pubWG sync.WaitGroup
		defer func() {
			cancel()
			pubWG.Wait()
		}()
		pubWG.Add(count)
		for i := range count {
			go func(idx int) {
				defer pubWG.Done()
				id := fmt.Sprintf("evt-conc-%02d", idx)
				if err := pub.WritePacket(ctx, &transport.Packet{
					Headers: message.Metadata{"ce-id": []string{id}},
					Payload: []byte(id),
				}); err != nil {
					t.Errorf("WritePacket %d failed: %v", idx, err)
				}
			}(i)
		}

		seen := make(map[string]struct{}, count)
		for i := range count {
			got, err := sub.ReadPacket(ctx)
			if err != nil {
				t.Fatalf("ReadPacket %d failed: %v", i, err)
			}
			if got.Delivery != nil {
				if err := got.Delivery.Ack(ctx); err != nil {
					t.Fatalf("Delivery.Ack %d failed: %v", i, err)
				}
			}
			key := string(got.Payload)
			if _, dup := seen[key]; dup {
				t.Fatalf("duplicate packet received: %q", key)
			}
			seen[key] = struct{}{}
		}
		pubWG.Wait()
		if len(seen) != count {
			t.Fatalf("expected %d unique packets, got %d", count, len(seen))
		}
	})
}

// VerifyFramer runs the conformance suite against a transport.Framer including 1-byte split
// reading, truncated frame detection, and MaxRecvMsgSize / MaxSendMsgSize ResourceExhausted enforcement.
func VerifyFramer(t *testing.T, framer transport.Framer, payloads ...[]byte) {
	t.Helper()

	if len(payloads) == 0 {
		payloads = [][]byte{
			[]byte("hello argos"),
			bytes.Repeat([]byte{0xAB}, 1024),
		}
	}

	t.Run("RoundTripAndOneByteSplitRead", func(t *testing.T) {
		var wire bytes.Buffer
		for i, p := range payloads {
			pkt := &transport.Packet{
				Flags:   uint8(i % 4),
				Payload: p,
			}
			if err := framer.WritePacket(&wire, pkt, 1<<20); err != nil {
				t.Fatalf("WritePacket[%d] failed: %v", i, err)
			}
		}

		oneByteReader := &oneByteStepReader{r: bytes.NewReader(wire.Bytes())}
		for i, want := range payloads {
			got, err := framer.ReadPacket(oneByteReader, 1<<20)
			if err != nil {
				t.Fatalf("ReadPacket[%d] failed: %v", i, err)
			}
			if !bytes.Equal(got.Payload, want) {
				t.Fatalf("ReadPacket[%d] payload mismatch: got len=%d want len=%d", i, len(got.Payload), len(want))
			}
		}
		if _, err := framer.ReadPacket(oneByteReader, 1<<20); err != io.EOF {
			t.Fatalf("expected io.EOF after draining frames, got %v", err)
		}
	})

	t.Run("EnforcesMaxSizes", func(t *testing.T) {
		oversized := &transport.Packet{Payload: bytes.Repeat([]byte("x"), 256)}
		var sink bytes.Buffer
		err := framer.WritePacket(&sink, oversized, 64)
		if errors.CodeOf(err) != errors.CodeResourceExhausted {
			t.Fatalf("WritePacket expected CodeResourceExhausted, got %v", err)
		}

		// Encode a valid 256-byte frame, then attempt reading with maxBytes=64.
		var wire bytes.Buffer
		if err := framer.WritePacket(&wire, oversized, 1024); err != nil {
			t.Fatalf("WritePacket setup failed: %v", err)
		}
		_, err = framer.ReadPacket(bytes.NewReader(wire.Bytes()), 64)
		if errors.CodeOf(err) != errors.CodeResourceExhausted {
			t.Fatalf("ReadPacket expected CodeResourceExhausted, got %v", err)
		}
	})

	t.Run("TruncatedFrame", func(t *testing.T) {
		if framer.Name() == "sse" {
			t.Skip("SSE permits EOF-terminated partial events per EventSource spec")
		}
		var wire bytes.Buffer
		if err := framer.WritePacket(&wire, &transport.Packet{Payload: []byte("truncated-frame-payload")}, 1<<20); err != nil {
			t.Fatalf("WritePacket setup failed: %v", err)
		}
		raw := wire.Bytes()
		if len(raw) < 2 {
			t.Fatalf("encoded frame unexpectedly short: %d bytes", len(raw))
		}
		if _, err := framer.ReadPacket(bytes.NewReader(raw[:len(raw)-1]), 1<<20); errors.CodeOf(err) != errors.CodeDataLoss {
			t.Fatalf("truncated tail expected CodeDataLoss, got %v", err)
		}
		if len(raw) > 2 {
			if _, err := framer.ReadPacket(bytes.NewReader(raw[:1]), 1<<20); errors.CodeOf(err) != errors.CodeDataLoss {
				t.Fatalf("truncated header expected CodeDataLoss, got %v", err)
			}
		}
	})
}

// VerifyCodec verifies EnvelopeCodec request/response/error round-trips and -bin metadata handling.
func VerifyCodec(t *testing.T, proto protocol.Protocol, spec *contract.OperationSpec, reqEnv, respEnv *message.Envelope) {
	t.Helper()

	lookup := contract.NewRegistry()
	if err := lookup.Register(spec); err != nil {
		t.Fatalf("Register spec failed: %v", err)
	}
	reg := proto.CodecRegistry()
	c := proto.Codec()

	reqEnv = reqEnv.Clone()
	reqEnv.Meta = message.EnsureMetadata(reqEnv.Meta)
	binKey := "x-trace-bin"
	binVal := []byte{0x01, 0x02, 0xFE, 0xFF}
	reqEnv.Meta.Set(binKey, binmeta.EncodeValue(binVal))

	pkt, err := c.EncodeRequest(t.Context(), reqEnv, spec, reg)
	if err != nil {
		t.Fatalf("EncodeRequest failed: %v", err)
	}
	decodedReq, decodedSpec, err := c.DecodeRequest(t.Context(), nil, pkt, lookup, reg)
	if err != nil {
		t.Fatalf("DecodeRequest failed: %v", err)
	}
	if decodedSpec == nil || decodedSpec.Operation.FullMethod() != spec.Operation.FullMethod() {
		t.Fatalf("decoded spec mismatch: got %+v", decodedSpec)
	}
	if gotEnc := decodedReq.Meta.Get(binKey); gotEnc != "" {
		raw, decErr := binmeta.DecodeValue(gotEnc)
		if decErr != nil || !bytes.Equal(raw, binVal) {
			t.Fatalf("binary metadata mismatch: got %v err=%v", raw, decErr)
		}
	}

	respPkt, err := c.EncodeResponse(t.Context(), respEnv, nil, spec, reg)
	if err != nil {
		t.Fatalf("EncodeResponse(ok) failed: %v", err)
	}
	decodedResp, err := c.DecodeResponse(t.Context(), nil, respPkt, spec, reg)
	if err != nil {
		t.Fatalf("DecodeResponse(ok) failed: %v", err)
	}
	if decodedResp == nil {
		t.Fatalf("DecodeResponse returned nil envelope")
	}

	wantErr := errors.New(errors.CodeInvalidArgument, "bad input").
		WithRemediation("Provide a valid positive ID.")
	errPkt, err := c.EncodeResponse(t.Context(), nil, wantErr, spec, reg)
	if err != nil {
		t.Fatalf("EncodeResponse(err) failed: %v", err)
	}
	_, decErr := c.DecodeResponse(t.Context(), nil, errPkt, spec, reg)
	if errors.CodeOf(decErr) != errors.CodeInvalidArgument {
		t.Fatalf("expected CodeInvalidArgument, got %v", decErr)
	}
}

// VerifySerializer runs round-trip and metadata conformance assertions against a codec.Serializer.
func VerifySerializer(t *testing.T, ser codec.Serializer, sample any, newTarget func() any, assertDecoded ...func(t *testing.T, got any)) {
	t.Helper()

	if ser.Name() == "" {
		t.Fatalf("Serializer.Name() must be non-empty")
	}
	if ser.ContentType() == "" {
		t.Fatalf("Serializer.ContentType() must be non-empty")
	}

	t.Run("MarshalUnmarshalRoundTrip", func(t *testing.T) {
		raw, err := ser.Marshal(sample)
		if err != nil {
			t.Fatalf("Marshal failed: %v", err)
		}
		dst := newTarget()
		if err := ser.Unmarshal(raw, dst); err != nil {
			t.Fatalf("Unmarshal failed: %v", err)
		}
		for _, fn := range assertDecoded {
			if fn != nil {
				fn(t, dst)
			}
		}
		raw2, err := ser.Marshal(dst)
		if err != nil {
			t.Fatalf("re-Marshal failed: %v", err)
		}
		dst2 := newTarget()
		if err := ser.Unmarshal(raw2, dst2); err != nil {
			t.Fatalf("re-Unmarshal failed: %v", err)
		}
		for _, fn := range assertDecoded {
			if fn != nil {
				fn(t, dst2)
			}
		}
	})
}

// VerifyCompressor runs round-trip and MaxDecompressedSize ResourceExhausted assertions against a codec.Compressor.
func VerifyCompressor(t *testing.T, comp codec.Compressor) {
	t.Helper()

	if comp.Name() == "" {
		t.Fatalf("Compressor.Name() must be non-empty")
	}

	t.Run("RoundTrip", func(t *testing.T) {
		for _, orig := range [][]byte{
			{},
			[]byte("hello-argos-compressor"),
			bytes.Repeat([]byte("argos-conformance-frame-"), 256),
		} {
			compressed, err := comp.Compress(orig)
			if err != nil {
				t.Fatalf("Compress(len=%d) failed: %v", len(orig), err)
			}
			got, err := comp.Decompress(compressed, 1<<20)
			if err != nil {
				t.Fatalf("Decompress(len=%d) failed: %v", len(orig), err)
			}
			if !bytes.Equal(got, orig) {
				t.Fatalf("Decompress mismatch: got len=%d want len=%d", len(got), len(orig))
			}
		}
	})

	t.Run("EnforcesMaxDecompressedSize", func(t *testing.T) {
		orig := bytes.Repeat([]byte("compressible-payload-"), 64)
		compressed, err := comp.Compress(orig)
		if err != nil {
			t.Fatalf("Compress setup failed: %v", err)
		}
		_, err = comp.Decompress(compressed, 64)
		if errors.CodeOf(err) != errors.CodeResourceExhausted {
			t.Fatalf("expected CodeResourceExhausted when exceeding maxDecompressedBytes, got %v", err)
		}
	})
}

type oneByteStepReader struct {
	r io.Reader
}

func (o *oneByteStepReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return o.r.Read(p[:1])
}

// VerifyDeferredDelivery checks a OneWay handoff from a live transport.
// The handler must send its reserved handle to handoff and return successfully.
func VerifyDeferredDelivery(t *testing.T, handoff <-chan message.DeferredDelivery) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var d message.DeferredDelivery
	select {
	case d = <-handoff:
	case <-ctx.Done():
		t.Fatal("no delivery handed off")
	}
	if d == nil {
		t.Fatal("nil handoff")
	}
	if err := d.WaitReady(ctx); err != nil {
		t.Fatalf("activate: %v", err)
	}
	if err := d.Extend(ctx, 1); err != nil {
		t.Fatalf("extend: %v", err)
	}
	if err := d.Ack(ctx); err != nil {
		t.Fatalf("deferred ack: %v", err)
	}
	select {
	case <-d.Done():
	case <-ctx.Done():
		t.Fatal("ack did not end handoff")
	}
	if err := d.Ack(ctx); err != nil {
		t.Fatalf("repeat ack: %v", err)
	}
	if err := d.Nack(ctx, message.NackOptions{Requeue: true}); errors.CodeOf(err) != errors.CodeFailedPrecondition {
		t.Fatalf("conflicting nack: %v", err)
	}
}
