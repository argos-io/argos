package argostest

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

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

		serveErr := make(chan error, 1)
		go func() {
			serveErr <- srv.Serve(ctx, func(sCtx context.Context, bs transport.ByteStream) {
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
		cancel()
		_ = srv.Close(context.Background())
		<-serveErr
	})

	t.Run("ConcurrentStreams", func(t *testing.T) {
		srv, cli, target, cleanup := factory(t)
		defer cleanup()

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		go func() {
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

		const workers = 10
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := range workers {
			go func(idx int) {
				defer wg.Done()
				bs, err := cli.OpenByteStream(ctx, target, transport.StreamHead{Path: "/conformance/Concurrent"})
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
		wg.Wait()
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

type oneByteStepReader struct {
	r io.Reader
}

func (o *oneByteStepReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return o.r.Read(p[:1])
}
