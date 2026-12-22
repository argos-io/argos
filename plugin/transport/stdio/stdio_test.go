package stdio_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/framer/ndjson"
	"github.com/argos-io/argos/plugin/transport/stdio"
)

// TestStdioHeadPreservedAndCloseNoop verifies WriteHead does not clobber the
// inbound head and that stream Close is an idempotent no-op that never closes
// the underlying reader/writer (core/server may call it concurrently with Read
// on drain or handshake timeout).
func TestStdioHeadPreservedAndCloseNoop(t *testing.T) {
	t.Parallel()
	pr, pw := io.Pipe()
	defer pw.Close()
	var out bytes.Buffer
	srv := stdio.NewServer(pr, &out)
	err := srv.Serve(context.Background(), func(ctx context.Context, bs transport.ByteStream) {
		if err := bs.WriteHead(ctx, transport.StreamHead{Scheme: "other", Attrs: map[string]string{"status": "ok"}}); err != nil {
			t.Fatalf("WriteHead: %v", err)
		}
		if got := bs.Head().Scheme; got != "stdio" {
			t.Fatalf("inbound head clobbered: scheme=%q", got)
		}
		readDone := make(chan error, 1)
		go func() {
			buf := make([]byte, 1)
			_, err := bs.Reader().Read(buf)
			readDone <- err
		}()
		for range 2 {
			if err := bs.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}
		// The reader must still be usable after stream Close.
		if _, err := pw.Write([]byte("x")); err != nil {
			t.Fatalf("pipe write after Close: %v", err)
		}
		if err := <-readDone; err != nil {
			t.Fatalf("Read after Close: %v", err)
		}
		if _, err := bs.Writer().Write([]byte("y")); err != nil {
			t.Fatalf("Write after Close: %v", err)
		}
	})
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	if out.String() != "y" {
		t.Fatalf("unexpected output %q", out.String())
	}
}

// TestStdioServeAfterCloseReturns verifies Serve on a closed transport
// returns immediately without invoking the handler.
func TestStdioServeAfterCloseReturns(t *testing.T) {
	t.Parallel()
	srv := stdio.NewServer(bytes.NewReader(nil), io.Discard)
	if err := srv.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	called := false
	if err := srv.Serve(context.Background(), func(context.Context, transport.ByteStream) { called = true }); err != nil {
		t.Fatalf("Serve: %v", err)
	}
	if called {
		t.Fatalf("handler invoked on closed transport")
	}
}

type trackingCloser struct {
	io.ReadWriter
	closed atomic.Int32
}

func (c *trackingCloser) Close() error {
	c.closed.Add(1)
	return nil
}

func TestStdioClientConcurrentStreamSerializationAndClose(t *testing.T) {
	t.Parallel()

	const streams = 16
	var inBuf bytes.Buffer
	for i := range streams {
		fmt.Fprintf(&inBuf, `{"seq":%d,"payload":"frame-input-%03d"}`+"\n", i, i)
	}
	inTrack := &trackingCloser{ReadWriter: &inBuf}
	outTrack := &trackingCloser{ReadWriter: &bytes.Buffer{}}

	cli := stdio.NewClient(inTrack, outTrack)
	var (
		wg       sync.WaitGroup
		gotMu    sync.Mutex
		gotReads = make(map[string]bool)
	)
	wg.Add(streams)
	for i := range streams {
		go func(idx int) {
			defer wg.Done()
			bs, err := cli.OpenByteStream(t.Context(), transport.Target{}, transport.StreamHead{})
			if err != nil {
				t.Errorf("OpenByteStream[%d]: %v", idx, err)
				return
			}
			ps := transport.Frame(bs, ndjson.Framer{}, 4096, 4096)
			defer ps.Close()

			msg := fmt.Sprintf(`{"out":%d,"body":"concurrent-write-%03d"}`, idx, idx)
			if err := ps.WritePacket(t.Context(), &transport.Packet{Payload: []byte(msg)}); err != nil {
				t.Errorf("WritePacket[%d]: %v", idx, err)
				return
			}
			pkt, err := ps.ReadPacket(t.Context())
			if err != nil {
				t.Errorf("ReadPacket[%d]: %v", idx, err)
				return
			}
			gotMu.Lock()
			gotReads[string(pkt.Payload)] = true
			gotMu.Unlock()
		}(i)
	}
	wg.Wait()

	if len(gotReads) != streams {
		t.Fatalf("expected %d distinct un-interleaved input frames, got %d", streams, len(gotReads))
	}

	// Verify all written frames on outTrack decode cleanly without interleaving.
	writtenCount := 0
	for {
		pkt, err := (ndjson.Framer{}).ReadPacket(outTrack, 4096)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("corrupted output frame at %d: %v", writtenCount, err)
		}
		if len(pkt.Payload) == 0 || pkt.Payload[0] != '{' || pkt.Payload[len(pkt.Payload)-1] != '}' {
			t.Fatalf("interleaved output frame: %q", pkt.Payload)
		}
		writtenCount++
	}
	if writtenCount != streams {
		t.Fatalf("expected %d output frames, got %d", streams, writtenCount)
	}

	if err := cli.Close(context.Background()); err != nil {
		t.Fatalf("ClientTransport.Close: %v", err)
	}
	if inTrack.closed.Load() != 1 || outTrack.closed.Load() != 1 {
		t.Fatalf("expected non-std in/out closers closed once, got in=%d out=%d", inTrack.closed.Load(), outTrack.closed.Load())
	}

	// Std streams (Stdin/Stdout/Stderr) must never be closed by ClientTransport.Close.
	stdCli := stdio.NewClient(os.Stdin, os.Stderr)
	if err := stdCli.Close(context.Background()); err != nil {
		t.Fatalf("stdCli.Close: %v", err)
	}
}

type deadlineTrackingReader struct {
	r        io.Reader
	deadline atomic.Bool
	closed   atomic.Bool
}

func (d *deadlineTrackingReader) Read(p []byte) (int, error) { return d.r.Read(p) }
func (d *deadlineTrackingReader) Close() error {
	d.closed.Store(true)
	return nil
}
func (d *deadlineTrackingReader) SetReadDeadline(time.Time) error {
	d.deadline.Store(true)
	return nil
}

func TestStdioServerSharedMutexAndReadDeadline(t *testing.T) {
	t.Parallel()
	in := &deadlineTrackingReader{r: bytes.NewBufferString("{\"a\":1}\n{\"b\":2}\n")}
	var outBuf bytes.Buffer
	out := &trackingCloser{ReadWriter: &outBuf}
	srv := stdio.NewServer(in, out)

	err := srv.Serve(t.Context(), func(ctx context.Context, bs transport.ByteStream) {
		if err := bs.CloseWrite(); err != nil {
			t.Fatalf("CloseWrite: %v", err)
		}
		if out.closed.Load() != 0 {
			t.Fatalf("CloseWrite on shared ServerTransport stream must not close writer")
		}
		ps := transport.Frame(bs, ndjson.Framer{}, 1024, 1024)
		var wg sync.WaitGroup
		wg.Add(4)
		for range 2 {
			go func() {
				defer wg.Done()
				if err := ps.WritePacket(ctx, &transport.Packet{Payload: []byte(`{"ok":true}`)}); err != nil {
					t.Errorf("WritePacket: %v", err)
				}
			}()
			go func() {
				defer wg.Done()
				if _, err := ps.ReadPacket(ctx); err != nil {
					t.Errorf("ReadPacket: %v", err)
				}
			}()
		}
		wg.Wait()
	})
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	if err := srv.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !in.deadline.Load() || !in.closed.Load() {
		t.Fatalf("expected SetReadDeadline and Close on non-std reader, got deadline=%v closed=%v", in.deadline.Load(), in.closed.Load())
	}
}
