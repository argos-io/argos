package stdio_test

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/argos-io/argos/core/transport"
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
