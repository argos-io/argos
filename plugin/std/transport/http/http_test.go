package httptransport_test

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
	httptransport "github.com/argos-io/argos/plugin/std/transport/http"
	"github.com/argos-io/argos/testing/argostest"
)

func TestHTTPByteTransportConformanceAndH2C(t *testing.T) {
	t.Parallel()

	t.Run("HTTP1", func(t *testing.T) {
		t.Parallel()
		argostest.VerifyByteTransport(t, func(t *testing.T) (transport.ServerTransport, transport.ClientTransport, transport.Target, func()) {
			srv, err := httptransport.Listen("127.0.0.1:0")
			if err != nil {
				t.Fatalf("Listen failed: %v", err)
			}
			cli := httptransport.NewClientTransport()
			return srv, cli, transport.Target{Address: srv.Addr()}, func() {
				_ = cli.Close(context.Background())
				_ = srv.Close(context.Background())
			}
		})
	})

	t.Run("H2CFullDuplexAndTrailers", func(t *testing.T) {
		t.Parallel()
		srv, err := httptransport.Listen("127.0.0.1:0")
		if err != nil {
			t.Fatalf("Listen failed: %v", err)
		}
		defer srv.Close(context.Background())

		cli := httptransport.NewClientTransport(httptransport.WithForceH2C(true))
		defer cli.Close(context.Background())

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		go func() {
			_ = srv.Serve(ctx, func(sCtx context.Context, bs transport.ByteStream) {
				defer bs.Close()
				// Server writes response head BEFORE reading full client body (full-duplex check).
				_ = bs.WriteHead(sCtx, transport.StreamHead{
					Headers: message.Metadata{"content-type": []string{"text/plain"}},
					Attrs:   map[string]string{"http.status": "200"},
				})
				_ = bs.Flush()

				body, _ := io.ReadAll(bs.Reader())
				_, _ = bs.Writer().Write([]byte("h2c:" + bs.Head().Attrs["proto"] + ":" + string(body)))
				_ = bs.WriteTrailers(message.Metadata{"grpc-status": []string{"0"}})
			})
		}()

		bs, err := cli.OpenByteStream(ctx, transport.Target{Address: srv.Addr()}, transport.StreamHead{
			Scheme: "h2c",
			Method: "POST",
			Path:   "/pkg.Svc/Bidi",
			Headers: message.Metadata{
				"accept-encoding": []string{"gzip"},
			},
		})
		if err != nil {
			t.Fatalf("OpenByteStream h2c failed: %v", err)
		}
		defer bs.Close()

		// Client reads server head while request body is still open (no deadlock!).
		srvHead := bs.Head()
		if srvHead.Attrs["proto"] != "HTTP/2.0" {
			t.Fatalf("expected HTTP/2.0, got %+v", srvHead.Attrs)
		}

		_, _ = bs.Writer().Write([]byte("stream-ping"))
		_ = bs.CloseWrite()

		got, err := io.ReadAll(bs.Reader())
		if err != nil {
			t.Fatalf("ReadAll failed: %v", err)
		}
		if !strings.Contains(string(got), "h2c:HTTP/2.0:stream-ping") {
			t.Fatalf("unexpected h2c payload: %q", string(got))
		}
		if bs.Trailers().Get("grpc-status") != "0" {
			t.Fatalf("expected trailer grpc-status=0, got %+v", bs.Trailers())
		}
	})
}
