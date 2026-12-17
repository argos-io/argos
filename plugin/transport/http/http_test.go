package httptransport_test

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/transport"
	httptransport "github.com/argos-io/argos/plugin/transport/http"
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

func TestHTTPDescriptorConfigSchemaAppLifecycleAndConformance(t *testing.T) {
	t.Parallel()

	desc := httptransport.Descriptor()
	if desc.Ref.Kind != plugin.KindTransport || desc.Ref.Name != "http" {
		t.Fatalf("unexpected Descriptor Ref: %+v", desc.Ref)
	}
	var schema map[string]any
	if err := json.Unmarshal(desc.ConfigSchema, &schema); err != nil {
		t.Fatalf("invalid ConfigSchema JSON: %v", err)
	}
	props, _ := schema["properties"].(map[string]any)
	for _, key := range []string{
		"listen_addr",
		"read_header_timeout",
		"idle_timeout",
		"max_header_bytes",
		"enable_http1",
		"enable_http2",
		"enable_h2c",
		"force_h2c",
	} {
		if _, ok := props[key]; !ok {
			t.Fatalf("ConfigSchema missing property %q", key)
		}
	}

	// Reject malformed durations, negative limits, and bad booleans.
	for _, bad := range []map[string]any{
		{"read_header_timeout": 10},
		{"read_header_timeout": "-1s"},
		{"idle_timeout": 120},
		{"idle_timeout": "-5s"},
		{"max_header_bytes": -1},
		{"max_header_bytes": "huge"},
		{"enable_http1": "yes"},
		{"enable_http2": 42},
		{"enable_h2c": "nah"},
		{"force_h2c": "maybe"},
	} {
		if _, err := desc.New(t.Context(), config.NewMapDecoder(bad), nil); errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Fatalf("expected CodeInvalidArgument for %v, got %v", bad, err)
		}
	}

	// Managed Descriptor instance passes ByteTransport conformance suite.
	argostest.VerifyByteTransport(t, func(t *testing.T) (transport.ServerTransport, transport.ClientTransport, transport.Target, func()) {
		inst, err := desc.New(t.Context(), config.NewMapDecoder(map[string]any{
			"listen_addr":         "127.0.0.1:0",
			"read_header_timeout": "5s",
			"idle_timeout":        "30s",
			"max_header_bytes":    65536,
			"enable_http1":        true,
			"enable_http2":        true,
			"enable_h2c":          true,
			"force_h2c":           true,
		}), nil)
		if err != nil {
			t.Fatalf("Descriptor.New: %v", err)
		}
		tr := inst.(*httptransport.Transport)
		if err := tr.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		return tr, tr, transport.Target{Address: tr.Addr()}, func() {
			_ = tr.Stop(context.Background())
		}
	})

	// App.FromConfig + Catalog lifecycle & Inspect("listen_addr").
	cat := plugin.NewCatalog()
	if err := cat.Register(desc); err != nil {
		t.Fatal(err)
	}
	cfg := config.NewStore()
	cfg.SetDefault("transport.http.listen_addr", "127.0.0.1:0")
	cfg.SetDefault("transport.http.read_header_timeout", "4s")
	cfg.SetDefault("transport.http.idle_timeout", "1m")
	cfg.SetDefault("transport.http.force_h2c", true)

	a := app.FromConfig(cfg,
		app.WithCatalog(cat),
		app.WithEnabledPlugins(desc.Ref),
	)
	if err := a.Start(t.Context()); err != nil {
		t.Fatalf("App.Start: %v", err)
	}
	inst, ok := a.Resolve(desc.Ref)
	if !ok {
		t.Fatal("missing resolved transport/http instance")
	}
	tr := inst.(*httptransport.Transport)
	details := tr.Inspect().(map[string]any)
	boundAddr, _ := details["listen_addr"].(string)
	if boundAddr == "" || strings.HasSuffix(boundAddr, ":0") {
		t.Fatalf("expected bound ephemeral listen_addr in Inspect(), got %+v", details)
	}
	if err := a.Shutdown(t.Context()); err != nil {
		t.Fatalf("App.Shutdown: %v", err)
	}
	// Stopper closed client transport too.
	if _, err := tr.OpenByteStream(t.Context(), transport.Target{Address: boundAddr}, transport.StreamHead{Method: "GET"}); errors.CodeOf(err) != errors.CodeFailedPrecondition {
		t.Fatalf("expected closed ClientTransport after App.Shutdown, got %v", err)
	}
}

