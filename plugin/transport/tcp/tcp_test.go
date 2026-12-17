package tcptransport_test

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/transport"
	tcptransport "github.com/argos-io/argos/plugin/transport/tcp"
	"github.com/argos-io/argos/testing/argostest"
)

func TestTCPAndUDSConformance(t *testing.T) {
	t.Parallel()

	t.Run("TCP", func(t *testing.T) {
		t.Parallel()
		argostest.VerifyByteTransport(t, func(t *testing.T) (transport.ServerTransport, transport.ClientTransport, transport.Target, func()) {
			srv, err := tcptransport.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("Listen tcp failed: %v", err)
			}
			cli := tcptransport.NewClientTransport("tcp")
			return srv, cli, transport.Target{Network: "tcp", Address: srv.Addr()}, func() {
				_ = cli.Close(context.Background())
				_ = srv.Close(context.Background())
			}
		})
	})

	t.Run("UnixDomainSocket", func(t *testing.T) {
		t.Parallel()
		argostest.VerifyByteTransport(t, func(t *testing.T) (transport.ServerTransport, transport.ClientTransport, transport.Target, func()) {
			sock := filepath.Join(t.TempDir(), "argos.sock")
			srv, err := tcptransport.Listen("unix", sock)
			if err != nil {
				t.Fatalf("Listen unix failed: %v", err)
			}
			cli := tcptransport.NewClientTransport("unix")
			return srv, cli, transport.Target{Network: "unix", Address: srv.Addr()}, func() {
				_ = cli.Close(context.Background())
				_ = srv.Close(context.Background())
			}
		})
	})
}

// TestCloseForceClosesIdleConnections verifies that Close with an expired
// context does not hang on idle connections and that Serve then returns.
func TestCloseForceClosesIdleConnections(t *testing.T) {
	t.Parallel()
	srv, err := tcptransport.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	accepted := make(chan transport.ByteStream, 1)
	handlerDone := make(chan struct{})
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(context.Background(), func(ctx context.Context, bs transport.ByteStream) {
			defer close(handlerDone)
			accepted <- bs
			// Idle handler: blocks reading until the connection is closed.
			buf := make([]byte, 1)
			_, _ = bs.Reader().Read(buf)
		})
	}()

	cli := tcptransport.NewClientTransport("tcp")
	cs, err := cli.OpenByteStream(context.Background(), transport.Target{Address: srv.Addr()}, transport.StreamHead{})
	if err != nil {
		t.Fatalf("OpenByteStream: %v", err)
	}
	defer cs.Close()

	bs := <-accepted
	// WriteHead must not clobber the inbound head (remote_addr).
	_ = bs.WriteHead(context.Background(), transport.StreamHead{Attrs: map[string]string{"status": "200"}})
	if bs.Head().Attrs["remote_addr"] == "" {
		t.Fatalf("remote_addr lost after WriteHead: %+v", bs.Head())
	}

	expired, cancel := context.WithCancel(context.Background())
	cancel()
	if err := srv.Close(expired); err == nil {
		t.Fatalf("Close with expired ctx and idle conn: want error, got nil")
	}
	<-handlerDone
	if err := <-serveDone; err != nil {
		t.Fatalf("Serve returned %v", err)
	}
}

// TestServeCtxCancelClosesIdleConnections verifies cancelling the Serve
// context is a hard stop that does not block on idle connections.
func TestServeCtxCancelClosesIdleConnections(t *testing.T) {
	t.Parallel()
	srv, err := tcptransport.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	accepted := make(chan struct{})
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(ctx, func(_ context.Context, bs transport.ByteStream) {
			close(accepted)
			buf := make([]byte, 1)
			_, _ = bs.Reader().Read(buf)
		})
	}()
	cli := tcptransport.NewClientTransport("tcp")
	cs, err := cli.OpenByteStream(context.Background(), transport.Target{Address: srv.Addr()}, transport.StreamHead{})
	if err != nil {
		t.Fatalf("OpenByteStream: %v", err)
	}
	defer cs.Close()
	<-accepted
	cancel()
	if err := <-serveDone; err != nil {
		t.Fatalf("Serve returned %v", err)
	}
}

// TestCloseGracefulWaitsForHandlers verifies Close with a live ctx stops
// accepting, waits for the in-flight handler to finish and returns nil, and
// that stream Close is idempotent after the connection is gone.
func TestCloseGracefulWaitsForHandlers(t *testing.T) {
	t.Parallel()
	srv, err := tcptransport.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	accepted := make(chan struct{})
	release := make(chan struct{})
	var handlerFinished atomic.Bool
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(context.Background(), func(_ context.Context, bs transport.ByteStream) {
			close(accepted)
			<-release
			handlerFinished.Store(true)
			_ = bs.Close()
			if err := bs.Close(); err != nil {
				t.Errorf("second Close: %v", err)
			}
		})
	}()
	cli := tcptransport.NewClientTransport("tcp")
	cs, err := cli.OpenByteStream(context.Background(), transport.Target{Address: srv.Addr()}, transport.StreamHead{})
	if err != nil {
		t.Fatalf("OpenByteStream: %v", err)
	}
	defer cs.Close()
	<-accepted

	closeDone := make(chan error, 1)
	go func() { closeDone <- srv.Close(context.Background()) }()
	close(release)
	if err := <-closeDone; err != nil {
		t.Fatalf("graceful Close: %v", err)
	}
	if !handlerFinished.Load() {
		t.Fatalf("Close returned before the handler finished")
	}
	if err := <-serveDone; err != nil {
		t.Fatalf("Serve returned %v", err)
	}
	if _, err := cli.OpenByteStream(context.Background(), transport.Target{Address: srv.Addr()}, transport.StreamHead{}); err == nil {
		t.Fatalf("dial after Close: want error (listener closed)")
	}
	if err := cs.Close(); err != nil {
		t.Fatalf("client Close: %v", err)
	}
	if err := cs.Close(); err != nil {
		t.Fatalf("client second Close: %v", err)
	}
}

func TestTCPDescriptorConfigSchemaAppLifecycleAndConformance(t *testing.T) {
	t.Parallel()

	desc := tcptransport.Descriptor()
	if desc.Ref.Kind != plugin.KindTransport || desc.Ref.Name != "tcp" {
		t.Fatalf("unexpected Descriptor Ref: %+v", desc.Ref)
	}
	var schema map[string]any
	if err := json.Unmarshal(desc.ConfigSchema, &schema); err != nil {
		t.Fatalf("invalid ConfigSchema JSON: %v", err)
	}
	props, _ := schema["properties"].(map[string]any)
	for _, key := range []string{"network", "listen_addr"} {
		if _, ok := props[key]; !ok {
			t.Fatalf("ConfigSchema missing property %q", key)
		}
	}

	// Reject unsupported networks and non-string addresses.
	for _, bad := range []map[string]any{
		{"network": "udp"},
		{"network": 123},
		{"listen_addr": 8080},
	} {
		if _, err := desc.New(t.Context(), config.NewMapDecoder(bad), nil); errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Fatalf("expected CodeInvalidArgument for %v, got %v", bad, err)
		}
	}

	// Managed Descriptor instance passes ByteTransport conformance for both TCP and UDS.
	t.Run("DescriptorTCPConformance", func(t *testing.T) {
		t.Parallel()
		argostest.VerifyByteTransport(t, func(t *testing.T) (transport.ServerTransport, transport.ClientTransport, transport.Target, func()) {
			inst, err := desc.New(t.Context(), config.NewMapDecoder(map[string]any{
				"network":     "tcp",
				"listen_addr": "127.0.0.1:0",
			}), nil)
			if err != nil {
				t.Fatalf("Descriptor.New: %v", err)
			}
			tr := inst.(*tcptransport.Transport)
			if err := tr.Start(t.Context()); err != nil {
				t.Fatalf("Start: %v", err)
			}
			return tr, tr, transport.Target{Network: "tcp", Address: tr.Addr()}, func() {
				_ = tr.Stop(context.Background())
			}
		})
	})

	t.Run("DescriptorUDSConformance", func(t *testing.T) {
		t.Parallel()
		argostest.VerifyByteTransport(t, func(t *testing.T) (transport.ServerTransport, transport.ClientTransport, transport.Target, func()) {
			sock := filepath.Join(t.TempDir(), "managed.sock")
			inst, err := desc.New(t.Context(), config.NewMapDecoder(map[string]any{
				"network":     "unix",
				"listen_addr": sock,
			}), nil)
			if err != nil {
				t.Fatalf("Descriptor.New: %v", err)
			}
			tr := inst.(*tcptransport.Transport)
			if err := tr.Start(t.Context()); err != nil {
				t.Fatalf("Start: %v", err)
			}
			return tr, tr, transport.Target{Network: "unix", Address: tr.Addr()}, func() {
				_ = tr.Stop(context.Background())
			}
		})
	})

	// App.FromConfig + Catalog lifecycle & Inspect("network", "addr").
	cat := plugin.NewCatalog()
	if err := cat.Register(desc); err != nil {
		t.Fatal(err)
	}
	cfg := config.NewStore()
	cfg.SetDefault("transport.tcp.network", "tcp")
	cfg.SetDefault("transport.tcp.listen_addr", "127.0.0.1:0")

	a := app.FromConfig(cfg,
		app.WithCatalog(cat),
		app.WithEnabledPlugins(desc.Ref),
	)
	if err := a.Start(t.Context()); err != nil {
		t.Fatalf("App.Start: %v", err)
	}
	inst, ok := a.Resolve(desc.Ref)
	if !ok {
		t.Fatal("missing resolved transport/tcp instance")
	}
	tr := inst.(*tcptransport.Transport)
	details := tr.Inspect().(map[string]any)
	boundAddr, _ := details["addr"].(string)
	if details["network"] != "tcp" || boundAddr == "" || strings.HasSuffix(boundAddr, ":0") {
		t.Fatalf("expected network=tcp and bound ephemeral addr in Inspect(), got %+v", details)
	}
	if err := a.Shutdown(t.Context()); err != nil {
		t.Fatalf("App.Shutdown: %v", err)
	}
	// Stopper closed the listener so subsequent dials fail.
	if _, err := tr.OpenByteStream(t.Context(), transport.Target{Network: "tcp", Address: boundAddr}, transport.StreamHead{}); err == nil {
		t.Fatal("expected dial to fail after App.Shutdown closed TCP listener")
	}
}

