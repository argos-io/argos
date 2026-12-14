package tcptransport_test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/argos-io/argos/core/transport"
	tcptransport "github.com/argos-io/argos/plugin/std/transport/tcp"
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
