package binary_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/plugin/codec/binary"
	"github.com/argos-io/argos/testing/argostest"
)

func TestMuxPhysicalAdmission(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		pipe := argostest.NewMemPipeTransport()
		tr := binary.WrapMuxServerTransport(pipe)
		srv := server.New(server.WithTransports(tr), server.WithProtocols(binary.NewProtocol()), server.WithMaxConcurrentRequestsPerConn(1))
		entered := make(chan bool, 2)
		release := make(chan struct{})
		err := server.RegisterTypedUnary(srv, &contract.Operation{Service: "demo", Name: "Echo", Pattern: contract.PatternUnary}, func(ctx context.Context, req *echoReq) (*echoResp, error) {
			entered <- true
			<-release
			return &echoResp{}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go srv.Serve(ctx)
		mux := binary.NewMuxClientTransport(pipe)
		defer mux.Close(ctx)
		cli := client.New(client.WithTarget(pipe.Addr()), client.WithTransport(mux), client.WithProtocol(binary.NewProtocol(binary.WithMuxClient(true))), client.WithContracts(srv.Contracts()))
		var wg sync.WaitGroup
		for i := 0; i < 2; i++ {
			wg.Go(func() {
				_, err := client.Call[echoReq, echoResp](ctx, cli, "demo", "Echo", &echoReq{})
				if i == 0 && err != nil || i == 1 && errors.CodeOf(err) != errors.CodeResourceExhausted {
					t.Errorf("call %d: %v", i, err)
				}
			})
			synctest.Wait()
		}
		if len(entered) != 1 {
			t.Errorf("simultaneous handlers=%d", len(entered))
		}
		close(release)
		wg.Wait()
	})
}
