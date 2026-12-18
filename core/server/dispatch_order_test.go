package server_test

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
)

func TestPlainPacketStreamAdmissionOrder(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		tr := newMockMQTransport(ctx)
		srv := server.New(server.WithTransports(tr), server.WithProtocols(simpleOneWayProto{}), server.WithMaxConcurrentRequestsPerConn(1))
		entered := make(chan string, 2)
		release := make(chan struct{})
		err := server.RegisterTypedUnary(srv, &contract.Operation{Service: "events.Order", Name: "Created", Pattern: contract.PatternOneWay}, func(ctx context.Context, r *mqEvent) (*mqEmpty, error) {
			entered <- r.Mode
			if r.Mode == "first" {
				<-release
			}
			return &mqEmpty{}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- srv.Serve(ctx) }()
		<-tr.accepted
		for _, mode := range []string{"first", "second"} {
			tr.stream.pkts <- &transport.Packet{Headers: message.Metadata{"x-method": {"Created"}}, Payload: []byte(`{"mode":"` + mode + `"}`)}
		}
		synctest.Wait()
		if len(entered) != 1 || <-entered != "first" {
			t.Fatal("second handler bypassed first")
		}
		close(release)
		if <-entered != "second" {
			t.Fatal("wrong order")
		}
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}
