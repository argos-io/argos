// Command binary_and_mq demonstrates Stack 1 (TCP Binary multiplexed RPC) and
// Stack 6 (CloudEvents Pub/Sub Delivery Ack/Nack over MemBusBroker) coexisting
// cleanly inside one isolated *app.App container.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/codec/binary"
	"github.com/argos-io/argos/plugin/codec/cloudevents"
	tcptransport "github.com/argos-io/argos/plugin/transport/tcp"
	"github.com/argos-io/argos/testing/argostest"
)

type pingRequest struct {
	Payload string `json:"payload"`
}

type pingResponse struct {
	Echo string `json:"echo"`
}

type auditEvent struct {
	EventID string `json:"event_id"`
}

type demoResult struct {
	TCPMultiplexCalls int64  `json:"tcp_multiplex_calls"`
	MQNackedCount     int64  `json:"mq_nacked_count"`
	MQAckedCount      int64  `json:"mq_acked_count"`
	LastAckedEventID  string `json:"last_acked_event_id"`
}

func runDemo(ctx context.Context) (*demoResult, error) {
	tcpSrv, err := tcptransport.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	broker := argostest.NewMemBusBroker()
	defer broker.Close(context.Background())

	binProto := binary.NewProtocol()
	ceProto := cloudevents.NewProtocol("urn:argos:example", nil)

	srv := server.New(
		server.WithTransports(tcpSrv, broker),
		server.WithProtocols(binProto, ceProto),
	)

	pingOp := &contract.Operation{
		Service:    "demo.v1.PingService",
		Name:       "Ping",
		Pattern:    contract.PatternUnary,
		Idempotent: true,
	}
	if err := server.RegisterTypedUnary(srv, pingOp, func(_ context.Context, req *pingRequest) (*pingResponse, error) {
		return &pingResponse{Echo: "pong:" + req.Payload}, nil
	}); err != nil {
		_ = tcpSrv.Close(context.Background())
		return nil, err
	}

	var attempts atomic.Int32
	ackedID := make(chan string, 1)
	eventSpec := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "demo.v1.AuditEvents",
			Name:    "Recorded",
			Pattern: contract.PatternOneWay,
		},
		NewRequest: func() any { return new(auditEvent) },
	}
	if err := srv.RegisterUnary(eventSpec, func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		ev := req.Body.(*auditEvent)
		if attempts.Add(1) == 1 {
			_ = req.Delivery.Nack(ctx, message.NackOptions{Requeue: true})
			return nil, nil
		}
		_ = req.Delivery.Ack(ctx)
		ackedID <- ev.EventID
		return nil, nil
	}); err != nil {
		_ = tcpSrv.Close(context.Background())
		return nil, err
	}

	application := app.New(
		app.WithName("argos-binary-and-mq-example"),
		app.WithServers(srv),
	)
	if err := application.Start(ctx); err != nil {
		_ = tcpSrv.Close(context.Background())
		return nil, err
	}
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = application.Shutdown(shutCtx)
	}()

	if err := broker.WaitSubscriber(ctx, "*"); err != nil {
		return nil, err
	}

	// 1. Concurrent multiplexed RPCs over one persistent TCP Binary connection
	muxTr := binary.NewMuxClientTransport(tcptransport.NewClientTransport("tcp"))
	defer muxTr.Close(context.Background())

	binCli := client.New(
		client.WithTarget(tcpSrv.Addr()),
		client.WithTransport(muxTr),
		client.WithProtocol(binary.NewProtocol(binary.WithMuxClient(true))),
	)

	const totalRPCs = 8
	var (
		wg      sync.WaitGroup
		success atomic.Int64
		errCh   = make(chan error, totalRPCs)
	)
	for i := range totalRPCs {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			payload := fmt.Sprintf("msg-%d", idx)
			resp, err := client.Call[pingRequest, pingResponse](ctx, binCli, pingOp.Service, pingOp.Name, &pingRequest{Payload: payload})
			if err != nil {
				errCh <- err
				return
			}
			if resp.Echo != "pong:"+payload {
				errCh <- fmt.Errorf("unexpected echo %q", resp.Echo)
				return
			}
			success.Add(1)
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			return nil, err
		}
	}

	// 2. CloudEvents OneWay Nack(requeue) -> Ack cycle over MemBusBroker
	pub, err := broker.OpenPacketStream(ctx, transport.Target{Address: "demo.audit"}, transport.StreamHead{Path: "demo.audit"})
	if err != nil {
		return nil, err
	}
	defer pub.Close()
	pkt, err := ceProto.Codec().EncodeRequest(ctx, &message.Envelope{
		Service: eventSpec.Operation.Service,
		Method:  eventSpec.Operation.Name,
		Pattern: message.PatternOneWay,
		Body:    &auditEvent{EventID: "evt-100"},
	}, eventSpec, ceProto.CodecRegistry())
	if err != nil {
		return nil, err
	}
	if err := pub.WritePacket(ctx, pkt); err != nil {
		return nil, err
	}
	if err := pub.CloseWrite(); err != nil {
		return nil, err
	}

	var gotID string
	select {
	case gotID = <-ackedID:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return &demoResult{
		TCPMultiplexCalls: success.Load(),
		MQNackedCount:     broker.NackedCount(),
		MQAckedCount:      broker.AckedCount(),
		LastAckedEventID:  gotID,
	}, nil
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	res, err := runDemo(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "binary_and_mq demo failed: %v\n", err)
		os.Exit(1)
	}
	enc, _ := json.MarshalIndent(res, "", "  ")
	fmt.Println(string(enc))
}
