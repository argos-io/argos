package peer_test

import (
	"context"
	"testing"
	"time"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/peer"
)

func TestPeerInvokeDoesNotMutateCallerEnvelopeAndAllowsReuse(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	srvPS, cliPS := newPipePacketPair(ctx)
	proto := &peerTestProto{ctrl: &peerTestControl{}}
	srvPeer := peer.New(srvPS, proto, peer.WithRole(peer.RoleServer))
	cliPeer := peer.New(cliPS, proto, peer.WithRole(peer.RoleClient))
	spec := &contract.OperationSpec{
		Operation: &contract.Operation{Service: "svc", Name: "Echo", Pattern: contract.PatternUnary},
	}
	if err := srvPeer.Handle(spec, func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
		return &message.Envelope{Body: req.Body}, nil
	}); err != nil {
		t.Fatal(err)
	}
	go func() { _ = srvPeer.Run(ctx) }()
	go func() { _ = cliPeer.Run(ctx) }()

	env := &message.Envelope{
		Service: "svc", Method: "Echo", Pattern: message.PatternUnary,
		Meta: message.Metadata{"x-user": []string{"u1"}},
		Body: map[string]string{"msg": "hi"},
	}
	for i := range 2 {
		if _, err := cliPeer.Invoke(ctx, env, spec); err != nil {
			t.Fatalf("Invoke #%d with reused envelope failed: %v", i+1, err)
		}
	}
	if got := env.Meta.Get(peer.HeaderCorrelationID); got != "" {
		t.Fatalf("caller envelope mutated: correlation id %q leaked into env.Meta", got)
	}
	if len(env.Meta) != 1 {
		t.Fatalf("caller envelope meta mutated: %v", env.Meta)
	}
}

func TestPeerRunClosePropagatesCanonicalErrorToPendingInvoke(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	srvPS, cliPS := newPipePacketPair(ctx)
	proto := &peerTestProto{ctrl: &peerTestControl{}}
	cliPeer := peer.New(cliPS, proto, peer.WithRole(peer.RoleClient))
	runDone := make(chan error, 1)
	go func() { runDone <- cliPeer.Run(ctx) }()

	invokeErr := make(chan error, 1)
	go func() {
		_, err := cliPeer.Invoke(ctx, &message.Envelope{Service: "svc", Method: "Silent", Pattern: message.PatternUnary}, nil)
		invokeErr <- err
	}()
	// Wait until the request hits the wire, then the remote side closes.
	select {
	case <-srvPS.in:
	case <-time.After(5 * time.Second):
		t.Fatal("request never written")
	}
	_ = cliPS.Close()

	select {
	case err := <-invokeErr:
		if errors.CodeOf(err) != errors.CodeUnavailable {
			t.Fatalf("pending Invoke error = %v (code %v), want Unavailable", err, errors.CodeOf(err))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("pending Invoke never completed")
	}
	if err := <-runDone; err != nil {
		t.Fatalf("Run() = %v, want nil on EOF", err)
	}
}
