package apikey_test

import (
	"context"
	"testing"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/security"
	"github.com/argos-io/argos/plugin/security/apikey"
)

type testStream struct {
	ctx  context.Context
	meta message.Metadata
}

func (s *testStream) Context() context.Context         { return s.ctx }
func (s *testStream) Meta() message.Metadata           { return s.meta }
func (s *testStream) Session() message.SessionView     { return nil }
func (s *testStream) Send(*message.Envelope) error     { return nil }
func (s *testStream) Recv() (*message.Envelope, error) { return nil, nil }
func (s *testStream) CloseSend() error                 { return nil }

func TestAPIKeyAuthenticateInterceptorAndRotation(t *testing.T) {
	t.Parallel()

	auth := apikey.NewAuthenticator(apikey.WithEntries(
		apikey.KeyEntry{
			Key: "secret-agent-key",
			Identity: security.Identity{
				Subject: "planner-agent",
				Type:    security.PrincipalAgent,
				Scopes:  []string{"orders:read", "orders:write"},
			},
		},
	))
	itc := apikey.ServerInterceptor(auth)

	// Missing / wrong key -> CodeUnauthenticated
	unaryH := itc.WrapUnary(func(ctx context.Context, _ *message.Envelope) (*message.Envelope, error) {
		id, ok := security.IdentityFromContext(ctx)
		if !ok {
			t.Fatal("missing Identity on authenticated Unary ctx")
		}
		return &message.Envelope{Body: id}, nil
	})
	if _, err := unaryH(t.Context(), &message.Envelope{}); errors.CodeOf(err) != errors.CodeUnauthenticated {
		t.Fatalf("expected Unauthenticated on missing key, got %v", err)
	}
	if _, err := unaryH(t.Context(), &message.Envelope{
		Meta: message.Metadata{"authorization": []string{"Bearer wrong-key"}},
	}); errors.CodeOf(err) != errors.CodeUnauthenticated {
		t.Fatalf("expected Unauthenticated on wrong key, got %v", err)
	}

	// Valid Bearer key + client x-delegated-by: header is ignored by default
	// (it is unauthenticated, spoofable input).
	resp, err := unaryH(t.Context(), &message.Envelope{
		Meta: message.Metadata{
			"authorization":  []string{"Bearer secret-agent-key"},
			"x-delegated-by": []string{"alice@example.com"},
		},
	})
	if err != nil {
		t.Fatalf("authenticated call failed: %v", err)
	}
	id := resp.Body.(*security.Identity)
	if id.Subject != "planner-agent" || id.Type != security.PrincipalAgent || id.DelegatedBy != "" {
		t.Fatalf("unexpected authenticated identity (delegation must be ignored by default): %+v", id)
	}

	// Stream auth via x-api-key injects Identity onto s.Context()
	streamH := itc.WrapStream(func(ctx context.Context, s pipeline.Stream) error {
		idCtx, ok := security.IdentityFromContext(ctx)
		idStream, okS := security.IdentityFromContext(s.Context())
		if !ok || !okS || idCtx.Subject != "planner-agent" || idStream.Subject != "planner-agent" {
			t.Fatalf("stream Identity missing: ok=%v okS=%v", ok, okS)
		}
		return nil
	})
	if err := streamH(t.Context(), &testStream{
		ctx:  t.Context(),
		meta: message.Metadata{"x-api-key": []string{"secret-agent-key"}},
	}); err != nil {
		t.Fatalf("authenticated stream failed: %v", err)
	}

	// Key rotation invalidates old key and enables new key
	auth.UpdateKeys([]apikey.KeyEntry{
		{Key: "rotated-human-key", Identity: security.Identity{Subject: "bob", Type: security.PrincipalHuman}},
	})
	if _, err := unaryH(t.Context(), &message.Envelope{
		Meta: message.Metadata{"x-api-key": []string{"secret-agent-key"}},
	}); errors.CodeOf(err) != errors.CodeUnauthenticated {
		t.Fatalf("expected old key invalid after rotation, got %v", err)
	}
	r2, err := unaryH(t.Context(), &message.Envelope{
		Meta: message.Metadata{"x-api-key": []string{"rotated-human-key"}},
	})
	if err != nil || r2.Body.(*security.Identity).Subject != "bob" {
		t.Fatalf("rotated key failed: resp=%+v err=%v", r2, err)
	}
}
