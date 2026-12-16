package otelplugin_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/argos-io/argos/core/message"
	otelplugin "github.com/argos-io/argos/plugin/telemetry/otel"
)

type lockedBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func runLoggedRequest(t *testing.T, level slog.Level, opts ...otelplugin.InterceptorOption) string {
	t.Helper()
	var buf lockedBuf
	tp := otelplugin.NewProvider(otelplugin.Options{
		Logger: slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: level})),
	})
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	// nil redactor: header masking must not depend on a configured Redactor.
	h := otelplugin.ServerInterceptor(tp, nil, opts...).WrapUnary(
		func(context.Context, *message.Envelope) (*message.Envelope, error) { return &message.Envelope{}, nil })
	_, err := h(t.Context(), &message.Envelope{
		Service: "svc.v1.S",
		Method:  "M",
		Meta: message.Metadata{
			"authorization":       {"Bearer hdr_auth_1"},
			"proxy-authorization": {"Basic hdr_proxy_2"},
			"cookie":              {"sid=hdr_cookie_3"},
			"x-api-key":           {"hdr_key_4"},
			"x-refresh-token":     {"hdr_token_5"},
			"x-client-secret":     {"hdr_secret_6"},
			"x-db-password":       {"hdr_pass_7"},
			"x-trace-tag":         {"visible-tag"},
		},
		Body: map[string]any{"note": "body_marker_8"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return buf.String()
}

func TestServerInterceptorRequestLogDefaults(t *testing.T) {
	t.Parallel()

	if out := runLoggedRequest(t, slog.LevelInfo); strings.Contains(out, "argos.server.request") {
		t.Fatalf("per-request log must be Debug level, got at Info:\n%s", out)
	}

	out := runLoggedRequest(t, slog.LevelDebug)
	if !strings.Contains(out, "argos.server.request") || !strings.Contains(out, `"level":"DEBUG"`) {
		t.Fatalf("expected Debug request log:\n%s", out)
	}
	for _, secret := range []string{"hdr_auth_1", "hdr_proxy_2", "hdr_cookie_3", "hdr_key_4", "hdr_token_5", "hdr_secret_6", "hdr_pass_7", "body_marker_8"} {
		if strings.Contains(out, secret) {
			t.Fatalf("%q leaked into default request log:\n%s", secret, out)
		}
	}
	if !strings.Contains(out, "visible-tag") {
		t.Fatalf("non-sensitive header should be logged:\n%s", out)
	}

	withBody := runLoggedRequest(t, slog.LevelDebug, otelplugin.WithRequestBodyLogging(true))
	if !strings.Contains(withBody, "body_marker_8") || strings.Contains(withBody, "hdr_auth_1") {
		t.Fatalf("opt-in body logging must include body and still mask headers:\n%s", withBody)
	}
}
