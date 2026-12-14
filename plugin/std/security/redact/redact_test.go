package redact_test

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/plugin/std/security/redact"
)

func TestRedactorPayloadMetaErrorAndSlogZeroLeak(t *testing.T) {
	t.Parallel()

	r := redact.NewRedactor("password")
	type reqStruct struct {
		OrgID     string `json:"org_id"`
		CardToken string `json:"card_token"`
		Nested    struct {
			SecretKey string `json:"secret_key"`
		} `json:"nested"`
	}
	orig := &reqStruct{OrgID: "acme", CardToken: "tok_raw_secret_123"}
	orig.Nested.SecretKey = "sk_nested_456"

	masked := r.Redact([]string{"card_token", "secret_key"}, orig).(map[string]any)
	if masked["card_token"] != redact.Mask {
		t.Fatalf("expected card_token masked, got %v", masked["card_token"])
	}
	if masked["nested"].(map[string]any)["secret_key"] != redact.Mask {
		t.Fatalf("expected nested secret_key masked, got %v", masked["nested"])
	}
	if masked["org_id"] != "acme" {
		t.Fatalf("non-sensitive field modified: %v", masked["org_id"])
	}
	if orig.CardToken != "tok_raw_secret_123" {
		t.Fatal("Redact mutated caller input struct!")
	}

	// Headers
	meta := map[string][]string{
		"Authorization": {"Bearer supersecret"},
		"X-Api-Key":     {"k-999"},
		"X-Trace-Id":    {"tr-1"},
		"X-Card-Token":  {"tok_hdr_888"},
	}
	cleanMeta := r.RedactMeta([]string{"x-card-token"}, meta)
	if cleanMeta["Authorization"][0] != redact.Mask || cleanMeta["X-Api-Key"][0] != redact.Mask || cleanMeta["X-Card-Token"][0] != redact.Mask {
		t.Fatalf("sensitive headers not masked: %+v", cleanMeta)
	}
	if cleanMeta["X-Trace-Id"][0] != "tr-1" {
		t.Fatalf("normal header masked unexpectedly: %+v", cleanMeta)
	}

	// Error Detail.Debug scrubbing
	origErr := errors.New(errors.CodeInvalidArgument, "bad request").WithDetails(errors.Detail{
		Type:  "debug.Info",
		Debug: map[string]any{"card_token": "tok_err_777", "safe": "ok"},
	})
	scrubbed := r.ScrubError(origErr, []string{"card_token"}).(*errors.Error)
	if scrubbed.Details[0].Debug["card_token"] != redact.Mask || scrubbed.Details[0].Debug["safe"] != "ok" {
		t.Fatalf("Error Detail.Debug not scrubbed cleanly: %+v", scrubbed.Details[0].Debug)
	}

	// slog handler scrubbing (groups + attrs)
	var buf bytes.Buffer
	base := slog.NewJSONHandler(&buf, nil)
	logger := slog.New(redact.WrapSlogHandler(base, "card_token", "api_secret"))
	logger.Info("payment attempt",
		slog.String("org_id", "acme"),
		slog.String("card_token", "tok_slog_111"),
		slog.Group("auth", slog.String("api_secret", "sec_slog_222"), slog.String("user", "u1")),
	)
	logOut := buf.String()
	for _, secret := range []string{"tok_slog_111", "sec_slog_222"} {
		if strings.Contains(logOut, secret) {
			t.Fatalf("secret %q leaked into slog output: %s", secret, logOut)
		}
	}
	if !strings.Contains(logOut, redact.Mask) || !strings.Contains(logOut, `"auth"`) {
		t.Fatalf("expected redacted mask and auth group in log output: %s", logOut)
	}
}
