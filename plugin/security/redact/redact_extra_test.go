package redact_test

import (
	"bytes"
	stderrors "errors"
	"log/slog"
	"net"
	"strings"
	"testing"

	"github.com/argos-io/argos/plugin/security/redact"
)

type secretValuer struct{}

func (secretValuer) LogValue() slog.Value {
	return slog.GroupValue(slog.String("api_secret", "lv_secret_333"), slog.String("user", "u2"))
}

func TestSlogResolvesLogValuerStringsErrorsAndNestedContainers(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	logger := slog.New(redact.WrapSlogHandler(slog.NewJSONHandler(&buf, nil), "api_secret", "card_token"))
	logger.Info("evt",
		slog.Any("creds", secretValuer{}),
		slog.Any("err", stderrors.New("dial failed: boom")),
		slog.Any("ip", net.IPv4(10, 0, 0, 1)),
		slog.Any("items", []any{map[string]any{"card_token": "tok_list_1", "ok": 1}}),
		slog.Any("rows", []map[string]any{{"card_token": "tok_rows_2", "id": "r1"}}),
		slog.Any("hdrs", map[string][]string{"Authorization": {"Bearer hdr_secret_3"}, "X-Trace": {"t1"}}),
		slog.Any("nested", map[string]any{"inner": map[string]any{"api_secret": "nested_4"}}),
	)
	out := buf.String()
	for _, secret := range []string{"lv_secret_333", "tok_list_1", "tok_rows_2", "hdr_secret_3", "nested_4"} {
		if strings.Contains(out, secret) {
			t.Fatalf("secret %q leaked: %s", secret, out)
		}
	}
	for _, want := range []string{`"err":"dial failed: boom"`, `"ip":"10.0.0.1"`, `"user":"u2"`, `"id":"r1"`, `"X-Trace":["t1"]`} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected %s in output: %s", want, out)
		}
	}
}

func TestRedactNestedSliceOfMapsAndHeaderMaps(t *testing.T) {
	t.Parallel()
	r := redact.NewRedactor()

	rows := []map[string]any{{"password": "p1", "name": "n"}}
	red := r.Redact([]string{"password"}, rows).([]map[string]any)
	if red[0]["password"] != redact.Mask || red[0]["name"] != "n" || rows[0]["password"] != "p1" {
		t.Fatalf("unexpected redaction / input mutation: %+v %+v", red, rows)
	}

	hdr := map[string][]string{"X-Card-Token": {"c"}, "Accept": {"a"}}
	rh := r.Redact([]string{"x-card-token"}, hdr).(map[string][]string)
	if rh["X-Card-Token"][0] != redact.Mask || rh["Accept"][0] != "a" || hdr["X-Card-Token"][0] != "c" {
		t.Fatalf("unexpected header redaction: %+v", rh)
	}
}
