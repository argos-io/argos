package redact_test

import (
	"bytes"
	"encoding/json"
	stderrors "errors"
	"log/slog"
	"net"
	"strings"
	"testing"

	"github.com/argos-io/argos/core/errors"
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

type protoLikeStringer struct {
	User      string `json:"user"`
	CardToken string `json:"card_token"`
}

func (p protoLikeStringer) String() string {
	return "user:" + p.User + " card_token:" + p.CardToken
}

type cyclicNode struct {
	Name   string      `json:"name"`
	Secret string      `json:"api_secret"`
	Next   *cyclicNode `json:"next"`
}

func TestRedactCyclesDepthCapNestedStructsJSONBytesAndStringerSlog(t *testing.T) {
	t.Parallel()

	r := redact.NewRedactor("api_secret", "card_token")

	// 1. Cyclic map, cyclic slice, and cyclic struct pointer must not overflow stack or leak secrets.
	cycMap := map[string]any{"api_secret": "map_sec_1", "safe": "ok"}
	cycMap["self"] = cycMap
	redMap := r.Redact(nil, cycMap).(map[string]any)
	if redMap["api_secret"] != redact.Mask || redMap["self"] != redact.Mask {
		t.Fatalf("cyclic map not handled cleanly: %+v", redMap)
	}

	var cycSlice []any
	cycSlice = append(cycSlice, nil, map[string]any{"card_token": "slice_sec_2"})
	cycSlice[0] = cycSlice
	redSlice := r.Redact(nil, cycSlice).([]any)
	if redSlice[0] != redact.Mask || redSlice[1].(map[string]any)["card_token"] != redact.Mask {
		t.Fatalf("cyclic slice not handled cleanly: %+v", redSlice)
	}

	node := &cyclicNode{Name: "n1", Secret: "node_sec_3"}
	node.Next = node
	redNode := r.Redact(nil, node).(map[string]any)
	if redNode["api_secret"] != redact.Mask || redNode["next"] != redact.Mask {
		t.Fatalf("cyclic struct not handled cleanly: %+v", redNode)
	}

	// 2. Deep >32 nesting is capped fail-closed with Mask so deep secrets never leak.
	deep := any(map[string]any{"api_secret": "too_deep_secret"})
	for range 40 {
		deep = map[string]any{"child": deep}
	}
	redDeepBytes, err := json.Marshal(r.Redact(nil, deep))
	if err != nil || strings.Contains(string(redDeepBytes), "too_deep_secret") {
		t.Fatalf("deep secret leaked past maxRedactDepth: err=%v out=%s", err, string(redDeepBytes))
	}

	// 3. Structs, typed slices/maps, and []byte JSON nested inside map[string]any and errors.Detail.Debug.
	nested := map[string]any{
		"proto_struct": &protoLikeStringer{User: "alice", CardToken: "nested_struct_sec_4"},
		"typed_slice":  []protoLikeStringer{{User: "bob", CardToken: "typed_slice_sec_5"}},
		"typed_map":    map[string]protoLikeStringer{"k": {User: "carol", CardToken: "typed_map_sec_6"}},
		"raw_json":     []byte(`{"card_token":"raw_json_sec_7","ok":true}`),
	}
	origErr := errors.New(errors.CodeInternal, "err").WithDetails(errors.Detail{
		Type:  "debug",
		Debug: nested,
	})
	scrubbed := r.ScrubError(origErr, nil).(*errors.Error)
	dbgJSON, err := json.Marshal(scrubbed.Details[0].Debug)
	if err != nil {
		t.Fatalf("marshal scrubbed Debug: %v", err)
	}
	// Also verify raw_json []byte inside Debug was redacted before base64 marshaling!
	rawRedactedBytes := scrubbed.Details[0].Debug["raw_json"].([]byte)
	for _, secret := range []string{"nested_struct_sec_4", "typed_slice_sec_5", "typed_map_sec_6", "raw_json_sec_7"} {
		if strings.Contains(string(dbgJSON), secret) || strings.Contains(string(rawRedactedBytes), secret) {
			t.Fatalf("nested secret %q leaked in Detail.Debug: dbg=%s raw=%s", secret, string(dbgJSON), string(rawRedactedBytes))
		}
	}

	// 4. WrapSlogHandler redacts fmt.Stringer structs (like proto.Message) and []byte JSON BEFORE String() runs!
	var logBuf bytes.Buffer
	logger := slog.New(redact.WrapSlogHandler(slog.NewJSONHandler(&logBuf, nil), "card_token", "api_secret"))
	logger.Info("rpc",
		slog.Any("req", protoLikeStringer{User: "dave", CardToken: "stringer_sec_8"}),
		slog.Any("ptr_req", &protoLikeStringer{User: "erin", CardToken: "stringer_sec_9"}),
		slog.Any("raw", []byte(`{"api_secret":"bytes_sec_10","user":"frank"}`)),
		slog.Any("cycle", node),
	)
	logOut := logBuf.String()
	for _, secret := range []string{"stringer_sec_8", "stringer_sec_9", "bytes_sec_10", "node_sec_3"} {
		if strings.Contains(logOut, secret) {
			t.Fatalf("secret %q leaked through WrapSlogHandler: %s", secret, logOut)
		}
	}
	for _, want := range []string{"dave", "erin", "frank"} {
		if !strings.Contains(logOut, want) {
			t.Fatalf("expected non-sensitive field %q preserved in log: %s", want, logOut)
		}
	}
}

func TestRedactSensitiveGroupErrorAttrAndUseNumber(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	logger := slog.New(redact.WrapSlogHandler(slog.NewJSONHandler(&buf, nil), "credentials", "api_secret"))
	logger.WithGroup("credentials").Info("login",
		slog.String("user", "alice"),
		slog.Group("nested", slog.String("note", "inner_secret")),
	)
	logger.Info("err_evt",
		slog.Any("err", stderrors.New("request failed: api_secret=err_sec_42 Bearer tok_err_99")),
		slog.Any("argos_err", errors.New(errors.CodeInternal, `{"api_secret":"argos_sec_77","id":9007199254740993}`)),
		slog.Any("big_json", []byte(`{"id":9007199254740993,"api_secret":"big_sec_88"}`)),
	)
	out := buf.String()
	for _, secret := range []string{"alice", "inner_secret", "err_sec_42", "tok_err_99", "argos_sec_77", "big_sec_88"} {
		if strings.Contains(out, secret) {
			t.Fatalf("secret %q leaked: %s", secret, out)
		}
	}
	if !strings.Contains(out, "9007199254740993") {
		t.Fatalf("expected 64-bit integer precision preserved via UseNumber(): %s", out)
	}
}
