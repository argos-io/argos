package mcp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"regexp"
	"strings"
	"testing"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/peer"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/codec/mcp"
	httptransport "github.com/argos-io/argos/plugin/transport/http"
)

type rpcResp struct {
	ID     json.RawMessage `json:"id"`
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func startMCPHTTP(t *testing.T) string {
	t.Helper()
	httpSrv, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { _ = httpSrv.Close(context.Background()) })
	proto := mcp.NewStreamableHTTPProtocol()
	srv := server.New(server.WithTransports(httpSrv), server.WithProtocols(proto))
	_ = server.RegisterTypedUnary(srv, &contract.Operation{
		Service: "math.v1.Calc", Name: "Add", Pattern: contract.PatternUnary,
	}, func(_ context.Context, r *addReq) (*addResp, error) {
		return &addResp{Sum: r.A + r.B}, nil
	})
	proto.BindServer(srv)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = srv.Serve(ctx) }()
	return "http://" + httpSrv.Addr() + "/mcp"
}

func postRPC(t *testing.T, url, body string, hdr map[string]string) (*http.Response, rpcResp) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("content-type", "application/json")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var out rpcResp
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode response %q: %v", raw, err)
	}
	return resp, out
}

func TestMCPSessionIDsAreRandom(t *testing.T) {
	t.Parallel()
	url := startMCPHTTP(t)
	hexID := regexp.MustCompile(`^[0-9a-f]{32}$`)
	seen := map[string]bool{}
	for i := 0; i < 3; i++ {
		resp, _ := postRPC(t, url, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`, nil)
		sid := resp.Header.Get("Mcp-Session-Id")
		if !hexID.MatchString(sid) {
			t.Fatalf("session id %q is not 128-bit hex", sid)
		}
		if seen[sid] {
			t.Fatalf("duplicate session id %q", sid)
		}
		seen[sid] = true
	}
}

func TestMCPJSONRPCErrorCodesAndCorrelation(t *testing.T) {
	t.Parallel()
	url := startMCPHTTP(t)
	cases := []struct {
		name     string
		body     string
		hdr      map[string]string
		wantID   string
		wantCode int
	}{
		{"parse error", `{bad json`, nil, "null", -32700},
		{"invalid request", `{"id":3,"method":"ping"}`, nil, "3", -32600},
		{"unknown tool", `{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"nope.Tool"}}`, nil, "7", -32602},
		{"invalid tool args", `{"jsonrpc":"2.0","id":"a","method":"tools/call","params":{"name":"math.v1.Calc.Add","arguments":{"a":"x"}}}`, nil, `"a"`, -32602},
		{"method not found", `{"jsonrpc":"2.0","id":"m","method":"foo/bar","params":{}}`, nil, `"m"`, -32601},
		{"header id not reflected", `{"jsonrpc":"2.0","id":null,"method":"foo/bar"}`, map[string]string{"x-mcp-id": "99", "x-argos-corr-id": "88"}, "null", -32601},
		{"batch is invalid request", `[{"jsonrpc":"2.0","id":1,"method":"ping"}]`, nil, "null", -32600},
		{"object id is invalid request", `{"jsonrpc":"2.0","id":{"x":1},"method":"ping"}`, nil, "null", -32600},
		{"fractional id echoed", `{"jsonrpc":"2.0","id":1.5,"method":"foo/bar"}`, nil, "1.5", -32601},
		{"invalid request without id", `{"jsonrpc":"1.0","method":"ping"}`, nil, "null", -32600},
	}
	for _, tc := range cases {
		_, out := postRPC(t, url, tc.body, tc.hdr)
		if out.Error == nil {
			t.Errorf("%s: expected JSON-RPC error, got result %s", tc.name, out.Result)
			continue
		}
		if out.Error.Code != tc.wantCode {
			t.Errorf("%s: code=%d want %d (%s)", tc.name, out.Error.Code, tc.wantCode, out.Error.Message)
		}
		if got := string(bytes.TrimSpace(out.ID)); got != tc.wantID {
			t.Errorf("%s: id=%s want %s", tc.name, got, tc.wantID)
		}
	}
}

func TestMCPEncodeRequestHeadersAndIDs(t *testing.T) {
	t.Parallel()
	proto := mcp.NewStreamableHTTPProtocol()
	c := proto.Codec()
	ids := map[string]bool{}
	for i := 0; i < 3; i++ {
		pkt, err := c.EncodeRequest(context.Background(), &message.Envelope{
			Service: mcp.InternalService, Method: "ping",
			Meta: message.Metadata{
				mcp.HeaderMCPKind:      {"system"},
				"x-argos-caller":       {"svc"},
				mcp.HeaderMCPSessionID: {"sess"},
				"x-app":                {"v"},
			},
		}, nil, proto.CodecRegistry())
		if err != nil {
			t.Fatalf("EncodeRequest: %v", err)
		}
		for k := range pkt.Headers {
			if strings.HasPrefix(k, "x-argos-") || strings.HasPrefix(k, "x-mcp-") {
				t.Errorf("internal meta %q sent as HTTP header", k)
			}
		}
		if pkt.Headers.Get(mcp.HeaderMCPSessionID) != "sess" || pkt.Headers.Get("x-app") != "v" {
			t.Errorf("session/app headers must be preserved: %+v", pkt.Headers)
		}
		var msg struct {
			ID json.RawMessage `json:"id"`
		}
		_ = json.Unmarshal(pkt.Payload, &msg)
		if ids[string(msg.ID)] {
			t.Fatalf("default request id %s reused", msg.ID)
		}
		ids[string(msg.ID)] = true
	}

	// A pinned correlation id is used as the JSON-RPC id.
	pkt, err := c.EncodeRequest(context.Background(), &message.Envelope{
		Service: mcp.InternalService, Method: "ping",
		Meta: message.Metadata{peer.HeaderCorrelationID: {"p-1"}},
	}, nil, proto.CodecRegistry())
	if err != nil {
		t.Fatalf("EncodeRequest: %v", err)
	}
	if !bytes.Contains(pkt.Payload, []byte(`"id":"p-1"`)) {
		t.Fatalf("expected pinned id in payload: %s", pkt.Payload)
	}
}

func TestMCPHTTPNotificationsGetNoResponse(t *testing.T) {
	t.Parallel()
	url := startMCPHTTP(t)
	for _, body := range []string{
		`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}}`,
		`{"jsonrpc":"2.0","method":"foo/bar"}`,
		`{"jsonrpc":"2.0","method":"tools/call","params":{"name":"nope.Tool"}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
	} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, strings.NewReader(body))
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		req.Header.Set("content-type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST: %v", err)
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusAccepted || len(bytes.TrimSpace(raw)) != 0 {
			t.Errorf("notification %s: status=%d body=%q, want 202 with empty body", body, resp.StatusCode, raw)
		}
	}
}

func TestMCPStdioNotificationIsOneWay(t *testing.T) {
	t.Parallel()
	proto := mcp.NewStdioProtocol()
	c := proto.Codec()
	env, _, err := c.DecodeRequest(t.Context(), nil, &transport.Packet{
		Payload: []byte(`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{}}`),
	}, contract.NewRegistry(), proto.CodecRegistry())
	if err != nil {
		t.Fatalf("DecodeRequest: %v", err)
	}
	if env.Pattern != message.PatternOneWay {
		t.Fatalf("stdio notification pattern=%v, want OneWay", env.Pattern)
	}
	// Even an error encoded against the notification produces no payload.
	pkt, err := c.EncodeResponse(t.Context(), env, errors.New(errors.CodeUnimplemented, "x"), nil, proto.CodecRegistry())
	if err != nil {
		t.Fatalf("EncodeResponse: %v", err)
	}
	if len(pkt.Payload) != 0 || pkt.Attrs["http.skip_empty_write"] != "true" {
		t.Fatalf("notification must not produce a response: %+v", pkt)
	}

	// A request with an explicit null id is not a notification.
	env, _, err = c.DecodeRequest(t.Context(), nil, &transport.Packet{
		Payload: []byte(`{"jsonrpc":"2.0","id":null,"method":"ping"}`),
	}, contract.NewRegistry(), proto.CodecRegistry())
	if err != nil {
		t.Fatalf("DecodeRequest: %v", err)
	}
	if env.Pattern == message.PatternOneWay {
		t.Fatal("id:null request must be answered")
	}
	pkt, err = c.EncodeResponse(t.Context(), env, nil, nil, proto.CodecRegistry())
	if err != nil {
		t.Fatalf("EncodeResponse: %v", err)
	}
	if !bytes.Contains(pkt.Payload, []byte(`"id":null`)) {
		t.Fatalf("expected id:null echoed, got %s", pkt.Payload)
	}
}
