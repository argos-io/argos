package mcp_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/peer"
	"github.com/argos-io/argos/core/security"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/codec/mcp"
	"github.com/argos-io/argos/plugin/framer/ndjson"
	"github.com/argos-io/argos/plugin/framer/sse"
	"github.com/argos-io/argos/plugin/security/apikey"
	httptransport "github.com/argos-io/argos/plugin/transport/http"
	"github.com/argos-io/argos/plugin/transport/stdio"
)

func newTestHTTPClient(t *testing.T) *http.Client {
	t.Helper()
	tr := &http.Transport{Proxy: nil, DisableCompression: true}
	t.Cleanup(tr.CloseIdleConnections)
	return &http.Client{Transport: tr}
}

func doMCPHTTP(t *testing.T, cli *http.Client, method, targetURL, body string, hdr map[string]string) (*http.Response, []byte) {
	t.Helper()
	var bodyR io.Reader
	if body != "" {
		bodyR = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, targetURL, bodyR)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := cli.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, targetURL, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp, raw
}

func readSSEEvent(t *testing.T, r io.Reader) (string, map[string]any) {
	t.Helper()
	pkt, err := (sse.Framer{}).ReadPacket(r, 1<<20)
	if err != nil {
		t.Fatalf("sse ReadPacket: %v", err)
	}
	var msg map[string]any
	if err := json.Unmarshal(pkt.Payload, &msg); err != nil {
		t.Fatalf("invalid SSE JSON %q: %v", pkt.Payload, err)
	}
	return pkt.Attrs["sse.event"], msg
}

type elicitToolReq struct {
	Mode    string `json:"mode,omitempty"`
	Message string `json:"message,omitempty"`
}

type elicitToolResp struct {
	Action  string         `json:"action"`
	Content map[string]any `json:"content,omitempty"`
}

func TestMCPVersionNegotiationAndSessionInfo(t *testing.T) {
	t.Parallel()

	cli := newTestHTTPClient(t)
	httpSrv, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = httpSrv.Close(context.Background()) })

	proto := mcp.NewStreamableHTTPProtocol(mcp.WithToolsListChanged(true))
	srv := server.New(server.WithTransports(httpSrv), server.WithProtocols(proto))
	type infoResp struct {
		Version    string `json:"version"`
		Client     string `json:"client"`
		Elicit     bool   `json:"elicit"`
		ElicitForm bool   `json:"elicitForm"`
		ElicitURL  bool   `json:"elicitURL"`
	}
	_ = server.RegisterTypedUnary(srv, &contract.Operation{
		Service: "meta.v1.Info", Name: "Inspect", Pattern: contract.PatternUnary,
	}, func(ctx context.Context, _ *struct{}) (*infoResp, error) {
		info, ok := proto.SessionInfo(ctx)
		if !ok {
			return nil, errors.New(errors.CodeFailedPrecondition, "missing session info")
		}
		return &infoResp{
			Version:    info.ProtocolVersion,
			Client:     info.ClientInfo.Name,
			Elicit:     info.Capabilities.Elicitation.Supported,
			ElicitForm: info.Capabilities.Elicitation.Form,
			ElicitURL:  info.Capabilities.Elicitation.URL,
		}, nil
	})
	proto.BindServer(srv)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = srv.Serve(ctx) }()
	targetURL := "http://" + httpSrv.Addr() + "/mcp"

	cases := []struct {
		name     string
		reqVer   string
		caps     string
		wantVer  string
		wantSupp bool
		wantForm bool
		wantURL  bool
	}{
		{"2025-03-26 no elicit", "2025-03-26", `{}`, "2025-03-26", false, false, false},
		{"2025-06-18 empty elicit means form", "2025-06-18", `{"elicitation":{}}`, "2025-06-18", true, true, false},
		{"2025-11-25 form and url", "2025-11-25", `{"elicitation":{"form":{},"url":{}}}`, "2025-11-25", true, true, true},
		{"unknown version falls back to latest", "2099-01-01", `{"elicitation":{"url":{}}}`, mcp.MCPProtocolVersion, true, false, true},
	}

	for _, tc := range cases {
		initBody := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"` + tc.reqVer + `","capabilities":` + tc.caps + `,"clientInfo":{"name":"test-client","version":"1.0"}}}`
		resp, raw := doMCPHTTP(t, cli, http.MethodPost, targetURL, initBody, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: status=%d body=%s", tc.name, resp.StatusCode, raw)
		}
		var initOut struct {
			Result struct {
				ProtocolVersion string `json:"protocolVersion"`
				Capabilities    struct {
					Tools struct {
						ListChanged bool `json:"listChanged"`
					} `json:"tools"`
				} `json:"capabilities"`
			} `json:"result"`
		}
		if err := json.Unmarshal(raw, &initOut); err != nil {
			t.Fatalf("%s: unmarshal %s: %v", tc.name, raw, err)
		}
		if initOut.Result.ProtocolVersion != tc.wantVer {
			t.Fatalf("%s: protocolVersion=%q want %q", tc.name, initOut.Result.ProtocolVersion, tc.wantVer)
		}
		if !initOut.Result.Capabilities.Tools.ListChanged {
			t.Fatalf("%s: expected tools.listChanged=true", tc.name)
		}
		sid := resp.Header.Get("Mcp-Session-Id")
		// Valid MCP-Protocol-Version header passes.
		callResp, callRaw := doMCPHTTP(t, cli, http.MethodPost, targetURL, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"meta.v1.Info.Inspect","arguments":{}}}`, map[string]string{
			"Mcp-Session-Id":       sid,
			"MCP-Protocol-Version": tc.wantVer,
		})
		if callResp.StatusCode != http.StatusOK {
			t.Fatalf("%s: tools/call status=%d body=%s", tc.name, callResp.StatusCode, callRaw)
		}
		var toolOut struct {
			Result struct {
				IsError           bool           `json:"isError"`
				StructuredContent map[string]any `json:"structuredContent"`
			} `json:"result"`
		}
		_ = json.Unmarshal(callRaw, &toolOut)
		sc := toolOut.Result.StructuredContent
		if toolOut.Result.IsError || sc["version"] != tc.wantVer || sc["client"] != "test-client" ||
			sc["elicit"] != tc.wantSupp || sc["elicitForm"] != tc.wantForm || sc["elicitURL"] != tc.wantURL {
			t.Fatalf("%s: unexpected session info: %s", tc.name, callRaw)
		}
		// Unsupported MCP-Protocol-Version header returns HTTP 400.
		badVerResp, _ := doMCPHTTP(t, cli, http.MethodPost, targetURL, `{"jsonrpc":"2.0","id":3,"method":"ping"}`, map[string]string{
			"Mcp-Session-Id":       sid,
			"MCP-Protocol-Version": "1999-01-01",
		})
		if badVerResp.StatusCode != http.StatusBadRequest {
			t.Fatalf("%s: unsupported MCP-Protocol-Version status=%d, want 400", tc.name, badVerResp.StatusCode)
		}
	}
}

func TestMCPHTTPElicitationPostSSEUpgradeAndSequentialAndError(t *testing.T) {
	t.Parallel()

	cli := newTestHTTPClient(t)
	httpSrv, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = httpSrv.Close(context.Background()) })

	proto := mcp.NewStreamableHTTPProtocol()
	srv := server.New(server.WithTransports(httpSrv), server.WithProtocols(proto))

	_ = server.RegisterTypedUnary(srv, &contract.Operation{
		Service: "ops.v1.Control", Name: "ApproveChange", Pattern: contract.PatternUnary,
	}, func(ctx context.Context, r *elicitToolReq) (*elicitToolResp, error) {
		res, err := proto.Elicit(ctx, &mcp.ElicitationRequest{
			Mode:            mcp.ElicitationMode(r.Mode),
			Message:         r.Message,
			RequestedSchema: json.RawMessage(`{"type":"object","properties":{"confirm":{"type":"boolean"}},"required":["confirm"]}`),
		})
		if err != nil {
			return nil, err
		}
		if r.Message == "fail-after" {
			return nil, errors.New(errors.CodePermissionDenied, "denied after elicitation")
		}
		if r.Message == "twice" {
			res2, err := proto.Elicit(ctx, &mcp.ElicitationRequest{
				Message: "second confirmation",
			})
			if err != nil {
				return nil, err
			}
			return &elicitToolResp{Action: string(res.Action) + "+" + string(res2.Action), Content: res.Content}, nil
		}
		return &elicitToolResp{Action: string(res.Action), Content: res.Content}, nil
	})
	type pongResp struct {
		Pong bool `json:"pong"`
	}
	_ = server.RegisterTypedUnary(srv, &contract.Operation{
		Service: "ops.v1.Control", Name: "PingPlain", Pattern: contract.PatternUnary,
	}, func(_ context.Context, _ *struct{}) (*pongResp, error) {
		return &pongResp{Pong: true}, nil
	})
	proto.BindServer(srv)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = srv.Serve(ctx) }()
	targetURL := "http://" + httpSrv.Addr() + "/mcp"

	initResp, _ := doMCPHTTP(t, cli, http.MethodPost, targetURL,
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{"elicitation":{"form":{}}}}}`, nil)
	sid := initResp.Header.Get("Mcp-Session-Id")

	// Non-eliciting tool call stays plain application/json.
	plainResp, _ := doMCPHTTP(t, cli, http.MethodPost, targetURL,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"ops.v1.Control.PingPlain","arguments":{}}}`,
		map[string]string{"Mcp-Session-Id": sid, "Accept": "application/json, text/event-stream"})
	if !strings.HasPrefix(plainResp.Header.Get("Content-Type"), "application/json") {
		t.Fatalf("expected plain application/json for non-eliciting call, got %q", plainResp.Header.Get("Content-Type"))
	}

	runElicitCall := func(id int, args string, replies []func(reqID any) string) map[string]any {
		t.Helper()
		payload := `{"jsonrpc":"2.0","id":` + jsonInt(id) + `,"method":"tools/call","params":{"name":"ops.v1.Control.ApproveChange","arguments":` + args + `}}`
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, strings.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		req.Header.Set("Mcp-Session-Id", sid)
		resp, err := cli.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
			b, _ := io.ReadAll(resp.Body)
			t.Fatalf("expected 200 text/event-stream upgrade, got status=%d ct=%q body=%s", resp.StatusCode, resp.Header.Get("Content-Type"), b)
		}
		for _, replyFn := range replies {
			ev, msg := readSSEEvent(t, resp.Body)
			if ev != "message" || msg["method"] != mcp.ElicitationMethod {
				t.Fatalf("expected elicitation/create SSE event, got ev=%q msg=%+v", ev, msg)
			}
			ackResp, _ := doMCPHTTP(t, cli, http.MethodPost, targetURL, replyFn(msg["id"]), map[string]string{
				"Mcp-Session-Id": sid,
			})
			if ackResp.StatusCode != http.StatusAccepted {
				t.Fatalf("expected 202 Accepted for elicitation response, got %d", ackResp.StatusCode)
			}
		}
		_, finalMsg := readSSEEvent(t, resp.Body)
		if _, err := (sse.Framer{}).ReadPacket(resp.Body, 1<<20); err != io.EOF {
			t.Fatalf("expected io.EOF after final SSE tool result, got %v", err)
		}
		return finalMsg
	}

	// Accept flow.
	final := runElicitCall(10, `{"message":"Apply SSH change?"}`, []func(any) string{
		func(id any) string {
			b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"action": "accept", "content": map[string]any{"confirm": true}}})
			return string(b)
		},
	})
	sc := final["result"].(map[string]any)["structuredContent"].(map[string]any)
	if sc["action"] != "accept" || sc["content"].(map[string]any)["confirm"] != true {
		t.Fatalf("unexpected accept result: %+v", final)
	}

	// Decline and cancel flows.
	for _, action := range []string{"decline", "cancel"} {
		f := runElicitCall(11, `{"message":"Proceed?"}`, []func(any) string{
			func(id any) string {
				b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"action": action}})
				return string(b)
			},
		})
		if got := f["result"].(map[string]any)["structuredContent"].(map[string]any)["action"]; got != action {
			t.Fatalf("expected %s, got %+v", action, f)
		}
	}

	// Sequential double elicitation on one POST.
	twice := runElicitCall(12, `{"message":"twice"}`, []func(any) string{
		func(id any) string {
			b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"action": "accept", "content": map[string]any{"confirm": true}}})
			return string(b)
		},
		func(id any) string {
			b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"action": "decline"}})
			return string(b)
		},
	})
	if got := twice["result"].(map[string]any)["structuredContent"].(map[string]any)["action"]; got != "accept+decline" {
		t.Fatalf("expected accept+decline, got %+v", twice)
	}

	// Tool error after elicitation stays SSE CallToolResult{isError:true}.
	errFinal := runElicitCall(13, `{"message":"fail-after"}`, []func(any) string{
		func(id any) string {
			b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"action": "accept"}})
			return string(b)
		},
	})
	resMap := errFinal["result"].(map[string]any)
	if resMap["isError"] != true {
		t.Fatalf("expected isError:true SSE tool result, got %+v", errFinal)
	}
}

func TestMCPHTTPElicitationGETFallbackSingleSubscriberAndSessionIsolation(t *testing.T) {
	t.Parallel()

	cli := newTestHTTPClient(t)
	httpSrv, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = httpSrv.Close(context.Background()) })

	proto := mcp.NewStreamableHTTPProtocol()
	srv := server.New(server.WithTransports(httpSrv), server.WithProtocols(proto))
	_ = server.RegisterTypedUnary(srv, &contract.Operation{
		Service: "ops.v1.Control", Name: "Ask", Pattern: contract.PatternUnary,
	}, func(ctx context.Context, _ *struct{}) (*elicitToolResp, error) {
		res, err := proto.Elicit(ctx, &mcp.ElicitationRequest{Message: "confirm via GET SSE"})
		if err != nil {
			return nil, err
		}
		return &elicitToolResp{Action: string(res.Action)}, nil
	})
	proto.BindServer(srv)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = srv.Serve(ctx) }()
	targetURL := "http://" + httpSrv.Addr() + "/mcp"

	initA, _ := doMCPHTTP(t, cli, http.MethodPost, targetURL,
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"capabilities":{"elicitation":{"form":{}}}}}`, nil)
	sidA := initA.Header.Get("Mcp-Session-Id")
	initB, _ := doMCPHTTP(t, cli, http.MethodPost, targetURL,
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"capabilities":{"elicitation":{"form":{}}}}}`, nil)
	sidB := initB.Header.Get("Mcp-Session-Id")

	// Without Accept: text/event-stream and without GET SSE stream -> fails fast with failed_precondition.
	_, noChanRaw := doMCPHTTP(t, cli, http.MethodPost, targetURL,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"ops.v1.Control.Ask","arguments":{}}}`,
		map[string]string{"Mcp-Session-Id": sidA, "Accept": "application/json"})
	if !strings.Contains(string(noChanRaw), "failed_precondition") {
		t.Fatalf("expected failed_precondition without SSE channel, got %s", noChanRaw)
	}

	// Open TWO GET /mcp SSE streams for sidA. Request must land on EXACTLY ONE stream.
	openGET := func(sid string) *http.Response {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
		req.Header.Set("Mcp-Session-Id", sid)
		req.Header.Set("Accept", "text/event-stream")
		r, err := cli.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if r.StatusCode != http.StatusOK {
			t.Fatalf("GET /mcp status=%d", r.StatusCode)
		}
		return r
	}
	sse1 := openGET(sidA)
	defer sse1.Body.Close()
	sse2 := openGET(sidA)
	defer sse2.Body.Close()

	type evMsg struct {
		idx int
		msg map[string]any
	}
	evCh := make(chan evMsg, 2)
	readOne := func(idx int, r io.Reader) {
		pkt, err := (sse.Framer{}).ReadPacket(r, 1<<20)
		if err != nil {
			return
		}
		var m map[string]any
		if json.Unmarshal(pkt.Payload, &m) == nil {
			evCh <- evMsg{idx: idx, msg: m}
		}
	}
	go readOne(1, sse1.Body)
	go readOne(2, sse2.Body)

	postDone := make(chan []byte, 1)
	go func() {
		resp, raw := doMCPHTTP(t, cli, http.MethodPost, targetURL,
			`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"ops.v1.Control.Ask","arguments":{}}}`,
			map[string]string{"Mcp-Session-Id": sidA, "Accept": "application/json"})
		if !strings.HasPrefix(resp.Header.Get("Content-Type"), "application/json") {
			t.Errorf("expected plain application/json on POST when using GET fallback, got %q", resp.Header.Get("Content-Type"))
		}
		postDone <- raw
	}()

	got := <-evCh
	if got.msg["method"] != mcp.ElicitationMethod {
		t.Fatalf("unexpected GET SSE message: %+v", got.msg)
	}
	reqID := got.msg["id"]

	// Session isolation: sidB posting a response for sidA's reqID MUST NOT resolve sidA!
	spoofBytes, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": reqID, "result": map[string]any{"action": "decline"}})
	spoofResp, _ := doMCPHTTP(t, cli, http.MethodPost, targetURL, string(spoofBytes), map[string]string{"Mcp-Session-Id": sidB})
	if spoofResp.StatusCode != http.StatusAccepted {
		t.Fatalf("spoof response status=%d", spoofResp.StatusCode)
	}
	select {
	case raw := <-postDone:
		t.Fatalf("session B resolved session A's elicitation! resp=%s", raw)
	case <-time.After(80 * time.Millisecond):
	}

	// Real reply from sidA resolves the POST.
	realBytes, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": reqID, "result": map[string]any{"action": "accept"}})
	doMCPHTTP(t, cli, http.MethodPost, targetURL, string(realBytes), map[string]string{"Mcp-Session-Id": sidA})

	postRaw := <-postDone
	if !strings.Contains(string(postRaw), `"action":"accept"`) {
		t.Fatalf("expected accept in POST response, got %s", postRaw)
	}
	// Verify second GET stream did NOT receive a duplicate request.
	select {
	case dup := <-evCh:
		t.Fatalf("elicitation/create was duplicated to second GET SSE subscriber: %+v", dup)
	default:
	}
}

func TestMCPElicitationCapabilitiesURLModeAndCompleteAndRequiredError(t *testing.T) {
	t.Parallel()

	cli := newTestHTTPClient(t)
	httpSrv, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = httpSrv.Close(context.Background()) })

	proto := mcp.NewStreamableHTTPProtocol()
	srv := server.New(server.WithTransports(httpSrv), server.WithProtocols(proto))
	_ = server.RegisterTypedUnary(srv, &contract.Operation{
		Service: "ops.v1.Auth", Name: "URLFlow", Pattern: contract.PatternUnary,
	}, func(ctx context.Context, _ *struct{}) (*elicitToolResp, error) {
		res, err := proto.Elicit(ctx, &mcp.ElicitationRequest{
			Mode:          mcp.ElicitationModeURL,
			Message:       "Complete approval in browser",
			URL:           "https://example.com/approve?id=el-1",
			ElicitationID: "el-1",
		})
		if err != nil {
			return nil, err
		}
		info, _ := proto.SessionInfo(ctx)
		_ = proto.NotifyElicitationComplete(ctx, info.ID, "el-1")
		return &elicitToolResp{Action: string(res.Action)}, nil
	})
	_ = server.RegisterTypedUnary(srv, &contract.Operation{
		Service: "ops.v1.Auth", Name: "FormOnly", Pattern: contract.PatternUnary,
	}, func(ctx context.Context, _ *struct{}) (*elicitToolResp, error) {
		res, err := proto.Elicit(ctx, &mcp.ElicitationRequest{Message: "need confirm"})
		if err != nil {
			return nil, err
		}
		return &elicitToolResp{Action: string(res.Action)}, nil
	})
	_ = server.RegisterTypedUnary(srv, &contract.Operation{
		Service: "ops.v1.Auth", Name: "NeedURL", Pattern: contract.PatternUnary,
	}, func(_ context.Context, _ *struct{}) (*elicitToolResp, error) {
		return nil, mcp.URLElicitationRequiredError("URL approval required", mcp.ElicitationRequest{
			Message:       "Approve externally",
			URL:           "https://example.com/oob",
			ElicitationID: "el-2",
		})
	})
	proto.BindServer(srv)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = srv.Serve(ctx) }()
	targetURL := "http://" + httpSrv.Addr() + "/mcp"

	// Client without elicitation capability -> immediate CodeUnimplemented without SSE upgrade.
	initNone, _ := doMCPHTTP(t, cli, http.MethodPost, targetURL, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"capabilities":{}}}`, nil)
	sidNone := initNone.Header.Get("Mcp-Session-Id")
	rNone, rawNone := doMCPHTTP(t, cli, http.MethodPost, targetURL,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"ops.v1.Auth.FormOnly","arguments":{}}}`,
		map[string]string{"Mcp-Session-Id": sidNone, "Accept": "application/json, text/event-stream"})
	if !strings.HasPrefix(rNone.Header.Get("Content-Type"), "application/json") || !strings.Contains(string(rawNone), "unimplemented") {
		t.Fatalf("expected JSON unimplemented without upgrade, got ct=%q body=%s", rNone.Header.Get("Content-Type"), rawNone)
	}

	// Client with form-only ({}) -> URL mode returns unimplemented.
	initForm, _ := doMCPHTTP(t, cli, http.MethodPost, targetURL, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"capabilities":{"elicitation":{}}}}`, nil)
	sidForm := initForm.Header.Get("Mcp-Session-Id")
	_, rawFormURL := doMCPHTTP(t, cli, http.MethodPost, targetURL,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"ops.v1.Auth.URLFlow","arguments":{}}}`,
		map[string]string{"Mcp-Session-Id": sidForm, "Accept": "application/json, text/event-stream"})
	if !strings.Contains(string(rawFormURL), "unimplemented") {
		t.Fatalf("expected unimplemented for URL mode on form-only client, got %s", rawFormURL)
	}

	// Client with url capability -> URL mode succeeds and receives notifications/elicitation/complete on GET SSE.
	initURL, _ := doMCPHTTP(t, cli, http.MethodPost, targetURL, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"capabilities":{"elicitation":{"url":{}}}}}`, nil)
	sidURL := initURL.Header.Get("Mcp-Session-Id")
	getReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	getReq.Header.Set("Mcp-Session-Id", sidURL)
	getReq.Header.Set("Accept", "text/event-stream")
	getResp, err := cli.Do(getReq)
	if err != nil {
		t.Fatal(err)
	}
	defer getResp.Body.Close()

	postReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, targetURL,
		strings.NewReader(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"ops.v1.Auth.URLFlow","arguments":{}}}`))
	postReq.Header.Set("Content-Type", "application/json")
	postReq.Header.Set("Accept", "application/json, text/event-stream")
	postReq.Header.Set("Mcp-Session-Id", sidURL)
	postResp, err := cli.Do(postReq)
	if err != nil {
		t.Fatal(err)
	}
	defer postResp.Body.Close()
	_, urlMsg := readSSEEvent(t, postResp.Body)
	params := urlMsg["params"].(map[string]any)
	if params["mode"] != "url" || params["elicitationId"] != "el-1" {
		t.Fatalf("unexpected url elicitation params: %+v", urlMsg)
	}
	ack, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": urlMsg["id"], "result": map[string]any{"action": "accept"}})
	doMCPHTTP(t, cli, http.MethodPost, targetURL, string(ack), map[string]string{"Mcp-Session-Id": sidURL})
	_, finalURL := readSSEEvent(t, postResp.Body)
	if got := finalURL["result"].(map[string]any)["structuredContent"].(map[string]any)["action"]; got != "accept" {
		t.Fatalf("unexpected final URL result: %+v", finalURL)
	}
	_, completeMsg := readSSEEvent(t, getResp.Body)
	if completeMsg["method"] != mcp.ElicitationCompleteMethod || completeMsg["params"].(map[string]any)["elicitationId"] != "el-1" {
		t.Fatalf("expected elicitation/complete notification, got %+v", completeMsg)
	}

	// URLElicitationRequiredError returns JSON-RPC code -32042 with data.elicitations.
	_, err32042Raw := doMCPHTTP(t, cli, http.MethodPost, targetURL,
		`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"ops.v1.Auth.NeedURL","arguments":{}}}`,
		map[string]string{"Mcp-Session-Id": sidURL})
	var errOut struct {
		Error *struct {
			Code int            `json:"code"`
			Data map[string]any `json:"data"`
		} `json:"error"`
	}
	if err := json.Unmarshal(err32042Raw, &errOut); err != nil || errOut.Error == nil || errOut.Error.Code != mcp.RPCURLElicitationRequiredCode {
		t.Fatalf("expected JSON-RPC -32042 error, got %s", err32042Raw)
	}
	els, ok := errOut.Error.Data["elicitations"].([]any)
	if !ok || len(els) != 1 {
		t.Fatalf("expected 1 elicitation in -32042 data, got %s", err32042Raw)
	}
}

func TestMCPStdioServerElicitationEOFConcurrencyAndPeerCoexistence(t *testing.T) {
	t.Parallel()

	// Part 1: Full server.Server + stdio.NewServer with MaxConcurrentRequestsPerConn(1).
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()
	defer c2sR.Close()
	defer s2cR.Close()

	srvStdio := stdio.NewServer(c2sR, s2cW)
	cliStdio := stdio.NewClient(s2cR, c2sW)

	proto := mcp.NewStdioProtocol(mcp.WithToolsListChanged(true))
	srv := server.New(
		server.WithTransports(srvStdio),
		server.WithProtocols(proto),
		server.WithMaxConcurrentRequestsPerConn(1),
	)
	_ = server.RegisterTypedUnary(srv, &contract.Operation{
		Service: "ops.v1.Stdio", Name: "Confirm", Pattern: contract.PatternUnary,
	}, func(ctx context.Context, r *elicitToolReq) (*elicitToolResp, error) {
		res, err := proto.Elicit(ctx, &mcp.ElicitationRequest{Message: r.Message})
		if err != nil {
			return nil, err
		}
		return &elicitToolResp{Action: string(res.Action), Content: res.Content}, nil
	})
	proto.BindServer(srv)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	srvDone := make(chan struct{})
	go func() {
		defer close(srvDone)
		_ = srv.Serve(ctx)
	}()

	cliBS, err := cliStdio.OpenByteStream(ctx, transport.Target{}, transport.StreamHead{Scheme: "stdio"})
	if err != nil {
		t.Fatal(err)
	}
	cliPS := transport.Frame(cliBS, ndjson.Framer{}, 1<<20, 1<<20)

	writeJSON := func(v any) {
		t.Helper()
		b, _ := json.Marshal(v)
		if err := cliPS.WritePacket(ctx, &transport.Packet{Payload: b}); err != nil {
			t.Fatalf("WritePacket: %v", err)
		}
	}
	readJSON := func() map[string]any {
		t.Helper()
		pkt, err := cliPS.ReadPacket(ctx)
		if err != nil {
			t.Fatalf("ReadPacket: %v", err)
		}
		var m map[string]any
		if err := json.Unmarshal(pkt.Payload, &m); err != nil {
			t.Fatalf("invalid json %q: %v", pkt.Payload, err)
		}
		return m
	}

	writeJSON(map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "initialize",
		"params": map[string]any{"protocolVersion": "2025-11-25", "capabilities": map[string]any{"elicitation": map[string]any{}}, "clientInfo": map[string]any{"name": "stdio-cli"}},
	})
	initResp := readJSON()
	if initResp["result"].(map[string]any)["protocolVersion"] != "2025-11-25" {
		t.Fatalf("unexpected stdio init: %+v", initResp)
	}
	writeJSON(map[string]any{"jsonrpc": "2.0", "method": "notifications/initialized"})

	// 1. Elicit happy path (works even with MaxConcurrentRequestsPerConn(1)!).
	writeJSON(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": map[string]any{"name": "ops.v1.Stdio.Confirm", "arguments": map[string]any{"message": "Restart sshd?"}}})
	elReq := readJSON()
	if elReq["method"] != mcp.ElicitationMethod {
		t.Fatalf("expected elicitation/create, got %+v", elReq)
	}
	writeJSON(map[string]any{"jsonrpc": "2.0", "id": elReq["id"], "result": map[string]any{"action": "accept", "content": map[string]any{"ok": true}}})
	toolResp := readJSON()
	if got := toolResp["result"].(map[string]any)["structuredContent"].(map[string]any)["action"]; got != "accept" {
		t.Fatalf("unexpected stdio toolResp: %+v", toolResp)
	}

	// 2. Client notifications/cancelled cancels in-flight elicitation and suppresses response.
	writeJSON(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": map[string]any{"name": "ops.v1.Stdio.Confirm", "arguments": map[string]any{"message": "Cancel this"}}})
	elCancelReq := readJSON()
	if elCancelReq["method"] != mcp.ElicitationMethod {
		t.Fatalf("expected elicitation/create, got %+v", elCancelReq)
	}
	writeJSON(map[string]any{"jsonrpc": "2.0", "method": mcp.CancelledNotificationMethod, "params": map[string]any{"requestId": 3}})
	// Server sends notifications/cancelled for elCancelReq, NOT a response for id:3.
	srvCancelNotif := readJSON()
	if srvCancelNotif["method"] != mcp.CancelledNotificationMethod || srvCancelNotif["params"].(map[string]any)["requestId"] != elCancelReq["id"] {
		t.Fatalf("expected server notifications/cancelled for elicitation, got %+v", srvCancelNotif)
	}

	// 3. Unregister + NotifyToolsListChanged over stdio.
	if !srv.Unregister("ops.v1.Stdio", "Confirm") {
		t.Fatal("expected Unregister to return true")
	}
	lcErrCh := make(chan error, 1)
	go func() {
		lcErrCh <- proto.NotifyToolsListChanged(ctx)
	}()
	lcNotif := readJSON()
	if err := <-lcErrCh; err != nil {
		t.Fatalf("NotifyToolsListChanged: %v", err)
	}
	if lcNotif["method"] != mcp.ToolsListChangedMethod {
		t.Fatalf("expected tools/list_changed over stdio, got %+v", lcNotif)
	}
	writeJSON(map[string]any{"jsonrpc": "2.0", "id": 4, "method": "tools/list"})
	listResp := readJSON()
	if len(listResp["result"].(map[string]any)["tools"].([]any)) != 0 {
		t.Fatalf("expected empty tools after Unregister, got %+v", listResp)
	}

	// 4. EOF while elicitation is pending unblocks cleanly without deadlock.
	_ = server.RegisterTypedUnary(srv, &contract.Operation{
		Service: "ops.v1.Stdio", Name: "WaitEOF", Pattern: contract.PatternUnary,
	}, func(hCtx context.Context, _ *struct{}) (*elicitToolResp, error) {
		_, err := proto.Elicit(hCtx, &mcp.ElicitationRequest{Message: "never answered"})
		return nil, err
	})
	writeJSON(map[string]any{"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": map[string]any{"name": "ops.v1.Stdio.WaitEOF", "arguments": map[string]any{}}})
	_ = readJSON() // elicitation/create
	_ = c2sW.Close()
	_ = s2cW.Close()
	select {
	case <-srvDone:
	case <-time.After(3 * time.Second):
		t.Fatal("server deadlocked on stdio EOF during pending elicitation")
	}
	cancel()

	// Part 2: Peer coexistence (proto.Elicit + peer.Invoke sampling/createMessage on the SAME stdio Peer).
	pc2sR, pc2sW := io.Pipe()
	ps2cR, ps2cW := io.Pipe()
	defer pc2sR.Close()
	defer pc2sW.Close()
	defer ps2cR.Close()
	defer ps2cW.Close()

	pCtx, pCancel := context.WithCancel(t.Context())
	defer pCancel()
	srvPProto := mcp.NewStdioProtocol()
	cliPProto := mcp.NewStdioProtocol(mcp.WithClientCapabilities(map[string]any{
		"elicitation": map[string]any{"form": map[string]any{}},
		"sampling":    map[string]any{},
	}))
	sBS, _ := stdio.NewClient(pc2sR, ps2cW).OpenByteStream(pCtx, transport.Target{}, transport.StreamHead{Scheme: "stdio"})
	cBS, _ := stdio.NewClient(ps2cR, pc2sW).OpenByteStream(pCtx, transport.Target{}, transport.StreamHead{Scheme: "stdio"})
	sPS := transport.Frame(sBS, ndjson.Framer{}, 1<<20, 1<<20)
	cPS := transport.Frame(cBS, ndjson.Framer{}, 1<<20, 1<<20)

	srvPeer := peer.New(sPS, srvPProto, peer.WithRole(peer.RoleServer), peer.WithClassifier(mcp.PeerClassifier))
	cliPeer := peer.New(cPS, cliPProto, peer.WithRole(peer.RoleClient), peer.WithClassifier(mcp.PeerClassifier))

	askSpec := &contract.OperationSpec{
		Operation:   &contract.Operation{Service: "p", Name: "Ask", Pattern: contract.PatternUnary},
		NewRequest:  func() any { return new(struct{}) },
		NewResponse: func() any { return new(elicitToolResp) },
	}
	_ = srvPeer.Handle(askSpec, func(hCtx context.Context, _ *message.Envelope) (*message.Envelope, error) {
		res, err := srvPProto.Elicit(hCtx, &mcp.ElicitationRequest{Message: "via peer"})
		if err != nil {
			return nil, err
		}
		return &message.Envelope{Body: &elicitToolResp{Action: string(res.Action)}}, nil
	})
	_ = cliPeer.Handle(&contract.OperationSpec{
		Operation: &contract.Operation{Service: "elicitation", Name: "create", Pattern: contract.PatternUnary},
	}, func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
		return &message.Envelope{
			Meta: message.Metadata{mcp.HeaderMCPKind: {"raw_rpc"}, mcp.HeaderJSONRPCID: {req.Meta.Get(mcp.HeaderJSONRPCID)}},
			Body: map[string]any{"action": "accept"},
		}, nil
	})
	samplingSpec := &contract.OperationSpec{
		Operation: &contract.Operation{Service: "sampling", Name: "createMessage", Pattern: contract.PatternUnary},
	}
	_ = cliPeer.Handle(samplingSpec, func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
		return &message.Envelope{
			Meta: message.Metadata{mcp.HeaderMCPKind: {"raw_rpc"}, mcp.HeaderJSONRPCID: {req.Meta.Get(mcp.HeaderJSONRPCID)}},
			Body: map[string]any{"text": "sampled"},
		}, nil
	})

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _ = srvPeer.Run(pCtx) }()
	go func() { defer wg.Done(); _ = cliPeer.Run(pCtx) }()

	var callWg sync.WaitGroup
	callWg.Add(2)
	go func() {
		defer callWg.Done()
		res, err := cliPeer.Invoke(pCtx, &message.Envelope{Service: "p", Method: "Ask", Pattern: message.PatternUnary, Body: &struct{}{}}, askSpec)
		if err != nil || res.Body.(*elicitToolResp).Action != "accept" {
			t.Errorf("Peer elicit failed: res=%+v err=%v", res, err)
		}
	}()
	go func() {
		defer callWg.Done()
		res, err := srvPeer.Invoke(pCtx, &message.Envelope{
			Service: "sampling", Method: "createMessage", Pattern: message.PatternUnary,
			Meta: message.Metadata{mcp.HeaderMCPKind: {"raw_rpc"}}, Body: map[string]any{},
		}, samplingSpec)
		if err != nil || res.Body.(map[string]any)["text"] != "sampled" {
			t.Errorf("Peer sampling failed: res=%+v err=%v", res, err)
		}
	}()
	callWg.Wait()
	pCancel()
	_ = pc2sW.Close()
	_ = ps2cW.Close()
	wg.Wait()
}

func TestMCPElicitationTimeoutLateResponseAndSessionDeleteSynctest(t *testing.T) {
	t.Parallel()

	// Part 1: Deterministic stdio elicitation timeout sends notifications/cancelled and drops late response.
	synctest.Test(t, func(t *testing.T) {
		c2sR, c2sW := io.Pipe()
		s2cR, s2cW := io.Pipe()
		defer c2sR.Close()
		defer c2sW.Close()
		defer s2cR.Close()
		defer s2cW.Close()

		srvStdio := stdio.NewServer(c2sR, s2cW)
		cliStdio := stdio.NewClient(s2cR, c2sW)
		proto := mcp.NewStdioProtocol()
		srv := server.New(server.WithTransports(srvStdio), server.WithProtocols(proto))
		var elicitCode atomic.Int32
		_ = server.RegisterTypedUnary(srv, &contract.Operation{
			Service: "t", Name: "Timed", Pattern: contract.PatternUnary,
		}, func(ctx context.Context, _ *struct{}) (*elicitToolResp, error) {
			tCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			_, err := proto.Elicit(tCtx, &mcp.ElicitationRequest{Message: "wait"})
			elicitCode.Store(int32(errors.CodeOf(err)))
			return nil, err
		})
		proto.BindServer(srv)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		srvDone := make(chan struct{})
		go func() {
			defer close(srvDone)
			_ = srv.Serve(ctx)
		}()

		cliBS, _ := cliStdio.OpenByteStream(ctx, transport.Target{}, transport.StreamHead{Scheme: "stdio"})
		cliPS := transport.Frame(cliBS, ndjson.Framer{}, 1<<20, 1<<20)
		_, _ = io.WriteString(c2sW, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"capabilities":{"elicitation":{}}}}`+"\n")
		_, _ = cliPS.ReadPacket(ctx)
		_, _ = io.WriteString(c2sW, `{"jsonrpc":"2.0","method":"notifications/initialized"}`+"\n")
		_, _ = io.WriteString(c2sW, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"t.Timed","arguments":{}}}`+"\n")

		elPkt, _ := cliPS.ReadPacket(ctx)
		var elMsg map[string]any
		_ = json.Unmarshal(elPkt.Payload, &elMsg)
		if elMsg["method"] != mcp.ElicitationMethod {
			t.Fatalf("expected elicitation/create, got %s", elPkt.Payload)
		}

		// Advance virtual clock past 5s timeout.
		time.Sleep(6 * time.Second)
		cancelNotif, _ := cliPS.ReadPacket(ctx)
		if !strings.Contains(string(cancelNotif.Payload), mcp.CancelledNotificationMethod) {
			t.Fatalf("expected notifications/cancelled after timeout, got %s", cancelNotif.Payload)
		}
		toolErrPkt, _ := cliPS.ReadPacket(ctx)
		if !strings.Contains(string(toolErrPkt.Payload), `"isError":true`) || errors.Code(elicitCode.Load()) != errors.CodeDeadlineExceeded {
			t.Fatalf("expected deadline_exceeded error, code=%v pkt=%s", errors.Code(elicitCode.Load()), toolErrPkt.Payload)
		}

		// Late response for the timed-out elicitation must be silently dropped (no -32600).
		lateBytes, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": elMsg["id"], "result": map[string]any{"action": "accept"}})
		_ = cliPS.WritePacket(ctx, &transport.Packet{Payload: lateBytes})
		_, _ = io.WriteString(c2sW, `{"jsonrpc":"2.0","id":3,"method":"ping"}`+"\n")
		pong, _ := cliPS.ReadPacket(ctx)
		if !strings.Contains(string(pong.Payload), `"id":3`) {
			t.Fatalf("expected pong for id:3 without stray error for late response, got %s", pong.Payload)
		}
		cancel()
		_ = c2sW.Close()
		_ = s2cW.Close()
		<-srvDone
	})

	// Part 2: HTTP DELETE /mcp while elicitation is pending unblocks with CodeUnavailable.
	synctest.Test(t, func(t *testing.T) {
		proto := mcp.NewStreamableHTTPProtocol()
		reqCh := make(chan transport.PacketStream, 4)
		tr := &chanPacketTransport{ch: reqCh}
		srv := server.New(server.WithTransports(tr), server.WithProtocols(proto))
		doneErr := make(chan error, 1)
		_ = server.RegisterTypedUnary(srv, &contract.Operation{
			Service: "t", Name: "WaitDel", Pattern: contract.PatternUnary,
		}, func(ctx context.Context, _ *struct{}) (*elicitToolResp, error) {
			_, err := proto.Elicit(ctx, &mcp.ElicitationRequest{Message: "wait delete"})
			doneErr <- err
			return nil, err
		})
		proto.BindServer(srv)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		srvDone := make(chan struct{})
		go func() {
			defer close(srvDone)
			_ = srv.Serve(ctx)
		}()

		initSt := &inMemStream{
			head: transport.StreamHead{Method: http.MethodPost, Path: "/mcp", Headers: message.Metadata{"host": {"127.0.0.1:8080"}, "content-type": {"application/json"}}},
			req:  &transport.Packet{Payload: []byte(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"capabilities":{"elicitation":{}}}}`)},
			resp: make(chan *transport.Packet, 1),
		}
		reqCh <- initSt
		sid := (<-initSt.resp).Headers.Get("mcp-session-id")

		sseSt := &sseCaptureStream{
			head:   transport.StreamHead{Method: http.MethodGet, Path: "/mcp", Headers: message.Metadata{"host": {"127.0.0.1:8080"}, "accept": {"text/event-stream"}, "mcp-session-id": {sid}}},
			events: make(chan *transport.Packet, 8),
			closed: make(chan struct{}),
		}
		reqCh <- sseSt
		synctest.Wait()

		callSt := &inMemStream{
			head: transport.StreamHead{Method: http.MethodPost, Path: "/mcp", Headers: message.Metadata{"host": {"127.0.0.1:8080"}, "content-type": {"application/json"}, "mcp-session-id": {sid}}},
			req:  &transport.Packet{Payload: []byte(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"t.WaitDel","arguments":{}}}`)},
			resp: make(chan *transport.Packet, 1),
		}
		reqCh <- callSt
		<-sseSt.events // elicitation/create delivered

		delSt := &inMemStream{
			head: transport.StreamHead{Method: http.MethodDelete, Path: "/mcp", Headers: message.Metadata{"host": {"127.0.0.1:8080"}, "mcp-session-id": {sid}}},
			req:  &transport.Packet{},
			resp: make(chan *transport.Packet, 1),
		}
		reqCh <- delSt
		synctest.Wait()

		if err := <-doneErr; errors.CodeOf(err) != errors.CodeUnavailable {
			t.Fatalf("expected CodeUnavailable on DELETE /mcp, got %v", err)
		}
		<-callSt.resp
		<-sseSt.closed
		cancel()
		close(reqCh)
		<-srvDone
	})
}

func TestMCPHTTP401WithHashedAPIKeyAndCancelNotification(t *testing.T) {
	t.Parallel()

	cli := newTestHTTPClient(t)
	httpSrv, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = httpSrv.Close(context.Background()) })

	auth := apikey.NewAuthenticator(apikey.WithEntries(apikey.KeyEntry{
		KeySHA256: apikey.HashKey("top-secret-mcp-key"),
		Identity:  security.Identity{Subject: "agent:doctrine", Type: security.PrincipalAgent},
	}))
	proto := mcp.NewStreamableHTTPProtocol()
	srv := server.New(
		server.WithTransports(httpSrv),
		server.WithProtocols(proto),
		server.WithInterceptors(apikey.ServerInterceptor(auth)),
	)
	entered := make(chan struct{})
	cancelled := make(chan struct{})
	type whoResp struct {
		Subject string `json:"subject"`
	}
	_ = server.RegisterTypedUnary(srv, &contract.Operation{
		Service: "auth.v1.Svc", Name: "WhoAmI", Pattern: contract.PatternUnary,
	}, func(ctx context.Context, _ *struct{}) (*whoResp, error) {
		id, _ := security.IdentityFromContext(ctx)
		return &whoResp{Subject: id.Subject}, nil
	})
	_ = server.RegisterTypedUnary(srv, &contract.Operation{
		Service: "auth.v1.Svc", Name: "Block", Pattern: contract.PatternUnary,
	}, func(ctx context.Context, _ *struct{}) (*whoResp, error) {
		close(entered)
		<-ctx.Done()
		close(cancelled)
		return nil, errors.From(ctx.Err())
	})
	proto.BindServer(srv)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = srv.Serve(ctx) }()
	targetURL := "http://" + httpSrv.Addr() + "/mcp"

	// Missing / wrong key -> HTTP 401 across initialize, GET, DELETE.
	for _, tc := range []struct {
		method string
		body   string
		hdr    map[string]string
	}{
		{http.MethodPost, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`, nil},
		{http.MethodPost, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`, map[string]string{"Authorization": "Bearer wrong"}},
		{http.MethodGet, "", map[string]string{"Accept": "text/event-stream", "Mcp-Session-Id": "x"}},
		{http.MethodDelete, "", map[string]string{"Mcp-Session-Id": "x"}},
	} {
		r, _ := doMCPHTTP(t, cli, tc.method, targetURL, tc.body, tc.hdr)
		if r.StatusCode != http.StatusUnauthorized {
			t.Fatalf("%s auth failure status=%d, want 401", tc.method, r.StatusCode)
		}
	}

	authHdr := map[string]string{"Authorization": "Bearer top-secret-mcp-key"}
	initResp, _ := doMCPHTTP(t, cli, http.MethodPost, targetURL, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`, authHdr)
	if initResp.StatusCode != http.StatusOK {
		t.Fatalf("authorized initialize status=%d", initResp.StatusCode)
	}
	sid := initResp.Header.Get("Mcp-Session-Id")

	// Unauthorized tools/call, GET /mcp, and client response POST /mcp with valid sid -> HTTP 401 (NOT 200 isError:true or 202).
	rUnauthCall, _ := doMCPHTTP(t, cli, http.MethodPost, targetURL,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"auth.v1.Svc.WhoAmI","arguments":{}}}`,
		map[string]string{"Mcp-Session-Id": sid})
	if rUnauthCall.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthorized tools/call status=%d, want 401", rUnauthCall.StatusCode)
	}
	rUnauthGET, _ := doMCPHTTP(t, cli, http.MethodGet, targetURL, "",
		map[string]string{"Accept": "text/event-stream", "Mcp-Session-Id": sid})
	if rUnauthGET.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthorized GET /mcp with valid sid status=%d, want 401", rUnauthGET.StatusCode)
	}
	rUnauthResp, _ := doMCPHTTP(t, cli, http.MethodPost, targetURL,
		`{"jsonrpc":"2.0","id":"argos-srv-1","result":{"action":"accept"}}`,
		map[string]string{"Mcp-Session-Id": sid})
	if rUnauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthorized client response POST /mcp status=%d, want 401", rUnauthResp.StatusCode)
	}

	// Authorized tools/call sees injected identity.
	hdr := map[string]string{"Authorization": "Bearer top-secret-mcp-key", "Mcp-Session-Id": sid}
	rWho, rawWho := doMCPHTTP(t, cli, http.MethodPost, targetURL,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"auth.v1.Svc.WhoAmI","arguments":{}}}`, hdr)
	if rWho.StatusCode != http.StatusOK || !strings.Contains(string(rawWho), "agent:doctrine") {
		t.Fatalf("WhoAmI failed: status=%d body=%s", rWho.StatusCode, rawWho)
	}

	// HTTP notifications/cancelled cancels in-flight handler and completes POST cleanly.
	callDone := make(chan []byte, 1)
	go func() {
		_, b := doMCPHTTP(t, cli, http.MethodPost, targetURL,
			`{"jsonrpc":"2.0","id":42,"method":"tools/call","params":{"name":"auth.v1.Svc.Block","arguments":{}}}`, hdr)
		callDone <- b
	}()
	<-entered
	cResp, _ := doMCPHTTP(t, cli, http.MethodPost, targetURL,
		`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":42}}`, hdr)
	if cResp.StatusCode != http.StatusAccepted {
		t.Fatalf("notifications/cancelled status=%d, want 202", cResp.StatusCode)
	}
	<-cancelled
	if raw := <-callDone; !strings.Contains(string(raw), "canceled") {
		t.Fatalf("expected canceled tool result on HTTP POST, got %s", raw)
	}
}

func jsonInt(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}
