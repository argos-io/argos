package mcp_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/codec/mcp"
	httptransport "github.com/argos-io/argos/plugin/transport/http"
)

func startMCPHTTPWithOpts(t *testing.T, opts ...mcp.Option) string {
	t.Helper()
	httpSrv, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { _ = httpSrv.Close(context.Background()) })
	proto := mcp.NewStreamableHTTPProtocol(opts...)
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

func doMCPReq(t *testing.T, method, url, body string, hdr map[string]string) (*http.Response, []byte) {
	t.Helper()
	var bodyR io.Reader
	if body != "" {
		bodyR = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, url, bodyR)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp, raw
}

func TestMCPSessionValidationDeleteCapacityAndOriginPolicy(t *testing.T) {
	t.Parallel()

	url := startMCPHTTPWithOpts(t, mcp.WithMaxSessions(2))

	// 1. Initialize issues a valid session ID; valid session works on tools/list.
	resp, _ := doMCPReq(t, http.MethodPost, url, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("initialize status = %d, want 200", resp.StatusCode)
	}
	sid1 := resp.Header.Get("Mcp-Session-Id")
	if sid1 == "" {
		t.Fatal("missing Mcp-Session-Id")
	}

	resp, _ = doMCPReq(t, http.MethodPost, url, `{"jsonrpc":"2.0","id":2,"method":"tools/list"}`, map[string]string{
		"Mcp-Session-Id": sid1,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("tools/list with valid session = %d, want 200", resp.StatusCode)
	}

	// 2. Unknown session ID -> HTTP 404.
	resp, _ = doMCPReq(t, http.MethodPost, url, `{"jsonrpc":"2.0","id":3,"method":"tools/list"}`, map[string]string{
		"Mcp-Session-Id": "deadbeef-not-issued",
	})
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown session status = %d, want 404", resp.StatusCode)
	}

	// 3. Capacity cap (MaxSessions=2): 2nd initialize succeeds, 3rd returns HTTP 503.
	resp, _ = doMCPReq(t, http.MethodPost, url, `{"jsonrpc":"2.0","id":4,"method":"initialize","params":{}}`, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("2nd initialize status = %d, want 200", resp.StatusCode)
	}
	resp, _ = doMCPReq(t, http.MethodPost, url, `{"jsonrpc":"2.0","id":5,"method":"initialize","params":{}}`, nil)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("3rd initialize past cap status = %d, want 503", resp.StatusCode)
	}

	// 4. DELETE terminates sid1 -> 204; subsequent use of sid1 -> 404; slot is freed for a new initialize.
	resp, _ = doMCPReq(t, http.MethodDelete, url, "", map[string]string{"Mcp-Session-Id": sid1})
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE valid session = %d, want 204", resp.StatusCode)
	}
	resp, _ = doMCPReq(t, http.MethodDelete, url, "", map[string]string{"Mcp-Session-Id": sid1})
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("DELETE already-terminated session = %d, want 404", resp.StatusCode)
	}
	resp, _ = doMCPReq(t, http.MethodPost, url, `{"jsonrpc":"2.0","id":6,"method":"tools/list"}`, map[string]string{
		"Mcp-Session-Id": sid1,
	})
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("use after DELETE = %d, want 404", resp.StatusCode)
	}
	resp, _ = doMCPReq(t, http.MethodPost, url, `{"jsonrpc":"2.0","id":7,"method":"initialize","params":{}}`, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("initialize after DELETE frees slot = %d, want 200", resp.StatusCode)
	}

	// 5. Loopback DNS-rebinding protection: non-local Origin -> 403, local Origin -> 200.
	resp, _ = doMCPReq(t, http.MethodPost, url, `{"jsonrpc":"2.0","id":8,"method":"ping"}`, map[string]string{
		"Origin": "https://evil.example.com",
	})
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("non-local Origin on loopback status = %d, want 403", resp.StatusCode)
	}
	resp, _ = doMCPReq(t, http.MethodPost, url, `{"jsonrpc":"2.0","id":9,"method":"ping"}`, map[string]string{
		"Origin": "http://localhost:3000",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("local Origin on loopback status = %d, want 200", resp.StatusCode)
	}

	// 6. Explicit Origin allow-list permits listed external Origin and blocks unlisted ones.
	urlAllow := startMCPHTTPWithOpts(t, mcp.WithAllowedOrigins("https://trusted.example.com"))
	resp, _ = doMCPReq(t, http.MethodPost, urlAllow, `{"jsonrpc":"2.0","id":10,"method":"ping"}`, map[string]string{
		"Origin": "https://trusted.example.com",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("allowed Origin status = %d, want 200", resp.StatusCode)
	}
	resp, _ = doMCPReq(t, http.MethodPost, urlAllow, `{"jsonrpc":"2.0","id":11,"method":"ping"}`, map[string]string{
		"Origin": "http://localhost:3000",
	})
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("origin outside explicit allow-list status = %d, want 403", resp.StatusCode)
	}
}

func TestMCPSessionIdleTTLSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		proto := mcp.NewStreamableHTTPProtocol(
			mcp.WithSessionIdleTTL(10 * time.Second),
		)

		// Spin up an in-memory single-request PacketTransport inside synctest bubble.
		reqCh := make(chan *inMemStream, 4)
		tr := &chanStreamTransport{ch: reqCh}
		srv2 := server.New(server.WithTransports(tr), server.WithProtocols(proto))
		proto.BindServer(srv2)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = srv2.Serve(ctx)
		}()

		send := func(payload string, sid string) (status string, respSid string) {
			hdrs := message.Metadata{"host": {"127.0.0.1:8080"}, "content-type": {"application/json"}}
			if sid != "" {
				hdrs.Set("mcp-session-id", sid)
			}
			st := &inMemStream{
				head: transport.StreamHead{Method: http.MethodPost, Path: "/mcp", Headers: hdrs},
				req:  &transport.Packet{Payload: []byte(payload)},
				resp: make(chan *transport.Packet, 1),
			}
			reqCh <- st
			respPkt := <-st.resp
			return respPkt.Attrs["http.status"], respPkt.Headers.Get("mcp-session-id")
		}

		st, sid := send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`, "")
		if st != "200" || sid == "" {
			t.Fatalf("initialize: status=%q sid=%q", st, sid)
		}

		// After 6s (< 10s TTL), session is valid AND refreshes idle timer.
		time.Sleep(6 * time.Second)
		if st, _ = send(`{"jsonrpc":"2.0","id":2,"method":"ping"}`, sid); st != "200" {
			t.Fatalf("ping at 6s: status=%q, want 200", st)
		}

		// Another 6s later (12s total, 6s since last touch) -> still alive!
		time.Sleep(6 * time.Second)
		if st, _ = send(`{"jsonrpc":"2.0","id":3,"method":"ping"}`, sid); st != "200" {
			t.Fatalf("ping at +6s after refresh: status=%q, want 200", st)
		}

		// Sleep 11s (> 10s idle TTL) -> expired, returns HTTP 404!
		time.Sleep(11 * time.Second)
		if st, _ = send(`{"jsonrpc":"2.0","id":4,"method":"ping"}`, sid); st != "404" {
			t.Fatalf("ping after idle TTL expiry: status=%q, want 404", st)
		}

		// Verify conservative destructiveHint on unspecified operation in ProjectTools.
		_ = server.RegisterTypedUnary(srv2, &contract.Operation{
			Service: "demo.v1.Svc", Name: "UnknownOp", Pattern: contract.PatternUnary,
		}, func(_ context.Context, r *addReq) (*addResp, error) { return &addResp{}, nil })
		tools := proto.ProjectTools()
		var found bool
		for _, td := range tools {
			if td.Name == "demo.v1.Svc.UnknownOp" {
				found = true
				if !td.Annotations.DestructiveHint || td.Annotations.ReadOnlyHint {
					raw, _ := json.Marshal(td.Annotations)
					t.Fatalf("unspecified side-effect tool should be potentially destructive: %s", raw)
				}
			}
		}
		if !found {
			t.Fatal("expected demo.v1.Svc.UnknownOp in ProjectTools")
		}

		cancel()
		close(reqCh)
		<-done
	})
}

type chanStreamTransport struct {
	ch chan *inMemStream
}

func (c *chanStreamTransport) Name() string                { return "chan" }
func (c *chanStreamTransport) Addr() string                { return "127.0.0.1:0" }
func (c *chanStreamTransport) Close(context.Context) error { return nil }
func (c *chanStreamTransport) Serve(context.Context, func(context.Context, transport.ByteStream)) error {
	return nil
}
func (c *chanStreamTransport) ServePackets(ctx context.Context, onStream func(context.Context, transport.PacketStream)) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case st, ok := <-c.ch:
			if !ok {
				return nil
			}
			onStream(ctx, st)
		}
	}
}

type inMemStream struct {
	head transport.StreamHead
	req  *transport.Packet
	read bool
	resp chan *transport.Packet
}

func (s *inMemStream) Context() context.Context                              { return context.Background() }
func (s *inMemStream) Head() transport.StreamHead                            { return s.head }
func (s *inMemStream) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (s *inMemStream) ReadPacket(context.Context) (*transport.Packet, error) {
	if s.read {
		return nil, io.EOF
	}
	s.read = true
	return s.req, nil
}
func (s *inMemStream) WritePacket(_ context.Context, pkt *transport.Packet) error {
	s.resp <- pkt
	return nil
}
func (s *inMemStream) Trailers() message.Metadata           { return nil }
func (s *inMemStream) WriteTrailers(message.Metadata) error { return nil }
func (s *inMemStream) CloseWrite() error                    { return nil }
func (s *inMemStream) Close() error                         { return nil }
