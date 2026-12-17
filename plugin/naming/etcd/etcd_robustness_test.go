package etcd_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/plugin/naming/etcd"
)

// rtFunc is an in-memory http.RoundTripper so tests can run inside a
// testing/synctest bubble without real network I/O.
type rtFunc func(*http.Request) (*http.Response, error)

func (f rtFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func jsonResp(v any) *http.Response {
	b, _ := json.Marshal(v)
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(b)),
	}
}

// ctxBody yields data and then blocks until the request context ends,
// emulating a long-lived etcd watch stream.
type ctxBody struct {
	r   *bytes.Reader
	ctx context.Context
}

func (b *ctxBody) Read(p []byte) (int, error) {
	if b.r.Len() > 0 {
		return b.r.Read(p)
	}
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}
func (b *ctxBody) Close() error { return nil }

func b64(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

func epJSON(id, addr string) string {
	b, _ := json.Marshal(naming.Endpoint{ID: id, Address: addr})
	return string(b)
}

func TestEtcdKeepAliveReGrantsLeaseAfterExpiry(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		expired map[string]any // keepalive response for the lost lease
	}{
		{"ttl_zero", map[string]any{"result": map[string]any{"ID": "1"}}},
		{"lease_not_found", map[string]any{"error": map[string]any{"code": 5, "message": "etcdserver: requested lease not found"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				var mu sync.Mutex
				grants := 0
				var putLeases, revoked []string
				hc := &http.Client{Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
					body, _ := io.ReadAll(r.Body)
					var req map[string]any
					_ = json.Unmarshal(body, &req)
					mu.Lock()
					defer mu.Unlock()
					switch r.URL.Path {
					case "/v3/lease/grant":
						grants++
						return jsonResp(map[string]any{"ID": strconv.Itoa(grants), "TTL": "15"}), nil
					case "/v3/kv/put":
						putLeases = append(putLeases, req["lease"].(string))
						return jsonResp(map[string]any{}), nil
					case "/v3/lease/keepalive":
						if req["ID"] == "1" {
							return jsonResp(tc.expired), nil
						}
						return jsonResp(map[string]any{"result": map[string]any{"ID": req["ID"], "TTL": "15"}}), nil
					case "/v3/lease/revoke":
						revoked = append(revoked, req["ID"].(string))
						return jsonResp(map[string]any{}), nil
					default:
						return jsonResp(map[string]any{}), nil
					}
				})}
				reg, err := etcd.New(etcd.WithEndpoints("http://etcd.invalid"), etcd.WithHTTPClient(hc),
					etcd.WithLeaseTTL(15, time.Second))
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				defer reg.Stop(context.Background())
				h, err := reg.Register(t.Context(), "svc", naming.Endpoint{ID: "a", Address: "10.0.0.1:1"})
				if err != nil {
					t.Fatalf("Register: %v", err)
				}
				time.Sleep(5 * time.Second)
				synctest.Wait()

				mu.Lock()
				gotGrants, gotPuts := grants, slices.Clone(putLeases)
				mu.Unlock()
				if gotGrants != 2 || !slices.Equal(gotPuts, []string{"1", "2"}) {
					t.Fatalf("expected re-grant + re-put after lease loss, grants=%d puts=%v", gotGrants, gotPuts)
				}
				if err := h.Deregister(t.Context()); err != nil {
					t.Fatalf("Deregister: %v", err)
				}
				mu.Lock()
				defer mu.Unlock()
				if !slices.Equal(revoked, []string{"2"}) {
					t.Fatalf("Deregister must revoke the current lease, revoked=%v", revoked)
				}
			})
		})
	}
}

func TestEtcdWatchResumesFromLastRevisionAndRelistsOnCompaction(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		ranges, watches := 0, 0
		var startRevs []string
		line := func(v any) []byte {
			b, _ := json.Marshal(v)
			return append(b, '\n')
		}
		hc := &http.Client{Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			defer mu.Unlock()
			switch r.URL.Path {
			case "/v3/kv/range":
				ranges++
				if ranges == 1 {
					return jsonResp(map[string]any{
						"header": map[string]any{"revision": "10"},
						"kvs":    []any{map[string]any{"key": b64("/argos/services/svc/a"), "value": b64(epJSON("a", "10.0.0.1:1"))}},
					}), nil
				}
				// Relist after compaction: the snapshot replaces all prior state.
				return jsonResp(map[string]any{
					"header": map[string]any{"revision": "25"},
					"kvs":    []any{map[string]any{"key": b64("/argos/services/svc/c"), "value": b64(epJSON("c", "10.0.0.3:1"))}},
				}), nil
			case "/v3/watch":
				var req struct {
					Create struct {
						StartRevision string `json:"start_revision"`
					} `json:"create_request"`
				}
				_ = json.Unmarshal(body, &req)
				startRevs = append(startRevs, req.Create.StartRevision)
				watches++
				var buf bytes.Buffer
				switch watches {
				case 1:
					buf.Write(line(map[string]any{"result": map[string]any{"header": map[string]any{"revision": "11"}, "created": true}}))
					buf.Write(line(map[string]any{"result": map[string]any{
						"header": map[string]any{"revision": "12"},
						"events": []any{map[string]any{"kv": map[string]any{
							"key": b64("/argos/services/svc/b"), "value": b64(epJSON("b", "10.0.0.2:1")), "mod_revision": "12",
						}}},
					}}))
					// Stream ends: the client must resume from revision 13.
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(&buf)}, nil
				case 2:
					buf.Write(line(map[string]any{"result": map[string]any{
						"header": map[string]any{"revision": "30"}, "canceled": true, "compact_revision": "20",
					}}))
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(&buf)}, nil
				default:
					buf.Write(line(map[string]any{"result": map[string]any{"header": map[string]any{"revision": "25"}, "created": true}}))
					return &http.Response{StatusCode: http.StatusOK, Body: &ctxBody{r: bytes.NewReader(buf.Bytes()), ctx: r.Context()}}, nil
				}
			}
			return jsonResp(map[string]any{}), nil
		})}
		reg, err := etcd.New(etcd.WithEndpoints("http://etcd.invalid"), etcd.WithHTTPClient(hc))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer reg.Stop(context.Background())
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ch, err := reg.Watch(ctx, "svc")
		if err != nil {
			t.Fatalf("Watch: %v", err)
		}
		ids := func(ev naming.Event) []string {
			var out []string
			for _, ep := range ev.Endpoints {
				out = append(out, ep.ID)
			}
			return out
		}
		for i, want := range [][]string{{"a"}, {"a", "b"}, {"c"}} {
			select {
			case ev := <-ch:
				if got := ids(ev); !slices.Equal(got, want) {
					t.Fatalf("event %d = %v, want %v", i, got, want)
				}
			case <-time.After(time.Minute):
				t.Fatalf("timed out waiting for event %d %v", i, want)
			}
		}
		synctest.Wait()
		mu.Lock()
		gotRevs, gotRanges := slices.Clone(startRevs), ranges
		mu.Unlock()
		if !slices.Equal(gotRevs, []string{"11", "13", "26"}) {
			t.Fatalf("watch start revisions = %v, want [11 13 26]", gotRevs)
		}
		if gotRanges != 2 {
			t.Fatalf("expected exactly one relist after compaction, ranges=%d", gotRanges)
		}
		cancel()
		for range ch {
		}
	})
}

func TestEtcdWatchProgressNotifyWatchdogAndResponseLimitsSynctest(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var watchCalls int
		var sawProgressNotify bool
		var mode string

		hc := &http.Client{Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
			mu.Lock()
			curMode := mode
			mu.Unlock()
			switch curMode {
			case "oversize":
				big := bytes.Repeat([]byte("a"), (16<<20)+16)
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(big))}, nil
			case "huge_err":
				errBody := bytes.Repeat([]byte("X"), 16<<10) // 16 KiB > 4 KiB cap
				return &http.Response{StatusCode: http.StatusBadRequest, Body: io.NopCloser(bytes.NewReader(errBody))}, nil
			case "hang":
				<-r.Context().Done()
				return nil, r.Context().Err()
			}

			body, _ := io.ReadAll(r.Body)
			if r.URL.Path == "/v3/watch" {
				var req struct {
					Create struct {
						ProgressNotify bool `json:"progress_notify"`
					} `json:"create_request"`
				}
				_ = json.Unmarshal(body, &req)
				mu.Lock()
				watchCalls++
				if req.Create.ProgressNotify {
					sawProgressNotify = true
				}
				mu.Unlock()
				// Stalled stream: 200 OK headers, then zero bytes until watchdog cancels r.Context().
				return &http.Response{StatusCode: http.StatusOK, Body: &ctxBody{r: bytes.NewReader(nil), ctx: r.Context()}}, nil
			}
			return jsonResp(map[string]any{
				"header": map[string]any{"revision": "1"},
				"kvs":    []any{},
			}), nil
		})}

		reg, err := etcd.New(
			etcd.WithEndpoints("http://etcd.invalid"),
			etcd.WithHTTPClient(hc),
			etcd.WithRequestTimeout(2*time.Second),
			etcd.WithWatchIdleTimeout(5*time.Second),
		)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer reg.Stop(context.Background())

		// >16 MiB response returns CodeResourceExhausted.
		mu.Lock()
		mode = "oversize"
		mu.Unlock()
		if _, err := reg.Resolve(context.Background(), "svc"); errors.CodeOf(err) != errors.CodeResourceExhausted {
			t.Fatalf("expected CodeResourceExhausted for >16 MiB response, got %v", err)
		}

		// >4 KiB error response snippet is capped to 4 KiB.
		mu.Lock()
		mode = "huge_err"
		mu.Unlock()
		_, err = reg.Resolve(context.Background(), "svc")
		if errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Fatalf("expected CodeInvalidArgument, got %v", err)
		}
		if strings.Count(err.Error(), "X") > 4<<10 {
			t.Fatalf("expected error snippet capped to 4 KiB, got %d bytes", strings.Count(err.Error(), "X"))
		}

		// Unary request timeout aborts hung call even with context.Background().
		mu.Lock()
		mode = "hang"
		mu.Unlock()
		start := time.Now()
		_, err = reg.Resolve(context.Background(), "svc")
		if errors.CodeOf(err) != errors.CodeUnavailable || time.Since(start) != 2*time.Second {
			t.Fatalf("expected 2s unary timeout CodeUnavailable, got err=%v elapsed=%v", err, time.Since(start))
		}

		// Watch sets progress_notify: true and reconnects stalled streams via watchdog.
		mu.Lock()
		mode = ""
		mu.Unlock()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ch, err := reg.Watch(ctx, "svc")
		if err != nil {
			t.Fatalf("Watch: %v", err)
		}
		<-ch
		synctest.Wait()
		mu.Lock()
		if watchCalls != 1 || !sawProgressNotify {
			mu.Unlock()
			t.Fatalf("expected 1 watch call with progress_notify=true, got calls=%d progress=%v", watchCalls, sawProgressNotify)
		}
		mu.Unlock()

		time.Sleep(6 * time.Second)
		synctest.Wait()
		mu.Lock()
		gotWatchCalls := watchCalls
		mu.Unlock()
		if gotWatchCalls < 2 {
			t.Fatalf("expected stalled watch stream to reconnect via watchdog, got %d watch calls", gotWatchCalls)
		}
		cancel()
		for range ch {
		}
	})
}

