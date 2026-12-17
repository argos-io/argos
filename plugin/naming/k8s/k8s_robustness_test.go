package k8s_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/plugin/naming/k8s"
)

// rtFunc is an in-memory http.RoundTripper so tests run inside a
// testing/synctest bubble without real network I/O.
type rtFunc func(*http.Request) (*http.Response, error)

func (f rtFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func respJSON(status int, v any) *http.Response {
	b, _ := json.Marshal(v)
	return &http.Response{StatusCode: status, Body: io.NopCloser(bytes.NewReader(b))}
}

// blockingBody yields data and then blocks until the request context ends,
// emulating an open watch stream that has gone silent.
type blockingBody struct {
	r   *bytes.Reader
	ctx context.Context
}

func (b *blockingBody) Read(p []byte) (int, error) {
	if b.r.Len() > 0 {
		return b.r.Read(p)
	}
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}
func (b *blockingBody) Close() error { return nil }

func sliceObj(name, ip, portName string, port int) map[string]any {
	return map[string]any{
		"metadata":  map[string]any{"name": name},
		"ports":     []map[string]any{{"name": portName, "port": port}},
		"endpoints": []map[string]any{{"addresses": []string{ip}, "conditions": map[string]any{"ready": true}}},
	}
}

func listOf(rv string, items ...map[string]any) map[string]any {
	return map[string]any{"metadata": map[string]any{"resourceVersion": rv}, "items": items}
}

func addrs(ev naming.Event) []string {
	var out []string
	for _, ep := range ev.Endpoints {
		out = append(out, ep.Address)
	}
	return out
}

func TestK8sSelectPortMissingNamedPortIsError(t *testing.T) {
	t.Parallel()
	hc := &http.Client{Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
		return respJSON(http.StatusOK, listOf("5", sliceObj("s1", "10.0.0.1", "metrics", 9090))), nil
	})}
	reg, err := k8s.New(k8s.WithAPIServer("http://k8s.invalid"), k8s.WithHTTPClient(hc))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer reg.Stop(context.Background())

	// Previously this silently fell back to the metrics port 9090.
	eps, err := reg.Resolve(t.Context(), "svc:grpc")
	if errors.CodeOf(err) != errors.CodeNotFound {
		t.Fatalf("expected CodeNotFound for missing named port, got eps=%v err=%v", eps, err)
	}
	if _, ok := err.(*errors.Error); !ok {
		t.Fatalf("expected *errors.Error, got %T", err)
	}
	eps, err = reg.Resolve(t.Context(), "svc:metrics")
	if err != nil || len(eps) != 1 || eps[0].Address != "10.0.0.1:9090" {
		t.Fatalf("existing named port: eps=%v err=%v", eps, err)
	}
}

func TestK8sTokenReloadedOn401AndPeriodically(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	tokPath := filepath.Join(dir, "token")
	if err := os.WriteFile(tokPath, []byte("tok-1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		accepted := "tok-1"
		var seen []string
		hc := &http.Client{Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
			mu.Lock()
			defer mu.Unlock()
			auth := r.Header.Get("Authorization")
			seen = append(seen, auth)
			if auth != "Bearer "+accepted && auth != "Bearer tok-3" {
				return respJSON(http.StatusUnauthorized, map[string]any{"code": 401}), nil
			}
			return respJSON(http.StatusOK, listOf("1", sliceObj("s1", "10.0.0.1", "http", 80))), nil
		})}
		reg, err := k8s.NewInCluster(
			k8s.WithAPIServer("http://k8s.invalid"),
			k8s.WithHTTPClient(hc),
			k8s.WithInClusterPaths(tokPath, filepath.Join(dir, "ca"), filepath.Join(dir, "ns")),
			k8s.WithTokenRefreshInterval(time.Minute),
		)
		if err != nil {
			t.Fatalf("NewInCluster: %v", err)
		}
		defer reg.Stop(context.Background())
		if _, err := reg.Resolve(t.Context(), "svc"); err != nil {
			t.Fatalf("Resolve with initial token: %v", err)
		}

		// Token rotated on disk and the old one revoked: a 401 triggers a reload.
		if err := os.WriteFile(tokPath, []byte("tok-2\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		accepted = "tok-2"
		mu.Unlock()
		if _, err := reg.Resolve(t.Context(), "svc"); err != nil {
			t.Fatalf("Resolve after rotation must reload token on 401: %v", err)
		}

		// Periodic refresh: after the interval the new token is used proactively.
		if err := os.WriteFile(tokPath, []byte("tok-3\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Minute)
		if _, err := reg.Resolve(t.Context(), "svc"); err != nil {
			t.Fatalf("Resolve after refresh interval: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		want := []string{"Bearer tok-1", "Bearer tok-1", "Bearer tok-2", "Bearer tok-3"}
		if !slices.Equal(seen, want) {
			t.Fatalf("Authorization sequence = %v, want %v", seen, want)
		}
	})
}

func TestK8sRelistReplacesStateAndRetriesUntilListSucceeds(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		lists := 0
		var watchRVs []string
		hc := &http.Client{Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
			q := r.URL.Query()
			mu.Lock()
			defer mu.Unlock()
			if q.Get("watch") != "true" {
				lists++
				switch lists {
				case 1:
					return respJSON(http.StatusOK, listOf("10",
						sliceObj("s1", "10.0.0.1", "http", 80), sliceObj("s2", "10.0.0.2", "http", 80))), nil
				case 2:
					return respJSON(http.StatusInternalServerError, map[string]any{}), nil
				default:
					// s1 was deleted while the watch was broken.
					return respJSON(http.StatusOK, listOf("20", sliceObj("s2", "10.0.0.2", "http", 80))), nil
				}
			}
			watchRVs = append(watchRVs, q.Get("resourceVersion"))
			if len(watchRVs) == 1 {
				b, _ := json.Marshal(map[string]any{"type": "ERROR", "object": map[string]any{"code": 410, "reason": "Expired"}})
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(append(b, '\n')))}, nil
			}
			// A watch without resourceVersion would replay existing objects as ADDED.
			var buf bytes.Buffer
			if q.Get("resourceVersion") == "" {
				for _, s := range []map[string]any{sliceObj("s1", "10.0.0.1", "http", 80), sliceObj("s2", "10.0.0.2", "http", 80)} {
					b, _ := json.Marshal(map[string]any{"type": "ADDED", "object": s})
					buf.Write(append(b, '\n'))
				}
			}
			return &http.Response{StatusCode: http.StatusOK, Body: &blockingBody{r: bytes.NewReader(buf.Bytes()), ctx: r.Context()}}, nil
		})}
		reg, err := k8s.New(k8s.WithAPIServer("http://k8s.invalid"), k8s.WithHTTPClient(hc))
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
		for i, want := range [][]string{{"10.0.0.1:80", "10.0.0.2:80"}, {"10.0.0.2:80"}} {
			select {
			case ev := <-ch:
				if got := addrs(ev); !slices.Equal(got, want) {
					t.Fatalf("event %d = %v, want %v", i, got, want)
				}
			case <-time.After(time.Minute):
				t.Fatalf("timed out waiting for event %d %v (stale state merged?)", i, want)
			}
		}
		synctest.Wait()
		mu.Lock()
		gotRVs, gotLists := slices.Clone(watchRVs), lists
		mu.Unlock()
		if !slices.Equal(gotRVs, []string{"10", "20"}) || gotLists != 3 {
			t.Fatalf("watch resourceVersions=%v lists=%d, want [10 20] after a retried relist", gotRVs, gotLists)
		}
		cancel()
		for range ch {
		}
	})
}

func TestK8sWatchTimeoutSecondsAndWatchdogReconnect(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var timeouts []string
		hc := &http.Client{Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
			q := r.URL.Query()
			if q.Get("watch") != "true" {
				return respJSON(http.StatusOK, listOf("7", sliceObj("s1", "10.0.0.1", "http", 80))), nil
			}
			mu.Lock()
			timeouts = append(timeouts, q.Get("timeoutSeconds"))
			mu.Unlock()
			// A stalled stream: headers arrive, then nothing ever again.
			return &http.Response{StatusCode: http.StatusOK, Body: &blockingBody{r: bytes.NewReader(nil), ctx: r.Context()}}, nil
		})}
		reg, err := k8s.New(k8s.WithAPIServer("http://k8s.invalid"), k8s.WithHTTPClient(hc),
			k8s.WithWatchTimeout(10*time.Second))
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
		<-ch
		synctest.Wait()
		mu.Lock()
		if len(timeouts) != 1 || timeouts[0] != "10" {
			mu.Unlock()
			t.Fatalf("expected one watch with timeoutSeconds=10, got %v", timeouts)
		}
		mu.Unlock()

		// Past WatchTimeout + grace the watchdog must abort and reconnect.
		time.Sleep(10*time.Second + 31*time.Second)
		synctest.Wait()
		mu.Lock()
		n := len(timeouts)
		mu.Unlock()
		if n < 2 {
			t.Fatalf("stalled watch not restarted by watchdog: %d watch requests", n)
		}
		cancel()
		for range ch {
		}
	})
}

func TestK8sResponseLimitsErrorTruncationAndUnaryTimeoutSynctest(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var mode string
		hc := &http.Client{Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
			switch mode {
			case "oversize":
				big := bytes.Repeat([]byte("a"), (16<<20)+16)
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(big))}, nil
			case "huge_err":
				errBody := bytes.Repeat([]byte("E"), 16<<10) // 16 KiB > 4 KiB cap
				return &http.Response{StatusCode: http.StatusForbidden, Body: io.NopCloser(bytes.NewReader(errBody))}, nil
			case "hang":
				<-r.Context().Done()
				return nil, r.Context().Err()
			default:
				return respJSON(http.StatusOK, listOf("1")), nil
			}
		})}
		reg, err := k8s.New(
			k8s.WithAPIServer("http://k8s.invalid"),
			k8s.WithHTTPClient(hc),
			k8s.WithRequestTimeout(2*time.Second),
		)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer reg.Stop(context.Background())

		// >16 MiB response returns CodeResourceExhausted on both Resolve and Ready.
		mode = "oversize"
		if _, err := reg.Resolve(context.Background(), "svc"); errors.CodeOf(err) != errors.CodeResourceExhausted {
			t.Fatalf("expected CodeResourceExhausted for >16 MiB Resolve, got %v", err)
		}
		if err := reg.Ready(context.Background()); errors.CodeOf(err) != errors.CodeResourceExhausted {
			t.Fatalf("expected CodeResourceExhausted for >16 MiB Ready, got %v", err)
		}

		// >4 KiB HTTP error snippet is capped at 4 KiB.
		mode = "huge_err"
		_, err = reg.Resolve(context.Background(), "svc")
		if errors.CodeOf(err) != errors.CodePermissionDenied {
			t.Fatalf("expected CodePermissionDenied, got %v", err)
		}
		if len(err.Error()) > (4<<10)+128 {
			t.Fatalf("expected error snippet capped to 4 KiB, got len=%d", len(err.Error()))
		}

		// Unary request timeout aborts hung call even with context.Background().
		mode = "hang"
		start := time.Now()
		_, err = reg.Resolve(context.Background(), "svc")
		elapsed := time.Since(start)
		if errors.CodeOf(err) != errors.CodeUnavailable {
			t.Fatalf("expected CodeUnavailable on unary timeout, got %v", err)
		}
		if elapsed != 2*time.Second {
			t.Fatalf("expected 2s unary timeout, elapsed=%v", elapsed)
		}
	})
}

