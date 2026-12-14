package etcd_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/plugin/naming/etcd"
)

type mockEtcdKV struct {
	key   string
	value string
	lease string
}

type mockEtcdEvent struct {
	typ string
	kv  mockEtcdKV
	rev int64
}

type mockEtcdServer struct {
	mu         sync.Mutex
	rev        int64
	leaseSeq   int64
	store      map[string]mockEtcdKV
	leases     map[string][]string
	keepAlives atomic.Int32
	watchers   []chan mockEtcdEvent
}

func newMockEtcdServer() *mockEtcdServer {
	return &mockEtcdServer{
		rev:    1,
		store:  make(map[string]mockEtcdKV),
		leases: make(map[string][]string),
	}
}

func (m *mockEtcdServer) emit(typ string, kv mockEtcdKV, rev int64) {
	ev := mockEtcdEvent{typ: typ, kv: kv, rev: rev}
	for _, ch := range m.watchers {
		select {
		case ch <- ev:
		default:
		}
	}
}

func (m *mockEtcdServer) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")

		switch r.URL.Path {
		case "/v3/lease/grant":
			m.mu.Lock()
			m.leaseSeq++
			id := fmt.Sprintf("%d", 1000+m.leaseSeq)
			m.leases[id] = nil
			m.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ID": id, "TTL": "15"})

		case "/v3/lease/keepalive":
			m.keepAlives.Add(1)
			var req struct {
				ID string `json:"ID"`
			}
			_ = json.Unmarshal(body, &req)
			_ = json.NewEncoder(w).Encode(map[string]any{"result": map[string]any{"ID": req.ID, "TTL": "15"}})

		case "/v3/lease/revoke":
			var req struct {
				ID string `json:"ID"`
			}
			_ = json.Unmarshal(body, &req)
			m.mu.Lock()
			keys := m.leases[req.ID]
			delete(m.leases, req.ID)
			for _, k := range keys {
				if kv, ok := m.store[k]; ok {
					m.rev++
					delete(m.store, k)
					m.emit("DELETE", kv, m.rev)
				}
			}
			m.mu.Unlock()
			_, _ = w.Write([]byte(`{}`))

		case "/v3/kv/put":
			var req struct {
				Key   string `json:"key"`
				Value string `json:"value"`
				Lease string `json:"lease"`
			}
			_ = json.Unmarshal(body, &req)
			kb, _ := base64.StdEncoding.DecodeString(req.Key)
			vb, _ := base64.StdEncoding.DecodeString(req.Value)
			m.mu.Lock()
			m.rev++
			kv := mockEtcdKV{key: string(kb), value: string(vb), lease: req.Lease}
			m.store[kv.key] = kv
			if req.Lease != "" {
				m.leases[req.Lease] = append(m.leases[req.Lease], kv.key)
			}
			m.emit("PUT", kv, m.rev)
			m.mu.Unlock()
			_, _ = w.Write([]byte(`{}`))

		case "/v3/kv/deleterange":
			var req struct {
				Key string `json:"key"`
			}
			_ = json.Unmarshal(body, &req)
			kb, _ := base64.StdEncoding.DecodeString(req.Key)
			k := string(kb)
			m.mu.Lock()
			if kv, ok := m.store[k]; ok {
				m.rev++
				delete(m.store, k)
				m.emit("DELETE", kv, m.rev)
			}
			m.mu.Unlock()
			_, _ = w.Write([]byte(`{}`))

		case "/v3/kv/range":
			var req struct {
				Key      string `json:"key"`
				RangeEnd string `json:"range_end"`
			}
			_ = json.Unmarshal(body, &req)
			kb, _ := base64.StdEncoding.DecodeString(req.Key)
			rb, _ := base64.StdEncoding.DecodeString(req.RangeEnd)
			m.mu.Lock()
			var kvs []map[string]any
			for k, v := range m.store {
				if len(rb) > 0 {
					if strings.HasPrefix(k, string(kb)) || (bytes.Compare([]byte(k), kb) >= 0 && (bytes.Equal(rb, []byte{0}) || bytes.Compare([]byte(k), rb) < 0)) {
						kvs = append(kvs, map[string]any{
							"key":   base64.StdEncoding.EncodeToString([]byte(k)),
							"value": base64.StdEncoding.EncodeToString([]byte(v.value)),
						})
					}
				} else if k == string(kb) {
					kvs = append(kvs, map[string]any{
						"key":   base64.StdEncoding.EncodeToString([]byte(k)),
						"value": base64.StdEncoding.EncodeToString([]byte(v.value)),
					})
				}
			}
			revStr := fmt.Sprintf("%d", m.rev)
			m.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"header": map[string]any{"revision": revStr},
				"kvs":    kvs,
			})

		case "/v3/watch":
			ch := make(chan mockEtcdEvent, 32)
			m.mu.Lock()
			m.watchers = append(m.watchers, ch)
			revStr := fmt.Sprintf("%d", m.rev)
			m.mu.Unlock()

			fl, _ := w.(http.Flusher)
			w.WriteHeader(http.StatusOK)
			ack, _ := json.Marshal(map[string]any{
				"result": map[string]any{
					"header": map[string]any{"revision": revStr},
				},
			})
			_, _ = w.Write(append(ack, '\n'))
			if fl != nil {
				fl.Flush()
			}

			for {
				select {
				case <-r.Context().Done():
					return
				case ev := <-ch:
					msg, _ := json.Marshal(map[string]any{
						"result": map[string]any{
							"header": map[string]any{"revision": fmt.Sprintf("%d", ev.rev)},
							"events": []map[string]any{{
								"type": ev.typ,
								"kv": map[string]any{
									"key":   base64.StdEncoding.EncodeToString([]byte(ev.kv.key)),
									"value": base64.StdEncoding.EncodeToString([]byte(ev.kv.value)),
								},
							}},
						},
					})
					_, _ = w.Write(append(msg, '\n'))
					if fl != nil {
						fl.Flush()
					}
				}
			}

		default:
			http.NotFound(w, r)
		}
	})
}

func TestEtcdRegisterResolveWatchKeepAliveAndDeregister(t *testing.T) {
	t.Parallel()

	mock := newMockEtcdServer()
	srv := httptest.NewServer(mock.handler())
	defer srv.Close()

	reg, err := etcd.New(
		etcd.WithEndpoints(srv.URL),
		etcd.WithPrefix("/argos/services/"),
		etcd.WithLeaseTTL(15, 20*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("etcd.New failed: %v", err)
	}
	defer reg.Stop(context.Background())

	if err := reg.Ready(t.Context()); err != nil {
		t.Fatalf("Ready failed: %v", err)
	}

	h1, err := reg.Register(t.Context(), "orders.v1.OrderService", naming.Endpoint{
		ID:       "inst-1",
		Address:  "10.0.0.1:9000",
		Weight:   10,
		Metadata: map[string]string{"env": "prod"},
	})
	if err != nil {
		t.Fatalf("Register[1] failed: %v", err)
	}

	eps, err := reg.Resolve(t.Context(), "orders.v1.OrderService")
	if err != nil || len(eps) != 1 || eps[0].Address != "10.0.0.1:9000" {
		t.Fatalf("Resolve mismatch: err=%v eps=%+v", err, eps)
	}

	wCtx, wCancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer wCancel()
	evCh, err := reg.Watch(wCtx, "orders.v1.OrderService")
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}
	ev1 := <-evCh
	if len(ev1.Endpoints) != 1 {
		t.Fatalf("expected 1 initial endpoint in watch, got %+v", ev1)
	}

	// Register a second instance -> Watch should observe PUT.
	time.Sleep(30 * time.Millisecond)
	h2, err := reg.Register(t.Context(), "orders.v1.OrderService", naming.Endpoint{
		ID:      "inst-2",
		Address: "10.0.0.2:9000",
	})
	if err != nil {
		t.Fatalf("Register[2] failed: %v", err)
	}
	ev2 := <-evCh
	if len(ev2.Endpoints) != 2 {
		t.Fatalf("expected 2 endpoints after second Register, got %+v", ev2)
	}

	// Wait briefly to confirm keepalive ticks ran.
	deadline := time.Now().Add(time.Second)
	for mock.keepAlives.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if mock.keepAlives.Load() < 2 {
		t.Fatalf("expected >= 2 lease keepalives, got %d", mock.keepAlives.Load())
	}

	// Deregister inst-1 -> Watch should observe DELETE leaving only inst-2.
	if err := h1.Deregister(t.Context()); err != nil {
		t.Fatalf("Deregister[1] failed: %v", err)
	}
	ev3 := <-evCh
	if len(ev3.Endpoints) != 1 || ev3.Endpoints[0].ID != "inst-2" {
		t.Fatalf("expected only inst-2 after Deregister[1], got %+v", ev3)
	}
	_ = h2.Deregister(t.Context())
	wCancel()
	for range evCh {
	}
}

func TestEtcdMultiEndpointFailoverAndAppDeregisterHook(t *testing.T) {
	t.Parallel()

	// Dead endpoint #1 + healthy endpoint #2
	deadSrv := httptest.NewServer(http.NotFoundHandler())
	deadURL := deadSrv.URL
	deadSrv.Close()

	mock := newMockEtcdServer()
	liveSrv := httptest.NewServer(mock.handler())
	defer liveSrv.Close()

	reg, err := etcd.New(
		etcd.WithEndpoints(deadURL, liveSrv.URL),
		etcd.WithLeaseTTL(10, 50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("etcd.New failed: %v", err)
	}
	defer reg.Stop(context.Background())

	handle, err := reg.Register(t.Context(), "users.v1.UserService", naming.Endpoint{
		ID:      "user-node-1",
		Address: "10.9.0.1:8080",
	})
	if err != nil {
		t.Fatalf("Register failover failed: %v", err)
	}

	eps, err := reg.Resolve(t.Context(), "users.v1.UserService")
	if err != nil || len(eps) != 1 {
		t.Fatalf("Resolve failover failed: err=%v eps=%+v", err, eps)
	}

	// Bind handle.Deregister as App deregister hook and trigger App.Shutdown.
	a := app.New(
		app.WithName("etcd-hook-test"),
		app.WithDrainTimings(5*time.Millisecond, 500*time.Millisecond),
		app.WithDeregisterHook(handle.Deregister),
	)
	if err := a.Start(t.Context()); err != nil {
		t.Fatalf("App.Start failed: %v", err)
	}
	if err := a.Shutdown(t.Context()); err != nil {
		t.Fatalf("App.Shutdown failed: %v", err)
	}

	epsAfter, err := reg.Resolve(t.Context(), "users.v1.UserService")
	if err != nil {
		t.Fatalf("Resolve after Shutdown failed: %v", err)
	}
	if len(epsAfter) != 0 {
		t.Fatalf("expected 0 endpoints after App deregister hook, got %+v", epsAfter)
	}
}
