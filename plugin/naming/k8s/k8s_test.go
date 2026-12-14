package k8s_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/plugin/naming/k8s"
	"github.com/argos-io/argos/plugin/std/naming/static"
)

func boolPtr(v bool) *bool    { return &v }
func strPtr(v string) *string { return &v }
func i32Ptr(v int32) *int32   { return &v }

type mockK8sServer struct {
	mu       sync.Mutex
	rv       int
	slices   map[string]map[string]any
	watchers []chan string
}

func newMockK8sServer() *mockK8sServer {
	return &mockK8sServer{
		rv:     1,
		slices: make(map[string]map[string]any),
	}
}

func (m *mockK8sServer) setSlice(name string, obj map[string]any) {
	m.mu.Lock()
	m.rv++
	rvStr := fmt.Sprintf("%d", m.rv)
	meta := obj["metadata"].(map[string]any)
	_, existed := m.slices[name]
	meta["resourceVersion"] = rvStr
	m.slices[name] = obj
	evType := "ADDED"
	if existed {
		evType = "MODIFIED"
	}
	b, _ := json.Marshal(map[string]any{"type": evType, "object": obj})
	line := string(b) + "\n"
	for _, ch := range m.watchers {
		select {
		case ch <- line:
		default:
		}
	}
	m.mu.Unlock()
}

func (m *mockK8sServer) triggerGone() {
	m.mu.Lock()
	b, _ := json.Marshal(map[string]any{
		"type": "ERROR",
		"object": map[string]any{
			"status": "Failure",
			"reason": "Expired",
			"code":   410,
		},
	})
	line := string(b) + "\n"
	for _, ch := range m.watchers {
		select {
		case ch <- line:
		default:
		}
	}
	m.mu.Unlock()
}

func (m *mockK8sServer) handler(wantToken string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if wantToken != "" && r.Header.Get("Authorization") != "Bearer "+wantToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.URL.Path == "/version" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"major":"1","minor":"32"}`))
			return
		}

		q := r.URL.Query()
		if q.Get("watch") == "true" {
			w.Header().Set("Content-Type", "application/json")
			ch := make(chan string, 16)
			m.mu.Lock()
			m.watchers = append(m.watchers, ch)
			curRV := m.rv
			m.mu.Unlock()

			fl, _ := w.(http.Flusher)
			w.WriteHeader(http.StatusOK)
			if fl != nil {
				fl.Flush()
			}
			// Send a BOOKMARK first to exercise bookmark handling.
			bm, _ := json.Marshal(map[string]any{
				"type":   "BOOKMARK",
				"object": map[string]any{"metadata": map[string]any{"resourceVersion": fmt.Sprintf("%d", curRV)}},
			})
			_, _ = w.Write(append(bm, '\n'))
			if fl != nil {
				fl.Flush()
			}

			for {
				select {
				case <-r.Context().Done():
					return
				case line := <-ch:
					_, _ = w.Write([]byte(line))
					if fl != nil {
						fl.Flush()
					}
					if len(line) > 0 && (containsGone(line)) {
						return
					}
				}
			}
		}

		m.mu.Lock()
		items := make([]map[string]any, 0, len(m.slices))
		for _, sl := range m.slices {
			items = append(items, sl)
		}
		resp := map[string]any{
			"metadata": map[string]any{"resourceVersion": fmt.Sprintf("%d", m.rv)},
			"items":    items,
		}
		body, _ := json.Marshal(resp)
		m.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	})
}

func containsGone(s string) bool {
	var ev struct {
		Type string `json:"type"`
	}
	_ = json.Unmarshal([]byte(s), &ev)
	return ev.Type == "ERROR"
}

func TestK8sResolveFiltersNotReadyAndParsesZonePort(t *testing.T) {
	t.Parallel()

	mock := newMockK8sServer()
	mock.setSlice("orders-slice-1", map[string]any{
		"metadata":    map[string]any{"name": "orders-slice-1", "namespace": "prod", "labels": map[string]string{"version": "v2"}},
		"addressType": "IPv4",
		"ports": []map[string]any{
			{"name": "metrics", "port": 9090, "protocol": "TCP"},
			{"name": "grpc", "port": 8443, "protocol": "TCP"},
		},
		"endpoints": []map[string]any{
			{
				"addresses":  []string{"10.0.1.10"},
				"conditions": map[string]any{"ready": true, "terminating": false},
				"zone":       "us-east-1a",
				"nodeName":   "node-a",
				"targetRef":  map[string]any{"name": "orders-pod-1"},
			},
			{
				"addresses":  []string{"10.0.1.11"},
				"conditions": map[string]any{"ready": false},
				"zone":       "us-east-1b",
			},
			{
				"addresses":  []string{"10.0.1.12"},
				"conditions": map[string]any{"ready": true, "terminating": true},
				"zone":       "us-east-1c",
			},
		},
	})
	mock.setSlice("orders-slice-v6", map[string]any{
		"metadata":    map[string]any{"name": "orders-slice-v6", "namespace": "prod"},
		"addressType": "IPv6",
		"ports": []map[string]any{
			{"name": "grpc", "port": 8443, "protocol": "TCP"},
		},
		"endpoints": []map[string]any{
			{
				"addresses":  []string{"fd00::1"},
				"conditions": map[string]any{"ready": true},
				"zone":       "us-east-1b",
			},
		},
	})

	srv := httptest.NewServer(mock.handler("k8s-secret-token"))
	defer srv.Close()

	reg, err := k8s.New(
		k8s.WithAPIServer(srv.URL),
		k8s.WithNamespace("default"),
		k8s.WithToken("k8s-secret-token"),
	)
	if err != nil {
		t.Fatalf("k8s.New failed: %v", err)
	}
	defer reg.Stop(context.Background())

	if err := reg.Ready(t.Context()); err != nil {
		t.Fatalf("Ready failed: %v", err)
	}

	eps, err := reg.Resolve(t.Context(), "prod/orders:grpc")
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if len(eps) != 2 {
		t.Fatalf("expected 2 ready endpoints (excluding unready & terminating), got %+v", eps)
	}
	if eps[0].Address != "10.0.1.10:8443" || eps[0].Metadata["zone"] != "us-east-1a" || eps[0].Metadata["version"] != "v2" {
		t.Fatalf("unexpected IPv4 endpoint: %+v", eps[0])
	}
	if eps[1].Address != "[fd00::1]:8443" || eps[1].Metadata["zone"] != "us-east-1b" {
		t.Fatalf("unexpected IPv6 endpoint: %+v", eps[1])
	}
}

func TestK8sWatchIncrementalUpdatesAnd410Relist(t *testing.T) {
	t.Parallel()

	mock := newMockK8sServer()
	mock.setSlice("svc-s1", map[string]any{
		"metadata": map[string]any{"name": "svc-s1"},
		"ports":    []map[string]any{{"name": "http", "port": 8080}},
		"endpoints": []map[string]any{
			{"addresses": []string{"10.1.0.1"}, "conditions": map[string]any{"ready": true}, "zone": "z1"},
		},
	})

	srv := httptest.NewServer(mock.handler(""))
	defer srv.Close()

	reg, err := k8s.New(
		k8s.WithAPIServer(srv.URL),
		k8s.WithNamespace("default"),
		k8s.WithPortName("http"),
		k8s.WithReconnectBackoff(10*time.Millisecond, 50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("k8s.New failed: %v", err)
	}
	defer reg.Stop(context.Background())

	wCtx, wCancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer wCancel()

	evCh, err := reg.Watch(wCtx, "api")
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}

	ev1 := <-evCh
	if len(ev1.Endpoints) != 1 || ev1.Endpoints[0].Address != "10.1.0.1:8080" {
		t.Fatalf("unexpected initial watch snapshot: %+v", ev1)
	}

	// Give Watch goroutine a brief moment to open the streaming watch request, then push ADDED slice.
	time.Sleep(25 * time.Millisecond)
	mock.setSlice("svc-s2", map[string]any{
		"metadata": map[string]any{"name": "svc-s2"},
		"ports":    []map[string]any{{"name": "http", "port": 8080}},
		"endpoints": []map[string]any{
			{"addresses": []string{"10.1.0.2"}, "conditions": map[string]any{"ready": true}, "zone": "z2"},
		},
	})
	ev2 := <-evCh
	if len(ev2.Endpoints) != 2 {
		t.Fatalf("expected 2 endpoints on ADDED, got %+v", ev2)
	}

	// Update slice directly in backend state and trigger 410 Gone to verify relist recovery.
	mock.mu.Lock()
	mock.slices["svc-s1"] = map[string]any{
		"metadata": map[string]any{"name": "svc-s1", "resourceVersion": "999"},
		"ports":    []map[string]any{{"name": "http", "port": 8080}},
		"endpoints": []map[string]any{
			{"addresses": []string{"10.1.0.1"}, "conditions": map[string]any{"ready": false}},
			{"addresses": []string{"10.1.0.3"}, "conditions": map[string]any{"ready": true}, "zone": "z3"},
		},
	}
	mock.mu.Unlock()
	mock.triggerGone()

	ev3 := <-evCh
	if len(ev3.Endpoints) != 2 || ev3.Endpoints[0].Address != "10.1.0.2:8080" || ev3.Endpoints[1].Address != "10.1.0.3:8080" {
		t.Fatalf("expected clean relist state after 410 Gone, got %+v", ev3)
	}

	wCancel()
	for range evCh {
	}
}

func TestK8sInClusterConfigLoaderAndSelectorIntegration(t *testing.T) {
	t.Parallel()

	mock := newMockK8sServer()
	mock.setSlice("payments-s1", map[string]any{
		"metadata": map[string]any{"name": "payments-s1"},
		"ports":    []map[string]any{{"name": "rpc", "port": 7000}},
		"endpoints": []map[string]any{
			{"addresses": []string{"10.2.0.1"}, "conditions": map[string]any{"ready": true}, "zone": "us-east-1a"},
			{"addresses": []string{"10.2.0.2"}, "conditions": map[string]any{"ready": true}, "zone": "us-west-2a"},
		},
	})

	tlsSrv := httptest.NewTLSServer(mock.handler("cluster-tok"))
	defer tlsSrv.Close()

	// Write the test TLS server's CA certificate, token, and namespace into a temp ServiceAccount dir.
	dir := t.TempDir()
	tokPath := filepath.Join(dir, "token")
	caPath := filepath.Join(dir, "ca.crt")
	nsPath := filepath.Join(dir, "namespace")
	_ = os.WriteFile(tokPath, []byte("cluster-tok\n"), 0600)
	_ = os.WriteFile(nsPath, []byte("billing\n"), 0600)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: tlsSrv.Certificate().Raw})
	_ = os.WriteFile(caPath, caPEM, 0600)

	reg, err := k8s.NewInCluster(
		k8s.WithAPIServer(tlsSrv.URL),
		k8s.WithInClusterPaths(tokPath, caPath, nsPath),
		k8s.WithPortName("rpc"),
	)
	if err != nil {
		t.Fatalf("NewInCluster failed: %v", err)
	}
	defer reg.Stop(context.Background())

	sel := &naming.Selector{
		Registry: reg,
		Routers: []naming.Router{
			static.NewMetadataRouter(static.RouteRule{
				Header:        "x-zone",
				EndpointLabel: "zone",
			}),
		},
		LoadBalancer: &static.RoundRobin{},
	}

	ep, err := sel.Select(t.Context(), "payments", message.Metadata{"x-zone": []string{"us-east-1a"}})
	if err != nil {
		t.Fatalf("Selector.Select with k8s Registry + MetadataRouter failed: %v", err)
	}
	if ep.Address != "10.2.0.1:7000" || ep.Metadata["k8s.namespace"] != "billing" {
		t.Fatalf("unexpected selected k8s endpoint: %+v", ep)
	}
}

var (
	_ = rsa.GenerateKey
	_ = big.NewInt
	_ = x509.ParseCertificate
	_ = rand.Reader
	_ = boolPtr
	_ = strPtr
	_ = i32Ptr
)
