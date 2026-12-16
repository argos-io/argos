// Package admin implements Argos's isolated runtime introspection and health
// server (/healthz, /readyz, /debug/pprof/*, /introspect/manifest,
// /introspect/config, /introspect/governance) using zero third-party dependencies.
package admin

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/pprof"
	"sync"
	"time"

	"github.com/argos-io/argos/core/app"
	argoserr "github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/plugin"
)

// Options configures an isolated Admin introspection Server.
type Options struct {
	ListenAddr          string
	App                 *app.App
	GovernanceProviders map[string]func() any
	EnablePprof         bool
	// Auth, when set, guards every endpoint except /healthz and /readyz.
	// Returning a non-nil error rejects the request (401 for
	// UNAUTHENTICATED, 403 otherwise).
	Auth func(*http.Request) error
	// Logger receives operational warnings (e.g. unauthenticated non-loopback
	// binds). Defaults to slog.Default().
	Logger *slog.Logger
}

// Server serves health, readiness, pprof, and runtime introspection endpoints
// on an isolated HTTP listener (separate from business ports).
type Server struct {
	opts Options
	mux  *http.ServeMux

	mu  sync.Mutex
	ln  net.Listener
	srv *http.Server
}

var (
	_ plugin.Starter   = (*Server)(nil)
	_ plugin.Stopper   = (*Server)(nil)
	_ plugin.Inspector = (*Server)(nil)
)

// NewServer constructs an Admin Server. By default ListenAddr is "127.0.0.1:0";
// pprof routes are registered only when Options.EnablePprof is true.
func NewServer(opts Options) *Server {
	if opts.ListenAddr == "" {
		opts.ListenAddr = "127.0.0.1:0"
	}
	s := &Server{
		opts: opts,
		mux:  http.NewServeMux(),
	}
	s.opts.GovernanceProviders = maps.Clone(opts.GovernanceProviders)
	s.registerRoutes()
	return s
}

func (s *Server) registerRoutes() {
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	s.mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if s.opts.App == nil {
			writeJSON(w, http.StatusServiceUnavailable, app.ReadyStatus{Ready: false})
			return
		}
		rep := s.opts.App.ReadyReport(r.Context())
		if !s.opts.App.Ready() {
			rep.Ready = false
		}
		code := http.StatusOK
		if !rep.Ready {
			code = http.StatusServiceUnavailable
		}
		writeJSON(w, code, rep)
	})

	if s.opts.EnablePprof {
		s.mux.HandleFunc("/debug/pprof/", pprof.Index)
		s.mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		s.mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		s.mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		s.mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	}

	s.mux.HandleFunc("GET /introspect/manifest", func(w http.ResponseWriter, _ *http.Request) {
		if s.opts.App == nil {
			writeJSON(w, http.StatusOK, app.Manifest{})
			return
		}
		writeJSON(w, http.StatusOK, s.opts.App.Inspect())
	})

	s.mux.HandleFunc("GET /introspect/config", func(w http.ResponseWriter, _ *http.Request) {
		if s.opts.App == nil || s.opts.App.Config() == nil {
			writeJSON(w, http.StatusOK, []any{})
			return
		}
		writeJSON(w, http.StatusOK, s.opts.App.Config().Explain())
	})

	s.mux.HandleFunc("GET /introspect/governance", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, s.collectGovernance())
	})
}

func (s *Server) collectGovernance() map[string]any {
	out := make(map[string]any)
	for name, fn := range s.opts.GovernanceProviders {
		if fn != nil {
			out[name] = fn()
		}
	}
	if s.opts.App != nil {
		m := s.opts.App.Inspect()
		for _, pm := range m.Plugins {
			if pm.Details == nil {
				continue
			}
			switch pm.Ref.Kind {
			case plugin.KindInterceptor, plugin.KindLoadBalancer, plugin.KindRegistry, plugin.KindRouter:
				if _, exists := out[pm.Ref.String()]; !exists {
					out[pm.Ref.String()] = pm.Details
				}
			}
		}
	}
	return out
}

// Handler returns the admin http.Handler (useful for tests or custom TLS
// embedding). It applies Options.Auth to every endpoint except /healthz and
// /readyz.
func (s *Server) Handler() http.Handler {
	if s.opts.Auth == nil {
		return s.mux
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" && r.URL.Path != "/readyz" {
			if err := s.opts.Auth(r); err != nil {
				status := http.StatusForbidden
				if argoserr.CodeOf(err) == argoserr.CodeUnauthenticated {
					status = http.StatusUnauthorized
				}
				writeJSON(w, status, map[string]string{"error": argoserr.PublicMessage(argoserr.CodeOf(err))})
				return
			}
		}
		s.mux.ServeHTTP(w, r)
	})
}

// Addr returns the bound listener address once Start has succeeded.
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln == nil {
		return ""
	}
	return s.ln.Addr().String()
}

// Start binds the TCP listener synchronously and begins serving admin endpoints in the background.
func (s *Server) Start(ctx context.Context) error {
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", s.opts.ListenAddr)
	if err != nil {
		return argoserr.Wrap(argoserr.CodeUnavailable, "admin listen failed", err)
	}
	if s.opts.Auth == nil && !isLoopback(ln.Addr()) {
		logger := s.opts.Logger
		if logger == nil {
			logger = slog.Default()
		}
		logger.Warn("argos admin: listening on a non-loopback address without Auth; introspection endpoints are unauthenticated",
			"addr", ln.Addr().String())
	}
	httpSrv := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}
	s.mu.Lock()
	s.ln = ln
	s.srv = httpSrv
	s.mu.Unlock()

	go func() {
		err := httpSrv.Serve(ln)
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			_ = ln.Close()
		}
	}()
	return nil
}

// Stop gracefully closes the admin HTTP server.
func (s *Server) Stop(ctx context.Context) error {
	s.mu.Lock()
	srv := s.srv
	ln := s.ln
	s.srv = nil
	s.mu.Unlock()

	if srv != nil {
		return srv.Shutdown(ctx)
	}
	if ln != nil {
		return ln.Close()
	}
	return nil
}

// Inspect returns runtime metadata about the Admin server.
func (s *Server) Inspect() any {
	return map[string]any{
		"listen_addr": s.Addr(),
		"pprof":       s.opts.EnablePprof,
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func isLoopback(addr net.Addr) bool {
	tcp, ok := addr.(*net.TCPAddr)
	if !ok {
		return false
	}
	return tcp.IP.IsLoopback()
}
