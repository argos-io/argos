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
	"strings"
	"sync"
	"time"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/config"
	argoserr "github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/plugin"
)

// Options configures an isolated Admin introspection Server.
type Options struct {
	// Network selects the listener network ("tcp" or "unix"). Defaults to "tcp",
	// or "unix" when ListenAddr uses a "unix://" or "unix:" prefix.
	Network             string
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

// Option mutates Admin Server Options.
type Option func(*Options)

// WithNetwork overrides the listener network (e.g. "tcp" or "unix").
func WithNetwork(network string) Option {
	return func(o *Options) {
		o.Network = strings.TrimSpace(network)
	}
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
func NewServer(opts Options, extra ...Option) *Server {
	for _, fn := range extra {
		if fn != nil {
			fn(&opts)
		}
	}
	if opts.ListenAddr == "" && strings.ToLower(strings.TrimSpace(opts.Network)) != "unix" {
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
		rep := sanitizeReadyReport(s.opts.App.ReadyReport(r.Context()))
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

func sanitizeReadyReport(rep app.ReadyStatus) app.ReadyStatus {
	if len(rep.Plugins) == 0 {
		return rep
	}
	sanitized := make(map[string]string, len(rep.Plugins))
	for name, st := range rep.Plugins {
		if st == "ready" {
			sanitized[name] = "ready"
			continue
		}
		sanitized[name] = sanitizePluginReadyStatus(st)
	}
	rep.Plugins = sanitized
	return rep
}

func sanitizePluginReadyStatus(st string) string {
	raw, ok := strings.CutPrefix(st, "unready: ")
	if !ok {
		return "not ready"
	}
	if prefix, _, hasColon := strings.Cut(raw, ":"); hasColon {
		if code, valid := argoserr.ParseCode(prefix); valid && code != argoserr.CodeOK {
			return "not ready: " + code.String()
		}
	}
	if code, valid := argoserr.ParseCode(raw); valid && code != argoserr.CodeOK {
		return "not ready: " + code.String()
	}
	return "not ready"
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

func resolveListenTarget(network, addr string) (string, string) {
	netName := strings.ToLower(strings.TrimSpace(network))
	target := strings.TrimSpace(addr)
	switch {
	case strings.HasPrefix(target, "unix://"):
		return "unix", strings.TrimPrefix(target, "unix://")
	case strings.HasPrefix(target, "unix:"):
		return "unix", strings.TrimPrefix(target, "unix:")
	case strings.HasPrefix(target, "tcp://"):
		if netName == "" {
			netName = "tcp"
		}
		return netName, strings.TrimPrefix(target, "tcp://")
	default:
		if netName == "" {
			netName = "tcp"
		}
		return netName, target
	}
}

// Start binds the TCP or Unix Domain Socket listener synchronously and begins
// serving admin endpoints in the background. Calling Start while already
// running fails with CodeFailedPrecondition.
func (s *Server) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if s.srv != nil || s.ln != nil {
		s.mu.Unlock()
		return argoserr.New(argoserr.CodeFailedPrecondition, "admin server is already running").
			WithDomain(argoserr.DomainFramework)
	}

	network, addr := resolveListenTarget(s.opts.Network, s.opts.ListenAddr)
	if network == "unix" && addr == "" {
		s.mu.Unlock()
		return argoserr.New(argoserr.CodeInvalidArgument, "admin unix socket address cannot be empty").
			WithDomain(argoserr.DomainFramework)
	}
	ln, err := (&net.ListenConfig{}).Listen(ctx, network, addr)
	if err != nil {
		s.mu.Unlock()
		return argoserr.Wrap(argoserr.CodeUnavailable, "admin listen failed", err).
			WithDomain(argoserr.DomainFramework)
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
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	srv := s.srv
	ln := s.ln
	s.srv = nil
	s.ln = nil
	s.mu.Unlock()

	if srv != nil {
		if err := srv.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
			_ = srv.Close()
			if ln != nil {
				_ = ln.Close()
			}
			return wrapStopError(err)
		}
		return nil
	}
	if ln != nil {
		if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			return wrapStopError(err)
		}
	}
	return nil
}

func wrapStopError(err error) error {
	if err == nil {
		return nil
	}
	var ae *argoserr.Error
	if errors.As(err, &ae) {
		return ae
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return argoserr.Wrap(argoserr.CodeDeadlineExceeded, "admin server shutdown timed out", err).
			WithDomain(argoserr.DomainFramework)
	case errors.Is(err, context.Canceled):
		return argoserr.Wrap(argoserr.CodeCanceled, "admin server shutdown canceled", err).
			WithDomain(argoserr.DomainFramework)
	default:
		return argoserr.Wrap(argoserr.CodeInternal, "admin server stop failed", err).
			WithDomain(argoserr.DomainFramework)
	}
}

// Inspect returns runtime metadata about the Admin server.
func (s *Server) Inspect() any {
	return map[string]any{
		"listen_addr": s.Addr(),
		"pprof":       s.opts.EnablePprof,
	}
}

var adminConfigSchema = json.RawMessage(`{
	"$schema": "https://json-schema.org/draft/2020-12/schema",
	"type": "object",
	"additionalProperties": false,
	"properties": {
		"network": {
			"type": "string",
			"default": "tcp",
			"description": "Listener network (\"tcp\" or \"unix\")."
		},
		"listen_addr": {
			"type": "string",
			"default": "127.0.0.1:0",
			"description": "Admin HTTP listen address (e.g. \"127.0.0.1:9090\" or \"unix:///path.sock\")."
		},
		"enable_pprof": {
			"type": "boolean",
			"default": false,
			"description": "Whether to mount /debug/pprof/* handlers on the admin listener."
		}
	}
}`)

// Descriptor returns the immutable plugin.Descriptor registering the isolated admin server.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:          plugin.Ref{Kind: plugin.KindAdmin, Name: "admin"},
		Version:      "0.1.0",
		Description:  "Isolated HTTP runtime introspection, health, readiness, and optional pprof server",
		ConfigPrefix: "admin",
		ConfigSchema: append(json.RawMessage(nil), adminConfigSchema...),
		New: func(_ context.Context, cfg config.Decoder, _ plugin.Resolver) (plugin.Instance, error) {
			var opts Options
			if cfg != nil {
				opts.Network = cfg.String("network", "")
				opts.ListenAddr = cfg.String("listen_addr", "")
				opts.EnablePprof = cfg.Bool("enable_pprof", false)
			}
			return NewServer(opts), nil
		},
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func isLoopback(addr net.Addr) bool {
	if addr == nil {
		return false
	}
	if _, ok := addr.(*net.UnixAddr); ok || addr.Network() == "unix" {
		return true
	}
	tcp, ok := addr.(*net.TCPAddr)
	if !ok {
		return false
	}
	return tcp.IP.IsLoopback()
}
