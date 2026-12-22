// Package cli implements the deterministic argos CLI with uniform --json
// machine-readable envelopes and deterministic exit codes across all subcommands.
package cli

import (
	"context"
	"crypto/tls"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/codec/binary"
	connectcodec "github.com/argos-io/argos/plugin/codec/connect"
	grpccodec "github.com/argos-io/argos/plugin/codec/grpc"
	"github.com/argos-io/argos/plugin/codec/httpjson"
	"github.com/argos-io/argos/plugin/codec/mcp"
	yamlconfig "github.com/argos-io/argos/plugin/config/yaml"
	"github.com/argos-io/argos/plugin/governance/breaker"
	"github.com/argos-io/argos/plugin/governance/hedging"
	"github.com/argos-io/argos/plugin/governance/ratelimit"
	"github.com/argos-io/argos/plugin/governance/recovery"
	"github.com/argos-io/argos/plugin/governance/retry"
	"github.com/argos-io/argos/plugin/governance/timeout"
	"github.com/argos-io/argos/plugin/security/apikey"
	"github.com/argos-io/argos/plugin/security/rbac"
	httptransport "github.com/argos-io/argos/plugin/transport/http"
	tcptransport "github.com/argos-io/argos/plugin/transport/tcp"
	"github.com/argos-io/argos/schema"
	"github.com/argos-io/argos/schema/codegen"
	"github.com/argos-io/argos/schema/ir"
	"github.com/argos-io/argos/schema/validate"
)

const (
	ExitOK            = 0
	ExitInternal      = 1 // Internal failure or output/filesystem I/O error
	ExitUsageOrConfig = 2
	ExitValidation    = 3
	ExitCallError     = 4
	ExitDoctorFailed  = 5
)

// Envelope is the uniform JSON output envelope emitted when --json is passed.
type Envelope struct {
	SchemaVersion string `json:"schema_version"`
	Command       string `json:"command"`
	OK            bool   `json:"ok"`
	ExitCode      int    `json:"exit_code"`
	Data          any    `json:"data,omitempty"`
	Diagnostics   []Diag `json:"diagnostics,omitempty"`
}

// Diag describes a single CLI diagnostic entry.
type Diag struct {
	Severity    string `json:"severity"`
	Code        string `json:"code"`
	Path        string `json:"path,omitempty"`
	Message     string `json:"message"`
	Remediation string `json:"remediation,omitempty"`
}

// Options allows tests to inject a working directory.
type Options struct {
	WorkDir string
}

// Run executes the CLI command with args (excluding argv[0]) and returns a deterministic exit code.
func Run(ctx context.Context, args []string, stdout, stderr io.Writer, opts Options) int {
	if opts.WorkDir == "" {
		opts.WorkDir, _ = os.Getwd()
	}

	jsonOut, jsonErr := detectJSONFlag(args)
	if jsonErr != nil {
		// The caller asked for --json (with a bad value); answer machine-readably.
		return emit(stdout, stderr, true, "help", ExitUsageOrConfig, nil, []Diag{*jsonErr})
	}
	trimmed := consumeLeadingJSONFlags(args)
	if len(trimmed) == 0 {
		return emit(stdout, stderr, jsonOut, "help", ExitUsageOrConfig, nil, []Diag{{
			Severity:    "error",
			Code:        "MISSING_COMMAND",
			Message:     "expected subcommand: init | gen | validate | inspect | call | config | doctor",
			Remediation: "Run `argos --help` or `argos <command> --json`.",
		}})
	}

	cmd := trimmed[0]
	rest := trimmed[1:]

	switch cmd {
	case "help", "--help", "-h":
		topic := "argos"
		if len(rest) > 0 && !strings.HasPrefix(rest[0], "-") {
			topic = rest[0]
		}
		return emitHelp(stdout, stderr, jsonOut, topic)
	case "init":
		return runInit(rest, stdout, stderr, jsonOut, opts)
	case "gen":
		return runGen(rest, stdout, stderr, jsonOut, opts)
	case "validate":
		return runValidate(rest, stdout, stderr, jsonOut, opts)
	case "inspect":
		return runInspect(ctx, rest, stdout, stderr, jsonOut, opts)
	case "call":
		return runCall(ctx, rest, stdout, stderr, jsonOut)
	case "config":
		subArgs := consumeLeadingJSONFlags(rest)
		if len(subArgs) == 0 {
			return emit(stdout, stderr, jsonOut, "config", ExitUsageOrConfig, nil, []Diag{{
				Severity: "error",
				Code:     "MISSING_SUBCOMMAND",
				Message:  "expected `config schema` or `config explain`",
			}})
		}
		if subArgs[0] == "--help" || subArgs[0] == "-h" || subArgs[0] == "help" {
			return emitHelp(stdout, stderr, jsonOut, "config")
		}
		switch subArgs[0] {
		case "schema":
			pf, d := parseStrictFlags(subArgs[1:], flagSpec{})
			if d != nil {
				return emit(stdout, stderr, jsonOut, "config schema", ExitUsageOrConfig, nil, []Diag{*d})
			}
			if pf.bools["help"] {
				return emitHelp(stdout, stderr, jsonOut, "config schema")
			}
			return runConfigSchema(stdout, stderr, jsonOut)
		case "explain":
			return runConfigExplain(subArgs[1:], stdout, stderr, jsonOut, opts)
		default:
			return emit(stdout, stderr, jsonOut, "config "+subArgs[0], ExitUsageOrConfig, nil, []Diag{{
				Severity: "error",
				Code:     "UNKNOWN_SUBCOMMAND",
				Message:  fmt.Sprintf("unknown config subcommand %q", subArgs[0]),
			}})
		}
	case "doctor":
		return runDoctor(ctx, rest, stdout, stderr, jsonOut, opts)
	default:
		return emit(stdout, stderr, jsonOut, cmd, ExitUsageOrConfig, nil, []Diag{{
			Severity: "error",
			Code:     "UNKNOWN_COMMAND",
			Message:  fmt.Sprintf("unknown command %q", cmd),
		}})
	}
}

func runInit(args []string, stdout, stderr io.Writer, jsonOut bool, opts Options) int {
	pf, d := parseStrictFlags(args, flagSpec{
		values: []string{"dir", "name", "module", "layout"},
		bools:  []string{"force"},
	})
	if d != nil {
		return emit(stdout, stderr, jsonOut, "init", ExitUsageOrConfig, nil, []Diag{*d})
	}
	if pf.bools["help"] {
		return emitHelp(stdout, stderr, jsonOut, "init")
	}
	flags := pf.values
	force := pf.bools["force"]

	dir := firstNonEmpty(flags["dir"], opts.WorkDir)
	if dir != "" && !filepath.IsAbs(dir) && opts.WorkDir != "" {
		dir = filepath.Join(opts.WorkDir, dir)
	}

	name := firstNonEmpty(flags["name"], "argos-service")
	if v, set := flags["name"]; set && v == "" {
		name = ""
	}
	if !validInitName(name) {
		return emit(stdout, stderr, jsonOut, "init", ExitUsageOrConfig, nil, []Diag{{
			Severity:    "error",
			Code:        "INVALID_NAME",
			Message:     fmt.Sprintf("invalid service name %q", name),
			Remediation: "Use 1-64 characters: a leading letter followed by letters, digits, '-', '_' or single '.' separators (no path separators, '..' or Go keywords).",
		}})
	}
	mod := firstNonEmpty(flags["module"], "example.com/"+name)
	if !validModulePath(mod) {
		return emit(stdout, stderr, jsonOut, "init", ExitUsageOrConfig, nil, []Diag{{
			Severity:    "error",
			Code:        "INVALID_MODULE",
			Message:     fmt.Sprintf("invalid module path %q", mod),
			Remediation: "Pass --module as a Go module path such as example.com/team/service.",
		}})
	}
	layout := strings.ToLower(firstNonEmpty(flags["layout"], "flat"))
	if layout != "flat" && layout != "ddd" {
		return emit(stdout, stderr, jsonOut, "init", ExitUsageOrConfig, nil, []Diag{{
			Severity:    "error",
			Code:        "INVALID_LAYOUT",
			Message:     fmt.Sprintf("unsupported init layout %q (expected flat or ddd)", layout),
			Remediation: "Pass --layout=flat or --layout=ddd.",
		}})
	}

	pkg := strings.ReplaceAll(strings.ReplaceAll(name, "-", "_"), ".", "_")
	goMod := fmt.Sprintf("module %s\n\ngo 1.27\n\nrequire (\n\tgithub.com/argos-io/argos/core v0.0.0\n\tgithub.com/argos-io/argos/plugin v0.0.0\n)\n", mod)
	goPkgOpt := fmt.Sprintf("%s/proto;%sv1", mod, pkg)
	if layout == "ddd" {
		goPkgOpt = fmt.Sprintf("%s/api/proto/%s/v1;%sv1", mod, pkg, pkg)
	}
	protoSrc := fmt.Sprintf(`syntax = "proto3";
package %s.v1;

option go_package = %q;

message PingReq {
  string message = 1 [(argos.validate) = { required: true }];
}

message PingResp {
  string reply = 1;
}

service EchoService {
  rpc Ping(PingReq) returns (PingResp) {
    option (argos.http) = { post: "/v1/ping" };
    option (argos.idempotent) = true;
    option (argos.side_effect) = "read_only";
  }
}
`, pkg, goPkgOpt)

	var files map[string]string
	if layout == "ddd" {
		files = map[string]string{
			filepath.Join(dir, "go.mod"):                                 goMod,
			filepath.Join(dir, "api", "proto", pkg, "v1", name+".proto"): protoSrc,
			filepath.Join(dir, "internal", "domain", pkg, "entity.go"): fmt.Sprintf(`// Package %s holds pure domain models, repository ports, and sentinel errors
// with zero framework, transport, or persistence dependencies.
package %s

import (
	"context"
	"errors"
	"strings"
)

var (
	ErrInvalidInput = errors.New("message cannot be empty")
	ErrNotFound     = errors.New("record not found")
)

type Message struct {
	ID   string
	Body string
}

func NewMessage(id, body string) (*Message, error) {
	if strings.TrimSpace(body) == "" {
		return nil, ErrInvalidInput
	}
	return &Message{ID: id, Body: body}, nil
}

type Repository interface {
	Save(ctx context.Context, m *Message) error
	FindByID(ctx context.Context, id string) (*Message, error)
}
`, pkg, pkg),
			filepath.Join(dir, "internal", "application", pkg, "service.go"): fmt.Sprintf(`package %s

import (
	"context"

	domain "%s/internal/domain/%s"
)

type Service struct {
	repo domain.Repository
}

func NewService(repo domain.Repository) *Service {
	return &Service{repo: repo}
}

func (s *Service) Ping(ctx context.Context, id, text string) (*domain.Message, error) {
	msg, err := domain.NewMessage(id, text)
	if err != nil {
		return nil, err
	}
	if err := s.repo.Save(ctx, msg); err != nil {
		return nil, err
	}
	return msg, nil
}
`, pkg, mod, pkg),
			filepath.Join(dir, "internal", "interfaces", "rpc", "handler.go"): fmt.Sprintf(`package rpc

import (
	"context"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/server"

	app "%s/internal/application/%s"
)

type PingRequestDTO struct {
	Message string `+"`json:\"message\"`"+`
}

type PingResponseDTO struct {
	Reply string `+"`json:\"reply\"`"+`
}

type Handler struct {
	svc *app.Service
}

func NewHandler(svc *app.Service) *Handler {
	return &Handler{svc: svc}
}

func (h *Handler) Ping(ctx context.Context, req *PingRequestDTO) (*PingResponseDTO, error) {
	msg, err := h.svc.Ping(ctx, "ping-1", req.Message)
	if err != nil {
		return nil, err
	}
	return &PingResponseDTO{Reply: "pong:" + msg.Body}, nil
}

func RegisterEchoService(srv *server.Server, h *Handler) error {
	op := &contract.Operation{
		Service:    "%s.v1.EchoService",
		Name:       "Ping",
		Pattern:    contract.PatternUnary,
		Idempotent: true,
		SideEffect: contract.SideEffectReadOnly,
		HTTP:       &contract.HTTPBinding{Method: "POST", Path: "/v1/ping"},
	}
	return server.RegisterTypedUnary(srv, op, h.Ping)
}
`, mod, pkg, pkg),
			filepath.Join(dir, "internal", "infrastructure", "persistence", "memory.go"): fmt.Sprintf(`package persistence

import (
	"context"
	"sync"

	domain "%s/internal/domain/%s"
)

type MemoryRepo struct {
	mu    sync.RWMutex
	items map[string]*domain.Message
}

func NewMemoryRepo() *MemoryRepo {
	return &MemoryRepo{items: make(map[string]*domain.Message)}
}

func (r *MemoryRepo) Save(_ context.Context, m *domain.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	cp := *m
	r.items[m.ID] = &cp
	return nil
}

func (r *MemoryRepo) FindByID(_ context.Context, id string) (*domain.Message, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	m, ok := r.items[id]
	if !ok {
		return nil, domain.ErrNotFound
	}
	cp := *m
	return &cp, nil
}
`, mod, pkg),
			filepath.Join(dir, "cmd", "server", "main.go"): fmt.Sprintf(`package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	argosapp "github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/plugin/codec/httpjson"
	httptransport "github.com/argos-io/argos/plugin/transport/http"

	app "%s/internal/application/%s"
	"%s/internal/infrastructure/persistence"
	"%s/internal/interfaces/rpc"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	tr, err := httptransport.Listen("127.0.0.1:8080")
	if err != nil {
		fmt.Fprintf(os.Stderr, "listen error: %%v\n", err)
		os.Exit(1)
	}

	repo := persistence.NewMemoryRepo()
	svc := app.NewService(repo)
	h := rpc.NewHandler(svc)

	srv := server.New(
		server.WithTransports(tr),
		server.WithProtocols(httpjson.NewProtocol()),
	)
	if err := rpc.RegisterEchoService(srv, h); err != nil {
		_ = tr.Close(context.Background())
		fmt.Fprintf(os.Stderr, "register error: %%v\n", err)
		os.Exit(1)
	}

	application := argosapp.New(
		argosapp.WithName(%q),
		argosapp.WithServers(srv),
	)
	if err := application.Start(ctx); err != nil {
		_ = tr.Close(context.Background())
		fmt.Fprintf(os.Stderr, "start error: %%v\n", err)
		os.Exit(1)
	}
	fmt.Fprintf(os.Stdout, "Argos DDD service listening on http://%%s\n", tr.Addr())

	<-ctx.Done()
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = application.Shutdown(shutCtx)
}
`, mod, pkg, mod, mod, name),
		}
	} else {
		mainGo := fmt.Sprintf(`package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/plugin/codec/httpjson"
	httptransport "github.com/argos-io/argos/plugin/transport/http"
)

type PingReq struct {
	Message string `+"`json:\"message\"`"+`
}

type PingResp struct {
	Reply string `+"`json:\"reply\"`"+`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	tr, err := httptransport.Listen("127.0.0.1:8080")
	if err != nil {
		fmt.Fprintf(os.Stderr, "listen error: %%v\n", err)
		os.Exit(1)
	}

	srv := server.New(
		server.WithTransports(tr),
		server.WithProtocols(httpjson.NewProtocol()),
	)
	op := &contract.Operation{
		Service:    "%s.v1.EchoService",
		Name:       "Ping",
		Pattern:    contract.PatternUnary,
		Idempotent: true,
		SideEffect: contract.SideEffectReadOnly,
		HTTP:       &contract.HTTPBinding{Method: "POST", Path: "/v1/ping"},
	}
	if err := server.RegisterTypedUnary(srv, op, func(_ context.Context, req *PingReq) (*PingResp, error) {
		return &PingResp{Reply: "pong:" + req.Message}, nil
	}); err != nil {
		_ = tr.Close(context.Background())
		fmt.Fprintf(os.Stderr, "register error: %%v\n", err)
		os.Exit(1)
	}

	application := app.New(
		app.WithName(%q),
		app.WithServers(srv),
	)
	if err := application.Start(ctx); err != nil {
		_ = tr.Close(context.Background())
		fmt.Fprintf(os.Stderr, "start error: %%v\n", err)
		os.Exit(1)
	}
	fmt.Fprintf(os.Stdout, "Argos service listening on http://%%s\n", tr.Addr())

	<-ctx.Done()
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = application.Shutdown(shutCtx)
}
`, pkg, name)
		files = map[string]string{
			filepath.Join(dir, "go.mod"):               goMod,
			filepath.Join(dir, "proto", name+".proto"): protoSrc,
			filepath.Join(dir, "main.go"):              mainGo,
		}
	}

	paths := make([]string, 0, len(files))
	for p := range files {
		paths = append(paths, p)
	}
	sort.Strings(paths)

	if !force {
		for _, p := range paths {
			if _, err := os.Lstat(p); err == nil {
				return emit(stdout, stderr, jsonOut, "init", ExitUsageOrConfig, nil, []Diag{{
					Severity:    "error",
					Code:        "FILE_EXISTS",
					Path:        p,
					Message:     fmt.Sprintf("refusing to overwrite existing file %s without --force", p),
					Remediation: "Pass --force to overwrite existing files, or specify a fresh --dir.",
				}})
			}
		}
	}

	created := make([]string, 0, len(paths))
	for _, p := range paths {
		content := files[p]
		if err := os.MkdirAll(filepath.Dir(p), 0755); err != nil {
			return emit(stdout, stderr, jsonOut, "init", ExitInternal, nil, []Diag{{
				Severity: "error", Code: "IO_ERROR", Path: p, Message: err.Error(),
			}})
		}
		if err := os.WriteFile(p, []byte(content), 0644); err != nil {
			return emit(stdout, stderr, jsonOut, "init", ExitInternal, nil, []Diag{{
				Severity: "error", Code: "WRITE_ERROR", Path: p, Message: err.Error(),
			}})
		}
		created = append(created, p)
	}
	return emit(stdout, stderr, jsonOut, "init", ExitOK, map[string]any{
		"dir":    dir,
		"module": mod,
		"layout": layout,
		"files":  created,
	}, nil)
}

func runGen(args []string, stdout, stderr io.Writer, jsonOut bool, opts Options) int {
	pf, d := parseStrictFlags(args, flagSpec{
		values:      []string{"input", "out", "base", "pkg", "version"},
		multiValues: []string{"import-path"},
		bools:       []string{"check", "external-types"},
	})
	if d != nil {
		return emit(stdout, stderr, jsonOut, "gen", ExitUsageOrConfig, nil, []Diag{*d})
	}
	if pf.bools["help"] {
		return emitHelp(stdout, stderr, jsonOut, "gen")
	}
	checkOnly := pf.bools["check"]
	externalTypes := pf.bools["external-types"]
	flags := pf.values
	input := flags["input"]
	if input == "" {
		return emit(stdout, stderr, jsonOut, "gen", ExitUsageOrConfig, nil, []Diag{{
			Severity: "error", Code: "MISSING_INPUT", Message: "--input is required",
		}})
	}
	if !filepath.IsAbs(input) {
		input = filepath.Join(opts.WorkDir, input)
	}
	outDir := flags["out"]
	if outDir == "" {
		outDir = filepath.Dir(input)
	} else if !filepath.IsAbs(outDir) {
		outDir = filepath.Join(opts.WorkDir, outDir)
	}
	importPaths := resolveImportPaths(pf.multiValues["import-path"], opts.WorkDir)

	s, loadCode, loadDiag := loadSchemaFile(input, importPaths)
	if loadDiag != nil {
		return emit(stdout, stderr, jsonOut, "gen", loadCode, nil, []Diag{*loadDiag})
	}
	vDiags := validate.Schema(s)
	if validate.HasErrors(vDiags) {
		return emit(stdout, stderr, jsonOut, "gen", ExitValidation, nil, toCLIDiags(vDiags))
	}

	base := flags["base"]
	if base == "" {
		b := filepath.Base(input)
		base = strings.TrimSuffix(b, filepath.Ext(b))
	} else if !filepath.IsLocal(base) || base != filepath.Base(base) || strings.ContainsAny(base, `/\`) || base == "." || base == ".." {
		return emit(stdout, stderr, jsonOut, "gen", ExitUsageOrConfig, nil, []Diag{{
			Severity:    "error",
			Code:        "INVALID_BASE",
			Message:     fmt.Sprintf("invalid --base %q: must be a single filename without path separators or '..'", base),
			Remediation: "Pass a simple basename such as --base=orders.",
		}})
	}
	out, err := codegen.Generate(s, codegen.Options{
		PackageName:   flags["pkg"],
		BaseName:      base,
		OutDir:        outDir,
		DocVersion:    firstNonEmpty(flags["version"], "1.0.0"),
		ExternalTypes: externalTypes,
	})
	if err != nil {
		return emit(stdout, stderr, jsonOut, "gen", ExitValidation, nil, []Diag{{
			Severity: "error", Code: "CODEGEN_ERROR", Message: err.Error(),
		}})
	}

	if checkOnly {
		if err := codegen.CheckUpToDate(outDir, out); err != nil {
			ae := errors.From(err)
			return emit(stdout, stderr, jsonOut, "gen", ExitValidation, nil, []Diag{{
				Severity: "error", Code: "OUT_OF_DATE", Path: outDir, Message: ae.Message, Remediation: ae.Remediation,
			}})
		}
		return emit(stdout, stderr, jsonOut, "gen", ExitOK, map[string]any{
			"up_to_date": true,
			"files":      []string{filepath.Join(outDir, out.GoFilename), filepath.Join(outDir, out.ManifestFilename)},
		}, nil)
	}

	if err := os.MkdirAll(outDir, 0755); err != nil {
		return emit(stdout, stderr, jsonOut, "gen", ExitInternal, nil, []Diag{{
			Severity: "error", Code: "IO_ERROR", Path: outDir, Message: err.Error(),
		}})
	}
	goPath := filepath.Join(outDir, out.GoFilename)
	manPath := filepath.Join(outDir, out.ManifestFilename)
	if err := os.WriteFile(goPath, out.GoCode, 0644); err != nil {
		return emit(stdout, stderr, jsonOut, "gen", ExitInternal, nil, []Diag{{
			Severity: "error", Code: "WRITE_ERROR", Path: goPath, Message: err.Error(),
		}})
	}
	if err := os.WriteFile(manPath, out.ToolsManifest, 0644); err != nil {
		return emit(stdout, stderr, jsonOut, "gen", ExitInternal, nil, []Diag{{
			Severity: "error", Code: "WRITE_ERROR", Path: manPath, Message: err.Error(),
		}})
	}

	return emit(stdout, stderr, jsonOut, "gen", ExitOK, map[string]any{
		"generated": []string{goPath, manPath},
	}, toCLIDiags(vDiags))
}

func runValidate(args []string, stdout, stderr io.Writer, jsonOut bool, opts Options) int {
	pf, d := parseStrictFlags(args, flagSpec{
		values:      []string{"input"},
		multiValues: []string{"import-path"},
	})
	if d != nil {
		return emit(stdout, stderr, jsonOut, "validate", ExitUsageOrConfig, nil, []Diag{*d})
	}
	if pf.bools["help"] {
		return emitHelp(stdout, stderr, jsonOut, "validate")
	}
	flags := pf.values
	input := flags["input"]
	if input == "" {
		return emit(stdout, stderr, jsonOut, "validate", ExitUsageOrConfig, nil, []Diag{{
			Severity: "error", Code: "MISSING_INPUT", Message: "--input is required",
		}})
	}
	if !filepath.IsAbs(input) {
		input = filepath.Join(opts.WorkDir, input)
	}
	importPaths := resolveImportPaths(pf.multiValues["import-path"], opts.WorkDir)
	s, loadCode, loadDiag := loadSchemaFile(input, importPaths)
	if loadDiag != nil {
		return emit(stdout, stderr, jsonOut, "validate", loadCode, nil, []Diag{*loadDiag})
	}
	vDiags := validate.Schema(s)
	cliDiags := toCLIDiags(vDiags)
	if validate.HasErrors(vDiags) {
		return emit(stdout, stderr, jsonOut, "validate", ExitValidation, map[string]any{
			"valid": false,
		}, cliDiags)
	}
	return emit(stdout, stderr, jsonOut, "validate", ExitOK, map[string]any{
		"valid":    true,
		"services": len(s.Services),
		"messages": len(s.Messages),
	}, cliDiags)
}

func runInspect(ctx context.Context, args []string, stdout, stderr io.Writer, jsonOut bool, opts Options) int {
	pf, d := parseStrictFlags(args, flagSpec{
		values:      []string{"url", "addr", "input", "timeout"},
		multiValues: []string{"header", "import-path"},
	})
	if d != nil {
		return emit(stdout, stderr, jsonOut, "inspect", ExitUsageOrConfig, nil, []Diag{*d})
	}
	if pf.bools["help"] {
		return emitHelp(stdout, stderr, jsonOut, "inspect")
	}
	flags := pf.values
	timeoutDur, d := parseTimeoutFlag(flags["timeout"])
	if d != nil {
		return emit(stdout, stderr, jsonOut, "inspect", ExitUsageOrConfig, nil, []Diag{*d})
	}
	hdrs, d := parseHeaderFlags(pf.multiValues["header"])
	if d != nil {
		return emit(stdout, stderr, jsonOut, "inspect", ExitUsageOrConfig, nil, []Diag{*d})
	}
	urlStr := flags["url"]
	if urlStr == "" && flags["addr"] != "" {
		urlStr = flags["addr"]
		if !strings.Contains(urlStr, "://") {
			urlStr = "http://" + urlStr
		}
		urlStr = strings.TrimRight(urlStr, "/") + "/introspect/manifest"
	}
	if urlStr != "" {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
		if err != nil {
			return emit(stdout, stderr, jsonOut, "inspect", ExitUsageOrConfig, nil, []Diag{{
				Severity: "error", Code: "INVALID_URL", Message: err.Error(),
			}})
		}
		for k, vals := range hdrs {
			for _, v := range vals {
				req.Header.Add(k, v)
			}
		}
		tr := &http.Transport{
			Proxy:              nil,
			DisableCompression: true,
		}
		defer tr.CloseIdleConnections()
		httpClient := &http.Client{
			Timeout:   timeoutDur,
			Transport: tr,
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			return emit(stdout, stderr, jsonOut, "inspect", ExitCallError, nil, []Diag{{
				Severity: "error", Code: "FETCH_ERROR", Message: err.Error(),
			}})
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(io.LimitReader(resp.Body, maxInspectBodyBytes+1))
		if err != nil {
			return emit(stdout, stderr, jsonOut, "inspect", ExitCallError, nil, []Diag{{
				Severity: "error", Code: "FETCH_ERROR", Message: err.Error(),
			}})
		}
		if resp.StatusCode < 200 || resp.StatusCode > 299 {
			return emit(stdout, stderr, jsonOut, "inspect", ExitCallError, map[string]any{
				"status": resp.StatusCode,
			}, []Diag{{
				Severity:    "error",
				Code:        "HTTP_STATUS",
				Message:     fmt.Sprintf("introspection endpoint returned HTTP %d", resp.StatusCode),
				Remediation: "Verify the admin address/URL and that the caller is authorized (--header).",
			}})
		}
		if len(raw) > maxInspectBodyBytes {
			return emit(stdout, stderr, jsonOut, "inspect", ExitCallError, nil, []Diag{{
				Severity: "error", Code: "RESPONSE_TOO_LARGE",
				Message: fmt.Sprintf("introspection response exceeds %d bytes", maxInspectBodyBytes),
			}})
		}
		var remote any
		dec := json.NewDecoder(strings.NewReader(string(raw)))
		dec.UseNumber()
		if err := dec.Decode(&remote); err != nil {
			return emit(stdout, stderr, jsonOut, "inspect", ExitCallError, nil, []Diag{{
				Severity: "error", Code: "DECODE_ERROR", Message: err.Error(),
			}})
		}
		return emit(stdout, stderr, jsonOut, "inspect", ExitOK, remote, nil)
	}

	input := flags["input"]
	if input == "" {
		return emit(stdout, stderr, jsonOut, "inspect", ExitUsageOrConfig, nil, []Diag{{
			Severity: "error", Code: "MISSING_TARGET", Message: "provide --input <schema> or --url <introspect-url>",
		}})
	}
	if !filepath.IsAbs(input) {
		input = filepath.Join(opts.WorkDir, input)
	}
	importPaths := resolveImportPaths(pf.multiValues["import-path"], opts.WorkDir)
	s, loadCode, loadDiag := loadSchemaFile(input, importPaths)
	if loadDiag != nil {
		return emit(stdout, stderr, jsonOut, "inspect", loadCode, nil, []Diag{*loadDiag})
	}
	vDiags := validate.Schema(s)
	if validate.HasErrors(vDiags) {
		return emit(stdout, stderr, jsonOut, "inspect", ExitValidation, nil, toCLIDiags(vDiags))
	}
	doc := s.ToContractDocument("1.0.0")
	toolsRaw, _ := ir.GenerateToolsManifest(doc)
	var tools ir.ToolsManifest
	_ = json.Unmarshal(toolsRaw, &tools)

	return emit(stdout, stderr, jsonOut, "inspect", ExitOK, map[string]any{
		"contract": doc,
		"tools":    tools.Tools,
	}, toCLIDiags(vDiags))
}

func runCall(ctx context.Context, args []string, stdout, stderr io.Writer, jsonOut bool) int {
	pf, d := parseStrictFlags(args, flagSpec{
		values:      []string{"protocol", "addr", "service", "method", "data", "timeout"},
		multiValues: []string{"header"},
	})
	if d != nil {
		return emit(stdout, stderr, jsonOut, "call", ExitUsageOrConfig, nil, []Diag{*d})
	}
	if pf.bools["help"] {
		return emitHelp(stdout, stderr, jsonOut, "call")
	}
	flags := pf.values
	timeoutDur, d := parseTimeoutFlag(flags["timeout"])
	if d != nil {
		return emit(stdout, stderr, jsonOut, "call", ExitUsageOrConfig, nil, []Diag{*d})
	}
	hdrs, d := parseHeaderFlags(pf.multiValues["header"])
	if d != nil {
		return emit(stdout, stderr, jsonOut, "call", ExitUsageOrConfig, nil, []Diag{*d})
	}
	protoName := firstNonEmpty(flags["protocol"], "httpjson")
	addr := flags["addr"]
	svc := flags["service"]
	meth := flags["method"]
	rawData := firstNonEmpty(flags["data"], "{}")

	if addr == "" || svc == "" || meth == "" {
		return emit(stdout, stderr, jsonOut, "call", ExitUsageOrConfig, nil, []Diag{{
			Severity: "error", Code: "MISSING_ARGS", Message: "--addr, --service, and --method are required",
		}})
	}

	var bodyObj any
	dec := json.NewDecoder(strings.NewReader(rawData))
	dec.UseNumber()
	if err := dec.Decode(&bodyObj); err != nil {
		return emit(stdout, stderr, jsonOut, "call", ExitUsageOrConfig, nil, []Diag{{
			Severity: "error", Code: "INVALID_JSON", Message: err.Error(),
		}})
	}

	isHTTPS := false
	binaryNetwork := "tcp"
	if protoName == "binary" {
		lowerAddr := strings.ToLower(addr)
		switch {
		case strings.HasPrefix(lowerAddr, "unix://"):
			binaryNetwork = "unix"
			addr = addr[len("unix://"):]
		case strings.HasPrefix(lowerAddr, "tcp://"):
			binaryNetwork = "tcp"
			addr = addr[len("tcp://"):]
		}
	} else {
		lowerAddr := strings.ToLower(addr)
		switch {
		case strings.HasPrefix(lowerAddr, "https://"):
			isHTTPS = true
			addr = strings.TrimRight(addr[len("https://"):], "/")
		case strings.HasPrefix(lowerAddr, "http://"):
			addr = strings.TrimRight(addr[len("http://"):], "/")
		}
	}
	var httpOpts []httptransport.ClientOption
	if isHTTPS {
		httpOpts = append(httpOpts, httptransport.WithClientTLS(&tls.Config{MinVersion: tls.VersionTLS12}))
	}

	var (
		tr    transport.ClientTransport
		proto protocol.Protocol
	)
	switch protoName {
	case "httpjson":
		tr = httptransport.NewClientTransport(httpOpts...)
		proto = httpjson.NewProtocol()
	case "connect":
		tr = httptransport.NewClientTransport(httpOpts...)
		proto = connectcodec.NewProtocol()
	case "grpc":
		grpcOpts := append([]httptransport.ClientOption(nil), httpOpts...)
		if !isHTTPS {
			grpcOpts = append(grpcOpts, httptransport.WithForceH2C(true))
		}
		tr = httptransport.NewClientTransport(grpcOpts...)
		proto = grpccodec.NewProtocol(grpccodec.WithCodecName("json"))
	case "grpc-web":
		tr = httptransport.NewClientTransport(httpOpts...)
		proto = grpccodec.NewProtocol(grpccodec.WithWebMode(true), grpccodec.WithCodecName("json"))
	case "mcp-http":
		tr = httptransport.NewClientTransport(httpOpts...)
		proto = mcp.NewStreamableHTTPProtocol()
	case "binary":
		tr = tcptransport.NewClientTransport(binaryNetwork)
		proto = binary.NewProtocol()
	default:
		return emit(stdout, stderr, jsonOut, "call", ExitUsageOrConfig, nil, []Diag{{
			Severity:    "error",
			Code:        "UNSUPPORTED_PROTOCOL",
			Message:     fmt.Sprintf("unsupported protocol %q", protoName),
			Remediation: "Supported protocols: httpjson, connect, grpc, grpc-web, mcp-http, binary.",
		}})
	}
	defer tr.Close(context.Background())

	cli := client.New(
		client.WithTarget(addr),
		client.WithTransport(tr),
		client.WithProtocol(proto),
		client.WithSelector(&naming.Selector{}),
	)
	callCtx, cancel := context.WithTimeout(ctx, timeoutDur)
	defer cancel()
	var callOpts []client.CallOption
	if len(hdrs) > 0 {
		callOpts = append(callOpts, client.WithMeta(hdrs))
	}
	respEnv, err := cli.InvokeDynamic(callCtx, svc, meth, bodyObj, callOpts...)
	if err != nil {
		ae := errors.From(err)
		return emit(stdout, stderr, jsonOut, "call", ExitCallError, nil, []Diag{{
			Severity:    "error",
			Code:        ae.Code.String(),
			Message:     ae.Message,
			Remediation: ae.Remediation,
		}})
	}
	return emit(stdout, stderr, jsonOut, "call", ExitOK, map[string]any{
		"protocol": protoName,
		"service":  svc,
		"method":   meth,
		"response": respEnv.Body,
	}, nil)
}

func runConfigSchema(stdout, stderr io.Writer, jsonOut bool) int {
	s := defaultRuntimeSchemaStore()
	raw, err := s.JSONSchema()
	if err != nil {
		return emit(stdout, stderr, jsonOut, "config schema", ExitInternal, nil, []Diag{{
			Severity: "error", Code: "SCHEMA_ERROR", Message: err.Error(),
		}})
	}
	var parsed any
	_ = json.Unmarshal(raw, &parsed)
	return emit(stdout, stderr, jsonOut, "config schema", ExitOK, parsed, nil)
}

func runConfigExplain(args []string, stdout, stderr io.Writer, jsonOut bool, opts Options) int {
	pf, d := parseStrictFlags(args, flagSpec{
		values:      []string{"config"},
		multiValues: []string{"set"},
	})
	if d != nil {
		return emit(stdout, stderr, jsonOut, "config explain", ExitUsageOrConfig, nil, []Diag{*d})
	}
	if pf.bools["help"] {
		return emitHelp(stdout, stderr, jsonOut, "config explain")
	}

	s := defaultRuntimeSchemaStore()
	if cfgPath := pf.values["config"]; cfgPath != "" {
		if !filepath.IsAbs(cfgPath) && opts.WorkDir != "" {
			cfgPath = filepath.Join(opts.WorkDir, cfgPath)
		}
		if err := s.LoadFile(yamlconfig.Parser{}, cfgPath); err != nil {
			if stderrors.Is(err, os.ErrNotExist) {
				return emit(stdout, stderr, jsonOut, "config explain", ExitUsageOrConfig, nil, []Diag{{
					Severity:    "error",
					Code:        "FILE_NOT_FOUND",
					Path:        cfgPath,
					Message:     fmt.Sprintf("config file not found: %s", cfgPath),
					Remediation: "Verify the --config YAML file path exists.",
				}})
			}
			ae := errors.From(err)
			return emit(stdout, stderr, jsonOut, "config explain", ExitUsageOrConfig, nil, []Diag{{
				Severity:    "error",
				Code:        "CONFIG_ERROR",
				Path:        cfgPath,
				Message:     ae.Message,
				Remediation: ae.Remediation,
			}})
		}
	}

	if sets := pf.multiValues["set"]; len(sets) > 0 {
		flagArgs := make([]string, 0, len(sets)*2)
		for _, expr := range sets {
			flagArgs = append(flagArgs, "--set", expr)
		}
		if _, err := s.LoadFlags(flagArgs); err != nil {
			return emit(stdout, stderr, jsonOut, "config explain", ExitUsageOrConfig, nil, []Diag{{
				Severity: "error", Code: "INVALID_FLAG", Message: err.Error(),
			}})
		}
	}
	entries := s.Explain()
	return emit(stdout, stderr, jsonOut, "config explain", ExitOK, map[string]any{
		"entries": entries,
	}, nil)
}

func runDoctor(ctx context.Context, args []string, stdout, stderr io.Writer, jsonOut bool, opts Options) int {
	pf, d := parseStrictFlags(args, flagSpec{values: []string{"root"}})
	if d != nil {
		return emit(stdout, stderr, jsonOut, "doctor", ExitUsageOrConfig, nil, []Diag{*d})
	}
	if pf.bools["help"] {
		return emitHelp(stdout, stderr, jsonOut, "doctor")
	}
	flags := pf.values
	root := firstNonEmpty(flags["root"], opts.WorkDir)
	if !filepath.IsAbs(root) {
		root = filepath.Join(opts.WorkDir, root)
	}

	var diags []Diag
	checks := make(map[string]any)
	failed := false

	if st, err := os.Stat(root); err != nil || !st.IsDir() {
		return emit(stdout, stderr, jsonOut, "doctor", ExitDoctorFailed, nil, []Diag{{Severity: "error", Code: "INVALID_ROOT", Path: root, Message: "doctor requires an existing readable directory"}})
	}

	// 1. Go version check (>= 1.27)
	goVerOut, err := exec.CommandContext(ctx, "go", "version").CombinedOutput()
	goVerStr := strings.TrimSpace(string(goVerOut))
	checks["go_version"] = goVerStr
	if err != nil || !checkGoAtLeast(goVerStr, 1, 27) {
		failed = true
		diags = append(diags, Diag{
			Severity:    "error",
			Code:        "GO_VERSION_UNSUPPORTED",
			Message:     fmt.Sprintf("Go >= 1.27 required, got %q", goVerStr),
			Remediation: "Install or activate Go 1.27+ (toolchain go1.27.5).",
		})
	}

	// 2. Zero external dependency gate for stdlib modules + constrained modules
	stdlibMods := []string{"core", "plugin", "testing/argostest", "schema", "plugin/naming/k8s", "plugin/naming/etcd"}
	depResults := make(map[string]string)
	for _, mod := range stdlibMods {
		goModPath := filepath.Join(root, mod, "go.mod")
		raw, err := os.ReadFile(goModPath)
		if err != nil {
			continue
		}
		thirdParty := findThirdPartyRequires(string(raw))
		if len(thirdParty) > 0 {
			failed = true
			depResults[mod] = "fail"
			diags = append(diags, Diag{
				Severity:    "error",
				Code:        "EXTERNAL_DEP_FORBIDDEN",
				Path:        goModPath,
				Message:     fmt.Sprintf("third-party dependencies forbidden in %s: %v", mod, thirdParty),
				Remediation: "Keep stdlib core, plugin, testing/argostest, schema, and plugin/naming/{k8s,etcd} free of third-party requires.",
			})
		} else {
			depResults[mod] = "pass"
		}
	}

	constrainedMods := []struct {
		mod     string
		allowed string
		remed   string
	}{
		{
			mod:     "cmd/argos",
			allowed: "gopkg.in/yaml.v3",
			remed:   "cmd/argos may only require Argos modules and gopkg.in/yaml.v3 (via plugin/config/yaml).",
		},
		{
			mod:     "plugin/codec/proto",
			allowed: "google.golang.org/protobuf",
			remed:   "Remove non-protobuf external dependencies from plugin/codec/proto/go.mod.",
		},
		{
			mod:     "plugin/config/yaml",
			allowed: "gopkg.in/yaml.v3",
			remed:   "Remove non-YAML external dependencies from plugin/config/yaml/go.mod.",
		},
		{
			mod:     "plugin/security/jwt",
			allowed: "github.com/golang-jwt/jwt/v5",
			remed:   "Remove non-jwt/v5 external dependencies from plugin/security/jwt/go.mod.",
		},
	}
	for _, cm := range constrainedMods {
		modPath := filepath.Join(root, filepath.FromSlash(cm.mod), "go.mod")
		raw, err := os.ReadFile(modPath)
		if err != nil {
			continue
		}
		thirdParty := findThirdPartyRequires(string(raw))
		var unexpected []string
		for _, m := range thirdParty {
			if m != cm.allowed {
				unexpected = append(unexpected, m)
			}
		}
		if len(unexpected) > 0 {
			failed = true
			depResults[cm.mod] = "fail"
			diags = append(diags, Diag{
				Severity:    "error",
				Code:        "EXTERNAL_DEP_FORBIDDEN",
				Path:        modPath,
				Message:     fmt.Sprintf("%s may only require %s externally, found: %v", cm.mod, cm.allowed, unexpected),
				Remediation: cm.remed,
			})
		} else {
			depResults[cm.mod] = "pass"
		}
	}
	checks["dependency_gates"] = depResults

	// 3. Full AST & go.mod scan:
	//    - Go syntax validity
	//    - Zero grpc-go / connect-go runtime wrappers outside test/interop
	//    - Zero implicit process environment / proxy reads outside *_test.go and test/interop
	//    - Optional DDD internal/domain boundary isolation
	scan := scanWorkspace(root)

	if scan.readErr != nil {
		failed = true
		diags = append(diags, Diag{Severity: "error", Code: "SCAN_FAILED", Message: scan.readErr.Error()})
	}
	if scan.goModCount == 0 {
		failed = true
		checks["workspace_non_empty"] = false
		diags = append(diags, Diag{
			Severity:    "error",
			Code:        "EMPTY_WORKSPACE",
			Path:        root,
			Message:     "no go.mod files found under doctor root",
			Remediation: "Pass --root pointing to a Go repository or workspace.",
		})
	} else {
		checks["workspace_non_empty"] = true
	}
	if len(scan.syntaxErrors) > 0 {
		failed = true
		checks["go_syntax"] = "fail"
		for _, se := range scan.syntaxErrors {
			diags = append(diags, Diag{
				Severity:    "error",
				Code:        "GO_SYNTAX_ERROR",
				Path:        se.path,
				Message:     se.msg,
				Remediation: "Fix Go syntax errors so static architecture gates can inspect every source file.",
			})
		}
	}

	if err := checkWorkspaceDeps(ctx, root); err != nil {
		failed = true
		checks["zero_framework_wrappers"] = false
		diags = append(diags, Diag{Severity: "error", Code: "DEPENDENCY_GRAPH_FAILED", Message: err.Error()})
	} else {
		checks["zero_framework_wrappers"] = len(scan.wrapperHits) == 0 && len(scan.brokerHits) == 0 && scan.readErr == nil
	}
	if len(scan.wrapperHits) > 0 {
		failed = true
		for _, hit := range scan.wrapperHits {
			diags = append(diags, Diag{
				Severity:    "error",
				Code:        "RPC_FRAMEWORK_WRAPPER_FORBIDDEN",
				Path:        hit,
				Message:     "forbidden dependency or import of google.golang.org/grpc or connectrpc.com/connect outside test/interop",
				Remediation: "Assemble gRPC and Connect natively using Argos core primitives.",
			})
		}
	}
	if len(scan.brokerHits) > 0 {
		failed = true
		for _, hit := range scan.brokerHits {
			diags = append(diags, Diag{
				Severity:    "error",
				Code:        "BROKER_TEST_DEP_FORBIDDEN",
				Path:        hit,
				Message:     "forbidden embedded broker test dependency (nats-server/v2 or kfake) outside test/interop",
				Remediation: "Move embedded broker tests into test/interop/{nats,kafka}.",
			})
		}
	}

	checks["zero_runtime_singletons"] = len(scan.globalViolations) == 0
	if len(scan.globalViolations) > 0 {
		failed = true
		for _, gv := range scan.globalViolations {
			diags = append(diags, Diag{
				Severity:    "error",
				Code:        "RUNTIME_GLOBAL_SINGLETON_FORBIDDEN",
				Path:        gv.path,
				Message:     fmt.Sprintf("mutable package-level runtime global %q is forbidden", gv.name),
				Remediation: "Scope runtime state explicitly to an *app.App container or plugin instance struct.",
			})
		}
	}

	checks["zero_implicit_env"] = len(scan.envViolations) == 0
	if len(scan.envViolations) > 0 {
		failed = true
		for _, ev := range scan.envViolations {
			diags = append(diags, Diag{
				Severity:    "error",
				Code:        "IMPLICIT_ENV_FORBIDDEN",
				Path:        ev.path,
				Message:     fmt.Sprintf("implicit process environment or global HTTP proxy/client usage (%s) is forbidden", ev.symbol),
				Remediation: "Pass configuration explicitly via Go Options, --set flags, or optional YAML; use an isolated http.Transport with Proxy: nil.",
			})
		}
	}

	// 4. Acyclic core/ Import DAG check (including TestImports & XTestImports)
	coreDir := filepath.Join(root, "core")
	if _, err := os.Stat(coreDir); err == nil {
		if err := verifyCoreDAG(ctx, root); err != nil {
			failed = true
			checks["core_dag"] = "fail"
			diags = append(diags, Diag{
				Severity:    "error",
				Code:        "CORE_DAG_VIOLATION",
				Path:        coreDir,
				Message:     err.Error(),
				Remediation: "Maintain strict Level 0 -> Level 5 acyclic package imports in core/.",
			})
		} else {
			checks["core_dag"] = "pass"
		}
	}

	// 5. Optional DDD internal/domain boundary isolation check
	if scan.dddFound {
		if len(scan.dddViolations) > 0 {
			failed = true
			checks["ddd_domain_isolation"] = "fail"
			for _, v := range scan.dddViolations {
				diags = append(diags, Diag{
					Severity:    "error",
					Code:        "DDD_DOMAIN_BOUNDARY_VIOLATION",
					Path:        v.path,
					Message:     fmt.Sprintf("internal/domain must not import %s", v.imp),
					Remediation: "Keep internal/domain free of transport/persistence infrastructure (net/http, database/sql, Argos transport/plugin adapters) and outer DDD layers.",
				})
			}
		} else {
			checks["ddd_domain_isolation"] = "pass"
		}
	}

	code := ExitOK
	if failed {
		code = ExitDoctorFailed
	}
	return emit(stdout, stderr, jsonOut, "doctor", code, checks, diags)
}

func defaultRuntimeSchemaStore() *config.Store {
	s := config.NewStore()
	s.RegisterSchema(
		config.FieldMeta{Path: "server.listen", Type: "string", Description: "Server listen address", Mutability: config.MutabilityStatic, Default: ":8080"},
		config.FieldMeta{Path: "telemetry.log_level", Type: "string", Description: "Log verbosity", Mutability: config.MutabilityDynamic, Default: "info"},
		config.FieldMeta{Path: "telemetry.otel.endpoint", Type: "string", Description: "OTLP endpoint", Mutability: config.MutabilityStatic, Default: ""},
		config.FieldMeta{Path: "admin.listen", Type: "string", Description: "Admin introspection address", Mutability: config.MutabilityStatic, Default: "127.0.0.1:9090"},
		config.FieldMeta{Path: "security.api_key", Type: "string", Description: "Service API key", Mutability: config.MutabilityDynamic, Sensitive: true},
	)

	cat := plugin.NewCatalog()
	builtinDescs := []*plugin.Descriptor{
		breaker.Descriptor(),
		ratelimit.Descriptor(),
		retry.Descriptor(),
		hedging.Descriptor(),
		timeout.Descriptor(),
		recovery.Descriptor(),
		apikey.Descriptor(),
		rbac.Descriptor(),
		httptransport.Descriptor(),
		tcptransport.Descriptor(),
	}
	for _, desc := range builtinDescs {
		if desc == nil {
			continue
		}
		_ = cat.Register(desc)
		app.RegisterDescriptorFields(s, desc)
	}
	// Delegate filter schema registration and ConfigSchema sensitive path extraction to app.New.
	_ = app.New(app.WithConfig(s), app.WithCatalog(cat))
	return s
}

func resolveImportPaths(paths []string, workDir string) []string {
	if len(paths) == 0 {
		return nil
	}
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		if p == "" {
			continue
		}
		if !filepath.IsAbs(p) && workDir != "" {
			p = filepath.Join(workDir, p)
		}
		out = append(out, p)
	}
	return out
}

func loadSchemaFile(path string, importPaths []string) (*ir.Schema, int, *Diag) {
	s, err := schema.LoadFile(path, schema.LoadOptions{ImportPaths: importPaths})
	if err != nil {
		if stderrors.Is(err, os.ErrNotExist) {
			return nil, ExitUsageOrConfig, &Diag{
				Severity:    "error",
				Code:        "FILE_NOT_FOUND",
				Path:        path,
				Message:     fmt.Sprintf("input schema file not found: %s", path),
				Remediation: "Verify the --input file path exists.",
			}
		}
		ae := errors.From(err)
		if ae.Code == errors.CodeInternal {
			return nil, ExitInternal, &Diag{
				Severity: "error",
				Code:     "IO_ERROR",
				Path:     path,
				Message:  ae.Message,
			}
		}
		return nil, ExitValidation, &Diag{
			Severity:    "error",
			Code:        "PARSE_ERROR",
			Path:        path,
			Message:     ae.Message,
			Remediation: ae.Remediation,
		}
	}
	return s, ExitOK, nil
}

func parseHeaderFlags(rawHeaders []string) (message.Metadata, *Diag) {
	if len(rawHeaders) == 0 {
		return nil, nil
	}
	md := make(message.Metadata, len(rawHeaders))
	for _, raw := range rawHeaders {
		var k, v string
		if idx := strings.IndexByte(raw, ':'); idx >= 0 {
			k, v = raw[:idx], raw[idx+1:]
		} else if idx := strings.IndexByte(raw, '='); idx >= 0 {
			k, v = raw[:idx], raw[idx+1:]
		} else {
			return nil, &Diag{
				Severity:    "error",
				Code:        "INVALID_FLAG_VALUE",
				Message:     fmt.Sprintf("invalid --header %q (expected key:value)", raw),
				Remediation: "Pass headers as --header 'Authorization: Bearer <token>' or --header key:value.",
			}
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if k == "" {
			return nil, &Diag{
				Severity:    "error",
				Code:        "INVALID_FLAG_VALUE",
				Message:     fmt.Sprintf("empty header name in --header %q", raw),
				Remediation: "Provide a non-empty header name before ':'.",
			}
		}
		md.Add(k, v)
	}
	return md, nil
}

func emitHelp(stdout, stderr io.Writer, jsonOut bool, topic string) int {
	usages := map[string]string{
		"argos":          "Usage: argos <init|gen|validate|inspect|call|config|doctor> [flags] [--json]",
		"init":           "Usage: argos init [--dir <dir>] [--name <name>] [--module <mod>] [--layout flat|ddd] [--force] [--json]",
		"gen":            "Usage: argos gen --input <schema> [--import-path|-I <dir>]... [--out <dir>] [--pkg <pkg>] [--base <name>] [--version <ver>] [--external-types] [--check] [--json]",
		"validate":       "Usage: argos validate --input <schema> [--import-path|-I <dir>]... [--json]",
		"inspect":        "Usage: argos inspect (--input <schema> [--import-path|-I <dir>]... | --url <url> | --addr <host:port>) [--header <k:v>]... [--timeout <dur>] [--json]",
		"call":           "Usage: argos call --addr <host:port> --service <svc> --method <method> [--protocol httpjson|connect|grpc|grpc-web|mcp-http|binary] [--data '<json>'] [--header <k:v>]... [--timeout <dur>] [--json]",
		"config":         "Usage: argos config <schema|explain> [flags] [--json]",
		"config schema":  "Usage: argos config schema [--json]",
		"config explain": "Usage: argos config explain [--config <file.yaml>] [--set <key=val>]... [--json]",
		"doctor":         "Usage: argos doctor [--root <dir>] [--json]",
	}
	usage, ok := usages[topic]
	if !ok {
		usage = usages["argos"]
	}
	commands := []string{"init", "gen", "validate", "inspect", "call", "config schema", "config explain", "doctor"}
	if jsonOut {
		cmdLabel := "help"
		if topic != "argos" {
			cmdLabel = topic
		}
		return emit(stdout, stderr, true, cmdLabel, ExitOK, map[string]any{
			"topic":    topic,
			"usage":    usage,
			"commands": commands,
		}, nil)
	}
	_, _ = fmt.Fprintln(stdout, usage)
	if topic == "argos" {
		_, _ = fmt.Fprintln(stdout, "Commands:", strings.Join(commands, ", "))
	}
	return ExitOK
}

func emit(stdout, stderr io.Writer, jsonOut bool, command string, exitCode int, data any, diags []Diag) int {
	if jsonOut {
		env := Envelope{
			SchemaVersion: "argos.cli/v1",
			Command:       command,
			OK:            exitCode == ExitOK,
			ExitCode:      exitCode,
			Data:          data,
			Diagnostics:   diags,
		}
		b, err := json.MarshalIndent(env, "", "  ")
		if err != nil {
			// Data was not JSON-encodable: still emit a valid envelope (without
			// data) so machine consumers never see truncated/empty output.
			env.Data = nil
			env.ExitCode = ExitInternal
			env.OK = false
			env.Diagnostics = append(append([]Diag(nil), diags...), outputEncodingDiag(err))
			b, err = json.MarshalIndent(env, "", "  ")
			if err != nil {
				_, _ = fmt.Fprintf(stderr, "[error] OUTPUT_ENCODING_ERROR: %v\n", err)
				return ExitInternal
			}
			_, _ = fmt.Fprintln(stdout, string(b))
			return ExitInternal
		}
		_, _ = fmt.Fprintln(stdout, string(b))
		return exitCode
	}

	if data != nil {
		b, err := json.MarshalIndent(data, "", "  ")
		if err != nil {
			d := outputEncodingDiag(err)
			diags = append(append([]Diag(nil), diags...), d)
			exitCode = ExitInternal
		} else {
			_, _ = fmt.Fprintln(stdout, string(b))
		}
	}
	for _, d := range diags {
		_, _ = fmt.Fprintf(stderr, "[%s] %s: %s\n", d.Severity, d.Code, d.Message)
	}
	return exitCode
}

func outputEncodingDiag(err error) Diag {
	return Diag{
		Severity:    "error",
		Code:        "OUTPUT_ENCODING_ERROR",
		Message:     fmt.Sprintf("failed to encode command output as JSON: %v", err),
		Remediation: "Report this as a bug; the result contained a value that cannot be represented in JSON.",
	}
}

// maxInspectBodyBytes bounds `inspect --url` response bodies.
const maxInspectBodyBytes = 16 << 20

// defaultRemoteTimeout bounds network calls made by `call` and `inspect --url`.
const defaultRemoteTimeout = 30 * time.Second

func parseTimeoutFlag(raw string) (time.Duration, *Diag) {
	if raw == "" {
		return defaultRemoteTimeout, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, &Diag{
			Severity:    "error",
			Code:        "INVALID_FLAG_VALUE",
			Message:     fmt.Sprintf("invalid --timeout %q", raw),
			Remediation: "Pass a positive Go duration, e.g. --timeout=30s or --timeout=2m.",
		}
	}
	return d, nil
}

func isJSONFlagToken(a string) bool {
	return a == "--json" || strings.HasPrefix(a, "--json=")
}

// detectJSONFlag scans args for --json / --json=<bool> without removing tokens,
// preserving positional adjacency for subcommand flag parsing while ensuring any
// early usage error is still emitted as JSON when --json was requested.
func detectJSONFlag(args []string) (bool, *Diag) {
	jsonOut := false
	for _, a := range args {
		switch {
		case a == "--json":
			jsonOut = true
		case strings.HasPrefix(a, "--json="):
			raw := strings.TrimPrefix(a, "--json=")
			v, err := strconv.ParseBool(raw)
			if err != nil {
				return true, &Diag{
					Severity:    "error",
					Code:        "INVALID_FLAG_VALUE",
					Message:     fmt.Sprintf("invalid boolean value for --json: %q", raw),
					Remediation: "Use --json, --json=true or --json=false.",
				}
			}
			jsonOut = v
		}
	}
	return jsonOut, nil
}

// consumeLeadingJSONFlags strips --json / --json=<bool> tokens appearing before
// a command/subcommand keyword while leaving subcommand arguments untouched.
func consumeLeadingJSONFlags(args []string) []string {
	i := 0
	for i < len(args) && isJSONFlagToken(args[i]) {
		i++
	}
	return args[i:]
}

// flagSpec declares the flags a subcommand accepts.
type flagSpec struct {
	values      []string // single-value flags: --name value | --name=value
	multiValues []string // repeatable value flags: --name v1 --name v2
	bools       []string // boolean flags: --name | --name=true|false
}

type parsedFlags struct {
	values      map[string]string
	multiValues map[string][]string
	bools       map[string]bool
}

// parseStrictFlags parses GNU-style long flags (plus -h and -I when import-path is enabled),
// rejecting unknown flags, positional arguments and missing values with a usage diagnostic.
func parseStrictFlags(args []string, spec flagSpec) (parsedFlags, *Diag) {
	pf := parsedFlags{
		values:      map[string]string{},
		multiValues: map[string][]string{},
		bools:       map[string]bool{},
	}
	isValue := make(map[string]bool, len(spec.values))
	for _, v := range spec.values {
		isValue[v] = true
	}
	isMulti := make(map[string]bool, len(spec.multiValues))
	for _, mv := range spec.multiValues {
		isMulti[mv] = true
	}
	isBool := make(map[string]bool, len(spec.bools)+2)
	isBool["json"] = true
	isBool["help"] = true
	for _, b := range spec.bools {
		isBool[b] = true
	}
	known := func() string {
		all := make([]string, 0, len(isValue)+len(isMulti)+len(isBool))
		for v := range isValue {
			all = append(all, "--"+v)
		}
		for mv := range isMulti {
			all = append(all, "--"+mv)
		}
		for b := range isBool {
			all = append(all, "--"+b)
		}
		sort.Strings(all)
		return "Supported flags: " + strings.Join(all, ", ") + "."
	}
	isFlagStart := func(tok string) bool {
		return strings.HasPrefix(tok, "--") || tok == "-h" || tok == "-I" || (isMulti["import-path"] && strings.HasPrefix(tok, "-I"))
	}
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "-h" {
			pf.bools["help"] = true
			continue
		}
		if isMulti["import-path"] && (a == "-I" || strings.HasPrefix(a, "-I")) {
			var val string
			if a == "-I" {
				if i+1 >= len(args) || isFlagStart(args[i+1]) {
					return pf, &Diag{
						Severity: "error", Code: "MISSING_FLAG_VALUE",
						Message:     "flag -I (--import-path) requires a value",
						Remediation: "Pass -I <dir> or --import-path=<dir>.",
					}
				}
				i++
				val = args[i]
			} else {
				val = strings.TrimPrefix(a, "-I")
				val = strings.TrimPrefix(val, "=")
			}
			pf.multiValues["import-path"] = append(pf.multiValues["import-path"], val)
			continue
		}
		if !strings.HasPrefix(a, "--") || a == "--" {
			code, msg := "UNEXPECTED_ARGUMENT", fmt.Sprintf("unexpected argument %q", a)
			if strings.HasPrefix(a, "-") && a != "-" && a != "--" {
				code, msg = "UNKNOWN_FLAG", fmt.Sprintf("unknown flag %q (use --long-form flags)", a)
			}
			return pf, &Diag{Severity: "error", Code: code, Message: msg, Remediation: known()}
		}
		name, val, hasEq := strings.Cut(strings.TrimPrefix(a, "--"), "=")
		switch {
		case isBool[name]:
			if !hasEq {
				pf.bools[name] = true
				continue
			}
			b, err := strconv.ParseBool(val)
			if err != nil {
				return pf, &Diag{
					Severity: "error", Code: "INVALID_FLAG_VALUE",
					Message:     fmt.Sprintf("invalid boolean value for --%s: %q", name, val),
					Remediation: fmt.Sprintf("Use --%s, --%s=true or --%s=false.", name, name, name),
				}
			}
			pf.bools[name] = b
		case isMulti[name]:
			if !hasEq {
				if i+1 >= len(args) || isFlagStart(args[i+1]) {
					return pf, &Diag{
						Severity: "error", Code: "MISSING_FLAG_VALUE",
						Message:     fmt.Sprintf("flag --%s requires a value", name),
						Remediation: fmt.Sprintf("Pass --%s <value> or --%s=<value>.", name, name),
					}
				}
				i++
				val = args[i]
			}
			pf.multiValues[name] = append(pf.multiValues[name], val)
		case isValue[name]:
			if !hasEq {
				if i+1 >= len(args) || isFlagStart(args[i+1]) {
					return pf, &Diag{
						Severity: "error", Code: "MISSING_FLAG_VALUE",
						Message:     fmt.Sprintf("flag --%s requires a value", name),
						Remediation: fmt.Sprintf("Pass --%s <value> or --%s=<value>.", name, name),
					}
				}
				i++
				val = args[i]
			}
			pf.values[name] = val
		default:
			return pf, &Diag{
				Severity: "error", Code: "UNKNOWN_FLAG",
				Message:     fmt.Sprintf("unknown flag %q", "--"+name),
				Remediation: known(),
			}
		}
	}
	return pf, nil
}

var initNameRe = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_-]*(\.[A-Za-z0-9_-]+)*$`)

// validInitName guards `init --name`, which is used verbatim in file paths and
// (normalized) as Go and proto package names.
func validInitName(name string) bool {
	if len(name) == 0 || len(name) > 64 || !initNameRe.MatchString(name) {
		return false
	}
	pkg := strings.ReplaceAll(strings.ReplaceAll(name, "-", "_"), ".", "_")
	return !token.IsKeyword(pkg)
}

var modulePathRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._~-]*(/[A-Za-z0-9._~-]+)*$`)

// validModulePath rejects module paths that would corrupt go.mod (whitespace,
// newlines, quotes) or escape via relative segments.
func validModulePath(mod string) bool {
	if len(mod) == 0 || len(mod) > 256 || !modulePathRe.MatchString(mod) {
		return false
	}
	for _, seg := range strings.Split(mod, "/") {
		if seg == "." || seg == ".." {
			return false
		}
	}
	return true
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func toCLIDiags(in []validate.Diagnostic) []Diag {
	out := make([]Diag, len(in))
	for i, d := range in {
		out[i] = Diag{
			Severity:    d.Severity,
			Code:        d.Code,
			Path:        d.Path,
			Message:     d.Message,
			Remediation: d.Remediation,
		}
	}
	return out
}

var goVerRe = regexp.MustCompile(`go(\d+)\.(\d+)`)

func checkGoAtLeast(verStr string, minMaj, minMin int) bool {
	m := goVerRe.FindStringSubmatch(verStr)
	if len(m) != 3 {
		return false
	}
	maj, _ := strconv.Atoi(m[1])
	min, _ := strconv.Atoi(m[2])
	return maj > minMaj || (maj == minMaj && min >= minMin)
}

func isArgosInternalModule(mod string) bool {
	return mod == "github.com/argos-io/argos" || strings.HasPrefix(mod, "github.com/argos-io/argos/")
}

// parseGoModRequires extracts required module paths from go.mod text using a
// stateful line/block lexer that strips // comments, unquotes module paths,
// handles single-line and block `require`, and ignores replace/exclude/retract.
func parseGoModRequires(goModText string) []string {
	var requires []string
	seen := make(map[string]bool)
	addReq := func(mod string) {
		if mod != "" && !seen[mod] {
			seen[mod] = true
			requires = append(requires, mod)
		}
	}

	inBlock := ""
	for _, rawLine := range strings.Split(goModText, "\n") {
		line := stripGoModComment(rawLine)
		toks := tokenizeGoModLine(line)
		if len(toks) == 0 {
			continue
		}

		if inBlock != "" {
			if toks[0] == ")" {
				inBlock = ""
				continue
			}
			// Handle inline closing paren e.g. `example.com/foo v1.0.0 )`
			endIdx := len(toks)
			closes := false
			for idx, tk := range toks {
				if tk == ")" {
					endIdx = idx
					closes = true
					break
				}
			}
			if inBlock == "require" && endIdx >= 2 {
				addReq(toks[0])
			}
			if closes {
				inBlock = ""
			}
			continue
		}

		directive := toks[0]
		if len(toks) >= 2 && toks[1] == "(" {
			// Check whether `)` closes on the same line: e.g. `require ( example.com/a v1.0.0 )`
			inner := toks[2:]
			closePos := -1
			for idx, tk := range inner {
				if tk == ")" {
					closePos = idx
					break
				}
			}
			if closePos >= 0 {
				if directive == "require" && closePos >= 2 {
					addReq(inner[0])
				}
				continue
			}
			inBlock = directive
			if directive == "require" && len(inner) >= 2 {
				addReq(inner[0])
			}
			continue
		}

		if directive == "require" && len(toks) >= 3 {
			addReq(toks[1])
		}
	}
	return requires
}

func stripGoModComment(line string) string {
	var inQuote byte
	escaped := false
	for i := 0; i < len(line); i++ {
		c := line[i]
		if inQuote == '"' {
			if escaped {
				escaped = false
				continue
			}
			if c == '\\' {
				escaped = true
				continue
			}
			if c == '"' {
				inQuote = 0
			}
			continue
		}
		if inQuote == '`' {
			if c == '`' {
				inQuote = 0
			}
			continue
		}
		if c == '"' || c == '`' {
			inQuote = c
			continue
		}
		if c == '/' && i+1 < len(line) && line[i+1] == '/' {
			return line[:i]
		}
	}
	return line
}

func tokenizeGoModLine(line string) []string {
	var toks []string
	i := 0
	for i < len(line) {
		c := line[i]
		if c == ' ' || c == '\t' || c == '\r' {
			i++
			continue
		}
		if c == '(' || c == ')' {
			toks = append(toks, string(c))
			i++
			continue
		}
		if c == '"' {
			start := i
			i++
			for i < len(line) {
				if line[i] == '\\' && i+1 < len(line) {
					i += 2
					continue
				}
				if line[i] == '"' {
					i++
					break
				}
				i++
			}
			raw := line[start:i]
			if unq, err := strconv.Unquote(raw); err == nil {
				toks = append(toks, unq)
			} else {
				toks = append(toks, strings.Trim(raw, `"`))
			}
			continue
		}
		if c == '`' {
			start := i + 1
			i++
			for i < len(line) && line[i] != '`' {
				i++
			}
			toks = append(toks, line[start:i])
			if i < len(line) {
				i++
			}
			continue
		}
		start := i
		for i < len(line) && line[i] != ' ' && line[i] != '\t' && line[i] != '\r' && line[i] != '(' && line[i] != ')' {
			i++
		}
		toks = append(toks, line[start:i])
	}
	return toks
}

func findThirdPartyRequires(goModText string) []string {
	var hits []string
	for _, mod := range parseGoModRequires(goModText) {
		if !isArgosInternalModule(mod) {
			hits = append(hits, mod)
		}
	}
	return hits
}

type syntaxViolation struct {
	path string
	msg  string
}

type envViolation struct {
	path   string
	symbol string
}

type dddViolation struct {
	path string
	imp  string
}

type globalViolation struct {
	path string
	name string
}

type workspaceScan struct {
	readErr          error
	goModCount       int
	syntaxErrors     []syntaxViolation
	wrapperHits      []string
	brokerHits       []string
	globalViolations []globalViolation
	envViolations    []envViolation
	dddFound         bool
	dddViolations    []dddViolation
}

func isForbiddenRPCWrapper(modOrImport string) bool {
	return modOrImport == "google.golang.org/grpc" ||
		strings.HasPrefix(modOrImport, "google.golang.org/grpc/") ||
		modOrImport == "connectrpc.com/connect" ||
		strings.HasPrefix(modOrImport, "connectrpc.com/connect/")
}

func isForbiddenBrokerTestDep(modOrImport string) bool {
	return modOrImport == "github.com/nats-io/nats-server/v2" ||
		strings.HasPrefix(modOrImport, "github.com/nats-io/nats-server/v2/") ||
		modOrImport == "github.com/twmb/franz-go/pkg/kfake" ||
		strings.HasPrefix(modOrImport, "github.com/twmb/franz-go/pkg/kfake/")
}

func isMutableGlobalType(expr ast.Expr) bool {
	switch t := expr.(type) {
	case *ast.ChanType:
		return true
	case *ast.StarExpr:
		return isMutableGlobalType(t.X)
	case *ast.SelectorExpr:
		if pkg, ok := t.X.(*ast.Ident); ok {
			switch pkg.Name {
			case "sync":
				switch t.Sel.Name {
				case "Mutex", "RWMutex", "Map", "Pool", "Once":
					return true
				}
			case "atomic":
				return true
			case "http":
				switch t.Sel.Name {
				case "Client", "Server", "Transport":
					return true
				}
			}
		}
	}
	return false
}

func isMutableGlobalInit(name string, expr ast.Expr) bool {
	if expr == nil {
		return false
	}
	switch e := expr.(type) {
	case *ast.CallExpr:
		if fn, ok := e.Fun.(*ast.Ident); ok && (fn.Name == "make" || fn.Name == "new") {
			return true
		}
	case *ast.UnaryExpr:
		if e.Op == token.AND {
			if cl, ok := e.X.(*ast.CompositeLit); ok {
				if isMutableGlobalType(cl.Type) {
					return true
				}
				lower := strings.ToLower(name)
				if strings.HasPrefix(lower, "default") || strings.HasPrefix(lower, "global") {
					return true
				}
			}
		}
	case *ast.CompositeLit:
		if isMutableGlobalType(e.Type) {
			return true
		}
	}
	return false
}

func scanWorkspace(root string) workspaceScan {
	var res workspaceScan
	fset := token.NewFileSet()

	res.readErr = filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == ".git" || d.Name() == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}

		rel, relErr := filepath.Rel(root, p)
		if relErr != nil {
			rel = p
		}
		relSlash := filepath.ToSlash(rel)
		inInterop := relSlash == "test/interop" || strings.HasPrefix(relSlash, "test/interop/")

		base := filepath.Base(p)
		if base == "go.mod" {
			res.goModCount++
			if inInterop {
				return nil
			}
			raw, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			for _, mod := range parseGoModRequires(string(raw)) {
				if isForbiddenRPCWrapper(mod) {
					res.wrapperHits = append(res.wrapperHits, relSlash)
				}
				if isForbiddenBrokerTestDep(mod) {
					res.brokerHits = append(res.brokerHits, relSlash)
				}
			}
			return nil
		}

		if !strings.HasSuffix(p, ".go") {
			return nil
		}

		isDDDFile := strings.HasPrefix(relSlash, "internal/domain/") || strings.Contains(relSlash, "/internal/domain/")
		if isDDDFile {
			res.dddFound = true
		}

		f, parseErr := parser.ParseFile(fset, p, nil, parser.SkipObjectResolution)
		if parseErr != nil {
			res.syntaxErrors = append(res.syntaxErrors, syntaxViolation{
				path: relSlash,
				msg:  fmt.Sprintf("failed to parse Go source: %v", parseErr),
			})
			return nil
		}

		// Track imports for wrapper check, broker test dep check, DDD check, and zero-env AST check.
		wrapperFound := false
		brokerFound := false
		pkgAliases := make(map[string]string) // local ident -> canonical stdlib pkg ("os", "syscall", "net/http")
		dotPkgs := make(map[string]bool)

		for _, imp := range f.Imports {
			pathVal, unqErr := strconv.Unquote(imp.Path.Value)
			if unqErr != nil {
				continue
			}
			if !inInterop && !wrapperFound && isForbiddenRPCWrapper(pathVal) {
				res.wrapperHits = append(res.wrapperHits, relSlash)
				wrapperFound = true
			}
			if !inInterop && !brokerFound && isForbiddenBrokerTestDep(pathVal) {
				res.brokerHits = append(res.brokerHits, relSlash)
				brokerFound = true
			}
			if isDDDFile && isForbiddenDomainImport(pathVal) {
				res.dddViolations = append(res.dddViolations, dddViolation{
					path: relSlash,
					imp:  pathVal,
				})
			}

			switch pathVal {
			case "os", "syscall", "net/http":
				localName := pathVal
				if idx := strings.LastIndex(pathVal, "/"); idx >= 0 {
					localName = pathVal[idx+1:]
				}
				if imp.Name != nil {
					localName = imp.Name.Name
				}
				if localName == "." {
					dotPkgs[pathVal] = true
				} else if localName != "_" {
					pkgAliases[localName] = pathVal
				}
			}
		}

		// Check zero mutable runtime package-level singletons in non-test runtime files.
		if !inInterop && !strings.HasSuffix(relSlash, "_test.go") {
			for _, decl := range f.Decls {
				gd, ok := decl.(*ast.GenDecl)
				if !ok || gd.Tok != token.VAR {
					continue
				}
				for _, spec := range gd.Specs {
					vs, ok := spec.(*ast.ValueSpec)
					if !ok {
						continue
					}
					for i, ident := range vs.Names {
						if ident.Name == "_" {
							continue
						}
						var initExpr ast.Expr
						if i < len(vs.Values) {
							initExpr = vs.Values[i]
						}
						if isMutableGlobalType(vs.Type) || isMutableGlobalInit(ident.Name, initExpr) {
							res.globalViolations = append(res.globalViolations, globalViolation{
								path: relSlash,
								name: ident.Name,
							})
						}
					}
				}
			}
		}

		// Enforce zero implicit process environment / global HTTP proxy/client reads in non-test files outside test/interop.
		if !inInterop && !strings.HasSuffix(relSlash, "_test.go") && (len(pkgAliases) > 0 || len(dotPkgs) > 0) {
			seenEnv := make(map[string]bool)
			recordEnv := func(sym string) {
				if !seenEnv[sym] {
					seenEnv[sym] = true
					res.envViolations = append(res.envViolations, envViolation{
						path:   relSlash,
						symbol: sym,
					})
				}
			}

			ast.Inspect(f, func(n ast.Node) bool {
				switch node := n.(type) {
				case *ast.SelectorExpr:
					id, ok := node.X.(*ast.Ident)
					if !ok {
						return true
					}
					pkgPath, tracked := pkgAliases[id.Name]
					if !tracked {
						return true
					}
					if canonical, bad := forbiddenEnvSymbol(pkgPath, node.Sel.Name); bad {
						recordEnv(canonical)
					}
				case *ast.Ident:
					if len(dotPkgs) == 0 {
						return true
					}
					for pkgPath := range dotPkgs {
						if canonical, bad := forbiddenEnvSymbol(pkgPath, node.Name); bad {
							recordEnv(canonical)
						}
					}
				}
				return true
			})
		}
		return nil
	})

	sort.Strings(res.wrapperHits)
	sort.Strings(res.brokerHits)
	sort.Slice(res.globalViolations, func(i, j int) bool {
		if res.globalViolations[i].path != res.globalViolations[j].path {
			return res.globalViolations[i].path < res.globalViolations[j].path
		}
		return res.globalViolations[i].name < res.globalViolations[j].name
	})
	sort.Slice(res.syntaxErrors, func(i, j int) bool {
		return res.syntaxErrors[i].path < res.syntaxErrors[j].path
	})
	sort.Slice(res.envViolations, func(i, j int) bool {
		if res.envViolations[i].path != res.envViolations[j].path {
			return res.envViolations[i].path < res.envViolations[j].path
		}
		return res.envViolations[i].symbol < res.envViolations[j].symbol
	})
	sort.Slice(res.dddViolations, func(i, j int) bool {
		if res.dddViolations[i].path != res.dddViolations[j].path {
			return res.dddViolations[i].path < res.dddViolations[j].path
		}
		return res.dddViolations[i].imp < res.dddViolations[j].imp
	})
	return res
}

func forbiddenEnvSymbol(pkgPath, ident string) (string, bool) {
	switch pkgPath {
	case "os":
		switch ident {
		case "Getenv", "LookupEnv", "Environ", "ExpandEnv":
			return "os." + ident, true
		}
	case "syscall":
		switch ident {
		case "Getenv", "Environ":
			return "syscall." + ident, true
		}
	case "net/http":
		switch ident {
		case "ProxyFromEnvironment", "DefaultClient", "DefaultTransport", "Get", "Head", "Post", "PostForm":
			return "http." + ident, true
		}
	}
	return "", false
}

func verifyCoreDAG(ctx context.Context, root string) error {
	levels := map[string]int{
		"github.com/argos-io/argos/core/errors":             0,
		"github.com/argos-io/argos/core/message":            0,
		"github.com/argos-io/argos/core/contract":           0,
		"github.com/argos-io/argos/core/security":           0,
		"github.com/argos-io/argos/core/config":             1,
		"github.com/argos-io/argos/core/telemetry":          1,
		"github.com/argos-io/argos/core/naming":             1,
		"github.com/argos-io/argos/core/transport":          2,
		"github.com/argos-io/argos/core/codec":              2,
		"github.com/argos-io/argos/core/pipeline":           2,
		"github.com/argos-io/argos/core/protocol":           3,
		"github.com/argos-io/argos/core/protocol/envelope5": 3,
		"github.com/argos-io/argos/core/protocol/binmeta":   3,
		"github.com/argos-io/argos/core/peer":               4,
		"github.com/argos-io/argos/core/server":             4,
		"github.com/argos-io/argos/core/client":             4,
		"github.com/argos-io/argos/core/plugin":             5,
		"github.com/argos-io/argos/core/app":                5,
	}
	allowedSameLevel := map[string]bool{
		"github.com/argos-io/argos/core/codec->github.com/argos-io/argos/core/transport": true,
		"github.com/argos-io/argos/core/server->github.com/argos-io/argos/core/peer":     true,
		"github.com/argos-io/argos/core/app->github.com/argos-io/argos/core/plugin":      true,
	}

	cmd := exec.CommandContext(ctx, "go", "list", "-json", "./...")
	cmd.Dir = filepath.Join(root, "core")
	out, err := cmd.Output()
	if err != nil {
		return err
	}
	dec := json.NewDecoder(strings.NewReader(string(out)))
	for dec.More() {
		var pkg struct {
			ImportPath   string   `json:"ImportPath"`
			Imports      []string `json:"Imports"`
			TestImports  []string `json:"TestImports"`
			XTestImports []string `json:"XTestImports"`
		}
		if err := dec.Decode(&pkg); err != nil {
			return err
		}
		isInternalPkg := pkg.ImportPath == "github.com/argos-io/argos/core/internal" || strings.HasPrefix(pkg.ImportPath, "github.com/argos-io/argos/core/internal/")
		srcLvl, ok := levels[pkg.ImportPath]
		if !ok && !isInternalPkg {
			return fmt.Errorf("unregistered core package %s", pkg.ImportPath)
		}

		checkImportList := func(imps []string, isXTest bool) error {
			label := pkg.ImportPath
			if isXTest {
				label += "_test"
			}
			for _, imp := range imps {
				if !strings.HasPrefix(imp, "github.com/argos-io/argos/core") {
					firstSeg, _, _ := strings.Cut(imp, "/")
					if strings.Contains(firstSeg, ".") {
						return fmt.Errorf("external import %s forbidden in %s", imp, label)
					}
					continue
				}
				if imp == "github.com/argos-io/argos/core/internal" || strings.HasPrefix(imp, "github.com/argos-io/argos/core/internal/") {
					continue
				}
				if isInternalPkg {
					return fmt.Errorf("core/internal package %s must not import higher-level core package %s", label, imp)
				}
				dstLvl, ok := levels[imp]
				if !ok {
					return fmt.Errorf("unknown core import %s in %s", imp, label)
				}
				if dstLvl > srcLvl {
					return fmt.Errorf("upward DAG violation: %s (L%d) -> %s (L%d)", label, srcLvl, imp, dstLvl)
				}
				if dstLvl == srcLvl {
					if isXTest && (imp == pkg.ImportPath || strings.HasPrefix(imp, pkg.ImportPath+"/")) {
						continue
					}
					if !allowedSameLevel[pkg.ImportPath+"->"+imp] {
						return fmt.Errorf("disallowed same-level import: %s (L%d) -> %s (L%d)", label, srcLvl, imp, dstLvl)
					}
				}
			}
			return nil
		}

		if err := checkImportList(pkg.Imports, false); err != nil {
			return err
		}
		if err := checkImportList(pkg.TestImports, false); err != nil {
			return err
		}
		if err := checkImportList(pkg.XTestImports, true); err != nil {
			return err
		}
	}
	return nil
}

func isForbiddenDomainImport(imp string) bool {
	for _, layer := range []string{
		"/internal/application",
		"/internal/interfaces",
		"/internal/infrastructure",
		"/cmd/",
	} {
		if strings.Contains(imp, layer) {
			return true
		}
	}
	if strings.HasSuffix(imp, "/cmd") {
		return true
	}

	// Stdlib transport and persistence infrastructure forbidden in pure domain packages.
	for _, stdInfra := range []string{
		"net/http",
		"net/rpc",
		"net/smtp",
		"database/sql",
	} {
		if imp == stdInfra || strings.HasPrefix(imp, stdInfra+"/") {
			return true
		}
	}

	if imp == "github.com/argos-io/argos/plugin" ||
		strings.HasPrefix(imp, "github.com/argos-io/argos/plugin/") ||
		imp == "github.com/argos-io/argos/testing/argostest" ||
		strings.HasPrefix(imp, "github.com/argos-io/argos/testing/argostest/") {
		return true
	}

	for _, prefix := range []string{
		"github.com/argos-io/argos/core/app",
		"github.com/argos-io/argos/core/client",
		"github.com/argos-io/argos/core/codec",
		"github.com/argos-io/argos/core/config",
		"github.com/argos-io/argos/core/naming",
		"github.com/argos-io/argos/core/peer",
		"github.com/argos-io/argos/core/pipeline",
		"github.com/argos-io/argos/core/plugin",
		"github.com/argos-io/argos/core/protocol",
		"github.com/argos-io/argos/core/server",
		"github.com/argos-io/argos/core/transport",
		"google.golang.org/grpc",
		"connectrpc.com/connect",
	} {
		if imp == prefix || strings.HasPrefix(imp, prefix+"/") {
			return true
		}
	}
	return false
}
