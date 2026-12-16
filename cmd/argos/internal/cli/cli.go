// Package cli implements the deterministic argos CLI with uniform --json
// machine-readable envelopes and deterministic exit codes across all subcommands.
package cli

import (
	"context"
	"encoding/json"
	"fmt"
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

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/codec/binary"
	"github.com/argos-io/argos/plugin/codec/httpjson"
	"github.com/argos-io/argos/plugin/codec/mcp"
	httptransport "github.com/argos-io/argos/plugin/transport/http"
	tcptransport "github.com/argos-io/argos/plugin/transport/tcp"
	"github.com/argos-io/argos/schema/codegen"
	jsonschemadsl "github.com/argos-io/argos/schema/dsl/jsonschema"
	protoparser "github.com/argos-io/argos/schema/dsl/proto"
	"github.com/argos-io/argos/schema/ir"
	"github.com/argos-io/argos/schema/validate"
)

const (
	ExitOK            = 0
	ExitInternal      = 1 // CLI could not render its own result (e.g. JSON encoding failure)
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

	jsonOut, cleaned, jsonErr := extractJSONFlag(args)
	if jsonErr != nil {
		// The caller asked for --json (with a bad value); answer machine-readably.
		return emit(stdout, stderr, true, "help", ExitUsageOrConfig, nil, []Diag{*jsonErr})
	}
	if len(cleaned) == 0 {
		return emit(stdout, stderr, jsonOut, "help", ExitUsageOrConfig, nil, []Diag{{
			Severity:    "error",
			Code:        "MISSING_COMMAND",
			Message:     "expected subcommand: init | gen | validate | inspect | call | config | doctor",
			Remediation: "Run `argos <command> --json`.",
		}})
	}

	cmd := cleaned[0]
	rest := cleaned[1:]

	switch cmd {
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
		if len(rest) == 0 {
			return emit(stdout, stderr, jsonOut, "config", ExitUsageOrConfig, nil, []Diag{{
				Severity: "error",
				Code:     "MISSING_SUBCOMMAND",
				Message:  "expected `config schema` or `config explain`",
			}})
		}
		switch rest[0] {
		case "schema":
			if _, d := parseStrictFlags(rest[1:], flagSpec{}); d != nil {
				return emit(stdout, stderr, jsonOut, "config schema", ExitUsageOrConfig, nil, []Diag{*d})
			}
			return runConfigSchema(stdout, stderr, jsonOut)
		case "explain":
			// --set is repeatable; validate here, then let config.Store parse all occurrences.
			if _, d := parseStrictFlags(rest[1:], flagSpec{values: []string{"config", "set"}}); d != nil {
				return emit(stdout, stderr, jsonOut, "config explain", ExitUsageOrConfig, nil, []Diag{*d})
			}
			return runConfigExplain(rest[1:], stdout, stderr, jsonOut, opts)
		default:
			return emit(stdout, stderr, jsonOut, "config "+rest[0], ExitUsageOrConfig, nil, []Diag{{
				Severity: "error",
				Code:     "UNKNOWN_SUBCOMMAND",
				Message:  fmt.Sprintf("unknown config subcommand %q", rest[0]),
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
	pf, d := parseStrictFlags(args, flagSpec{values: []string{"dir", "name", "module", "layout"}})
	if d != nil {
		return emit(stdout, stderr, jsonOut, "init", ExitUsageOrConfig, nil, []Diag{*d})
	}
	flags := pf.values
	dir := firstNonEmpty(flags["dir"], opts.WorkDir)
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
	goMod := fmt.Sprintf("module %s\n\ngo 1.27\n", mod)
	protoSrc := fmt.Sprintf(`syntax = "proto3";
package %s.v1;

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
`, pkg)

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
`, mod, pkg),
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

	app "%s/internal/application/%s"
	"%s/internal/infrastructure/persistence"
	"%s/internal/interfaces/rpc"
)

func main() {
	repo := persistence.NewMemoryRepo()
	svc := app.NewService(repo)
	h := rpc.NewHandler(svc)
	resp, err := h.Ping(context.Background(), &rpc.PingRequestDTO{Message: "hello-ddd"})
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %%v\n", err)
		os.Exit(1)
	}
	fmt.Fprintln(os.Stdout, resp.Reply)
}
`, mod, pkg, mod, mod),
		}
	} else {
		mainGo := `package main

import (
	"fmt"
	"os"
)

func main() {
	fmt.Fprintln(os.Stdout, "Argos service scaffold ready (zero-config mode).")
}
`
		files = map[string]string{
			filepath.Join(dir, "go.mod"):               goMod,
			filepath.Join(dir, "proto", name+".proto"): protoSrc,
			filepath.Join(dir, "main.go"):              mainGo,
		}
	}

	created := make([]string, 0, len(files))
	for p, content := range files {
		if err := os.MkdirAll(filepath.Dir(p), 0755); err != nil {
			return emit(stdout, stderr, jsonOut, "init", ExitUsageOrConfig, nil, []Diag{{
				Severity: "error", Code: "IO_ERROR", Path: p, Message: err.Error(),
			}})
		}
		if err := os.WriteFile(p, []byte(content), 0644); err != nil {
			return emit(stdout, stderr, jsonOut, "init", ExitUsageOrConfig, nil, []Diag{{
				Severity: "error", Code: "WRITE_ERROR", Path: p, Message: err.Error(),
			}})
		}
		created = append(created, p)
	}
	sort.Strings(created)
	return emit(stdout, stderr, jsonOut, "init", ExitOK, map[string]any{
		"dir":    dir,
		"module": mod,
		"layout": layout,
		"files":  created,
	}, nil)
}

func runGen(args []string, stdout, stderr io.Writer, jsonOut bool, opts Options) int {
	pf, d := parseStrictFlags(args, flagSpec{
		values: []string{"input", "out", "base", "pkg", "version"},
		bools:  []string{"check", "external-types"},
	})
	if d != nil {
		return emit(stdout, stderr, jsonOut, "gen", ExitUsageOrConfig, nil, []Diag{*d})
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

	s, err := loadSchemaFile(input)
	if err != nil {
		return emit(stdout, stderr, jsonOut, "gen", ExitValidation, nil, []Diag{{
			Severity: "error", Code: "PARSE_ERROR", Path: input, Message: err.Error(),
		}})
	}
	vDiags := validate.Schema(s)
	if validate.HasErrors(vDiags) {
		return emit(stdout, stderr, jsonOut, "gen", ExitValidation, nil, toCLIDiags(vDiags))
	}

	base := flags["base"]
	if base == "" {
		b := filepath.Base(input)
		base = strings.TrimSuffix(b, filepath.Ext(b))
	}
	out, err := codegen.Generate(s, codegen.Options{
		PackageName:   flags["pkg"],
		BaseName:      base,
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
		return emit(stdout, stderr, jsonOut, "gen", ExitUsageOrConfig, nil, []Diag{{
			Severity: "error", Code: "IO_ERROR", Message: err.Error(),
		}})
	}
	goPath := filepath.Join(outDir, out.GoFilename)
	manPath := filepath.Join(outDir, out.ManifestFilename)
	if err := os.WriteFile(goPath, out.GoCode, 0644); err != nil {
		return emit(stdout, stderr, jsonOut, "gen", ExitUsageOrConfig, nil, []Diag{{
			Severity: "error", Code: "WRITE_ERROR", Path: goPath, Message: err.Error(),
		}})
	}
	if err := os.WriteFile(manPath, out.ToolsManifest, 0644); err != nil {
		return emit(stdout, stderr, jsonOut, "gen", ExitUsageOrConfig, nil, []Diag{{
			Severity: "error", Code: "WRITE_ERROR", Path: manPath, Message: err.Error(),
		}})
	}

	return emit(stdout, stderr, jsonOut, "gen", ExitOK, map[string]any{
		"generated": []string{goPath, manPath},
	}, toCLIDiags(vDiags))
}

func runValidate(args []string, stdout, stderr io.Writer, jsonOut bool, opts Options) int {
	pf, d := parseStrictFlags(args, flagSpec{values: []string{"input"}})
	if d != nil {
		return emit(stdout, stderr, jsonOut, "validate", ExitUsageOrConfig, nil, []Diag{*d})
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
	s, err := loadSchemaFile(input)
	if err != nil {
		return emit(stdout, stderr, jsonOut, "validate", ExitValidation, nil, []Diag{{
			Severity: "error", Code: "PARSE_ERROR", Path: input, Message: err.Error(),
		}})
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
	pf, d := parseStrictFlags(args, flagSpec{values: []string{"url", "addr", "input", "timeout"}})
	if d != nil {
		return emit(stdout, stderr, jsonOut, "inspect", ExitUsageOrConfig, nil, []Diag{*d})
	}
	flags := pf.values
	timeout, d := parseTimeoutFlag(flags["timeout"])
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
		httpClient := &http.Client{Timeout: timeout}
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
				Remediation: "Verify the admin address/URL and that the caller is authorized.",
			}})
		}
		if len(raw) > maxInspectBodyBytes {
			return emit(stdout, stderr, jsonOut, "inspect", ExitCallError, nil, []Diag{{
				Severity: "error", Code: "RESPONSE_TOO_LARGE",
				Message: fmt.Sprintf("introspection response exceeds %d bytes", maxInspectBodyBytes),
			}})
		}
		var remote any
		if err := json.Unmarshal(raw, &remote); err != nil {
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
	s, err := loadSchemaFile(input)
	if err != nil {
		return emit(stdout, stderr, jsonOut, "inspect", ExitValidation, nil, []Diag{{
			Severity: "error", Code: "PARSE_ERROR", Path: input, Message: err.Error(),
		}})
	}
	doc := s.ToContractDocument("1.0.0")
	toolsRaw, _ := ir.GenerateToolsManifest(doc)
	var tools ir.ToolsManifest
	_ = json.Unmarshal(toolsRaw, &tools)

	return emit(stdout, stderr, jsonOut, "inspect", ExitOK, map[string]any{
		"contract": doc,
		"tools":    tools.Tools,
	}, nil)
}

func runCall(ctx context.Context, args []string, stdout, stderr io.Writer, jsonOut bool) int {
	pf, d := parseStrictFlags(args, flagSpec{values: []string{"protocol", "addr", "service", "method", "data", "timeout"}})
	if d != nil {
		return emit(stdout, stderr, jsonOut, "call", ExitUsageOrConfig, nil, []Diag{*d})
	}
	flags := pf.values
	timeout, d := parseTimeoutFlag(flags["timeout"])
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
	if err := json.Unmarshal([]byte(rawData), &bodyObj); err != nil {
		return emit(stdout, stderr, jsonOut, "call", ExitUsageOrConfig, nil, []Diag{{
			Severity: "error", Code: "INVALID_JSON", Message: err.Error(),
		}})
	}

	var (
		tr    transport.ClientTransport
		proto protocol.Protocol
	)
	switch protoName {
	case "httpjson":
		tr = httptransport.NewClientTransport()
		proto = httpjson.NewProtocol()
	case "mcp-http":
		tr = httptransport.NewClientTransport()
		proto = mcp.NewStreamableHTTPProtocol()
	case "binary":
		tr = tcptransport.NewClientTransport("tcp")
		proto = binary.NewProtocol()
	default:
		return emit(stdout, stderr, jsonOut, "call", ExitUsageOrConfig, nil, []Diag{{
			Severity: "error", Code: "UNSUPPORTED_PROTOCOL", Message: fmt.Sprintf("unsupported protocol %q", protoName),
		}})
	}
	defer tr.Close(context.Background())

	cli := client.New(
		client.WithTarget(addr),
		client.WithTransport(tr),
		client.WithProtocol(proto),
		client.WithSelector(&naming.Selector{}),
	)
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	respEnv, err := cli.InvokeDynamic(callCtx, svc, meth, bodyObj)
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
		return emit(stdout, stderr, jsonOut, "config schema", ExitUsageOrConfig, nil, []Diag{{
			Severity: "error", Code: "SCHEMA_ERROR", Message: err.Error(),
		}})
	}
	var parsed any
	_ = json.Unmarshal(raw, &parsed)
	return emit(stdout, stderr, jsonOut, "config schema", ExitOK, parsed, nil)
}

func runConfigExplain(args []string, stdout, stderr io.Writer, jsonOut bool, _ Options) int {
	s := defaultRuntimeSchemaStore()
	if _, err := s.LoadFlags(args); err != nil {
		return emit(stdout, stderr, jsonOut, "config explain", ExitUsageOrConfig, nil, []Diag{{
			Severity: "error", Code: "INVALID_FLAG", Message: err.Error(),
		}})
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
	flags := pf.values
	root := firstNonEmpty(flags["root"], opts.WorkDir)
	if !filepath.IsAbs(root) {
		root = filepath.Join(opts.WorkDir, root)
	}

	var diags []Diag
	checks := make(map[string]any)
	failed := false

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

	// 2. Zero external dependency gate for stdlib modules
	stdlibMods := []string{"core", "plugin", "testing/argostest", "schema", "cmd/argos", "plugin/naming/k8s", "plugin/naming/etcd"}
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
				Remediation: "Keep stdlib core, plugin, testing/argostest, schema, cmd/argos, and plugin/naming/{k8s,etcd} free of third-party requires.",
			})
		} else {
			depResults[mod] = "pass"
		}
	}

	protoModPath := filepath.Join(root, "plugin/codec/proto/go.mod")
	if raw, err := os.ReadFile(protoModPath); err == nil {
		thirdParty := findThirdPartyRequires(string(raw))
		var unexpected []string
		for _, m := range thirdParty {
			if m != "google.golang.org/protobuf" {
				unexpected = append(unexpected, m)
			}
		}
		if len(unexpected) > 0 {
			failed = true
			depResults["plugin/codec/proto"] = "fail"
			diags = append(diags, Diag{
				Severity:    "error",
				Code:        "EXTERNAL_DEP_FORBIDDEN",
				Path:        protoModPath,
				Message:     fmt.Sprintf("plugin/codec/proto may only require google.golang.org/protobuf externally, found: %v", unexpected),
				Remediation: "Remove non-protobuf external dependencies from plugin/codec/proto/go.mod.",
			})
		} else {
			depResults["plugin/codec/proto"] = "pass"
		}
	}

	yamlModPath := filepath.Join(root, "plugin/config/yaml/go.mod")
	if raw, err := os.ReadFile(yamlModPath); err == nil {
		thirdParty := findThirdPartyRequires(string(raw))
		var unexpected []string
		for _, m := range thirdParty {
			if m != "gopkg.in/yaml.v3" {
				unexpected = append(unexpected, m)
			}
		}
		if len(unexpected) > 0 {
			failed = true
			depResults["plugin/config/yaml"] = "fail"
			diags = append(diags, Diag{
				Severity:    "error",
				Code:        "EXTERNAL_DEP_FORBIDDEN",
				Path:        yamlModPath,
				Message:     fmt.Sprintf("plugin/config/yaml may only require gopkg.in/yaml.v3 externally, found: %v", unexpected),
				Remediation: "Remove non-YAML external dependencies from plugin/config/yaml/go.mod.",
			})
		} else {
			depResults["plugin/config/yaml"] = "pass"
		}
	}

	jwtModPath := filepath.Join(root, "plugin/security/jwt/go.mod")
	if raw, err := os.ReadFile(jwtModPath); err == nil {
		thirdParty := findThirdPartyRequires(string(raw))
		var unexpected []string
		for _, m := range thirdParty {
			if m != "github.com/golang-jwt/jwt/v5" {
				unexpected = append(unexpected, m)
			}
		}
		if len(unexpected) > 0 {
			failed = true
			depResults["plugin/security/jwt"] = "fail"
			diags = append(diags, Diag{
				Severity:    "error",
				Code:        "EXTERNAL_DEP_FORBIDDEN",
				Path:        jwtModPath,
				Message:     fmt.Sprintf("plugin/security/jwt may only require github.com/golang-jwt/jwt/v5 externally, found: %v", unexpected),
				Remediation: "Remove non-jwt/v5 external dependencies from plugin/security/jwt/go.mod.",
			})
		} else {
			depResults["plugin/security/jwt"] = "pass"
		}
	}
	checks["dependency_gates"] = depResults

	// 3. Zero grpc-go / connect-go runtime wrapper gate
	wrapperHits := scanForbiddenImports(root)
	checks["zero_framework_wrappers"] = len(wrapperHits) == 0
	if len(wrapperHits) > 0 {
		failed = true
		for _, hit := range wrapperHits {
			diags = append(diags, Diag{
				Severity:    "error",
				Code:        "RPC_FRAMEWORK_WRAPPER_FORBIDDEN",
				Path:        hit,
				Message:     "forbidden import of google.golang.org/grpc or connectrpc.com/connect outside test/interop",
				Remediation: "Assemble gRPC and Connect natively using Argos core primitives.",
			})
		}
	}

	// 4. Acyclic core/ Import DAG check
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
	if dddFound, violations := verifyDDDDomainBoundaries(root); dddFound {
		if len(violations) > 0 {
			failed = true
			checks["ddd_domain_isolation"] = "fail"
			for _, v := range violations {
				diags = append(diags, Diag{
					Severity:    "error",
					Code:        "DDD_DOMAIN_BOUNDARY_VIOLATION",
					Path:        v.path,
					Message:     fmt.Sprintf("internal/domain must not import %s", v.imp),
					Remediation: "Keep internal/domain free of Argos transport/plugin adapters and outer DDD layers (application/interfaces/infrastructure).",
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
	return s
}

func loadSchemaFile(path string) (*ir.Schema, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if strings.HasSuffix(strings.ToLower(path), ".json") {
		return jsonschemadsl.Parse(data)
	}
	return protoparser.Parse(string(data))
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

// extractJSONFlag removes the global --json / --json=<bool> flag from args.
func extractJSONFlag(args []string) (bool, []string, *Diag) {
	out := make([]string, 0, len(args))
	jsonOut := false
	for _, a := range args {
		switch {
		case a == "--json":
			jsonOut = true
		case strings.HasPrefix(a, "--json="):
			v, err := strconv.ParseBool(strings.TrimPrefix(a, "--json="))
			if err != nil {
				return false, nil, &Diag{
					Severity:    "error",
					Code:        "INVALID_FLAG_VALUE",
					Message:     fmt.Sprintf("invalid boolean value for --json: %q", strings.TrimPrefix(a, "--json=")),
					Remediation: "Use --json, --json=true or --json=false.",
				}
			}
			jsonOut = v
		default:
			out = append(out, a)
		}
	}
	return jsonOut, out, nil
}

// flagSpec declares the flags a subcommand accepts.
type flagSpec struct {
	values []string // flags that require a value: --name value | --name=value
	bools  []string // boolean flags: --name | --name=true|false
}

type parsedFlags struct {
	values map[string]string
	bools  map[string]bool
}

// parseStrictFlags parses GNU-style long flags, rejecting unknown flags,
// positional arguments and missing values with a usage diagnostic.
func parseStrictFlags(args []string, spec flagSpec) (parsedFlags, *Diag) {
	pf := parsedFlags{values: map[string]string{}, bools: map[string]bool{}}
	isValue := make(map[string]bool, len(spec.values))
	for _, v := range spec.values {
		isValue[v] = true
	}
	isBool := make(map[string]bool, len(spec.bools))
	for _, b := range spec.bools {
		isBool[b] = true
	}
	known := func() string {
		all := make([]string, 0, len(spec.values)+len(spec.bools)+1)
		for _, v := range spec.values {
			all = append(all, "--"+v)
		}
		for _, b := range spec.bools {
			all = append(all, "--"+b)
		}
		all = append(all, "--json")
		sort.Strings(all)
		return "Supported flags: " + strings.Join(all, ", ") + "."
	}
	for i := 0; i < len(args); i++ {
		a := args[i]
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
		case isValue[name]:
			if !hasEq {
				if i+1 >= len(args) || strings.HasPrefix(args[i+1], "--") {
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

var reqRe = regexp.MustCompile(`(?m)^\s*(?:require\s+)?([a-zA-Z0-9._-]+/[a-zA-Z0-9._/-]+)\s+v`)

func findThirdPartyRequires(goModText string) []string {
	var hits []string
	for _, m := range reqRe.FindAllStringSubmatch(goModText, -1) {
		mod := m[1]
		if !strings.HasPrefix(mod, "github.com/argos-io/argos/") {
			hits = append(hits, mod)
		}
	}
	return hits
}

func scanForbiddenImports(root string) []string {
	var hits []string
	fset := token.NewFileSet()
	_ = filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			if d != nil && d.Name() == ".git" {
				return filepath.SkipDir
			}
			return nil
		}
		rel, _ := filepath.Rel(root, p)
		relSlash := filepath.ToSlash(rel)
		if strings.HasPrefix(relSlash, "test/interop/") {
			return nil
		}
		base := filepath.Base(p)
		if base == "go.mod" {
			raw, err := os.ReadFile(p)
			if err != nil {
				return nil
			}
			for _, m := range reqRe.FindAllStringSubmatch(string(raw), -1) {
				mod := m[1]
				if strings.HasPrefix(mod, "google.golang.org/grpc") || strings.HasPrefix(mod, "connectrpc.com/connect") {
					hits = append(hits, relSlash)
					break
				}
			}
			return nil
		}
		if !strings.HasSuffix(p, ".go") {
			return nil
		}
		f, err := parser.ParseFile(fset, p, nil, parser.ImportsOnly)
		if err != nil {
			return nil
		}
		for _, imp := range f.Imports {
			pathVal, unqErr := strconv.Unquote(imp.Path.Value)
			if unqErr != nil {
				continue
			}
			if strings.HasPrefix(pathVal, "google.golang.org/grpc") || strings.HasPrefix(pathVal, "connectrpc.com/connect") {
				hits = append(hits, relSlash)
				break
			}
		}
		return nil
	})
	return hits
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
			ImportPath string   `json:"ImportPath"`
			Imports    []string `json:"Imports"`
		}
		if err := dec.Decode(&pkg); err != nil {
			return err
		}
		srcLvl, ok := levels[pkg.ImportPath]
		if !ok {
			return fmt.Errorf("unregistered core package %s", pkg.ImportPath)
		}
		for _, imp := range pkg.Imports {
			if !strings.HasPrefix(imp, "github.com/argos-io/argos/core") {
				firstSeg, _, _ := strings.Cut(imp, "/")
				if strings.Contains(firstSeg, ".") {
					return fmt.Errorf("external import %s forbidden in %s", imp, pkg.ImportPath)
				}
				continue
			}
			dstLvl, ok := levels[imp]
			if !ok {
				return fmt.Errorf("unknown core import %s in %s", imp, pkg.ImportPath)
			}
			if dstLvl > srcLvl {
				return fmt.Errorf("upward DAG violation: %s (L%d) -> %s (L%d)", pkg.ImportPath, srcLvl, imp, dstLvl)
			}
			if dstLvl == srcLvl && !allowedSameLevel[pkg.ImportPath+"->"+imp] {
				return fmt.Errorf("disallowed same-level import: %s (L%d) -> %s (L%d)", pkg.ImportPath, srcLvl, imp, dstLvl)
			}
		}
	}
	return nil
}

type dddViolation struct {
	path string
	imp  string
}

func verifyDDDDomainBoundaries(root string) (bool, []dddViolation) {
	found := false
	var violations []dddViolation
	fset := token.NewFileSet()

	_ = filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			if d.Name() == ".git" || d.Name() == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(p, ".go") {
			return nil
		}
		rel, _ := filepath.Rel(root, p)
		relSlash := filepath.ToSlash(rel)
		if !strings.HasPrefix(relSlash, "internal/domain/") && !strings.Contains(relSlash, "/internal/domain/") {
			return nil
		}
		found = true

		f, err := parser.ParseFile(fset, p, nil, parser.ImportsOnly)
		if err != nil {
			return nil
		}
		for _, imp := range f.Imports {
			pathVal, unqErr := strconv.Unquote(imp.Path.Value)
			if unqErr != nil {
				continue
			}
			if isForbiddenDomainImport(pathVal) {
				violations = append(violations, dddViolation{
					path: relSlash,
					imp:  pathVal,
				})
			}
		}
		return nil
	})
	sort.Slice(violations, func(i, j int) bool {
		if violations[i].path != violations[j].path {
			return violations[i].path < violations[j].path
		}
		return violations[i].imp < violations[j].imp
	})
	return found, violations
}

func isForbiddenDomainImport(imp string) bool {
	if strings.Contains(imp, "/internal/application") ||
		strings.Contains(imp, "/internal/interfaces") ||
		strings.Contains(imp, "/internal/infrastructure") {
		return true
	}
	if strings.HasPrefix(imp, "github.com/argos-io/argos/plugin") {
		return true
	}
	for _, prefix := range []string{
		"github.com/argos-io/argos/core/server",
		"github.com/argos-io/argos/core/client",
		"github.com/argos-io/argos/core/transport",
		"github.com/argos-io/argos/core/app",
		"github.com/argos-io/argos/core/protocol",
	} {
		if strings.HasPrefix(imp, prefix) {
			return true
		}
	}
	return false
}
