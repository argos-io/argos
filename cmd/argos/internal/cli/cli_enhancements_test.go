package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/argos-io/argos/cmd/argos/internal/cli"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/server"
	connectcodec "github.com/argos-io/argos/plugin/codec/connect"
	grpccodec "github.com/argos-io/argos/plugin/codec/grpc"
	"github.com/argos-io/argos/plugin/codec/httpjson"
	httptransport "github.com/argos-io/argos/plugin/transport/http"
)

func TestCLIHelpFlagsExitZero(t *testing.T) {
	t.Parallel()

	textCases := [][]string{
		{"--help"},
		{"-h"},
		{"help", "gen"},
		{"init", "--help"},
		{"gen", "-h"},
		{"validate", "--help"},
		{"inspect", "-h"},
		{"call", "--help"},
		{"config", "--help"},
		{"config", "schema", "-h"},
		{"config", "explain", "--help"},
		{"doctor", "-h"},
	}
	for _, args := range textCases {
		var stdout, stderr bytes.Buffer
		code := cli.Run(t.Context(), args, &stdout, &stderr, cli.Options{})
		if code != cli.ExitOK {
			t.Fatalf("args %v expected ExitOK(0), got %d (stdout=%q stderr=%q)", args, code, stdout.String(), stderr.String())
		}
		if !strings.Contains(stdout.String(), "Usage: argos") {
			t.Fatalf("args %v expected Usage output, got %q", args, stdout.String())
		}
	}

	jsonCases := [][]string{
		{"--help", "--json"},
		{"gen", "-h", "--json"},
		{"config", "explain", "--help", "--json"},
	}
	for _, args := range jsonCases {
		code, env := runJSON(t, args, cli.Options{})
		if code != cli.ExitOK || !env.OK {
			t.Fatalf("args %v expected ExitOK JSON envelope, got code=%d env=%+v", args, code, env)
		}
	}
}

func TestCLIConfigExplainYAMLProvenanceRedactionAndPluginSchemas(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()

	// 1. config schema --json exposes all 10 built-in plugin descriptor schemas.
	code, schemaEnv := runJSON(t, []string{"config", "schema", "--json"}, cli.Options{WorkDir: tmp})
	if code != cli.ExitOK || !schemaEnv.OK {
		t.Fatalf("config schema failed: code=%d env=%+v", code, schemaEnv)
	}
	rawSchema, _ := json.Marshal(schemaEnv.Data)
	for _, wantKey := range []string{
		`"breaker"`,
		`"ratelimit"`,
		`"retry"`,
		`"hedging"`,
		`"timeout"`,
		`"recovery"`,
		`"apikey"`,
		`"rbac"`,
		`"http"`,
		`"tcp"`,
	} {
		if !strings.Contains(string(rawSchema), wantKey) {
			t.Fatalf("expected built-in plugin schema %s in config schema: %s", wantKey, rawSchema)
		}
	}

	// 2. Missing --config file returns ExitUsageOrConfig + FILE_NOT_FOUND.
	code, missingEnv := runJSON(t, []string{"config", "explain", "--config", "missing.yaml", "--json"}, cli.Options{WorkDir: tmp})
	if code != cli.ExitUsageOrConfig || !hasDiagCode(missingEnv.Diagnostics, "FILE_NOT_FOUND") {
		t.Fatalf("expected ExitUsageOrConfig + FILE_NOT_FOUND, got code=%d env=%+v", code, missingEnv)
	}

	// 3. Valid YAML + repeatable --set merges default < file < flag and redacts secrets.
	yamlPath := filepath.Join(tmp, "argos.yaml")
	yamlBody := `server:
  listen: "127.0.0.1:8088"
telemetry:
  log_level: "warn"
interceptor:
  retry:
    max_attempts: 4
security:
  apikey:
    keys:
      - "super-secret-yaml-token"
`
	if err := os.WriteFile(yamlPath, []byte(yamlBody), 0o644); err != nil {
		t.Fatal(err)
	}

	code, explainEnv := runJSON(t, []string{
		"config", "explain",
		"--config", "argos.yaml",
		"--set", "telemetry.log_level=debug",
		"--json",
	}, cli.Options{WorkDir: tmp})
	if code != cli.ExitOK || !explainEnv.OK {
		t.Fatalf("config explain --config failed: code=%d env=%+v", code, explainEnv)
	}

	rawExplain, _ := json.Marshal(explainEnv.Data)
	if strings.Contains(string(rawExplain), "super-secret-yaml-token") {
		t.Fatalf("expected security.apikey.keys secret to be redacted in explain output: %s", rawExplain)
	}

	var parsed struct {
		Entries []config.Entry `json:"entries"`
	}
	if err := json.Unmarshal(rawExplain, &parsed); err != nil {
		t.Fatal(err)
	}
	byPath := make(map[string]config.Entry, len(parsed.Entries))
	for _, e := range parsed.Entries {
		byPath[e.Path] = e
	}

	if got := byPath["server.listen"]; got.Source != config.SourceFile || got.Value != "127.0.0.1:8088" {
		t.Fatalf("expected server.listen from SourceFile=127.0.0.1:8088, got %+v", got)
	}
	if got := byPath["telemetry.log_level"]; got.Source != config.SourceFlag || got.Value != "debug" {
		t.Fatalf("expected telemetry.log_level overridden by SourceFlag=debug, got %+v", got)
	}
	if got := byPath["admin.listen"]; got.Source != config.SourceDefault || got.Value != "127.0.0.1:9090" {
		t.Fatalf("expected admin.listen from SourceDefault=127.0.0.1:9090, got %+v", got)
	}
	if got := byPath["interceptor.retry.max_attempts"]; got.Source != config.SourceFile {
		t.Fatalf("expected interceptor.retry.max_attempts from SourceFile, got %+v", got)
	}
}

func TestCLIProtoImportsAndWKTsAcrossValidateInspectAndGen(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()

	incDir := filepath.Join(tmp, "third_party", "common")
	svcDir := filepath.Join(tmp, "apis", "order", "v1")
	outDir := filepath.Join(tmp, "gen", "orderv1")
	if err := os.MkdirAll(incDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(svcDir, 0o755); err != nil {
		t.Fatal(err)
	}

	commonProto := `syntax = "proto3";
package common.v1;

message Money {
  string currency = 1;
  int64 units = 2;
}
`
	if err := os.WriteFile(filepath.Join(incDir, "money.proto"), []byte(commonProto), 0o644); err != nil {
		t.Fatal(err)
	}

	orderProto := `syntax = "proto3";
package order.v1;

import "money.proto";
import "google/protobuf/timestamp.proto";
import "google/protobuf/empty.proto";

message CreateOrderReq {
  string order_id = 1 [(argos.validate) = { required: true }];
  common.v1.Money amount = 2;
  google.protobuf.Timestamp created_at = 3;
}

service OrderService {
  rpc CreateOrder(CreateOrderReq) returns (google.protobuf.Empty);
}
`
	orderProtoPath := filepath.Join(svcDir, "order.proto")
	if err := os.WriteFile(orderProtoPath, []byte(orderProto), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. validate with -I
	code, vEnv := runJSON(t, []string{"validate", "--input", orderProtoPath, "-I", incDir, "--json"}, cli.Options{WorkDir: tmp})
	if code != cli.ExitOK || !vEnv.OK {
		t.Fatalf("validate with -I and WKT failed: code=%d env=%+v", code, vEnv)
	}

	// 2. inspect with --import-path
	code, iEnv := runJSON(t, []string{"inspect", "--input", orderProtoPath, "--import-path", incDir, "--json"}, cli.Options{WorkDir: tmp})
	if code != cli.ExitOK || !iEnv.OK {
		t.Fatalf("inspect with --import-path failed: code=%d env=%+v", code, iEnv)
	}

	// 3. gen with -I (stdlib zero-dep mode)
	code, gEnv := runJSON(t, []string{"gen", "--input", orderProtoPath, "-I", incDir, "--out", outDir, "--pkg", "orderv1", "--json"}, cli.Options{WorkDir: tmp})
	if code != cli.ExitOK || !gEnv.OK {
		t.Fatalf("gen with -I and WKT failed: code=%d env=%+v", code, gEnv)
	}
	genGo, err := os.ReadFile(filepath.Join(outDir, "order_argos.gen.go"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(genGo), "type CommonV1Money struct") ||
		!strings.Contains(string(genGo), "type Empty struct") ||
		!strings.Contains(string(genGo), `\"format\":\"date-time\"`) {
		t.Fatalf("expected imported CommonV1Money, WKT Empty, and date-time schema in stdlib generated code:\n%s", genGo)
	}

	// 4. gen with -I --external-types (Protobuf WKT ecosystem mode)
	extOutDir := filepath.Join(tmp, "gen_ext", "orderv1")
	code, extEnv := runJSON(t, []string{"gen", "--input", orderProtoPath, "-I", incDir, "--out", extOutDir, "--pkg", "orderv1", "--external-types", "--json"}, cli.Options{WorkDir: tmp})
	if code != cli.ExitOK || !extEnv.OK {
		t.Fatalf("gen --external-types with -I and WKT failed: code=%d env=%+v", code, extEnv)
	}
	extGo, err := os.ReadFile(filepath.Join(extOutDir, "order_argos.gen.go"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(extGo), `"google.golang.org/protobuf/types/known/emptypb"`) ||
		!strings.Contains(string(extGo), "*emptypb.Empty") {
		t.Fatalf("expected emptypb import and *emptypb.Empty in --external-types generated code:\n%s", extGo)
	}
}

func TestCLICallMultiProtocolAndCustomHeaders(t *testing.T) {
	t.Parallel()

	// 1. inspect --url forwards repeatable --header flags.
	inspectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer inspect-token" || r.Header.Get("X-Tenant") != "acme" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"service":"ok"}`))
	}))
	t.Cleanup(inspectSrv.Close)

	code, env := runJSON(t, []string{
		"inspect", "--url", inspectSrv.URL,
		"--header", "Authorization: Bearer inspect-token",
		"--header", "X-Tenant: acme",
		"--json",
	}, cli.Options{})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("inspect --url with --header failed: code=%d env=%+v", code, env)
	}

	// 2. Multi-protocol Argos server (gRPC h2c + gRPC-Web + Connect + HTTP/JSON on one listener)
	//    verifying header propagation across every protocol in `argos call`.
	httpSrv, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer httpSrv.Close(context.Background())

	authCheck := pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				if req.Meta.Get("x-api-key") != "cli-key-123" {
					return nil, errors.New(errors.CodeUnauthenticated, "missing x-api-key")
				}
				return next(ctx, req)
			}
		},
	}

	srv := server.New(
		server.WithTransports(httpSrv),
		server.WithProtocols(
			grpccodec.NewProtocol(grpccodec.WithCodecName("json")),
			grpccodec.NewProtocol(grpccodec.WithWebMode(true), grpccodec.WithCodecName("json")),
			connectcodec.NewProtocol(),
			httpjson.NewProtocol(),
		),
		server.WithInterceptors(authCheck),
	)
	type echoReq struct {
		Message string `json:"message"`
	}
	type echoResp struct {
		Reply string `json:"reply"`
	}
	if err := server.RegisterTypedUnary(srv, &contract.Operation{
		Service: "demo.v1.EchoService",
		Name:    "Echo",
		Pattern: contract.PatternUnary,
	}, func(_ context.Context, r *echoReq) (*echoResp, error) {
		return &echoResp{Reply: "echo:" + r.Message}, nil
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = srv.Serve(ctx) }()

	for _, tc := range []struct {
		proto string
		addr  string
	}{
		{proto: "httpjson", addr: "http://" + httpSrv.Addr()},
		{proto: "connect", addr: httpSrv.Addr()},
		{proto: "grpc", addr: httpSrv.Addr()},
		{proto: "grpc-web", addr: "http://" + httpSrv.Addr()},
	} {
		code, env := runJSON(t, []string{
			"call",
			"--protocol", tc.proto,
			"--addr", tc.addr,
			"--service", "demo.v1.EchoService",
			"--method", "Echo",
			"--header", "X-Api-Key: cli-key-123",
			"--data", `{"message":"` + tc.proto + `"}`,
			"--json",
		}, cli.Options{})
		if code != cli.ExitOK || !env.OK {
			t.Fatalf("argos call --protocol %s (%s) failed: code=%d env=%+v", tc.proto, tc.addr, code, env)
		}
		raw, _ := json.Marshal(env.Data)
		if !strings.Contains(string(raw), "echo:"+tc.proto) {
			t.Fatalf("unexpected response for protocol %s: %s", tc.proto, raw)
		}
	}

	// Missing header fails with ExitCallError + unauthenticated.
	code, unauthEnv := runJSON(t, []string{
		"call",
		"--protocol", "connect",
		"--addr", httpSrv.Addr(),
		"--service", "demo.v1.EchoService",
		"--method", "Echo",
		"--data", `{"message":"noauth"}`,
		"--json",
	}, cli.Options{})
	if code != cli.ExitCallError || !hasDiagCode(unauthEnv.Diagnostics, errors.CodeUnauthenticated.String()) {
		t.Fatalf("expected ExitCallError + %s without header, got code=%d env=%+v", errors.CodeUnauthenticated.String(), code, unauthEnv)
	}
}
