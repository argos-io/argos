package codegen_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/schema/codegen"
	protoparser "github.com/argos-io/argos/schema/dsl/proto"
	"github.com/argos-io/argos/schema/ir"
	"github.com/argos-io/argos/schema/validate"
)

func intPtr(v int) *int { return &v }

// checkImportsExact asserts every import in src is referenced and every
// package selector referenced is imported (the property `go build` enforces).
func checkImportsExact(t *testing.T, src []byte) {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), "gen.go", src, parser.AllErrors|parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("generated code does not parse: %v\n%s", err, src)
	}
	imported := map[string]bool{}
	for _, imp := range f.Imports {
		if imp.Name != nil && imp.Name.Name != "" && imp.Name.Name != "_" && imp.Name.Name != "." {
			imported[imp.Name.Name] = true
			continue
		}
		p, _ := strconv.Unquote(imp.Path.Value)
		imported[p[strings.LastIndex(p, "/")+1:]] = true
	}
	used := map[string]bool{}
	ast.Inspect(f, func(n ast.Node) bool {
		if sel, ok := n.(*ast.SelectorExpr); ok {
			if id, ok := sel.X.(*ast.Ident); ok {
				used[id.Name] = true
			}
		}
		return true
	})
	for name := range imported {
		if !used[name] {
			t.Fatalf("import %q is unused in generated code:\n%s", name, src)
		}
	}
	for _, pkg := range []string{
		"context", "json", "fmt", "regexp", "slices", "strconv", "strings", "sync", "utf8",
		"client", "codec", "contract", "errors", "message", "pipeline", "server",
		"anypb", "durationpb", "emptypb", "fieldmaskpb", "structpb", "timestamppb", "wrapperspb",
	} {
		if used[pkg] && !imported[pkg] {
			t.Fatalf("package %q referenced but not imported:\n%s", pkg, src)
		}
	}
}

func oneWayOnlySchema() *ir.Schema {
	return &ir.Schema{
		Syntax:  "proto3",
		Package: "acme.events.v1",
		Messages: []*ir.MessageType{
			{
				Name:        "Event",
				Description: "Event uses fmt.Sprintf, strings.ToLower and regexp.MustCompile in prose only.",
				Fields: []*ir.Field{
					{Name: "id", Number: 1, Type: "string", Validate: &ir.ValidateRule{Required: true, MinLen: intPtr(2), MaxLen: intPtr(4)}},
					{Name: "status", Number: 2, Type: "Status", Validate: &ir.ValidateRule{Required: true}},
					{Name: "detail", Number: 3, Type: "Detail", Validate: &ir.ValidateRule{Required: true}},
				},
			},
			{Name: "Detail", Fields: []*ir.Field{{Name: "note", Number: 1, Type: "string"}}},
			{Name: "Ack", Fields: []*ir.Field{{Name: "ok", Number: 1, Type: "bool"}}},
		},
		Enums: []*ir.EnumType{{Name: "Status", Values: []ir.EnumValue{{Name: "ACTIVE", Number: 0}}}},
		Services: []*ir.ServiceDef{{
			Name:     "EventService",
			FullName: "acme.events.v1.EventService",
			Methods: []*ir.MethodDef{{
				Name: "Publish", InputType: "Event", OutputType: "Ack", OneWay: true,
				Description: "Publish calls fmt.Println and context.Background() in docs only.",
			}},
		}},
	}
}

func TestGenerateImportsOneWayOnlyAndProseSelectors(t *testing.T) {
	t.Parallel()
	out, err := codegen.Generate(oneWayOnlySchema(), codegen.Options{PackageName: "eventsv1", BaseName: "events"})
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	checkImportsExact(t, out.GoCode)
	code := string(out.GoCode)
	for _, want := range []string{`"github.com/argos-io/argos/core/message"`, `"unicode/utf8"`, "m.Detail == nil", `m.Status == ""`} {
		if !strings.Contains(code, want) {
			t.Fatalf("expected %q in generated code:\n%s", want, code)
		}
	}
	for _, unwanted := range []string{`"fmt"`, `"regexp"`, `"github.com/argos-io/argos/core/pipeline"`} {
		if strings.Contains(code, unwanted) {
			t.Fatalf("unexpected import %s in generated code:\n%s", unwanted, code)
		}
	}
}

func TestGenerateOneWayOnlyCompilesAndValidatesRunes(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("compiles generated code with the go tool")
	}
	out, err := codegen.Generate(oneWayOnlySchema(), codegen.Options{PackageName: "eventsv1", BaseName: "events"})
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	coreDir, err := filepath.Abs(filepath.Join("..", "..", "core"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	goMod := "module example.com/oneway\n\ngo 1.27\n\nrequire github.com/argos-io/argos/core v0.0.0\n\nreplace github.com/argos-io/argos/core => " + coreDir + "\n"
	testSrc := `package eventsv1
import "testing"
func TestRunes(t *testing.T) {
	ev := &Event{ID: "日本語", Status: Status_ACTIVE, Detail: &Detail{}}
	if err := ev.Validate(); err != nil { t.Fatalf("3 runes must satisfy max_len=4: %v", err) }
	ev.ID = "日本語日本"
	if ev.Validate() == nil { t.Fatal("5 runes must violate max_len=4") }
	ev.ID = "ab"
	ev.Detail = nil
	if ev.Validate() == nil { t.Fatal("required message field must be checked") }
	ev.Detail = &Detail{}
	ev.Status = ""
	if ev.Validate() == nil { t.Fatal("required enum field must be checked") }
}
`
	for name, content := range map[string]string{"go.mod": goMod, out.GoFilename: string(out.GoCode), "gen_test.go": testSrc} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command("go", "test", "./...")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=-mod=mod")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("generated OneWay-only code failed to compile/test: %v\n%s\n%s", err, b, out.GoCode)
	}
}

func TestGenerateSanitizesIdentifiersAndPackage(t *testing.T) {
	t.Parallel()
	s := &ir.Schema{
		Package:  "acme.type",
		Messages: []*ir.MessageType{{Name: "1st message", Fields: []*ir.Field{{Name: "2fa code", Number: 1, Type: "string"}}}},
	}
	out, err := codegen.Generate(s, codegen.Options{})
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	checkImportsExact(t, out.GoCode)
	code := string(out.GoCode)
	if !strings.Contains(code, "package _type") || !strings.Contains(code, "type X1stMessage struct") || !strings.Contains(code, "X2faCode string") {
		t.Fatalf("identifiers not sanitized:\n%s", code)
	}
}

func floatPtr(v float64) *float64 { return &v }
func int64Ptr(v int64) *int64     { return &v }

func TestGenerateExternalTypesProtoGoIdentAndPkgStrip(t *testing.T) {
	t.Parallel()
	s := &ir.Schema{
		Package: "acme.order.v1",
		Enums: []*ir.EnumType{
			{Name: "OrderStatus", Values: []ir.EnumValue{{Name: "UNSPECIFIED", Number: 0}, {Name: "PAID", Number: 1}}},
			{Name: "Outer_State", Values: []ir.EnumValue{{Name: "IDLE", Number: 0}, {Name: "RUN", Number: 1}}},
		},
		Messages: []*ir.MessageType{
			{
				Name: "Outer_Inner",
				Fields: []*ir.Field{
					{Name: "order_id", Number: 1, Type: "string", Validate: &ir.ValidateRule{Required: true}},
					{Name: "http_url", Number: 2, Type: "string"},
					{Name: "status", Number: 3, Type: "acme.order.v1.OrderStatus"},
					{Name: "state", Number: 4, Type: "acme.order.v1.Outer.State"},
				},
			},
		},
		Services: []*ir.ServiceDef{{
			Name:     "OrderService",
			FullName: "acme.order.v1.OrderService",
			Methods: []*ir.MethodDef{{
				Name:       "Check",
				InputType:  "acme.order.v1.Outer.Inner",
				OutputType: "Outer_Inner",
			}},
		}},
	}

	extOut, err := codegen.Generate(s, codegen.Options{PackageName: "orderv1", ExternalTypes: true})
	if err != nil {
		t.Fatalf("Generate external: %v", err)
	}
	checkImportsExact(t, extOut.GoCode)
	extCode := string(extOut.GoCode)
	for _, want := range []string{
		"func (m *Outer_Inner) Validate() error",
		"m.OrderId",
		"m.HttpUrl",
		"OrderStatus_value[values[0]]",
		"Outer_State_value[values[0]]",
		"Check(ctx context.Context, req *Outer_Inner) (*Outer_Inner, error)",
	} {
		if !strings.Contains(extCode, want) {
			t.Fatalf("expected %q in ExternalTypes code:\n%s", want, extCode)
		}
	}

	intOut, err := codegen.Generate(s, codegen.Options{PackageName: "orderv1", ExternalTypes: false})
	if err != nil {
		t.Fatalf("Generate internal: %v", err)
	}
	checkImportsExact(t, intOut.GoCode)
	intCode := string(intOut.GoCode)
	for _, want := range []string{
		"OrderID string",
		"HTTPURL string",
		"Status  OrderStatus",
	} {
		if !strings.Contains(intCode, want) {
			t.Fatalf("expected %q in internal types code:\n%s", want, intCode)
		}
	}
}

func TestGenerateBindParamValidateCollisionsAndExactIntRuntime(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("compiles generated code with the go tool")
	}

	// Covers:
	// 1. Field names "validate" and "bind_param" colliding with struct methods
	// 2. Duplicate HTTP param wire aliases across multiple routes targeting the same message
	// 3. Repeated scalar & enum BindParam + canonical *errors.Error on parse error
	// 4. ValidateRule.Enum, optional string MinLen, recursive Validate() on msg/slice/map,
	//    and exact 64-bit integer bounds (> 2^53) without float64 precision loss.
	exactBound := int64(9007199254740993) // 2^53 + 1
	s := &ir.Schema{
		Package: "acme.test.v1",
		Enums: []*ir.EnumType{{
			Name:   "Role",
			Values: []ir.EnumValue{{Name: "GUEST", Number: 0}, {Name: "ADMIN", Number: 1}, {Name: "BANNED", Number: 2}},
		}},
		Messages: []*ir.MessageType{
			{
				Name: "Child",
				Fields: []*ir.Field{
					{Name: "code", Number: 1, Type: "string", Validate: &ir.ValidateRule{Required: true, MinLen: intPtr(2)}},
				},
			},
			{
				Name: "ComplexReq",
				Fields: []*ir.Field{
					{Name: "validate", Number: 1, Type: "string", Validate: &ir.ValidateRule{MinLen: intPtr(3)}},
					{Name: "bind_param", Number: 2, Type: "string", HTTPParamName: "x-shared"},
					{Name: "other_alias", Number: 3, Type: "string", HTTPParamName: "x-shared"},
					{Name: "org_id", Number: 4, Type: "string"},
					{Name: "counts", Number: 5, Type: "int32", Repeated: true},
					{Name: "flags", Number: 6, Type: "bool", Repeated: true},
					{Name: "roles", Number: 7, Type: "acme.test.v1.Role", Repeated: true, Validate: &ir.ValidateRule{Enum: []string{"GUEST", "ADMIN"}}},
					{Name: "tier", Number: 8, Type: "string", Validate: &ir.ValidateRule{Enum: []string{"FREE", "PRO"}}},
					{Name: "snowflake", Number: 9, Type: "int64", Validate: &ir.ValidateRule{
						Min:    floatPtr(float64(exactBound)),
						MinInt: int64Ptr(exactBound),
					}},
					{Name: "single_child", Number: 10, Type: "Child"},
					{Name: "children", Number: 11, Type: "Child", Repeated: true},
					{Name: "child_map", Number: 12, Type: "map", MapKeyType: "string", MapValueType: "Child"},
				},
			},
			{Name: "ComplexResp", Fields: []*ir.Field{{Name: "ok", Number: 1, Type: "bool"}}},
		},
		Services: []*ir.ServiceDef{{
			Name:     "ComplexService",
			FullName: "acme.test.v1.ComplexService",
			Methods: []*ir.MethodDef{
				{
					Name: "RouteA", InputType: "ComplexReq", OutputType: "ComplexResp",
					Idempotent: true,
					HTTP: &contract.HTTPBinding{
						Method: "GET",
						Path:   "/v1/a/{id}",
						Params: []contract.ParamBinding{
							{Name: "id", Field: "org_id", Source: contract.ParamPath},
							{Name: "x-tenant", Field: "org_id", Source: contract.ParamHeader},
						},
					},
				},
				{
					Name: "RouteB", InputType: "ComplexReq", OutputType: "ComplexResp",
					Idempotent: true,
					HTTP: &contract.HTTPBinding{
						Method: "GET",
						Path:   "/v1/b/{id}",
						Params: []contract.ParamBinding{
							{Name: "id", Field: "org_id", Source: contract.ParamPath},
							{Name: "x-tenant", Field: "org_id", Source: contract.ParamHeader},
						},
					},
				},
			},
		}},
	}

	out, err := codegen.Generate(s, codegen.Options{PackageName: "complexv1", BaseName: "complex"})
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	checkImportsExact(t, out.GoCode)

	coreDir, err := filepath.Abs(filepath.Join("..", "..", "core"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	goMod := "module example.com/complex\n\ngo 1.27\n\nrequire github.com/argos-io/argos/core v0.0.0\n\nreplace github.com/argos-io/argos/core => " + coreDir + "\n"
	testSrc := `package complexv1

import (
	"testing"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
)

func TestRuntimeBehaviors(t *testing.T) {
	req := &ComplexReq{Snowflake: 9007199254740993}

	// 1. Optional string with MinLen=3 passes when empty "", fails when "ab", passes when "abc".
	if err := req.Validate(); err != nil {
		t.Fatalf("optional empty Validate_ field should pass: %v", err)
	}
	req.Validate_ = "ab"
	if errors.CodeOf(req.Validate()) != errors.CodeInvalidArgument {
		t.Fatal("expected optional non-empty short string to fail MinLen")
	}
	req.Validate_ = "abc"
	if err := req.Validate(); err != nil {
		t.Fatalf("expected 3-char Validate_ to pass: %v", err)
	}

	// 2. Exact int64 bound 2^53+1: 2^53 (9007199254740992) MUST fail even though float64(2^53+1)==float64(2^53)!
	req.Snowflake = 9007199254740992
	if errors.CodeOf(req.Validate()) != errors.CodeInvalidArgument {
		t.Fatal("expected 9007199254740992 < 9007199254740993 to fail exact int64 comparison")
	}
	req.Snowflake = 9007199254740993
	if err := req.Validate(); err != nil {
		t.Fatalf("expected exact bound 9007199254740993 to pass: %v", err)
	}

	// 3. ValidateRule.Enum on string and repeated enum.
	req.Tier = "ENTERPRISE"
	if errors.CodeOf(req.Validate()) != errors.CodeInvalidArgument {
		t.Fatal("expected disallowed string enum value to fail")
	}
	req.Tier = "PRO"
	if err := req.Validate(); err != nil {
		t.Fatalf("expected allowed Tier=PRO to pass: %v", err)
	}

	// 4. BindParam wire alias from HTTP.Params, repeated scalars/enums, and canonical *errors.Error on parse error.
	if err := req.BindParam(contract.ParamHeader, "x-tenant", []string{"org-42"}); err != nil || req.OrgID != "org-42" {
		t.Fatalf("wire alias x-tenant failed: org=%q err=%v", req.OrgID, err)
	}
	if err := req.BindParam(contract.ParamQuery, "counts", []string{"10", "20"}); err != nil || len(req.Counts) != 2 || req.Counts[1] != 20 {
		t.Fatalf("repeated int32 bind failed: counts=%v err=%v", req.Counts, err)
	}
	if err := req.BindParam(contract.ParamQuery, "flags", []string{"true", "false"}); err != nil || len(req.Flags) != 2 || !req.Flags[0] || req.Flags[1] {
		t.Fatalf("repeated bool bind failed: flags=%v err=%v", req.Flags, err)
	}
	if err := req.BindParam(contract.ParamQuery, "roles", []string{"GUEST", "ADMIN"}); err != nil || len(req.Roles) != 2 {
		t.Fatalf("repeated enum bind failed: roles=%v err=%v", req.Roles, err)
	}
	if err := req.Validate(); err != nil {
		t.Fatalf("expected valid bound roles to pass: %v", err)
	}
	if err := req.BindParam(contract.ParamQuery, "roles", []string{"BANNED"}); err != nil {
		t.Fatal(err)
	}
	if errors.CodeOf(req.Validate()) != errors.CodeInvalidArgument {
		t.Fatal("expected disallowed enum element BANNED to fail Validate()")
	}
	req.Roles = req.Roles[:2]

	badErr := req.BindParam(contract.ParamQuery, "counts", []string{"not-an-int"})
	if badErr == nil || errors.CodeOf(badErr) != errors.CodeInvalidArgument {
		t.Fatalf("expected canonical CodeInvalidArgument on parse failure, got %T %v", badErr, badErr)
	}
	if _, ok := badErr.(*errors.Error); !ok {
		t.Fatalf("expected *errors.Error return from BindParam, got %T", badErr)
	}

	// 5. Recursive Validate() on singular child, slice of children, and map of children (with nil guards).
	req.Children = []*Child{nil, {Code: "ok"}}
	req.ChildMap = map[string]*Child{"nil": nil, "good": {Code: "ok"}}
	if err := req.Validate(); err != nil {
		t.Fatalf("nil pointers in optional child/slice/map must be guarded: %v", err)
	}
	req.SingleChild = &Child{Code: "x"} // violates MinLen=2
	if errors.CodeOf(req.Validate()) != errors.CodeInvalidArgument {
		t.Fatal("expected recursive SingleChild.Validate() failure")
	}
	req.SingleChild = nil
	req.Children = []*Child{{Code: "x"}}
	if errors.CodeOf(req.Validate()) != errors.CodeInvalidArgument {
		t.Fatal("expected recursive slice Children[0].Validate() failure")
	}
	req.Children = nil
	req.ChildMap = map[string]*Child{"bad": {Code: "x"}}
	if errors.CodeOf(req.Validate()) != errors.CodeInvalidArgument {
		t.Fatal("expected recursive ChildMap[\"bad\"].Validate() failure")
	}
}
`
	for name, content := range map[string]string{
		"go.mod":       goMod,
		out.GoFilename: string(out.GoCode),
		"gen_test.go":  testSrc,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command("go", "test", "./...")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=-mod=mod")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("generated complex code failed to compile/test: %v\n%s\n%s", err, b, out.GoCode)
	}
}

func writeMultiFileWKTProtos(t *testing.T) (entryPath string, importDir string) {
	t.Helper()
	tmp := t.TempDir()
	entryDir := filepath.Join(tmp, "api", "order", "v1")
	importDir = filepath.Join(tmp, "shared_protos")

	write := func(p, content string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// Cross-package imported proto (different package + different go_package)
	write(filepath.Join(importDir, "common", "v1", "pagination.proto"), `
syntax = "proto3";
package common.v1;
option go_package = "example.com/common/v1;commonv1";

enum SortDir {
  SORT_DIR_UNSPECIFIED = 0;
  SORT_DIR_ASC = 1;
  SORT_DIR_DESC = 2;
}

message Pagination {
  int32 limit = 1 [(argos.validate) = { min: 1, max: 500 }];
  SortDir dir = 2;
}
`)

	// Same-package imported proto
	write(filepath.Join(entryDir, "money.proto"), `
syntax = "proto3";
package acme.order.v1;
option go_package = "example.com/order/v1;orderv1";

message Money {
  string currency = 1 [(argos.validate) = { required: true, pattern: "^[A-Z]{3}$" }];
  int64 cents = 2;
}
`)

	// Entry proto importing sibling money.proto, cross-package pagination.proto, and all google/protobuf WKTs!
	entryPath = filepath.Join(entryDir, "order_wkt.proto")
	write(entryPath, `
syntax = "proto3";
package acme.order.v1;
option go_package = "example.com/order/v1;orderv1";

import "money.proto";
import "common/v1/pagination.proto";
import "google/protobuf/empty.proto";
import "google/protobuf/timestamp.proto";
import "google/protobuf/duration.proto";
import "google/protobuf/field_mask.proto";
import "google/protobuf/struct.proto";
import "google/protobuf/wrappers.proto";
import "google/protobuf/any.proto";

message WKTShowcaseReq {
  Money total = 1 [(argos.validate) = { required: true }];
  common.v1.Pagination page = 2;
  common.v1.SortDir sort_override = 3;
  google.protobuf.Empty marker = 4;
  google.protobuf.Timestamp scheduled_at = 5 [(argos.validate) = { required: true }];
  google.protobuf.Duration timeout = 6;
  google.protobuf.FieldMask update_mask = 7;
  google.protobuf.Struct metadata = 8 [(argos.validate) = { required: true }];
  google.protobuf.Value dynamic_val = 9 [(argos.validate) = { required: true }];
  google.protobuf.ListValue tags_list = 10 [(argos.validate) = { required: true }];
  google.protobuf.NullValue null_marker = 11;
  google.protobuf.Any extension = 12;
  google.protobuf.StringValue note = 13 [(argos.validate) = { min_len: 2 }];
  google.protobuf.BoolValue dry_run = 14;
  google.protobuf.Int32Value retries = 15;
  google.protobuf.Int64Value seq_no = 16 [(argos.validate) = { min: 1 }];
  google.protobuf.UInt32Value shard = 17;
  google.protobuf.UInt64Value checksum = 18;
  google.protobuf.FloatValue ratio = 19;
  google.protobuf.DoubleValue score = 20;
  google.protobuf.BytesValue signature = 21;
}

service WKTShowcaseService {
  rpc Health(google.protobuf.Empty) returns (google.protobuf.Empty) {
    option (argos.http) = { get: "/v1/health" };
    option (argos.idempotent) = true;
    option (argos.side_effect) = "read_only";
  }
  rpc Submit(WKTShowcaseReq) returns (google.protobuf.Timestamp) {
    option (argos.http) = { post: "/v1/showcase" };
  }
}
`)
	return entryPath, importDir
}

func TestGenerateMultiFileImportsAndAllWKTsStdlibCompilesAndRuns(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("compiles generated code with the go tool")
	}

	entryPath, importDir := writeMultiFileWKTProtos(t)
	s, err := protoparser.ParseFile(entryPath, protoparser.ParseOptions{
		ImportPaths: []string{importDir},
	})
	if err != nil {
		t.Fatalf("ParseFile failed: %v", err)
	}
	if diags := validate.Schema(s); validate.HasErrors(diags) {
		t.Fatalf("validate.Schema failed: %+v", diags)
	}

	out, err := codegen.Generate(s, codegen.Options{
		PackageName:   "orderv1",
		BaseName:      "order_wkt",
		ExternalTypes: false,
	})
	if err != nil {
		t.Fatalf("codegen.Generate(ExternalTypes: false) failed: %v", err)
	}
	checkImportsExact(t, out.GoCode)

	code := string(out.GoCode)
	if strings.Contains(code, "google.golang.org/protobuf") {
		t.Fatalf("ExternalTypes=false must not import google.golang.org/protobuf:\n%s", code)
	}
	for _, want := range []string{
		"type Empty struct{}",
		"type Money struct",
		"type CommonV1Pagination struct",
		"type CommonV1SortDir string",
	} {
		if !strings.Contains(code, want) {
			t.Fatalf("expected %q in ExternalTypes=false code:\n%s", want, code)
		}
	}

	coreDir, err := filepath.Abs(filepath.Join("..", "..", "core"))
	if err != nil {
		t.Fatal(err)
	}
	modDir := t.TempDir()
	goMod := "module example.com/wktstdlib\n\ngo 1.27\n\nrequire github.com/argos-io/argos/core v0.0.0\n\nreplace github.com/argos-io/argos/core => " + coreDir + "\n"
	testSrc := `package orderv1

import (
	"testing"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
)

func TestStdlibWKTAndMultiFileRuntime(t *testing.T) {
	e := &Empty{}
	if err := e.Validate(); err != nil {
		t.Fatalf("Empty.Validate failed: %v", err)
	}
	var nilEmpty *Empty
	if errors.CodeOf(nilEmpty.Validate()) != errors.CodeInvalidArgument {
		t.Fatal("nil *Empty must return CodeInvalidArgument")
	}

	req := &WKTShowcaseReq{
		Total:       &Money{Currency: "USD", Cents: 999},
		Page:        &CommonV1Pagination{Limit: 25, Dir: CommonV1SortDir_SORTDIRASC},
		ScheduledAt: "2026-12-17T00:00:00Z",
		Metadata:    map[string]any{"env": "prod"},
		DynamicVal:  42,
		TagsList:    []any{"a", "b"},
		SeqNo:       10,
	}
	if err := req.BindParam(contract.ParamQuery, "note", []string{"hi"}); err != nil || req.Note != "hi" {
		t.Fatalf("BindParam on StringValue failed: note=%q err=%v", req.Note, err)
	}
	if err := req.BindParam(contract.ParamQuery, "dry_run", []string{"true"}); err != nil || !req.DryRun {
		t.Fatalf("BindParam on BoolValue failed: dry_run=%v err=%v", req.DryRun, err)
	}
	if err := req.Validate(); err != nil {
		t.Fatalf("valid WKTShowcaseReq failed Validate(): %v", err)
	}

	// Violate imported cross-package Pagination bound (limit > 500) -> recursive Validate() catches it!
	req.Page.Limit = 999
	if errors.CodeOf(req.Validate()) != errors.CodeInvalidArgument {
		t.Fatal("expected imported CommonV1Pagination.Validate() failure for limit=999")
	}
	req.Page.Limit = 25

	// Violate StringValue min_len=2
	req.Note = "x"
	if errors.CodeOf(req.Validate()) != errors.CodeInvalidArgument {
		t.Fatal("expected StringValue min_len=2 failure")
	}
}
`
	for name, content := range map[string]string{
		"go.mod":       goMod,
		out.GoFilename: code,
		"wkt_test.go":  testSrc,
	} {
		if err := os.WriteFile(filepath.Join(modDir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command("go", "test", "./...")
	cmd.Dir = modDir
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=-mod=mod")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("ExternalTypes=false WKT + multi-file code failed to compile/test: %v\n%s\n%s", err, b, code)
	}
}

func TestGenerateMultiFileImportsAndWKTsExternalTypesCompilesAndRuns(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("compiles generated code with the go tool")
	}

	entryPath, importDir := writeMultiFileWKTProtos(t)
	s, err := protoparser.ParseFile(entryPath, protoparser.ParseOptions{
		ImportPaths: []string{importDir},
	})
	if err != nil {
		t.Fatalf("ParseFile failed: %v", err)
	}
	if diags := validate.Schema(s); validate.HasErrors(diags) {
		t.Fatalf("validate.Schema failed: %+v", diags)
	}

	out, err := codegen.Generate(s, codegen.Options{
		PackageName:   "orderv1",
		BaseName:      "order_wkt",
		ExternalTypes: true,
	})
	if err != nil {
		t.Fatalf("codegen.Generate(ExternalTypes: true) failed: %v", err)
	}
	checkImportsExact(t, out.GoCode)

	code := string(out.GoCode)
	// Only WKT packages actually referenced in the generated stub AST (emptypb, timestamppb)
	// and external Go packages referenced in BindParam (commonv1) must be imported;
	// WKT packages used solely on .pb.go struct fields (anypb, wrapperspb, etc.) must NOT
	// produce unused imports in *_argos.gen.go!
	for _, want := range []string{
		`"google.golang.org/protobuf/types/known/emptypb"`,
		`"google.golang.org/protobuf/types/known/timestamppb"`,
		`commonv1 "example.com/common/v1"`,
		"Health(ctx context.Context, req *emptypb.Empty) (*emptypb.Empty, error)",
		"Submit(ctx context.Context, req *WKTShowcaseReq) (*timestamppb.Timestamp, error)",
		"func (m *WKTShowcaseReq) Validate() error",
	} {
		if !strings.Contains(code, want) {
			t.Fatalf("expected %q in ExternalTypes=true generated code:\n%s", want, code)
		}
	}
	if strings.Contains(code, "func (m *Money) Validate() error") {
		t.Fatalf("imported message Money must not be emitted in ExternalTypes=true code:\n%s", code)
	}
	for _, unusedWKT := range []string{
		`"google.golang.org/protobuf/types/known/anypb"`,
		`"google.golang.org/protobuf/types/known/wrapperspb"`,
	} {
		if strings.Contains(code, unusedWKT) {
			t.Fatalf("unexpected unused WKT import %s in ExternalTypes=true code:\n%s", unusedWKT, code)
		}
	}
	// Cross-go_package Pagination must NOT have local methods defined on it, and WKT fields must NOT call .Validate().
	if strings.Contains(code, "Pagination) Validate()") || strings.Contains(code, "ScheduledAt.Validate()") {
		t.Fatalf("unexpected non-local or WKT Validate() in ExternalTypes=true code:\n%s", code)
	}

	// Also verify all 7 WKT packages are imported when referenced in RPC signatures.
	sAllRPCs, err := protoparser.Parse(`
syntax = "proto3";
package acme.allwkt.v1;
service AllWKTRPCService {
  rpc A(google.protobuf.Empty) returns (google.protobuf.Timestamp);
  rpc B(google.protobuf.Duration) returns (google.protobuf.FieldMask);
  rpc C(google.protobuf.Struct) returns (google.protobuf.ListValue);
  rpc D(google.protobuf.Any) returns (google.protobuf.StringValue);
}
`)
	if err != nil {
		t.Fatal(err)
	}
	allOut, err := codegen.Generate(sAllRPCs, codegen.Options{PackageName: "allwktv1", ExternalTypes: true})
	if err != nil {
		t.Fatal(err)
	}
	checkImportsExact(t, allOut.GoCode)
	for _, wantImp := range []string{
		`"google.golang.org/protobuf/types/known/anypb"`,
		`"google.golang.org/protobuf/types/known/durationpb"`,
		`"google.golang.org/protobuf/types/known/emptypb"`,
		`"google.golang.org/protobuf/types/known/fieldmaskpb"`,
		`"google.golang.org/protobuf/types/known/structpb"`,
		`"google.golang.org/protobuf/types/known/timestamppb"`,
		`"google.golang.org/protobuf/types/known/wrapperspb"`,
	} {
		if !strings.Contains(string(allOut.GoCode), wantImp) {
			t.Fatalf("expected %s when WKT appears in RPC signature:\n%s", wantImp, allOut.GoCode)
		}
	}

	// Compile and test in an isolated offline module using local replace stubs for commonv1 & WKT types!
	coreDir, err := filepath.Abs(filepath.Join("..", "..", "core"))
	if err != nil {
		t.Fatal(err)
	}
	modDir := t.TempDir()
	writeModFile := func(rel, content string) {
		t.Helper()
		p := filepath.Join(modDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	writeModFile("stubs/common/go.mod", "module example.com/common\n\ngo 1.27\n")
	writeModFile("stubs/common/v1/pagination.pb.go", `package commonv1
type SortDir int32
var SortDir_value = map[string]int32{"SORT_DIR_UNSPECIFIED": 0, "SORT_DIR_ASC": 1, "SORT_DIR_DESC": 2}
type Pagination struct {
	Limit int32
	Dir   SortDir
}
`)
	writeModFile("stubs/proto/go.mod", "module google.golang.org/protobuf\n\ngo 1.27\n")
	writeModFile("stubs/proto/types/known/emptypb/empty.go", "package emptypb\ntype Empty struct{}\n")
	writeModFile("stubs/proto/types/known/timestamppb/ts.go", "package timestamppb\ntype Timestamp struct{ Seconds int64 }\n")
	writeModFile("stubs/proto/types/known/durationpb/dur.go", "package durationpb\ntype Duration struct{ Seconds int64 }\n")
	writeModFile("stubs/proto/types/known/fieldmaskpb/fm.go", "package fieldmaskpb\ntype FieldMask struct{ Paths []string }\n")
	writeModFile("stubs/proto/types/known/anypb/any.go", "package anypb\ntype Any struct{ TypeUrl string }\n")
	writeModFile("stubs/proto/types/known/structpb/struct.go", `package structpb
type NullValue int32
type Struct struct{}
type Value struct{}
type ListValue struct{}
`)
	writeModFile("stubs/proto/types/known/wrapperspb/wrappers.go", `package wrapperspb
type StringValue struct{ Value string }
type BoolValue struct{ Value bool }
type Int32Value struct{ Value int32 }
type Int64Value struct{ Value int64 }
type UInt32Value struct{ Value uint32 }
type UInt64Value struct{ Value uint64 }
type FloatValue struct{ Value float32 }
type DoubleValue struct{ Value float64 }
type BytesValue struct{ Value []byte }
`)

	writeModFile("go.mod", `module example.com/order

go 1.27

require (
	example.com/common v0.0.0
	github.com/argos-io/argos/core v0.0.0
	google.golang.org/protobuf v0.0.0
)

replace (
	example.com/common => ./stubs/common
	github.com/argos-io/argos/core => `+coreDir+`
	google.golang.org/protobuf => ./stubs/proto
)
`)
	writeModFile("pb_stub.go", `package orderv1

import (
	commonv1 "example.com/common/v1"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type Money struct {
	Currency string
	Cents    int64
}

type WKTShowcaseReq struct {
	Total        *Money
	Page         *commonv1.Pagination
	SortOverride commonv1.SortDir
	Marker       *emptypb.Empty
	ScheduledAt  *timestamppb.Timestamp
	Timeout      *durationpb.Duration
	UpdateMask   *fieldmaskpb.FieldMask
	Metadata     *structpb.Struct
	DynamicVal   *structpb.Value
	TagsList     *structpb.ListValue
	NullMarker   structpb.NullValue
	Extension    *anypb.Any
	Note         *wrapperspb.StringValue
	DryRun       *wrapperspb.BoolValue
	Retries      *wrapperspb.Int32Value
	SeqNo        *wrapperspb.Int64Value
	Shard        *wrapperspb.UInt32Value
	Checksum     *wrapperspb.UInt64Value
	Ratio        *wrapperspb.FloatValue
	Score        *wrapperspb.DoubleValue
	Signature    *wrapperspb.BytesValue
}
`)
	writeModFile(out.GoFilename, code)
	writeModFile("ext_wkt_test.go", `package orderv1

import (
	"testing"

	commonv1 "example.com/common/v1"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestExternalWKTCompilesAndValidates(t *testing.T) {
	req := &WKTShowcaseReq{
		Total:       &Money{Currency: "EUR", Cents: 100},
		Page:        &commonv1.Pagination{Limit: 10},
		ScheduledAt: &timestamppb.Timestamp{Seconds: 1},
		Metadata:    &structpb.Struct{},
		DynamicVal:  &structpb.Value{},
		TagsList:    &structpb.ListValue{},
	}
	if err := req.BindParam(contract.ParamQuery, "sort_override", []string{"SORT_DIR_DESC"}); err != nil || req.SortOverride != 2 {
		t.Fatalf("cross-package enum BindParam failed: got %v err=%v", req.SortOverride, err)
	}
	if err := req.Validate(); err != nil {
		t.Fatalf("valid ExternalTypes WKTShowcaseReq failed Validate: %v", err)
	}
	req.ScheduledAt = nil
	if errors.CodeOf(req.Validate()) != errors.CodeInvalidArgument {
		t.Fatal("expected nil required Timestamp pointer to fail Validate()")
	}
}
`)

	cmd := exec.Command("go", "test", "./...")
	cmd.Dir = modDir
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=-mod=mod")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("ExternalTypes=true WKT + multi-file code failed to compile/test: %v\n%s\n%s", err, b, code)
	}
}

