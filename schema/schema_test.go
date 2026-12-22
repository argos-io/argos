package schema_test

import (
	"encoding/json"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/schema"
	"github.com/argos-io/argos/schema/codegen"
	jsonschemadsl "github.com/argos-io/argos/schema/dsl/jsonschema"
	protoparser "github.com/argos-io/argos/schema/dsl/proto"
	"github.com/argos-io/argos/schema/ir"
	"github.com/argos-io/argos/schema/validate"
)

const sampleOrderProto = `
syntax = "proto3";
package acme.order.v1;
option go_package = "example.com/orders;orderv1";

enum OrderStatus {
  ORDER_STATUS_UNSPECIFIED = 0;
  ORDER_STATUS_CREATED = 1;
}

message CreateOrderReq {
  string org_id = 1 [(argos.validate) = { required: true, min_len: 2 }];
  string currency = 2 [(argos.validate) = { required: true, pattern: "^[A-Z]{3}$" }];
  int32 quantity = 3 [(argos.validate) = { required: true, min: 1, max: 100 }];
  string card_token = 4 [(argos.sensitive) = true, (argos.description) = "Payment card token"];
  bool dry_run = 5 [(argos.http_source) = "query"];
}

message GetOrderReq {
  string org_id = 1;
  string order_id = 2;
}

message OrderResp {
  string order_id = 1;
  OrderStatus status = 2;
}

message OrderEvent {
  string order_id = 1;
  string state = 2;
}

// Order management service
service OrderService {
  // Create a new order
  rpc CreateOrder(CreateOrderReq) returns (OrderResp) {
    option (argos.http) = { post: "/v1/orgs/{org_id}/orders" };
    option (argos.side_effect) = "mutating";
    option (argos.idempotent) = true;
  }

  // Fetch an order by ID
  rpc GetOrder(GetOrderReq) returns (OrderResp) {
    option (argos.http) = { get: "/v1/orgs/{org_id}/orders/{order_id}" };
    option (argos.side_effect) = "read_only";
    option (argos.idempotent) = true;
  }

  // Stream live order updates (excluded from MCP tools by default)
  rpc WatchOrders(GetOrderReq) returns (stream OrderEvent) {
    option (argos.http) = { post: "/v1/orders/watch" };
  }

  // Async MQ event (OneWay)
  rpc PublishOrderCreated(OrderEvent) returns (OrderResp) {
    option (argos.one_way) = true;
    option (argos.mq_topic) = "orders.created";
  }
}
`

func TestProtoParseValidateCodegenAndCompile(t *testing.T) {
	t.Parallel()

	s, err := protoparser.Parse(sampleOrderProto)
	if err != nil {
		t.Fatalf("Proto parse failed: %v", err)
	}
	if s.Package != "acme.order.v1" || len(s.Services) != 1 || len(s.Services[0].Methods) != 4 {
		t.Fatalf("unexpected parsed schema: %+v", s)
	}

	diags := validate.Schema(s)
	if validate.HasErrors(diags) {
		t.Fatalf("unexpected validation diagnostics: %+v", diags)
	}

	out, err := codegen.Generate(s, codegen.Options{
		PackageName: "orderv1",
		BaseName:    "order",
		DocVersion:  "1.2.3",
	})
	if err != nil {
		t.Fatalf("codegen.Generate failed: %v", err)
	}

	// Verify zero reflection in generated Go source.
	if strings.Contains(string(out.GoCode), `"reflect"`) {
		t.Fatalf("generated Go code must not import reflect")
	}

	// Verify generated Go syntax parses cleanly.
	fset := token.NewFileSet()
	if _, err := parser.ParseFile(fset, out.GoFilename, out.GoCode, parser.AllErrors); err != nil {
		t.Fatalf("generated Go failed parser.ParseFile: %v\n%s", err, string(out.GoCode))
	}

	// Verify MCP ToolsManifest exposes ONLY the two Unary methods (not stream or one_way).
	var manifest ir.ToolsManifest
	if err := json.Unmarshal(out.ToolsManifest, &manifest); err != nil {
		t.Fatalf("invalid ToolsManifest JSON: %v", err)
	}
	if len(manifest.Tools) != 2 {
		t.Fatalf("expected 2 exposed Unary MCP tools, got %d: %+v", len(manifest.Tools), manifest.Tools)
	}
	if !manifest.Tools[1].Annotations["readOnlyHint"] && !manifest.Tools[0].Annotations["readOnlyHint"] {
		t.Fatalf("expected GetOrder readOnlyHint=true, got %+v", manifest.Tools)
	}

	// Verify Sensitive field captured on IR Document.
	doc := s.ToContractDocument("1.2.3")
	if len(doc.Services[0].Operations[0].SensitiveFields) != 1 || doc.Services[0].Operations[0].SensitiveFields[0] != "card_token" {
		t.Fatalf("expected card_token in SensitiveFields, got %+v", doc.Services[0].Operations[0].SensitiveFields)
	}

	// Compile and run generated Go code in a temp module against local core!
	repoRoot, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	tmpDir := t.TempDir()
	goMod := "module example.com/gentest\n\ngo 1.27\n\nrequire github.com/argos-io/argos/core v0.0.0\n\nreplace github.com/argos-io/argos/core => " + filepath.Join(repoRoot, "core") + "\n"
	if err := os.WriteFile(filepath.Join(tmpDir, "go.mod"), []byte(goMod), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tmpDir, out.GoFilename), out.GoCode, 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tmpDir, out.ManifestFilename), out.ToolsManifest, 0644); err != nil {
		t.Fatal(err)
	}

	testFile := `package orderv1
import (
	"testing"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
)
func TestGenerated(t *testing.T) {
	req := &CreateOrderReq{}
	if err := req.BindParam(contract.ParamPath, "org_id", []string{"acme"}); err != nil { t.Fatal(err) }
	if err := req.BindParam(contract.ParamQuery, "dry_run", []string{"true"}); err != nil { t.Fatal(err) }
	req.Currency = "bad"
	req.Quantity = 2
	if err := req.Validate(); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected regex validation failure, got %v", err)
	}
	req.Currency = "USD"
	if err := req.Validate(); err != nil {
		t.Fatalf("expected valid req, got %v", err)
	}
	if !req.DryRun || req.OrgID != "acme" {
		t.Fatalf("BindParam mismatch: %+v", req)
	}
}
`
	if err := os.WriteFile(filepath.Join(tmpDir, "generated_test.go"), []byte(testFile), 0644); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command("go", "test", "-v", "./...")
	cmd.Dir = tmpDir
	cmd.Env = append(os.Environ(), "GOWORK=off")
	outCmd, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("generated code failed to compile/test: %v\n%s", err, string(outCmd))
	}

	if err := codegen.CheckUpToDate(tmpDir, out); err != nil {
		t.Fatalf("CheckUpToDate failed on fresh output: %v", err)
	}
}

func TestValidateDiagnosticsAndJSONSchemaDSL(t *testing.T) {
	t.Parallel()

	badJSON := `{
		"package": "bad.v1",
		"messages": [{"name": "Req", "fields": [{"name": "a", "type": "string", "validate": {"pattern": "[unclosed"}}]}],
		"services": [{"name": "Svc", "methods": [
			{"name": "Get", "input_type": "Req", "output_type": "Missing", "http": {"method": "GET", "path": "/v1/{missing_field}"}, "idempotent": false}
		]}]
	}`
	s, err := jsonschemadsl.Parse([]byte(badJSON))
	if err != nil {
		t.Fatalf("jsonschemadsl.Parse failed: %v", err)
	}
	diags := validate.Schema(s)
	if !validate.HasErrors(diags) || len(diags) < 4 {
		t.Fatalf("expected >=4 diagnostics (regex, missing output, GET idempotent, missing path param), got %+v", diags)
	}
	_ = contract.PatternUnary
}

func TestExternalTypesCodegen(t *testing.T) {
	t.Parallel()

	s, err := protoparser.Parse(sampleOrderProto)
	if err != nil {
		t.Fatalf("protoparser.Parse failed: %v", err)
	}
	out, err := codegen.Generate(s, codegen.Options{
		PackageName:   "orderv1",
		BaseName:      "order",
		DocVersion:    "1.2.3",
		ExternalTypes: true,
	})
	if err != nil {
		t.Fatalf("Generate(ExternalTypes: true) failed: %v", err)
	}

	codeStr := string(out.GoCode)
	if strings.Contains(codeStr, "type CreateOrderReq struct") || strings.Contains(codeStr, "type OrderStatus string") {
		t.Fatalf("ExternalTypes output must omit Go struct/enum type declarations, got:\n%s", codeStr)
	}
	for _, want := range []string{
		"func (m *CreateOrderReq) Validate() error",
		"func (m *CreateOrderReq) BindParam(",
		"OrderStatus_value[values[0]]",
		"type OrderServiceServer interface",
		"type OrderServiceClient struct",
		"func NewOrderServiceClient(",
		"func ContractDocument() *contract.Document",
	} {
		if !strings.Contains(codeStr, want) {
			t.Fatalf("expected %q in ExternalTypes generated code", want)
		}
	}

	repoRoot, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	tmpDir := t.TempDir()
	goMod := "module example.com/extgentest\n\ngo 1.27\n\nrequire github.com/argos-io/argos/core v0.0.0\n\nreplace github.com/argos-io/argos/core => " + filepath.Join(repoRoot, "core") + "\n"
	if err := os.WriteFile(filepath.Join(tmpDir, "go.mod"), []byte(goMod), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tmpDir, out.GoFilename), out.GoCode, 0644); err != nil {
		t.Fatal(err)
	}

	pbStub := `package orderv1

type OrderStatus int32

const (
	OrderStatus_ORDER_STATUS_UNSPECIFIED OrderStatus = 0
	OrderStatus_ORDER_STATUS_CREATED     OrderStatus = 1
)

var OrderStatus_value = map[string]int32{
	"ORDER_STATUS_UNSPECIFIED": 0,
	"ORDER_STATUS_CREATED":     1,
}

type CreateOrderReq struct {
	OrgId     string
	Currency  string
	Quantity  int32
	CardToken string
	DryRun    bool
}

type GetOrderReq struct {
	OrgId   string
	OrderId string
}

type OrderResp struct {
	OrderId string
	Status  OrderStatus
}

type OrderEvent struct {
	OrderId string
	State   string
}
`
	if err := os.WriteFile(filepath.Join(tmpDir, "order_pb_stub.go"), []byte(pbStub), 0644); err != nil {
		t.Fatal(err)
	}

	testSrc := `package orderv1
import (
	"testing"
	"github.com/argos-io/argos/core/contract"
)
func TestExternalTypesRuntime(t *testing.T) {
	req := &CreateOrderReq{OrgId: "acme", Currency: "USD", Quantity: 3}
	if err := req.Validate(); err != nil {
		t.Fatalf("Validate failed: %v", err)
	}
	resp := &OrderResp{}
	if err := resp.BindParam(contract.ParamQuery, "status", []string{"ORDER_STATUS_CREATED"}); err != nil || resp.Status != 1 {
		t.Fatalf("enum name BindParam failed: status=%v err=%v", resp.Status, err)
	}
	if err := resp.BindParam(contract.ParamQuery, "status", []string{"0"}); err != nil || resp.Status != 0 {
		t.Fatalf("enum numeric BindParam failed: status=%v err=%v", resp.Status, err)
	}
}
`
	if err := os.WriteFile(filepath.Join(tmpDir, "ext_test.go"), []byte(testSrc), 0644); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command("go", "test", "-v", "./...")
	cmd.Dir = tmpDir
	cmd.Env = append(os.Environ(), "GOWORK=off")
	outCmd, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("ExternalTypes generated code failed to compile/test: %v\n%s", err, string(outCmd))
	}
}

func TestSchemaLoadFileEntryPoints(t *testing.T) {
	t.Parallel()

	tmp := t.TempDir()
	incDir := filepath.Join(tmp, "includes")
	svcDir := filepath.Join(tmp, "svc")
	if err := os.MkdirAll(filepath.Join(incDir, "shared", "v1"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(svcDir, 0o755); err != nil {
		t.Fatal(err)
	}

	sharedProto := filepath.Join(incDir, "shared", "v1", "id.proto")
	if err := os.WriteFile(sharedProto, []byte(`
syntax = "proto3";
package shared.v1;
message ResourceID { string id = 1; }
`), 0o644); err != nil {
		t.Fatal(err)
	}

	entryProto := filepath.Join(svcDir, "svc.proto")
	if err := os.WriteFile(entryProto, []byte(`
syntax = "proto3";
package acme.svc.v1;
import "shared/v1/id.proto";
import "google/protobuf/empty.proto";
service Svc {
  rpc Delete(shared.v1.ResourceID) returns (google.protobuf.Empty);
}
`), 0o644); err != nil {
		t.Fatal(err)
	}

	s1, err := schema.LoadFileWithOptions(entryProto, incDir)
	if err != nil {
		t.Fatalf("LoadFileWithOptions failed: %v", err)
	}
	if s1.FindMessage("shared.v1.ResourceID") == nil || len(s1.Services) != 1 {
		t.Fatalf("unexpected resolved schema from LoadFileWithOptions: %+v", s1)
	}

	s2, err := schema.ParseProtoFile(entryProto, []string{incDir})
	if err != nil {
		t.Fatalf("ParseProtoFile failed: %v", err)
	}
	if diags := validate.Schema(s2); validate.HasErrors(diags) {
		t.Fatalf("unexpected validation errors: %+v", diags)
	}

	jsonFile := filepath.Join(svcDir, "contract.json")
	if err := os.WriteFile(jsonFile, []byte(`{"type":"object","title":"Item","properties":{"name":{"type":"string"}}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	s3, err := schema.LoadFile(jsonFile)
	if err != nil || s3.FindMessage("Item") == nil {
		t.Fatalf("LoadFile(.json) failed: s=%+v err=%v", s3, err)
	}

	if _, err := schema.LoadFile(""); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected CodeInvalidArgument for empty path, got %v", err)
	}
	if _, err := schema.LoadFile(filepath.Join(tmp, "missing.json")); errors.CodeOf(err) != errors.CodeNotFound {
		t.Fatalf("expected CodeNotFound for missing json file, got %v", err)
	}
}

func TestLoadFileRejectsOversizedFiles(t *testing.T) {
	t.Parallel()

	tmp := t.TempDir()
	for _, name := range []string{"big.json", "big.proto"} {
		p := filepath.Join(tmp, name)
		f, err := os.Create(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Truncate(schema.MaxSchemaFileBytes + 1); err != nil {
			f.Close()
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := schema.LoadFile(p); errors.CodeOf(err) != errors.CodeResourceExhausted {
			t.Fatalf("%s: expected CodeResourceExhausted, got %v", name, err)
		}
	}
}

