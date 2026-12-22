package codegen_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/argos-io/argos/schema/codegen"
	jsonschemadsl "github.com/argos-io/argos/schema/dsl/jsonschema"
	protoparser "github.com/argos-io/argos/schema/dsl/proto"
	"github.com/argos-io/argos/schema/ir"
)

func uint64Ptr(v uint64) *uint64 { return &v }

func TestS01StructTagEscapingAndExternalIdentSanitization(t *testing.T) {
	t.Parallel()

	s := &ir.Schema{
		Package: "acme.sec.v1",
		Messages: []*ir.MessageType{
			{
				Name: "Crafted; func Evil() {} //",
				Fields: []*ir.Field{
					{Name: "a`b\" db:\"evil", JSONName: "a`b\" db:\"evil", Number: 1, Type: "string"},
					{Name: "plain_id", JSONName: "plain\"id", Number: 2, Type: "string", Validate: &ir.ValidateRule{Required: true}},
					{Name: "opt_field", Number: 3, Type: "string"},
				},
			},
		},
		Services: []*ir.ServiceDef{
			{
				Name: "Svc{} func Inject() {}",
				Methods: []*ir.MethodDef{
					{Name: "Call(); //", InputType: "Crafted; func Evil() {} //", OutputType: "Crafted; func Evil() {} //"},
				},
			},
		},
	}

	for _, ext := range []bool{false, true} {
		out, err := codegen.Generate(s, codegen.Options{PackageName: "secv1", BaseName: "sec", ExternalTypes: ext})
		if err != nil {
			t.Fatalf("Generate(ext=%v): %v", ext, err)
		}
		checkImportsExact(t, out.GoCode)
		f, err := parser.ParseFile(token.NewFileSet(), out.GoFilename, out.GoCode, parser.AllErrors)
		if err != nil {
			t.Fatalf("parse failed (ext=%v): %v\n%s", ext, err, out.GoCode)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			if fd, ok := n.(*ast.FuncDecl); ok && (fd.Name.Name == "Evil" || fd.Name.Name == "Inject") {
				t.Fatalf("code injection succeeded (ext=%v): found func %s", ext, fd.Name.Name)
			}
			return true
		})
		if !ext {
			code := string(out.GoCode)
			if !strings.Contains(code, `json:\"a`) || !strings.Contains(code, `json:"plain\"id"`) {
				t.Fatalf("expected properly escaped JSON tags, got:\n%s", code)
			}
			if strings.Contains(code, `json:"plain\"id,omitempty"`) {
				t.Fatalf("required field must omit ,omitempty:\n%s", code)
			}
			if !strings.Contains(code, `json:"opt_field,omitempty"`) {
				t.Fatalf("non-required field must keep ,omitempty:\n%s", code)
			}
		}
	}
}

func TestS02S08S09S10OptionalNullableRequiredOneofArraysUint64IntegerAndStreamClip(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("compiles generated code with the go tool")
	}

	uMin := uint64(math.MaxInt64) + 100 // 9223372036854775907 (loses precision in float64!)
	uMax := uint64(math.MaxUint64) - 5   // 18446744073709551610
	s := &ir.Schema{
		Package: "acme.wave5.v1",
		Messages: []*ir.MessageType{
			{
				Name:   "WaveReq",
				Oneofs: []string{"auth"},
				Fields: []*ir.Field{
					{Name: "req_num", Number: 1, Type: "int32", Validate: &ir.ValidateRule{Required: true}},
					{Name: "req_bool", Number: 2, Type: "bool", Validate: &ir.ValidateRule{Required: true}},
					{Name: "req_int_alias", Number: 3, Type: "integer", Validate: &ir.ValidateRule{Required: true}},
					{Name: "opt_num", Number: 4, Type: "int32", Optional: true, Validate: &ir.ValidateRule{Required: true}},
					{Name: "null_str", Number: 5, Type: "string", Nullable: true, Validate: &ir.ValidateRule{Required: true, MinLen: intPtr(2)}},
					{Name: "opt_bytes", Number: 6, Type: "bytes", Optional: true},
					{Name: "plain_num", Number: 7, Type: "int32"},
					{Name: "tags", Number: 8, Type: "string", Repeated: true, Validate: &ir.ValidateRule{
						MinItems: intPtr(1),
						MaxItems: intPtr(3),
						Items:    &ir.ValidateRule{MinLen: intPtr(2), Pattern: "^[a-z]+$"},
					}},
					{Name: "big_id", Number: 9, Type: "uint64", Validate: &ir.ValidateRule{
						Min: floatPtr(float64(uMin)), Max: floatPtr(float64(uMax)),
						MinUint: uint64Ptr(uMin), MaxUint: uint64Ptr(uMax),
					}},
					{Name: "api_key", Number: 10, Type: "string", Oneof: "auth"},
					{Name: "bearer", Number: 11, Type: "string", Oneof: "auth"},
					{Name: "raw_req", Number: 12, Type: "bytes", Validate: &ir.ValidateRule{Required: true}},
				},
			},
			{Name: "WaveResp", Fields: []*ir.Field{{Name: "ok", Number: 1, Type: "bool"}}},
		},
		Services: []*ir.ServiceDef{
			{
				Name:     "WaveService",
				FullName: "acme.wave5.v1.WaveService",
				Methods: []*ir.MethodDef{
					{Name: "Unary", InputType: "WaveReq", OutputType: "WaveResp"},
					{Name: "Stream", InputType: "WaveReq", OutputType: "WaveResp", ServerStreaming: true},
					{Name: "Emit", InputType: "WaveReq", OutputType: "WaveResp", OneWay: true},
				},
			},
		},
	}

	out, err := codegen.Generate(s, codegen.Options{PackageName: "wave5v1", BaseName: "wave5"})
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	checkImportsExact(t, out.GoCode)
	code := string(out.GoCode)
	for _, want := range []string{
		"ReqNum int32 `json:\"req_num\"`",
		"ReqBool bool `json:\"req_bool\"`",
		"ReqIntAlias int64 `json:\"req_int_alias\"`",
		"OptNum *int32 `json:\"opt_num\"`",
		"NullStr *string `json:\"null_str\"`",
		"OptBytes []byte `json:\"opt_bytes,omitempty\"`",
		"PlainNum int32 `json:\"plain_num,omitempty\"`",
		"slices.Clip(opts)",
		"Wave5ContractDocument()",
		"sync.OnceValue",
		"wave5ValidatingStream",
	} {
		normalized := strings.Join(strings.Fields(code), " ")
		wantNorm := strings.Join(strings.Fields(want), " ")
		if !strings.Contains(normalized, wantNorm) {
			t.Fatalf("expected %q in generated code:\n%s", want, code)
		}
	}

	coreDir, err := filepath.Abs(filepath.Join("..", "..", "core"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	goMod := "module example.com/wave5\n\ngo 1.27\n\nrequire github.com/argos-io/argos/core v0.0.0\n\nreplace github.com/argos-io/argos/core => " + coreDir + "\n"
	testSrc := `package wave5v1

import (
	"context"
	"math"
	"testing"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
)

type fakeStream struct {
	env *message.Envelope
}

func (f *fakeStream) Context() context.Context   { return context.Background() }
func (f *fakeStream) Meta() message.Metadata     { return nil }
func (f *fakeStream) Session() message.SessionView { return nil }
func (f *fakeStream) Send(*message.Envelope) error { return nil }
func (f *fakeStream) CloseSend() error           { return nil }
func (f *fakeStream) Recv() (*message.Envelope, error) { return f.env, nil }

func TestWave5Runtime(t *testing.T) {
	// sync.OnceValue returns the exact cached *contract.Document pointer.
	d1 := Wave5ContractDocument()
	d2 := ContractDocument()
	if d1 != d2 {
		t.Fatal("expected ContractDocument() and Wave5ContractDocument() to return cached pointer")
	}

	zero := int32(0)
	str := "ab"
	req := &WaveReq{
		ReqNum:      0,     // value-typed numeric 0 MUST pass Required!
		ReqBool:     false, // value-typed bool false MUST pass Required!
		ReqIntAlias: math.MaxInt64,
		OptNum:      &zero, // non-nil pointer to 0 MUST pass Required!
		NullStr:     &str,
		Tags:        []string{"alpha"},
		BigID:       uint64(math.MaxInt64) + 100,
		APIKey:      "k1",
		RawReq:      []byte{1},
	}
	if err := req.Validate(); err != nil {
		t.Fatalf("expected valid req (with zero numeric/bool value fields) to pass: %v", err)
	}

	// Required pointer nil fails.
	req.OptNum = nil
	if errors.CodeOf(req.Validate()) != errors.CodeInvalidArgument {
		t.Fatal("nil required *int32 must fail")
	}
	req.OptNum = &zero

	// Required bytes empty fails.
	req.RawReq = nil
	if errors.CodeOf(req.Validate()) != errors.CodeInvalidArgument {
		t.Fatal("empty required []byte must fail")
	}
	req.RawReq = []byte{1}

	// Oneof mutual exclusion.
	req.Bearer = "tok"
	if errors.CodeOf(req.Validate()) != errors.CodeInvalidArgument {
		t.Fatal("setting two oneof fields must fail")
	}
	req.Bearer = ""

	// Array minItems / maxItems / items validation.
	req.Tags = nil
	if errors.CodeOf(req.Validate()) != errors.CodeInvalidArgument {
		t.Fatal("empty tags violating minItems=1 must fail")
	}
	req.Tags = []string{"a", "b", "c", "d"}
	if errors.CodeOf(req.Validate()) != errors.CodeInvalidArgument {
		t.Fatal("4 tags violating maxItems=3 must fail")
	}
	req.Tags = []string{"BAD"}
	if errors.CodeOf(req.Validate()) != errors.CodeInvalidArgument {
		t.Fatal("tag violating items pattern must fail")
	}
	req.Tags = []string{"ok"}

	// Exact uint64 bounds (> math.MaxInt64, no float64 rounding).
	req.BigID = uint64(math.MaxInt64) + 99
	if errors.CodeOf(req.Validate()) != errors.CodeInvalidArgument {
		t.Fatal("BigID < exact uint64 min must fail")
	}
	req.BigID = uint64(math.MaxUint64) - 4
	if errors.CodeOf(req.Validate()) != errors.CodeInvalidArgument {
		t.Fatal("BigID > exact uint64 max must fail")
	}
	req.BigID = uint64(math.MaxUint64) - 5
	if err := req.Validate(); err != nil {
		t.Fatalf("BigID == exact uint64 max must pass: %v", err)
	}

	// Validating stream wrapper rejects invalid decoded envelopes on Recv().
	var s pipeline.Stream = wave5ValidatingStream{Stream: &fakeStream{env: &message.Envelope{Body: &WaveReq{}}}}
	if _, err := s.Recv(); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected validating stream to reject invalid decoded message, got %v", err)
	}
	var validStream pipeline.Stream = wave5ValidatingStream{Stream: &fakeStream{env: &message.Envelope{Body: req}}}
	if _, err := validStream.Recv(); err != nil {
		t.Fatalf("expected validating stream to accept valid message, got %v", err)
	}

	// Ensure client CallOption slice is clipped (compile-time sanity reference).
	_ = []client.CallOption{}
}
`
	for name, content := range map[string]string{
		"go.mod":       goMod,
		out.GoFilename: code,
		"wave5_test.go": testSrc,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command("go", "test", "./...")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=-mod=mod")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("wave5 generated code failed to compile/test: %v\n%s\n%s", err, b, code)
	}
}

func TestS02S06ExternalTypesOneofWrappersAndNestedScopeNames(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("compiles generated code with the go tool")
	}

	src := `syntax = "proto3";
package acme.ext.v1;

message parent_msg {
  message child_msg {
    string code = 1 [(argos.validate) = { min_len: 3 }];
  }
  oneof choice {
    string label = 1 [(argos.validate) = { min_len: 2 }];
    child_msg nested = 2;
  }
  optional int32 count = 3 [(argos.validate) = { min: 1 }];
}
`
	s, err := protoparser.Parse(src)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	out, err := codegen.Generate(s, codegen.Options{PackageName: "extv1", BaseName: "ext", ExternalTypes: true})
	if err != nil {
		t.Fatalf("Generate failed: %v", err)
	}
	checkImportsExact(t, out.GoCode)
	code := string(out.GoCode)
	for _, want := range []string{
		"func (m *ParentMsg_ChildMsg) Validate() error",
		"m.Choice.(*ParentMsg_Label)",
		"m.Choice.(*ParentMsg_Nested)",
		"m.Choice = &ParentMsg_Label{Label: values[0]}",
	} {
		if !strings.Contains(strings.Join(strings.Fields(code), " "), strings.Join(strings.Fields(want), " ")) {
			t.Fatalf("expected %q in ExternalTypes code:\n%s", want, code)
		}
	}

	coreDir, err := filepath.Abs(filepath.Join("..", "..", "core"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	goMod := "module example.com/extoneof\n\ngo 1.27\n\nrequire github.com/argos-io/argos/core v0.0.0\n\nreplace github.com/argos-io/argos/core => " + coreDir + "\n"
	pbStub := `package extv1

type isParentMsg_Choice interface{ isParentMsg_Choice() }

type ParentMsg_Label struct{ Label string }
func (*ParentMsg_Label) isParentMsg_Choice() {}

type ParentMsg_Nested struct{ Nested *ParentMsg_ChildMsg }
func (*ParentMsg_Nested) isParentMsg_Choice() {}

type ParentMsg_ChildMsg struct{ Code string }

type ParentMsg struct {
	Choice isParentMsg_Choice
	Count  *int32
}
`
	testSrc := `package extv1

import (
	"testing"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
)

func TestExternalOneofAndOptional(t *testing.T) {
	m := &ParentMsg{}
	if err := m.BindParam(contract.ParamQuery, "label", []string{"x"}); err != nil {
		t.Fatal(err)
	}
	if errors.CodeOf(m.Validate()) != errors.CodeInvalidArgument {
		t.Fatal("short oneof label must fail Validate()")
	}
	if err := m.BindParam(contract.ParamQuery, "label", []string{"ok"}); err != nil {
		t.Fatal(err)
	}
	if err := m.BindParam(contract.ParamQuery, "count", []string{"0"}); err != nil {
		t.Fatal(err)
	}
	if errors.CodeOf(m.Validate()) != errors.CodeInvalidArgument {
		t.Fatal("optional count=0 violating min=1 must fail Validate()")
	}
	if err := m.BindParam(contract.ParamQuery, "count", []string{"5"}); err != nil {
		t.Fatal(err)
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("expected valid external oneof message, got %v", err)
	}
}
`
	for name, content := range map[string]string{
		"go.mod":       goMod,
		"stub.pb.go":   pbStub,
		out.GoFilename: code,
		"ext_test.go":  testSrc,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command("go", "test", "./...")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=-mod=mod")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("external oneof code failed to compile/test: %v\n%s\n%s", err, b, code)
	}
}

func TestS05MultiFileAutoDedupeCompilesTogether(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("compiles generated code with the go tool")
	}

	sA, err := protoparser.Parse(`
syntax = "proto3";
package acme.multi.v1;
import "google/protobuf/empty.proto";
message Alpha { string id = 1; }
service AlphaService {
  rpc Ping(google.protobuf.Empty) returns (Alpha);
}
`)
	if err != nil {
		t.Fatal(err)
	}
	sB, err := protoparser.Parse(`
syntax = "proto3";
package acme.multi.v1;
import "google/protobuf/empty.proto";
message Beta { string name = 1; }
service BetaService {
  rpc Health(google.protobuf.Empty) returns (Beta);
}
`)
	if err != nil {
		t.Fatal(err)
	}

	coreDir, err := filepath.Abs(filepath.Join("..", "..", "core"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	outA, err := codegen.Generate(sA, codegen.Options{PackageName: "multiv1", BaseName: "alpha", OutDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, outA.GoFilename), outA.GoCode, 0o644); err != nil {
		t.Fatal(err)
	}
	outB, err := codegen.Generate(sB, codegen.Options{PackageName: "multiv1", BaseName: "beta", OutDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, outB.GoFilename), outB.GoCode, 0o644); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(outA.GoCode), "func AlphaContractDocument()") || !strings.Contains(string(outA.GoCode), "func ContractDocument()") {
		t.Fatalf("alpha should emit both AlphaContractDocument and ContractDocument")
	}
	if !strings.Contains(string(outB.GoCode), "func BetaContractDocument()") || strings.Contains(string(outB.GoCode), "func ContractDocument()") || strings.Contains(string(outB.GoCode), "type Empty struct{}") {
		t.Fatalf("beta should emit BetaContractDocument and auto-dedupe ContractDocument and Empty:\n%s", outB.GoCode)
	}
	goMod := "module example.com/multifile\n\ngo 1.27\n\nrequire github.com/argos-io/argos/core v0.0.0\n\nreplace github.com/argos-io/argos/core => " + coreDir + "\n"
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte(goMod), 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("go", "build", "./...")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=-mod=mod")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("multi-file package failed to build: %v\n%s", err, b)
	}
}

func TestS08JSONSchemaNullableAllOfArraysCodegen(t *testing.T) {
	t.Parallel()
	raw := `{
		"title": "Merged",
		"allOf": [
			{"type": "object", "required": ["id"], "properties": {"id": {"type": "integer"}}},
			{"type": "object", "properties": {"note": {"type": ["string", "null"]}, "tags": {"type": "array", "minItems": 1, "maxItems": 2, "items": {"type": "string", "minLength": 2}}}}
		]
	}`
	s, err := jsonschemadsl.Parse([]byte(raw))
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	out, err := codegen.Generate(s, codegen.Options{PackageName: "mergedv1", BaseName: "merged"})
	if err != nil {
		t.Fatalf("Generate failed: %v", err)
	}
	checkImportsExact(t, out.GoCode)
	code := strings.Join(strings.Fields(string(out.GoCode)), " ")
	for _, want := range []string{
		"ID int64 `json:\"id\"`",
		"Note *string `json:\"note,omitempty\"`",
		"len(m.Tags) < 1",
		"len(m.Tags) > 2",
		"utf8.RuneCountInString(_item) < 2",
	} {
		if !strings.Contains(code, want) {
			t.Fatalf("expected %q in generated code:\n%s", want, out.GoCode)
		}
	}
}
