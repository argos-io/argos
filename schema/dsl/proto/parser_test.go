package protoparser_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	protoparser "github.com/argos-io/argos/schema/dsl/proto"
)

func TestProtoParserInlineCommentsBOMRunesAndEscapes(t *testing.T) {
	t.Parallel()

	src := "\uFEFF" + `syntax = "proto" "3"; // inline syntax comment
package acme.v1;
;

// Leading doc for User
message User { // inline brace comment
  string id = 1; // trailing comment on id MUST NOT attach to name
  string name = 2 [(argos.example) = "hello\r\n" "世界"];
  // Leading doc for bio
  string bio = 3 [(argos.http_source) = "cookie", (argos.validate).enum = ["STAFF", "GUEST"]];
  ;
}
`
	s, err := protoparser.Parse(src)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if s.Syntax != "proto3" {
		t.Fatalf("expected concatenated syntax proto3, got %q", s.Syntax)
	}
	if len(s.Messages) != 1 {
		t.Fatalf("expected 1 message, got %d", len(s.Messages))
	}
	u := s.Messages[0]
	if u.Description != "Leading doc for User" {
		t.Fatalf("unexpected message description %q", u.Description)
	}
	if u.Fields[0].Description != "" {
		t.Fatalf("inline brace comment leaked into field 0: %q", u.Fields[0].Description)
	}
	if u.Fields[1].Description != "" {
		t.Fatalf("trailing inline comment on field 0 leaked into field 1: %q", u.Fields[1].Description)
	}
	if u.Fields[1].Example != "hello\r\n世界" {
		t.Fatalf("expected concatenated escaped UTF-8 example, got %q", u.Fields[1].Example)
	}
	if u.Fields[2].Description != "Leading doc for bio" {
		t.Fatalf("expected leading doc on field 2, got %q", u.Fields[2].Description)
	}
	if u.Fields[2].HTTPSource != contract.ParamCookie {
		t.Fatalf("expected ParamCookie, got %v", u.Fields[2].HTTPSource)
	}
	if u.Fields[2].Validate == nil || strings.Join(u.Fields[2].Validate.Enum, ",") != "STAFF,GUEST" {
		t.Fatalf("expected array option enum [STAFF, GUEST], got %+v", u.Fields[2].Validate)
	}
}

func TestProtoParserOneofEnumReservedNestedTypesAndDeterminism(t *testing.T) {
	t.Parallel()

	src := `syntax = "proto3";
package acme.catalog.v1;

enum TopKind {
  reserved 2, 15, 9 to 11, 40 to max;
  reserved "OLD_KIND", "LEGACY_KIND";
  ;
  TOP_KIND_UNSPECIFIED = 0;
  TOP_KIND_BOOK = 1;
}

message Outer {
  enum State {
    reserved 99;
    STATE_UNSPECIFIED = 0;
    STATE_READY = 1;
  }
  message Inner {
    string sku = 1 [(argos.validate) = { enum: ["SKU-1", "SKU-2"], min_len: 3, required: true }];
    State state = 2;
  }

  Inner direct = 1;
  Outer.Inner qualified = 2;
  .acme.catalog.v1.Outer.Inner fully_qualified = 3;
  map<string, Inner> by_key = 4;

  oneof target {
    option (argos.ignored) = true;
    string email = 5;
    Inner nested_target = 6;
    ;
  }
}

service CatalogService {
  ;
  rpc Inspect(Outer.Inner) returns (Outer);
}
`
	first, err := protoparser.Parse(src)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	firstJSON, err := json.Marshal(first)
	if err != nil {
		t.Fatal(err)
	}

	// Verify 100% deterministic output across 20 runs despite option maps.
	for i := 0; i < 20; i++ {
		again, err := protoparser.Parse(src)
		if err != nil {
			t.Fatal(err)
		}
		againJSON, _ := json.Marshal(again)
		if string(againJSON) != string(firstJSON) {
			t.Fatalf("non-deterministic IR output on run %d:\n%s\nvs\n%s", i, firstJSON, againJSON)
		}
	}

	outer := first.FindMessage("Outer")
	inner := first.FindMessage("Outer_Inner")
	if outer == nil || inner == nil {
		t.Fatalf("missing Outer or Outer_Inner: %+v", first.Messages)
	}
	if len(outer.Fields) != 6 {
		t.Fatalf("expected 6 flattened fields (4 regular + 2 oneof), got %d", len(outer.Fields))
	}
	for _, idx := range []int{0, 1, 2, 5} {
		if outer.Fields[idx].Type != "Outer_Inner" {
			t.Fatalf("field %s expected resolved type Outer_Inner, got %q", outer.Fields[idx].Name, outer.Fields[idx].Type)
		}
	}
	if outer.Fields[3].MapValueType != "Outer_Inner" {
		t.Fatalf("map value expected resolved type Outer_Inner, got %q", outer.Fields[3].MapValueType)
	}
	if inner.Fields[1].Type != "Outer_State" {
		t.Fatalf("sibling enum inside Outer.Inner expected Outer_State, got %q", inner.Fields[1].Type)
	}
	if first.Services[0].Methods[0].InputType != "Outer_Inner" {
		t.Fatalf("rpc InputType expected Outer_Inner, got %q", first.Services[0].Methods[0].InputType)
	}
}

func TestProtoParserFieldTagsLineNumbersAndCanonicalErrors(t *testing.T) {
	t.Parallel()

	invalidCases := []struct {
		name string
		src  string
		want string
	}{
		{"tag zero", `syntax="proto3"; message M { string a = 0; }`, "out of range"},
		{"tag negative", `syntax="proto3"; message M { string a = -3; }`, "out of range"},
		{"tag reserved min", `syntax="proto3"; message M { string a = 19000; }`, "reserved range"},
		{"tag reserved mid", `syntax="proto3"; message M { string a = 19500; }`, "reserved range"},
		{"tag reserved max", `syntax="proto3"; message M { string a = 19999; }`, "reserved range"},
		{"tag above max", `syntax="proto3"; message M { string a = 536870912; }`, "out of range"},
		{"unterminated comment", "syntax=\"proto3\";\n/* line2\nline3", "line 2"},
		{"unterminated string", "syntax=\"proto3\";\n/* c1\nc2 */\noption a = \"unclosed", "line 4"},
		{"error line after multiline", "syntax=\"proto3\";\n/*\n\n*/\nbogus_kw;", "line 5"},
		{"repeated in oneof", `syntax="proto3"; message M { oneof x { repeated string a = 1; } }`, "oneof field cannot be repeated"},
	}

	for _, tc := range invalidCases {
		_, err := protoparser.Parse(tc.src)
		if err == nil {
			t.Fatalf("%s: expected error, got nil", tc.name)
		}
		if errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Fatalf("%s: expected CodeInvalidArgument, got %v (%T)", tc.name, err, err)
		}
		if _, ok := err.(*errors.Error); !ok {
			t.Fatalf("%s: expected canonical *errors.Error, got %T", tc.name, err)
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: expected %q in error %q", tc.name, tc.want, err.Error())
		}
	}

	// Boundary valid tags: 1, 18999, 20000, 536870911.
	validSrc := `syntax="proto3"; message M { string a = 1; string b = 18999; string c = 20000; string d = 536870911; }`
	if _, err := protoparser.Parse(validSrc); err != nil {
		t.Fatalf("valid boundary tags rejected: %v", err)
	}
}

func TestProtoParseImportsRecordedAndWKTNormalization(t *testing.T) {
	t.Parallel()

	src := `syntax = "proto3";
package acme.wkt.v1;

import "google/protobuf/empty.proto";
import public "common/v1/types.proto";
import weak "optional/v1/ext.proto";

message Record {
  .google.protobuf.Timestamp created_at = 1;
  google.protobuf.Duration ttl = 2;
}

service HealthService {
  rpc Ping(.google.protobuf.Empty) returns (google.protobuf.Empty);
}
`
	s, err := protoparser.Parse(src)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	wantImports := "google/protobuf/empty.proto,common/v1/types.proto,optional/v1/ext.proto"
	if strings.Join(s.Imports, ",") != wantImports {
		t.Fatalf("expected Imports=%q, got %v", wantImports, s.Imports)
	}
	rec := s.FindMessage("Record")
	if rec == nil || rec.Fields[0].Type != "google.protobuf.Timestamp" || rec.Fields[1].Type != "google.protobuf.Duration" {
		t.Fatalf("expected canonical WKT field types, got %+v", rec)
	}
	meth := s.Services[0].Methods[0]
	if meth.InputType != "google.protobuf.Empty" || meth.OutputType != "google.protobuf.Empty" {
		t.Fatalf("expected canonical google.protobuf.Empty on RPC, got in=%q out=%q", meth.InputType, meth.OutputType)
	}

	if _, err := protoparser.Parse(`syntax = "proto3"; import "";`); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected CodeInvalidArgument on empty import path, got %v", err)
	}
}

func TestProtoParseFileMultiFileImportsSameCrossPackagePublicWeakAndDiamond(t *testing.T) {
	t.Parallel()

	tmp := t.TempDir()
	entryDir := filepath.Join(tmp, "services", "order", "v1")
	sharedRoot1 := filepath.Join(tmp, "proto_shared_1")
	sharedRoot2 := filepath.Join(tmp, "proto_shared_2")

	writeProto := func(fullPath, content string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(fullPath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(fullPath, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// Base file imported via diamond (both pagination.proto via `import public` and audit.proto via `import`).
	writeProto(filepath.Join(sharedRoot2, "common", "v1", "base.proto"), `
syntax = "proto3";
package common.v1;
option go_package = "example.com/common/v1;commonv1";

enum SortOrder {
  SORT_ORDER_UNSPECIFIED = 0;
  SORT_ORDER_ASC = 1;
  SORT_ORDER_DESC = 2;
}

message TraceContext {
  string trace_id = 1;
}

// Imported service MUST NOT leak into root schema Services.
service InternalCommonService {
  rpc Hidden(TraceContext) returns (TraceContext);
}
`)

	// pagination.proto uses `import public "common/v1/base.proto";` so order.proto can reference SortOrder & TraceContext directly.
	writeProto(filepath.Join(sharedRoot1, "common", "v1", "pagination.proto"), `
syntax = "proto3";
package common.v1;
option go_package = "example.com/common/v1;commonv1";

import public "common/v1/base.proto";

message Pagination {
  int32 page_size = 1;
  SortOrder order = 2;
  message Cursor {
    string token = 1;
  }
  Cursor cursor = 3;
}
`)

	// audit.proto also imports base.proto (diamond) + virtual google/protobuf/timestamp.proto.
	writeProto(filepath.Join(sharedRoot2, "audit", "v1", "audit.proto"), `
syntax = "proto3";
package audit.v1;
option go_package = "example.com/audit/v1;auditv1";

import "common/v1/base.proto";
import "google/protobuf/timestamp.proto";

message AuditStamp {
  common.v1.TraceContext trace = 1;
  google.protobuf.Timestamp recorded_at = 2;
}
`)

	// Same-package sibling file in entryDir (must shadow any same-named file in sharedRoot1 because entryDir is searched first).
	writeProto(filepath.Join(entryDir, "line_item.proto"), `
syntax = "proto3";
package acme.order.v1;
option go_package = "example.com/order/v1;orderv1";

message LineItem {
  string sku = 1;
  int32 qty = 2;
}
`)
	// Shadowed copy in sharedRoot1 with extra bogus field to verify search order [filepath.Dir(entryFile), ImportPaths...].
	writeProto(filepath.Join(sharedRoot1, "line_item.proto"), `
syntax = "proto3";
package acme.order.v1;
message LineItem {
  string wrong_shadowed_field = 1;
}
`)

	entryFile := filepath.Join(entryDir, "order.proto")
	writeProto(entryFile, `
syntax = "proto3";
package acme.order.v1;
option go_package = "example.com/order/v1;orderv1";

import "line_item.proto";
import "common/v1/pagination.proto";
import "audit/v1/audit.proto";
import weak "optional/v1/missing_weak.proto";
import "google/protobuf/empty.proto";
import "google/protobuf/wrappers.proto";

message ListOrdersReq {
  LineItem filter_item = 1;
  common.v1.Pagination page = 2;
  .common.v1.SortOrder override_sort = 3;
  common.v1.Pagination.Cursor cursor = 4;
  common.v1.TraceContext trace = 5;
  audit.v1.AuditStamp audit = 6;
  google.protobuf.StringValue note = 7;
}

service OrderService {
  rpc ListOrders(ListOrdersReq) returns (google.protobuf.Empty);
}
`)

	s, err := protoparser.ParseFile(entryFile, protoparser.ParseOptions{
		ImportPaths: []string{sharedRoot1, sharedRoot2},
	})
	if err != nil {
		t.Fatalf("ParseFile failed: %v", err)
	}

	// Only OrderService from root file should be exposed (not InternalCommonService).
	if len(s.Services) != 1 || s.Services[0].Name != "OrderService" {
		t.Fatalf("expected only root OrderService, got %+v", s.Services)
	}

	// Verify entryDir took precedence over sharedRoot1 for line_item.proto.
	li := s.FindMessage("LineItem")
	if li == nil || !li.Imported || len(li.Fields) != 2 || li.Fields[0].Name != "sku" {
		t.Fatalf("expected sibling LineItem from entryDir (marked Imported=true), got %+v", li)
	}

	// Verify diamond import common/v1/base.proto was merged once (no duplicate TraceContext or SortOrder).
	traceCount := 0
	for _, m := range s.Messages {
		if m.Name == "common.v1.TraceContext" {
			traceCount++
		}
	}
	if traceCount != 1 {
		t.Fatalf("expected diamond-imported common.v1.TraceContext once, got %d", traceCount)
	}

	req := s.FindMessage("ListOrdersReq")
	if req == nil || req.Imported {
		t.Fatalf("expected local ListOrdersReq (Imported=false), got %+v", req)
	}
	wantFieldTypes := map[string]string{
		"filter_item":   "LineItem",
		"page":          "common.v1.Pagination",
		"override_sort": "common.v1.SortOrder",
		"cursor":        "common.v1.Pagination_Cursor",
		"trace":         "common.v1.TraceContext",
		"audit":         "audit.v1.AuditStamp",
		"note":          "google.protobuf.StringValue",
	}
	for _, f := range req.Fields {
		if got, want := f.Type, wantFieldTypes[f.Name]; got != want {
			t.Fatalf("field %s: expected resolved type %q, got %q", f.Name, want, got)
		}
	}
}

func TestProtoParseFileMissingImportCyclicImportAndTraversalErrors(t *testing.T) {
	t.Parallel()

	tmp := t.TempDir()
	write := func(name, src string) string {
		t.Helper()
		p := filepath.Join(tmp, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(src), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}

	// 1. Missing entry file -> CodeNotFound.
	if _, err := protoparser.ParseFile(filepath.Join(tmp, "no_such_entry.proto")); errors.CodeOf(err) != errors.CodeNotFound {
		t.Fatalf("expected CodeNotFound for missing entry file, got %v", err)
	}

	// 2. Missing imported file -> canonical *errors.Error with CodeNotFound.
	missingEntry := write("missing_imp.proto", `
syntax = "proto3";
package acme.v1;
import "does/not/exist.proto";
message M { string id = 1; }
`)
	_, err := protoparser.ParseFile(missingEntry)
	if err == nil || errors.CodeOf(err) != errors.CodeNotFound {
		t.Fatalf("expected CodeNotFound for missing import, got %v", err)
	}
	if _, ok := err.(*errors.Error); !ok {
		t.Fatalf("expected canonical *errors.Error, got %T", err)
	}

	// 3. Cyclic import: a.proto -> b.proto -> a.proto -> CodeInvalidArgument.
	aPath := write("cycle/a.proto", `syntax = "proto3"; package c.v1; import "b.proto"; message A { string x = 1; }`)
	write("cycle/b.proto", `syntax = "proto3"; package c.v1; import "a.proto"; message B { string y = 1; }`)
	_, err = protoparser.ParseFile(aPath)
	if err == nil || errors.CodeOf(err) != errors.CodeInvalidArgument || !strings.Contains(err.Error(), "cyclic proto import") {
		t.Fatalf("expected CodeInvalidArgument cyclic proto import error, got %v", err)
	}

	// 4. Direct self-import: self.proto -> self.proto -> CodeInvalidArgument.
	selfPath := write("cycle/self.proto", `syntax = "proto3"; import "self.proto";`)
	_, err = protoparser.ParseFile(selfPath)
	if err == nil || errors.CodeOf(err) != errors.CodeInvalidArgument || !strings.Contains(err.Error(), "cyclic proto import") {
		t.Fatalf("expected CodeInvalidArgument on self import, got %v", err)
	}

	// 5. Parent directory traversal in import path -> CodeInvalidArgument.
	travPath := write("sub/trav.proto", `syntax = "proto3"; import "../missing_imp.proto";`)
	_, err = protoparser.ParseFile(travPath)
	if err == nil || errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected CodeInvalidArgument on '../' import traversal, got %v", err)
	}
}

func TestProtoS02S03S04S07S09Regressions(t *testing.T) {
	t.Parallel()

	// S-02, S-03, S-04, S-09 in a single proto file.
	src := `syntax = "proto3";
package acme.reg.v1;

extend google.protobuf.MethodOptions {
  string custom_opt = 50001 [(nested) = { key: "val}" }];
}

message Req {
  extend google.protobuf.MessageOptions {
    bool nested_ext = 50002;
  }
  optional string note = 1;
  uint64 big_num = 2 [(argos.validate) = { min: 9223372036854775809, max: 18446744073709551615 }];
  oneof kind {
    string a = 3;
    int32 b = 4;
  }
}

message Resp { string ok = 1; }

service RegService {
  rpc StreamDot(Req) returns (stream Resp) {
    option (argos.tool.hidden) = true;
    option (argos.tool.stream_mode) = "collect_last";
    option (argos.tool.max_items) = 25;
  }
  rpc StreamFlat(Req) returns (stream Resp) {
    option (argos.tool_hidden) = false;
    option (argos.tool_stream_mode) = "collect_array";
    option (argos.tool_max_items) = 10;
  }
  rpc StreamBlock(Req) returns (stream Resp) {
    option (argos.tool) = { stream_mode: "collect_array", max_items: 5 };
  }
}
`
	s, err := protoparser.Parse(src)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	req := s.FindMessage("Req")
	if req == nil || len(req.Oneofs) != 1 || req.Oneofs[0] != "kind" {
		t.Fatalf("expected oneof kind recorded on Req, got %+v", req)
	}
	if !req.Fields[0].Optional {
		t.Fatalf("expected optional note field")
	}
	if req.Fields[1].Validate == nil || req.Fields[1].Validate.MinUint == nil || *req.Fields[1].Validate.MinUint != 9223372036854775809 {
		t.Fatalf("expected exact MinUint, got %+v", req.Fields[1].Validate)
	}
	if req.Fields[1].Validate.MaxUint == nil || *req.Fields[1].Validate.MaxUint != 18446744073709551615 {
		t.Fatalf("expected exact MaxUint, got %+v", req.Fields[1].Validate)
	}
	if req.Fields[2].Oneof != "kind" || req.Fields[3].Oneof != "kind" {
		t.Fatalf("expected oneof tag on a/b fields: %+v %+v", req.Fields[2], req.Fields[3])
	}
	m0, m1, m2 := s.Services[0].Methods[0], s.Services[0].Methods[1], s.Services[0].Methods[2]
	if !m0.Tool.Hidden || m0.Tool.StreamMode != "collect_last" || m0.Tool.MaxItems != 25 {
		t.Fatalf("unexpected dotted tool options: %+v", m0.Tool)
	}
	if m1.Tool.Hidden || m1.Tool.StreamMode != "collect_array" || m1.Tool.MaxItems != 10 {
		t.Fatalf("unexpected flat tool options: %+v", m1.Tool)
	}
	if m2.Tool.StreamMode != "collect_array" || m2.Tool.MaxItems != 5 {
		t.Fatalf("unexpected block tool options: %+v", m2.Tool)
	}

	// S-07: no-package import colliding name with packaged root, and non-public transitive import rejected.
	tmp := t.TempDir()
	write := func(name, content string) string {
		t.Helper()
		p := filepath.Join(tmp, name)
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	write("nopkg.proto", `syntax = "proto3"; message Shared { string from_nopkg = 1; }`)
	rootNoPkg := write("root_nopkg.proto", `syntax = "proto3"; package acme.v1; import "nopkg.proto"; message Shared { string from_root = 1; } message Use { Shared local = 1; .Shared global = 2; }`)
	sn, err := protoparser.ParseFile(rootNoPkg)
	if err != nil {
		t.Fatalf("no-package import failed: %v", err)
	}
	use := sn.FindMessage("Use")
	if use == nil || use.Fields[0].Type != "Shared" || use.Fields[1].Type != ".Shared" {
		t.Fatalf("expected distinct local Shared vs no-package .Shared, got %+v", use)
	}

	write("secret.proto", `syntax = "proto3"; package sec.v1; message Secret { string val = 1; }`)
	write("mid.proto", `syntax = "proto3"; package mid.v1; import "secret.proto"; message Mid { sec.v1.Secret s = 1; }`)
	badTrans := write("bad_trans.proto", `syntax = "proto3"; package root.v1; import "mid.proto"; message Root { sec.v1.Secret leaked = 1; }`)
	if _, err := protoparser.ParseFile(badTrans); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected CodeInvalidArgument on non-public transitive import reference, got %v", err)
	}
	write("mid_pub.proto", `syntax = "proto3"; package mid.v1; import public "secret.proto"; message Mid { sec.v1.Secret s = 1; }`)
	okTrans := write("ok_trans.proto", `syntax = "proto3"; package root.v1; import "mid_pub.proto"; message Root { sec.v1.Secret ok = 1; }`)
	if _, err := protoparser.ParseFile(okTrans); err != nil {
		t.Fatalf("expected import public transitive reference to succeed, got %v", err)
	}
}

