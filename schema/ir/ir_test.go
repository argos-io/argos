package ir_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/schema/ir"
)

func TestCollectSensitiveFieldsRecursesIntoMapValuesWithCycleProtection(t *testing.T) {
	t.Parallel()

	s := &ir.Schema{
		Package: "acme.sec.v1",
		Messages: []*ir.MessageType{
			{
				Name: "VaultEntry",
				Fields: []*ir.Field{
					{Name: "secret_key", JSONName: "secret_key", Number: 1, Type: "string", Sensitive: true},
					// Mutual cycle back to Req via map value!
					{Name: "back_refs", Number: 2, Type: "map", MapKeyType: "string", MapValueType: "SyncReq"},
				},
			},
			{
				Name: "SyncReq",
				Fields: []*ir.Field{
					{Name: "entries", Number: 1, Type: "map", MapKeyType: "string", MapValueType: "VaultEntry"},
				},
			},
			{
				Name:   "SyncResp",
				Fields: []*ir.Field{{Name: "api_token", Number: 1, Type: "string", Sensitive: true}},
			},
		},
		Services: []*ir.ServiceDef{{
			Name: "VaultService",
			Methods: []*ir.MethodDef{{
				Name:       "Sync",
				InputType:  "SyncReq",
				OutputType: "SyncResp",
			}},
		}},
	}

	doc := s.ToContractDocument("1.0.0")
	got := doc.Services[0].Operations[0].SensitiveFields
	if strings.Join(got, ",") != "api_token,secret_key" {
		t.Fatalf("expected [api_token, secret_key] from map value recursion, got %v", got)
	}
}

func TestGenerateToolsManifestNilDocAndEmptySlices(t *testing.T) {
	t.Parallel()

	rawNil, err := ir.GenerateToolsManifest(nil)
	if err != nil {
		t.Fatalf("GenerateToolsManifest(nil) error: %v", err)
	}
	if !strings.Contains(string(rawNil), `"tools": []`) || strings.Contains(string(rawNil), `null`) {
		t.Fatalf("expected non-null empty tools array for nil doc, got:\n%s", rawNil)
	}

	rawEmpty, err := ir.GenerateToolsManifest(&contract.Document{Version: "2.0.0"})
	if err != nil {
		t.Fatalf("GenerateToolsManifest(empty) error: %v", err)
	}
	if !strings.Contains(string(rawEmpty), `"tools": []`) || strings.Contains(string(rawEmpty), `null`) {
		t.Fatalf("expected non-null empty tools array for empty doc, got:\n%s", rawEmpty)
	}
}

func TestWKTJSONSchemaAndToolsManifestProjection(t *testing.T) {
	t.Parallel()

	s := &ir.Schema{
		Package: "acme.wkt.v1",
		Messages: []*ir.MessageType{{
			Name: "WKTPayload",
			Fields: []*ir.Field{
				{Name: "empty_f", Number: 1, Type: "google.protobuf.Empty"},
				{Name: "ts_f", Number: 2, Type: "google.protobuf.Timestamp"},
				{Name: "dur_f", Number: 3, Type: "google.protobuf.Duration"},
				{Name: "mask_f", Number: 4, Type: "google.protobuf.FieldMask"},
				{Name: "struct_f", Number: 5, Type: "google.protobuf.Struct"},
				{Name: "val_described", Number: 6, Type: "google.protobuf.Value", Description: "dynamic value"},
				{Name: "val_plain", Number: 7, Type: "google.protobuf.Value"},
				{Name: "list_f", Number: 8, Type: "google.protobuf.ListValue"},
				{Name: "null_f", Number: 9, Type: "google.protobuf.NullValue"},
				{Name: "any_f", Number: 10, Type: "google.protobuf.Any"},
				{Name: "str_w", Number: 11, Type: "google.protobuf.StringValue"},
				{Name: "bool_w", Number: 12, Type: "google.protobuf.BoolValue"},
				{Name: "i32_w", Number: 13, Type: "google.protobuf.Int32Value"},
				{Name: "i64_w", Number: 14, Type: "google.protobuf.Int64Value"},
				{Name: "u32_w", Number: 15, Type: "google.protobuf.UInt32Value"},
				{Name: "u64_w", Number: 16, Type: "google.protobuf.UInt64Value"},
				{Name: "f32_w", Number: 17, Type: "google.protobuf.FloatValue"},
				{Name: "f64_w", Number: 18, Type: "google.protobuf.DoubleValue"},
				{Name: "bytes_w", Number: 19, Type: "google.protobuf.BytesValue"},
			},
		}},
		Services: []*ir.ServiceDef{{
			Name: "WKTService",
			Methods: []*ir.MethodDef{
				{
					Name:       "Ping",
					InputType:  "google.protobuf.Empty",
					OutputType: "google.protobuf.Timestamp",
				},
				{
					Name:       "SendPayload",
					InputType:  "WKTPayload",
					OutputType: "google.protobuf.Empty",
				},
			},
		}},
	}

	doc := s.ToContractDocument("1.0.0")
	rawManifest, err := ir.GenerateToolsManifest(doc)
	if err != nil {
		t.Fatalf("GenerateToolsManifest failed: %v", err)
	}

	var manifest ir.ToolsManifest
	if err := json.Unmarshal(rawManifest, &manifest); err != nil {
		t.Fatalf("unmarshal ToolsManifest: %v", err)
	}
	if len(manifest.Tools) != 2 {
		t.Fatalf("expected 2 tools, got %d", len(manifest.Tools))
	}

	byName := make(map[string]ir.ToolManifestEntry)
	for _, tool := range manifest.Tools {
		byName[tool.Method] = tool
	}

	// 1. Verify Ping(google.protobuf.Empty) -> Timestamp JSON Schema.
	var pingIn, pingOut map[string]any
	if err := json.Unmarshal(byName["Ping"].InputSchema, &pingIn); err != nil {
		t.Fatal(err)
	}
	if pingIn["type"] != "object" {
		t.Fatalf("expected Empty inputSchema type=object, got %+v", pingIn)
	}
	if props, ok := pingIn["properties"].(map[string]any); !ok || len(props) != 0 {
		t.Fatalf("expected Empty inputSchema properties={}, got %+v", pingIn)
	}
	if err := json.Unmarshal(byName["Ping"].OutputSchema, &pingOut); err != nil {
		t.Fatal(err)
	}
	if pingOut["type"] != "string" || pingOut["format"] != "date-time" {
		t.Fatalf("expected Timestamp outputSchema string/date-time, got %+v", pingOut)
	}

	// 2. Verify every WKT field projection inside WKTPayload.
	var payloadIn map[string]any
	if err := json.Unmarshal(byName["SendPayload"].InputSchema, &payloadIn); err != nil {
		t.Fatal(err)
	}
	props := payloadIn["properties"].(map[string]any)

	assertProp := func(field, wantType, wantFormat, wantEnc string) {
		t.Helper()
		m, ok := props[field].(map[string]any)
		if !ok {
			t.Fatalf("missing property %s in %+v", field, props)
		}
		if wantType == "" {
			if _, hasType := m["type"]; hasType {
				t.Fatalf("field %s (Value) should not restrict type, got %+v", field, m)
			}
		} else if m["type"] != wantType {
			t.Fatalf("field %s: expected type=%q, got %+v", field, wantType, m)
		}
		if wantFormat != "" && m["format"] != wantFormat {
			t.Fatalf("field %s: expected format=%q, got %+v", field, wantFormat, m)
		}
		if wantEnc != "" && m["contentEncoding"] != wantEnc {
			t.Fatalf("field %s: expected contentEncoding=%q, got %+v", field, wantEnc, m)
		}
	}

	assertProp("empty_f", "object", "", "")
	assertProp("ts_f", "string", "date-time", "")
	assertProp("dur_f", "string", "", "")
	assertProp("mask_f", "string", "", "")
	assertProp("struct_f", "object", "", "")
	assertProp("val_described", "", "", "")
	assertProp("val_plain", "", "", "")
	if _, leaked := props["val_plain"].(map[string]any)["description"]; leaked {
		t.Fatalf("WKTJSONSchemaMap leaked description across fields: %+v", props["val_plain"])
	}
	assertProp("list_f", "array", "", "")
	assertProp("null_f", "null", "", "")
	assertProp("any_f", "object", "", "")
	assertProp("str_w", "string", "", "")
	assertProp("bool_w", "boolean", "", "")
	assertProp("i32_w", "integer", "", "")
	assertProp("i64_w", "integer", "", "")
	assertProp("u32_w", "integer", "", "")
	assertProp("u64_w", "integer", "", "")
	assertProp("f32_w", "number", "", "")
	assertProp("f64_w", "number", "", "")
	assertProp("bytes_w", "string", "", "base64")
}
