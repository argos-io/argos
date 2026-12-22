package validate_test

import (
	"testing"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/schema/ir"
	"github.com/argos-io/argos/schema/validate"
)

func intPtr(v int) *int           { return &v }
func floatPtr(v float64) *float64 { return &v }

func hasCode(diags []validate.Diagnostic, code string) bool {
	for _, d := range diags {
		if d.Code == code {
			return true
		}
	}
	return false
}

func TestValidateFieldTypesMapKeysAndDuplicates(t *testing.T) {
	t.Parallel()

	s := &ir.Schema{
		Package: "acme.v1",
		Enums: []*ir.EnumType{
			{Name: "Color", Values: []ir.EnumValue{{Name: "RED", Number: 0}, {Name: "RED", Number: 1}}},
			{Name: "Color", Values: []ir.EnumValue{{Name: "BLUE", Number: 0}}},
			{Name: "Collide", Values: []ir.EnumValue{{Name: "X", Number: 0}}},
		},
		Messages: []*ir.MessageType{
			{Name: "Collide", Fields: []*ir.Field{{Name: "id", Number: 1, Type: "string"}}},
			{
				Name: "BadMsg",
				Fields: []*ir.Field{
					{Name: "dup", Number: 1, Type: "string"},
					{Name: "dup", Number: 2, Type: "string"},
					{Name: "num_clash", Number: 1, Type: "int32"},
					{Name: "unknown_ref", Number: 3, Type: "NoSuchType"},
					{Name: "bad_map_key_float", Number: 4, Type: "map", MapKeyType: "double", MapValueType: "string"},
					{Name: "bad_map_key_bytes", Number: 5, Type: "map", MapKeyType: "bytes", MapValueType: "string"},
					{Name: "bad_map_key_enum", Number: 6, Type: "map", MapKeyType: "Color", MapValueType: "string"},
					{Name: "bad_map_val", Number: 7, Type: "map", MapKeyType: "string", MapValueType: "GhostVal"},
					{Name: "bad_len_neg", Number: 8, Type: "string", Validate: &ir.ValidateRule{MinLen: intPtr(-1)}},
					{Name: "bad_len_order", Number: 9, Type: "string", Validate: &ir.ValidateRule{MinLen: intPtr(10), MaxLen: intPtr(3)}},
					{Name: "bad_num_order", Number: 10, Type: "int64", Validate: &ir.ValidateRule{Min: floatPtr(50), Max: floatPtr(10)}},
				},
			},
		},
	}

	diags := validate.Schema(s)
	for _, code := range []string{
		"DUPLICATE_ENUM",
		"DUPLICATE_ENUM_VALUE",
		"TYPE_NAME_COLLISION",
		"DUPLICATE_FIELD",
		"DUPLICATE_FIELD_NUMBER",
		"UNKNOWN_FIELD_TYPE",
		"INVALID_MAP_KEY_TYPE",
		"INVALID_VALIDATE_RULE",
	} {
		if !hasCode(diags, code) {
			t.Fatalf("expected diagnostic %s, got %+v", code, diags)
		}
	}
}

func TestValidateServiceToolOneWayAndPathParamRules(t *testing.T) {
	t.Parallel()

	s := &ir.Schema{
		Package: "acme.v1",
		Enums:   []*ir.EnumType{{Name: "Kind", Values: []ir.EnumValue{{Name: "A", Number: 0}}}},
		Messages: []*ir.MessageType{
			{Name: "Sub", Fields: []*ir.Field{{Name: "x", Number: 1, Type: "string"}}},
			{
				Name: "Req",
				Fields: []*ir.Field{
					{Name: "id", Number: 1, Type: "string"},
					{Name: "kind", Number: 2, Type: "Kind"},
					{Name: "tags", Number: 3, Type: "string", Repeated: true},
					{Name: "sub", Number: 4, Type: "Sub"},
					{Name: "raw", Number: 5, Type: "bytes"},
					{Name: "labels", Number: 6, Type: "map", MapKeyType: "string", MapValueType: "string"},
				},
			},
			{Name: "Resp", Fields: []*ir.Field{{Name: "ok", Number: 1, Type: "bool"}}},
		},
		Services: []*ir.ServiceDef{
			{
				Name: "Svc",
				Methods: []*ir.MethodDef{
					{
						Name: "OneWayStream", InputType: "Req", OutputType: "Resp",
						OneWay: true, ServerStreaming: true,
					},
					{
						Name: "ToolA", InputType: "Req", OutputType: "Resp",
						Tool: contract.ToolAnnotations{Name: "shared_tool"},
						HTTP: &contract.HTTPBinding{Method: "POST", Path: "/v1/ok/{id}/{kind}"},
					},
					{
						Name: "ToolB", InputType: "Req", OutputType: "Resp",
						Tool: contract.ToolAnnotations{Name: "shared_tool"},
						HTTP: &contract.HTTPBinding{Method: "POST", Path: "/v1/tags/{tags}"},
					},
					{
						Name: "BadMsgPath", InputType: "Req", OutputType: "Resp",
						Tool: contract.ToolAnnotations{Hidden: true},
						HTTP: &contract.HTTPBinding{Method: "POST", Path: "/v1/sub/{sub}"},
					},
					{
						Name: "BadMapPath", InputType: "Req", OutputType: "Resp",
						Tool: contract.ToolAnnotations{Hidden: true},
						HTTP: &contract.HTTPBinding{Method: "POST", Path: "/v1/map/{labels}"},
					},
					{
						Name: "BadBytesPath", InputType: "Req", OutputType: "Resp",
						Tool: contract.ToolAnnotations{Hidden: true},
						HTTP: &contract.HTTPBinding{Method: "POST", Path: "/v1/raw/{raw}"},
					},
				},
			},
			{
				Name:    "Svc",
				Methods: []*ir.MethodDef{},
			},
		},
	}

	diags := validate.Schema(s)
	for _, code := range []string{
		"DUPLICATE_SERVICE",
		"INVALID_METHOD_PATTERN",
		"DUPLICATE_TOOL_NAME",
		"INVALID_PATH_PARAM_FIELD",
	} {
		if !hasCode(diags, code) {
			t.Fatalf("expected diagnostic %s, got %+v", code, diags)
		}
	}

	// Ensure ToolA (/v1/ok/{id}/{kind} binding string + enum) produced zero path diagnostics!
	for _, d := range diags {
		if d.Path == "acme.v1.Svc/ToolA" {
			t.Fatalf("valid scalar+enum path params on ToolA should not emit diagnostics, got %+v", d)
		}
	}
}

func TestValidateWellKnownTypesAsFieldsAndRPCMessages(t *testing.T) {
	t.Parallel()

	allWKTs := []string{
		"google.protobuf.Empty",
		"google.protobuf.Timestamp",
		"google.protobuf.Duration",
		"google.protobuf.FieldMask",
		"google.protobuf.Struct",
		"google.protobuf.Value",
		"google.protobuf.ListValue",
		"google.protobuf.NullValue",
		"google.protobuf.Any",
		"google.protobuf.StringValue",
		"google.protobuf.BoolValue",
		"google.protobuf.Int32Value",
		"google.protobuf.Int64Value",
		"google.protobuf.UInt32Value",
		"google.protobuf.UInt64Value",
		"google.protobuf.FloatValue",
		"google.protobuf.DoubleValue",
		"google.protobuf.BytesValue",
	}

	fields := make([]*ir.Field, 0, len(allWKTs)+2)
	for i, wkt := range allWKTs {
		fields = append(fields, &ir.Field{
			Name:   "f_" + string(rune('a'+(i%26))) + "_" + string(rune('0'+(i/10))),
			Number: i + 1,
			Type:   wkt,
		})
	}
	fields = append(fields,
		&ir.Field{Name: "wkt_list", Number: 50, Type: "google.protobuf.Timestamp", Repeated: true},
		&ir.Field{Name: "wkt_map", Number: 51, Type: "map", MapKeyType: "string", MapValueType: "google.protobuf.Value"},
	)

	validSchema := &ir.Schema{
		Package: "acme.wkt.v1",
		Messages: []*ir.MessageType{
			{Name: "Envelope", Fields: fields},
		},
		Services: []*ir.ServiceDef{{
			Name: "WKTService",
			Methods: []*ir.MethodDef{
				{
					Name:       "Health",
					InputType:  "google.protobuf.Empty",
					OutputType: "google.protobuf.Empty",
					Idempotent: true,
					HTTP:       &contract.HTTPBinding{Method: "GET", Path: "/v1/health"},
				},
				{
					Name:       "Dynamic",
					InputType:  "google.protobuf.Struct",
					OutputType: "google.protobuf.Value",
				},
				{
					Name:       "Inspect",
					InputType:  "Envelope",
					OutputType: "google.protobuf.Timestamp",
				},
			},
		}},
	}

	if diags := validate.Schema(validSchema); validate.HasErrors(diags) {
		t.Fatalf("expected zero validation errors for valid WKT schema, got %+v", diags)
	}

	// Negative checks:
	// 1. Enum WKT (NullValue) cannot be RPC InputType/OutputType.
	// 2. WKT cannot be a map key.
	// 3. HTTP path placeholder on google.protobuf.Empty reports MISSING_PATH_PARAM_FIELD.
	badSchema := &ir.Schema{
		Package: "acme.badwkt.v1",
		Messages: []*ir.MessageType{{
			Name: "BadMap",
			Fields: []*ir.Field{
				{Name: "m", Number: 1, Type: "map", MapKeyType: "google.protobuf.StringValue", MapValueType: "string"},
			},
		}},
		Services: []*ir.ServiceDef{{
			Name: "BadSvc",
			Methods: []*ir.MethodDef{
				{
					Name:       "EnumRPC",
					InputType:  "google.protobuf.NullValue",
					OutputType: "google.protobuf.NullValue",
				},
				{
					Name:       "EmptyWithPathParam",
					InputType:  "google.protobuf.Empty",
					OutputType: "google.protobuf.Empty",
					HTTP:       &contract.HTTPBinding{Method: "POST", Path: "/v1/items/{id}"},
				},
			},
		}},
	}

	badDiags := validate.Schema(badSchema)
	for _, want := range []string{"INVALID_MAP_KEY_TYPE", "UNKNOWN_INPUT_TYPE", "UNKNOWN_OUTPUT_TYPE", "MISSING_PATH_PARAM_FIELD"} {
		if !hasCode(badDiags, want) {
			t.Fatalf("expected diagnostic %s on invalid WKT usage, got %+v", want, badDiags)
		}
	}
}

func TestValidateS04S08S09Regressions(t *testing.T) {
	t.Parallel()

	uLow := uint64(18446744073709551615)
	uHigh := uint64(18446744073709551614)
	s := &ir.Schema{
		Package: "acme.v1",
		Messages: []*ir.MessageType{
			{
				Name: "Req",
				Fields: []*ir.Field{
					{Name: "arr_bad_neg", Number: 1, Type: "string", Repeated: true, Validate: &ir.ValidateRule{MinItems: intPtr(-1)}},
					{Name: "arr_bad_ord", Number: 2, Type: "string", Repeated: true, Validate: &ir.ValidateRule{MinItems: intPtr(5), MaxItems: intPtr(2)}},
					{Name: "arr_bad_item", Number: 3, Type: "string", Repeated: true, Validate: &ir.ValidateRule{Items: &ir.ValidateRule{Pattern: "[bad"}}},
					{Name: "u64_bad", Number: 4, Type: "uint64", Validate: &ir.ValidateRule{MinUint: &uLow, MaxUint: &uHigh}},
				},
			},
		},
		Services: []*ir.ServiceDef{
			{
				Name: "Svc",
				Methods: []*ir.MethodDef{
					{Name: "BadMode", InputType: "Req", OutputType: "Req", ServerStreaming: true, Tool: contract.ToolAnnotations{StreamMode: "invalid"}},
					{Name: "ModeOnUnary", InputType: "Req", OutputType: "Req", Tool: contract.ToolAnnotations{StreamMode: "collect_last"}},
					{Name: "NegItems", InputType: "Req", OutputType: "Req", ServerStreaming: true, Tool: contract.ToolAnnotations{StreamMode: "collect_array", MaxItems: -1}},
					{Name: "StreamOk1", InputType: "Req", OutputType: "Req", ServerStreaming: true, Tool: contract.ToolAnnotations{Name: "dup_stream", StreamMode: "collect_last", MaxItems: 1}},
					{Name: "StreamOk2", InputType: "Req", OutputType: "Req", ServerStreaming: true, Tool: contract.ToolAnnotations{Name: "dup_stream", StreamMode: "collect_array", MaxItems: 0}},
				},
			},
		},
	}

	diags := validate.Schema(s)
	for _, code := range []string{
		"INVALID_VALIDATE_RULE",
		"INVALID_REGEX",
		"INVALID_TOOL_STREAM_MODE",
		"INVALID_TOOL_MAX_ITEMS",
		"DUPLICATE_TOOL_NAME",
	} {
		if !hasCode(diags, code) {
			t.Fatalf("expected diagnostic %s, got %+v", code, diags)
		}
	}
}

