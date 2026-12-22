package jsonschemadsl_test

import (
	"strings"
	"testing"

	"github.com/argos-io/argos/core/errors"
	jsonschemadsl "github.com/argos-io/argos/schema/dsl/jsonschema"
	"github.com/argos-io/argos/schema/validate"
)

func TestJSONSchemaRejectsEmptyArbitraryAndNullElements(t *testing.T) {
	t.Parallel()

	badInputs := []struct {
		name string
		raw  string
	}{
		{"empty bytes", ``},
		{"null literal", `null`},
		{"array root", `[]`},
		{"empty object", `{}`},
		{"arbitrary non-contract object", `{"hello": "world", "count": 42}`},
		{"package only", `{"package": "acme.v1"}`},
		{"invalid schema type", `{"type": "bogus"}`},
		{"null messages array", `{"messages": null}`},
		{"null element in messages", `{"messages": [null]}`},
		{"null element in services", `{"services": [null]}`},
		{"null element in enums", `{"enums": [null]}`},
		{"null element in fields", `{"messages": [{"name": "M", "fields": [null]}]}`},
		{"null element in methods", `{"services": [{"name": "S", "methods": [null]}]}`},
		{"null def entry", `{"$defs": {"User": null}}`},
		{"null property entry", `{"type": "object", "properties": {"id": null}}`},
		{"null required entry", `{"type": "object", "required": [null], "properties": {"id": {"type": "string"}}}`},
		{"null enum entry", `{"type": "object", "properties": {"role": {"type": "string", "enum": ["A", null]}}}`},
		{"direct self ref cycle", `{"$ref": "#"}`},
		{"mutual alias ref cycle", `{"$defs": {"A": {"$ref": "#/$defs/B"}, "B": {"$ref": "#/$defs/A"}}}`},
		{"array alias ref cycle", `{"$defs": {"Loop": {"type": "array", "items": {"$ref": "#/$defs/Loop"}}}}`},
		{"missing local ref", `{"type": "object", "properties": {"u": {"$ref": "#/$defs/DoesNotExist"}}}`},
		{"external ref", `{"type": "object", "properties": {"u": {"$ref": "https://example.com/user.json"}}}`},
	}

	for _, tc := range badInputs {
		_, err := jsonschemadsl.Parse([]byte(tc.raw))
		if err == nil {
			t.Fatalf("%s: expected error for %s, got nil", tc.name, tc.raw)
		}
		if errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Fatalf("%s: expected CodeInvalidArgument, got %v", tc.name, err)
		}
	}
}

func TestJSONSchemaDraft202012DefsAndRefResolution(t *testing.T) {
	t.Parallel()

	raw := `{
		"$schema": "https://json-schema.org/draft/2020-12/schema",
		"title": "OrderEnvelope",
		"type": "object",
		"required": ["order_id", "customer"],
		"properties": {
			"order_id": { "$ref": "#/$defs/OrderId" },
			"customer": { "$ref": "#/$defs/Customer" },
			"status": { "$ref": "#/definitions/OrderStatus" },
			"tree": { "$ref": "#/$defs/CategoryNode" },
			"tags": { "type": "array", "items": { "type": "string" } },
			"attrs": { "type": "object", "additionalProperties": { "$ref": "#/$defs/Customer" } }
		},
		"$defs": {
			"OrderId": {
				"type": "string",
				"minLength": 4,
				"pattern": "^ord_"
			},
			"Customer": {
				"type": "object",
				"required": ["email"],
				"properties": {
					"email": { "type": "string" },
					"api_secret": { "type": "string", "writeOnly": true }
				}
			},
			"CategoryNode": {
				"type": "object",
				"properties": {
					"name": { "type": "string" },
					"parent": { "$ref": "#/$defs/CategoryNode" },
					"children": { "type": "array", "items": { "$ref": "#/$defs/CategoryNode" } }
				}
			}
		},
		"definitions": {
			"OrderStatus": {
				"type": "string",
				"enum": ["PENDING", "SHIPPED"]
			}
		}
	}`

	s, err := jsonschemadsl.Parse([]byte(raw))
	if err != nil {
		t.Fatalf("Parse Draft 2020-12 schema failed: %v", err)
	}
	diags := validate.Schema(s)
	if validate.HasErrors(diags) {
		t.Fatalf("expected valid compiled schema, got diags: %+v", diags)
	}

	env := s.FindMessage("OrderEnvelope")
	if env == nil {
		t.Fatalf("expected root message OrderEnvelope, got %+v", s.Messages)
	}
	if s.FindEnum("OrderStatus") == nil {
		t.Fatalf("expected enum OrderStatus from definitions")
	}
	node := s.FindMessage("CategoryNode")
	if node == nil || len(node.Fields) != 3 {
		t.Fatalf("expected recursive CategoryNode message, got %+v", node)
	}

	var sawAlias, sawMap bool
	for _, f := range env.Fields {
		if f.Name == "order_id" {
			sawAlias = true
			if f.Type != "string" || f.Validate == nil || !f.Validate.Required || f.Validate.MinLen == nil || *f.Validate.MinLen != 4 || !strings.HasPrefix(f.Validate.Pattern, "^ord_") {
				t.Fatalf("unexpected OrderId alias resolution: %+v validate=%+v", f, f.Validate)
			}
		}
		if f.Name == "attrs" {
			sawMap = true
			if f.MapKeyType != "string" || f.MapValueType != "Customer" {
				t.Fatalf("unexpected map additionalProperties resolution: %+v", f)
			}
		}
	}
	if !sawAlias || !sawMap {
		t.Fatalf("missing expected fields on OrderEnvelope: %+v", env.Fields)
	}
}

func TestJSONSchemaS04S08S09Regressions(t *testing.T) {
	t.Parallel()

	// S-04: x-tool-stream-mode & x-tool-max-items on Argos JSON contract.
	contractJSON := `{
		"package": "acme.stream.v1",
		"messages": [{"name": "Req", "fields": []}],
		"services": [{
			"name": "StreamSvc",
			"methods": [{
				"name": "Watch",
				"input_type": "Req",
				"output_type": "Req",
				"server_streaming": true,
				"x-tool-stream-mode": "collect_array",
				"x-tool-max-items": 42
			}]
		}]
	}`
	sc, err := jsonschemadsl.Parse([]byte(contractJSON))
	if err != nil {
		t.Fatalf("contract parse failed: %v", err)
	}
	if sc.Services[0].Methods[0].Tool.StreamMode != "collect_array" || sc.Services[0].Methods[0].Tool.MaxItems != 42 {
		t.Fatalf("expected x-tool-* annotations parsed, got %+v", sc.Services[0].Methods[0].Tool)
	}

	// S-08 & S-09: nullable type array, allOf merging, array minItems/maxItems/items, exact uint64 bounds.
	draft := `{
		"title": "Composite",
		"$defs": {
			"Base": {
				"type": "object",
				"required": ["id"],
				"properties": {
					"id": { "type": "integer", "minimum": 9223372036854775809, "maximum": 18446744073709551615 }
				}
			}
		},
		"allOf": [
			{ "$ref": "#/$defs/Base" },
			{
				"type": "object",
				"properties": {
					"nickname": { "type": ["string", "null"] },
					"tags": {
						"type": "array",
						"minItems": 1,
						"maxItems": 4,
						"items": { "type": "string", "minLength": 2 }
					}
				}
			}
		]
	}`
	sd, err := jsonschemadsl.Parse([]byte(draft))
	if err != nil {
		t.Fatalf("draft parse failed: %v", err)
	}
	msg := sd.FindMessage("Composite")
	if msg == nil || len(msg.Fields) != 3 {
		t.Fatalf("expected merged Composite with 3 fields, got %+v", msg)
	}
	for _, f := range msg.Fields {
		switch f.Name {
		case "id":
			if f.Type != "int64" || f.Validate == nil || !f.Validate.Required {
				t.Fatalf("unexpected id field: %+v", f)
			}
			if f.Validate.MinUint == nil || *f.Validate.MinUint != 9223372036854775809 || f.Validate.MaxUint == nil || *f.Validate.MaxUint != 18446744073709551615 {
				t.Fatalf("expected exact uint64 bounds on id, got %+v", f.Validate)
			}
		case "nickname":
			if !f.Nullable || f.Type != "string" {
				t.Fatalf("expected nullable string nickname, got %+v", f)
			}
		case "tags":
			if f.Validate == nil || f.Validate.MinItems == nil || *f.Validate.MinItems != 1 || f.Validate.MaxItems == nil || *f.Validate.MaxItems != 4 || f.Validate.Items == nil || f.Validate.Items.MinLen == nil || *f.Validate.Items.MinLen != 2 {
				t.Fatalf("expected array minItems/maxItems/items rules, got %+v", f.Validate)
			}
		}
	}

	// Reject multi-non-null union types and cyclic allOf.
	for _, bad := range []string{
		`{"type": ["string", "integer"]}`,
		`{"$defs": {"A": {"allOf": [{"$ref": "#/$defs/B"}]}, "B": {"allOf": [{"$ref": "#/$defs/A"}]}}}`,
	} {
		if _, err := jsonschemadsl.Parse([]byte(bad)); errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Fatalf("expected CodeInvalidArgument for %s, got %v", bad, err)
		}
	}
}

