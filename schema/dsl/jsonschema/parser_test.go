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
