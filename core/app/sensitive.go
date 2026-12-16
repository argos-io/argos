package app

import (
	"encoding/json"
)

// sensitiveSchemaPaths walks a plugin Descriptor.ConfigSchema (JSON Schema) and
// returns the dotted config paths, rooted at prefix, of every property declared
// with "writeOnly": true or "x-sensitive": true. Nested "properties" are
// followed recursively. Malformed schemas yield no paths: ConfigSchema is
// descriptive metadata and must never prevent a plugin from starting.
func sensitiveSchemaPaths(prefix string, schema json.RawMessage) []string {
	if len(schema) == 0 {
		return nil
	}
	var root map[string]any
	if err := json.Unmarshal(schema, &root); err != nil {
		return nil
	}
	var out []string
	collectSensitive(prefix, root, &out, 0)
	return out
}

// maxSchemaDepth bounds recursion on adversarial or cyclic-looking schemas.
const maxSchemaDepth = 32

func collectSensitive(prefix string, node map[string]any, out *[]string, depth int) {
	if depth > maxSchemaDepth {
		return
	}
	props, _ := node["properties"].(map[string]any)
	for name, raw := range props {
		child, ok := raw.(map[string]any)
		if !ok || name == "" {
			continue
		}
		path := name
		if prefix != "" {
			path = prefix + "." + name
		}
		if isTrue(child["writeOnly"]) || isTrue(child["x-sensitive"]) {
			*out = append(*out, path)
			continue // the whole subtree is redacted
		}
		collectSensitive(path, child, out, depth+1)
	}
}

func isTrue(v any) bool {
	b, ok := v.(bool)
	return ok && b
}
