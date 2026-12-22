package app

import (
	"encoding/json"
	"sort"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/plugin"
)

// RegisterDescriptorFields seeds the schema and defaults for offline configuration tools.
func RegisterDescriptorFields(s *config.Store, desc *plugin.Descriptor) {
	registerDescriptorFields(s, desc, true)
}

func registerDescriptorFields(s *config.Store, desc *plugin.Descriptor, defaults bool) {
	if s == nil || desc == nil || len(desc.ConfigSchema) == 0 {
		return
	}
	prefix := desc.ConfigPrefix
	if prefix == "" {
		prefix = string(desc.Ref.Kind) + "." + desc.Ref.Name
	}
	var root map[string]any
	if err := json.Unmarshal(desc.ConfigSchema, &root); err != nil {
		return
	}
	props, ok := root["properties"].(map[string]any)
	if !ok {
		return
	}
	registerSchemaProps(s, prefix, props, config.MutabilityStatic, defaults, 0)
}

func registerSchemaProps(s *config.Store, prefix string, props map[string]any, inheritedMut config.Mutability, defaults bool, depth int) {
	if depth > maxSchemaDepth {
		return
	}
	keys := make([]string, 0, len(props))
	for k := range props {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		propMap, ok := props[k].(map[string]any)
		if !ok {
			continue
		}
		typ, _ := propMap["type"].(string)
		if typ == "" {
			typ = "object"
		}
		description, _ := propMap["description"].(string)
		sens := false
		if v, ok := propMap["x-sensitive"].(bool); ok && v {
			sens = true
		}
		if v, ok := propMap["writeOnly"].(bool); ok && v {
			sens = true
		}
		mut := inheritedMut
		if mut == "" {
			mut = config.MutabilityStatic
		}
		if rawMut, ok := propMap["x-mutability"].(string); ok {
			switch rawMut {
			case string(config.MutabilityDynamic):
				mut = config.MutabilityDynamic
			case string(config.MutabilityStatic):
				mut = config.MutabilityStatic
			}
		}
		fullPath := prefix + "." + k
		field := config.FieldMeta{
			Path:        fullPath,
			Type:        typ,
			Description: description,
			Mutability:  mut,
			Default:     propMap["default"],
			Sensitive:   sens,
		}
		if defaults {
			s.RegisterSchema(field)
		} else {
			field.Default = nil
			s.RegisterSchemaIfAbsent(field)
		}
		if subProps, ok := propMap["properties"].(map[string]any); ok && len(subProps) > 0 {
			registerSchemaProps(s, fullPath, subProps, mut, defaults, depth+1)
		}
	}
}
