// Package ir defines Argos's intermediate schema representation compiled from
// Proto3 or JSON Schema DSL frontends, projecting both Canonical contract.Documents
// and MCP Agent Tool Manifests.
package ir

import (
	"encoding/json"
	"sort"
	"strings"

	"github.com/argos-io/argos/core/contract"
)

// ValidateRule specifies zero-reflection field validation constraints.
type ValidateRule struct {
	Required bool     `json:"required,omitempty"`
	MinLen   *int     `json:"min_len,omitempty"`
	MaxLen   *int     `json:"max_len,omitempty"`
	Pattern  string   `json:"pattern,omitempty"`
	Min      *float64 `json:"min,omitempty"`
	Max      *float64 `json:"max,omitempty"`
	Enum     []string `json:"enum,omitempty"`
}

// EnumValue describes a single enum constant.
type EnumValue struct {
	Name   string `json:"name"`
	Number int32  `json:"number"`
}

// EnumType describes a DSL enum definition.
type EnumType struct {
	Name        string      `json:"name"`
	Description string      `json:"description,omitempty"`
	Values      []EnumValue `json:"values"`
}

// Field describes a message field in the schema.
type Field struct {
	Name          string               `json:"name"`
	JSONName      string               `json:"json_name,omitempty"`
	Number        int                  `json:"number"`
	Type          string               `json:"type"` // string, int32, int64, uint32, uint64, float, double, bool, bytes, or Message/Enum name
	Repeated      bool                 `json:"repeated,omitempty"`
	MapKeyType    string               `json:"map_key_type,omitempty"`
	MapValueType  string               `json:"map_value_type,omitempty"`
	Description   string               `json:"description,omitempty"`
	Example       string               `json:"example,omitempty"`
	Sensitive     bool                 `json:"sensitive,omitempty"`
	Validate      *ValidateRule        `json:"validate,omitempty"`
	HTTPSource    contract.ParamSource `json:"http_source,omitempty"`
	HTTPParamName string               `json:"http_param_name,omitempty"`
}

// MessageType describes a structured request, response, or nested message.
type MessageType struct {
	Name        string   `json:"name"`
	Description string   `json:"description,omitempty"`
	Fields      []*Field `json:"fields"`
}

// MethodDef describes an RPC/stream/event method inside a service.
type MethodDef struct {
	Name            string                   `json:"name"`
	InputType       string                   `json:"input_type"`
	OutputType      string                   `json:"output_type"`
	ClientStreaming bool                     `json:"client_streaming,omitempty"`
	ServerStreaming bool                     `json:"server_streaming,omitempty"`
	OneWay          bool                     `json:"one_way,omitempty"`
	Description     string                   `json:"description,omitempty"`
	Examples        []string                 `json:"examples,omitempty"`
	SideEffect      contract.SideEffect      `json:"side_effect,omitempty"`
	Idempotent      bool                     `json:"idempotent,omitempty"`
	HTTP            *contract.HTTPBinding    `json:"http,omitempty"`
	MQ              *contract.MQBinding      `json:"mq,omitempty"`
	Tool            contract.ToolAnnotations `json:"tool,omitempty"`
}

// ServiceDef groups RPC methods under a named service.
type ServiceDef struct {
	Name        string       `json:"name"`
	FullName    string       `json:"full_name"`
	Description string       `json:"description,omitempty"`
	Methods     []*MethodDef `json:"methods"`
}

// Schema is the parsed intermediate schema tree produced by any DSL frontend.
type Schema struct {
	Syntax    string         `json:"syntax,omitempty"`
	Package   string         `json:"package,omitempty"`
	GoPackage string         `json:"go_package,omitempty"`
	Enums     []*EnumType    `json:"enums,omitempty"`
	Messages  []*MessageType `json:"messages,omitempty"`
	Services  []*ServiceDef  `json:"services,omitempty"`
}

// FindMessage looks up a MessageType by simple or qualified name.
func (s *Schema) FindMessage(name string) *MessageType {
	if s == nil {
		return nil
	}
	trimmed := strings.TrimPrefix(name, s.Package+".")
	for _, m := range s.Messages {
		if m.Name == name || m.Name == trimmed {
			return m
		}
	}
	return nil
}

// FindEnum looks up an EnumType by simple or qualified name.
func (s *Schema) FindEnum(name string) *EnumType {
	if s == nil {
		return nil
	}
	trimmed := strings.TrimPrefix(name, s.Package+".")
	for _, e := range s.Enums {
		if e.Name == name || e.Name == trimmed {
			return e
		}
	}
	return nil
}

// ToContractDocument compiles Schema into a Canonical contract.Document.
func (s *Schema) ToContractDocument(version string) *contract.Document {
	if version == "" {
		version = "1.0.0"
	}
	doc := &contract.Document{Version: version}
	if s == nil {
		return doc
	}
	for _, svc := range s.Services {
		fullSvc := svc.FullName
		if fullSvc == "" {
			if s.Package != "" {
				fullSvc = s.Package + "." + svc.Name
			} else {
				fullSvc = svc.Name
			}
		}
		cs := &contract.Service{
			Name:        fullSvc,
			Description: svc.Description,
			Version:     version,
		}
		for _, m := range svc.Methods {
			pat := contract.PatternUnary
			switch {
			case m.OneWay:
				pat = contract.PatternOneWay
			case m.ClientStreaming && m.ServerStreaming:
				pat = contract.PatternBidiStream
			case m.ServerStreaming:
				pat = contract.PatternServerStream
			case m.ClientStreaming:
				pat = contract.PatternClientStream
			}

			inMsg := s.FindMessage(m.InputType)
			outMsg := s.FindMessage(m.OutputType)

			var httpBinding *contract.HTTPBinding
			if m.HTTP != nil {
				hb := *m.HTTP
				hb.Params = deriveHTTPParams(&hb, inMsg)
				httpBinding = &hb
			}

			op := &contract.Operation{
				Service:         fullSvc,
				Name:            m.Name,
				Description:     m.Description,
				Examples:        append([]string(nil), m.Examples...),
				Pattern:         pat,
				SideEffect:      m.SideEffect,
				Idempotent:      m.Idempotent,
				SensitiveFields: collectSensitiveFields(s, inMsg, outMsg),
				HTTP:            httpBinding,
				MQ:              m.MQ,
				Tool:            m.Tool,
				InputSchema:     s.MessageJSONSchema(inMsg),
				OutputSchema:    s.MessageJSONSchema(outMsg),
			}
			cs.Operations = append(cs.Operations, op)
		}
		doc.Services = append(doc.Services, cs)
	}
	return doc
}

// MessageJSONSchema exports a Draft 2020-12 JSON Schema for msg.
func (s *Schema) MessageJSONSchema(msg *MessageType) json.RawMessage {
	obj := s.messageSchemaMap(msg, make(map[string]bool))
	obj["$schema"] = "https://json-schema.org/draft/2020-12/schema"
	b, _ := json.Marshal(obj)
	return b
}

func (s *Schema) messageSchemaMap(msg *MessageType, visiting map[string]bool) map[string]any {
	props := make(map[string]any)
	var required []string
	if msg != nil && !visiting[msg.Name] {
		visiting[msg.Name] = true
		for _, f := range msg.Fields {
			jName := f.EffectiveJSONName()
			props[jName] = s.fieldSchema(f, visiting)
			if f.Validate != nil && f.Validate.Required {
				required = append(required, jName)
			}
		}
		delete(visiting, msg.Name)
	}
	out := map[string]any{
		"type":       "object",
		"properties": props,
	}
	if msg != nil && msg.Description != "" {
		out["description"] = msg.Description
	}
	if len(required) > 0 {
		out["required"] = required
	}
	return out
}

func (s *Schema) fieldSchema(f *Field, visiting map[string]bool) map[string]any {
	var base map[string]any
	if f.MapKeyType != "" {
		base = map[string]any{
			"type":                 "object",
			"additionalProperties": s.scalarOrMessageSchema(f.MapValueType, visiting),
		}
	} else if f.Repeated {
		base = map[string]any{
			"type":  "array",
			"items": s.scalarOrMessageSchema(f.Type, visiting),
		}
	} else {
		base = s.scalarOrMessageSchema(f.Type, visiting)
	}
	if f.Description != "" {
		base["description"] = f.Description
	}
	if f.Example != "" {
		base["examples"] = []string{f.Example}
	}
	if f.Sensitive {
		base["writeOnly"] = true
	}
	if f.Validate != nil {
		if f.Validate.MinLen != nil {
			base["minLength"] = *f.Validate.MinLen
		}
		if f.Validate.MaxLen != nil {
			base["maxLength"] = *f.Validate.MaxLen
		}
		if f.Validate.Pattern != "" {
			base["pattern"] = f.Validate.Pattern
		}
		if f.Validate.Min != nil {
			base["minimum"] = *f.Validate.Min
		}
		if f.Validate.Max != nil {
			base["maximum"] = *f.Validate.Max
		}
		if len(f.Validate.Enum) > 0 {
			base["enum"] = f.Validate.Enum
		}
	}
	return base
}

func (s *Schema) scalarOrMessageSchema(t string, visiting map[string]bool) map[string]any {
	switch t {
	case "string":
		return map[string]any{"type": "string"}
	case "int32", "sint32", "sfixed32", "uint32", "fixed32", "integer":
		return map[string]any{"type": "integer"}
	case "int64", "sint64", "sfixed64", "uint64", "fixed64":
		return map[string]any{"type": "integer"}
	case "float", "double", "number":
		return map[string]any{"type": "number"}
	case "bool", "boolean":
		return map[string]any{"type": "boolean"}
	case "bytes":
		return map[string]any{"type": "string", "contentEncoding": "base64"}
	default:
		if e := s.FindEnum(t); e != nil {
			vals := make([]string, 0, len(e.Values))
			for _, v := range e.Values {
				vals = append(vals, v.Name)
			}
			return map[string]any{"type": "string", "enum": vals}
		}
		if m := s.FindMessage(t); m != nil {
			return s.messageSchemaMap(m, visiting)
		}
		return map[string]any{"type": "object"}
	}
}

// EffectiveJSONName returns the JSON key name (defaults to field Name).
func (f *Field) EffectiveJSONName() string {
	if f.JSONName != "" {
		return f.JSONName
	}
	return f.Name
}

// ToolManifestEntry describes a single Agent Tool derived from Canonical IR.
type ToolManifestEntry struct {
	Name         string          `json:"name"`
	Service      string          `json:"service"`
	Method       string          `json:"method"`
	Title        string          `json:"title,omitempty"`
	Description  string          `json:"description,omitempty"`
	Examples     []string        `json:"examples,omitempty"`
	InputSchema  json.RawMessage `json:"inputSchema"`
	OutputSchema json.RawMessage `json:"outputSchema,omitempty"`
	Annotations  map[string]bool `json:"annotations"`
}

// ToolsManifest is the complete Agent-consumable manifest exported alongside Go stubs.
type ToolsManifest struct {
	SchemaVersion string              `json:"schema_version"`
	DocVersion    string              `json:"doc_version"`
	Tools         []ToolManifestEntry `json:"tools"`
}

// GenerateToolsManifest projects doc into deterministic MCP/Agent tool descriptors.
func GenerateToolsManifest(doc *contract.Document) ([]byte, error) {
	manifest := ToolsManifest{
		SchemaVersion: "argos.tools/v1",
		DocVersion:    doc.Version,
		Tools:         []ToolManifestEntry{},
	}
	for _, svc := range doc.Services {
		for _, op := range svc.Operations {
			if op == nil || !op.IsToolExposed() {
				continue
			}
			name := op.Tool.Name
			if name == "" {
				name = strings.ReplaceAll(op.FullMethod(), "/", ".")
			}
			inSchema := op.InputSchema
			if len(inSchema) == 0 {
				inSchema = json.RawMessage(`{"type":"object"}`)
			}
			manifest.Tools = append(manifest.Tools, ToolManifestEntry{
				Name:         name,
				Service:      op.Service,
				Method:       op.Name,
				Title:        op.Tool.Title,
				Description:  op.Description,
				Examples:     op.Examples,
				InputSchema:  inSchema,
				OutputSchema: op.OutputSchema,
				Annotations: map[string]bool{
					"readOnlyHint":    op.SideEffect == contract.SideEffectReadOnly,
					"destructiveHint": op.SideEffect == contract.SideEffectDestructive,
					"idempotentHint":  op.Idempotent,
				},
			})
		}
	}
	sort.Slice(manifest.Tools, func(i, j int) bool {
		return manifest.Tools[i].Name < manifest.Tools[j].Name
	})
	return json.MarshalIndent(manifest, "", "  ")
}

func deriveHTTPParams(hb *contract.HTTPBinding, inMsg *MessageType) []contract.ParamBinding {
	if len(hb.Params) > 0 {
		return hb.Params
	}
	var out []contract.ParamBinding
	pathVars := make(map[string]bool)
	for _, seg := range strings.Split(hb.Path, "/") {
		if len(seg) >= 2 && seg[0] == '{' && seg[len(seg)-1] == '}' {
			name := seg[1 : len(seg)-1]
			pathVars[name] = true
			fieldName := name
			if inMsg != nil {
				for _, f := range inMsg.Fields {
					if f.EffectiveJSONName() == name || f.Name == name {
						fieldName = f.Name
						break
					}
				}
			}
			out = append(out, contract.ParamBinding{
				Name:     name,
				Field:    fieldName,
				Source:   contract.ParamPath,
				Required: true,
			})
		}
	}
	if inMsg != nil {
		for _, f := range inMsg.Fields {
			jname := f.EffectiveJSONName()
			if pathVars[jname] || pathVars[f.Name] {
				continue
			}
			if f.HTTPSource != 0 {
				pname := f.HTTPParamName
				if pname == "" {
					pname = jname
				}
				out = append(out, contract.ParamBinding{
					Name:   pname,
					Field:  f.Name,
					Source: f.HTTPSource,
				})
			} else if strings.EqualFold(hb.Method, "GET") || strings.EqualFold(hb.Method, "DELETE") {
				out = append(out, contract.ParamBinding{
					Name:   jname,
					Field:  f.Name,
					Source: contract.ParamQuery,
				})
			}
		}
	}
	return out
}

func collectSensitiveFields(s *Schema, msgs ...*MessageType) []string {
	seen := make(map[string]struct{})
	var walk func(m *MessageType, visited map[string]bool)
	walk = func(m *MessageType, visited map[string]bool) {
		if m == nil || visited[m.Name] {
			return
		}
		visited[m.Name] = true
		for _, f := range m.Fields {
			if f.Sensitive {
				seen[f.EffectiveJSONName()] = struct{}{}
			}
			if nested := s.FindMessage(f.Type); nested != nil {
				walk(nested, visited)
			}
		}
	}
	for _, m := range msgs {
		walk(m, make(map[string]bool))
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
