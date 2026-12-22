// Package validate checks an ir.Schema for structural correctness, type resolution,
// validation rule sanity, MCP tool projection uniqueness, route conflicts, and HTTP invariants.
package validate

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/schema/ir"
)

const (
	minFieldNumber   = 1
	maxFieldNumber   = 536870911
	reservedFieldMin = 19000
	reservedFieldMax = 19999
)

// Diagnostic reports a single static contract validation issue.
type Diagnostic struct {
	Severity    string `json:"severity"` // "error" or "warning"
	Code        string `json:"code"`
	Path        string `json:"path"`
	Message     string `json:"message"`
	Remediation string `json:"remediation,omitempty"`
}

// Schema validates s and returns any discovered Diagnostics.
func Schema(s *ir.Schema) []Diagnostic {
	var diags []Diagnostic
	if s == nil {
		return []Diagnostic{{
			Severity: "error",
			Code:     "EMPTY_SCHEMA",
			Message:  "schema cannot be nil",
		}}
	}

	// 1. Validate Enums (uniqueness and value uniqueness).
	seenEnums := make(map[string]bool)
	for _, en := range s.Enums {
		if en == nil {
			continue
		}
		if seenEnums[en.Name] {
			diags = append(diags, Diagnostic{
				Severity:    "error",
				Code:        "DUPLICATE_ENUM",
				Path:        en.Name,
				Message:     fmt.Sprintf("duplicate enum %q", en.Name),
				Remediation: "Rename or remove the duplicate enum definition.",
			})
		}
		seenEnums[en.Name] = true

		seenVals := make(map[string]bool)
		for _, v := range en.Values {
			if seenVals[v.Name] {
				diags = append(diags, Diagnostic{
					Severity:    "error",
					Code:        "DUPLICATE_ENUM_VALUE",
					Path:        en.Name + "." + v.Name,
					Message:     fmt.Sprintf("duplicate enum value %q in %s", v.Name, en.Name),
					Remediation: "Use unique constant names within each enum.",
				})
			}
			seenVals[v.Name] = true
		}
	}

	// 2. Validate Messages (uniqueness, enum collisions, fields, types, and validation rules).
	seenMsgs := make(map[string]bool)
	for _, m := range s.Messages {
		if m == nil {
			continue
		}
		if seenMsgs[m.Name] {
			diags = append(diags, Diagnostic{
				Severity: "error",
				Code:     "DUPLICATE_MESSAGE",
				Path:     m.Name,
				Message:  fmt.Sprintf("duplicate message %q", m.Name),
			})
		}
		seenMsgs[m.Name] = true

		if seenEnums[m.Name] {
			diags = append(diags, Diagnostic{
				Severity:    "error",
				Code:        "TYPE_NAME_COLLISION",
				Path:        m.Name,
				Message:     fmt.Sprintf("message %q collides with enum of the same name", m.Name),
				Remediation: "Rename either the message or the enum so top-level/scoped type names are distinct.",
			})
		}

		seenFieldNames := make(map[string]bool)
		seenFieldNums := make(map[int]string)
		for _, f := range m.Fields {
			if f == nil {
				continue
			}
			fieldPath := m.Name + "." + f.Name
			if seenFieldNames[f.Name] {
				diags = append(diags, Diagnostic{
					Severity:    "error",
					Code:        "DUPLICATE_FIELD",
					Path:        fieldPath,
					Message:     fmt.Sprintf("duplicate field %q in message %s", f.Name, m.Name),
					Remediation: "Use unique field names within a message.",
				})
			}
			seenFieldNames[f.Name] = true

			if f.Number < 0 || f.Number > maxFieldNumber || (f.Number >= reservedFieldMin && f.Number <= reservedFieldMax) {
				diags = append(diags, Diagnostic{
					Severity:    "error",
					Code:        "INVALID_FIELD_NUMBER",
					Path:        fieldPath,
					Message:     fmt.Sprintf("field %q has invalid protobuf tag number %d", f.Name, f.Number),
					Remediation: "Use a tag number in [1, 536870911] outside reserved range [19000, 19999].",
				})
			} else if f.Number >= minFieldNumber {
				if prev, dup := seenFieldNums[f.Number]; dup {
					diags = append(diags, Diagnostic{
						Severity:    "error",
						Code:        "DUPLICATE_FIELD_NUMBER",
						Path:        fieldPath,
						Message:     fmt.Sprintf("field %q reuses field number %d already used by %q", f.Name, f.Number, prev),
						Remediation: "Assign a distinct tag number to each field in the message.",
					})
				} else {
					seenFieldNums[f.Number] = f.Name
				}
			}

			if f.MapKeyType != "" || f.Type == "map" {
				if !isValidMapKeyType(f.MapKeyType) {
					diags = append(diags, Diagnostic{
						Severity:    "error",
						Code:        "INVALID_MAP_KEY_TYPE",
						Path:        fieldPath,
						Message:     fmt.Sprintf("invalid map key type %q (must be string, bool, or integer scalar)", f.MapKeyType),
						Remediation: "Use string, bool, or an integer scalar type for map keys.",
					})
				}
				if !isKnownType(s, f.MapValueType) {
					diags = append(diags, Diagnostic{
						Severity:    "error",
						Code:        "UNKNOWN_FIELD_TYPE",
						Path:        fieldPath,
						Message:     fmt.Sprintf("unknown map value type %q", f.MapValueType),
						Remediation: "Use a built-in scalar or define the referenced message/enum in the schema.",
					})
				}
			} else if !isKnownType(s, f.Type) {
				diags = append(diags, Diagnostic{
					Severity:    "error",
					Code:        "UNKNOWN_FIELD_TYPE",
					Path:        fieldPath,
					Message:     fmt.Sprintf("unknown field type %q", f.Type),
					Remediation: "Use a built-in scalar or define the referenced message/enum in the schema.",
				})
			}

			if f.Validate != nil {
				diags = append(diags, validateFieldRules(fieldPath, f.Validate)...)
			}
		}
	}

	// 3. Validate Services, Methods, MCP Tool Projections, and HTTP Bindings.
	seenServices := make(map[string]bool)
	seenRoutes := make(map[string]string)
	seenTools := make(map[string]string)
	for _, svc := range s.Services {
		if svc == nil {
			continue
		}
		fullSvc := effectiveServiceFullName(s, svc)
		if seenServices[fullSvc] {
			diags = append(diags, Diagnostic{
				Severity:    "error",
				Code:        "DUPLICATE_SERVICE",
				Path:        fullSvc,
				Message:     fmt.Sprintf("duplicate service %q", fullSvc),
				Remediation: "Rename or merge duplicate service declarations.",
			})
		}
		seenServices[fullSvc] = true

		seenMethods := make(map[string]bool)
		for _, meth := range svc.Methods {
			if meth == nil {
				continue
			}
			opPath := fullSvc + "/" + meth.Name
			if seenMethods[meth.Name] {
				diags = append(diags, Diagnostic{
					Severity: "error",
					Code:     "DUPLICATE_METHOD",
					Path:     opPath,
					Message:  fmt.Sprintf("duplicate RPC method %q", opPath),
				})
			}
			seenMethods[meth.Name] = true

			if meth.OneWay && (meth.ClientStreaming || meth.ServerStreaming) {
				diags = append(diags, Diagnostic{
					Severity:    "error",
					Code:        "INVALID_METHOD_PATTERN",
					Path:        opPath,
					Message:     "one_way method cannot be combined with client or server streaming",
					Remediation: "Use either one_way unary delivery or streaming, not both.",
				})
			}

			inMsg := s.FindMessage(meth.InputType)
			inIsWKT := ir.IsMessageWKT(meth.InputType)
			if inMsg == nil && !inIsWKT {
				diags = append(diags, Diagnostic{
					Severity:    "error",
					Code:        "UNKNOWN_INPUT_TYPE",
					Path:        opPath,
					Message:     fmt.Sprintf("input type %q not found", meth.InputType),
					Remediation: "Define the message in the schema (or import it) before referencing it.",
				})
			}
			if s.FindMessage(meth.OutputType) == nil && !ir.IsMessageWKT(meth.OutputType) {
				diags = append(diags, Diagnostic{
					Severity:    "error",
					Code:        "UNKNOWN_OUTPUT_TYPE",
					Path:        opPath,
					Message:     fmt.Sprintf("output type %q not found", meth.OutputType),
					Remediation: "Define the output message in the schema (or import it) before referencing it.",
				})
			}

			if meth.SideEffect != "" &&
				meth.SideEffect != contract.SideEffectReadOnly &&
				meth.SideEffect != contract.SideEffectMutating &&
				meth.SideEffect != contract.SideEffectDestructive {
				diags = append(diags, Diagnostic{
					Severity:    "error",
					Code:        "INVALID_SIDE_EFFECT",
					Path:        opPath,
					Message:     fmt.Sprintf("invalid side_effect %q", meth.SideEffect),
					Remediation: "Use one of: read_only, mutating, destructive.",
				})
			}

			if meth.Tool.StreamMode != "" {
				if meth.Tool.StreamMode != "collect_last" && meth.Tool.StreamMode != "collect_array" {
					diags = append(diags, Diagnostic{
						Severity:    "error",
						Code:        "INVALID_TOOL_STREAM_MODE",
						Path:        opPath,
						Message:     fmt.Sprintf("invalid tool.stream_mode %q", meth.Tool.StreamMode),
						Remediation: "Use \"collect_last\" or \"collect_array\" on server-streaming methods, or leave empty.",
					})
				} else if !meth.ServerStreaming || meth.ClientStreaming || meth.OneWay {
					diags = append(diags, Diagnostic{
						Severity:    "error",
						Code:        "INVALID_TOOL_STREAM_MODE",
						Path:        opPath,
						Message:     fmt.Sprintf("tool.stream_mode %q is only supported on server_stream methods", meth.Tool.StreamMode),
						Remediation: "Remove tool.stream_mode or change the method to server streaming.",
					})
				}
			}
			if meth.Tool.MaxItems < 0 {
				diags = append(diags, Diagnostic{
					Severity:    "error",
					Code:        "INVALID_TOOL_MAX_ITEMS",
					Path:        opPath,
					Message:     fmt.Sprintf("tool.max_items (%d) must be >= 0", meth.Tool.MaxItems),
					Remediation: "Set tool.max_items to a non-negative integer.",
				})
			}

			if isMethodToolExposed(meth) {
				toolName := meth.Tool.Name
				if toolName == "" {
					toolName = fullSvc + "." + meth.Name
				}
				if prevOp, dup := seenTools[toolName]; dup {
					diags = append(diags, Diagnostic{
						Severity:    "error",
						Code:        "DUPLICATE_TOOL_NAME",
						Path:        opPath,
						Message:     fmt.Sprintf("projected MCP tool name %q collides with %s", toolName, prevOp),
						Remediation: "Assign a distinct option (argos.tool_name) or hide one method with (argos.tool_hidden) = true.",
					})
				} else {
					seenTools[toolName] = opPath
				}
			}

			if meth.HTTP != nil && meth.HTTP.Path != "" {
				verb := strings.ToUpper(meth.HTTP.Method)
				if verb == "GET" && !meth.Idempotent {
					diags = append(diags, Diagnostic{
						Severity:    "error",
						Code:        "HTTP_GET_NOT_IDEMPOTENT",
						Path:        opPath,
						Message:     "HTTP GET binding requires idempotent = true",
						Remediation: "Add `option (argos.idempotent) = true;` or change HTTP method to POST.",
					})
				}
				if verb == "GET" && meth.SideEffect == contract.SideEffectDestructive {
					diags = append(diags, Diagnostic{
						Severity: "error",
						Code:     "HTTP_GET_DESTRUCTIVE",
						Path:     opPath,
						Message:  "HTTP GET method cannot be marked destructive",
					})
				}

				normRoute := verb + " " + normalizeTemplate(meth.HTTP.Path)
				if prev, dup := seenRoutes[normRoute]; dup {
					diags = append(diags, Diagnostic{
						Severity:    "error",
						Code:        "HTTP_ROUTE_CONFLICT",
						Path:        opPath,
						Message:     fmt.Sprintf("HTTP route %q conflicts with %s", normRoute, prev),
						Remediation: "Disambiguate HTTP method or path template.",
					})
				} else {
					seenRoutes[normRoute] = opPath
				}

				seenPathParams := make(map[string]bool)
				for _, seg := range strings.Split(strings.Trim(meth.HTTP.Path, "/"), "/") {
					if seg == "" || !strings.ContainsAny(seg, "{}") {
						continue
					}
					if len(seg) < 2 || seg[0] != '{' || seg[len(seg)-1] != '}' {
						diags = append(diags, Diagnostic{
							Severity:    "error",
							Code:        "INVALID_HTTP_PATH",
							Path:        opPath,
							Message:     fmt.Sprintf("malformed HTTP path segment %q in %q", seg, meth.HTTP.Path),
							Remediation: "Place each `{param}` placeholder in its own `/`-delimited path segment.",
						})
						continue
					}
					pname := seg[1 : len(seg)-1]
					if strings.TrimSpace(pname) == "" || strings.TrimSpace(pname) != pname || strings.ContainsAny(pname, "{}") {
						diags = append(diags, Diagnostic{
							Severity:    "error",
							Code:        "INVALID_HTTP_PATH",
							Path:        opPath,
							Message:     fmt.Sprintf("invalid HTTP path placeholder %q in %q", seg, meth.HTTP.Path),
							Remediation: "Use a non-empty identifier inside `{param}`.",
						})
						continue
					}
					if seenPathParams[pname] {
						diags = append(diags, Diagnostic{
							Severity:    "error",
							Code:        "DUPLICATE_PATH_PARAM",
							Path:        opPath,
							Message:     fmt.Sprintf("duplicate HTTP path placeholder {%s} in %q", pname, meth.HTTP.Path),
							Remediation: "Use distinct placeholder names for each path segment.",
						})
						continue
					}
					seenPathParams[pname] = true

					if inMsg != nil {
						targetField := findPathParamField(meth.HTTP, inMsg, pname)
						if targetField == nil {
							diags = append(diags, Diagnostic{
								Severity:    "error",
								Code:        "MISSING_PATH_PARAM_FIELD",
								Path:        opPath,
								Message:     fmt.Sprintf("HTTP path placeholder {%s} has no matching field on %s", pname, inMsg.Name),
								Remediation: fmt.Sprintf("Add field %s to message %s.", pname, inMsg.Name),
							})
						} else if !isValidPathParamField(s, targetField) {
							diags = append(diags, Diagnostic{
								Severity:    "error",
								Code:        "INVALID_PATH_PARAM_FIELD",
								Path:        opPath,
								Message:     fmt.Sprintf("HTTP path placeholder {%s} targets non-scalar/enum field %s.%s", pname, inMsg.Name, targetField.Name),
								Remediation: "Bind HTTP path parameters only to singular scalar or enum fields (not repeated, map, bytes, or message fields).",
							})
						}
					} else if inIsWKT {
						diags = append(diags, Diagnostic{
							Severity:    "error",
							Code:        "MISSING_PATH_PARAM_FIELD",
							Path:        opPath,
							Message:     fmt.Sprintf("HTTP path placeholder {%s} has no matching field on %s", pname, meth.InputType),
							Remediation: "Use a custom request message containing a scalar/enum field for each HTTP path placeholder.",
						})
					}
				}
			}
		}
	}
	return diags
}

func validateFieldRules(fieldPath string, vr *ir.ValidateRule) []Diagnostic {
	var diags []Diagnostic
	if vr.Pattern != "" {
		if _, err := regexp.Compile(vr.Pattern); err != nil {
			diags = append(diags, Diagnostic{
				Severity:    "error",
				Code:        "INVALID_REGEX",
				Path:        fieldPath,
				Message:     fmt.Sprintf("invalid validate pattern %q: %v", vr.Pattern, err),
				Remediation: "Provide a valid RE2 regular expression for validate.pattern.",
			})
		}
	}
	if vr.MinLen != nil && *vr.MinLen < 0 {
		diags = append(diags, Diagnostic{
			Severity:    "error",
			Code:        "INVALID_VALIDATE_RULE",
			Path:        fieldPath,
			Message:     fmt.Sprintf("validate.min_len (%d) must be >= 0", *vr.MinLen),
			Remediation: "Set min_len to a non-negative integer.",
		})
	}
	if vr.MaxLen != nil && *vr.MaxLen < 0 {
		diags = append(diags, Diagnostic{
			Severity:    "error",
			Code:        "INVALID_VALIDATE_RULE",
			Path:        fieldPath,
			Message:     fmt.Sprintf("validate.max_len (%d) must be >= 0", *vr.MaxLen),
			Remediation: "Set max_len to a non-negative integer.",
		})
	}
	if vr.MinLen != nil && vr.MaxLen != nil && *vr.MinLen >= 0 && *vr.MaxLen >= 0 && *vr.MinLen > *vr.MaxLen {
		diags = append(diags, Diagnostic{
			Severity:    "error",
			Code:        "INVALID_VALIDATE_RULE",
			Path:        fieldPath,
			Message:     fmt.Sprintf("validate.min_len (%d) cannot exceed validate.max_len (%d)", *vr.MinLen, *vr.MaxLen),
			Remediation: "Ensure min_len <= max_len.",
		})
	}
	if vr.MinItems != nil && *vr.MinItems < 0 {
		diags = append(diags, Diagnostic{
			Severity:    "error",
			Code:        "INVALID_VALIDATE_RULE",
			Path:        fieldPath,
			Message:     fmt.Sprintf("validate.min_items (%d) must be >= 0", *vr.MinItems),
			Remediation: "Set min_items to a non-negative integer.",
		})
	}
	if vr.MaxItems != nil && *vr.MaxItems < 0 {
		diags = append(diags, Diagnostic{
			Severity:    "error",
			Code:        "INVALID_VALIDATE_RULE",
			Path:        fieldPath,
			Message:     fmt.Sprintf("validate.max_items (%d) must be >= 0", *vr.MaxItems),
			Remediation: "Set max_items to a non-negative integer.",
		})
	}
	if vr.MinItems != nil && vr.MaxItems != nil && *vr.MinItems >= 0 && *vr.MaxItems >= 0 && *vr.MinItems > *vr.MaxItems {
		diags = append(diags, Diagnostic{
			Severity:    "error",
			Code:        "INVALID_VALIDATE_RULE",
			Path:        fieldPath,
			Message:     fmt.Sprintf("validate.min_items (%d) cannot exceed validate.max_items (%d)", *vr.MinItems, *vr.MaxItems),
			Remediation: "Ensure min_items <= max_items.",
		})
	}
	hasMin := vr.Min != nil || vr.MinInt != nil || vr.MinUint != nil
	hasMax := vr.Max != nil || vr.MaxInt != nil || vr.MaxUint != nil
	if hasMin && hasMax {
		minExceedsMax := false
		switch {
		case vr.MinInt != nil && vr.MaxInt != nil:
			minExceedsMax = *vr.MinInt > *vr.MaxInt
		case vr.MinUint != nil && vr.MaxUint != nil:
			minExceedsMax = *vr.MinUint > *vr.MaxUint
		case vr.MinInt != nil && vr.MaxUint != nil:
			if *vr.MinInt >= 0 {
				minExceedsMax = uint64(*vr.MinInt) > *vr.MaxUint
			}
		case vr.MinUint != nil && vr.MaxInt != nil:
			if *vr.MaxInt < 0 {
				minExceedsMax = true
			} else {
				minExceedsMax = *vr.MinUint > uint64(*vr.MaxInt)
			}
		case vr.Min != nil && vr.Max != nil:
			minExceedsMax = *vr.Min > *vr.Max
		}
		if minExceedsMax {
			diags = append(diags, Diagnostic{
				Severity:    "error",
				Code:        "INVALID_VALIDATE_RULE",
				Path:        fieldPath,
				Message:     fmt.Sprintf("validate.min (%s) cannot exceed validate.max (%s)", formatRuleBound(vr.Min, vr.MinInt, vr.MinUint), formatRuleBound(vr.Max, vr.MaxInt, vr.MaxUint)),
				Remediation: "Ensure min <= max.",
			})
		}
	}
	if vr.Items != nil {
		diags = append(diags, validateFieldRules(fieldPath+".items", vr.Items)...)
	}
	return diags
}

func formatRuleBound(f *float64, i *int64, u *uint64) string {
	switch {
	case u != nil:
		return fmt.Sprintf("%d", *u)
	case i != nil:
		return fmt.Sprintf("%d", *i)
	case f != nil:
		return fmt.Sprintf("%v", *f)
	default:
		return ""
	}
}

// HasErrors returns true if any diagnostic has Severity == "error".
func HasErrors(diags []Diagnostic) bool {
	for _, d := range diags {
		if d.Severity == "error" {
			return true
		}
	}
	return false
}

func effectiveServiceFullName(s *ir.Schema, svc *ir.ServiceDef) string {
	if svc.FullName != "" {
		return svc.FullName
	}
	if s.Package != "" {
		return s.Package + "." + svc.Name
	}
	return svc.Name
}

func isMethodToolExposed(m *ir.MethodDef) bool {
	if m == nil || m.Tool.Hidden {
		return false
	}
	if m.Tool.Exposed != nil {
		return *m.Tool.Exposed
	}
	if m.ServerStreaming && !m.ClientStreaming && !m.OneWay {
		return m.Tool.StreamMode == "collect_last" || m.Tool.StreamMode == "collect_array"
	}
	return !m.OneWay && !m.ClientStreaming && !m.ServerStreaming
}

func isScalarType(t string) bool {
	switch t {
	case "string",
		"int32", "sint32", "sfixed32", "integer",
		"int64", "sint64", "sfixed64",
		"uint32", "fixed32",
		"uint64", "fixed64",
		"float", "double", "number",
		"bool", "boolean",
		"bytes":
		return true
	default:
		return false
	}
}

func isValidMapKeyType(t string) bool {
	switch t {
	case "string",
		"bool", "boolean",
		"int32", "sint32", "sfixed32", "integer",
		"int64", "sint64", "sfixed64",
		"uint32", "fixed32",
		"uint64", "fixed64":
		return true
	default:
		return false
	}
}

func isKnownType(s *ir.Schema, t string) bool {
	if t == "" {
		return false
	}
	return isScalarType(t) || ir.IsWKT(t) || s.FindMessage(t) != nil || s.FindEnum(t) != nil
}

func isBindablePathScalar(t string) bool {
	switch t {
	case "string",
		"bool", "boolean",
		"int32", "sint32", "sfixed32", "integer",
		"int64", "sint64", "sfixed64",
		"uint32", "fixed32",
		"uint64", "fixed64",
		"float", "double", "number":
		return true
	default:
		return false
	}
}

func isValidPathParamField(s *ir.Schema, f *ir.Field) bool {
	if f == nil || f.Repeated || f.MapKeyType != "" || f.Type == "map" || f.Type == "bytes" {
		return false
	}
	return isBindablePathScalar(f.Type) || s.FindEnum(f.Type) != nil
}

func findPathParamField(hb *contract.HTTPBinding, m *ir.MessageType, pname string) *ir.Field {
	if m == nil {
		return nil
	}
	target := pname
	if hb != nil {
		for _, pb := range hb.Params {
			if (pb.Source == 0 || pb.Source == contract.ParamPath) && pb.Name == pname && pb.Field != "" {
				target = pb.Field
				break
			}
		}
	}
	for _, f := range m.Fields {
		if f == nil {
			continue
		}
		if f.Name == target || f.EffectiveJSONName() == target || (f.HTTPParamName != "" && f.HTTPParamName == pname) {
			return f
		}
	}
	return nil
}

func normalizeTemplate(path string) string {
	segs := strings.Split(strings.Trim(path, "/"), "/")
	for i, s := range segs {
		if len(s) >= 2 && s[0] == '{' && s[len(s)-1] == '}' {
			segs[i] = "{}"
		}
	}
	return "/" + strings.Join(segs, "/")
}
