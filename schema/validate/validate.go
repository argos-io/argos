// Package validate checks an ir.Schema for structural correctness, route
// conflicts, HTTP GET idempotency invariants, and regex validity.
package validate

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/schema/ir"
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

	seenMsgs := make(map[string]bool)
	for _, m := range s.Messages {
		if seenMsgs[m.Name] {
			diags = append(diags, Diagnostic{
				Severity: "error",
				Code:     "DUPLICATE_MESSAGE",
				Path:     m.Name,
				Message:  fmt.Sprintf("duplicate message %q", m.Name),
			})
		}
		seenMsgs[m.Name] = true

		for _, f := range m.Fields {
			if f.Validate != nil && f.Validate.Pattern != "" {
				if _, err := regexp.Compile(f.Validate.Pattern); err != nil {
					diags = append(diags, Diagnostic{
						Severity:    "error",
						Code:        "INVALID_REGEX",
						Path:        m.Name + "." + f.Name,
						Message:     fmt.Sprintf("invalid validate pattern %q: %v", f.Validate.Pattern, err),
						Remediation: "Provide a valid RE2 regular expression for validate.pattern.",
					})
				}
			}
		}
	}

	seenRoutes := make(map[string]string)
	for _, svc := range s.Services {
		seenMethods := make(map[string]bool)
		for _, meth := range svc.Methods {
			opPath := svc.FullName + "/" + meth.Name
			if seenMethods[meth.Name] {
				diags = append(diags, Diagnostic{
					Severity: "error",
					Code:     "DUPLICATE_METHOD",
					Path:     opPath,
					Message:  fmt.Sprintf("duplicate RPC method %q", opPath),
				})
			}
			seenMethods[meth.Name] = true

			inMsg := s.FindMessage(meth.InputType)
			if inMsg == nil {
				diags = append(diags, Diagnostic{
					Severity:    "error",
					Code:        "UNKNOWN_INPUT_TYPE",
					Path:        opPath,
					Message:     fmt.Sprintf("input type %q not found", meth.InputType),
					Remediation: "Define the message in the same schema before referencing it.",
				})
			}
			if s.FindMessage(meth.OutputType) == nil {
				diags = append(diags, Diagnostic{
					Severity:    "error",
					Code:        "UNKNOWN_OUTPUT_TYPE",
					Path:        opPath,
					Message:     fmt.Sprintf("output type %q not found", meth.OutputType),
					Remediation: "Define the output message in the same schema before referencing it.",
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

				if inMsg != nil {
					for _, seg := range strings.Split(meth.HTTP.Path, "/") {
						if len(seg) >= 2 && seg[0] == '{' && seg[len(seg)-1] == '}' {
							pname := seg[1 : len(seg)-1]
							if !hasField(inMsg, pname) {
								diags = append(diags, Diagnostic{
									Severity:    "error",
									Code:        "MISSING_PATH_PARAM_FIELD",
									Path:        opPath,
									Message:     fmt.Sprintf("HTTP path placeholder {%s} has no matching field on %s", pname, inMsg.Name),
									Remediation: fmt.Sprintf("Add field %s to message %s.", pname, inMsg.Name),
								})
							}
						}
					}
				}
			}
		}
	}
	return diags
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

func normalizeTemplate(path string) string {
	segs := strings.Split(strings.Trim(path, "/"), "/")
	for i, s := range segs {
		if len(s) >= 2 && s[0] == '{' && s[len(s)-1] == '}' {
			segs[i] = "{}"
		}
	}
	return "/" + strings.Join(segs, "/")
}

func hasField(m *ir.MessageType, name string) bool {
	for _, f := range m.Fields {
		if f.Name == name || f.EffectiveJSONName() == name {
			return true
		}
	}
	return false
}
