// Package codegen generates deterministic, zero-reflection Go stubs (Server, Client,
// Mock, ParamBinder, Validator, ContractDocument) and Agent ToolsManifest files from ir.Schema.
package codegen

import (
	"bytes"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"unicode"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/schema/ir"
)

// Options configures code generation.
type Options struct {
	PackageName   string
	BaseName      string
	DocVersion    string
	ExternalTypes bool
}

// Output holds the generated Go source and Agent Tool Manifest bytes.
type Output struct {
	GoFilename       string
	GoCode           []byte
	ManifestFilename string
	ToolsManifest    []byte
}

// Generate produces formatted Go stubs and Agent ToolsManifest from s.
func Generate(s *ir.Schema, opts Options) (*Output, error) {
	if s == nil {
		return nil, errors.New(errors.CodeInvalidArgument, "schema cannot be nil")
	}
	pkgName := sanitizePkgName(opts.PackageName)
	if pkgName == "" {
		pkgName = pkgNameFromGoPackage(s.GoPackage)
	}
	if pkgName == "" {
		pkgName = sanitizePkgName(s.Package)
	}
	if pkgName == "" {
		pkgName = "gen"
	}

	base := opts.BaseName
	if base == "" {
		base = "argos"
	}
	docVer := opts.DocVersion
	if docVer == "" {
		docVer = "1.0.0"
	}

	doc := s.ToContractDocument(docVer)
	manifestBytes, err := ir.GenerateToolsManifest(doc)
	if err != nil {
		return nil, err
	}

	goBytes, err := generateGoSource(s, doc, pkgName, opts.ExternalTypes)
	if err != nil {
		return nil, err
	}

	return &Output{
		GoFilename:       base + "_argos.gen.go",
		GoCode:           goBytes,
		ManifestFilename: base + ".tools.manifest.json",
		ToolsManifest:    manifestBytes,
	}, nil
}

// CheckUpToDate verifies whether the files in outDir match out byte-for-byte.
func CheckUpToDate(outDir string, out *Output) error {
	goPath := filepath.Join(outDir, out.GoFilename)
	curGo, err := os.ReadFile(goPath)
	if err != nil || !bytes.Equal(curGo, out.GoCode) {
		return errors.Newf(errors.CodeFailedPrecondition, "generated Go file %s is out of date", goPath).
			WithRemediation("Run `argos gen` to regenerate up-to-date artifacts.")
	}
	manPath := filepath.Join(outDir, out.ManifestFilename)
	curMan, err := os.ReadFile(manPath)
	if err != nil || !bytes.Equal(bytes.TrimSpace(curMan), bytes.TrimSpace(out.ToolsManifest)) {
		return errors.Newf(errors.CodeFailedPrecondition, "generated tools manifest %s is out of date", manPath).
			WithRemediation("Run `argos gen` to regenerate up-to-date artifacts.")
	}
	return nil
}

func generateGoSource(s *ir.Schema, doc *contract.Document, pkgName string, externalTypes bool) ([]byte, error) {
	var body bytes.Buffer
	extPkgs := newExtPkgResolver(s, pkgName, externalTypes)

	// Emit Enums (skipped when external types from protoc-gen-go are used)
	if !externalTypes {
		seenEnumGo := make(map[string]bool, len(s.Enums))
		for _, en := range s.Enums {
			if en == nil {
				continue
			}
			enGo := ident(stripPkg(s, en.Name), false)
			if seenEnumGo[enGo] {
				continue
			}
			seenEnumGo[enGo] = true
			if en.Description != "" {
				fmt.Fprintf(&body, "// %s %s\n", enGo, cleanComment(en.Description))
			}
			fmt.Fprintf(&body, "type %s string\n\n", enGo)
			if len(en.Values) > 0 {
				fmt.Fprintf(&body, "const (\n")
				for _, v := range en.Values {
					fmt.Fprintf(&body, "\t%s_%s %s = %q\n", enGo, goIdent(v.Name), enGo, v.Name)
				}
				fmt.Fprintf(&body, ")\n\n")
			}
		}
	}

	// Synthesize zero-dependency Empty struct when google.protobuf.Empty is referenced in stdlib mode.
	if !externalTypes && schemaReferencesEmptyWKT(s) && !hasLocalEmptyGoType(s) {
		fmt.Fprintf(&body, "// Empty represents google.protobuf.Empty.\n")
		fmt.Fprintf(&body, "type Empty struct{}\n\n")
		fmt.Fprintf(&body, "func (m *Empty) Validate() error {\n")
		fmt.Fprintf(&body, "\tif m == nil {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q)\n\t}\n", "Empty cannot be nil")
		fmt.Fprintf(&body, "\treturn nil\n}\n\n")
		fmt.Fprintf(&body, "var _ codec.ParamBinder = (*Empty)(nil)\n\n")
		fmt.Fprintf(&body, "func (m *Empty) BindParam(_ contract.ParamSource, _ string, _ []string) error {\n")
		fmt.Fprintf(&body, "\treturn nil\n}\n\n")
	}

	// Emit Messages, zero-reflection Validate(), and zero-reflection BindParam()
	seenMsgGo := make(map[string]bool, len(s.Messages))
	for _, m := range s.Messages {
		if m == nil {
			continue
		}
		if externalTypes && extPkgs.isExternalMessage(m) {
			continue
		}
		mGo := extPkgs.localMessageIdent(s, m, externalTypes)
		if seenMsgGo[mGo] {
			continue
		}
		seenMsgGo[mGo] = true
		fieldNames := computeFieldGoNames(m, externalTypes)

		if !externalTypes {
			if m.Description != "" {
				fmt.Fprintf(&body, "// %s %s\n", mGo, cleanComment(m.Description))
			}
			fmt.Fprintf(&body, "type %s struct {\n", mGo)
			for _, f := range m.Fields {
				if f == nil {
					continue
				}
				fGo := fieldNames[f]
				tGo := goFieldType(s, f, false, extPkgs)
				fmt.Fprintf(&body, "\t%s %s `json:\"%s,omitempty\"`\n", fGo, tGo, f.EffectiveJSONName())
			}
			fmt.Fprintf(&body, "}\n\n")
		}

		// Precompiled regex variables
		for _, f := range m.Fields {
			if f == nil {
				continue
			}
			effType := effectiveScalarFieldType(f.Type, externalTypes)
			if f.Validate != nil && f.Validate.Pattern != "" && effType == "string" && !f.Repeated && f.MapKeyType == "" {
				fmt.Fprintf(&body, "var %s_%s_pattern = regexp.MustCompile(%q)\n\n",
					lowerFirst(mGo), fieldNames[f], f.Validate.Pattern)
			}
		}

		// Zero-reflection Validate()
		fmt.Fprintf(&body, "func (m *%s) Validate() error {\n", mGo)
		fmt.Fprintf(&body, "\tif m == nil {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q)\n\t}\n", mGo+" cannot be nil")
		for _, f := range m.Fields {
			if f == nil {
				continue
			}
			emitFieldValidation(&body, s, mGo, f, fieldNames[f], externalTypes, extPkgs)
		}
		fmt.Fprintf(&body, "\treturn nil\n}\n\n")

		// Zero-reflection BindParam() implementing codec.ParamBinder
		extraAliases := collectHTTPParamAliases(s, m)
		usedCases := make(map[string]bool)
		fmt.Fprintf(&body, "var _ codec.ParamBinder = (*%s)(nil)\n\n", mGo)
		fmt.Fprintf(&body, "func (m *%s) BindParam(_ contract.ParamSource, name string, values []string) error {\n", mGo)
		fmt.Fprintf(&body, "\tif m == nil || len(values) == 0 {\n\t\treturn nil\n\t}\n")
		fmt.Fprintf(&body, "\tswitch strings.ToLower(name) {\n")
		for _, f := range m.Fields {
			if f == nil {
				continue
			}
			emitFieldBinding(&body, s, f, fieldNames[f], extraAliases[f], usedCases, externalTypes, extPkgs)
		}
		fmt.Fprintf(&body, "\t}\n\treturn nil\n}\n\n")
	}

	// Emit Services, Servers, Clients, Mocks
	for _, svc := range s.Services {
		if svc == nil {
			continue
		}
		svcGo := ident(stripPkg(s, svc.Name), externalTypes)
		emitService(&body, s, svc, svcGo, externalTypes, extPkgs)
	}

	// Emit embedded ContractDocument()
	docJSON, err := json.Marshal(doc)
	if err != nil {
		return nil, err
	}
	fmt.Fprintf(&body, "const rawContractDocJSON = %q\n\n", string(docJSON))
	fmt.Fprintf(&body, "// ContractDocument returns the compiled Canonical IR for this schema.\n")
	fmt.Fprintf(&body, "func ContractDocument() *contract.Document {\n")
	fmt.Fprintf(&body, "\tvar doc contract.Document\n")
	fmt.Fprintf(&body, "\t_ = json.Unmarshal([]byte(rawContractDocJSON), &doc)\n")
	fmt.Fprintf(&body, "\treturn &doc\n}\n")

	// Assemble final header + imports. Imports are derived from the package
	// selectors actually present in the generated AST (never from raw text), so
	// comments, user descriptions and the embedded contract JSON literal cannot
	// add unused imports or hide a required one.
	used, err := usedPackageSelectors(body.Bytes())
	if err != nil {
		return body.Bytes(), errors.Wrap(errors.CodeInternal, "generated Go code failed to parse", err)
	}
	var hdr bytes.Buffer
	fmt.Fprintf(&hdr, "// Code generated by argos gen. DO NOT EDIT.\n\n")
	fmt.Fprintf(&hdr, "package %s\n\nimport (\n", pkgName)
	for _, imp := range generatedStdImports {
		if used[imp.name] {
			fmt.Fprintf(&hdr, "\t%q\n", imp.path)
		}
	}
	hdr.WriteString("\n")
	for _, imp := range generatedArgosImports {
		if used[imp.name] {
			fmt.Fprintf(&hdr, "\t%q\n", imp.path)
		}
	}
	if externalTypes {
		var thirdParty bytes.Buffer
		for _, imp := range wktImports() {
			if used[imp.name] {
				fmt.Fprintf(&thirdParty, "\t%q\n", imp.path)
			}
		}
		for _, imp := range extPkgs.imports() {
			if used[imp.alias] {
				if imp.explicitAlias {
					fmt.Fprintf(&thirdParty, "\t%s %q\n", imp.alias, imp.path)
				} else {
					fmt.Fprintf(&thirdParty, "\t%q\n", imp.path)
				}
			}
		}
		if thirdParty.Len() > 0 {
			hdr.WriteString("\n")
			hdr.Write(thirdParty.Bytes())
		}
	}
	hdr.WriteString(")\n\n")
	hdr.Write(body.Bytes())

	formatted, err := format.Source(hdr.Bytes())
	if err != nil {
		return hdr.Bytes(), errors.Wrap(errors.CodeInternal, "generated Go code failed gofmt", err)
	}
	return formatted, nil
}

type generatedImport struct {
	name string
	path string
}

// generatedStdImports and generatedArgosImports list every package generated
// code may reference, in deterministic (sorted) emission order.
var (
	generatedStdImports = []generatedImport{
		{"context", "context"},
		{"json", "encoding/json"},
		{"fmt", "fmt"},
		{"regexp", "regexp"},
		{"strconv", "strconv"},
		{"strings", "strings"},
		{"utf8", "unicode/utf8"},
	}
	generatedArgosImports = []generatedImport{
		{"client", "github.com/argos-io/argos/core/client"},
		{"codec", "github.com/argos-io/argos/core/codec"},
		{"contract", "github.com/argos-io/argos/core/contract"},
		{"errors", "github.com/argos-io/argos/core/errors"},
		{"message", "github.com/argos-io/argos/core/message"},
		{"pipeline", "github.com/argos-io/argos/core/pipeline"},
		{"server", "github.com/argos-io/argos/core/server"},
	}
)

func wktImports() []generatedImport {
	return []generatedImport{
		{"anypb", "google.golang.org/protobuf/types/known/anypb"},
		{"durationpb", "google.golang.org/protobuf/types/known/durationpb"},
		{"emptypb", "google.golang.org/protobuf/types/known/emptypb"},
		{"fieldmaskpb", "google.golang.org/protobuf/types/known/fieldmaskpb"},
		{"structpb", "google.golang.org/protobuf/types/known/structpb"},
		{"timestamppb", "google.golang.org/protobuf/types/known/timestamppb"},
		{"wrapperspb", "google.golang.org/protobuf/types/known/wrapperspb"},
	}
}

// usedPackageSelectors parses the generated declarations and returns the set of
// identifiers used as the left operand of a selector expression (pkg.Name).
// Generated local identifiers never collide with the package names above.
func usedPackageSelectors(body []byte) (map[string]bool, error) {
	src := append([]byte("package gen\n\n"), body...)
	f, err := parser.ParseFile(token.NewFileSet(), "gen.go", src, parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	used := make(map[string]bool)
	ast.Inspect(f, func(n ast.Node) bool {
		if sel, ok := n.(*ast.SelectorExpr); ok {
			if id, ok := sel.X.(*ast.Ident); ok {
				used[id.Name] = true
			}
		}
		return true
	})
	return used, nil
}

// computeFieldGoNames maps each field of m to its Go struct field identifier,
// preventing struct field vs method name collisions (Validate / BindParam) and
// duplicate sanitized field identifiers when emitting internal structs.
func computeFieldGoNames(m *ir.MessageType, externalTypes bool) map[*ir.Field]string {
	out := make(map[*ir.Field]string, len(m.Fields))
	taken := map[string]bool{
		"Validate":  true,
		"BindParam": true,
	}
	for _, f := range m.Fields {
		if f == nil {
			continue
		}
		cand := ident(f.Name, externalTypes)
		if !externalTypes {
			for taken[cand] {
				cand += "_"
			}
			taken[cand] = true
		}
		out[f] = cand
	}
	return out
}

// collectHTTPParamAliases gathers wire parameter names from MethodDef.HTTP.Params
// across all methods using m as their input message.
func collectHTTPParamAliases(s *ir.Schema, m *ir.MessageType) map[*ir.Field][]string {
	out := make(map[*ir.Field][]string)
	for _, svc := range s.Services {
		if svc == nil {
			continue
		}
		for _, meth := range svc.Methods {
			if meth == nil || meth.HTTP == nil || len(meth.HTTP.Params) == 0 {
				continue
			}
			if s.FindMessage(meth.InputType) != m {
				continue
			}
			for _, pb := range meth.HTTP.Params {
				if pb.Name == "" || pb.Field == "" {
					continue
				}
				for _, f := range m.Fields {
					if f == nil {
						continue
					}
					if f.Name == pb.Field || f.EffectiveJSONName() == pb.Field {
						out[f] = append(out[f], strings.ToLower(pb.Name))
						break
					}
				}
			}
		}
	}
	return out
}

func emitFieldValidation(b *bytes.Buffer, s *ir.Schema, mGo string, f *ir.Field, fGo string, externalTypes bool, extPkgs *extPkgResolver) {
	jName := f.EffectiveJSONName()
	vr := f.Validate
	effType := effectiveScalarFieldType(f.Type, externalTypes)
	wkt, isWKT := ir.LookupWKT(f.Type)

	if vr != nil {
		if vr.Required {
			switch {
			case f.Repeated || effType == "bytes" || f.MapKeyType != "":
				fmt.Fprintf(b, "\tif len(m.%s) == 0 {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
					fGo, jName+" is required", "Provide a non-empty value for "+jName+".")
			case !externalTypes && isWKT && wkt.StdlibLenRequired:
				fmt.Fprintf(b, "\tif len(m.%s) == 0 {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
					fGo, jName+" is required", "Provide a non-empty value for "+jName+".")
			case !externalTypes && isWKT && wkt.StdlibNilRequired:
				fmt.Fprintf(b, "\tif m.%s == nil {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
					fGo, jName+" is required", "Provide a value for "+jName+".")
			case effType == "string":
				fmt.Fprintf(b, "\tif strings.TrimSpace(m.%s) == \"\" {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
					fGo, jName+" is required", "Provide a non-empty string for "+jName+".")
			case isNumericType(effType):
				fmt.Fprintf(b, "\tif m.%s == 0 {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
					fGo, jName+" is required", "Provide a non-zero number for "+jName+".")
			case s.FindEnum(f.Type) != nil:
				// Generated enums are string-typed; protoc-gen-go enums are int32-typed
				// where the zero value is the conventional *_UNSPECIFIED sentinel.
				zero := `""`
				if externalTypes {
					zero = "0"
				}
				fmt.Fprintf(b, "\tif m.%s == %s {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
					fGo, zero, jName+" is required", "Provide a valid enum value for "+jName+".")
			case externalTypes && isWKT:
				if wkt.IsMessage {
					fmt.Fprintf(b, "\tif m.%s == nil {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
						fGo, jName+" is required", "Provide a value for "+jName+".")
				}
			case !isNumericOrBool(effType):
				// Message references are emitted as pointers in both modes.
				fmt.Fprintf(b, "\tif m.%s == nil {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
					fGo, jName+" is required", "Provide a value for "+jName+".")
			}
		}

		if effType == "string" && !f.Repeated && f.MapKeyType == "" {
			if vr.MinLen != nil {
				if vr.Required {
					fmt.Fprintf(b, "\tif utf8.RuneCountInString(m.%s) < %d {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
						fGo, *vr.MinLen, fmt.Sprintf("%s length must be >= %d", jName, *vr.MinLen), fmt.Sprintf("Set %s with at least %d characters.", jName, *vr.MinLen))
				} else {
					fmt.Fprintf(b, "\tif m.%s != \"\" && utf8.RuneCountInString(m.%s) < %d {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
						fGo, fGo, *vr.MinLen, fmt.Sprintf("%s length must be >= %d", jName, *vr.MinLen), fmt.Sprintf("Set %s with at least %d characters.", jName, *vr.MinLen))
				}
			}
			if vr.MaxLen != nil {
				fmt.Fprintf(b, "\tif utf8.RuneCountInString(m.%s) > %d {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
					fGo, *vr.MaxLen, fmt.Sprintf("%s length must be <= %d", jName, *vr.MaxLen), fmt.Sprintf("Shorten %s to at most %d characters.", jName, *vr.MaxLen))
			}
			if vr.Pattern != "" {
				fmt.Fprintf(b, "\tif m.%s != \"\" && !%s_%s_pattern.MatchString(m.%s) {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
					fGo, lowerFirst(mGo), fGo, fGo, fmt.Sprintf("%s failed pattern validation", jName), fmt.Sprintf("Ensure %s matches regex %s.", jName, vr.Pattern))
			}
		}

		if len(vr.Enum) > 0 && f.MapKeyType == "" {
			emitEnumRuleValidation(b, s, f, effType, fGo, jName, vr, externalTypes, extPkgs)
		}

		if isNumericType(effType) && !f.Repeated && f.MapKeyType == "" {
			emitNumericBoundsValidation(b, effType, fGo, jName, vr)
		}
	}

	// Recursive .Validate() on nested messages, message slices, and map message values.
	// Built-in non-Empty WKTs (and externalTypes WKTs like timestamppb.Timestamp / emptypb.Empty)
	// do not define an Argos .Validate() method and are skipped cleanly.
	if f.MapKeyType != "" {
		switch messageValidationMode(s, f.MapValueType, externalTypes, extPkgs) {
		case valModeDirect:
			fmt.Fprintf(b, "\tfor _, v := range m.%s {\n\t\tif v != nil {\n\t\t\tif err := v.Validate(); err != nil {\n\t\t\t\treturn err\n\t\t\t}\n\t\t}\n\t}\n", fGo)
		case valModeOptionalInterface:
			fmt.Fprintf(b, "\tfor _, v := range m.%s {\n\t\tif v != nil {\n\t\t\tif val, ok := any(v).(interface{ Validate() error }); ok {\n\t\t\t\tif err := val.Validate(); err != nil {\n\t\t\t\t\treturn err\n\t\t\t\t}\n\t\t\t}\n\t\t}\n\t}\n", fGo)
		}
	} else {
		switch messageValidationMode(s, f.Type, externalTypes, extPkgs) {
		case valModeDirect:
			if f.Repeated {
				fmt.Fprintf(b, "\tfor i := range m.%s {\n\t\tif m.%s[i] != nil {\n\t\t\tif err := m.%s[i].Validate(); err != nil {\n\t\t\t\treturn err\n\t\t\t}\n\t\t}\n\t}\n", fGo, fGo, fGo)
			} else {
				fmt.Fprintf(b, "\tif m.%s != nil {\n\t\tif err := m.%s.Validate(); err != nil {\n\t\t\treturn err\n\t\t}\n\t}\n", fGo, fGo)
			}
		case valModeOptionalInterface:
			if f.Repeated {
				fmt.Fprintf(b, "\tfor i := range m.%s {\n\t\tif m.%s[i] != nil {\n\t\t\tif val, ok := any(m.%s[i]).(interface{ Validate() error }); ok {\n\t\t\t\tif err := val.Validate(); err != nil {\n\t\t\t\t\treturn err\n\t\t\t\t}\n\t\t\t}\n\t\t}\n\t}\n", fGo, fGo, fGo)
			} else {
				fmt.Fprintf(b, "\tif m.%s != nil {\n\t\tif val, ok := any(m.%s).(interface{ Validate() error }); ok {\n\t\t\tif err := val.Validate(); err != nil {\n\t\t\t\treturn err\n\t\t\t}\n\t\t}\n\t}\n", fGo, fGo)
			}
		}
	}
}

func emitEnumRuleValidation(b *bytes.Buffer, s *ir.Schema, f *ir.Field, effType, fGo, jName string, vr *ir.ValidateRule, externalTypes bool, extPkgs *extPkgResolver) {
	allowedMsg := fmt.Sprintf("%s must be one of [%s]", jName, strings.Join(vr.Enum, ", "))
	remed := fmt.Sprintf("Set %s to one of: %s.", jName, strings.Join(vr.Enum, ", "))

	if effType == "string" {
		cases := uniqueQuotedStrings(vr.Enum)
		if len(cases) == 0 {
			return
		}
		caseExpr := strings.Join(cases, ", ")
		if f.Repeated {
			fmt.Fprintf(b, "\tfor _, v := range m.%s {\n\t\tswitch v {\n\t\tcase %s:\n\t\tdefault:\n\t\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t\t}\n\t}\n",
				fGo, caseExpr, allowedMsg, remed)
		} else {
			fmt.Fprintf(b, "\tif m.%s != \"\" {\n\t\tswitch m.%s {\n\t\tcase %s:\n\t\tdefault:\n\t\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t\t}\n\t}\n",
				fGo, fGo, caseExpr, allowedMsg, remed)
		}
		return
	}

	if en := s.FindEnum(f.Type); en != nil {
		enGo := extPkgs.enumTypeRef(s, en, externalTypes)
		if !externalTypes {
			seen := make(map[string]bool)
			var cases []string
			for _, val := range vr.Enum {
				if !seen[val] {
					seen[val] = true
					cases = append(cases, fmt.Sprintf("%s(%q)", enGo, val))
				}
			}
			if len(cases) == 0 {
				return
			}
			caseExpr := strings.Join(cases, ", ")
			if f.Repeated {
				fmt.Fprintf(b, "\tfor _, v := range m.%s {\n\t\tswitch v {\n\t\tcase %s:\n\t\tdefault:\n\t\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t\t}\n\t}\n",
					fGo, caseExpr, allowedMsg, remed)
			} else {
				fmt.Fprintf(b, "\tif m.%s != \"\" {\n\t\tswitch m.%s {\n\t\tcase %s:\n\t\tdefault:\n\t\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t\t}\n\t}\n",
					fGo, fGo, caseExpr, allowedMsg, remed)
			}
			return
		}

		// externalTypes: protoc-gen-go enums are int32-typed with <Enum>_value map.
		numByName := make(map[string]int32, len(en.Values))
		for _, ev := range en.Values {
			numByName[ev.Name] = ev.Number
		}
		seenNum := make(map[int32]bool)
		var cases []string
		for _, val := range vr.Enum {
			if num, ok := numByName[val]; ok && !seenNum[num] {
				seenNum[num] = true
				cases = append(cases, fmt.Sprintf("%s(%d)", enGo, num))
			}
		}
		if len(cases) == 0 {
			return
		}
		caseExpr := strings.Join(cases, ", ")
		if f.Repeated {
			fmt.Fprintf(b, "\tfor _, v := range m.%s {\n\t\tswitch v {\n\t\tcase %s:\n\t\tdefault:\n\t\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t\t}\n\t}\n",
				fGo, caseExpr, allowedMsg, remed)
		} else if vr.Required || seenNum[0] {
			fmt.Fprintf(b, "\tswitch m.%s {\n\tcase %s:\n\tdefault:\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
				fGo, caseExpr, allowedMsg, remed)
		} else {
			fmt.Fprintf(b, "\tif m.%s != 0 {\n\t\tswitch m.%s {\n\t\tcase %s:\n\t\tdefault:\n\t\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t\t}\n\t}\n",
				fGo, fGo, caseExpr, allowedMsg, remed)
		}
	}
}

func uniqueQuotedStrings(in []string) []string {
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if !seen[s] {
			seen[s] = true
			out = append(out, strconv.Quote(s))
		}
	}
	return out
}

func emitNumericBoundsValidation(b *bytes.Buffer, effType, fGo, jName string, vr *ir.ValidateRule) {
	const (
		twoPow63 = 9223372036854775808.0  // exact 2^63 in IEEE-754 float64
		twoPow64 = 18446744073709551616.0 // exact 2^64 in IEEE-754 float64
	)

	switch effType {
	case "int32", "sint32", "sfixed32", "integer":
		if vr.Min != nil {
			var bound int64
			var impossible, trivial bool
			label := formatBoundLabel(*vr.Min, vr.MinInt)
			if vr.MinInt != nil {
				bound = *vr.MinInt
				impossible = bound > math.MaxInt32
				trivial = bound < math.MinInt32
			} else {
				c := math.Ceil(*vr.Min)
				if c > math.MaxInt32 {
					impossible = true
				} else if c < math.MinInt32 {
					trivial = true
				} else {
					bound = int64(c)
				}
			}
			emitSignedCmp(b, fGo, jName, "<", bound, label, impossible, trivial)
		}
		if vr.Max != nil {
			var bound int64
			var impossible, trivial bool
			label := formatBoundLabel(*vr.Max, vr.MaxInt)
			if vr.MaxInt != nil {
				bound = *vr.MaxInt
				impossible = bound < math.MinInt32
				trivial = bound > math.MaxInt32
			} else {
				fl := math.Floor(*vr.Max)
				if fl < math.MinInt32 {
					impossible = true
				} else if fl > math.MaxInt32 {
					trivial = true
				} else {
					bound = int64(fl)
				}
			}
			emitSignedCmp(b, fGo, jName, ">", bound, label, impossible, trivial)
		}

	case "int64", "sint64", "sfixed64":
		if vr.Min != nil {
			var bound int64
			var impossible, trivial bool
			label := formatBoundLabel(*vr.Min, vr.MinInt)
			if vr.MinInt != nil {
				bound = *vr.MinInt
			} else {
				c := math.Ceil(*vr.Min)
				if c >= twoPow63 {
					impossible = true
				} else if c < -twoPow63 {
					trivial = true
				} else {
					bound = int64(c)
				}
			}
			emitSignedCmp(b, fGo, jName, "<", bound, label, impossible, trivial)
		}
		if vr.Max != nil {
			var bound int64
			var impossible, trivial bool
			label := formatBoundLabel(*vr.Max, vr.MaxInt)
			if vr.MaxInt != nil {
				bound = *vr.MaxInt
			} else {
				fl := math.Floor(*vr.Max)
				if fl < -twoPow63 {
					impossible = true
				} else if fl >= twoPow63 {
					trivial = true
				} else {
					bound = int64(fl)
				}
			}
			emitSignedCmp(b, fGo, jName, ">", bound, label, impossible, trivial)
		}

	case "uint32", "fixed32":
		if vr.Min != nil {
			var bound uint64
			var impossible, trivial bool
			label := formatBoundLabel(*vr.Min, vr.MinInt)
			if vr.MinInt != nil {
				if *vr.MinInt <= 0 {
					trivial = true
				} else if uint64(*vr.MinInt) > math.MaxUint32 {
					impossible = true
				} else {
					bound = uint64(*vr.MinInt)
				}
			} else {
				c := math.Ceil(*vr.Min)
				if c <= 0 {
					trivial = true
				} else if c > math.MaxUint32 {
					impossible = true
				} else {
					bound = uint64(c)
				}
			}
			emitUnsignedCmp(b, fGo, jName, "<", bound, label, impossible, trivial)
		}
		if vr.Max != nil {
			var bound uint64
			var impossible, trivial bool
			label := formatBoundLabel(*vr.Max, vr.MaxInt)
			if vr.MaxInt != nil {
				if *vr.MaxInt < 0 {
					impossible = true
				} else if uint64(*vr.MaxInt) > math.MaxUint32 {
					trivial = true
				} else {
					bound = uint64(*vr.MaxInt)
				}
			} else {
				fl := math.Floor(*vr.Max)
				if fl < 0 {
					impossible = true
				} else if fl > math.MaxUint32 {
					trivial = true
				} else {
					bound = uint64(fl)
				}
			}
			emitUnsignedCmp(b, fGo, jName, ">", bound, label, impossible, trivial)
		}

	case "uint64", "fixed64":
		if vr.Min != nil {
			var bound uint64
			var impossible, trivial bool
			label := formatBoundLabel(*vr.Min, vr.MinInt)
			if vr.MinInt != nil {
				if *vr.MinInt <= 0 {
					trivial = true
				} else {
					bound = uint64(*vr.MinInt)
				}
			} else {
				c := math.Ceil(*vr.Min)
				if c <= 0 {
					trivial = true
				} else if c >= twoPow64 {
					impossible = true
				} else {
					bound = uint64(c)
				}
			}
			emitUnsignedCmp(b, fGo, jName, "<", bound, label, impossible, trivial)
		}
		if vr.Max != nil {
			var bound uint64
			var impossible, trivial bool
			label := formatBoundLabel(*vr.Max, vr.MaxInt)
			if vr.MaxInt != nil {
				if *vr.MaxInt < 0 {
					impossible = true
				} else {
					bound = uint64(*vr.MaxInt)
				}
			} else {
				fl := math.Floor(*vr.Max)
				if fl < 0 {
					impossible = true
				} else if fl >= twoPow64 {
					trivial = true
				} else {
					bound = uint64(fl)
				}
			}
			emitUnsignedCmp(b, fGo, jName, ">", bound, label, impossible, trivial)
		}

	default:
		// Floating-point types (float, double, number)
		if vr.Min != nil {
			lit := strconv.FormatFloat(*vr.Min, 'g', -1, 64)
			fmt.Fprintf(b, "\tif float64(m.%s) < %s {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
				fGo, lit, fmt.Sprintf("%s must be >= %s", jName, lit), fmt.Sprintf("Provide %s >= %s.", jName, lit))
		}
		if vr.Max != nil {
			lit := strconv.FormatFloat(*vr.Max, 'g', -1, 64)
			fmt.Fprintf(b, "\tif float64(m.%s) > %s {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
				fGo, lit, fmt.Sprintf("%s must be <= %s", jName, lit), fmt.Sprintf("Provide %s <= %s.", jName, lit))
		}
	}
}

func formatBoundLabel(f float64, exact *int64) string {
	if exact != nil {
		return strconv.FormatInt(*exact, 10)
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

func emitSignedCmp(b *bytes.Buffer, fGo, jName, op string, bound int64, label string, impossible, trivial bool) {
	if trivial {
		return
	}
	wantOp := ">="
	if op == ">" {
		wantOp = "<="
	}
	errMsg := fmt.Sprintf("%s must be %s %s", jName, wantOp, label)
	remed := fmt.Sprintf("Provide %s %s %s.", jName, wantOp, label)
	if impossible {
		fmt.Fprintf(b, "\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n", errMsg, remed)
		return
	}
	fmt.Fprintf(b, "\tif m.%s %s %d {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
		fGo, op, bound, errMsg, remed)
}

func emitUnsignedCmp(b *bytes.Buffer, fGo, jName, op string, bound uint64, label string, impossible, trivial bool) {
	if trivial {
		return
	}
	wantOp := ">="
	if op == ">" {
		wantOp = "<="
	}
	errMsg := fmt.Sprintf("%s must be %s %s", jName, wantOp, label)
	remed := fmt.Sprintf("Provide %s %s %s.", jName, wantOp, label)
	if impossible {
		fmt.Fprintf(b, "\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n", errMsg, remed)
		return
	}
	fmt.Fprintf(b, "\tif m.%s %s %d {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
		fGo, op, bound, errMsg, remed)
}

func isBindableField(s *ir.Schema, f *ir.Field, externalTypes bool) bool {
	if f == nil || f.MapKeyType != "" || f.Type == "map" {
		return false
	}
	effType := effectiveScalarFieldType(f.Type, externalTypes)
	switch effType {
	case "string",
		"bool", "boolean",
		"int32", "sint32", "sfixed32", "integer",
		"int64", "sint64", "sfixed64",
		"uint32", "fixed32",
		"uint64", "fixed64",
		"float", "double", "number":
		return true
	default:
		return s.FindEnum(f.Type) != nil
	}
}

func emitFieldBinding(b *bytes.Buffer, s *ir.Schema, f *ir.Field, fGo string, aliases []string, usedCases map[string]bool, externalTypes bool, extPkgs *extPkgResolver) {
	if !isBindableField(s, f, externalTypes) {
		return
	}

	candidates := []string{
		strings.ToLower(f.EffectiveJSONName()),
		strings.ToLower(f.Name),
	}
	if f.HTTPParamName != "" {
		candidates = append(candidates, strings.ToLower(f.HTTPParamName))
	}
	candidates = append(candidates, aliases...)

	var caseList []string
	for _, c := range candidates {
		if c == "" || usedCases[c] {
			continue
		}
		usedCases[c] = true
		caseList = append(caseList, strconv.Quote(c))
	}
	if len(caseList) == 0 {
		return
	}
	fmt.Fprintf(b, "\tcase %s:\n", strings.Join(caseList, ", "))

	effType := effectiveScalarFieldType(f.Type, externalTypes)
	if f.Repeated {
		emitRepeatedFieldBinding(b, s, f, effType, fGo, externalTypes, extPkgs)
		return
	}

	switch effType {
	case "string":
		fmt.Fprintf(b, "\t\tm.%s = values[0]\n", fGo)
	case "bool", "boolean":
		fmt.Fprintf(b, "\t\tv, err := strconv.ParseBool(values[0])\n\t\tif err != nil { return errors.Wrap(errors.CodeInvalidArgument, \"invalid parameter \"+name, err) }\n\t\tm.%s = v\n", fGo)
	case "int32", "sint32", "sfixed32", "integer":
		fmt.Fprintf(b, "\t\tv, err := strconv.ParseInt(values[0], 10, 32)\n\t\tif err != nil { return errors.Wrap(errors.CodeInvalidArgument, \"invalid parameter \"+name, err) }\n\t\tm.%s = int32(v)\n", fGo)
	case "int64", "sint64", "sfixed64":
		fmt.Fprintf(b, "\t\tv, err := strconv.ParseInt(values[0], 10, 64)\n\t\tif err != nil { return errors.Wrap(errors.CodeInvalidArgument, \"invalid parameter \"+name, err) }\n\t\tm.%s = v\n", fGo)
	case "uint32", "fixed32":
		fmt.Fprintf(b, "\t\tv, err := strconv.ParseUint(values[0], 10, 32)\n\t\tif err != nil { return errors.Wrap(errors.CodeInvalidArgument, \"invalid parameter \"+name, err) }\n\t\tm.%s = uint32(v)\n", fGo)
	case "uint64", "fixed64":
		fmt.Fprintf(b, "\t\tv, err := strconv.ParseUint(values[0], 10, 64)\n\t\tif err != nil { return errors.Wrap(errors.CodeInvalidArgument, \"invalid parameter \"+name, err) }\n\t\tm.%s = v\n", fGo)
	case "float":
		fmt.Fprintf(b, "\t\tv, err := strconv.ParseFloat(values[0], 32)\n\t\tif err != nil { return errors.Wrap(errors.CodeInvalidArgument, \"invalid parameter \"+name, err) }\n\t\tm.%s = float32(v)\n", fGo)
	case "double", "number":
		fmt.Fprintf(b, "\t\tv, err := strconv.ParseFloat(values[0], 64)\n\t\tif err != nil { return errors.Wrap(errors.CodeInvalidArgument, \"invalid parameter \"+name, err) }\n\t\tm.%s = v\n", fGo)
	default:
		if en := s.FindEnum(f.Type); en != nil {
			enGo := extPkgs.enumTypeRef(s, en, externalTypes)
			if externalTypes {
				fmt.Fprintf(b, "\t\tif v, ok := %s_value[values[0]]; ok {\n\t\t\tm.%s = %s(v)\n\t\t} else {\n\t\t\tn, err := strconv.ParseInt(values[0], 10, 32)\n\t\t\tif err != nil { return errors.Wrap(errors.CodeInvalidArgument, \"invalid parameter \"+name, err) }\n\t\t\tm.%s = %s(n)\n\t\t}\n",
					enGo, fGo, enGo, fGo, enGo)
			} else {
				fmt.Fprintf(b, "\t\tm.%s = %s(values[0])\n", fGo, enGo)
			}
		}
	}
}

func emitRepeatedFieldBinding(b *bytes.Buffer, s *ir.Schema, f *ir.Field, effType, fGo string, externalTypes bool, extPkgs *extPkgResolver) {
	switch effType {
	case "string":
		fmt.Fprintf(b, "\t\tm.%s = append(m.%s, values...)\n", fGo, fGo)
	case "bool", "boolean":
		fmt.Fprintf(b, "\t\tfor _, raw := range values {\n\t\t\tv, err := strconv.ParseBool(raw)\n\t\t\tif err != nil { return errors.Wrap(errors.CodeInvalidArgument, \"invalid parameter \"+name, err) }\n\t\t\tm.%s = append(m.%s, v)\n\t\t}\n", fGo, fGo)
	case "int32", "sint32", "sfixed32", "integer":
		fmt.Fprintf(b, "\t\tfor _, raw := range values {\n\t\t\tv, err := strconv.ParseInt(raw, 10, 32)\n\t\t\tif err != nil { return errors.Wrap(errors.CodeInvalidArgument, \"invalid parameter \"+name, err) }\n\t\t\tm.%s = append(m.%s, int32(v))\n\t\t}\n", fGo, fGo)
	case "int64", "sint64", "sfixed64":
		fmt.Fprintf(b, "\t\tfor _, raw := range values {\n\t\t\tv, err := strconv.ParseInt(raw, 10, 64)\n\t\t\tif err != nil { return errors.Wrap(errors.CodeInvalidArgument, \"invalid parameter \"+name, err) }\n\t\t\tm.%s = append(m.%s, v)\n\t\t}\n", fGo, fGo)
	case "uint32", "fixed32":
		fmt.Fprintf(b, "\t\tfor _, raw := range values {\n\t\t\tv, err := strconv.ParseUint(raw, 10, 32)\n\t\t\tif err != nil { return errors.Wrap(errors.CodeInvalidArgument, \"invalid parameter \"+name, err) }\n\t\t\tm.%s = append(m.%s, uint32(v))\n\t\t}\n", fGo, fGo)
	case "uint64", "fixed64":
		fmt.Fprintf(b, "\t\tfor _, raw := range values {\n\t\t\tv, err := strconv.ParseUint(raw, 10, 64)\n\t\t\tif err != nil { return errors.Wrap(errors.CodeInvalidArgument, \"invalid parameter \"+name, err) }\n\t\t\tm.%s = append(m.%s, v)\n\t\t}\n", fGo, fGo)
	case "float":
		fmt.Fprintf(b, "\t\tfor _, raw := range values {\n\t\t\tv, err := strconv.ParseFloat(raw, 32)\n\t\t\tif err != nil { return errors.Wrap(errors.CodeInvalidArgument, \"invalid parameter \"+name, err) }\n\t\t\tm.%s = append(m.%s, float32(v))\n\t\t}\n", fGo, fGo)
	case "double", "number":
		fmt.Fprintf(b, "\t\tfor _, raw := range values {\n\t\t\tv, err := strconv.ParseFloat(raw, 64)\n\t\t\tif err != nil { return errors.Wrap(errors.CodeInvalidArgument, \"invalid parameter \"+name, err) }\n\t\t\tm.%s = append(m.%s, v)\n\t\t}\n", fGo, fGo)
	default:
		if en := s.FindEnum(f.Type); en != nil {
			enGo := extPkgs.enumTypeRef(s, en, externalTypes)
			if externalTypes {
				fmt.Fprintf(b, "\t\tfor _, raw := range values {\n\t\t\tif v, ok := %s_value[raw]; ok {\n\t\t\t\tm.%s = append(m.%s, %s(v))\n\t\t\t} else {\n\t\t\t\tn, err := strconv.ParseInt(raw, 10, 32)\n\t\t\t\tif err != nil { return errors.Wrap(errors.CodeInvalidArgument, \"invalid parameter \"+name, err) }\n\t\t\t\tm.%s = append(m.%s, %s(n))\n\t\t\t}\n\t\t}\n",
					enGo, fGo, fGo, enGo, fGo, fGo, enGo)
			} else {
				fmt.Fprintf(b, "\t\tfor _, raw := range values {\n\t\t\tm.%s = append(m.%s, %s(raw))\n\t\t}\n", fGo, fGo, enGo)
			}
		}
	}
}

func emitService(b *bytes.Buffer, s *ir.Schema, svc *ir.ServiceDef, svcGo string, externalTypes bool, extPkgs *extPkgResolver) {
	fullSvc := svc.FullName
	if fullSvc == "" {
		if s.Package != "" {
			fullSvc = s.Package + "." + svc.Name
		} else {
			fullSvc = svc.Name
		}
	}

	// Server Interface
	fmt.Fprintf(b, "type %sServer interface {\n", svcGo)
	for _, m := range svc.Methods {
		if m == nil {
			continue
		}
		mGo := ident(m.Name, externalTypes)
		inGo := goRPCMessageType(s, m.InputType, externalTypes, extPkgs)
		outGo := goRPCMessageType(s, m.OutputType, externalTypes, extPkgs)
		if m.ClientStreaming || m.ServerStreaming {
			fmt.Fprintf(b, "\t%s(ctx context.Context, stream pipeline.Stream) error\n", mGo)
		} else {
			fmt.Fprintf(b, "\t%s(ctx context.Context, req *%s) (*%s, error)\n", mGo, inGo, outGo)
		}
	}
	fmt.Fprintf(b, "}\n\n")

	// Register Function
	fmt.Fprintf(b, "func Register%sServer(srv *server.Server, impl %sServer) error {\n", svcGo, svcGo)
	fmt.Fprintf(b, "\tdoc := ContractDocument()\n")
	fmt.Fprintf(b, "\tops := make(map[string]*contract.Operation)\n")
	fmt.Fprintf(b, "\tfor _, svc := range doc.Services {\n\t\tfor _, op := range svc.Operations {\n\t\t\tops[op.FullMethod()] = op\n\t\t}\n\t}\n")
	for _, m := range svc.Methods {
		if m == nil {
			continue
		}
		mGo := ident(m.Name, externalTypes)
		inGo := goRPCMessageType(s, m.InputType, externalTypes, extPkgs)
		outGo := goRPCMessageType(s, m.OutputType, externalTypes, extPkgs)
		fullMethod := fullSvc + "/" + m.Name
		fmt.Fprintf(b, "\tif op := ops[%q]; op != nil {\n", fullMethod)
		if m.ClientStreaming || m.ServerStreaming {
			fmt.Fprintf(b, "\t\tif err := srv.RegisterStream(&contract.OperationSpec{\n")
			fmt.Fprintf(b, "\t\t\tOperation: op,\n")
			fmt.Fprintf(b, "\t\t\tNewRequest: func() any { return new(%s) },\n", inGo)
			fmt.Fprintf(b, "\t\t\tNewResponse: func() any { return new(%s) },\n", outGo)
			fmt.Fprintf(b, "\t\t}, impl.%s); err != nil { return err }\n", mGo)
		} else {
			fmt.Fprintf(b, "\t\tif err := server.RegisterTypedUnary(srv, op, func(ctx context.Context, req *%s) (*%s, error) {\n", inGo, outGo)
			switch messageValidationMode(s, m.InputType, externalTypes, extPkgs) {
			case valModeDirect:
				fmt.Fprintf(b, "\t\t\tif err := req.Validate(); err != nil { return nil, err }\n")
			case valModeOptionalInterface:
				fmt.Fprintf(b, "\t\t\tif req == nil { return nil, errors.New(errors.CodeInvalidArgument, %q) }\n", inGo+" cannot be nil")
				fmt.Fprintf(b, "\t\t\tif val, ok := any(req).(interface{ Validate() error }); ok {\n\t\t\t\tif err := val.Validate(); err != nil { return nil, err }\n\t\t\t}\n")
			default:
				fmt.Fprintf(b, "\t\t\tif req == nil { return nil, errors.New(errors.CodeInvalidArgument, %q) }\n", inGo+" cannot be nil")
			}
			fmt.Fprintf(b, "\t\t\treturn impl.%s(ctx, req)\n", mGo)
			fmt.Fprintf(b, "\t\t}); err != nil { return err }\n")
		}
		fmt.Fprintf(b, "\t}\n")
	}
	fmt.Fprintf(b, "\treturn nil\n}\n\n")

	// Typed Client
	fmt.Fprintf(b, "type %sClient struct { cli *client.Client; streams map[string]*contract.OperationSpec }\n", svcGo)
	fmt.Fprintf(b, "func New%sClient(cli *client.Client) *%sClient { c:=&%sClient{cli:cli}\n", svcGo, svcGo, svcGo)
	hasStreams := false
	for _, m := range svc.Methods {
		if m == nil || !(m.ClientStreaming || m.ServerStreaming) {
			continue
		}
		if !hasStreams {
			fmt.Fprintln(b, "c.streams=make(map[string]*contract.OperationSpec); for _,svc:=range ContractDocument().Services {for _,op:=range svc.Operations {switch op.FullMethod(){")
			hasStreams = true
		}
		fmt.Fprintf(b, "case %q: c.streams[%q]=&contract.OperationSpec{Operation:op, NewRequest:func()any{return new(%s)}, NewResponse:func()any{return new(%s)}}\n", fullSvc+"/"+m.Name, m.Name, goRPCMessageType(s, m.InputType, externalTypes, extPkgs), goRPCMessageType(s, m.OutputType, externalTypes, extPkgs))
	}
	if hasStreams {
		fmt.Fprintln(b, "}}}")
	}
	fmt.Fprintln(b, "return c }")
	for _, m := range svc.Methods {
		if m == nil {
			continue
		}
		mGo := ident(m.Name, externalTypes)
		inGo := goRPCMessageType(s, m.InputType, externalTypes, extPkgs)
		outGo := goRPCMessageType(s, m.OutputType, externalTypes, extPkgs)
		if m.ClientStreaming || m.ServerStreaming {
			fmt.Fprintf(b, "func (c *%sClient) %s(ctx context.Context, opts ...client.CallOption) (pipeline.Stream, error) {\n", svcGo, mGo)
			fmt.Fprintf(b, "opts=append(opts,client.WithStreamSpec(c.streams[%q]))\n", m.Name)
			fmt.Fprintf(b, "\treturn c.cli.OpenStream(ctx, %q, %q, nil, opts...)\n}\n\n", fullSvc, m.Name)
		} else {
			fmt.Fprintf(b, "func (c *%sClient) %s(ctx context.Context, req *%s, opts ...client.CallOption) (*%s, error) {\n", svcGo, mGo, inGo, outGo)
			if m.OneWay {
				fmt.Fprintf(b, "\topts = append(opts, client.WithPattern(message.PatternOneWay))\n")
			}
			fmt.Fprintf(b, "\treturn client.Call[%s, %s](ctx, c.cli, %q, %q, req, opts...)\n}\n\n", inGo, outGo, fullSvc, m.Name)
		}
	}

	// Typed Mock
	fmt.Fprintf(b, "type Mock%sServer struct {\n", svcGo)
	for _, m := range svc.Methods {
		if m == nil {
			continue
		}
		mGo := ident(m.Name, externalTypes)
		inGo := goRPCMessageType(s, m.InputType, externalTypes, extPkgs)
		outGo := goRPCMessageType(s, m.OutputType, externalTypes, extPkgs)
		if m.ClientStreaming || m.ServerStreaming {
			fmt.Fprintf(b, "\t%sFunc func(ctx context.Context, stream pipeline.Stream) error\n", mGo)
		} else {
			fmt.Fprintf(b, "\t%sFunc func(ctx context.Context, req *%s) (*%s, error)\n", mGo, inGo, outGo)
		}
	}
	fmt.Fprintf(b, "}\n\n")
	for _, m := range svc.Methods {
		if m == nil {
			continue
		}
		mGo := ident(m.Name, externalTypes)
		inGo := goRPCMessageType(s, m.InputType, externalTypes, extPkgs)
		outGo := goRPCMessageType(s, m.OutputType, externalTypes, extPkgs)
		if m.ClientStreaming || m.ServerStreaming {
			fmt.Fprintf(b, "func (m *Mock%sServer) %s(ctx context.Context, stream pipeline.Stream) error {\n", svcGo, mGo)
			fmt.Fprintf(b, "\tif m.%sFunc != nil { return m.%sFunc(ctx, stream) }\n", mGo, mGo)
			fmt.Fprintf(b, "\treturn errors.New(errors.CodeUnimplemented, %q)\n}\n\n", mGo+" not mocked")
		} else {
			fmt.Fprintf(b, "func (m *Mock%sServer) %s(ctx context.Context, req *%s) (*%s, error) {\n", svcGo, mGo, inGo, outGo)
			fmt.Fprintf(b, "\tif m.%sFunc != nil { return m.%sFunc(ctx, req) }\n", mGo, mGo)
			fmt.Fprintf(b, "\treturn nil, errors.New(errors.CodeUnimplemented, %q)\n}\n\n", mGo+" not mocked")
		}
	}
}

func goFieldType(s *ir.Schema, f *ir.Field, externalTypes bool, extPkgs *extPkgResolver) string {
	if f.MapKeyType != "" {
		return fmt.Sprintf("map[%s]%s", goScalarOrRef(s, f.MapKeyType, externalTypes, extPkgs), goScalarOrRef(s, f.MapValueType, externalTypes, extPkgs))
	}
	elem := goScalarOrRef(s, f.Type, externalTypes, extPkgs)
	if f.Repeated {
		return "[]" + elem
	}
	return elem
}

func goScalarOrRef(s *ir.Schema, t string, externalTypes bool, extPkgs *extPkgResolver) string {
	switch t {
	case "string":
		return "string"
	case "int32", "sint32", "sfixed32", "integer":
		return "int32"
	case "int64", "sint64", "sfixed64":
		return "int64"
	case "uint32", "fixed32":
		return "uint32"
	case "uint64", "fixed64":
		return "uint64"
	case "float":
		return "float32"
	case "double", "number":
		return "float64"
	case "bool", "boolean":
		return "bool"
	case "bytes":
		return "[]byte"
	default:
		if wkt, ok := ir.LookupWKT(t); ok {
			if externalTypes {
				if !wkt.IsMessage {
					return wkt.ExtTypeName
				}
				return "*" + wkt.ExtTypeName
			}
			return wkt.StdlibGoType
		}
		if en := s.FindEnum(t); en != nil {
			return extPkgs.enumTypeRef(s, en, externalTypes)
		}
		if msg := s.FindMessage(t); msg != nil {
			return "*" + extPkgs.messageTypeRef(s, msg, externalTypes)
		}
		return "*" + ident(stripPkg(s, t), externalTypes)
	}
}

func goRPCMessageType(s *ir.Schema, t string, externalTypes bool, extPkgs *extPkgResolver) string {
	if wkt, ok := ir.LookupWKT(t); ok {
		if externalTypes {
			return wkt.ExtTypeName
		}
		if wkt.IsEmpty {
			return "Empty"
		}
		return wkt.StdlibGoType
	}
	if msg := s.FindMessage(t); msg != nil {
		return extPkgs.messageTypeRef(s, msg, externalTypes)
	}
	return ident(stripPkg(s, t), externalTypes)
}

func effectiveScalarFieldType(t string, externalTypes bool) string {
	if !externalTypes {
		if wkt, ok := ir.LookupWKT(t); ok && wkt.StdlibScalarKind != "" {
			return wkt.StdlibScalarKind
		}
	}
	return t
}

func schemaReferencesEmptyWKT(s *ir.Schema) bool {
	if s == nil {
		return false
	}
	isEmpty := func(t string) bool {
		wkt, ok := ir.LookupWKT(t)
		return ok && wkt.IsEmpty
	}
	for _, m := range s.Messages {
		if m == nil {
			continue
		}
		for _, f := range m.Fields {
			if f == nil {
				continue
			}
			if isEmpty(f.Type) || isEmpty(f.MapValueType) {
				return true
			}
		}
	}
	for _, svc := range s.Services {
		if svc == nil {
			continue
		}
		for _, meth := range svc.Methods {
			if meth == nil {
				continue
			}
			if isEmpty(meth.InputType) || isEmpty(meth.OutputType) {
				return true
			}
		}
	}
	return false
}

func hasLocalEmptyGoType(s *ir.Schema) bool {
	if s == nil {
		return false
	}
	for _, m := range s.Messages {
		if m != nil && ident(stripPkg(s, m.Name), false) == "Empty" {
			return true
		}
	}
	for _, en := range s.Enums {
		if en != nil && ident(stripPkg(s, en.Name), false) == "Empty" {
			return true
		}
	}
	return false
}

type valMode uint8

const (
	valModeNone valMode = iota
	valModeDirect
	valModeOptionalInterface
)

func messageValidationMode(s *ir.Schema, typeName string, externalTypes bool, extPkgs *extPkgResolver) valMode {
	if typeName == "" {
		return valModeNone
	}
	if wkt, ok := ir.LookupWKT(typeName); ok {
		if !externalTypes && wkt.IsEmpty {
			return valModeDirect
		}
		return valModeNone
	}
	if msg := s.FindMessage(typeName); msg != nil {
		if externalTypes && extPkgs.isExternalMessage(msg) {
			return valModeOptionalInterface
		}
		return valModeDirect
	}
	return valModeNone
}

type extGoImport struct {
	alias         string
	path          string
	explicitAlias bool
}

type extPkgResolver struct {
	externalTypes bool
	byGoPkg       map[string]extGoImport
	ordered       []extGoImport
}

func newExtPkgResolver(s *ir.Schema, targetPkgName string, externalTypes bool) *extPkgResolver {
	r := &extPkgResolver{
		externalTypes: externalTypes,
		byGoPkg:       make(map[string]extGoImport),
	}
	if !externalTypes || s == nil {
		return r
	}

	taken := make(map[string]bool)
	for _, imp := range generatedStdImports {
		taken[imp.name] = true
	}
	for _, imp := range generatedArgosImports {
		taken[imp.name] = true
	}
	for _, imp := range wktImports() {
		taken[imp.name] = true
	}

	rootImpPath := goPackageImportPath(s.GoPackage)
	byPath := make(map[string]extGoImport)

	register := func(imported bool, goPkg string) {
		if !imported || goPkg == "" {
			return
		}
		if _, done := r.byGoPkg[goPkg]; done {
			return
		}
		impPath := goPackageImportPath(goPkg)
		if impPath == "" {
			return
		}
		if rootImpPath != "" && impPath == rootImpPath {
			return
		}
		if rootImpPath == "" && pkgNameFromGoPackage(goPkg) == targetPkgName {
			return
		}
		if existing, ok := byPath[impPath]; ok {
			r.byGoPkg[goPkg] = existing
			return
		}

		alias := pkgNameFromGoPackage(goPkg)
		if alias == "" || taken[alias] {
			alias = sanitizePkgName(strings.ReplaceAll(impPath, "/", "_"))
		}
		baseAlias := alias
		for n := 2; taken[alias]; n++ {
			alias = fmt.Sprintf("%s%d", baseAlias, n)
		}
		taken[alias] = true

		defaultName := sanitizePkgName(filepath.Base(impPath))
		entry := extGoImport{
			alias:         alias,
			path:          impPath,
			explicitAlias: alias != defaultName || filepath.Base(impPath) != defaultName,
		}
		byPath[impPath] = entry
		r.byGoPkg[goPkg] = entry
	}

	for _, en := range s.Enums {
		if en != nil {
			register(en.Imported, en.GoPackage)
		}
	}
	for _, m := range s.Messages {
		if m != nil {
			register(m.Imported, m.GoPackage)
		}
	}

	r.ordered = make([]extGoImport, 0, len(byPath))
	for _, entry := range byPath {
		r.ordered = append(r.ordered, entry)
	}
	sort.Slice(r.ordered, func(i, j int) bool {
		return r.ordered[i].path < r.ordered[j].path
	})
	return r
}

func (r *extPkgResolver) imports() []extGoImport {
	if r == nil {
		return nil
	}
	return r.ordered
}

func (r *extPkgResolver) isExternalMessage(m *ir.MessageType) bool {
	if r == nil || !r.externalTypes || m == nil || !m.Imported {
		return false
	}
	_, ok := r.byGoPkg[m.GoPackage]
	return ok
}

func (r *extPkgResolver) localMessageIdent(s *ir.Schema, m *ir.MessageType, externalTypes bool) string {
	if externalTypes {
		return ident(stripOwnPkg(s, m.Name, m.Package), true)
	}
	return ident(stripPkg(s, m.Name), false)
}

func (r *extPkgResolver) messageTypeRef(s *ir.Schema, m *ir.MessageType, externalTypes bool) string {
	if externalTypes {
		local := ident(stripOwnPkg(s, m.Name, m.Package), true)
		if r != nil && m.Imported {
			if imp, ok := r.byGoPkg[m.GoPackage]; ok {
				return imp.alias + "." + local
			}
		}
		return local
	}
	return ident(stripPkg(s, m.Name), false)
}

func (r *extPkgResolver) enumTypeRef(s *ir.Schema, en *ir.EnumType, externalTypes bool) string {
	if externalTypes {
		local := ident(stripOwnPkg(s, en.Name, en.Package), true)
		if r != nil && en.Imported {
			if imp, ok := r.byGoPkg[en.GoPackage]; ok {
				return imp.alias + "." + local
			}
		}
		return local
	}
	return ident(stripPkg(s, en.Name), false)
}

func goPackageImportPath(gp string) string {
	if gp == "" {
		return ""
	}
	pathPart, _, _ := strings.Cut(gp, ";")
	pathPart = strings.TrimSpace(pathPart)
	if !strings.Contains(pathPart, "/") {
		return ""
	}
	return pathPart
}

func stripOwnPkg(s *ir.Schema, t, ownPkg string) string {
	t = strings.TrimPrefix(t, ".")
	if ownPkg != "" {
		if stripped, ok := strings.CutPrefix(t, ownPkg+"."); ok {
			return stripped
		}
	}
	if s != nil && s.Package != "" {
		return strings.TrimPrefix(t, s.Package+".")
	}
	return t
}

func stripPkg(s *ir.Schema, t string) string {
	t = strings.TrimPrefix(t, ".")
	if s.Package != "" {
		return strings.TrimPrefix(t, s.Package+".")
	}
	return t
}

func isNumericType(t string) bool {
	switch t {
	case "int32", "sint32", "sfixed32", "int64", "sint64", "sfixed64",
		"uint32", "fixed32", "uint64", "fixed64", "float", "double", "integer", "number":
		return true
	default:
		return false
	}
}

func isNumericOrBool(t string) bool {
	return isNumericType(t) || t == "bool" || t == "boolean"
}

func ident(name string, externalTypes bool) string {
	if externalTypes {
		return protoGoIdent(name)
	}
	return goIdent(name)
}

// protoGoIdent converts a protobuf identifier or nested type name ("order_id",
// "Outer.Inner", "Outer_Inner") into the exact Go identifier emitted by protoc-gen-go.
func protoGoIdent(name string) string {
	if name == "" {
		return "ArgosItem"
	}
	segs := strings.Split(name, ".")
	parts := make([]string, 0, len(segs))
	for _, seg := range segs {
		if seg == "" {
			continue
		}
		cc := protoGoCamelCase(seg)
		if cc != "" {
			parts = append(parts, cc)
		}
	}
	if len(parts) == 0 {
		return "ArgosItem"
	}
	out := strings.Join(parts, "_")
	if r := []rune(out)[0]; unicode.IsDigit(r) {
		out = "X" + out
	}
	return out
}

func protoGoCamelCase(s string) string {
	var b []byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '_' && i == 0:
			b = append(b, 'X')
		case c == '_' && i+1 < len(s) && isASCIILower(s[i+1]):
			// Drop underscore and uppercase the following ASCII lowercase letter.
		case c >= '0' && c <= '9':
			b = append(b, c)
		default:
			if isASCIILower(c) {
				c -= 'a' - 'A'
			}
			b = append(b, c)
			for ; i+1 < len(s) && isASCIILower(s[i+1]); i++ {
				b = append(b, s[i+1])
			}
		}
	}
	return string(b)
}

func isASCIILower(c byte) bool {
	return c >= 'a' && c <= 'z'
}

func goIdent(name string) string {
	parts := strings.FieldsFunc(name, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	var b strings.Builder
	for _, p := range parts {
		if p == "" {
			continue
		}
		upper := strings.ToUpper(p)
		switch upper {
		case "ID", "URL", "HTTP", "API", "MQ", "RPC", "UI":
			b.WriteString(upper)
		default:
			runes := []rune(p)
			runes[0] = unicode.ToUpper(runes[0])
			b.WriteString(string(runes))
		}
	}
	if b.Len() == 0 {
		return "ArgosItem"
	}
	out := b.String()
	if r := []rune(out)[0]; unicode.IsDigit(r) {
		// Identifiers must not start with a digit; keep it exported.
		out = "X" + out
	}
	return out
}

func lowerFirst(s string) string {
	if s == "" {
		return ""
	}
	r := []rune(s)
	r[0] = unicode.ToLower(r[0])
	return string(r)
}

func sanitizePkgName(p string) string {
	if p == "" {
		return ""
	}
	parts := strings.Split(p, ".")
	last := parts[len(parts)-1]
	var b strings.Builder
	for _, r := range strings.ToLower(last) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' {
			b.WriteRune(r)
		}
	}
	if b.Len() > 0 && unicode.IsDigit(rune(b.String()[0])) {
		return "v" + b.String()
	}
	if token.IsKeyword(b.String()) {
		return "_" + b.String()
	}
	return b.String()
}

func pkgNameFromGoPackage(gp string) string {
	if gp == "" {
		return ""
	}
	if _, pkg, ok := strings.Cut(gp, ";"); ok {
		return sanitizePkgName(pkg)
	}
	base := filepath.Base(gp)
	return sanitizePkgName(base)
}

func cleanComment(s string) string {
	return strings.TrimSpace(strings.ReplaceAll(s, "\n", " "))
}
