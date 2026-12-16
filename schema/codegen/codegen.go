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
	"os"
	"path/filepath"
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

	// Emit Enums (skipped when external types from protoc-gen-go are used)
	if !externalTypes {
		for _, en := range s.Enums {
			enGo := goIdent(en.Name)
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

	// Emit Messages, zero-reflection Validate(), and zero-reflection BindParam()
	for _, m := range s.Messages {
		mGo := goIdent(m.Name)
		if !externalTypes {
			if m.Description != "" {
				fmt.Fprintf(&body, "// %s %s\n", mGo, cleanComment(m.Description))
			}
			fmt.Fprintf(&body, "type %s struct {\n", mGo)
			for _, f := range m.Fields {
				fGo := goIdent(f.Name)
				tGo := goFieldType(s, f)
				fmt.Fprintf(&body, "\t%s %s `json:\"%s,omitempty\"`\n", fGo, tGo, f.EffectiveJSONName())
			}
			fmt.Fprintf(&body, "}\n\n")
		}

		// Precompiled regex variables
		for _, f := range m.Fields {
			if f.Validate != nil && f.Validate.Pattern != "" {
				fmt.Fprintf(&body, "var %s_%s_pattern = regexp.MustCompile(%q)\n\n",
					lowerFirst(mGo), goIdent(f.Name), f.Validate.Pattern)
			}
		}

		// Zero-reflection Validate()
		fmt.Fprintf(&body, "func (m *%s) Validate() error {\n", mGo)
		fmt.Fprintf(&body, "\tif m == nil {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q)\n\t}\n", mGo+" cannot be nil")
		for _, f := range m.Fields {
			if f.Validate == nil {
				continue
			}
			emitFieldValidation(&body, s, mGo, f, externalTypes)
		}
		fmt.Fprintf(&body, "\treturn nil\n}\n\n")

		// Zero-reflection BindParam() implementing codec.ParamBinder
		fmt.Fprintf(&body, "var _ codec.ParamBinder = (*%s)(nil)\n\n", mGo)
		fmt.Fprintf(&body, "func (m *%s) BindParam(_ contract.ParamSource, name string, values []string) error {\n", mGo)
		fmt.Fprintf(&body, "\tif m == nil || len(values) == 0 {\n\t\treturn nil\n\t}\n")
		fmt.Fprintf(&body, "\tswitch strings.ToLower(name) {\n")
		for _, f := range m.Fields {
			emitFieldBinding(&body, s, f, externalTypes)
		}
		fmt.Fprintf(&body, "\t}\n\treturn nil\n}\n\n")
	}

	// Emit Services, Servers, Clients, Mocks
	for _, svc := range s.Services {
		svcGo := goIdent(svc.Name)
		emitService(&body, s, svc, svcGo)
	}

	// Emit embedded ContractDocument()
	docJSON, err := json.Marshal(doc)
	if err != nil {
		return nil, err
	}
	fmt.Fprintf(&body, "var rawContractDocJSON = %q\n\n", string(docJSON))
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

func emitFieldValidation(b *bytes.Buffer, s *ir.Schema, mGo string, f *ir.Field, externalTypes bool) {
	fGo := goIdent(f.Name)
	jName := f.EffectiveJSONName()
	vr := f.Validate

	if vr.Required {
		switch {
		case f.Repeated || f.Type == "bytes" || f.MapKeyType != "":
			fmt.Fprintf(b, "\tif len(m.%s) == 0 {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
				fGo, jName+" is required", "Provide a non-empty value for "+jName+".")
		case f.Type == "string":
			fmt.Fprintf(b, "\tif strings.TrimSpace(m.%s) == \"\" {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
				fGo, jName+" is required", "Provide a non-empty string for "+jName+".")
		case isNumericType(f.Type):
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
		case !isNumericOrBool(f.Type):
			// Message references are emitted as pointers in both modes.
			fmt.Fprintf(b, "\tif m.%s == nil {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
				fGo, jName+" is required", "Provide a value for "+jName+".")
		}
	}
	if f.Type == "string" && !f.Repeated && f.MapKeyType == "" {
		if vr.MinLen != nil {
			fmt.Fprintf(b, "\tif utf8.RuneCountInString(m.%s) < %d {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
				fGo, *vr.MinLen, fmt.Sprintf("%s length must be >= %d", jName, *vr.MinLen), fmt.Sprintf("Set %s with at least %d characters.", jName, *vr.MinLen))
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
	if isNumericType(f.Type) && !f.Repeated {
		if vr.Min != nil {
			fmt.Fprintf(b, "\tif float64(m.%s) < %v {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
				fGo, *vr.Min, fmt.Sprintf("%s must be >= %v", jName, *vr.Min), fmt.Sprintf("Provide %s >= %v.", jName, *vr.Min))
		}
		if vr.Max != nil {
			fmt.Fprintf(b, "\tif float64(m.%s) > %v {\n\t\treturn errors.New(errors.CodeInvalidArgument, %q).WithRemediation(%q)\n\t}\n",
				fGo, *vr.Max, fmt.Sprintf("%s must be <= %v", jName, *vr.Max), fmt.Sprintf("Provide %s <= %v.", jName, *vr.Max))
		}
	}
}

func emitFieldBinding(b *bytes.Buffer, s *ir.Schema, f *ir.Field, externalTypes bool) {
	if f.Repeated && f.Type != "string" {
		return
	}
	fGo := goIdent(f.Name)
	names := []string{strings.ToLower(f.EffectiveJSONName())}
	if lower := strings.ToLower(f.Name); lower != names[0] {
		names = append(names, lower)
	}
	if f.HTTPParamName != "" {
		if p := strings.ToLower(f.HTTPParamName); p != names[0] {
			names = append(names, p)
		}
	}
	caseList := make([]string, len(names))
	for i, n := range names {
		caseList[i] = strconv.Quote(n)
	}
	fmt.Fprintf(b, "\tcase %s:\n", strings.Join(caseList, ", "))

	if f.Repeated && f.Type == "string" {
		fmt.Fprintf(b, "\t\tm.%s = append([]string(nil), values...)\n", fGo)
		return
	}
	switch f.Type {
	case "string":
		fmt.Fprintf(b, "\t\tm.%s = values[0]\n", fGo)
	case "bool", "boolean":
		fmt.Fprintf(b, "\t\tv, err := strconv.ParseBool(values[0])\n\t\tif err != nil { return err }\n\t\tm.%s = v\n", fGo)
	case "int32", "sint32", "sfixed32", "integer":
		fmt.Fprintf(b, "\t\tv, err := strconv.ParseInt(values[0], 10, 32)\n\t\tif err != nil { return err }\n\t\tm.%s = int32(v)\n", fGo)
	case "int64", "sint64", "sfixed64":
		fmt.Fprintf(b, "\t\tv, err := strconv.ParseInt(values[0], 10, 64)\n\t\tif err != nil { return err }\n\t\tm.%s = v\n", fGo)
	case "uint32", "fixed32":
		fmt.Fprintf(b, "\t\tv, err := strconv.ParseUint(values[0], 10, 32)\n\t\tif err != nil { return err }\n\t\tm.%s = uint32(v)\n", fGo)
	case "uint64", "fixed64":
		fmt.Fprintf(b, "\t\tv, err := strconv.ParseUint(values[0], 10, 64)\n\t\tif err != nil { return err }\n\t\tm.%s = v\n", fGo)
	case "float":
		fmt.Fprintf(b, "\t\tv, err := strconv.ParseFloat(values[0], 32)\n\t\tif err != nil { return err }\n\t\tm.%s = float32(v)\n", fGo)
	case "double", "number":
		fmt.Fprintf(b, "\t\tv, err := strconv.ParseFloat(values[0], 64)\n\t\tif err != nil { return err }\n\t\tm.%s = v\n", fGo)
	default:
		if s.FindEnum(f.Type) != nil {
			enGo := goIdent(f.Type)
			if externalTypes {
				fmt.Fprintf(b, "\t\tif v, ok := %s_value[values[0]]; ok {\n\t\t\tm.%s = %s(v)\n\t\t} else {\n\t\t\tn, err := strconv.ParseInt(values[0], 10, 32)\n\t\t\tif err != nil { return err }\n\t\t\tm.%s = %s(n)\n\t\t}\n",
					enGo, fGo, enGo, fGo, enGo)
			} else {
				fmt.Fprintf(b, "\t\tm.%s = %s(values[0])\n", fGo, enGo)
			}
		}
	}
}

func emitService(b *bytes.Buffer, s *ir.Schema, svc *ir.ServiceDef, svcGo string) {
	// Server Interface
	fmt.Fprintf(b, "type %sServer interface {\n", svcGo)
	for _, m := range svc.Methods {
		mGo := goIdent(m.Name)
		inGo := goIdent(stripPkg(s, m.InputType))
		outGo := goIdent(stripPkg(s, m.OutputType))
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
		mGo := goIdent(m.Name)
		inGo := goIdent(stripPkg(s, m.InputType))
		outGo := goIdent(stripPkg(s, m.OutputType))
		fullMethod := svc.FullName + "/" + m.Name
		fmt.Fprintf(b, "\tif op := ops[%q]; op != nil {\n", fullMethod)
		if m.ClientStreaming || m.ServerStreaming {
			fmt.Fprintf(b, "\t\tif err := srv.RegisterStream(&contract.OperationSpec{\n")
			fmt.Fprintf(b, "\t\t\tOperation: op,\n")
			fmt.Fprintf(b, "\t\t\tNewRequest: func() any { return new(%s) },\n", inGo)
			fmt.Fprintf(b, "\t\t\tNewResponse: func() any { return new(%s) },\n", outGo)
			fmt.Fprintf(b, "\t\t}, impl.%s); err != nil { return err }\n", mGo)
		} else {
			fmt.Fprintf(b, "\t\tif err := server.RegisterTypedUnary(srv, op, func(ctx context.Context, req *%s) (*%s, error) {\n", inGo, outGo)
			fmt.Fprintf(b, "\t\t\tif err := req.Validate(); err != nil { return nil, err }\n")
			fmt.Fprintf(b, "\t\t\treturn impl.%s(ctx, req)\n", mGo)
			fmt.Fprintf(b, "\t\t}); err != nil { return err }\n")
		}
		fmt.Fprintf(b, "\t}\n")
	}
	fmt.Fprintf(b, "\treturn nil\n}\n\n")

	// Typed Client
	fmt.Fprintf(b, "type %sClient struct {\n\tcli *client.Client\n}\n\n", svcGo)
	fmt.Fprintf(b, "func New%sClient(cli *client.Client) *%sClient {\n\treturn &%sClient{cli: cli}\n}\n\n", svcGo, svcGo, svcGo)
	for _, m := range svc.Methods {
		mGo := goIdent(m.Name)
		inGo := goIdent(stripPkg(s, m.InputType))
		outGo := goIdent(stripPkg(s, m.OutputType))
		if m.ClientStreaming || m.ServerStreaming {
			fmt.Fprintf(b, "func (c *%sClient) %s(ctx context.Context, opts ...client.CallOption) (pipeline.Stream, error) {\n", svcGo, mGo)
			fmt.Fprintf(b, "\treturn c.cli.OpenStream(ctx, %q, %q, nil, opts...)\n}\n\n", svc.FullName, m.Name)
		} else {
			fmt.Fprintf(b, "func (c *%sClient) %s(ctx context.Context, req *%s, opts ...client.CallOption) (*%s, error) {\n", svcGo, mGo, inGo, outGo)
			if m.OneWay {
				fmt.Fprintf(b, "\topts = append(opts, client.WithPattern(message.PatternOneWay))\n")
			}
			fmt.Fprintf(b, "\treturn client.Call[%s, %s](ctx, c.cli, %q, %q, req, opts...)\n}\n\n", inGo, outGo, svc.FullName, m.Name)
		}
	}

	// Typed Mock
	fmt.Fprintf(b, "type Mock%sServer struct {\n", svcGo)
	for _, m := range svc.Methods {
		mGo := goIdent(m.Name)
		inGo := goIdent(stripPkg(s, m.InputType))
		outGo := goIdent(stripPkg(s, m.OutputType))
		if m.ClientStreaming || m.ServerStreaming {
			fmt.Fprintf(b, "\t%sFunc func(ctx context.Context, stream pipeline.Stream) error\n", mGo)
		} else {
			fmt.Fprintf(b, "\t%sFunc func(ctx context.Context, req *%s) (*%s, error)\n", mGo, inGo, outGo)
		}
	}
	fmt.Fprintf(b, "}\n\n")
	for _, m := range svc.Methods {
		mGo := goIdent(m.Name)
		inGo := goIdent(stripPkg(s, m.InputType))
		outGo := goIdent(stripPkg(s, m.OutputType))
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

func goFieldType(s *ir.Schema, f *ir.Field) string {
	if f.MapKeyType != "" {
		return fmt.Sprintf("map[%s]%s", goScalarOrRef(s, f.MapKeyType), goScalarOrRef(s, f.MapValueType))
	}
	elem := goScalarOrRef(s, f.Type)
	if f.Repeated {
		return "[]" + elem
	}
	return elem
}

func goScalarOrRef(s *ir.Schema, t string) string {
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
		if s.FindEnum(t) != nil {
			return goIdent(stripPkg(s, t))
		}
		return "*" + goIdent(stripPkg(s, t))
	}
}

func stripPkg(s *ir.Schema, t string) string {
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
