package codegen_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/argos-io/argos/schema/codegen"
	"github.com/argos-io/argos/schema/ir"
)

func intPtr(v int) *int { return &v }

// checkImportsExact asserts every import in src is referenced and every
// package selector referenced is imported (the property `go build` enforces).
func checkImportsExact(t *testing.T, src []byte) {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), "gen.go", src, parser.AllErrors|parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("generated code does not parse: %v\n%s", err, src)
	}
	imported := map[string]bool{}
	for _, imp := range f.Imports {
		p, _ := strconv.Unquote(imp.Path.Value)
		imported[p[strings.LastIndex(p, "/")+1:]] = true
	}
	used := map[string]bool{}
	ast.Inspect(f, func(n ast.Node) bool {
		if sel, ok := n.(*ast.SelectorExpr); ok {
			if id, ok := sel.X.(*ast.Ident); ok {
				used[id.Name] = true
			}
		}
		return true
	})
	for name := range imported {
		if !used[name] {
			t.Fatalf("import %q is unused in generated code:\n%s", name, src)
		}
	}
	for _, pkg := range []string{"context", "json", "fmt", "regexp", "strconv", "strings", "utf8", "client", "codec", "contract", "errors", "message", "pipeline", "server"} {
		if used[pkg] && !imported[pkg] {
			t.Fatalf("package %q referenced but not imported:\n%s", pkg, src)
		}
	}
}

func oneWayOnlySchema() *ir.Schema {
	return &ir.Schema{
		Syntax:  "proto3",
		Package: "acme.events.v1",
		Messages: []*ir.MessageType{
			{
				Name:        "Event",
				Description: "Event uses fmt.Sprintf, strings.ToLower and regexp.MustCompile in prose only.",
				Fields: []*ir.Field{
					{Name: "id", Number: 1, Type: "string", Validate: &ir.ValidateRule{Required: true, MinLen: intPtr(2), MaxLen: intPtr(4)}},
					{Name: "status", Number: 2, Type: "Status", Validate: &ir.ValidateRule{Required: true}},
					{Name: "detail", Number: 3, Type: "Detail", Validate: &ir.ValidateRule{Required: true}},
				},
			},
			{Name: "Detail", Fields: []*ir.Field{{Name: "note", Number: 1, Type: "string"}}},
			{Name: "Ack", Fields: []*ir.Field{{Name: "ok", Number: 1, Type: "bool"}}},
		},
		Enums: []*ir.EnumType{{Name: "Status", Values: []ir.EnumValue{{Name: "ACTIVE", Number: 0}}}},
		Services: []*ir.ServiceDef{{
			Name:     "EventService",
			FullName: "acme.events.v1.EventService",
			Methods: []*ir.MethodDef{{
				Name: "Publish", InputType: "Event", OutputType: "Ack", OneWay: true,
				Description: "Publish calls fmt.Println and context.Background() in docs only.",
			}},
		}},
	}
}

func TestGenerateImportsOneWayOnlyAndProseSelectors(t *testing.T) {
	t.Parallel()
	out, err := codegen.Generate(oneWayOnlySchema(), codegen.Options{PackageName: "eventsv1", BaseName: "events"})
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	checkImportsExact(t, out.GoCode)
	code := string(out.GoCode)
	for _, want := range []string{`"github.com/argos-io/argos/core/message"`, `"unicode/utf8"`, "m.Detail == nil", `m.Status == ""`} {
		if !strings.Contains(code, want) {
			t.Fatalf("expected %q in generated code:\n%s", want, code)
		}
	}
	for _, unwanted := range []string{`"fmt"`, `"regexp"`, `"github.com/argos-io/argos/core/pipeline"`} {
		if strings.Contains(code, unwanted) {
			t.Fatalf("unexpected import %s in generated code:\n%s", unwanted, code)
		}
	}
}

func TestGenerateOneWayOnlyCompilesAndValidatesRunes(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("compiles generated code with the go tool")
	}
	out, err := codegen.Generate(oneWayOnlySchema(), codegen.Options{PackageName: "eventsv1", BaseName: "events"})
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	coreDir, err := filepath.Abs(filepath.Join("..", "..", "core"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	goMod := "module example.com/oneway\n\ngo 1.27\n\nrequire github.com/argos-io/argos/core v0.0.0\n\nreplace github.com/argos-io/argos/core => " + coreDir + "\n"
	testSrc := `package eventsv1
import "testing"
func TestRunes(t *testing.T) {
	ev := &Event{ID: "日本語", Status: Status_ACTIVE, Detail: &Detail{}}
	if err := ev.Validate(); err != nil { t.Fatalf("3 runes must satisfy max_len=4: %v", err) }
	ev.ID = "日本語日本"
	if ev.Validate() == nil { t.Fatal("5 runes must violate max_len=4") }
	ev.ID = "ab"
	ev.Detail = nil
	if ev.Validate() == nil { t.Fatal("required message field must be checked") }
	ev.Detail = &Detail{}
	ev.Status = ""
	if ev.Validate() == nil { t.Fatal("required enum field must be checked") }
}
`
	for name, content := range map[string]string{"go.mod": goMod, out.GoFilename: string(out.GoCode), "gen_test.go": testSrc} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command("go", "test", "./...")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=-mod=mod")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("generated OneWay-only code failed to compile/test: %v\n%s\n%s", err, b, out.GoCode)
	}
}

func TestGenerateSanitizesIdentifiersAndPackage(t *testing.T) {
	t.Parallel()
	s := &ir.Schema{
		Package:  "acme.type",
		Messages: []*ir.MessageType{{Name: "1st message", Fields: []*ir.Field{{Name: "2fa code", Number: 1, Type: "string"}}}},
	}
	out, err := codegen.Generate(s, codegen.Options{})
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	checkImportsExact(t, out.GoCode)
	code := string(out.GoCode)
	if !strings.Contains(code, "package _type") || !strings.Contains(code, "type X1stMessage struct") || !strings.Contains(code, "X2faCode string") {
		t.Fatalf("identifiers not sanitized:\n%s", code)
	}
}
