// Package protoparser parses Proto3 DSL files (including Argos HTTP, validation,
// sensitivity, MQ, and Agent tool options) into schema/ir.Schema using zero external dependencies.
package protoparser

import (
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/schema/ir"
)

const (
	minProtoFieldNumber      = 1
	maxProtoFieldNumber      = 536870911 // 2^29 - 1
	reservedProtoFieldMin    = 19000
	reservedProtoFieldMax    = 19999
)

type tokKind int

const (
	tokEOF tokKind = iota
	tokIdent
	tokString
	tokNumber
	tokSym
)

type token struct {
	kind tokKind
	val  string
	line int
	doc  string
}

type importDecl struct {
	path   string
	public bool
	weak   bool
	line   int
}

// Parse parses single-file Proto3 source text into an ir.Schema without filesystem import loading.
func Parse(src string) (*ir.Schema, error) {
	p, err := parseSingleRaw(src)
	if err != nil {
		return nil, err
	}
	p.resolveTypeRefs()
	return p.schema, nil
}

func parseSingleRaw(src string) (*parser, error) {
	tokens, err := tokenize(src)
	if err != nil {
		return nil, err
	}
	p := &parser{
		tokens:     tokens,
		schema:     &ir.Schema{Syntax: "proto3"},
		msgScopes:  make(map[*ir.MessageType][]string),
		enumScopes: make(map[*ir.EnumType][]string),
		defNames:   make(map[string]string),
	}
	if err := p.parseFile(); err != nil {
		return nil, err
	}
	return p, nil
}

type parser struct {
	tokens     []token
	pos        int
	schema     *ir.Schema
	imports    []importDecl
	msgScopes  map[*ir.MessageType][]string
	enumScopes map[*ir.EnumType][]string
	defNames   map[string]string // canonical "Outer.Inner" or "Outer_Inner" -> IR Name ("Outer_Inner")
}

func (p *parser) peek() token {
	if p.pos >= len(p.tokens) {
		line := 1
		if len(p.tokens) > 0 {
			line = p.tokens[len(p.tokens)-1].line
		}
		return token{kind: tokEOF, line: line}
	}
	return p.tokens[p.pos]
}

func (p *parser) next() token {
	t := p.peek()
	if p.pos < len(p.tokens) {
		p.pos++
	}
	return t
}

func (p *parser) expectSym(sym string) error {
	t := p.next()
	if t.kind != tokSym || t.val != sym {
		return errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: expected %q, got %q", t.line, sym, t.val)
	}
	return nil
}

// readString consumes one or more adjacent string literal tokens and concatenates them.
func (p *parser) readString() (string, error) {
	t := p.next()
	if t.kind != tokString {
		return "", errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: expected string literal, got %q", t.line, t.val)
	}
	if p.peek().kind != tokString {
		return t.val, nil
	}
	var sb strings.Builder
	sb.WriteString(t.val)
	for p.peek().kind == tokString {
		sb.WriteString(p.next().val)
	}
	return sb.String(), nil
}

func (p *parser) parseFile() error {
	for {
		t := p.peek()
		if t.kind == tokEOF {
			return nil
		}
		if t.kind == tokSym && t.val == ";" {
			p.next()
			continue
		}
		if t.kind != tokIdent {
			return errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: unexpected token %q", t.line, t.val)
		}
		switch t.val {
		case "syntax":
			p.next()
			if err := p.expectSym("="); err != nil {
				return err
			}
			val, err := p.readString()
			if err != nil {
				return err
			}
			p.schema.Syntax = val
			if err := p.expectSym(";"); err != nil {
				return err
			}
		case "package":
			p.next()
			q, err := p.readQualifiedIdent(false)
			if err != nil {
				return err
			}
			p.schema.Package = q
			if err := p.expectSym(";"); err != nil {
				return err
			}
		case "import":
			impTok := p.next()
			var isPub, isWeak bool
			if p.peek().kind == tokIdent && (p.peek().val == "public" || p.peek().val == "weak") {
				mod := p.next().val
				isPub = mod == "public"
				isWeak = mod == "weak"
			}
			impPath, err := p.readString()
			if err != nil {
				return err
			}
			if strings.TrimSpace(impPath) == "" {
				return errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: empty import path", impTok.line)
			}
			if err := p.expectSym(";"); err != nil {
				return err
			}
			p.imports = append(p.imports, importDecl{
				path:   impPath,
				public: isPub,
				weak:   isWeak,
				line:   impTok.line,
			})
			p.schema.Imports = append(p.schema.Imports, impPath)
		case "option":
			p.next()
			name, val, err := p.readOption()
			if err != nil {
				return err
			}
			if name == "go_package" {
				if s, ok := val.(string); ok {
					p.schema.GoPackage = s
				}
			}
		case "enum":
			if err := p.parseEnum(nil); err != nil {
				return err
			}
		case "message":
			if err := p.parseMessage(nil); err != nil {
				return err
			}
		case "service":
			if err := p.parseService(); err != nil {
				return err
			}
		case "extend":
			if err := p.skipExtend(); err != nil {
				return err
			}
		default:
			return errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: unsupported top-level keyword %q", t.line, t.val)
		}
	}
}

func (p *parser) registerTypeScope(scope []string, irName string) {
	dotName := strings.Join(scope, ".")
	p.defNames[dotName] = irName
	p.defNames[irName] = irName
}

func (p *parser) parseEnum(parentScope []string) error {
	kw := p.next() // enum
	nameTok := p.next()
	if nameTok.kind != tokIdent {
		return errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: expected enum name, got %q", nameTok.line, nameTok.val)
	}
	scope := append(append([]string(nil), parentScope...), nameTok.val)
	irName := strings.Join(scope, "_")
	if err := p.expectSym("{"); err != nil {
		return err
	}
	en := &ir.EnumType{
		Name:        irName,
		Description: kw.doc,
		Values:      []ir.EnumValue{},
		Scope:       scope,
	}
	for p.peek().kind != tokEOF && !(p.peek().kind == tokSym && p.peek().val == "}") {
		t := p.peek()
		if t.kind == tokSym && t.val == ";" {
			p.next()
			continue
		}
		if t.kind == tokIdent && t.val == "option" {
			p.next()
			if _, _, err := p.readOption(); err != nil {
				return err
			}
			continue
		}
		if t.kind == tokIdent && t.val == "reserved" {
			if err := p.parseReserved(); err != nil {
				return err
			}
			continue
		}
		vTok := p.next()
		if vTok.kind != tokIdent {
			return errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: expected enum value name, got %q", vTok.line, vTok.val)
		}
		if err := p.expectSym("="); err != nil {
			return err
		}
		numTok := p.next()
		if numTok.kind != tokNumber {
			return errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: expected enum number, got %q", numTok.line, numTok.val)
		}
		num, err := strconv.ParseInt(numTok.val, 0, 32)
		if err != nil {
			return errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: invalid enum number %q", numTok.line, numTok.val)
		}
		if p.peek().kind == tokSym && p.peek().val == "[" {
			if _, err := p.readBracketOptions(); err != nil {
				return err
			}
		}
		if err := p.expectSym(";"); err != nil {
			return err
		}
		en.Values = append(en.Values, ir.EnumValue{Name: vTok.val, Number: int32(num)})
	}
	if err := p.expectSym("}"); err != nil {
		return err
	}
	p.registerTypeScope(scope, irName)
	p.enumScopes[en] = scope
	p.schema.Enums = append(p.schema.Enums, en)
	return nil
}

func (p *parser) parseMessage(parentScope []string) error {
	kw := p.next() // message
	nameTok := p.next()
	if nameTok.kind != tokIdent {
		return errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: expected message name, got %q", nameTok.line, nameTok.val)
	}
	scope := append(append([]string(nil), parentScope...), nameTok.val)
	irName := strings.Join(scope, "_")
	if err := p.expectSym("{"); err != nil {
		return err
	}
	msg := &ir.MessageType{
		Name:        irName,
		Description: kw.doc,
		Fields:      []*ir.Field{},
		Scope:       scope,
	}
	for p.peek().kind != tokEOF && !(p.peek().kind == tokSym && p.peek().val == "}") {
		t := p.peek()
		if t.kind == tokSym && t.val == ";" {
			p.next()
			continue
		}
		if t.kind == tokIdent {
			switch t.val {
			case "message":
				if err := p.parseMessage(scope); err != nil {
					return err
				}
				continue
			case "enum":
				if err := p.parseEnum(scope); err != nil {
					return err
				}
				continue
			case "option":
				p.next()
				if _, _, err := p.readOption(); err != nil {
					return err
				}
				continue
			case "reserved":
				if err := p.parseReserved(); err != nil {
					return err
				}
				continue
			case "extend":
				if err := p.skipExtend(); err != nil {
					return err
				}
				continue
			case "oneof":
				if err := p.parseOneof(msg); err != nil {
					return err
				}
				continue
			}
		}
		f, err := p.parseField(false)
		if err != nil {
			return err
		}
		msg.Fields = append(msg.Fields, f)
	}
	if err := p.expectSym("}"); err != nil {
		return err
	}
	p.registerTypeScope(scope, irName)
	p.msgScopes[msg] = scope
	p.schema.Messages = append(p.schema.Messages, msg)
	return nil
}

func (p *parser) skipExtend() error {
	p.next() // extend
	if _, err := p.readQualifiedIdent(true); err != nil {
		return err
	}
	if err := p.expectSym("{"); err != nil {
		return err
	}
	depth := 1
	for depth > 0 {
		t := p.next()
		if t.kind == tokEOF {
			return errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: unterminated extend block", t.line)
		}
		if t.kind == tokSym {
			if t.val == "{" {
				depth++
			} else if t.val == "}" {
				depth--
			}
		}
	}
	return nil
}

func (p *parser) parseOneof(msg *ir.MessageType) error {
	p.next() // oneof
	nameTok := p.next()
	if nameTok.kind != tokIdent {
		return errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: expected oneof name, got %q", nameTok.line, nameTok.val)
	}
	if err := p.expectSym("{"); err != nil {
		return err
	}
	oneofName := nameTok.val
	seenOneof := false
	for _, existing := range msg.Oneofs {
		if existing == oneofName {
			seenOneof = true
			break
		}
	}
	if !seenOneof {
		msg.Oneofs = append(msg.Oneofs, oneofName)
	}
	for p.peek().kind != tokEOF && !(p.peek().kind == tokSym && p.peek().val == "}") {
		t := p.peek()
		if t.kind == tokSym && t.val == ";" {
			p.next()
			continue
		}
		if t.kind == tokIdent && t.val == "option" {
			p.next()
			if _, _, err := p.readOption(); err != nil {
				return err
			}
			continue
		}
		f, err := p.parseField(true)
		if err != nil {
			return err
		}
		f.Oneof = oneofName
		msg.Fields = append(msg.Fields, f)
	}
	return p.expectSym("}")
}

func (p *parser) parseReserved() error {
	kw := p.next() // reserved
	if p.peek().kind == tokSym && p.peek().val == ";" {
		return errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: empty reserved statement", kw.line)
	}
	if p.peek().kind == tokString {
		for {
			if _, err := p.readString(); err != nil {
				return err
			}
			if p.peek().kind == tokSym && p.peek().val == "," {
				p.next()
				continue
			}
			break
		}
		return p.expectSym(";")
	}
	for {
		lo := p.next()
		if lo.kind != tokNumber {
			return errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: expected number or string in reserved statement, got %q", lo.line, lo.val)
		}
		if _, err := strconv.ParseInt(lo.val, 0, 64); err != nil {
			return errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: invalid reserved number %q", lo.line, lo.val)
		}
		if p.peek().kind == tokIdent && p.peek().val == "to" {
			p.next()
			hi := p.next()
			if !(hi.kind == tokIdent && hi.val == "max") {
				if hi.kind != tokNumber {
					return errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: expected upper range bound or 'max', got %q", hi.line, hi.val)
				}
				if _, err := strconv.ParseInt(hi.val, 0, 64); err != nil {
					return errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: invalid reserved upper bound %q", hi.line, hi.val)
				}
			}
		}
		if p.peek().kind == tokSym && p.peek().val == "," {
			p.next()
			continue
		}
		break
	}
	return p.expectSym(";")
}

func (p *parser) parseField(inOneof bool) (*ir.Field, error) {
	first := p.next()
	f := &ir.Field{
		Description: first.doc,
	}

	switch {
	case first.kind == tokIdent && first.val == "repeated":
		if inOneof {
			return nil, errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: oneof field cannot be repeated", first.line)
		}
		f.Repeated = true
		typ, err := p.readQualifiedIdent(true)
		if err != nil {
			return nil, err
		}
		f.Type = typ
	case first.kind == tokIdent && first.val == "optional":
		if inOneof {
			return nil, errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: oneof field cannot be marked optional", first.line)
		}
		f.Optional = true
		typ, err := p.readQualifiedIdent(true)
		if err != nil {
			return nil, err
		}
		f.Type = typ
	case first.kind == tokIdent && first.val == "map" && p.peek().kind == tokSym && p.peek().val == "<":
		if inOneof {
			return nil, errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: oneof field cannot be a map", first.line)
		}
		if err := p.expectSym("<"); err != nil {
			return nil, err
		}
		kt, err := p.readQualifiedIdent(true)
		if err != nil {
			return nil, err
		}
		if err := p.expectSym(","); err != nil {
			return nil, err
		}
		vt, err := p.readQualifiedIdent(true)
		if err != nil {
			return nil, err
		}
		if err := p.expectSym(">"); err != nil {
			return nil, err
		}
		f.MapKeyType = kt
		f.MapValueType = vt
		f.Type = "map"
	default:
		p.pos--
		typ, err := p.readQualifiedIdent(true)
		if err != nil {
			return nil, err
		}
		f.Type = typ
	}

	nameTok := p.next()
	if nameTok.kind != tokIdent {
		return nil, errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: expected field name, got %q", nameTok.line, nameTok.val)
	}
	f.Name = nameTok.val
	f.JSONName = snakeToLowerCamelIfNeeded(f.Name)

	if err := p.expectSym("="); err != nil {
		return nil, err
	}
	numTok := p.next()
	tagNum, err := parseProtoFieldTag(numTok)
	if err != nil {
		return nil, err
	}
	f.Number = tagNum

	if p.peek().kind == tokSym && p.peek().val == "[" {
		opts, err := p.readBracketOptions()
		if err != nil {
			return nil, err
		}
		applyFieldOptions(f, opts)
	}
	if err := p.expectSym(";"); err != nil {
		return nil, err
	}
	return f, nil
}

func parseProtoFieldTag(tok token) (int, error) {
	if tok.kind != tokNumber || strings.Contains(tok.val, ".") {
		return 0, errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: invalid field tag number %q", tok.line, tok.val)
	}
	n, err := strconv.ParseInt(tok.val, 0, 64)
	if err != nil {
		return 0, errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: invalid field tag number %q", tok.line, tok.val)
	}
	if n < minProtoFieldNumber || n > maxProtoFieldNumber {
		return 0, errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: field tag number %d out of range [%d, %d]",
			tok.line, n, minProtoFieldNumber, maxProtoFieldNumber)
	}
	if n >= reservedProtoFieldMin && n <= reservedProtoFieldMax {
		return 0, errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: field tag number %d is in protobuf reserved range [%d, %d]",
			tok.line, n, reservedProtoFieldMin, reservedProtoFieldMax)
	}
	return int(n), nil
}

func (p *parser) parseService() error {
	kw := p.next() // service
	nameTok := p.next()
	if nameTok.kind != tokIdent {
		return errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: expected service name, got %q", nameTok.line, nameTok.val)
	}
	if err := p.expectSym("{"); err != nil {
		return err
	}
	fullSvc := nameTok.val
	if p.schema.Package != "" {
		fullSvc = p.schema.Package + "." + nameTok.val
	}
	svc := &ir.ServiceDef{
		Name:        nameTok.val,
		FullName:    fullSvc,
		Description: kw.doc,
		Methods:     []*ir.MethodDef{},
	}
	for p.peek().kind != tokEOF && !(p.peek().kind == tokSym && p.peek().val == "}") {
		t := p.peek()
		if t.kind == tokSym && t.val == ";" {
			p.next()
			continue
		}
		if t.kind == tokIdent && t.val == "option" {
			p.next()
			if _, _, err := p.readOption(); err != nil {
				return err
			}
			continue
		}
		if t.kind == tokIdent && t.val == "rpc" {
			m, err := p.parseRPC()
			if err != nil {
				return err
			}
			svc.Methods = append(svc.Methods, m)
			continue
		}
		return errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: unexpected token %q in service", t.line, t.val)
	}
	if err := p.expectSym("}"); err != nil {
		return err
	}
	p.schema.Services = append(p.schema.Services, svc)
	return nil
}

func (p *parser) parseRPC() (*ir.MethodDef, error) {
	kw := p.next() // rpc
	nameTok := p.next()
	if nameTok.kind != tokIdent {
		return nil, errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: expected rpc method name, got %q", nameTok.line, nameTok.val)
	}
	m := &ir.MethodDef{
		Name:        nameTok.val,
		Description: kw.doc,
	}
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	if p.peek().kind == tokIdent && p.peek().val == "stream" {
		p.next()
		m.ClientStreaming = true
	}
	inType, err := p.readQualifiedIdent(true)
	if err != nil {
		return nil, err
	}
	m.InputType = inType
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}
	if rt := p.next(); rt.kind != tokIdent || rt.val != "returns" {
		return nil, errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: expected returns, got %q", rt.line, rt.val)
	}
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	if p.peek().kind == tokIdent && p.peek().val == "stream" {
		p.next()
		m.ServerStreaming = true
	}
	outType, err := p.readQualifiedIdent(true)
	if err != nil {
		return nil, err
	}
	m.OutputType = outType
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}

	if p.peek().kind == tokSym && p.peek().val == "{" {
		p.next()
		for p.peek().kind != tokEOF && !(p.peek().kind == tokSym && p.peek().val == "}") {
			if p.peek().kind == tokSym && p.peek().val == ";" {
				p.next()
				continue
			}
			if p.peek().kind == tokIdent && p.peek().val == "option" {
				p.next()
				optName, optVal, err := p.readOption()
				if err != nil {
					return nil, err
				}
				applyMethodOption(m, optName, optVal)
			} else {
				tok := p.peek()
				return nil, errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: unexpected token %q in rpc option block", tok.line, tok.val)
			}
		}
		if err := p.expectSym("}"); err != nil {
			return nil, err
		}
	} else {
		if err := p.expectSym(";"); err != nil {
			return nil, err
		}
	}
	return m, nil
}

func (p *parser) readQualifiedIdent(preserveLeadingDot bool) (string, error) {
	leadingDot := false
	if p.peek().kind == tokSym && p.peek().val == "." {
		p.next()
		leadingDot = preserveLeadingDot
	}
	t := p.next()
	if t.kind != tokIdent {
		return "", errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: expected identifier, got %q", t.line, t.val)
	}
	parts := []string{t.val}
	for p.peek().kind == tokSym && p.peek().val == "." {
		p.next()
		sub := p.next()
		if sub.kind != tokIdent {
			return "", errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: expected identifier after '.'", sub.line)
		}
		parts = append(parts, sub.val)
	}
	joined := strings.Join(parts, ".")
	if leadingDot {
		return "." + joined, nil
	}
	return joined, nil
}

func (p *parser) resolveTypeRefs() {
	for _, msg := range p.schema.Messages {
		scope := p.msgScopes[msg]
		for _, f := range msg.Fields {
			if f.MapKeyType != "" {
				f.MapKeyType = p.resolveSingleType(f.MapKeyType, scope)
				f.MapValueType = p.resolveSingleType(f.MapValueType, scope)
			} else {
				f.Type = p.resolveSingleType(f.Type, scope)
			}
		}
	}
	for _, svc := range p.schema.Services {
		for _, m := range svc.Methods {
			m.InputType = p.resolveSingleType(m.InputType, nil)
			m.OutputType = p.resolveSingleType(m.OutputType, nil)
		}
	}
}

func (p *parser) resolveSingleType(raw string, scope []string) string {
	if raw == "" {
		return ""
	}
	if !strings.HasPrefix(raw, ".") && isProtoBuiltinScalar(raw) {
		return raw
	}
	if strings.HasPrefix(raw, ".") {
		trimmed := strings.TrimPrefix(raw, ".")
		if p.schema.Package != "" {
			if withoutPkg, ok := strings.CutPrefix(trimmed, p.schema.Package+"."); ok {
				if irName, exists := p.defNames[withoutPkg]; exists {
					return irName
				}
			}
		}
		if irName, exists := p.defNames[trimmed]; exists {
			return irName
		}
		if wkt, ok := ir.LookupWKT(trimmed); ok {
			return wkt.CanonicalName
		}
		return trimmed
	}

	// Lexical lookup from innermost enclosing message scope outward to package root.
	for k := len(scope); k >= 0; k-- {
		cand := raw
		if k > 0 {
			cand = strings.Join(scope[:k], ".") + "." + raw
		}
		if irName, exists := p.defNames[cand]; exists {
			return irName
		}
	}
	if p.schema.Package != "" {
		if withoutPkg, ok := strings.CutPrefix(raw, p.schema.Package+"."); ok {
			if irName, exists := p.defNames[withoutPkg]; exists {
				return irName
			}
		}
		if wkt, ok := ir.LookupWKT(p.schema.Package + "." + raw); ok {
			return wkt.CanonicalName
		}
	}
	if wkt, ok := ir.LookupWKT(raw); ok {
		return wkt.CanonicalName
	}
	return raw
}

func isProtoBuiltinScalar(t string) bool {
	switch t {
	case "double", "float",
		"int32", "int64", "uint32", "uint64",
		"sint32", "sint64",
		"fixed32", "fixed64", "sfixed32", "sfixed64",
		"bool", "string", "bytes":
		return true
	default:
		return false
	}
}

func (p *parser) readOptionName() (string, error) {
	var b strings.Builder
	for {
		t := p.peek()
		if t.kind == tokSym && t.val == "=" {
			break
		}
		if t.kind == tokEOF {
			return "", errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: unexpected EOF in option name", t.line)
		}
		p.next()
		if t.kind == tokSym && (t.val == "(" || t.val == ")") {
			continue
		}
		b.WriteString(t.val)
	}
	name := strings.TrimSpace(b.String())
	if name == "" {
		return "", errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: empty option name", p.peek().line)
	}
	return name, nil
}

func (p *parser) readOption() (string, any, error) {
	name, err := p.readOptionName()
	if err != nil {
		return "", nil, err
	}
	if err := p.expectSym("="); err != nil {
		return "", nil, err
	}
	val, err := p.readOptionValue()
	if err != nil {
		return "", nil, err
	}
	if err := p.expectSym(";"); err != nil {
		return "", nil, err
	}
	return name, val, nil
}

func (p *parser) readBracketOptions() (map[string]any, error) {
	if err := p.expectSym("["); err != nil {
		return nil, err
	}
	out := make(map[string]any)
	for p.peek().kind != tokEOF && !(p.peek().kind == tokSym && p.peek().val == "]") {
		name, err := p.readOptionName()
		if err != nil {
			return nil, err
		}
		if err := p.expectSym("="); err != nil {
			return nil, err
		}
		val, err := p.readOptionValue()
		if err != nil {
			return nil, err
		}
		out[name] = val
		if p.peek().kind == tokSym && p.peek().val == "," {
			p.next()
		}
	}
	if err := p.expectSym("]"); err != nil {
		return nil, err
	}
	return out, nil
}

func (p *parser) readOptionValue() (any, error) {
	t := p.peek()
	if t.kind == tokEOF {
		return nil, errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: unexpected EOF in option value", t.line)
	}
	if t.kind == tokSym && t.val == "{" {
		p.next()
		m := make(map[string]any)
		for p.peek().kind != tokEOF && !(p.peek().kind == tokSym && p.peek().val == "}") {
			kTok := p.next()
			if kTok.kind != tokIdent && kTok.kind != tokString {
				return nil, errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: expected field key in option object, got %q", kTok.line, kTok.val)
			}
			if p.peek().kind == tokSym && p.peek().val == ":" {
				p.next()
			}
			v, err := p.readOptionValue()
			if err != nil {
				return nil, err
			}
			m[kTok.val] = v
			if p.peek().kind == tokSym && (p.peek().val == "," || p.peek().val == ";") {
				p.next()
			}
		}
		if err := p.expectSym("}"); err != nil {
			return nil, err
		}
		return m, nil
	}
	if t.kind == tokSym && t.val == "[" {
		p.next()
		arr := make([]any, 0)
		for p.peek().kind != tokEOF && !(p.peek().kind == tokSym && p.peek().val == "]") {
			elem, err := p.readOptionValue()
			if err != nil {
				return nil, err
			}
			arr = append(arr, elem)
			if p.peek().kind == tokSym && p.peek().val == "," {
				p.next()
			}
		}
		if err := p.expectSym("]"); err != nil {
			return nil, err
		}
		return arr, nil
	}
	if t.kind == tokString {
		return p.readString()
	}
	p.next()
	switch t.kind {
	case tokNumber:
		if strings.ContainsAny(t.val, ".eE") && !strings.HasPrefix(strings.ToLower(t.val), "0x") {
			f, err := strconv.ParseFloat(t.val, 64)
			if err != nil {
				return nil, errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: invalid float %q", t.line, t.val)
			}
			return f, nil
		}
		n, err := strconv.ParseInt(t.val, 0, 64)
		if err != nil {
			if u, uerr := strconv.ParseUint(t.val, 0, 64); uerr == nil {
				return u, nil
			}
			// Fall back to float64 if integer exceeds uint64 (or negative int64 overflow).
			f, ferr := strconv.ParseFloat(t.val, 64)
			if ferr != nil {
				return nil, errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: invalid number %q", t.line, t.val)
			}
			return f, nil
		}
		return n, nil
	case tokIdent:
		if t.val == "true" {
			return true, nil
		}
		if t.val == "false" {
			return false, nil
		}
		return t.val, nil
	default:
		return nil, errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: unexpected option value token %q", t.line, t.val)
	}
}

func ensureValidateRule(f *ir.Field) *ir.ValidateRule {
	if f.Validate == nil {
		f.Validate = &ir.ValidateRule{}
	}
	return f.Validate
}

func applyValidateSubOption(vr *ir.ValidateRule, key string, val any) {
	switch key {
	case "required":
		if b, ok := val.(bool); ok {
			vr.Required = b
		}
	case "min_len":
		if n, ok := asInt(val); ok {
			vr.MinLen = &n
		}
	case "max_len":
		if n, ok := asInt(val); ok {
			vr.MaxLen = &n
		}
	case "pattern":
		if s, ok := val.(string); ok {
			vr.Pattern = s
		}
	case "min":
		if i64, ok := val.(int64); ok {
			vr.MinInt = &i64
		} else if u64, ok := val.(uint64); ok {
			vr.MinUint = &u64
		}
		if n, ok := asFloat(val); ok {
			vr.Min = &n
		}
	case "max":
		if i64, ok := val.(int64); ok {
			vr.MaxInt = &i64
		} else if u64, ok := val.(uint64); ok {
			vr.MaxUint = &u64
		}
		if n, ok := asFloat(val); ok {
			vr.Max = &n
		}
	case "enum":
		if strs, ok := asStringSlice(val); ok {
			vr.Enum = strs
		}
	}
}

func applyFieldOptions(f *ir.Field, opts map[string]any) {
	keys := make([]string, 0, len(opts))
	for k := range opts {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		v := opts[k]
		switch {
		case k == "json_name":
			if s, ok := v.(string); ok {
				f.JSONName = s
			}
		case k == "argos.sensitive" || k == "sensitive":
			if b, ok := v.(bool); ok {
				f.Sensitive = b
			}
		case k == "argos.description" || k == "description":
			if s, ok := v.(string); ok {
				f.Description = s
			}
		case k == "argos.example" || k == "example":
			if s, ok := v.(string); ok {
				f.Example = s
			}
		case k == "argos.http_source" || k == "http_source":
			if s, ok := v.(string); ok {
				switch strings.ToLower(strings.TrimSpace(s)) {
				case "path":
					f.HTTPSource = contract.ParamPath
				case "query":
					f.HTTPSource = contract.ParamQuery
				case "header":
					f.HTTPSource = contract.ParamHeader
				case "cookie":
					f.HTTPSource = contract.ParamCookie
				case "body":
					f.HTTPSource = contract.ParamBody
				}
			}
		case k == "argos.http_param" || k == "argos.http_name" || k == "http_param_name":
			if s, ok := v.(string); ok {
				f.HTTPParamName = s
			}
		case k == "argos.validate" || k == "validate":
			if m, ok := v.(map[string]any); ok {
				vr := ensureValidateRule(f)
				subKeys := make([]string, 0, len(m))
				for sk := range m {
					subKeys = append(subKeys, sk)
				}
				sort.Strings(subKeys)
				for _, sk := range subKeys {
					applyValidateSubOption(vr, sk, m[sk])
				}
			}
		case strings.HasPrefix(k, "argos.validate."):
			vr := ensureValidateRule(f)
			applyValidateSubOption(vr, strings.TrimPrefix(k, "argos.validate."), v)
		case strings.HasPrefix(k, "validate."):
			vr := ensureValidateRule(f)
			applyValidateSubOption(vr, strings.TrimPrefix(k, "validate."), v)
		}
	}
}

func applyToolSubOption(m *ir.MethodDef, key string, val any) {
	switch key {
	case "hidden":
		if b, ok := val.(bool); ok {
			m.Tool.Hidden = b
		}
	case "exposed":
		if b, ok := val.(bool); ok {
			m.Tool.Exposed = &b
		}
	case "name":
		if s, ok := val.(string); ok {
			m.Tool.Name = s
		}
	case "title":
		if s, ok := val.(string); ok {
			m.Tool.Title = s
		}
	case "stream_mode":
		if s, ok := val.(string); ok {
			m.Tool.StreamMode = s
		}
	case "max_items":
		if n, ok := asInt(val); ok {
			m.Tool.MaxItems = n
		}
	}
}

func applyMethodOption(m *ir.MethodDef, name string, val any) {
	switch {
	case name == "argos.description" || name == "description":
		if s, ok := val.(string); ok {
			m.Description = s
		}
	case name == "argos.example" || name == "example":
		if s, ok := val.(string); ok {
			m.Examples = append(m.Examples, s)
		} else if strs, ok := asStringSlice(val); ok {
			m.Examples = append(m.Examples, strs...)
		}
	case name == "argos.idempotent" || name == "idempotent":
		if b, ok := val.(bool); ok {
			m.Idempotent = b
		}
	case name == "idempotency_level":
		if s, ok := val.(string); ok {
			switch s {
			case "NO_SIDE_EFFECTS":
				m.Idempotent = true
				m.SideEffect = contract.SideEffectReadOnly
			case "IDEMPOTENT":
				m.Idempotent = true
			}
		}
	case name == "argos.side_effect" || name == "side_effect":
		if s, ok := val.(string); ok {
			m.SideEffect = contract.SideEffect(s)
		}
	case name == "argos.one_way" || name == "one_way":
		if b, ok := val.(bool); ok {
			m.OneWay = b
		}
	case name == "argos.mq_topic" || name == "mq_topic":
		if s, ok := val.(string); ok {
			m.MQ = &contract.MQBinding{Topic: s}
		}
	case name == "argos.tool" || name == "tool":
		if tm, ok := val.(map[string]any); ok {
			subKeys := make([]string, 0, len(tm))
			for sk := range tm {
				subKeys = append(subKeys, sk)
			}
			sort.Strings(subKeys)
			for _, sk := range subKeys {
				applyToolSubOption(m, sk, tm[sk])
			}
		}
	case name == "argos.tool_hidden" || name == "argos.tool.hidden" || name == "tool_hidden":
		if b, ok := val.(bool); ok {
			m.Tool.Hidden = b
		}
	case name == "argos.tool_exposed" || name == "argos.tool.exposed" || name == "tool_exposed":
		if b, ok := val.(bool); ok {
			m.Tool.Exposed = &b
		}
	case name == "argos.tool_name" || name == "argos.tool.name" || name == "tool_name":
		if s, ok := val.(string); ok {
			m.Tool.Name = s
		}
	case name == "argos.tool_title" || name == "argos.tool.title" || name == "tool_title":
		if s, ok := val.(string); ok {
			m.Tool.Title = s
		}
	case name == "argos.tool_stream_mode" || name == "argos.tool.stream_mode" || name == "tool_stream_mode":
		if s, ok := val.(string); ok {
			m.Tool.StreamMode = s
		}
	case name == "argos.tool_max_items" || name == "argos.tool.max_items" || name == "tool_max_items":
		if n, ok := asInt(val); ok {
			m.Tool.MaxItems = n
		}
	case name == "argos.http" || name == "google.api.http":
		if hm, ok := val.(map[string]any); ok {
			for _, verb := range []string{"get", "post", "put", "delete", "patch"} {
				if path, ok := hm[verb].(string); ok {
					m.HTTP = &contract.HTTPBinding{
						Method: strings.ToUpper(verb),
						Path:   path,
					}
					break
				}
			}
		}
	case strings.HasPrefix(name, "argos.http.") || strings.HasPrefix(name, "google.api.http."):
		verb := name[strings.LastIndex(name, ".")+1:]
		switch verb {
		case "get", "post", "put", "delete", "patch":
			if path, ok := val.(string); ok {
				m.HTTP = &contract.HTTPBinding{
					Method: strings.ToUpper(verb),
					Path:   path,
				}
			}
		}
	}
}

func asStringSlice(v any) ([]string, bool) {
	switch arr := v.(type) {
	case []string:
		return append([]string(nil), arr...), true
	case []any:
		out := make([]string, 0, len(arr))
		for _, elem := range arr {
			s, ok := elem.(string)
			if !ok {
				return nil, false
			}
			out = append(out, s)
		}
		return out, true
	default:
		return nil, false
	}
}

func asInt(v any) (int, bool) {
	switch x := v.(type) {
	case int64:
		return int(x), true
	case uint64:
		if int64(x) >= 0 {
			return int(x), true
		}
		return 0, false
	case int:
		return x, true
	case float64:
		return int(x), true
	default:
		return 0, false
	}
}

func asFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case int64:
		return float64(x), true
	case uint64:
		return float64(x), true
	case int:
		return float64(x), true
	default:
		return 0, false
	}
}

func snakeToLowerCamelIfNeeded(s string) string {
	// Keep snake_case JSON names predictable if callers use snake_case;
	// here we preserve field name as JSONName by default for Proto/HTTP JSON parity.
	return s
}

func tokenize(src string) ([]token, error) {
	// Strip UTF-8 BOM if present at start of file.
	src = strings.TrimPrefix(src, "\uFEFF")

	var tokens []token
	line := 1
	lastTokLine := 0
	var pendingDoc []string

	flushDoc := func() string {
		if len(pendingDoc) == 0 {
			return ""
		}
		res := strings.Join(pendingDoc, " ")
		pendingDoc = nil
		return res
	}

	i := 0
	for i < len(src) {
		r, width := utf8.DecodeRuneInString(src[i:])
		if r == utf8.RuneError && width == 1 {
			return nil, errors.Newf(errors.CodeInvalidArgument, "invalid UTF-8 byte 0x%02x at line %d", src[i], line)
		}
		if r == '\n' {
			line++
			i++
			continue
		}
		if unicode.IsSpace(r) {
			i += width
			continue
		}
		// Line comment
		if r == '/' && i+1 < len(src) && src[i+1] == '/' {
			isTrailingInline := lastTokLine == line
			i += 2
			start := i
			for i < len(src) && src[i] != '\n' {
				i++
			}
			if !isTrailingInline {
				txt := strings.TrimSpace(src[start:i])
				if txt != "" {
					pendingDoc = append(pendingDoc, txt)
				}
			}
			continue
		}
		// Block comment
		if r == '/' && i+1 < len(src) && src[i+1] == '*' {
			startLine := line
			i += 2
			for i+1 < len(src) && !(src[i] == '*' && src[i+1] == '/') {
				if src[i] == '\n' {
					line++
				}
				i++
			}
			if i+1 >= len(src) {
				return nil, errors.Newf(errors.CodeInvalidArgument, "unterminated block comment at line %d", startLine)
			}
			i += 2
			continue
		}
		// String literal
		if r == '"' || r == '\'' {
			quote := byte(r)
			startLine := line
			i++
			var sb strings.Builder
			for i < len(src) && src[i] != quote {
				if src[i] == '\n' {
					line++
					sb.WriteByte('\n')
					i++
					continue
				}
				if src[i] == '\\' {
					if i+1 >= len(src) {
						return nil, errors.Newf(errors.CodeInvalidArgument, "unterminated string literal at line %d", startLine)
					}
					i++
					esc := src[i]
					i++
					switch esc {
					case 'n':
						sb.WriteByte('\n')
					case 'r':
						sb.WriteByte('\r')
					case 't':
						sb.WriteByte('\t')
					case 'a':
						sb.WriteByte('\a')
					case 'b':
						sb.WriteByte('\b')
					case 'f':
						sb.WriteByte('\f')
					case 'v':
						sb.WriteByte('\v')
					case '\\':
						sb.WriteByte('\\')
					case '\'':
						sb.WriteByte('\'')
					case '"':
						sb.WriteByte('"')
					case '?':
						sb.WriteByte('?')
					case '\n':
						line++
					case 'x', 'X':
						end := i
						for end < len(src) && end-i < 2 && isHexDigit(src[end]) {
							end++
						}
						if end == i {
							return nil, errors.Newf(errors.CodeInvalidArgument, "invalid hex escape in string literal at line %d", line)
						}
						v, _ := strconv.ParseUint(src[i:end], 16, 8)
						sb.WriteByte(byte(v))
						i = end
					case 'u', 'U':
						need := 4
						if esc == 'U' {
							need = 8
						}
						if i+need > len(src) {
							return nil, errors.Newf(errors.CodeInvalidArgument, "incomplete unicode escape in string literal at line %d", line)
						}
						for k := 0; k < need; k++ {
							if !isHexDigit(src[i+k]) {
								return nil, errors.Newf(errors.CodeInvalidArgument, "invalid unicode escape in string literal at line %d", line)
							}
						}
						v, err := strconv.ParseUint(src[i:i+need], 16, 32)
						if err != nil || !utf8.ValidRune(rune(v)) {
							return nil, errors.Newf(errors.CodeInvalidArgument, "invalid unicode code point in string literal at line %d", line)
						}
						sb.WriteRune(rune(v))
						i += need
					default:
						if esc >= '0' && esc <= '7' {
							val := uint64(esc - '0')
							for count := 0; count < 2 && i < len(src) && src[i] >= '0' && src[i] <= '7'; count++ {
								val = val*8 + uint64(src[i]-'0')
								i++
							}
							sb.WriteByte(byte(val))
						} else {
							sb.WriteByte(esc)
						}
					}
					continue
				}
				sr, sw := utf8.DecodeRuneInString(src[i:])
				if sr == utf8.RuneError && sw == 1 {
					return nil, errors.Newf(errors.CodeInvalidArgument, "invalid UTF-8 in string literal at line %d", line)
				}
				sb.WriteRune(sr)
				i += sw
			}
			if i >= len(src) {
				return nil, errors.Newf(errors.CodeInvalidArgument, "unterminated string literal at line %d", startLine)
			}
			i++
			tokens = append(tokens, token{kind: tokString, val: sb.String(), line: startLine, doc: flushDoc()})
			lastTokLine = line
			continue
		}
		// Number (decimal, hex, float, with optional leading '-' or '+')
		if isASCIIDigitRune(r) || ((r == '-' || r == '+') && i+1 < len(src) && isASCIIDigitByte(src[i+1])) {
			start := i
			i += width
			if i < len(src) && (src[i] == 'x' || src[i] == 'X') && src[start] == '0' ||
				(i+1 < len(src) && (src[start] == '-' || src[start] == '+') && src[start+1] == '0' && (src[i+1] == 'x' || src[i+1] == 'X')) {
				if src[i] == '0' {
					i++
				}
				i++ // skip 'x'/'X'
				for i < len(src) && isHexDigit(src[i]) {
					i++
				}
			} else {
				for i < len(src) && (isASCIIDigitByte(src[i]) || src[i] == '.' || src[i] == 'e' || src[i] == 'E' ||
					((src[i] == '+' || src[i] == '-') && i > start && (src[i-1] == 'e' || src[i-1] == 'E'))) {
					i++
				}
			}
			tokens = append(tokens, token{kind: tokNumber, val: src[start:i], line: line, doc: flushDoc()})
			lastTokLine = line
			continue
		}
		// Identifier (UTF-8 letters, digits, underscore)
		if unicode.IsLetter(r) || r == '_' {
			start := i
			i += width
			for i < len(src) {
				nr, nw := utf8.DecodeRuneInString(src[i:])
				if nr == utf8.RuneError && nw == 1 {
					return nil, errors.Newf(errors.CodeInvalidArgument, "invalid UTF-8 byte 0x%02x at line %d", src[i], line)
				}
				if unicode.IsLetter(nr) || unicode.IsDigit(nr) || nr == '_' {
					i += nw
				} else {
					break
				}
			}
			tokens = append(tokens, token{kind: tokIdent, val: src[start:i], line: line, doc: flushDoc()})
			lastTokLine = line
			continue
		}
		// Single-char symbol
		if strings.ContainsRune("{}()[]<>;:=.,", r) {
			tokens = append(tokens, token{kind: tokSym, val: string(r), line: line, doc: flushDoc()})
			lastTokLine = line
			i += width
			continue
		}
		return nil, errors.Newf(errors.CodeInvalidArgument, "unexpected character %q at line %d", r, line)
	}
	return tokens, nil
}

func isHexDigit(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
}

func isASCIIDigitByte(b byte) bool {
	return b >= '0' && b <= '9'
}

func isASCIIDigitRune(r rune) bool {
	return r >= '0' && r <= '9'
}
