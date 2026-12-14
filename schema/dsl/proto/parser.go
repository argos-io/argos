// Package protoparser parses Proto3 DSL files (including Argos HTTP, validation,
// sensitivity, MQ, and Agent tool options) into schema/ir.Schema using zero external dependencies.
package protoparser

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/schema/ir"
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

// Parse parses Proto3 source text into an ir.Schema.
func Parse(src string) (*ir.Schema, error) {
	tokens, err := tokenize(src)
	if err != nil {
		return nil, err
	}
	p := &parser{tokens: tokens, schema: &ir.Schema{Syntax: "proto3"}}
	if err := p.parseFile(); err != nil {
		return nil, err
	}
	return p.schema, nil
}

type parser struct {
	tokens []token
	pos    int
	schema *ir.Schema
}

func (p *parser) peek() token {
	if p.pos >= len(p.tokens) {
		return token{kind: tokEOF}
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

func (p *parser) parseFile() error {
	for {
		t := p.peek()
		if t.kind == tokEOF {
			return nil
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
			val := p.next()
			p.schema.Syntax = val.val
			if err := p.expectSym(";"); err != nil {
				return err
			}
		case "package":
			p.next()
			q, err := p.readQualifiedIdent()
			if err != nil {
				return err
			}
			p.schema.Package = q
			if err := p.expectSym(";"); err != nil {
				return err
			}
		case "import":
			p.next()
			if p.peek().val == "public" || p.peek().val == "weak" {
				p.next()
			}
			_ = p.next()
			if err := p.expectSym(";"); err != nil {
				return err
			}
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
			if err := p.parseEnum(""); err != nil {
				return err
			}
		case "message":
			if err := p.parseMessage(""); err != nil {
				return err
			}
		case "service":
			if err := p.parseService(); err != nil {
				return err
			}
		default:
			return errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: unsupported top-level keyword %q", t.line, t.val)
		}
	}
}

func (p *parser) parseEnum(prefix string) error {
	kw := p.next() // enum
	nameTok := p.next()
	name := nameTok.val
	if prefix != "" {
		name = prefix + "_" + name
	}
	if err := p.expectSym("{"); err != nil {
		return err
	}
	en := &ir.EnumType{
		Name:        name,
		Description: kw.doc,
	}
	for p.peek().kind != tokEOF && !(p.peek().kind == tokSym && p.peek().val == "}") {
		if p.peek().val == "option" {
			p.next()
			_, _, err := p.readOption()
			if err != nil {
				return err
			}
			continue
		}
		vName := p.next().val
		if err := p.expectSym("="); err != nil {
			return err
		}
		numTok := p.next()
		num, _ := strconv.ParseInt(numTok.val, 10, 32)
		if p.peek().kind == tokSym && p.peek().val == "[" {
			if _, err := p.readBracketOptions(); err != nil {
				return err
			}
		}
		if err := p.expectSym(";"); err != nil {
			return err
		}
		en.Values = append(en.Values, ir.EnumValue{Name: vName, Number: int32(num)})
	}
	if err := p.expectSym("}"); err != nil {
		return err
	}
	p.schema.Enums = append(p.schema.Enums, en)
	return nil
}

func (p *parser) parseMessage(prefix string) error {
	kw := p.next() // message
	nameTok := p.next()
	name := nameTok.val
	if prefix != "" {
		name = prefix + "_" + name
	}
	if err := p.expectSym("{"); err != nil {
		return err
	}
	msg := &ir.MessageType{
		Name:        name,
		Description: kw.doc,
	}
	for p.peek().kind != tokEOF && !(p.peek().kind == tokSym && p.peek().val == "}") {
		t := p.peek()
		if t.val == "message" {
			if err := p.parseMessage(name); err != nil {
				return err
			}
			continue
		}
		if t.val == "enum" {
			if err := p.parseEnum(name); err != nil {
				return err
			}
			continue
		}
		if t.val == "option" {
			p.next()
			if _, _, err := p.readOption(); err != nil {
				return err
			}
			continue
		}
		if t.val == "reserved" {
			p.skipUntil(";")
			continue
		}
		f, err := p.parseField()
		if err != nil {
			return err
		}
		msg.Fields = append(msg.Fields, f)
	}
	if err := p.expectSym("}"); err != nil {
		return err
	}
	p.schema.Messages = append(p.schema.Messages, msg)
	return nil
}

func (p *parser) parseField() (*ir.Field, error) {
	first := p.next()
	f := &ir.Field{
		Description: first.doc,
	}

	switch first.val {
	case "repeated":
		f.Repeated = true
		typ, err := p.readQualifiedIdent()
		if err != nil {
			return nil, err
		}
		f.Type = typ
	case "optional":
		typ, err := p.readQualifiedIdent()
		if err != nil {
			return nil, err
		}
		f.Type = typ
	case "map":
		if err := p.expectSym("<"); err != nil {
			return nil, err
		}
		kt, err := p.readQualifiedIdent()
		if err != nil {
			return nil, err
		}
		if err := p.expectSym(","); err != nil {
			return nil, err
		}
		vt, err := p.readQualifiedIdent()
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
		// Put back first token and read qualified type.
		p.pos--
		typ, err := p.readQualifiedIdent()
		if err != nil {
			return nil, err
		}
		f.Type = typ
	}

	nameTok := p.next()
	f.Name = nameTok.val
	f.JSONName = snakeToLowerCamelIfNeeded(f.Name)

	if err := p.expectSym("="); err != nil {
		return nil, err
	}
	numTok := p.next()
	num, _ := strconv.Atoi(numTok.val)
	f.Number = num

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

func (p *parser) parseService() error {
	kw := p.next() // service
	nameTok := p.next()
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
	}
	for p.peek().kind != tokEOF && !(p.peek().kind == tokSym && p.peek().val == "}") {
		t := p.peek()
		if t.val == "option" {
			p.next()
			if _, _, err := p.readOption(); err != nil {
				return err
			}
			continue
		}
		if t.val == "rpc" {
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
	m := &ir.MethodDef{
		Name:        nameTok.val,
		Description: kw.doc,
	}
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	if p.peek().val == "stream" {
		p.next()
		m.ClientStreaming = true
	}
	inType, err := p.readQualifiedIdent()
	if err != nil {
		return nil, err
	}
	m.InputType = inType
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}
	if rt := p.next(); rt.val != "returns" {
		return nil, errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: expected returns, got %q", rt.line, rt.val)
	}
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	if p.peek().val == "stream" {
		p.next()
		m.ServerStreaming = true
	}
	outType, err := p.readQualifiedIdent()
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
			if p.peek().val == "option" {
				p.next()
				optName, optVal, err := p.readOption()
				if err != nil {
					return nil, err
				}
				applyMethodOption(m, optName, optVal)
			} else {
				p.next()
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

func (p *parser) readQualifiedIdent() (string, error) {
	var parts []string
	if p.peek().kind == tokSym && p.peek().val == "." {
		p.next()
	}
	t := p.next()
	if t.kind != tokIdent {
		return "", errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: expected identifier, got %q", t.line, t.val)
	}
	parts = append(parts, t.val)
	for p.peek().kind == tokSym && p.peek().val == "." {
		p.next()
		sub := p.next()
		if sub.kind != tokIdent {
			return "", errors.Newf(errors.CodeInvalidArgument, "proto parse error at line %d: expected identifier after '.'", sub.line)
		}
		parts = append(parts, sub.val)
	}
	return strings.Join(parts, "."), nil
}

func (p *parser) readOptionName() (string, error) {
	var b strings.Builder
	for {
		t := p.peek()
		if t.kind == tokSym && t.val == "=" {
			break
		}
		if t.kind == tokEOF {
			return "", errors.New(errors.CodeInvalidArgument, "unexpected EOF in option name")
		}
		p.next()
		if t.kind == tokSym && (t.val == "(" || t.val == ")") {
			continue
		}
		b.WriteString(t.val)
	}
	return strings.TrimSpace(b.String()), nil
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
	if t.kind == tokSym && t.val == "{" {
		p.next()
		m := make(map[string]any)
		for p.peek().kind != tokEOF && !(p.peek().kind == tokSym && p.peek().val == "}") {
			kTok := p.next()
			if err := p.expectSym(":"); err != nil {
				return nil, err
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
	p.next()
	switch t.kind {
	case tokString:
		return t.val, nil
	case tokNumber:
		if strings.Contains(t.val, ".") {
			f, _ := strconv.ParseFloat(t.val, 64)
			return f, nil
		}
		n, _ := strconv.ParseInt(t.val, 10, 64)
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
		return t.val, nil
	}
}

func (p *parser) skipUntil(sym string) {
	for p.peek().kind != tokEOF {
		t := p.next()
		if t.kind == tokSym && t.val == sym {
			return
		}
	}
}

func applyFieldOptions(f *ir.Field, opts map[string]any) {
	for k, v := range opts {
		switch k {
		case "json_name":
			if s, ok := v.(string); ok {
				f.JSONName = s
			}
		case "argos.sensitive", "sensitive":
			if b, ok := v.(bool); ok {
				f.Sensitive = b
			}
		case "argos.description", "description":
			if s, ok := v.(string); ok {
				f.Description = s
			}
		case "argos.example", "example":
			if s, ok := v.(string); ok {
				f.Example = s
			}
		case "argos.http_source":
			if s, ok := v.(string); ok {
				switch strings.ToLower(s) {
				case "path":
					f.HTTPSource = contract.ParamPath
				case "query":
					f.HTTPSource = contract.ParamQuery
				case "header":
					f.HTTPSource = contract.ParamHeader
				}
			}
		case "argos.validate", "validate":
			if m, ok := v.(map[string]any); ok {
				vr := &ir.ValidateRule{}
				if b, ok := m["required"].(bool); ok {
					vr.Required = b
				}
				if n, ok := asInt(m["min_len"]); ok {
					vr.MinLen = &n
				}
				if n, ok := asInt(m["max_len"]); ok {
					vr.MaxLen = &n
				}
				if s, ok := m["pattern"].(string); ok {
					vr.Pattern = s
				}
				if n, ok := asFloat(m["min"]); ok {
					vr.Min = &n
				}
				if n, ok := asFloat(m["max"]); ok {
					vr.Max = &n
				}
				f.Validate = vr
			}
		}
	}
}

func applyMethodOption(m *ir.MethodDef, name string, val any) {
	switch name {
	case "argos.description", "description":
		if s, ok := val.(string); ok {
			m.Description = s
		}
	case "argos.example", "example":
		if s, ok := val.(string); ok {
			m.Examples = append(m.Examples, s)
		}
	case "argos.idempotent", "idempotent":
		if b, ok := val.(bool); ok {
			m.Idempotent = b
		}
	case "idempotency_level":
		if s, ok := val.(string); ok {
			switch s {
			case "NO_SIDE_EFFECTS":
				m.Idempotent = true
				m.SideEffect = contract.SideEffectReadOnly
			case "IDEMPOTENT":
				m.Idempotent = true
			}
		}
	case "argos.side_effect", "side_effect":
		if s, ok := val.(string); ok {
			m.SideEffect = contract.SideEffect(s)
		}
	case "argos.one_way", "one_way":
		if b, ok := val.(bool); ok {
			m.OneWay = b
		}
	case "argos.mq_topic", "mq_topic":
		if s, ok := val.(string); ok {
			m.MQ = &contract.MQBinding{Topic: s}
		}
	case "argos.tool_hidden", "tool_hidden":
		if b, ok := val.(bool); ok {
			m.Tool.Hidden = b
		}
	case "argos.tool_exposed", "tool_exposed":
		if b, ok := val.(bool); ok {
			m.Tool.Exposed = &b
		}
	case "argos.tool_name", "tool_name":
		if s, ok := val.(string); ok {
			m.Tool.Name = s
		}
	case "argos.tool_title", "tool_title":
		if s, ok := val.(string); ok {
			m.Tool.Title = s
		}
	case "argos.http", "google.api.http":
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
	}
}

func asInt(v any) (int, bool) {
	switch x := v.(type) {
	case int64:
		return int(x), true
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
	var tokens []token
	line := 1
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
		ch := src[i]
		if ch == '\n' {
			line++
			i++
			continue
		}
		if unicode.IsSpace(rune(ch)) {
			i++
			continue
		}
		// Line comment
		if ch == '/' && i+1 < len(src) && src[i+1] == '/' {
			i += 2
			start := i
			for i < len(src) && src[i] != '\n' {
				i++
			}
			txt := strings.TrimSpace(src[start:i])
			if txt != "" {
				pendingDoc = append(pendingDoc, txt)
			}
			continue
		}
		// Block comment
		if ch == '/' && i+1 < len(src) && src[i+1] == '*' {
			i += 2
			for i+1 < len(src) && !(src[i] == '*' && src[i+1] == '/') {
				if src[i] == '\n' {
					line++
				}
				i++
			}
			if i+1 >= len(src) {
				return nil, fmt.Errorf("unterminated block comment at line %d", line)
			}
			i += 2
			continue
		}
		// String literal
		if ch == '"' || ch == '\'' {
			quote := ch
			i++
			var sb strings.Builder
			for i < len(src) && src[i] != quote {
				if src[i] == '\\' && i+1 < len(src) {
					i++
					switch src[i] {
					case 'n':
						sb.WriteByte('\n')
					case 't':
						sb.WriteByte('\t')
					default:
						sb.WriteByte(src[i])
					}
					i++
					continue
				}
				sb.WriteByte(src[i])
				i++
			}
			if i >= len(src) {
				return nil, fmt.Errorf("unterminated string literal at line %d", line)
			}
			i++
			tokens = append(tokens, token{kind: tokString, val: sb.String(), line: line, doc: flushDoc()})
			continue
		}
		// Number (with optional leading '-')
		if unicode.IsDigit(rune(ch)) || (ch == '-' && i+1 < len(src) && unicode.IsDigit(rune(src[i+1]))) {
			start := i
			i++
			for i < len(src) && (unicode.IsDigit(rune(src[i])) || src[i] == '.') {
				i++
			}
			tokens = append(tokens, token{kind: tokNumber, val: src[start:i], line: line, doc: flushDoc()})
			continue
		}
		// Identifier
		if unicode.IsLetter(rune(ch)) || ch == '_' {
			start := i
			i++
			for i < len(src) && (unicode.IsLetter(rune(src[i])) || unicode.IsDigit(rune(src[i])) || src[i] == '_') {
				i++
			}
			tokens = append(tokens, token{kind: tokIdent, val: src[start:i], line: line, doc: flushDoc()})
			continue
		}
		// Single-char symbol
		if strings.ContainsRune("{}()[]<>;:=.,", rune(ch)) {
			tokens = append(tokens, token{kind: tokSym, val: string(ch), line: line, doc: flushDoc()})
			i++
			continue
		}
		return nil, errors.Newf(errors.CodeInvalidArgument, "unexpected character %q at line %d", ch, line)
	}
	return tokens, nil
}
