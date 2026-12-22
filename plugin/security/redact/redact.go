// Package redact implements schema-driven PII masking across structured payloads,
// HTTP/RPC headers, Error Detail.Debug objects, and slog structured logs.
package redact

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"reflect"
	"strings"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/security"
)

// Mask replaces any field or header flagged as sensitive.
const Mask = "***REDACTED***"

// maxRedactDepth bounds recursion across nested structures to prevent stack exhaustion.
const maxRedactDepth = 32

var defaultSensitiveHeaders = []string{
	"authorization",
	"x-api-key",
	"cookie",
	"set-cookie",
	"proxy-authorization",
}

var (
	timeType   = reflect.TypeFor[time.Time]()
	rawMsgType = reflect.TypeFor[json.RawMessage]()
)

type visitKey struct {
	ptr uintptr
	typ reflect.Type
}

// Redactor implements security.Redactor for DSL sensitive fields and secret headers.
type Redactor struct {
	ExtraFields []string
}

var _ security.Redactor = (*Redactor)(nil)

// NewRedactor creates a Redactor optionally seeded with global field names to mask.
func NewRedactor(extraFields ...string) *Redactor {
	return &Redactor{ExtraFields: extraFields}
}

func (r *Redactor) fieldSet(fields []string) map[string]struct{} {
	set := make(map[string]struct{}, len(fields)+len(defaultSensitiveHeaders))
	for _, f := range fields {
		if n := normalizeKey(f); n != "" {
			set[n] = struct{}{}
		}
	}
	if r != nil {
		for _, f := range r.ExtraFields {
			if n := normalizeKey(f); n != "" {
				set[n] = struct{}{}
			}
		}
	}
	return set
}

// Redact recursively masks keys matching sensitiveFields across maps, slices, JSON bytes, and structs.
func (r *Redactor) Redact(sensitiveFields []string, v any) any {
	if v == nil {
		return nil
	}
	set := r.fieldSet(sensitiveFields)
	if len(set) == 0 {
		return v
	}
	return redactAny(set, v, 0, make(map[visitKey]struct{}))
}

// RedactMeta masks default auth headers plus any caller-provided sensitive keys without mutating meta.
func (r *Redactor) RedactMeta(sensitiveKeys []string, meta map[string][]string) map[string][]string {
	if len(meta) == 0 {
		return nil
	}
	combined := make([]string, 0, len(defaultSensitiveHeaders)+len(sensitiveKeys))
	combined = append(combined, defaultSensitiveHeaders...)
	combined = append(combined, sensitiveKeys...)
	set := r.fieldSet(combined)

	out := make(map[string][]string, len(meta))
	for k, vals := range meta {
		if _, match := set[normalizeKey(k)]; match {
			out[k] = []string{Mask}
		} else {
			out[k] = append([]string(nil), vals...)
		}
	}
	return out
}

// ScrubError returns a cloned *errors.Error with Message and Details recursively redacted.
func (r *Redactor) ScrubError(err error, sensitiveFields []string) error {
	if err == nil {
		return nil
	}
	return scrubErrorWithSet(r.fieldSet(sensitiveFields), err)
}

func scrubErrorWithSet(set map[string]struct{}, err error) *errors.Error {
	ae := errors.From(err).Clone()
	if len(set) == 0 {
		return ae
	}
	if ae.Message != "" {
		ae.Message = redactErrorText(set, ae.Message)
	}
	for i := range ae.Details {
		if len(ae.Details[i].Debug) > 0 {
			if m, ok := redactAny(set, ae.Details[i].Debug, 0, make(map[visitKey]struct{})).(map[string]any); ok {
				ae.Details[i].Debug = m
			}
		}
		if len(ae.Details[i].Value) > 0 {
			if b, ok := redactJSONBytesToBytes(set, ae.Details[i].Value, 0, make(map[visitKey]struct{})); ok {
				ae.Details[i].Value = b
			}
		}
	}
	return ae
}

func redactAny(set map[string]struct{}, v any, depth int, active map[visitKey]struct{}) any {
	if v == nil {
		return nil
	}
	if depth > maxRedactDepth {
		return Mask
	}

	switch tv := v.(type) {
	case string, bool,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		float32, float64, json.Number, time.Time:
		return v

	case []byte:
		if b, ok := redactJSONBytesToBytes(set, tv, depth, active); ok {
			return b
		}
		return tv

	case json.RawMessage:
		if b, ok := redactJSONBytesToBytes(set, []byte(tv), depth, active); ok {
			return json.RawMessage(b)
		}
		return tv

	case map[string]any:
		if tv == nil {
			return (map[string]any)(nil)
		}
		rv := reflect.ValueOf(tv)
		vk := visitKey{ptr: rv.Pointer(), typ: rv.Type()}
		if _, seen := active[vk]; seen {
			return Mask
		}
		active[vk] = struct{}{}
		defer delete(active, vk)

		cp := make(map[string]any, len(tv))
		for k, val := range tv {
			if _, hit := set[normalizeKey(k)]; hit {
				cp[k] = Mask
			} else {
				cp[k] = redactAny(set, val, depth+1, active)
			}
		}
		return cp

	case map[string]string:
		if tv == nil {
			return (map[string]string)(nil)
		}
		cp := make(map[string]string, len(tv))
		for k, val := range tv {
			if _, hit := set[normalizeKey(k)]; hit {
				cp[k] = Mask
			} else {
				cp[k] = val
			}
		}
		return cp

	case map[string][]string:
		if tv == nil {
			return (map[string][]string)(nil)
		}
		cp := make(map[string][]string, len(tv))
		for k, vals := range tv {
			if _, hit := set[normalizeKey(k)]; hit {
				cp[k] = []string{Mask}
			} else {
				cp[k] = append([]string(nil), vals...)
			}
		}
		return cp

	case []any:
		if tv == nil {
			return ([]any)(nil)
		}
		if len(tv) > 0 {
			rv := reflect.ValueOf(tv)
			vk := visitKey{ptr: rv.Pointer(), typ: rv.Type()}
			if _, seen := active[vk]; seen {
				return Mask
			}
			active[vk] = struct{}{}
			defer delete(active, vk)
		}
		cp := make([]any, len(tv))
		for i, item := range tv {
			cp[i] = redactAny(set, item, depth+1, active)
		}
		return cp

	case []map[string]any:
		if tv == nil {
			return ([]map[string]any)(nil)
		}
		cp := make([]map[string]any, len(tv))
		for i, item := range tv {
			if item == nil {
				continue
			}
			if m, ok := redactAny(set, item, depth+1, active).(map[string]any); ok {
				cp[i] = m
			}
		}
		return cp

	case []map[string]string:
		if tv == nil {
			return ([]map[string]string)(nil)
		}
		cp := make([]map[string]string, len(tv))
		for i, item := range tv {
			if item == nil {
				continue
			}
			if m, ok := redactAny(set, item, depth+1, active).(map[string]string); ok {
				cp[i] = m
			}
		}
		return cp
	}

	return redactReflect(set, reflect.ValueOf(v), depth, active)
}

func redactJSONBytesToBytes(set map[string]struct{}, raw []byte, depth int, active map[visitKey]struct{}) ([]byte, bool) {
	generic, ok := parseJSONContainer(raw)
	if !ok {
		return nil, false
	}
	red := redactAny(set, generic, depth+1, active)
	out, err := json.Marshal(red)
	if err != nil {
		return nil, false
	}
	return out, true
}

func parseJSONContainer(raw []byte) (any, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || (trimmed[0] != '{' && trimmed[0] != '[') {
		return nil, false
	}
	var generic any
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	if err := dec.Decode(&generic); err != nil {
		return nil, false
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return nil, false
	}
	return generic, true
}

func redactReflect(set map[string]struct{}, rv reflect.Value, depth int, active map[visitKey]struct{}) any {
	if !rv.IsValid() {
		return nil
	}
	if depth > maxRedactDepth {
		return Mask
	}

	rt := rv.Type()
	switch rt.Kind() {
	case reflect.Interface:
		if rv.IsNil() {
			return nil
		}
		return redactAny(set, rv.Elem().Interface(), depth+1, active)

	case reflect.Pointer:
		if rv.IsNil() {
			return nil
		}
		vk := visitKey{ptr: rv.Pointer(), typ: rt}
		if _, seen := active[vk]; seen {
			return Mask
		}
		active[vk] = struct{}{}
		defer delete(active, vk)
		return redactReflect(set, rv.Elem(), depth+1, active)

	case reflect.Struct:
		if rt == timeType {
			return rv.Interface()
		}
		out := make(map[string]any)
		redactStructFields(set, rv, out, depth, active)
		return out

	case reflect.Slice:
		if rv.IsNil() {
			return nil
		}
		if rt.Elem().Kind() == reflect.Uint8 {
			b := rv.Bytes()
			if redBytes, ok := redactJSONBytesToBytes(set, b, depth, active); ok {
				if rt == rawMsgType {
					return json.RawMessage(redBytes)
				}
				return redBytes
			}
			return rv.Interface()
		}
		if rv.Len() > 0 {
			vk := visitKey{ptr: rv.Pointer(), typ: rt}
			if _, seen := active[vk]; seen {
				return Mask
			}
			active[vk] = struct{}{}
			defer delete(active, vk)
		}
		out := make([]any, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			out[i] = redactReflect(set, rv.Index(i), depth+1, active)
		}
		return out

	case reflect.Array:
		if rt.Elem().Kind() == reflect.Uint8 {
			return rv.Interface()
		}
		out := make([]any, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			out[i] = redactReflect(set, rv.Index(i), depth+1, active)
		}
		return out

	case reflect.Map:
		if rv.IsNil() {
			return nil
		}
		vk := visitKey{ptr: rv.Pointer(), typ: rt}
		if _, seen := active[vk]; seen {
			return Mask
		}
		active[vk] = struct{}{}
		defer delete(active, vk)

		out := make(map[string]any, rv.Len())
		iter := rv.MapRange()
		for iter.Next() {
			kStr := fmt.Sprint(iter.Key().Interface())
			if _, hit := set[normalizeKey(kStr)]; hit {
				out[kStr] = Mask
			} else {
				out[kStr] = redactReflect(set, iter.Value(), depth+1, active)
			}
		}
		return out

	case reflect.Func, reflect.Chan, reflect.UnsafePointer:
		return nil

	default:
		return rv.Interface()
	}
}

func redactStructFields(set map[string]struct{}, rv reflect.Value, out map[string]any, depth int, active map[visitKey]struct{}) {
	rt := rv.Type()
	for i := 0; i < rt.NumField(); i++ {
		sf := rt.Field(i)
		if !sf.IsExported() {
			continue
		}
		jsonTag := sf.Tag.Get("json")
		tagName, tagOpts, _ := strings.Cut(jsonTag, ",")
		if tagName == "-" && tagOpts == "" {
			continue
		}
		fv := rv.Field(i)
		if sf.Anonymous && tagName == "" {
			inner := fv
			if inner.Kind() == reflect.Pointer {
				if inner.IsNil() {
					continue
				}
				vk := visitKey{ptr: inner.Pointer(), typ: inner.Type()}
				if _, seen := active[vk]; seen {
					continue
				}
				inner = inner.Elem()
			}
			if inner.Kind() == reflect.Struct && inner.Type() != timeType {
				redactStructFields(set, inner, out, depth+1, active)
				continue
			}
		}
		keyName := sf.Name
		if tagName != "" && tagName != "-" {
			keyName = tagName
		}
		_, hitKey := set[normalizeKey(keyName)]
		_, hitField := set[normalizeKey(sf.Name)]
		if strings.Contains(tagOpts, "omitempty") && fv.IsZero() {
			continue
		}
		if hitKey || hitField {
			out[keyName] = Mask
		} else {
			out[keyName] = redactReflect(set, fv, depth+1, active)
		}
	}
}

func isStructuredValue(v any) bool {
	rv := reflect.ValueOf(v)
	for rv.IsValid() && rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return false
		}
		rv = rv.Elem()
	}
	if !rv.IsValid() {
		return false
	}
	switch rv.Kind() {
	case reflect.Struct:
		return rv.Type() != timeType
	case reflect.Map:
		return true
	case reflect.Slice, reflect.Array:
		return rv.Type().Elem().Kind() != reflect.Uint8
	default:
		return false
	}
}

func normalizeKey(k string) string {
	var b strings.Builder
	for i := 0; i < len(k); i++ {
		c := k[i]
		if c == '_' || c == '-' || c == ' ' {
			continue
		}
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		b.WriteByte(c)
	}
	return b.String()
}

// WrapSlogHandler wraps inner so matching slog attributes and nested groups/maps/structs
// are automatically replaced with Mask before emission.
func WrapSlogHandler(inner slog.Handler, sensitiveKeys ...string) slog.Handler {
	if inner == nil {
		return nil
	}
	keys := make([]string, 0, len(defaultSensitiveHeaders)+len(sensitiveKeys))
	keys = append(keys, defaultSensitiveHeaders...)
	keys = append(keys, sensitiveKeys...)
	set := (&Redactor{}).fieldSet(keys)
	return &redactingSlogHandler{inner: inner, set: set}
}

type redactingSlogHandler struct {
	inner     slog.Handler
	set       map[string]struct{}
	redactAll bool
}

func (h *redactingSlogHandler) Enabled(ctx context.Context, lvl slog.Level) bool {
	return h.inner.Enabled(ctx, lvl)
}

func (h *redactingSlogHandler) Handle(ctx context.Context, r slog.Record) error {
	clean := slog.NewRecord(r.Time, r.Level, r.Message, r.PC)
	r.Attrs(func(a slog.Attr) bool {
		clean.AddAttrs(h.redactAttr(a))
		return true
	})
	return h.inner.Handle(ctx, clean)
}

func (h *redactingSlogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	out := make([]slog.Attr, len(attrs))
	for i, a := range attrs {
		out[i] = h.redactAttr(a)
	}
	return &redactingSlogHandler{
		inner:     h.inner.WithAttrs(out),
		set:       maps.Clone(h.set),
		redactAll: h.redactAll,
	}
}

func (h *redactingSlogHandler) WithGroup(name string) slog.Handler {
	_, hit := h.set[normalizeKey(name)]
	return &redactingSlogHandler{
		inner:     h.inner.WithGroup(name),
		set:       maps.Clone(h.set),
		redactAll: h.redactAll || hit,
	}
}

func (h *redactingSlogHandler) redactAttr(a slog.Attr) slog.Attr {
	if h.redactAll {
		a.Value = a.Value.Resolve()
		if a.Value.Kind() == slog.KindGroup {
			grp := a.Value.Group()
			out := make([]slog.Attr, len(grp))
			for i, sub := range grp {
				out[i] = h.redactAttr(sub)
			}
			return slog.Attr{Key: a.Key, Value: slog.GroupValue(out...)}
		}
		return slog.String(a.Key, Mask)
	}
	if _, hit := h.set[normalizeKey(a.Key)]; hit {
		return slog.String(a.Key, Mask)
	}
	// Resolve LogValuer values first so values that expand into groups or
	// maps containing secrets cannot bypass redaction.
	a.Value = a.Value.Resolve()
	switch a.Value.Kind() {
	case slog.KindGroup:
		grp := a.Value.Group()
		out := make([]slog.Attr, len(grp))
		for i, sub := range grp {
			out[i] = h.redactAttr(sub)
		}
		return slog.Attr{Key: a.Key, Value: slog.GroupValue(out...)}
	case slog.KindAny:
		val := a.Value.Any()
		if val == nil {
			return a
		}
		if errVal, ok := val.(error); ok {
			// Scrub *errors.Error Details/Message and redact sensitive text patterns
			// (e.g. Bearer tokens, key=value / key: value for sensitive keys, JSON objects).
			var text string
			if _, isArgos := errVal.(*errors.Error); isArgos {
				text = scrubErrorWithSet(h.set, errVal).Error()
			} else {
				text = errVal.Error()
			}
			return slog.String(a.Key, redactErrorText(h.set, text))
		}
		// Redact []byte / json.RawMessage JSON objects/arrays before slog formats them.
		switch bv := val.(type) {
		case []byte:
			if generic, ok := parseJSONContainer(bv); ok {
				return slog.Any(a.Key, redactAny(h.set, generic, 0, make(map[visitKey]struct{})))
			}
			return a
		case json.RawMessage:
			if generic, ok := parseJSONContainer([]byte(bv)); ok {
				return slog.Any(a.Key, redactAny(h.set, generic, 0, make(map[visitKey]struct{})))
			}
			return a
		}
		// Redact structs (including proto.Message / fmt.Stringer structs), maps, and slices
		// BEFORE fmt.Stringer can dump unredacted fields via String().
		if isStructuredValue(val) {
			return slog.Any(a.Key, redactAny(h.set, val, 0, make(map[visitKey]struct{})))
		}
		if s, ok := val.(fmt.Stringer); ok {
			return slog.String(a.Key, s.String())
		}
	}
	return a
}

func redactErrorText(set map[string]struct{}, msg string) string {
	if msg == "" || len(set) == 0 {
		return msg
	}
	if b, ok := redactJSONBytesToBytes(set, []byte(msg), 0, make(map[visitKey]struct{})); ok {
		return string(b)
	}
	var out strings.Builder
	out.Grow(len(msg))
	i := 0
	for i < len(msg) {
		// Redact "Bearer <token>" values regardless of preceding key name.
		if i+7 <= len(msg) && strings.EqualFold(msg[i:i+7], "bearer ") && (i == 0 || isErrorDelim(msg[i-1])) {
			out.WriteString(msg[i : i+7])
			i += 7
			for i < len(msg) && msg[i] == ' ' {
				out.WriteByte(msg[i])
				i++
			}
			start := i
			for i < len(msg) && !isValueStop(msg[i]) {
				i++
			}
			if i > start {
				out.WriteString(Mask)
			}
			continue
		}
		if isKeyChar(msg[i]) {
			kStart := i
			for i < len(msg) && isKeyChar(msg[i]) {
				i++
			}
			key := msg[kStart:i]
			out.WriteString(key)
			j := i
			if j < len(msg) && (msg[j] == '"' || msg[j] == '\'') {
				j++
			}
			if j < len(msg) && (msg[j] == '=' || msg[j] == ':') {
				if _, hit := set[normalizeKey(key)]; hit {
					out.WriteString(msg[i : j+1])
					i = j + 1
					for i < len(msg) && (msg[i] == ' ' || msg[i] == '\t') {
						out.WriteByte(msg[i])
						i++
					}
					if i < len(msg) && (msg[i] == '"' || msg[i] == '\'') {
						quote := msg[i]
						out.WriteByte(quote)
						i++
						for i < len(msg) && msg[i] != quote {
							if msg[i] == '\\' && i+1 < len(msg) {
								i += 2
								continue
							}
							i++
						}
						out.WriteString(Mask)
						if i < len(msg) && msg[i] == quote {
							out.WriteByte(quote)
							i++
						}
						continue
					}
					// Consume optional "Bearer " prefix before masking the token.
					if i+7 <= len(msg) && strings.EqualFold(msg[i:i+7], "bearer ") {
						out.WriteString(msg[i : i+7])
						i += 7
						for i < len(msg) && msg[i] == ' ' {
							out.WriteByte(msg[i])
							i++
						}
					}
					for i < len(msg) && !isValueStop(msg[i]) {
						i++
					}
					out.WriteString(Mask)
					continue
				}
			}
			continue
		}
		out.WriteByte(msg[i])
		i++
	}
	return out.String()
}

func isKeyChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-'
}

func isErrorDelim(c byte) bool {
	return !isKeyChar(c)
}

func isValueStop(c byte) bool {
	switch c {
	case ' ', '\t', '\n', '\r', ',', ';', '"', '\'', ')', '}', ']', '&':
		return true
	default:
		return false
	}
}
