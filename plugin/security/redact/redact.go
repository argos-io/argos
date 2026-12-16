// Package redact implements schema-driven PII masking across structured payloads,
// HTTP/RPC headers, Error Detail.Debug objects, and slog structured logs.
package redact

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"strings"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/security"
)

// Mask replaces any field or header flagged as sensitive.
const Mask = "***REDACTED***"

var defaultSensitiveHeaders = []string{
	"authorization",
	"x-api-key",
	"cookie",
	"set-cookie",
	"proxy-authorization",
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

	if isContainer(v) {
		return redactValue(set, v)
	}
	switch tv := v.(type) {
	case []byte:
		var generic any
		if json.Unmarshal(tv, &generic) == nil {
			red := redactValue(set, generic)
			if b, err := json.Marshal(red); err == nil {
				return b
			}
		}
		return tv
	default:
		// Convert Go structs cleanly via JSON into an independent generic tree so
		// original struct pointers remain unmutated.
		raw, err := json.Marshal(v)
		if err != nil {
			return v
		}
		var generic any
		if err := json.Unmarshal(raw, &generic); err != nil {
			return v
		}
		return redactValue(set, generic)
	}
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

// ScrubError returns a cloned *errors.Error with Details[].Debug recursively redacted.
func (r *Redactor) ScrubError(err error, sensitiveFields []string) error {
	if err == nil {
		return nil
	}
	ae := errors.From(err).Clone()
	set := r.fieldSet(sensitiveFields)
	for i := range ae.Details {
		if len(ae.Details[i].Debug) > 0 {
			if m, ok := redactValue(set, ae.Details[i].Debug).(map[string]any); ok {
				ae.Details[i].Debug = m
			}
		}
	}
	return ae
}

func redactValue(set map[string]struct{}, v any) any {
	switch tv := v.(type) {
	case map[string]any:
		cp := make(map[string]any, len(tv))
		for k, val := range tv {
			if _, hit := set[normalizeKey(k)]; hit {
				cp[k] = Mask
			} else {
				cp[k] = redactValue(set, val)
			}
		}
		return cp
	case map[string]string:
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
		cp := make([]any, len(tv))
		for i, item := range tv {
			cp[i] = redactValue(set, item)
		}
		return cp
	case []map[string]any:
		cp := make([]map[string]any, len(tv))
		for i, item := range tv {
			if item == nil {
				continue
			}
			cp[i], _ = redactValue(set, item).(map[string]any)
		}
		return cp
	case []map[string]string:
		cp := make([]map[string]string, len(tv))
		for i, item := range tv {
			if item == nil {
				continue
			}
			cp[i], _ = redactValue(set, item).(map[string]string)
		}
		return cp
	default:
		return v
	}
}

// isContainer reports whether redactValue knows how to walk v natively.
func isContainer(v any) bool {
	switch v.(type) {
	case map[string]any, map[string]string, map[string][]string, []any, []map[string]any, []map[string]string:
		return true
	}
	return false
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

// WrapSlogHandler wraps inner so matching slog attributes and nested groups/maps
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
	inner slog.Handler
	set   map[string]struct{}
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
	return &redactingSlogHandler{inner: h.inner.WithAttrs(out), set: maps.Clone(h.set)}
}

func (h *redactingSlogHandler) WithGroup(name string) slog.Handler {
	return &redactingSlogHandler{inner: h.inner.WithGroup(name), set: maps.Clone(h.set)}
}

func (h *redactingSlogHandler) redactAttr(a slog.Attr) slog.Attr {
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
		if isContainer(val) {
			return slog.Any(a.Key, redactValue(h.set, val))
		}
		switch tv := val.(type) {
		case error:
			// json.Marshal renders most errors as {}; keep the message text.
			return slog.String(a.Key, tv.Error())
		case fmt.Stringer:
			return slog.String(a.Key, tv.String())
		case []byte:
			return a
		}
		raw, err := json.Marshal(val)
		if err == nil {
			var generic any
			if json.Unmarshal(raw, &generic) == nil {
				return slog.Any(a.Key, redactValue(h.set, generic))
			}
		}
	}
	return a
}
