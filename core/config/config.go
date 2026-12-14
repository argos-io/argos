// Package config implements Argos zero-config-file-first layered configuration
// with source provenance, schema metadata, static/dynamic reload guards, and
// optional external file parser integration (YAML via plugin/config/yaml).
package config

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/argos-io/argos/core/errors"
)

// SourceKind orders configuration precedence from lowest to highest.
type SourceKind uint8

const (
	SourceDefault SourceKind = iota + 1
	SourceFile
	SourceEnv
	SourceFlag
	SourceOverride
)

func (s SourceKind) String() string {
	switch s {
	case SourceDefault:
		return "default"
	case SourceFile:
		return "file"
	case SourceEnv:
		return "env"
	case SourceFlag:
		return "flag"
	case SourceOverride:
		return "override"
	default:
		return "unknown"
	}
}

// Mutability declares whether a config field can be hot-reloaded at runtime.
type Mutability string

const (
	MutabilityStatic  Mutability = "static"
	MutabilityDynamic Mutability = "dynamic"
)

// FieldMeta describes schema, mutability, and sensitivity for a dotted config path.
type FieldMeta struct {
	Path        string     `json:"path"`
	Type        string     `json:"type,omitempty"` // "string", "integer", "boolean", "duration", "object", "array"
	Description string     `json:"description,omitempty"`
	Mutability  Mutability `json:"mutability,omitempty"`
	Sensitive   bool       `json:"sensitive,omitempty"`
	Default     any        `json:"default,omitempty"`
}

// Entry represents a single resolved configuration setting with full provenance.
type Entry struct {
	Path       string     `json:"path"`
	Value      any        `json:"value"`
	Source     SourceKind `json:"source"`
	SourceName string     `json:"source_name"`
	Location   string     `json:"location,omitempty"`
	Mutability Mutability `json:"mutability"`
	Sensitive  bool       `json:"sensitive,omitempty"`
}

// Parser parses an optional external configuration file format (such as YAML).
type Parser interface {
	Format() string
	Parse(data []byte) (map[string]any, error)
}

// Decoder reads scoped configuration values into plugin types.
type Decoder interface {
	Decode(target any) error
	Sub(prefix string) Decoder
	Get(key string) (any, bool)
	String(key, def string) string
	Int(key string, def int) int
	Bool(key string, def bool) bool
	Duration(key string, def time.Duration) time.Duration
	Keys() []string
}

// NewMapDecoder constructs an isolated read-only Decoder backed by nested map data.
func NewMapDecoder(data map[string]any) Decoder {
	s := NewStore()
	if len(data) > 0 {
		flat := make(map[string]any)
		flattenMap("", data, flat)
		for k, v := range flat {
			p := normalizePath(k)
			if p != "" {
				s.defaults[p] = layerValue{value: v, source: SourceDefault, location: "map"}
			}
		}
	}
	return s.Sub("")
}

type layerValue struct {
	value    any
	source   SourceKind
	location string
}

// Store holds layered configuration values with thread-safe lookup and atomic hot reload.
type Store struct {
	mu       sync.RWMutex
	schema   map[string]FieldMeta
	defaults map[string]layerValue
	file     map[string]layerValue
	env      map[string]layerValue
	flags    map[string]layerValue
	override map[string]layerValue
	flagDefs map[string]string // maps flag names like "--listen" to "server.listen"
}

// NewStore creates a new isolated configuration Store with standard core flag aliases.
func NewStore() *Store {
	return &Store{
		schema:   make(map[string]FieldMeta),
		defaults: make(map[string]layerValue),
		file:     make(map[string]layerValue),
		env:      make(map[string]layerValue),
		flags:    make(map[string]layerValue),
		override: make(map[string]layerValue),
		flagDefs: map[string]string{
			"listen":        "server.listen",
			"log-level":     "telemetry.log_level",
			"otel-endpoint": "telemetry.otel.endpoint",
			"admin-listen":  "admin.listen",
		},
	}
}

// Clone returns an independent deep snapshot of the Store.
func (s *Store) Clone() *Store {
	s.mu.RLock()
	defer s.mu.RUnlock()

	cp := &Store{
		schema:   maps.Clone(s.schema),
		defaults: maps.Clone(s.defaults),
		file:     maps.Clone(s.file),
		env:      maps.Clone(s.env),
		flags:    maps.Clone(s.flags),
		override: maps.Clone(s.override),
		flagDefs: maps.Clone(s.flagDefs),
	}
	return cp
}

// RegisterFlagAlias binds a top-level CLI flag name (without leading "--") to a dotted path.
func (s *Store) RegisterFlagAlias(flagName, path string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.flagDefs[strings.TrimPrefix(flagName, "--")] = normalizePath(path)
}

// RegisterSchema registers FieldMeta descriptors and optionally seeds their defaults.
func (s *Store) RegisterSchema(fields ...FieldMeta) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, f := range fields {
		p := normalizePath(f.Path)
		if p == "" {
			continue
		}
		f.Path = p
		if f.Mutability == "" {
			f.Mutability = MutabilityStatic
		}
		s.schema[p] = f
		if f.Default != nil {
			s.defaults[p] = layerValue{value: f.Default, source: SourceDefault, location: "code_default"}
		}
	}
}

// SetDefault sets a lowest-precedence default value for path.
func (s *Store) SetDefault(path string, val any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := normalizePath(path)
	s.defaults[p] = layerValue{value: val, source: SourceDefault, location: "code_default"}
}

// SetOverride sets a highest-precedence explicit Go override for path.
func (s *Store) SetOverride(path string, val any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := normalizePath(path)
	s.override[p] = layerValue{value: val, source: SourceOverride, location: "code_override"}
}

// LoadBytes parses optional config bytes using parser and populates the file layer.
func (s *Store) LoadBytes(parser Parser, data []byte, location string) error {
	if parser == nil {
		return errors.New(errors.CodeInvalidArgument, "config parser is nil").
			WithRemediation("Provide a valid Parser (e.g. plugin/config/yaml) or pass runtime flags via --set.")
	}
	raw, err := parser.Parse(data)
	if err != nil {
		return errors.Wrap(errors.CodeInvalidArgument, "failed to parse configuration file", err).
			WithRemediation("Verify YAML syntax and types, or run argos config explain.")
	}
	flat := make(map[string]any)
	flattenMap("", raw, flat)

	s.mu.Lock()
	defer s.mu.Unlock()
	s.file = make(map[string]layerValue, len(flat))
	for k, v := range flat {
		p := normalizePath(k)
		s.file[p] = layerValue{value: v, source: SourceFile, location: location}
	}
	return nil
}

// LoadFile loads an optional configuration file from disk via parser.
func (s *Store) LoadFile(parser Parser, path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return errors.Wrap(errors.CodeNotFound, fmt.Sprintf("unable to read config file %q", path), err).
			WithRemediation("Omit --config to run with zero-config defaults and --set flags, or supply a readable YAML path.")
	}
	return s.LoadBytes(parser, data, path)
}

// LoadEnv loads environment variables sharing prefix (default "ARGOS") into the env layer.
// Registered schema paths are matched accurately even when keys contain underscores (e.g. log_level).
func (s *Store) LoadEnv(prefix string, environ []string) {
	if prefix == "" {
		prefix = "ARGOS"
	}
	wantPrefix := strings.ToUpper(strings.TrimSuffix(prefix, "_")) + "_"

	s.mu.Lock()
	defer s.mu.Unlock()
	envIndex := make(map[string]string, len(s.schema))
	for p := range s.schema {
		envKey := strings.ToUpper(strings.NewReplacer(".", "_", "-", "_").Replace(p))
		envIndex[envKey] = p
	}
	for p := range s.defaults {
		envKey := strings.ToUpper(strings.NewReplacer(".", "_", "-", "_").Replace(p))
		if _, exists := envIndex[envKey]; !exists {
			envIndex[envKey] = p
		}
	}

	for _, kv := range environ {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		upperK := strings.ToUpper(k)
		if !strings.HasPrefix(upperK, wantPrefix) {
			continue
		}
		rest := strings.TrimPrefix(upperK, wantPrefix)
		if rest == "" {
			continue
		}
		path, matched := envIndex[rest]
		if !matched {
			path = strings.ToLower(strings.ReplaceAll(rest, "_", "."))
		}
		parsed := s.coerceForPathLocked(path, v)
		s.env[path] = layerValue{value: parsed, source: SourceEnv, location: k}
	}
}

// LoadFlags parses CLI arguments supporting repeatable `--set key.path=val` and registered flag aliases.
// Returns the optional `--config` path if supplied.
func (s *Store) LoadFlags(args []string) (configPath string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i := 0; i < len(args); i++ {
		arg := args[i]
		if !strings.HasPrefix(arg, "--") {
			continue
		}
		trimmed := strings.TrimPrefix(arg, "--")
		name, val, hasEq := strings.Cut(trimmed, "=")

		switch name {
		case "config":
			if !hasEq {
				if i+1 >= len(args) {
					return "", errors.New(errors.CodeInvalidArgument, "missing value for --config flag")
				}
				i++
				val = args[i]
			}
			configPath = val
		case "set":
			if !hasEq {
				if i+1 >= len(args) {
					return "", errors.New(errors.CodeInvalidArgument, "missing key=value pair for --set flag")
				}
				i++
				val = args[i]
			}
			k, rawVal, ok := strings.Cut(val, "=")
			if !ok || strings.TrimSpace(k) == "" {
				return "", errors.Newf(errors.CodeInvalidArgument, "invalid --set argument %q: expected key=value", val).
					WithRemediation("Use --set dotted.key.path=value, e.g. --set server.listen=:8080.")
			}
			path := normalizePath(k)
			s.flags[path] = layerValue{
				value:    s.coerceForPathLocked(path, rawVal),
				source:   SourceFlag,
				location: "--set " + path,
			}
		default:
			if path, ok := s.flagDefs[name]; ok {
				if !hasEq {
					if i+1 >= len(args) {
						return "", errors.Newf(errors.CodeInvalidArgument, "missing value for --%s flag", name)
					}
					i++
					val = args[i]
				}
				s.flags[path] = layerValue{
					value:    s.coerceForPathLocked(path, val),
					source:   SourceFlag,
					location: "--" + name,
				}
			}
		}
	}
	return configPath, nil
}

// Get retrieves the effective value for path according to precedence rules.
func (s *Store) Get(path string) (any, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	lv, ok := s.resolveLocked(normalizePath(path))
	if !ok {
		return nil, false
	}
	return lv.value, true
}

// LookupSource retrieves the effective value and winning SourceKind for path.
func (s *Store) LookupSource(path string) (any, SourceKind, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	lv, ok := s.resolveLocked(normalizePath(path))
	if !ok {
		return nil, 0, false
	}
	return lv.value, lv.source, true
}

// Sub returns a scoped Decoder for prefix (e.g. "governance.retry").
func (s *Store) Sub(prefix string) Decoder {
	return &storeDecoder{
		store:  s,
		prefix: normalizePath(prefix),
	}
}

// Decode decodes the root configuration into target (typically a struct pointer).
func (s *Store) Decode(target any) error {
	return s.Sub("").Decode(target)
}

// Explain returns a sorted provenance report of all effective fields with Sensitive values redacted.
func (s *Store) Explain() []Entry {
	s.mu.RLock()
	defer s.mu.RUnlock()

	paths := s.allPathsLocked()
	entries := make([]Entry, 0, len(paths))
	for _, p := range paths {
		lv, ok := s.resolveLocked(p)
		if !ok {
			continue
		}
		meta := s.schema[p]
		mut := meta.Mutability
		if mut == "" {
			mut = MutabilityStatic
		}
		val := lv.value
		if meta.Sensitive {
			val = "***REDACTED***"
		}
		entries = append(entries, Entry{
			Path:       p,
			Value:      val,
			Source:     lv.source,
			SourceName: lv.source.String(),
			Location:   lv.location,
			Mutability: mut,
			Sensitive:  meta.Sensitive,
		})
	}
	return entries
}

// JSONSchema exports a Draft 2020-12 JSON Schema representing all registered configuration paths.
func (s *Store) JSONSchema() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	root := map[string]any{
		"$schema":    "https://json-schema.org/draft/2020-12/schema",
		"title":      "Argos Configuration",
		"type":       "object",
		"properties": map[string]any{},
	}
	var paths []string
	for p := range s.schema {
		paths = append(paths, p)
	}
	sort.Strings(paths)

	for _, p := range paths {
		f := s.schema[p]
		props := root["properties"].(map[string]any)
		parts := strings.Split(p, ".")
		for i, part := range parts {
			if i == len(parts)-1 {
				t := f.Type
				if t == "" || t == "duration" {
					t = "string"
				}
				node := map[string]any{
					"type":         t,
					"x-mutability": string(f.Mutability),
				}
				if f.Description != "" {
					node["description"] = f.Description
				}
				if f.Sensitive {
					node["writeOnly"] = true
				}
				if f.Default != nil {
					node["default"] = f.Default
				}
				props[part] = node
			} else {
				child, ok := props[part].(map[string]any)
				if !ok {
					child = map[string]any{
						"type":       "object",
						"properties": map[string]any{},
					}
					props[part] = child
				}
				props = child["properties"].(map[string]any)
			}
		}
	}
	return json.MarshalIndent(root, "", "  ")
}

// Reload atomically prepares an updated configuration using prepare(draft).
// Any change to a field marked MutabilityStatic is rejected with CodeFailedPrecondition,
// leaving the active Store untouched. If onApply fails, the Store also rolls back cleanly.
func (s *Store) Reload(ctx context.Context, prepare func(draft *Store) error, onApply func(ctx context.Context, changedPaths []string, next *Store) error) error {
	draft := s.Clone()
	if prepare != nil {
		if err := prepare(draft); err != nil {
			return err
		}
	}

	s.mu.RLock()
	changed := diffStores(s, draft)
	s.mu.RUnlock()

	if len(changed) == 0 {
		return nil
	}

	var staticViolations []string
	draft.mu.RLock()
	for _, p := range changed {
		if !draft.isDynamicPathLocked(p) {
			staticViolations = append(staticViolations, p)
		}
	}
	draft.mu.RUnlock()

	if len(staticViolations) > 0 {
		return errors.Newf(errors.CodeFailedPrecondition,
			"cannot hot-reload static configuration field(s): %s", strings.Join(staticViolations, ", ")).
			WithRemediation("Static fields require restarting or creating a new App container; keep only dynamic fields in reloadable config.")
	}

	if onApply != nil {
		if err := onApply(ctx, changed, draft); err != nil {
			return err
		}
	}

	s.mu.Lock()
	s.defaults = draft.defaults
	s.file = draft.file
	s.env = draft.env
	s.flags = draft.flags
	s.override = draft.override
	s.mu.Unlock()
	return nil
}

func (s *Store) isDynamicPathLocked(p string) bool {
	if meta, ok := s.schema[p]; ok {
		return meta.Mutability == MutabilityDynamic
	}
	cur := p
	for {
		idx := strings.LastIndex(cur, ".")
		if idx <= 0 {
			return false
		}
		cur = cur[:idx]
		if meta, ok := s.schema[cur]; ok {
			if (meta.Type == "object" || meta.Type == "array") && meta.Mutability == MutabilityDynamic {
				return true
			}
			return false
		}
	}
}

func (s *Store) resolveLocked(path string) (layerValue, bool) {
	for _, layer := range []map[string]layerValue{s.override, s.flags, s.env, s.file, s.defaults} {
		if lv, ok := layer[path]; ok {
			return lv, true
		}
	}
	return layerValue{}, false
}

func (s *Store) allPathsLocked() []string {
	seen := make(map[string]struct{})
	for _, m := range []map[string]layerValue{s.defaults, s.file, s.env, s.flags, s.override} {
		for k := range m {
			seen[k] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func (s *Store) coerceForPathLocked(path, raw string) any {
	if meta, ok := s.schema[path]; ok {
		switch meta.Type {
		case "boolean":
			if b, err := strconv.ParseBool(raw); err == nil {
				return b
			}
		case "integer":
			if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
				return n
			}
		case "string", "duration":
			return raw
		}
	}
	if b, err := strconv.ParseBool(raw); err == nil {
		return b
	}
	if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
		return n
	}
	return raw
}

func diffStores(cur, next *Store) []string {
	seen := make(map[string]struct{})
	for _, p := range cur.allPathsLocked() {
		seen[p] = struct{}{}
	}
	for _, p := range next.allPathsLocked() {
		seen[p] = struct{}{}
	}
	var changed []string
	for p := range seen {
		lv1, ok1 := cur.resolveLocked(p)
		lv2, ok2 := next.resolveLocked(p)
		if ok1 != ok2 || fmt.Sprintf("%#v", lv1.value) != fmt.Sprintf("%#v", lv2.value) {
			changed = append(changed, p)
		}
	}
	sort.Strings(changed)
	return changed
}

func normalizePath(p string) string {
	s := strings.ToLower(strings.TrimSpace(p))
	if s == "" {
		return ""
	}
	if strings.ContainsAny(s, "[]") {
		s = strings.NewReplacer("[", ".", "]", ".").Replace(s)
		for strings.Contains(s, "..") {
			s = strings.ReplaceAll(s, "..", ".")
		}
	}
	return strings.Trim(s, ".")
}

func flattenMap(prefix string, m map[string]any, out map[string]any) {
	for k, v := range m {
		full := k
		if prefix != "" {
			full = prefix + "." + k
		}
		if sub, ok := v.(map[string]any); ok {
			flattenMap(full, sub, out)
		} else {
			out[full] = v
		}
	}
}

type storeDecoder struct {
	store  *Store
	prefix string
}

func (d *storeDecoder) fullKey(key string) string {
	k := normalizePath(key)
	if d.prefix == "" {
		return k
	}
	if k == "" {
		return d.prefix
	}
	return d.prefix + "." + k
}

func (d *storeDecoder) Sub(prefix string) Decoder {
	return &storeDecoder{
		store:  d.store,
		prefix: d.fullKey(prefix),
	}
}

func (d *storeDecoder) Get(key string) (any, bool) {
	return d.store.Get(d.fullKey(key))
}

func (d *storeDecoder) String(key, def string) string {
	v, ok := d.Get(key)
	if !ok || v == nil {
		return def
	}
	switch s := v.(type) {
	case string:
		return s
	default:
		return fmt.Sprint(s)
	}
}

func (d *storeDecoder) Int(key string, def int) int {
	v, ok := d.Get(key)
	if !ok || v == nil {
		return def
	}
	switch n := v.(type) {
	case int:
		return n
	case int64:
		return int(n)
	case float64:
		return int(n)
	case string:
		if parsed, err := strconv.Atoi(n); err == nil {
			return parsed
		}
	}
	return def
}

func (d *storeDecoder) Bool(key string, def bool) bool {
	v, ok := d.Get(key)
	if !ok || v == nil {
		return def
	}
	switch b := v.(type) {
	case bool:
		return b
	case string:
		if parsed, err := strconv.ParseBool(b); err == nil {
			return parsed
		}
	}
	return def
}

func (d *storeDecoder) Duration(key string, def time.Duration) time.Duration {
	v, ok := d.Get(key)
	if !ok || v == nil {
		return def
	}
	switch dur := v.(type) {
	case time.Duration:
		return dur
	case int64:
		return time.Duration(dur)
	case int:
		return time.Duration(dur)
	case string:
		if parsed, err := time.ParseDuration(dur); err == nil {
			return parsed
		}
	}
	return def
}

func (d *storeDecoder) Keys() []string {
	d.store.mu.RLock()
	defer d.store.mu.RUnlock()
	all := d.store.allPathsLocked()
	var keys []string
	prefixDot := ""
	if d.prefix != "" {
		prefixDot = d.prefix + "."
	}
	for _, p := range all {
		if prefixDot == "" {
			keys = append(keys, p)
		} else if strings.HasPrefix(p, prefixDot) {
			keys = append(keys, strings.TrimPrefix(p, prefixDot))
		}
	}
	return slices.Clone(keys)
}

func (d *storeDecoder) Decode(target any) error {
	if target == nil {
		return errors.New(errors.CodeInvalidArgument, "decode target cannot be nil")
	}
	d.store.mu.RLock()
	nested := make(map[string]any)
	prefixDot := ""
	if d.prefix != "" {
		prefixDot = d.prefix + "."
	}
	for _, p := range d.store.allPathsLocked() {
		var rel string
		if prefixDot == "" {
			rel = p
		} else if strings.HasPrefix(p, prefixDot) {
			rel = strings.TrimPrefix(p, prefixDot)
		} else {
			continue
		}
		lv, ok := d.store.resolveLocked(p)
		if !ok {
			continue
		}
		insertNested(nested, strings.Split(rel, "."), lv.value)
	}
	d.store.mu.RUnlock()

	raw, err := json.Marshal(nested)
	if err != nil {
		return errors.Wrap(errors.CodeInternal, "failed to encode config snapshot", err)
	}
	if err := json.Unmarshal(raw, target); err != nil {
		return errors.Wrap(errors.CodeInvalidArgument, "failed to decode config into target struct", err)
	}
	return nil
}

func insertNested(m map[string]any, parts []string, val any) {
	cur := m
	for i, part := range parts {
		if i == len(parts)-1 {
			cur[part] = val
			return
		}
		child, ok := cur[part].(map[string]any)
		if !ok {
			child = make(map[string]any)
			cur[part] = child
		}
		cur = child
	}
}
