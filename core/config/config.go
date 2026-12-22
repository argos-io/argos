// Package config implements Argos zero-config-file-first layered configuration
// with source provenance, schema metadata, static/dynamic reload guards, and
// optional external file parser integration (YAML via plugin/config/yaml).
package config

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/argos-io/argos/core/errors"
)

// MaxConfigFileSize bounds optional configuration files read from disk (16 MiB).
const MaxConfigFileSize = 16 << 20

// SourceKind orders configuration precedence from lowest to highest:
// SourceDefault < SourceFile < SourceFlag < SourceOverride.
type SourceKind uint8

const (
	SourceDefault SourceKind = iota + 1
	SourceFile
	SourceFlag
	SourceOverride
)

func (s SourceKind) String() string {
	switch s {
	case SourceDefault:
		return "default"
	case SourceFile:
		return "file"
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
// Decoders obtained from Store.Sub (including Reload draft views once Reload completes)
// are live views over the Store's currently committed snapshot.
type Decoder interface {
	Decode(target any) error
	Sub(prefix string) Decoder
	Get(key string) (any, bool)
	String(key, def string) string
	Int(key string, def int) int
	Bool(key string, def bool) bool
	Duration(key string, def time.Duration) (time.Duration, error)
	Keys() []string
}

// NewMapDecoder returns an isolated decoder, empty on conflicting paths.
// Use NewMapDecoderChecked when loading user configuration.
func NewMapDecoder(data map[string]any) Decoder {
	d, err := NewMapDecoderChecked(data)
	if err != nil {
		return NewStore().Sub("")
	}
	return d
}

// NewMapDecoderChecked rejects duplicate normalized paths before publishing any values.
func NewMapDecoderChecked(data map[string]any) (Decoder, error) {
	flat := make(map[string]any)
	if err := flattenMap("", data, flat); err != nil {
		return nil, err
	}
	s := NewStore()
	for k, v := range flat {
		if k != "" {
			s.defaults[k] = layerValue{value: cloneConfigValue(v), source: SourceDefault, location: "map"}
		}
	}
	return s.Sub(""), nil
}

type layerValue struct {
	value      any
	source     SourceKind
	location   string
	rawFlag    string
	hasRawFlag bool
}

// Store holds layered configuration values with thread-safe lookup and atomic hot reload.
type Store struct {
	// reloadMu serializes Reload calls end-to-end (Clone -> prepare -> guard -> onApply -> commit)
	// so concurrent reloads cannot interleave and silently drop each other's changes.
	reloadMu sync.Mutex
	mu       sync.RWMutex
	schema   map[string]FieldMeta
	defaults map[string]layerValue
	file     map[string]layerValue
	flags    map[string]layerValue
	override map[string]layerValue
	flagDefs map[string]string // maps flag names like "--listen" to "server.listen"
	// sensitive holds paths (and subtrees) marked secret via MarkSensitive,
	// independently of schema metadata so marking never alters mutability or defaults.
	sensitive map[string]bool
	// liveParent, set only on Reload draft snapshots, points back to the owning Store.
	// Once draftDone becomes true (after Reload commits or aborts), Decoders created
	// from the draft delegate reads to liveParent so saved handles stay live views of
	// the latest committed snapshot.
	liveParent *Store
	draftDone  atomic.Bool
}

// NewStore creates a new isolated configuration Store with standard core flag aliases.
func NewStore() *Store {
	return &Store{
		schema:    make(map[string]FieldMeta),
		defaults:  make(map[string]layerValue),
		file:      make(map[string]layerValue),
		flags:     make(map[string]layerValue),
		override:  make(map[string]layerValue),
		sensitive: make(map[string]bool),
		flagDefs: map[string]string{
			"listen":        "server.listen",
			"log-level":     "telemetry.log_level",
			"otel-endpoint": "telemetry.otel.endpoint",
			"admin-listen":  "admin.listen",
		},
	}
}

func cloneLayerMap(src map[string]layerValue) map[string]layerValue {
	out := make(map[string]layerValue, len(src))
	for k, lv := range src {
		lv.value = cloneConfigValue(lv.value)
		out[k] = lv
	}
	return out
}

func cloneSchemaMap(src map[string]FieldMeta) map[string]FieldMeta {
	out := make(map[string]FieldMeta, len(src))
	for k, fm := range src {
		fm.Default = cloneConfigValue(fm.Default)
		out[k] = fm
	}
	return out
}

// Clone returns an independent deep snapshot of the Store.
func (s *Store) Clone() *Store {
	s.mu.RLock()
	defer s.mu.RUnlock()

	cp := &Store{
		schema:    cloneSchemaMap(s.schema),
		defaults:  cloneLayerMap(s.defaults),
		file:      cloneLayerMap(s.file),
		flags:     cloneLayerMap(s.flags),
		override:  cloneLayerMap(s.override),
		flagDefs:  maps.Clone(s.flagDefs),
		sensitive: maps.Clone(s.sensitive),
	}
	return cp
}

// MarkSensitive marks configuration paths as secrets so Explain redacts them.
// A marked path also covers every descendant path ("a.b" redacts "a.b.c").
// Unlike RegisterSchema it does not touch mutability, defaults or JSON Schema.
func (s *Store) MarkSensitive(paths ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sensitive == nil {
		s.sensitive = make(map[string]bool)
	}
	for _, p := range paths {
		if p = normalizePath(p); p != "" {
			s.sensitive[p] = true
		}
	}
}

// isMarkedSensitiveLocked reports whether path or one of its ancestors was
// passed to MarkSensitive. Callers must hold s.mu.
func (s *Store) isMarkedSensitiveLocked(path string) bool {
	for p := path; p != ""; {
		if s.sensitive[p] {
			return true
		}
		i := strings.LastIndexByte(p, '.')
		if i < 0 {
			break
		}
		p = p[:i]
	}
	return false
}

// isSchemaSensitiveLocked reports whether path or one of its ancestors has
// Sensitive: true in s.schema. Callers must hold s.mu.
func (s *Store) isSchemaSensitiveLocked(path string) bool {
	for p := path; p != ""; {
		if meta, ok := s.schema[p]; ok && meta.Sensitive {
			return true
		}
		i := strings.LastIndexByte(p, '.')
		if i < 0 {
			break
		}
		p = p[:i]
	}
	return false
}

func (s *Store) isPathSensitiveLocked(path string) bool {
	return s.isSchemaSensitiveLocked(path) || IsSensitiveName(path) || s.isMarkedSensitiveLocked(path)
}

// RegisterFlagAlias binds a top-level CLI flag name (without leading "--") to a dotted path.
func (s *Store) RegisterFlagAlias(flagName, path string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.flagDefs[strings.TrimPrefix(flagName, "--")] = normalizePath(path)
}

// RegisterSchema registers FieldMeta descriptors and optionally seeds their defaults.
func (s *Store) RegisterSchema(fields ...FieldMeta) { s.registerSchema(false, fields...) }

// RegisterSchemaIfAbsent preserves explicitly configured field metadata.
func (s *Store) RegisterSchemaIfAbsent(fields ...FieldMeta) { s.registerSchema(true, fields...) }

func (s *Store) registerSchema(onlyMissing bool, fields ...FieldMeta) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, f := range fields {
		p := normalizePath(f.Path)
		if p == "" {
			continue
		}
		if _, exists := s.schema[p]; onlyMissing && exists {
			continue
		}
		f.Path = p
		if f.Mutability == "" {
			f.Mutability = MutabilityStatic
		}
		f.Default = cloneConfigValue(f.Default)
		s.schema[p] = f
		if f.Default != nil {
			s.setLayerFlattenedLocked(s.defaults, p, f.Default, SourceDefault, "code_default")
		}
		if lv, ok := s.flags[p]; ok && lv.hasRawFlag {
			lv.value = s.coerceForPathLocked(p, lv.rawFlag)
			s.flags[p] = lv
		}
	}
}

func (s *Store) setLayerFlattenedLocked(layer map[string]layerValue, p string, val any, src SourceKind, loc string) {
	delete(layer, p)
	prefixDot := p + "."
	for k := range layer {
		if strings.HasPrefix(k, prefixDot) {
			delete(layer, k)
		}
	}
	if m, ok := val.(map[string]any); ok {
		if len(m) == 0 {
			layer[p] = layerValue{value: map[string]any{}, source: src, location: loc}
			return
		}
		flat := make(map[string]any, len(m))
		if err := flattenMap(p, m, flat); err == nil {
			for k, v := range flat {
				nk := normalizePath(k)
				layer[nk] = layerValue{value: cloneConfigValue(v), source: src, location: loc}
			}
			return
		}
	}
	layer[p] = layerValue{value: cloneConfigValue(val), source: src, location: loc}
}

// SetDefault sets a lowest-precedence default value for path.
func (s *Store) SetDefault(path string, val any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := normalizePath(path)
	s.setLayerFlattenedLocked(s.defaults, p, val, SourceDefault, "code_default")
}

// SetOverride sets a highest-precedence explicit Go override for path.
func (s *Store) SetOverride(path string, val any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := normalizePath(path)
	s.setLayerFlattenedLocked(s.override, p, val, SourceOverride, "code_override")
}

// LoadBytes parses optional config bytes using parser and populates the file layer.
func (s *Store) LoadBytes(parser Parser, data []byte, location string) error {
	if parser == nil {
		return errors.New(errors.CodeInvalidArgument, "config parser is nil").
			WithRemediation("Provide a valid Parser (e.g. plugin/config/yaml) or pass runtime flags via --set.")
	}
	if len(data) > MaxConfigFileSize {
		return errors.Newf(errors.CodeResourceExhausted,
			"config payload %q (%d bytes) exceeds maximum size of %d bytes", location, len(data), MaxConfigFileSize).
			WithRemediation("Keep configuration files under 16 MiB.")
	}
	raw, err := parser.Parse(data)
	if err != nil {
		return errors.Wrap(errors.CodeInvalidArgument, "failed to parse configuration file", err).
			WithRemediation("Verify YAML syntax and types, or run argos config explain.")
	}
	flat := make(map[string]any)
	if err := flattenMap("", raw, flat); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.file = make(map[string]layerValue, len(flat))
	for k, v := range flat {
		p := normalizePath(k)
		s.file[p] = layerValue{value: cloneConfigValue(v), source: SourceFile, location: location}
	}
	return nil
}

// LoadFile loads an optional configuration file from disk via parser (bounded to 16 MiB).
func (s *Store) LoadFile(parser Parser, path string) error {
	f, err := os.Open(path)
	if err != nil {
		return errors.Wrap(errors.CodeNotFound, fmt.Sprintf("unable to read config file %q", path), err).
			WithRemediation("Omit --config to run with zero-config defaults and --set flags, or supply a readable YAML path.")
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, MaxConfigFileSize+1))
	if err != nil {
		return errors.Wrap(errors.CodeNotFound, fmt.Sprintf("unable to read config file %q", path), err).
			WithRemediation("Omit --config to run with zero-config defaults and --set flags, or supply a readable YAML path.")
	}
	if len(data) > MaxConfigFileSize {
		return errors.Newf(errors.CodeResourceExhausted,
			"config file %q exceeds maximum size of %d bytes", path, MaxConfigFileSize).
			WithRemediation("Keep configuration files under 16 MiB.")
	}
	return s.LoadBytes(parser, data, path)
}

// LoadFlags parses CLI arguments supporting repeatable `--set key.path=val` and registered flag aliases.
// Returns the optional `--config` path if supplied. On error, s.flags is left unchanged.
func (s *Store) LoadFlags(args []string) (configPath string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	staged := make(map[string]layerValue)
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			break
		}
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
			staged[path] = layerValue{
				value:      s.coerceForPathLocked(path, rawVal),
				source:     SourceFlag,
				location:   "--set " + path,
				rawFlag:    rawVal,
				hasRawFlag: true,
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
				staged[path] = layerValue{
					value:      s.coerceForPathLocked(path, val),
					source:     SourceFlag,
					location:   "--" + name,
					rawFlag:    val,
					hasRawFlag: true,
				}
			}
		}
	}
	for k, v := range staged {
		s.flags[k] = v
	}
	return configPath, nil
}

// Get retrieves a defensive copy of the effective value for path according to precedence rules.
func (s *Store) Get(path string) (any, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	lv, ok := s.resolveLocked(normalizePath(path))
	if !ok {
		return nil, false
	}
	return cloneConfigValue(lv.value), true
}

// LookupSource retrieves a defensive copy of the effective value and winning SourceKind for path.
func (s *Store) LookupSource(path string) (any, SourceKind, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	lv, ok := s.resolveLocked(normalizePath(path))
	if !ok {
		return nil, 0, false
	}
	return cloneConfigValue(lv.value), lv.source, true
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

// sensitiveNameParts are key-name fragments treated as secrets by Explain even
// when no schema marks them Sensitive.
var sensitiveNameParts = [...]string{"token", "password", "passwd", "secret", "credential", "private_key", "privatekey", "api_key", "apikey", "access_key", "hmac", "authorization", "passphrase", "cookie"}

// IsSensitiveName reports whether the last non-index segment of a config path
// looks like a secret (token/password/secret/credential/…/key). Matching is
// case-insensitive; a segment named exactly "key" or ending in "_key"/"-key"
// also matches.
func IsSensitiveName(path string) bool {
	cur := strings.ToLower(strings.TrimSpace(path))
	for cur != "" {
		seg := cur
		if i := strings.LastIndexByte(cur, '.'); i >= 0 {
			seg = cur[i+1:]
			cur = cur[:i]
		} else {
			cur = ""
		}
		if isCanonicalUint(seg) {
			continue
		}
		return isSensitiveSegment(seg)
	}
	return false
}

func isSensitiveSegment(seg string) bool {
	if seg == "key" || strings.HasSuffix(seg, "_key") || strings.HasSuffix(seg, "-key") {
		return true
	}
	for _, part := range sensitiveNameParts {
		if strings.Contains(seg, part) {
			return true
		}
	}
	return false
}

// Explain returns a sorted provenance report of all effective fields with
// Sensitive values redacted. A field (including nested map/array subfields) is
// redacted when its schema marks it Sensitive, its name matches IsSensitiveName,
// or it was marked via MarkSensitive.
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
		val := cloneConfigValue(lv.value)
		sensitive := s.isPathSensitiveLocked(p)
		if sensitive {
			val = "***REDACTED***"
		} else {
			val = s.redactNestedLocked(p, p, val)
		}
		entries = append(entries, Entry{
			Path:       p,
			Value:      val,
			Source:     lv.source,
			SourceName: lv.source.String(),
			Location:   lv.location,
			Mutability: mut,
			Sensitive:  sensitive,
		})
	}
	return entries
}

// redactNestedLocked recursively redacts sensitive subkeys inside already-cloned
// nested maps and slices (such as YAML rule lists or API key entry lists).
func (s *Store) redactNestedLocked(unindexedPath, indexedPath string, val any) any {
	switch tv := val.(type) {
	case map[string]any:
		for k, subVal := range tv {
			nk := normalizePath(k)
			uSub := nk
			if unindexedPath != "" {
				uSub = unindexedPath + "." + nk
			}
			iSub := nk
			if indexedPath != "" {
				iSub = indexedPath + "." + nk
			}
			if s.isPathSensitiveLocked(uSub) || s.isPathSensitiveLocked(iSub) || IsSensitiveName(k) {
				tv[k] = "***REDACTED***"
			} else {
				tv[k] = s.redactNestedLocked(uSub, iSub, subVal)
			}
		}
		return tv
	case []any:
		for i, elem := range tv {
			iSub := strconv.Itoa(i)
			if indexedPath != "" {
				iSub = indexedPath + "." + iSub
			}
			if s.isSchemaSensitiveLocked(iSub) || s.isMarkedSensitiveLocked(iSub) {
				tv[i] = "***REDACTED***"
			} else {
				tv[i] = s.redactNestedLocked(unindexedPath, iSub, elem)
			}
		}
		return tv
	case map[string]string:
		for k := range tv {
			nk := normalizePath(k)
			uSub := nk
			if unindexedPath != "" {
				uSub = unindexedPath + "." + nk
			}
			iSub := nk
			if indexedPath != "" {
				iSub = indexedPath + "." + nk
			}
			if s.isPathSensitiveLocked(uSub) || s.isPathSensitiveLocked(iSub) || IsSensitiveName(k) {
				tv[k] = "***REDACTED***"
			}
		}
		return tv
	case []map[string]string:
		for i, elem := range tv {
			if elem == nil {
				continue
			}
			iSub := strconv.Itoa(i)
			if indexedPath != "" {
				iSub = indexedPath + "." + iSub
			}
			tv[i] = s.redactNestedLocked(unindexedPath, iSub, elem).(map[string]string)
		}
		return tv
	case []map[string]any:
		for i, elem := range tv {
			if elem == nil {
				continue
			}
			iSub := strconv.Itoa(i)
			if indexedPath != "" {
				iSub = indexedPath + "." + iSub
			}
			tv[i] = s.redactNestedLocked(unindexedPath, iSub, elem).(map[string]any)
		}
		return tv
	default:
		return val
	}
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
				if existing, ok := props[part].(map[string]any); ok {
					if ep, ok := existing["properties"].(map[string]any); ok {
						node["properties"] = ep
					}
				}
				if t == "object" && node["properties"] == nil {
					node["properties"] = map[string]any{}
				}
				if f.Description != "" {
					node["description"] = f.Description
				}
				if f.Sensitive {
					node["writeOnly"] = true
				}
				if f.Default != nil {
					node["default"] = cloneConfigValue(f.Default)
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
				childProps, ok := child["properties"].(map[string]any)
				if !ok || childProps == nil {
					childProps = map[string]any{}
					child["properties"] = childProps
				}
				props = childProps
			}
		}
	}
	return json.MarshalIndent(root, "", "  ")
}

// Reload prepares an updated configuration using prepare(draft), validates mutability,
// invokes onApply, and commits the new snapshot to the Store.
//
// Any change to a field marked MutabilityStatic is rejected with CodeFailedPrecondition,
// leaving the active Store untouched. If prepare or onApply returns an error, the Store
// itself is NOT updated (best-effort semantics: any plugin whose Reload hook ran earlier
// inside onApply is not automatically rolled back).
//
// Decoders obtained from next.Sub(...) inside onApply read the candidate draft while
// Reload is running and transparently switch to the owning Store once Reload finishes
// (whether committed or aborted), so saved Decoder handles always act as live views of
// the latest committed snapshot.
//
// Concurrent Reload calls are serialized. Mutability is always evaluated against the
// active Store's schema: schema registrations performed on the draft inside prepare are
// neither committed nor able to relax the static-field guard. prepare and onApply must
// not call Reload on the same Store (that would deadlock).
func (s *Store) Reload(ctx context.Context, prepare func(draft *Store) error, onApply func(ctx context.Context, changedPaths []string, next *Store) error) error {
	s.reloadMu.Lock()
	defer s.reloadMu.Unlock()

	base := s.Clone()
	draft := base.Clone()
	draft.liveParent = s
	defer draft.draftDone.Store(true)

	if prepare != nil {
		if err := prepare(draft); err != nil {
			return err
		}
	}

	draft.mu.RLock()
	s.mu.RLock()
	changed := diffStores(base, draft)
	var staticViolations []string
	for _, p := range changed {
		if !s.isDynamicPathLocked(p) {
			staticViolations = append(staticViolations, p)
		}
	}
	s.mu.RUnlock()
	draft.mu.RUnlock()

	if len(changed) == 0 {
		return nil
	}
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

	draft.mu.RLock()
	defer draft.mu.RUnlock()
	s.mu.Lock()
	// Apply only edits made on the draft, preserving unrelated direct writes.
	mergeLayer(s.defaults, base.defaults, draft.defaults)
	mergeLayer(s.file, base.file, draft.file)
	mergeLayer(s.flags, base.flags, draft.flags)
	mergeLayer(s.override, base.override, draft.override)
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
	for _, layer := range []map[string]layerValue{s.override, s.flags, s.file, s.defaults} {
		if lv, ok := layer[path]; ok {
			return lv, true
		}
	}
	return layerValue{}, false
}

func (s *Store) allPathsLocked() []string {
	seen := make(map[string]struct{})
	for _, m := range []map[string]layerValue{s.defaults, s.file, s.flags, s.override} {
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
	// Schema-less fallback is deliberately conservative: strconv.ParseBool would turn
	// "1"/"0"/"t"/"f" into booleans (so --set x.max_attempts=1 became true), and
	// strconv.ParseInt would turn identifiers such as "007" into numbers.
	switch strings.ToLower(raw) {
	case "true":
		return true
	case "false":
		return false
	}
	if isCanonicalInt(raw) {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
			return n
		}
	}
	return raw
}

// isCanonicalInt reports whether raw is a plain base-10 integer without sign prefix "+",
// leading zeros, whitespace, or digit separators (e.g. "0", "42", "-7"; not "007", "+1", "1_000").
func isCanonicalInt(raw string) bool {
	digits := strings.TrimPrefix(raw, "-")
	if digits == "" || len(digits) > 19 {
		return false
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return false
		}
	}
	if len(digits) > 1 && digits[0] == '0' {
		return false
	}
	return !(digits == "0" && raw != "0") // reject "-0"
}

func mergeLayer(dst, base, next map[string]layerValue) {
	for k := range base {
		if _, ok := next[k]; !ok {
			delete(dst, k)
		}
	}
	for k, v := range next {
		if old, ok := base[k]; !ok || !reflect.DeepEqual(old, v) {
			v.value = cloneConfigValue(v.value)
			dst[k] = v
		}
	}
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
		if ok1 != ok2 || !reflect.DeepEqual(lv1.value, lv2.value) {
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

func flattenMap(prefix string, m map[string]any, out map[string]any) error {
	for k, v := range m {
		full := k
		if prefix != "" {
			full = prefix + "." + k
		}
		if sub, ok := v.(map[string]any); ok {
			if len(sub) == 0 {
				key := normalizePath(full)
				if _, exists := out[key]; exists {
					return errors.Newf(errors.CodeInvalidArgument, "duplicate configuration path %q", key)
				}
				out[key] = map[string]any{}
				continue
			}
			key := normalizePath(full)
			if existing, exists := out[key]; exists {
				if _, isMap := existing.(map[string]any); !isMap {
					return errors.Newf(errors.CodeInvalidArgument, "configuration path %q conflicts between scalar and object", key)
				}
			}
			if err := flattenMap(full, sub, out); err != nil {
				return err
			}
		} else {
			key := normalizePath(full)
			if _, exists := out[key]; exists {
				return errors.Newf(errors.CodeInvalidArgument, "duplicate configuration path %q", key)
			}
			childPrefix := key + "."
			for existingKey := range out {
				if strings.HasPrefix(existingKey, childPrefix) {
					return errors.Newf(errors.CodeInvalidArgument, "configuration path %q conflicts between scalar and object", key)
				}
			}
			out[key] = v
		}
	}
	return nil
}

type storeDecoder struct {
	store  *Store
	prefix string
}

func (d *storeDecoder) activeStore() *Store {
	if d.store.liveParent != nil && d.store.draftDone.Load() {
		return d.store.liveParent
	}
	return d.store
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
		store:  d.activeStore(),
		prefix: d.fullKey(prefix),
	}
}

func (d *storeDecoder) Get(key string) (any, bool) {
	return d.activeStore().Get(d.fullKey(key))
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
	case int8:
		return int(n)
	case int16:
		return int(n)
	case int32:
		return int(n)
	case int64:
		if n < int64(math.MinInt) || n > int64(math.MaxInt) {
			return def
		}
		return int(n)
	case uint:
		if n > uint(math.MaxInt) {
			return def
		}
		return int(n)
	case uint8:
		return int(n)
	case uint16:
		return int(n)
	case uint32:
		if uint64(n) > uint64(math.MaxInt) {
			return def
		}
		return int(n)
	case uint64:
		if n > uint64(math.MaxInt) {
			return def
		}
		return int(n)
	case float32:
		f := float64(n)
		if math.IsNaN(f) || math.IsInf(f, 0) || f < float64(math.MinInt) || f >= math.Ldexp(1, strconv.IntSize-1) || math.Trunc(f) != f {
			return def
		}
		return int(f)
	case float64:
		if math.IsNaN(n) || math.IsInf(n, 0) || n < float64(math.MinInt) || n >= math.Ldexp(1, strconv.IntSize-1) || math.Trunc(n) != n {
			return def
		}
		return int(n)
	case json.Number:
		if parsed, err := n.Int64(); err == nil {
			if parsed < int64(math.MinInt) || parsed > int64(math.MaxInt) {
				return def
			}
			return int(parsed)
		}
	case string:
		if parsed, err := strconv.ParseInt(strings.TrimSpace(n), 10, 0); err == nil {
			return int(parsed)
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
	case int:
		return intToBool(int64(b), def)
	case int64:
		return intToBool(b, def)
	case float64:
		if b == 0 || b == 1 {
			return b == 1
		}
	case json.Number:
		if parsed, err := b.Int64(); err == nil {
			return intToBool(parsed, def)
		}
	case string:
		// Accepts true/false (any case) plus 1/0/t/f as produced by strconv.FormatBool & shells.
		if parsed, err := strconv.ParseBool(strings.TrimSpace(b)); err == nil {
			return parsed
		}
	}
	return def
}

func intToBool(n int64, def bool) bool {
	switch n {
	case 0:
		return false
	case 1:
		return true
	default:
		return def
	}
}

// ParseDuration parses a configuration value into a time.Duration.
// Accepted inputs are time.Duration values, Go duration strings with explicit units
// (e.g. "500ms", "5s", "0"), and numeric zero (0 means disabled/zero).
// Non-zero bare integers and floats are rejected with CodeInvalidArgument because
// their unit (ns vs ms vs s) is ambiguous.
func ParseDuration(key string, raw any) (time.Duration, error) {
	if raw == nil {
		return 0, nil
	}
	switch v := raw.(type) {
	case time.Duration:
		return v, nil
	case string:
		s := strings.TrimSpace(v)
		if s == "" {
			return 0, invalidDurationErr(key, raw)
		}
		d, err := time.ParseDuration(s)
		if err != nil {
			return 0, invalidDurationErr(key, raw)
		}
		return d, nil
	case int:
		if v == 0 {
			return 0, nil
		}
		return 0, ambiguousDurationErr(key, raw)
	case int8:
		if v == 0 {
			return 0, nil
		}
		return 0, ambiguousDurationErr(key, raw)
	case int16:
		if v == 0 {
			return 0, nil
		}
		return 0, ambiguousDurationErr(key, raw)
	case int32:
		if v == 0 {
			return 0, nil
		}
		return 0, ambiguousDurationErr(key, raw)
	case int64:
		if v == 0 {
			return 0, nil
		}
		return 0, ambiguousDurationErr(key, raw)
	case uint:
		if v == 0 {
			return 0, nil
		}
		return 0, ambiguousDurationErr(key, raw)
	case uint8:
		if v == 0 {
			return 0, nil
		}
		return 0, ambiguousDurationErr(key, raw)
	case uint16:
		if v == 0 {
			return 0, nil
		}
		return 0, ambiguousDurationErr(key, raw)
	case uint32:
		if v == 0 {
			return 0, nil
		}
		return 0, ambiguousDurationErr(key, raw)
	case uint64:
		if v == 0 {
			return 0, nil
		}
		return 0, ambiguousDurationErr(key, raw)
	case float32:
		if v == 0 {
			return 0, nil
		}
		return 0, ambiguousDurationErr(key, raw)
	case float64:
		if v == 0 {
			return 0, nil
		}
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return 0, invalidDurationErr(key, raw)
		}
		return 0, ambiguousDurationErr(key, raw)
	case json.Number:
		if n, err := v.Int64(); err == nil {
			if n == 0 {
				return 0, nil
			}
			return 0, ambiguousDurationErr(key, raw)
		}
		if f, err := v.Float64(); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			if f == 0 {
				return 0, nil
			}
			return 0, ambiguousDurationErr(key, raw)
		}
		return 0, invalidDurationErr(key, raw)
	default:
		return 0, invalidDurationErr(key, raw)
	}
}

func ambiguousDurationErr(key string, raw any) error {
	return errors.Newf(errors.CodeInvalidArgument,
		"invalid duration for %q: bare number %v has no unit", key, raw).
		WithDomain(errors.DomainFramework).
		WithRemediation(`Use a duration string with an explicit unit such as "5s" or "500ms" (or 0 to disable).`)
}

func invalidDurationErr(key string, raw any) error {
	return errors.Newf(errors.CodeInvalidArgument,
		"invalid duration for %q: %v", key, raw).
		WithDomain(errors.DomainFramework).
		WithRemediation(`Use a duration string with an explicit unit such as "5s" or "500ms" (or 0 to disable).`)
}

func (d *storeDecoder) Duration(key string, def time.Duration) (time.Duration, error) {
	v, ok := d.Get(key)
	if !ok || v == nil {
		return def, nil
	}
	return ParseDuration(d.fullKey(key), v)
}

func (d *storeDecoder) Keys() []string {
	st := d.activeStore()
	st.mu.RLock()
	defer st.mu.RUnlock()
	all := st.allPathsLocked()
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
	st := d.activeStore()
	st.mu.RLock()
	b := &nestedBuilder{nodeSrc: make(map[string]SourceKind)}
	var root any
	prefixDot := ""
	if d.prefix != "" {
		prefixDot = d.prefix + "."
		// A scoped decoder may point directly at a scalar or list value (e.g. Sub("filters.server")).
		if lv, ok := st.resolveLocked(d.prefix); ok {
			root = cloneConfigValue(lv.value)
			b.nodeSrc[""] = lv.source
		}
	}
	var buildErr error
	for _, p := range st.allPathsLocked() {
		var rel string
		if prefixDot == "" {
			rel = p
		} else if strings.HasPrefix(p, prefixDot) {
			rel = strings.TrimPrefix(p, prefixDot)
		} else {
			continue
		}
		lv, ok := st.resolveLocked(p)
		if !ok {
			continue
		}
		// allPathsLocked is sorted, so a parent value is always inserted before its
		// children and precedence rules can be enforced cleanly.
		root, buildErr = b.set(root, "", strings.Split(rel, "."), lv.value, lv.source)
		if buildErr != nil {
			break
		}
	}
	st.mu.RUnlock()
	if buildErr != nil {
		return buildErr
	}
	if root == nil && d.prefix != "" {
		// No key exists at or under this prefix: leave caller-provided defaults untouched.
		if _, hasExact := b.nodeSrc[""]; !hasExact {
			rv := reflect.ValueOf(target)
			if rv.Kind() != reflect.Pointer || rv.IsNil() {
				return errors.New(errors.CodeInvalidArgument, "decode target must be a non-nil pointer")
			}
			return nil
		}
	}
	if root == nil && d.prefix == "" {
		root = map[string]any{}
	}

	raw, err := json.Marshal(root)
	if err != nil {
		return errors.Wrap(errors.CodeInternal, "failed to encode config snapshot", err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(target); err != nil {
		return errors.Wrap(errors.CodeInvalidArgument, "failed to decode config into target struct", err)
	}
	return nil
}

// MaxListIndex bounds numeric path segments (e.g. filters.server.<idx>.name) that are merged
// into list values, preventing a single override from allocating an arbitrarily large slice.
const MaxListIndex = 1024

// isCanonicalUint reports whether raw is a canonical non-negative base-10 integer ("0", "1", "42"; not "007", "-1", "+1").
func isCanonicalUint(raw string) bool {
	if raw == "" || len(raw) > 19 {
		return false
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return false
		}
	}
	return !(len(raw) > 1 && raw[0] == '0')
}

// nestedBuilder assembles a JSON-compatible tree from flattened dotted paths.
type nestedBuilder struct {
	// nodeSrc records the winning SourceKind of each directly assigned relative path so
	// lower-precedence children cannot clobber a higher-precedence scalar/list/object parent.
	nodeSrc map[string]SourceKind
}

func (b *nestedBuilder) set(node any, path string, parts []string, val any, src SourceKind) (any, error) {
	if len(parts) == 0 {
		if prevSrc, ok := b.nodeSrc[path]; ok && src < prevSrc {
			return node, nil
		}
		b.nodeSrc[path] = src
		return cloneConfigValue(val), nil
	}
	if parentSrc, ok := b.nodeSrc[path]; ok && src < parentSrc {
		return node, nil
	}
	part := parts[0]
	childPath := part
	if path != "" {
		childPath = path + "." + part
	}
	switch n := node.(type) {
	case []any:
		if !isCanonicalUint(part) {
			m := map[string]any{}
			child, err := b.set(nil, childPath, parts[1:], val, src)
			if err != nil {
				return nil, err
			}
			m[part] = child
			return m, nil
		}
		idx, err := strconv.Atoi(part)
		if err != nil || idx < 0 || idx > MaxListIndex {
			return nil, errors.Newf(errors.CodeInvalidArgument,
				"config list index %q at %q exceeds maximum %d", part, childPath, MaxListIndex).
				WithRemediation("Use list indexes within the existing list bounds.")
		}
		for len(n) <= idx {
			n = append(n, nil)
		}
		child, err := b.set(n[idx], childPath, parts[1:], val, src)
		if err != nil {
			return nil, err
		}
		n[idx] = child
		return n, nil
	case []map[string]any:
		arr := make([]any, len(n))
		for i, elem := range n {
			if elem != nil {
				arr[i] = cloneConfigValue(elem)
			}
		}
		return b.set(arr, path, parts, val, src)
	case map[string]any:
		child, err := b.set(n[part], childPath, parts[1:], val, src)
		if err != nil {
			return nil, err
		}
		n[part] = child
		return n, nil
	default:
		if isCanonicalUint(part) {
			idx, err := strconv.Atoi(part)
			if err != nil || idx < 0 || idx > MaxListIndex {
				return nil, errors.Newf(errors.CodeInvalidArgument,
					"config list index %q at %q exceeds maximum %d", part, childPath, MaxListIndex).
					WithRemediation("Use contiguous list indexes starting at 0.")
			}
			arr := make([]any, idx+1)
			child, err := b.set(nil, childPath, parts[1:], val, src)
			if err != nil {
				return nil, err
			}
			arr[idx] = child
			return arr, nil
		}
		m := map[string]any{}
		child, err := b.set(nil, childPath, parts[1:], val, src)
		if err != nil {
			return nil, err
		}
		m[part] = child
		return m, nil
	}
}

// cloneConfigValue deep-copies maps and slices so Decode, Get, and Explain never share mutable references with Store layers.
func cloneConfigValue(v any) any {
	switch tv := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(tv))
		for k, val := range tv {
			out[k] = cloneConfigValue(val)
		}
		return out
	case []any:
		out := make([]any, len(tv))
		for i, val := range tv {
			out[i] = cloneConfigValue(val)
		}
		return out
	case []map[string]any:
		out := make([]map[string]any, len(tv))
		for i, m := range tv {
			if m != nil {
				out[i] = cloneConfigValue(m).(map[string]any)
			}
		}
		return out
	case map[string]string:
		return maps.Clone(tv)
	case []string:
		return slices.Clone(tv)
	case []int:
		return slices.Clone(tv)
	case []int64:
		return slices.Clone(tv)
	case []float64:
		return slices.Clone(tv)
	case []bool:
		return slices.Clone(tv)
	case []byte:
		return slices.Clone(tv)
	default:
		return v
	}
}
