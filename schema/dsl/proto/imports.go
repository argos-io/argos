package protoparser

import (
	stderrors "errors"
	"fmt"
	"io"
	"os"
	stdpath "path"
	"path/filepath"
	"strings"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/schema/ir"
)

const maxProtoFileBytes = 16 << 20 // 16 MiB

// ParseOptions configures multi-file .proto parsing and import resolution.
type ParseOptions struct {
	// ImportPaths lists additional root directories searched in order (after the
	// entry .proto file's directory) when resolving imported .proto files.
	ImportPaths []string
}

// ParseFile reads path from disk, parses its Proto3 AST, and recursively resolves
// all imported .proto files across [filepath.Dir(path), opts.ImportPaths...],
// handling built-in google/protobuf/*.proto Well-Known Types virtually.
func ParseFile(path string, opts ...ParseOptions) (*ir.Schema, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New(errors.CodeInvalidArgument, "proto file path cannot be empty")
	}
	var importPaths []string
	for _, o := range opts {
		importPaths = append(importPaths, o.ImportPaths...)
	}
	cleanPath := filepath.Clean(path)
	raw, err := readProtoFileLimited(cleanPath)
	if err != nil {
		return nil, err
	}
	return ParseWithImports(cleanPath, string(raw), importPaths)
}

func readProtoFileLimited(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		if stderrors.Is(err, os.ErrNotExist) {
			return nil, errors.Wrap(errors.CodeNotFound, fmt.Sprintf("proto file not found: %s", path), err)
		}
		return nil, errors.Wrap(errors.CodeInternal, fmt.Sprintf("read proto file %s", path), err)
	}
	defer f.Close()

	data, err := io.ReadAll(io.LimitReader(f, maxProtoFileBytes+1))
	if err != nil {
		return nil, errors.Wrap(errors.CodeInternal, fmt.Sprintf("read proto file %s", path), err)
	}
	if int64(len(data)) > maxProtoFileBytes {
		return nil, errors.Newf(errors.CodeResourceExhausted, "proto file %s exceeds maximum size of %d bytes", path, maxProtoFileBytes)
	}
	return data, nil
}

// ParseWithImports parses Proto3 source src (with optional entry filename) and
// recursively resolves all imported .proto files across
// [filepath.Dir(filename) (when filename != ""), importPaths...].
func ParseWithImports(filename, src string, importPaths []string) (*ir.Schema, error) {
	rootP, err := parseSingleRaw(src)
	if err != nil {
		return nil, err
	}

	var searchDirs []string
	seenDirs := make(map[string]bool)
	if strings.TrimSpace(filename) != "" {
		entryDir := filepath.Dir(filepath.Clean(filename))
		searchDirs = append(searchDirs, entryDir)
		seenDirs[entryDir] = true
	}
	for _, dir := range importPaths {
		d := strings.TrimSpace(dir)
		if d == "" {
			continue
		}
		cd := filepath.Clean(d)
		if !seenDirs[cd] {
			seenDirs[cd] = true
			searchDirs = append(searchDirs, cd)
		}
	}

	rootDisplay := "<inline>"
	rootKey := "<inline>"
	if strings.TrimSpace(filename) != "" {
		rootDisplay = filepath.ToSlash(filepath.Clean(filename))
		rootKey = canonicalFileKey(filename)
	}

	rootUnit := &parsedUnit{
		canonKey:    rootKey,
		displayPath: rootDisplay,
		label:       filepath.Base(rootDisplay),
		p:           rootP,
	}

	loader := &importLoader{
		searchDirs: searchDirs,
		loaded:     make(map[string]*parsedUnit),
		inStack:    map[string]bool{rootKey: true},
		stack:      []*parsedUnit{rootUnit},
	}

	if err := loader.loadImports(rootUnit); err != nil {
		return nil, err
	}

	return mergeAndResolveUnits(rootUnit, loader.ordered)
}

type resolvedChild struct {
	unit   *parsedUnit
	public bool
}

type parsedUnit struct {
	canonKey      string
	displayPath   string
	label         string
	p             *parser
	children      []resolvedChild
	ownSymbols    map[string]string
	publicExports map[string]string
}

type importLoader struct {
	searchDirs []string
	loaded     map[string]*parsedUnit
	ordered    []*parsedUnit
	inStack    map[string]bool
	stack      []*parsedUnit
}

func (l *importLoader) loadImports(parent *parsedUnit) error {
	for _, imp := range parent.p.imports {
		cleanSlash, err := cleanRelativeImportPath(imp.path)
		if err != nil {
			return errors.Newf(errors.CodeInvalidArgument, "%s (at %s:%d)", err.Error(), parent.displayPath, imp.line)
		}
		if ir.IsVirtualWKTImport(cleanSlash) {
			continue
		}

		foundPath, ok := l.findOnDisk(parent, cleanSlash)
		if !ok {
			if imp.weak {
				continue
			}
			return errors.Newf(
				errors.CodeNotFound,
				"proto import %q (imported from %s:%d) not found in import paths %v",
				imp.path, parent.displayPath, imp.line, l.searchDirs,
			).WithRemediation(fmt.Sprintf("Pass --import-path / -I pointing to the directory containing %q.", imp.path))
		}

		canonKey := canonicalFileKey(foundPath)
		if l.inStack[canonKey] {
			return errors.Newf(errors.CodeInvalidArgument, "cyclic proto import: %s", l.formatCycle(canonKey, imp.path))
		}

		if cached, exists := l.loaded[canonKey]; exists {
			parent.children = append(parent.children, resolvedChild{unit: cached, public: imp.public})
			continue
		}

		raw, readErr := readProtoFileLimited(foundPath)
		if readErr != nil {
			return readErr
		}
		childP, parseErr := parseSingleRaw(string(raw))
		if parseErr != nil {
			ae := errors.From(parseErr)
			return errors.Newf(ae.Code, "in imported %q: %s", imp.path, ae.Message)
		}

		child := &parsedUnit{
			canonKey:    canonKey,
			displayPath: imp.path,
			label:       imp.path,
			p:           childP,
		}
		l.inStack[canonKey] = true
		l.stack = append(l.stack, child)
		if err := l.loadImports(child); err != nil {
			return err
		}
		l.stack = l.stack[:len(l.stack)-1]
		delete(l.inStack, canonKey)

		l.loaded[canonKey] = child
		l.ordered = append(l.ordered, child)
		parent.children = append(parent.children, resolvedChild{unit: child, public: imp.public})
	}
	return nil
}

func (l *importLoader) findOnDisk(parent *parsedUnit, cleanSlash string) (string, bool) {
	relOS := filepath.FromSlash(cleanSlash)
	for _, dir := range l.searchDirs {
		cand := filepath.Join(dir, relOS)
		if info, err := os.Stat(cand); err == nil && !info.IsDir() {
			return cand, true
		}
	}
	if parent.canonKey != "" && parent.canonKey != "<inline>" {
		cand := filepath.Join(filepath.Dir(parent.canonKey), relOS)
		if info, err := os.Stat(cand); err == nil && !info.IsDir() {
			return cand, true
		}
	}
	return "", false
}

func (l *importLoader) formatCycle(targetKey, targetLabel string) string {
	start := 0
	for i, u := range l.stack {
		if u.canonKey == targetKey {
			start = i
			break
		}
	}
	parts := make([]string, 0, len(l.stack)-start+1)
	for _, u := range l.stack[start:] {
		parts = append(parts, u.label)
	}
	if len(l.stack) > start && l.stack[start].canonKey == targetKey {
		parts = append(parts, l.stack[start].label)
	} else {
		parts = append(parts, targetLabel)
	}
	return strings.Join(parts, " -> ")
}

func cleanRelativeImportPath(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("empty proto import path")
	}
	if strings.Contains(raw, "\\") || strings.HasPrefix(raw, "/") || filepath.IsAbs(raw) {
		return "", fmt.Errorf("invalid proto import path %q: must be a relative forward-slash path", raw)
	}
	cleaned := stdpath.Clean(raw)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("invalid proto import path %q: parent directory traversal is forbidden", raw)
	}
	return cleaned, nil
}

func canonicalFileKey(p string) string {
	cleaned := filepath.Clean(p)
	abs, err := filepath.Abs(cleaned)
	if err != nil {
		abs = cleaned
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return resolved
	}
	if resolvedDir, err := filepath.EvalSymlinks(filepath.Dir(abs)); err == nil {
		return filepath.Join(resolvedDir, filepath.Base(abs))
	}
	return abs
}

func mergeAndResolveUnits(rootUnit *parsedUnit, importedUnits []*parsedUnit) (*ir.Schema, error) {
	rootPkg := rootUnit.p.schema.Package
	allUnits := make([]*parsedUnit, 0, len(importedUnits)+1)
	allUnits = append(allUnits, importedUnits...)
	allUnits = append(allUnits, rootUnit)

	allImportedSymbols := make(map[string]string)

	for _, u := range allUnits {
		uPkg := u.p.schema.Package
		uGoPkg := u.p.schema.GoPackage
		isRoot := u == rootUnit
		samePkgAsRoot := isRoot || uPkg == rootPkg
		u.ownSymbols = make(map[string]string)

		for _, en := range u.p.schema.Enums {
			scope := u.p.enumScopes[en]
			localDot := strings.Join(scope, ".")
			localIR := strings.Join(scope, "_")
			finalIR := localIR
			if !samePkgAsRoot {
				finalIR = uPkg + "." + localIR
			}
			en.Name = finalIR
			if !isRoot {
				en.Imported = true
				en.Package = uPkg
				en.GoPackage = uGoPkg
			}
			registerUnitSymbol(u.ownSymbols, uPkg, localDot, localIR, finalIR)
		}

		for _, msg := range u.p.schema.Messages {
			scope := u.p.msgScopes[msg]
			localDot := strings.Join(scope, ".")
			localIR := strings.Join(scope, "_")
			finalIR := localIR
			if !samePkgAsRoot {
				finalIR = uPkg + "." + localIR
			}
			msg.Name = finalIR
			if !isRoot {
				msg.Imported = true
				msg.Package = uPkg
				msg.GoPackage = uGoPkg
			}
			registerUnitSymbol(u.ownSymbols, uPkg, localDot, localIR, finalIR)
		}

		if !isRoot {
			for k, v := range u.ownSymbols {
				if _, exists := allImportedSymbols[k]; !exists {
					allImportedSymbols[k] = v
				}
			}
		}

		u.publicExports = make(map[string]string, len(u.ownSymbols))
		for k, v := range u.ownSymbols {
			u.publicExports[k] = v
		}
		for _, ch := range u.children {
			if !ch.public {
				continue
			}
			for k, v := range ch.unit.publicExports {
				if _, exists := u.publicExports[k]; !exists {
					u.publicExports[k] = v
				}
			}
		}

		visible := make(map[string]string)
		for _, ch := range u.children {
			for k, v := range ch.unit.publicExports {
				visible[k] = v
			}
		}
		for k, v := range u.ownSymbols {
			visible[k] = v
		}

		for _, msg := range u.p.schema.Messages {
			scope := u.p.msgScopes[msg]
			for _, f := range msg.Fields {
				if f.MapKeyType != "" {
					rk, err := resolveScopedTypeStrict(u.displayPath, f.MapKeyType, uPkg, rootPkg, scope, visible, allImportedSymbols)
					if err != nil {
						return nil, err
					}
					rv, err := resolveScopedTypeStrict(u.displayPath, f.MapValueType, uPkg, rootPkg, scope, visible, allImportedSymbols)
					if err != nil {
						return nil, err
					}
					f.MapKeyType = rk
					f.MapValueType = rv
				} else {
					rt, err := resolveScopedTypeStrict(u.displayPath, f.Type, uPkg, rootPkg, scope, visible, allImportedSymbols)
					if err != nil {
						return nil, err
					}
					f.Type = rt
				}
			}
		}
		if isRoot {
			for _, svc := range u.p.schema.Services {
				for _, m := range svc.Methods {
					inT, err := resolveScopedTypeStrict(u.displayPath, m.InputType, uPkg, rootPkg, nil, visible, allImportedSymbols)
					if err != nil {
						return nil, err
					}
					outT, err := resolveScopedTypeStrict(u.displayPath, m.OutputType, uPkg, rootPkg, nil, visible, allImportedSymbols)
					if err != nil {
						return nil, err
					}
					m.InputType = inT
					m.OutputType = outT
				}
			}
		}
	}

	out := rootUnit.p.schema
	if len(importedUnits) > 0 {
		mergedEnums := make([]*ir.EnumType, 0, len(out.Enums))
		for _, u := range importedUnits {
			mergedEnums = append(mergedEnums, u.p.schema.Enums...)
		}
		mergedEnums = append(mergedEnums, out.Enums...)
		out.Enums = mergedEnums

		mergedMsgs := make([]*ir.MessageType, 0, len(out.Messages))
		for _, u := range importedUnits {
			mergedMsgs = append(mergedMsgs, u.p.schema.Messages...)
		}
		mergedMsgs = append(mergedMsgs, out.Messages...)
		out.Messages = mergedMsgs
	}
	return out, nil
}

func resolveScopedTypeStrict(unitPath, raw, curPkg, rootPkg string, msgScope []string, visible, allImported map[string]string) (string, error) {
	resolved, matched := resolveScopedTypeMatch(raw, curPkg, rootPkg, msgScope, visible)
	if matched {
		return resolved, nil
	}
	if _, hidden := resolveScopedTypeMatch(raw, curPkg, rootPkg, msgScope, allImported); hidden {
		return "", errors.Newf(
			errors.CodeInvalidArgument,
			"in %s: type %q is not directly imported or re-exported via import public",
			unitPath, raw,
		).WithRemediation("Import the defining .proto file directly or use `import public` in the intermediate file.")
	}
	return resolved, nil
}

func registerUnitSymbol(syms map[string]string, pkg, localDot, localIR, finalIR string) {
	if pkg != "" {
		syms[pkg+"."+localDot] = finalIR
		syms[pkg+"."+localIR] = finalIR
	} else {
		syms[localDot] = finalIR
		syms[localIR] = finalIR
	}
}

func resolveScopedTypeMatch(raw, curPkg, rootPkg string, msgScope []string, visible map[string]string) (string, bool) {
	if raw == "" {
		return "", true
	}
	if !strings.HasPrefix(raw, ".") && isProtoBuiltinScalar(raw) {
		return raw, true
	}
	if strings.HasPrefix(raw, ".") {
		trimmed := strings.TrimPrefix(raw, ".")
		if irName, ok := visible[trimmed]; ok {
			return irName, true
		}
		if wkt, ok := ir.LookupWKT(trimmed); ok {
			return wkt.CanonicalName, true
		}
		if curPkg == rootPkg && curPkg != "" {
			if withoutPkg, ok := strings.CutPrefix(trimmed, curPkg+"."); ok {
				return withoutPkg, false
			}
		}
		return trimmed, false
	}

	var comps []string
	if curPkg != "" {
		comps = append(comps, strings.Split(curPkg, ".")...)
	}
	comps = append(comps, msgScope...)
	for k := len(comps); k >= 0; k-- {
		cand := raw
		if k > 0 {
			cand = strings.Join(comps[:k], ".") + "." + raw
		}
		if irName, ok := visible[cand]; ok {
			return irName, true
		}
		if wkt, ok := ir.LookupWKT(cand); ok {
			return wkt.CanonicalName, true
		}
	}

	if curPkg == rootPkg && curPkg != "" {
		if withoutPkg, ok := strings.CutPrefix(raw, curPkg+"."); ok {
			return withoutPkg, false
		}
	}
	return raw, false
}
