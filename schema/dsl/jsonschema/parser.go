// Package jsonschemadsl parses Argos JSON contracts and Draft 2020-12 JSON Schema
// definitions (including $defs/definitions and local $ref resolution) into schema/ir.Schema.
package jsonschemadsl

import (
	"bytes"
	"encoding/json"
	"sort"
	"strconv"
	"strings"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/schema/ir"
)

// Parse decodes an Argos JSON contract or Draft 2020-12 JSON Schema into *ir.Schema.
func Parse(data []byte) (*ir.Schema, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, errors.New(errors.CodeInvalidArgument, "JSON schema contract must be a JSON object")
	}

	rawObj, err := decodeJSONObject(trimmed)
	if err != nil {
		return nil, errors.Wrap(errors.CodeInvalidArgument, "failed to parse JSON schema contract", err)
	}
	if len(rawObj) == 0 {
		return nil, errors.New(errors.CodeInvalidArgument, "JSON schema contract cannot be an empty object")
	}

	_, hasServicesKey := rawObj["services"]
	_, hasMessagesKey := rawObj["messages"]
	_, hasEnumsKey := rawObj["enums"]
	isArgosContract := hasServicesKey || hasMessagesKey || hasEnumsKey

	_, hasType := rawObj["type"]
	_, hasProps := rawObj["properties"]
	_, hasDefs := rawObj["$defs"]
	_, hasLegacyDefs := rawObj["definitions"]
	_, hasRef := rawObj["$ref"]
	isJSONSchema := hasType || hasProps || hasDefs || hasLegacyDefs || hasRef

	if !isArgosContract && !isJSONSchema {
		return nil, errors.New(errors.CodeInvalidArgument,
			"JSON object is neither an Argos contract (services/messages/enums) nor a Draft 2020-12 JSON Schema (type/properties/$defs)")
	}

	var s ir.Schema
	if isArgosContract {
		if err := parseArgosContract(trimmed, rawObj, &s); err != nil {
			return nil, err
		}
	} else {
		if pkg, ok := rawObj["package"].(string); ok {
			s.Package = pkg
		}
		if gp, ok := rawObj["go_package"].(string); ok {
			s.GoPackage = gp
		}
	}

	if isJSONSchema {
		if err := compileJSONSchemaDraft(rawObj, isArgosContract, &s); err != nil {
			return nil, err
		}
	}

	if len(s.Services) == 0 && len(s.Messages) == 0 && len(s.Enums) == 0 {
		return nil, errors.New(errors.CodeInvalidArgument, "JSON schema contract defines no services, messages, or enums")
	}

	for _, svc := range s.Services {
		if svc.FullName == "" {
			if s.Package != "" {
				svc.FullName = s.Package + "." + svc.Name
			} else {
				svc.FullName = svc.Name
			}
		}
	}
	return &s, nil
}

func decodeJSONObject(data []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if dec.More() {
		return nil, errors.New(errors.CodeInvalidArgument, "unexpected trailing JSON data")
	}
	var extra any
	if err := dec.Decode(&extra); err == nil {
		return nil, errors.New(errors.CodeInvalidArgument, "unexpected trailing JSON value")
	}
	obj, ok := v.(map[string]any)
	if !ok || obj == nil {
		return nil, errors.New(errors.CodeInvalidArgument, "root JSON value must be an object")
	}
	return obj, nil
}

func parseArgosContract(data []byte, rawObj map[string]any, s *ir.Schema) error {
	// Guard against null arrays or null elements before/after unmarshaling.
	for _, key := range []string{"enums", "messages", "services"} {
		v, exists := rawObj[key]
		if !exists {
			continue
		}
		if v == nil {
			return errors.Newf(errors.CodeInvalidArgument, "%q cannot be null", key)
		}
		arr, ok := v.([]any)
		if !ok {
			return errors.Newf(errors.CodeInvalidArgument, "%q must be a JSON array", key)
		}
		for idx, elem := range arr {
			if elem == nil {
				return errors.Newf(errors.CodeInvalidArgument, "%s[%d] cannot be null", key, idx)
			}
			elemMap, ok := elem.(map[string]any)
			if !ok {
				return errors.Newf(errors.CodeInvalidArgument, "%s[%d] must be a JSON object", key, idx)
			}
			switch key {
			case "enums":
				if err := guardNonNullObjectArray(elemMap, "values", false); err != nil {
					return err
				}
			case "messages":
				if err := guardNonNullObjectArray(elemMap, "fields", true); err != nil {
					return err
				}
			case "services":
				if err := guardNonNullObjectArray(elemMap, "methods", true); err != nil {
					return err
				}
			}
		}
	}

	if err := json.Unmarshal(data, s); err != nil {
		return errors.Wrap(errors.CodeInvalidArgument, "failed to parse JSON schema contract", err)
	}

	// Preserve exact 64-bit integer min/max bounds from rawObj if present, and ensure non-nil slices.
	for _, en := range s.Enums {
		if en.Values == nil {
			en.Values = []ir.EnumValue{}
		}
	}
	rawMsgs, _ := rawObj["messages"].([]any)
	for mi, m := range s.Messages {
		if m.Fields == nil {
			m.Fields = []*ir.Field{}
		}
		var rawFields []any
		if mi < len(rawMsgs) {
			if rm, ok := rawMsgs[mi].(map[string]any); ok {
				rawFields, _ = rm["fields"].([]any)
			}
		}
		for fi, f := range m.Fields {
			if f.Validate != nil && len(f.Validate.Enum) > 0 {
				// Validate non-empty enum entries already unmarshaled; check raw array for nulls.
				if fi < len(rawFields) {
					if rf, ok := rawFields[fi].(map[string]any); ok {
						if rv, ok := rf["validate"].(map[string]any); ok {
							if err := guardStringSliceNoNull(rv, "enum"); err != nil {
								return err
							}
							populateExactIntBounds(f.Validate, rv, "min", "max")
						}
					}
				}
			} else if f.Validate != nil && fi < len(rawFields) {
				if rf, ok := rawFields[fi].(map[string]any); ok {
					if rv, ok := rf["validate"].(map[string]any); ok {
						populateExactIntBounds(f.Validate, rv, "min", "max")
					}
				}
			}
		}
	}
	for _, svc := range s.Services {
		if svc.Methods == nil {
			svc.Methods = []*ir.MethodDef{}
		}
	}
	return nil
}

func guardNonNullObjectArray(parent map[string]any, key string, checkSubSlices bool) error {
	v, exists := parent[key]
	if !exists || v == nil {
		return nil
	}
	arr, ok := v.([]any)
	if !ok {
		return errors.Newf(errors.CodeInvalidArgument, "%q must be a JSON array", key)
	}
	for i, elem := range arr {
		if elem == nil {
			return errors.Newf(errors.CodeInvalidArgument, "%s[%d] cannot be null", key, i)
		}
		m, ok := elem.(map[string]any)
		if !ok {
			return errors.Newf(errors.CodeInvalidArgument, "%s[%d] must be a JSON object", key, i)
		}
		if checkSubSlices {
			if ex, hasEx := m["examples"]; hasEx && ex != nil {
				if err := guardStringSliceNoNull(m, "examples"); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func guardStringSliceNoNull(parent map[string]any, key string) error {
	v, exists := parent[key]
	if !exists || v == nil {
		return nil
	}
	arr, ok := v.([]any)
	if !ok {
		return errors.Newf(errors.CodeInvalidArgument, "%q must be an array of strings", key)
	}
	for i, elem := range arr {
		if _, ok := elem.(string); !ok {
			return errors.Newf(errors.CodeInvalidArgument, "%s[%d] must be a non-null string", key, i)
		}
	}
	return nil
}

func populateExactIntBounds(vr *ir.ValidateRule, raw map[string]any, minKey, maxKey string) {
	if num, ok := raw[minKey].(json.Number); ok {
		if i64, err := strconv.ParseInt(num.String(), 10, 64); err == nil {
			vr.MinInt = &i64
		}
	}
	if num, ok := raw[maxKey].(json.Number); ok {
		if i64, err := strconv.ParseInt(num.String(), 10, 64); err == nil {
			vr.MaxInt = &i64
		}
	}
}

type schemaCompiler struct {
	root        map[string]any
	rootMsgName string
	defs        map[string]map[string]any // canonical def name -> raw schema object
	defPointers map[string]string         // "#/definitions/Foo" or "#/$defs/Foo" -> "Foo"
	namedObjs   map[string]bool           // def names that define object messages
	namedEnums  map[string]bool           // def names that define string enums
	builtMsgs   map[string]*ir.MessageType
	builtEnums  map[string]*ir.EnumType
	schema      *ir.Schema
}

func compileJSONSchemaDraft(root map[string]any, isArgosContract bool, out *ir.Schema) error {
	c := &schemaCompiler{
		root:        root,
		defs:        make(map[string]map[string]any),
		defPointers: make(map[string]string),
		namedObjs:   make(map[string]bool),
		namedEnums:  make(map[string]bool),
		builtMsgs:   make(map[string]*ir.MessageType),
		builtEnums:  make(map[string]*ir.EnumType),
		schema:      out,
	}

	// Collect definitions from both Draft-07 "definitions" and Draft 2020-12 "$defs".
	for _, section := range []string{"definitions", "$defs"} {
		rawDefs, exists := root[section]
		if !exists {
			continue
		}
		if rawDefs == nil {
			return errors.Newf(errors.CodeInvalidArgument, "%q cannot be null", section)
		}
		defsMap, ok := rawDefs.(map[string]any)
		if !ok {
			return errors.Newf(errors.CodeInvalidArgument, "%q must be a JSON object", section)
		}
		keys := sortedMapKeys(defsMap)
		for _, k := range keys {
			if strings.TrimSpace(k) == "" {
				return errors.Newf(errors.CodeInvalidArgument, "empty definition name in %q", section)
			}
			val := defsMap[k]
			if val == nil {
				return errors.Newf(errors.CodeInvalidArgument, "%s.%s cannot be null", section, k)
			}
			defObj, ok := val.(map[string]any)
			if !ok {
				return errors.Newf(errors.CodeInvalidArgument, "%s.%s must be a JSON object", section, k)
			}
			c.defs[k] = defObj
			c.defPointers["#/"+section+"/"+escapeJSONPointer(k)] = k
			c.defPointers["#/"+section+"/"+k] = k
		}
	}

	// Pre-classify direct named objects and string enums (non-$ref definitions).
	for _, name := range sortedSchemaMapKeys(c.defs) {
		defObj := c.defs[name]
		if err := validateSchemaTypeKeyword(defObj); err != nil {
			return err
		}
		if _, hasRef := defObj["$ref"]; hasRef {
			continue
		}
		if isStringEnumSchema(defObj) {
			c.namedEnums[name] = true
		} else if isNamedObjectMessageSchema(defObj) {
			c.namedObjs[name] = true
		}
	}

	// Determine whether root itself defines a schema (when not just an Argos contract wrapper).
	_, rootHasType := root["type"]
	_, rootHasProps := root["properties"]
	_, rootHasRef := root["$ref"]
	hasRootSchema := !isArgosContract && (rootHasType || rootHasProps || rootHasRef)
	if hasRootSchema {
		if err := validateSchemaTypeKeyword(root); err != nil {
			return err
		}
		title, _ := root["title"].(string)
		title = strings.TrimSpace(title)
		if title == "" {
			title = "Root"
		}
		if !rootHasRef && isNamedObjectMessageSchema(root) {
			c.rootMsgName = title
		}
	}

	// Compile all $defs / definitions deterministically.
	for _, name := range sortedSchemaMapKeys(c.defs) {
		defObj := c.defs[name]
		if c.namedEnums[name] {
			if _, err := c.buildEnum(name, defObj); err != nil {
				return err
			}
			continue
		}
		if c.namedObjs[name] {
			if _, err := c.buildObjectMessage(name, defObj); err != nil {
				return err
			}
			continue
		}
		// Validate any alias / array / scalar definition (catches cyclic or broken $refs even if unreferenced).
		visited := map[string]bool{name: true}
		if _, _, err := c.resolveSchemaTarget(defObj, visited); err != nil {
			return err
		}
	}

	// Compile root schema if present.
	if hasRootSchema {
		if rootHasRef {
			visited := map[string]bool{"#": true}
			targetObj, targetName, err := c.resolveSchemaTarget(root, visited)
			if err != nil {
				return err
			}
			if targetName == "" && isNamedObjectMessageSchema(targetObj) {
				title, _ := root["title"].(string)
				if strings.TrimSpace(title) == "" {
					title = "Root"
				}
				if _, err := c.buildObjectMessage(title, targetObj); err != nil {
					return err
				}
			}
		} else if isStringEnumSchema(root) {
			title, _ := root["title"].(string)
			if strings.TrimSpace(title) == "" {
				title = "Root"
			}
			if _, err := c.buildEnum(title, root); err != nil {
				return err
			}
		} else if isNamedObjectMessageSchema(root) {
			if _, err := c.buildObjectMessage(c.rootMsgName, root); err != nil {
				return err
			}
		} else if t, _ := root["type"].(string); t != "" {
			// A top-level primitive/array JSON Schema with no $defs produces a single-field wrapper message if titled,
			// or if $defs already populated messages/enums, validate its structure.
			title, _ := root["title"].(string)
			title = strings.TrimSpace(title)
			if title == "" {
				title = "Root"
			}
			f, err := c.compileField(title, "value", 1, root, false, map[string]bool{"#": true})
			if err != nil {
				return err
			}
			c.schema.Messages = append(c.schema.Messages, &ir.MessageType{
				Name:   title,
				Fields: []*ir.Field{f},
			})
		}
	}

	return nil
}

func validateSchemaTypeKeyword(obj map[string]any) error {
	rawType, exists := obj["type"]
	if !exists {
		return nil
	}
	t, ok := rawType.(string)
	if !ok {
		return errors.New(errors.CodeInvalidArgument, "JSON Schema \"type\" must be a string")
	}
	switch t {
	case "object", "string", "integer", "number", "boolean", "array", "null":
		return nil
	default:
		return errors.Newf(errors.CodeInvalidArgument, "unsupported JSON Schema type %q", t)
	}
}

func isStringEnumSchema(obj map[string]any) bool {
	rawEnum, hasEnum := obj["enum"]
	if !hasEnum {
		return false
	}
	t, hasType := obj["type"].(string)
	if hasType && t != "string" {
		return false
	}
	arr, ok := rawEnum.([]any)
	if !ok || len(arr) == 0 {
		return false
	}
	for _, elem := range arr {
		if _, ok := elem.(string); !ok {
			return false
		}
	}
	return true
}

func isNamedObjectMessageSchema(obj map[string]any) bool {
	if _, hasProps := obj["properties"]; hasProps {
		return true
	}
	t, _ := obj["type"].(string)
	if t != "object" {
		return false
	}
	// An object with additionalProperties schema and no properties is a map<string, V>, not a message struct.
	if addl, hasAddl := obj["additionalProperties"]; hasAddl {
		if _, isMapSchema := addl.(map[string]any); isMapSchema {
			return false
		}
	}
	return true
}

// resolveSchemaTarget follows local $ref chains while detecting alias cycles.
// If the chain reaches a named object or enum definition, it returns (defObj, defName, nil).
func (c *schemaCompiler) resolveSchemaTarget(obj map[string]any, chain map[string]bool) (map[string]any, string, error) {
	if err := validateSchemaTypeKeyword(obj); err != nil {
		return nil, "", err
	}
	rawRef, hasRef := obj["$ref"]
	if !hasRef {
		// Also validate array items / map additionalProperties for cycles if this is an alias definition.
		if t, _ := obj["type"].(string); t == "array" {
			if itemsRaw, hasItems := obj["items"]; hasItems {
				if itemsRaw == nil {
					return nil, "", errors.New(errors.CodeInvalidArgument, "JSON Schema array \"items\" cannot be null")
				}
				itemsObj, ok := itemsRaw.(map[string]any)
				if !ok {
					return nil, "", errors.New(errors.CodeInvalidArgument, "JSON Schema array \"items\" must be an object")
				}
				if _, _, err := c.resolveSchemaTarget(itemsObj, chain); err != nil {
					return nil, "", err
				}
			}
		} else if addlRaw, hasAddl := obj["additionalProperties"]; hasAddl && addlRaw != nil {
			if addlObj, ok := addlRaw.(map[string]any); ok {
				if _, _, err := c.resolveSchemaTarget(addlObj, chain); err != nil {
					return nil, "", err
				}
			} else if _, isBool := addlRaw.(bool); !isBool {
				return nil, "", errors.New(errors.CodeInvalidArgument, "JSON Schema \"additionalProperties\" must be a boolean or object")
			}
		}
		return obj, "", nil
	}

	ref, ok := rawRef.(string)
	if !ok || strings.TrimSpace(ref) == "" {
		return nil, "", errors.New(errors.CodeInvalidArgument, "JSON Schema \"$ref\" must be a non-empty string")
	}

	if ref == "#" {
		if c.rootMsgName != "" {
			return c.root, c.rootMsgName, nil
		}
		if chain["#"] {
			return nil, "", errors.Newf(errors.CodeInvalidArgument, "cyclic $ref detected: %q", ref)
		}
		nextChain := cloneBoolMap(chain)
		nextChain["#"] = true
		return c.resolveSchemaTarget(c.root, nextChain)
	}

	defName, ok := c.lookupLocalRef(ref)
	if !ok {
		return nil, "", errors.Newf(errors.CodeInvalidArgument, "unresolved or unsupported $ref %q", ref)
	}
	defObj := c.defs[defName]
	if c.namedObjs[defName] || c.namedEnums[defName] {
		return defObj, defName, nil
	}
	if chain[defName] {
		return nil, "", errors.Newf(errors.CodeInvalidArgument, "cyclic $ref detected: %q", ref)
	}
	nextChain := cloneBoolMap(chain)
	nextChain[defName] = true
	return c.resolveSchemaTarget(defObj, nextChain)
}

func (c *schemaCompiler) lookupLocalRef(ref string) (string, bool) {
	if name, ok := c.defPointers[ref]; ok {
		return name, true
	}
	for _, prefix := range []string{"#/$defs/", "#/definitions/"} {
		if rest, ok := strings.CutPrefix(ref, prefix); ok && rest != "" && !strings.Contains(rest, "/") {
			unescaped := unescapeJSONPointer(rest)
			if _, exists := c.defs[unescaped]; exists {
				return unescaped, true
			}
		}
	}
	return "", false
}

func (c *schemaCompiler) buildEnum(name string, obj map[string]any) (*ir.EnumType, error) {
	if existing, ok := c.builtEnums[name]; ok {
		return existing, nil
	}
	if err := guardStringSliceNoNull(obj, "enum"); err != nil {
		return nil, err
	}
	rawArr, _ := obj["enum"].([]any)
	vals := make([]ir.EnumValue, 0, len(rawArr))
	for idx, v := range rawArr {
		s, _ := v.(string)
		vals = append(vals, ir.EnumValue{Name: s, Number: int32(idx)})
	}
	desc, _ := obj["description"].(string)
	en := &ir.EnumType{
		Name:        name,
		Description: desc,
		Values:      vals,
	}
	c.builtEnums[name] = en
	c.schema.Enums = append(c.schema.Enums, en)
	return en, nil
}

func (c *schemaCompiler) buildObjectMessage(name string, obj map[string]any) (*ir.MessageType, error) {
	if existing, ok := c.builtMsgs[name]; ok {
		return existing, nil
	}
	if err := validateSchemaTypeKeyword(obj); err != nil {
		return nil, err
	}
	desc, _ := obj["description"].(string)
	msg := &ir.MessageType{
		Name:        name,
		Description: desc,
		Fields:      []*ir.Field{},
	}
	// Memoize before compiling fields so recursive object properties ($ref -> self/mutual) terminate cleanly.
	c.builtMsgs[name] = msg

	reqSet := make(map[string]bool)
	if rawReq, hasReq := obj["required"]; hasReq {
		if rawReq == nil {
			return nil, errors.Newf(errors.CodeInvalidArgument, "%s.required cannot be null", name)
		}
		if err := guardStringSliceNoNull(obj, "required"); err != nil {
			return nil, err
		}
		for _, r := range rawReq.([]any) {
			reqSet[r.(string)] = true
		}
	}

	if rawProps, hasProps := obj["properties"]; hasProps {
		if rawProps == nil {
			return nil, errors.Newf(errors.CodeInvalidArgument, "%s.properties cannot be null", name)
		}
		propsMap, ok := rawProps.(map[string]any)
		if !ok {
			return nil, errors.Newf(errors.CodeInvalidArgument, "%s.properties must be a JSON object", name)
		}
		propNames := sortedMapKeys(propsMap)
		for idx, propName := range propNames {
			rawProp := propsMap[propName]
			if rawProp == nil {
				return nil, errors.Newf(errors.CodeInvalidArgument, "%s.properties.%s cannot be null", name, propName)
			}
			propObj, ok := rawProp.(map[string]any)
			if !ok {
				return nil, errors.Newf(errors.CodeInvalidArgument, "%s.properties.%s must be a JSON object", name, propName)
			}
			f, err := c.compileField(name, propName, idx+1, propObj, reqSet[propName], make(map[string]bool))
			if err != nil {
				return nil, err
			}
			msg.Fields = append(msg.Fields, f)
		}
	}

	c.schema.Messages = append(c.schema.Messages, msg)
	return msg, nil
}

func (c *schemaCompiler) compileField(parentName, propName string, num int, propObj map[string]any, required bool, chain map[string]bool) (*ir.Field, error) {
	resolvedObj, refName, err := c.resolveSchemaTarget(propObj, chain)
	if err != nil {
		return nil, err
	}

	f := &ir.Field{
		Name:     propName,
		JSONName: propName,
		Number:   num,
	}
	if desc, ok := firstString(propObj, resolvedObj, "description"); ok {
		f.Description = desc
	}
	if ex, ok := extractExample(propObj, resolvedObj); ok {
		f.Example = ex
	}
	if wo, ok := boolFromMaps(propObj, resolvedObj, "writeOnly"); ok && wo {
		f.Sensitive = true
	}

	vr, err := extractJSONSchemaValidateRule(propObj, resolvedObj, required, refName != "" && c.namedEnums[refName])
	if err != nil {
		return nil, err
	}
	f.Validate = vr

	if refName != "" {
		f.Type = refName
		return f, nil
	}

	typ, _ := resolvedObj["type"].(string)
	switch typ {
	case "string":
		if enc, _ := resolvedObj["contentEncoding"].(string); enc == "base64" {
			f.Type = "bytes"
		} else {
			f.Type = "string"
		}
	case "integer":
		f.Type = "int64"
	case "number":
		f.Type = "double"
	case "boolean":
		f.Type = "bool"
	case "array":
		f.Repeated = true
		itemsRaw, hasItems := resolvedObj["items"]
		if !hasItems {
			f.Type = "string"
			return f, nil
		}
		if itemsRaw == nil {
			return nil, errors.Newf(errors.CodeInvalidArgument, "%s.%s.items cannot be null", parentName, propName)
		}
		itemsObj, ok := itemsRaw.(map[string]any)
		if !ok {
			return nil, errors.Newf(errors.CodeInvalidArgument, "%s.%s.items must be a JSON object", parentName, propName)
		}
		elemType, err := c.resolveElementOrValueType(parentName+"_"+propName, itemsObj, chain)
		if err != nil {
			return nil, err
		}
		f.Type = elemType
	case "object", "":
		if _, hasProps := resolvedObj["properties"]; hasProps {
			inlineName := parentName + "_" + propName
			if _, err := c.buildObjectMessage(inlineName, resolvedObj); err != nil {
				return nil, err
			}
			f.Type = inlineName
			return f, nil
		}
		if addlRaw, hasAddl := resolvedObj["additionalProperties"]; hasAddl && addlRaw != nil {
			if addlObj, ok := addlRaw.(map[string]any); ok {
				valType, err := c.resolveElementOrValueType(parentName+"_"+propName+"_value", addlObj, chain)
				if err != nil {
					return nil, err
				}
				f.Type = "map"
				f.MapKeyType = "string"
				f.MapValueType = valType
				return f, nil
			}
		}
		if typ == "object" {
			inlineName := parentName + "_" + propName
			if _, err := c.buildObjectMessage(inlineName, resolvedObj); err != nil {
				return nil, err
			}
			f.Type = inlineName
			return f, nil
		}
		if _, hasEnum := resolvedObj["enum"]; hasEnum {
			f.Type = "string"
			return f, nil
		}
		return nil, errors.Newf(errors.CodeInvalidArgument, "property %s.%s is missing a valid JSON Schema \"type\" or \"$ref\"", parentName, propName)
	default:
		return nil, errors.Newf(errors.CodeInvalidArgument, "unsupported JSON Schema property type %q on %s.%s", typ, parentName, propName)
	}
	return f, nil
}

func (c *schemaCompiler) resolveElementOrValueType(synthName string, obj map[string]any, chain map[string]bool) (string, error) {
	resolvedObj, refName, err := c.resolveSchemaTarget(obj, chain)
	if err != nil {
		return "", err
	}
	if refName != "" {
		return refName, nil
	}
	typ, _ := resolvedObj["type"].(string)
	switch typ {
	case "string":
		if enc, _ := resolvedObj["contentEncoding"].(string); enc == "base64" {
			return "bytes", nil
		}
		return "string", nil
	case "integer":
		return "int64", nil
	case "number":
		return "double", nil
	case "boolean":
		return "bool", nil
	case "object", "":
		if isNamedObjectMessageSchema(resolvedObj) {
			if _, err := c.buildObjectMessage(synthName, resolvedObj); err != nil {
				return "", err
			}
			return synthName, nil
		}
	}
	return "", errors.Newf(errors.CodeInvalidArgument, "unsupported element/value schema type %q at %s", typ, synthName)
}

func extractJSONSchemaValidateRule(primary, fallback map[string]any, required bool, targetIsNamedEnum bool) (*ir.ValidateRule, error) {
	var vr ir.ValidateRule
	hasAny := required
	vr.Required = required

	if n, ok, err := intFromMaps(primary, fallback, "minLength"); err != nil {
		return nil, err
	} else if ok {
		vr.MinLen = &n
		hasAny = true
	}
	if n, ok, err := intFromMaps(primary, fallback, "maxLength"); err != nil {
		return nil, err
	} else if ok {
		vr.MaxLen = &n
		hasAny = true
	}
	if pat, ok := firstString(primary, fallback, "pattern"); ok {
		vr.Pattern = pat
		hasAny = true
	}
	if f64, i64, ok, err := numFromMaps(primary, fallback, "minimum"); err != nil {
		return nil, err
	} else if ok {
		vr.Min = &f64
		vr.MinInt = i64
		hasAny = true
	}
	if f64, i64, ok, err := numFromMaps(primary, fallback, "maximum"); err != nil {
		return nil, err
	} else if ok {
		vr.Max = &f64
		vr.MaxInt = i64
		hasAny = true
	}
	if !targetIsNamedEnum {
		for _, m := range []map[string]any{primary, fallback} {
			if rawEnum, exists := m["enum"]; exists {
				if rawEnum == nil {
					return nil, errors.New(errors.CodeInvalidArgument, "\"enum\" constraint cannot be null")
				}
				if err := guardStringSliceNoNull(m, "enum"); err != nil {
					return nil, err
				}
				arr := rawEnum.([]any)
				vals := make([]string, 0, len(arr))
				for _, elem := range arr {
					vals = append(vals, elem.(string))
				}
				if len(vals) > 0 {
					vr.Enum = vals
					hasAny = true
				}
				break
			}
		}
	}

	if !hasAny {
		return nil, nil
	}
	return &vr, nil
}

func firstString(primary, fallback map[string]any, key string) (string, bool) {
	if s, ok := primary[key].(string); ok && s != "" {
		return s, true
	}
	if s, ok := fallback[key].(string); ok && s != "" {
		return s, true
	}
	return "", false
}

func boolFromMaps(primary, fallback map[string]any, key string) (bool, bool) {
	if b, ok := primary[key].(bool); ok {
		return b, true
	}
	if b, ok := fallback[key].(bool); ok {
		return b, true
	}
	return false, false
}

func extractExample(primary, fallback map[string]any) (string, bool) {
	for _, m := range []map[string]any{primary, fallback} {
		if s, ok := m["example"].(string); ok && s != "" {
			return s, true
		}
		if arr, ok := m["examples"].([]any); ok && len(arr) > 0 {
			if s, ok := arr[0].(string); ok && s != "" {
				return s, true
			}
		}
	}
	return "", false
}

func intFromMaps(primary, fallback map[string]any, key string) (int, bool, error) {
	for _, m := range []map[string]any{primary, fallback} {
		v, exists := m[key]
		if !exists {
			continue
		}
		num, ok := v.(json.Number)
		if !ok {
			return 0, false, errors.Newf(errors.CodeInvalidArgument, "%q must be an integer", key)
		}
		n, err := strconv.Atoi(num.String())
		if err != nil {
			return 0, false, errors.Wrap(errors.CodeInvalidArgument, key+" must be an integer", err)
		}
		return n, true, nil
	}
	return 0, false, nil
}

func numFromMaps(primary, fallback map[string]any, key string) (float64, *int64, bool, error) {
	for _, m := range []map[string]any{primary, fallback} {
		v, exists := m[key]
		if !exists {
			continue
		}
		num, ok := v.(json.Number)
		if !ok {
			return 0, nil, false, errors.Newf(errors.CodeInvalidArgument, "%q must be a number", key)
		}
		var i64Ptr *int64
		if i64, err := strconv.ParseInt(num.String(), 10, 64); err == nil {
			i64Ptr = &i64
		}
		f64, err := num.Float64()
		if err != nil {
			return 0, nil, false, errors.Wrap(errors.CodeInvalidArgument, key+" must be a valid number", err)
		}
		return f64, i64Ptr, true, nil
	}
	return 0, nil, false, nil
}

func sortedMapKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func sortedSchemaMapKeys(m map[string]map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func cloneBoolMap(in map[string]bool) map[string]bool {
	out := make(map[string]bool, len(in)+1)
	for k, v := range in {
		out[k] = v
	}
	return out
}

func escapeJSONPointer(s string) string {
	s = strings.ReplaceAll(s, "~", "~0")
	return strings.ReplaceAll(s, "/", "~1")
}

func unescapeJSONPointer(s string) string {
	s = strings.ReplaceAll(s, "~1", "/")
	return strings.ReplaceAll(s, "~0", "~")
}
