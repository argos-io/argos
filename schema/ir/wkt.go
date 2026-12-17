// Package ir defines Argos's intermediate schema representation and built-in
// google.protobuf.* Well-Known Type (WKT) descriptors.
package ir

import "strings"

// WKTInfo describes a built-in google.protobuf.* Well-Known Type across IR,
// validation, JSON Schema / MCP Tool projection, and Go code generation.
type WKTInfo struct {
	// CanonicalName is the normalized dot-qualified protobuf name (e.g. "google.protobuf.Timestamp").
	CanonicalName string
	// IsMessage is true when the WKT is a protobuf message (valid as an RPC InputType/OutputType).
	IsMessage bool
	// IsEmpty is true only for google.protobuf.Empty.
	IsEmpty bool

	// StdlibGoType is the zero-dependency Go type emitted when ExternalTypes == false.
	StdlibGoType string
	// StdlibScalarKind maps scalar-like WKTs (Timestamp, Duration, FieldMask, Wrappers)
	// to their underlying IR scalar kind in ExternalTypes == false mode, or "" for composite WKTs.
	StdlibScalarKind string
	// StdlibLenRequired is true when Required validation in ExternalTypes == false checks len(x) == 0.
	StdlibLenRequired bool
	// StdlibNilRequired is true when Required validation in ExternalTypes == false checks x == nil.
	StdlibNilRequired bool

	// ExtPkgAlias is the Go package identifier for google.golang.org/protobuf/types/known/*
	// when ExternalTypes == true.
	ExtPkgAlias string
	// ExtImportPath is the Go import path used when ExternalTypes == true.
	ExtImportPath string
	// ExtTypeName is the unpointered Go type in ExternalTypes == true mode (e.g. "timestamppb.Timestamp").
	ExtTypeName string
}

// IsVirtualWKTImport reports whether importPath is a built-in google/protobuf/*.proto
// file recognized virtually without requiring physical .proto files on disk.
func IsVirtualWKTImport(importPath string) bool {
	switch importPath {
	case "google/protobuf/empty.proto",
		"google/protobuf/timestamp.proto",
		"google/protobuf/duration.proto",
		"google/protobuf/struct.proto",
		"google/protobuf/wrappers.proto",
		"google/protobuf/any.proto",
		"google/protobuf/field_mask.proto",
		"google/protobuf/descriptor.proto":
		return true
	default:
		return false
	}
}

// LookupWKT resolves a protobuf type name (with or without a leading '.') to its
// built-in google.protobuf.* Well-Known Type descriptor.
func LookupWKT(typeName string) (WKTInfo, bool) {
	trimmed := strings.TrimPrefix(typeName, ".")
	switch trimmed {
	case "google.protobuf.Empty":
		return WKTInfo{
			CanonicalName:     "google.protobuf.Empty",
			IsMessage:         true,
			IsEmpty:           true,
			StdlibGoType:      "*Empty",
			StdlibNilRequired: true,
			ExtPkgAlias:       "emptypb",
			ExtImportPath:     "google.golang.org/protobuf/types/known/emptypb",
			ExtTypeName:       "emptypb.Empty",
		}, true
	case "google.protobuf.Timestamp":
		return WKTInfo{
			CanonicalName:    "google.protobuf.Timestamp",
			IsMessage:        true,
			StdlibGoType:     "string",
			StdlibScalarKind: "string",
			ExtPkgAlias:      "timestamppb",
			ExtImportPath:    "google.golang.org/protobuf/types/known/timestamppb",
			ExtTypeName:      "timestamppb.Timestamp",
		}, true
	case "google.protobuf.Duration":
		return WKTInfo{
			CanonicalName:    "google.protobuf.Duration",
			IsMessage:        true,
			StdlibGoType:     "string",
			StdlibScalarKind: "string",
			ExtPkgAlias:      "durationpb",
			ExtImportPath:    "google.golang.org/protobuf/types/known/durationpb",
			ExtTypeName:      "durationpb.Duration",
		}, true
	case "google.protobuf.FieldMask":
		return WKTInfo{
			CanonicalName:    "google.protobuf.FieldMask",
			IsMessage:        true,
			StdlibGoType:     "string",
			StdlibScalarKind: "string",
			ExtPkgAlias:      "fieldmaskpb",
			ExtImportPath:    "google.golang.org/protobuf/types/known/fieldmaskpb",
			ExtTypeName:      "fieldmaskpb.FieldMask",
		}, true
	case "google.protobuf.Struct":
		return WKTInfo{
			CanonicalName:     "google.protobuf.Struct",
			IsMessage:         true,
			StdlibGoType:      "map[string]any",
			StdlibLenRequired: true,
			ExtPkgAlias:       "structpb",
			ExtImportPath:     "google.golang.org/protobuf/types/known/structpb",
			ExtTypeName:       "structpb.Struct",
		}, true
	case "google.protobuf.Value":
		return WKTInfo{
			CanonicalName:     "google.protobuf.Value",
			IsMessage:         true,
			StdlibGoType:      "any",
			StdlibNilRequired: true,
			ExtPkgAlias:       "structpb",
			ExtImportPath:     "google.golang.org/protobuf/types/known/structpb",
			ExtTypeName:       "structpb.Value",
		}, true
	case "google.protobuf.ListValue":
		return WKTInfo{
			CanonicalName:     "google.protobuf.ListValue",
			IsMessage:         true,
			StdlibGoType:      "[]any",
			StdlibLenRequired: true,
			ExtPkgAlias:       "structpb",
			ExtImportPath:     "google.golang.org/protobuf/types/known/structpb",
			ExtTypeName:       "structpb.ListValue",
		}, true
	case "google.protobuf.NullValue":
		return WKTInfo{
			CanonicalName:     "google.protobuf.NullValue",
			IsMessage:         false,
			StdlibGoType:      "any",
			StdlibNilRequired: true,
			ExtPkgAlias:       "structpb",
			ExtImportPath:     "google.golang.org/protobuf/types/known/structpb",
			ExtTypeName:       "structpb.NullValue",
		}, true
	case "google.protobuf.Any":
		return WKTInfo{
			CanonicalName:     "google.protobuf.Any",
			IsMessage:         true,
			StdlibGoType:      "map[string]any",
			StdlibLenRequired: true,
			ExtPkgAlias:       "anypb",
			ExtImportPath:     "google.golang.org/protobuf/types/known/anypb",
			ExtTypeName:       "anypb.Any",
		}, true
	case "google.protobuf.StringValue":
		return WKTInfo{
			CanonicalName:    "google.protobuf.StringValue",
			IsMessage:        true,
			StdlibGoType:     "string",
			StdlibScalarKind: "string",
			ExtPkgAlias:      "wrapperspb",
			ExtImportPath:    "google.golang.org/protobuf/types/known/wrapperspb",
			ExtTypeName:      "wrapperspb.StringValue",
		}, true
	case "google.protobuf.BoolValue":
		return WKTInfo{
			CanonicalName:    "google.protobuf.BoolValue",
			IsMessage:        true,
			StdlibGoType:     "bool",
			StdlibScalarKind: "bool",
			ExtPkgAlias:      "wrapperspb",
			ExtImportPath:    "google.golang.org/protobuf/types/known/wrapperspb",
			ExtTypeName:      "wrapperspb.BoolValue",
		}, true
	case "google.protobuf.Int32Value":
		return WKTInfo{
			CanonicalName:    "google.protobuf.Int32Value",
			IsMessage:        true,
			StdlibGoType:     "int32",
			StdlibScalarKind: "int32",
			ExtPkgAlias:      "wrapperspb",
			ExtImportPath:    "google.golang.org/protobuf/types/known/wrapperspb",
			ExtTypeName:      "wrapperspb.Int32Value",
		}, true
	case "google.protobuf.Int64Value":
		return WKTInfo{
			CanonicalName:    "google.protobuf.Int64Value",
			IsMessage:        true,
			StdlibGoType:     "int64",
			StdlibScalarKind: "int64",
			ExtPkgAlias:      "wrapperspb",
			ExtImportPath:    "google.golang.org/protobuf/types/known/wrapperspb",
			ExtTypeName:      "wrapperspb.Int64Value",
		}, true
	case "google.protobuf.UInt32Value":
		return WKTInfo{
			CanonicalName:    "google.protobuf.UInt32Value",
			IsMessage:        true,
			StdlibGoType:     "uint32",
			StdlibScalarKind: "uint32",
			ExtPkgAlias:      "wrapperspb",
			ExtImportPath:    "google.golang.org/protobuf/types/known/wrapperspb",
			ExtTypeName:      "wrapperspb.UInt32Value",
		}, true
	case "google.protobuf.UInt64Value":
		return WKTInfo{
			CanonicalName:    "google.protobuf.UInt64Value",
			IsMessage:        true,
			StdlibGoType:     "uint64",
			StdlibScalarKind: "uint64",
			ExtPkgAlias:      "wrapperspb",
			ExtImportPath:    "google.golang.org/protobuf/types/known/wrapperspb",
			ExtTypeName:      "wrapperspb.UInt64Value",
		}, true
	case "google.protobuf.FloatValue":
		return WKTInfo{
			CanonicalName:    "google.protobuf.FloatValue",
			IsMessage:        true,
			StdlibGoType:     "float32",
			StdlibScalarKind: "float",
			ExtPkgAlias:      "wrapperspb",
			ExtImportPath:    "google.golang.org/protobuf/types/known/wrapperspb",
			ExtTypeName:      "wrapperspb.FloatValue",
		}, true
	case "google.protobuf.DoubleValue":
		return WKTInfo{
			CanonicalName:    "google.protobuf.DoubleValue",
			IsMessage:        true,
			StdlibGoType:     "float64",
			StdlibScalarKind: "double",
			ExtPkgAlias:      "wrapperspb",
			ExtImportPath:    "google.golang.org/protobuf/types/known/wrapperspb",
			ExtTypeName:      "wrapperspb.DoubleValue",
		}, true
	case "google.protobuf.BytesValue":
		return WKTInfo{
			CanonicalName:    "google.protobuf.BytesValue",
			IsMessage:        true,
			StdlibGoType:     "[]byte",
			StdlibScalarKind: "bytes",
			ExtPkgAlias:      "wrapperspb",
			ExtImportPath:    "google.golang.org/protobuf/types/known/wrapperspb",
			ExtTypeName:      "wrapperspb.BytesValue",
		}, true
	default:
		return WKTInfo{}, false
	}
}

// IsWKT reports whether typeName is any built-in google.protobuf.* Well-Known Type.
func IsWKT(typeName string) bool {
	_, ok := LookupWKT(typeName)
	return ok
}

// IsMessageWKT reports whether typeName is a built-in google.protobuf.* message
// Well-Known Type (valid as an RPC InputType or OutputType).
func IsMessageWKT(typeName string) bool {
	info, ok := LookupWKT(typeName)
	return ok && info.IsMessage
}

// WKTJSONSchemaMap returns a fresh Draft 2020-12 JSON Schema map for a built-in
// google.protobuf.* Well-Known Type so callers may safely add field annotations.
func WKTJSONSchemaMap(typeName string) (map[string]any, bool) {
	trimmed := strings.TrimPrefix(typeName, ".")
	switch trimmed {
	case "google.protobuf.Empty":
		return map[string]any{
			"type":       "object",
			"properties": map[string]any{},
		}, true
	case "google.protobuf.Timestamp":
		return map[string]any{
			"type":   "string",
			"format": "date-time",
		}, true
	case "google.protobuf.Duration", "google.protobuf.FieldMask", "google.protobuf.StringValue":
		return map[string]any{"type": "string"}, true
	case "google.protobuf.Struct", "google.protobuf.Any":
		return map[string]any{"type": "object"}, true
	case "google.protobuf.Value":
		return map[string]any{}, true
	case "google.protobuf.ListValue":
		return map[string]any{"type": "array"}, true
	case "google.protobuf.NullValue":
		return map[string]any{"type": "null"}, true
	case "google.protobuf.BoolValue":
		return map[string]any{"type": "boolean"}, true
	case "google.protobuf.Int32Value",
		"google.protobuf.Int64Value",
		"google.protobuf.UInt32Value",
		"google.protobuf.UInt64Value":
		return map[string]any{"type": "integer"}, true
	case "google.protobuf.FloatValue", "google.protobuf.DoubleValue":
		return map[string]any{"type": "number"}, true
	case "google.protobuf.BytesValue":
		return map[string]any{
			"type":            "string",
			"contentEncoding": "base64",
		}, true
	default:
		return nil, false
	}
}
