// Package errors defines Argos canonical errors aligned 1:1 with gRPC and
// Connect status codes while remaining 100% dependency-free.
package errors

import (
	"context"
	stderrors "errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

// Code represents one of the canonical status codes aligned with gRPC/Connect.
type Code uint8

const (
	CodeOK Code = iota
	CodeCanceled
	CodeUnknown
	CodeInvalidArgument
	CodeDeadlineExceeded
	CodeNotFound
	CodeAlreadyExists
	CodePermissionDenied
	CodeResourceExhausted
	CodeFailedPrecondition
	CodeAborted
	CodeOutOfRange
	CodeUnimplemented
	CodeInternal
	CodeUnavailable
	CodeDataLoss
	CodeUnauthenticated
)

var codeNames = [...]string{
	CodeOK:                 "ok",
	CodeCanceled:           "canceled",
	CodeUnknown:            "unknown",
	CodeInvalidArgument:    "invalid_argument",
	CodeDeadlineExceeded:   "deadline_exceeded",
	CodeNotFound:           "not_found",
	CodeAlreadyExists:      "already_exists",
	CodePermissionDenied:   "permission_denied",
	CodeResourceExhausted:  "resource_exhausted",
	CodeFailedPrecondition: "failed_precondition",
	CodeAborted:            "aborted",
	CodeOutOfRange:         "out_of_range",
	CodeUnimplemented:      "unimplemented",
	CodeInternal:           "internal",
	CodeUnavailable:        "unavailable",
	CodeDataLoss:           "data_loss",
	CodeUnauthenticated:    "unauthenticated",
}

// String returns the lowercase canonical code name.
func (c Code) String() string {
	if int(c) < len(codeNames) {
		return codeNames[c]
	}
	return "unknown"
}

// ParseCode parses a canonical code name (case-insensitive).
func ParseCode(s string) (Code, bool) {
	norm := strings.ToLower(strings.TrimSpace(s))
	if norm == "cancelled" {
		return CodeCanceled, true
	}
	for i, name := range codeNames {
		if name == norm {
			return Code(i), true
		}
	}
	return CodeUnknown, false
}

// Domain identifies where an error originated.
type Domain uint8

const (
	DomainFramework Domain = iota + 1
	DomainProtocol
	DomainBusiness
)

// String returns the human-readable domain name.
func (d Domain) String() string {
	switch d {
	case DomainFramework:
		return "framework"
	case DomainProtocol:
		return "protocol"
	case DomainBusiness:
		return "business"
	default:
		return "unspecified"
	}
}

// Detail carries structured, protocol-compatible error details without requiring
// external protobuf dependencies inside core.
type Detail struct {
	Type  string         `json:"type"`
	Value []byte         `json:"value,omitempty"`
	Debug map[string]any `json:"debug,omitempty"`
}

// Clone returns a deep-enough copy of the Detail.
func (d Detail) Clone() Detail {
	out := Detail{
		Type:  d.Type,
		Value: slices.Clone(d.Value),
	}
	if d.Debug != nil {
		out.Debug = maps.Clone(d.Debug)
	}
	return out
}

// Error is the canonical Argos error type shared across Client, Server, Peer,
// governance plugins, and Agent Tool responses.
type Error struct {
	Code        Code
	Domain      Domain
	Message     string
	Retryable   bool
	RetryAfter  time.Duration
	Remediation string
	Details     []Detail
	Cause       error
}

// New constructs a new canonical *Error with the given code and message.
// Domain defaults to 0 (unspecified) unless explicitly tagged via WithDomain,
// allowing errors.New(code, "") to serve cleanly as a cross-domain errors.Is target.
func New(code Code, msg string) *Error {
	return &Error{
		Code:    code,
		Message: msg,
	}
}

// Newf constructs a formatted canonical *Error.
func Newf(code Code, format string, args ...any) *Error {
	return New(code, fmt.Sprintf(format, args...))
}

// Wrap wraps an existing error with a canonical code and message.
func Wrap(code Code, msg string, cause error) *Error {
	e := New(code, msg)
	e.Cause = cause
	return e
}

// From converts an arbitrary error into a canonical *Error.
// Nil returns nil. Standard context errors map to CodeCanceled / CodeDeadlineExceeded.
func From(err error) *Error {
	if err == nil {
		return nil
	}
	var ae *Error
	if stderrors.As(err, &ae) {
		if ae == nil {
			// Typed-nil *Error stored in a non-nil error interface.
			return New(CodeUnknown, "nil *errors.Error")
		}
		if ae.Code == CodeOK || int(ae.Code) >= len(codeNames) {
			cp := ae.Clone()
			cp.Code = CodeUnknown
			return cp
		}
		return ae
	}
	switch {
	case stderrors.Is(err, context.Canceled):
		return Wrap(CodeCanceled, err.Error(), err).WithDomain(DomainFramework)
	case stderrors.Is(err, context.DeadlineExceeded):
		return Wrap(CodeDeadlineExceeded, err.Error(), err).WithDomain(DomainFramework)
	default:
		return Wrap(CodeUnknown, err.Error(), err)
	}
}

// CodeOf returns the canonical Code for err (CodeOK for nil).
func CodeOf(err error) Code {
	if err == nil {
		return CodeOK
	}
	return From(err).Code
}

// IsRetryable reports whether err is explicitly marked retryable.
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	var ae *Error
	if stderrors.As(err, &ae) {
		return ae != nil && ae.Retryable
	}
	return false
}

// Clone returns an independent copy of e so fluent With* methods never mutate shared errors.
func (e *Error) Clone() *Error {
	if e == nil {
		return nil
	}
	cp := *e
	if len(e.Details) > 0 {
		cp.Details = make([]Detail, len(e.Details))
		for i, d := range e.Details {
			cp.Details[i] = d.Clone()
		}
	}
	return &cp
}

func (e *Error) WithDomain(d Domain) *Error {
	cp := e.Clone()
	if cp == nil {
		return nil
	}
	cp.Domain = d
	return cp
}

func (e *Error) WithRetryable(retryable bool) *Error {
	cp := e.Clone()
	if cp == nil {
		return nil
	}
	cp.Retryable = retryable
	return cp
}

func (e *Error) WithRetryAfter(d time.Duration) *Error {
	cp := e.Clone()
	if cp == nil {
		return nil
	}
	cp.RetryAfter = d
	return cp
}

func (e *Error) WithRemediation(hint string) *Error {
	cp := e.Clone()
	if cp == nil {
		return nil
	}
	cp.Remediation = hint
	return cp
}

func (e *Error) WithDetails(details ...Detail) *Error {
	cp := e.Clone()
	if cp == nil {
		return nil
	}
	for _, d := range details {
		cp.Details = append(cp.Details, d.Clone())
	}
	return cp
}

func (e *Error) WithCause(cause error) *Error {
	cp := e.Clone()
	if cp == nil {
		return nil
	}
	cp.Cause = cause
	return cp
}

func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		if e.Cause != nil && !strings.Contains(e.Message, e.Cause.Error()) {
			return fmt.Sprintf("%s: %s: %v", e.Code.String(), e.Message, e.Cause)
		}
		return fmt.Sprintf("%s: %s", e.Code.String(), e.Message)
	}
	if e.Cause != nil {
		return fmt.Sprintf("%s: %v", e.Code.String(), e.Cause)
	}
	return e.Code.String()
}

func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// Is allows errors.Is comparisons against sentinel *Error values by matching Code
// (and Domain when set on target).
func (e *Error) Is(target error) bool {
	if e == nil || target == nil {
		return false
	}
	t, ok := target.(*Error)
	if !ok || t == nil {
		return false
	}
	if e.Code != t.Code {
		return false
	}
	if t.Domain != 0 && e.Domain != t.Domain {
		return false
	}
	return true
}
