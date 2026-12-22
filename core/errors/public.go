package errors

// PublicMessage returns a generic, non-sensitive message for code, suitable for
// sending to remote callers in place of internal error text.
func PublicMessage(code Code) string {
	switch code {
	case CodeOK:
		return "ok"
	case CodeCanceled:
		return "request canceled"
	case CodeUnknown:
		return "unknown error"
	case CodeInvalidArgument:
		return "invalid argument"
	case CodeDeadlineExceeded:
		return "deadline exceeded"
	case CodeNotFound:
		return "not found"
	case CodeAlreadyExists:
		return "already exists"
	case CodePermissionDenied:
		return "permission denied"
	case CodeResourceExhausted:
		return "resource exhausted"
	case CodeFailedPrecondition:
		return "failed precondition"
	case CodeAborted:
		return "aborted"
	case CodeOutOfRange:
		return "out of range"
	case CodeUnimplemented:
		return "unimplemented"
	case CodeInternal:
		return "internal error"
	case CodeUnavailable:
		return "service unavailable"
	case CodeDataLoss:
		return "data loss"
	case CodeUnauthenticated:
		return "unauthenticated"
	default:
		return "error"
	}
}

// IsOpaque reports whether errors with code carry server-internal text that
// must not reach remote callers (UNKNOWN, INTERNAL, DATA_LOSS, or invalid codes).
func IsOpaque(code Code) bool {
	return code == CodeOK || code == CodeUnknown || code == CodeInternal || code == CodeDataLoss || int(code) >= len(codeNames)
}

// Sanitize returns a copy of err that is safe to send over the wire:
//   - UNKNOWN / INTERNAL / DATA_LOSS messages are replaced by PublicMessage and
//     their Remediation is cleared;
//   - Detail.Debug payloads and the Cause chain are always stripped.
//
// Code, Domain, Retryable, RetryAfter and typed Detail values are preserved.
// Sanitize(nil) returns nil.
func Sanitize(err error) *Error {
	if err == nil {
		return nil
	}
	e := From(err).Clone()
	e.Cause = nil
	for i := range e.Details {
		e.Details[i].Debug = nil
	}
	if IsOpaque(e.Code) {
		e.Message = PublicMessage(e.Code)
		e.Remediation = ""
	}
	return e
}
