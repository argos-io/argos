package argostest

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	stderrors "errors"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/security"
)

const redactMask = "***REDACTED***"

// RecordEntry is a single redacted NDJSON traffic record produced by RecordInterceptor.
type RecordEntry struct {
	Timestamp time.Time        `json:"timestamp"`
	Service   string           `json:"service"`
	Method    string           `json:"method"`
	Pattern   string           `json:"pattern"`
	Meta      message.Metadata `json:"meta,omitempty"`
	Request   any              `json:"request,omitempty"`
	Response  any              `json:"response,omitempty"`
	ErrorCode string           `json:"error_code,omitempty"`
	ErrorMsg  string           `json:"error_message,omitempty"`
}

// RecordInterceptor captures redacted Unary/OneWay envelopes as NDJSON for deterministic replay.
type RecordInterceptor struct {
	mu                sync.Mutex
	out               io.Writer
	redactor          security.Redactor
	sensitiveFields   map[string][]string
	sensitiveMetaKeys []string
}

// NewRecordInterceptor creates a traffic recorder writing NDJSON records to out.
func NewRecordInterceptor(out io.Writer, redactor security.Redactor, sensitiveByMethod map[string][]string) *RecordInterceptor {
	cloned := make(map[string][]string, len(sensitiveByMethod))
	for k, v := range sensitiveByMethod {
		cloned[k] = slices.Clone(v)
	}
	return &RecordInterceptor{
		out:             out,
		redactor:        redactor,
		sensitiveFields: maps.Clone(cloned),
		sensitiveMetaKeys: []string{
			"authorization",
			"proxy-authorization",
			"x-api-key",
			"api-key",
			"api_key",
			"x-auth-token",
			"cookie",
			"set-cookie",
		},
	}
}

func (r *RecordInterceptor) WrapUnary(next pipeline.Handler) pipeline.Handler {
	return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		if req == nil {
			return next(ctx, req)
		}
		resp, err := next(ctx, req)

		full := req.Service + "/" + req.Method
		sensitive := mergeDefaultSensitiveFields(r.sensitiveFields[full])

		meta := req.Meta.Clone()
		if r.redactor != nil {
			meta = r.redactor.RedactMeta(r.sensitiveMetaKeys, meta)
		} else {
			meta = defaultRedactMeta(r.sensitiveMetaKeys, meta)
		}

		reqBody := req.Body
		var respBody any
		if resp != nil {
			respBody = resp.Body
		}
		if r.redactor != nil {
			reqBody = r.redactor.Redact(sensitive, reqBody)
			if respBody != nil {
				respBody = r.redactor.Redact(sensitive, respBody)
			}
		} else {
			reqBody = defaultRedactBody(sensitive, reqBody)
			if respBody != nil {
				respBody = defaultRedactBody(sensitive, respBody)
			}
		}

		entry := RecordEntry{
			Timestamp: time.Now().UTC(),
			Service:   req.Service,
			Method:    req.Method,
			Pattern:   req.Pattern.String(),
			Meta:      meta,
			Request:   reqBody,
			Response:  respBody,
		}
		if err != nil {
			ae := errors.From(err)
			entry.ErrorCode = ae.Code.String()
			entry.ErrorMsg = ae.Message
		}
		r.writeEntry(entry)
		return resp, err
	}
}

func (r *RecordInterceptor) WrapStream(next pipeline.StreamHandler) pipeline.StreamHandler {
	return next
}

func (r *RecordInterceptor) writeEntry(entry RecordEntry) {
	if r.out == nil {
		return
	}
	line, err := json.Marshal(entry)
	if err != nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	_, _ = r.out.Write(append(line, '\n'))
}

// MaxRecordingLineBytes bounds the maximum size of a single NDJSON recording line (16 MiB).
const MaxRecordingLineBytes = 16 << 20

// LoadRecordings parses NDJSON recordings produced by RecordInterceptor.
func LoadRecordings(r io.Reader) ([]RecordEntry, error) {
	if r == nil {
		return nil, errors.New(errors.CodeInvalidArgument, "nil recording reader")
	}
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64<<10), MaxRecordingLineBytes)
	var entries []RecordEntry
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var e RecordEntry
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			return nil, errors.Wrap(errors.CodeInvalidArgument, "invalid recording NDJSON entry", err)
		}
		entries = append(entries, e)
	}
	if err := scanner.Err(); err != nil {
		if stderrors.Is(err, bufio.ErrTooLong) {
			return nil, errors.Wrap(errors.CodeResourceExhausted, "recording NDJSON line exceeds 16 MiB limit", err)
		}
		return nil, errors.From(err)
	}
	return entries, nil
}

// ReplayHandler builds a deterministic offline pipeline.Handler replaying recorded responses.
// Entries are matched in FIFO order per (Service, Method) without skipping unconsumed earlier entries
// for other operations when calls occur out of order or concurrently.
func ReplayHandler(entries []RecordEntry) pipeline.Handler {
	snapshot := slices.Clone(entries)
	used := make([]bool, len(snapshot))
	var mu sync.Mutex
	return func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
		if req == nil {
			return nil, errors.New(errors.CodeInvalidArgument, "nil request envelope")
		}
		mu.Lock()
		defer mu.Unlock()
		for i, e := range snapshot {
			if used[i] {
				continue
			}
			if e.Service == req.Service && e.Method == req.Method {
				used[i] = true
				if e.ErrorCode != "" {
					code, ok := errors.ParseCode(e.ErrorCode)
					if !ok {
						code = errors.CodeInternal
					}
					return nil, errors.New(code, e.ErrorMsg)
				}
				return &message.Envelope{
					Service: req.Service,
					Method:  req.Method,
					Pattern: req.Pattern,
					Meta:    make(message.Metadata),
					Body:    e.Response,
				}, nil
			}
		}
		return nil, errors.Newf(errors.CodeNotFound, "no remaining recorded response for %s/%s", req.Service, req.Method)
	}
}

func normalizeRedactKey(k string) string {
	k = strings.ToLower(strings.TrimSpace(k))
	k = strings.ReplaceAll(k, "_", "")
	k = strings.ReplaceAll(k, "-", "")
	return k
}

func isDefaultSensitiveKey(k string) bool {
	switch normalizeRedactKey(k) {
	case "authorization",
		"proxyauthorization",
		"cookie",
		"setcookie",
		"token",
		"accesstoken",
		"refreshtoken",
		"idtoken",
		"authtoken",
		"xauthtoken",
		"bearertoken",
		"secret",
		"clientsecret",
		"password",
		"passwd",
		"pwd",
		"apikey",
		"xapikey",
		"privatekey",
		"sessionid":
		return true
	default:
		return false
	}
}

func mergeDefaultSensitiveFields(fields []string) []string {
	defaults := []string{
		"authorization",
		"proxy-authorization",
		"cookie",
		"set-cookie",
		"token",
		"access_token",
		"refresh_token",
		"id_token",
		"auth_token",
		"x-auth-token",
		"bearer_token",
		"secret",
		"client_secret",
		"password",
		"passwd",
		"pwd",
		"api_key",
		"x-api-key",
		"private_key",
		"session_id",
	}
	if len(fields) == 0 {
		return defaults
	}
	merged := make([]string, 0, len(defaults)+len(fields))
	merged = append(merged, defaults...)
	merged = append(merged, fields...)
	return merged
}

func shouldRedactKey(k string, fields []string) bool {
	nk := normalizeRedactKey(k)
	if isDefaultSensitiveKey(nk) {
		return true
	}
	return slices.ContainsFunc(fields, func(f string) bool { return normalizeRedactKey(f) == nk })
}

func defaultRedactMeta(keys []string, meta message.Metadata) message.Metadata {
	if len(meta) == 0 {
		return meta
	}
	out := meta.Clone()
	for k := range out {
		if shouldRedactKey(k, keys) {
			out[k] = []string{redactMask}
		}
	}
	return out
}

func decodeJSONUseNumber(raw []byte) (any, bool) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var decoded any
	if err := dec.Decode(&decoded); err != nil {
		return nil, false
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, false
	}
	return decoded, true
}

func defaultRedactBody(fields []string, v any) any {
	if v == nil {
		return nil
	}
	switch raw := v.(type) {
	case json.RawMessage:
		if decoded, ok := decodeJSONUseNumber(raw); ok {
			redacted := redactValue(decoded, fields)
			if out, err := json.Marshal(redacted); err == nil {
				return json.RawMessage(out)
			}
		}
		return v
	case []byte:
		if decoded, ok := decodeJSONUseNumber(raw); ok {
			redacted := redactValue(decoded, fields)
			if out, err := json.Marshal(redacted); err == nil {
				return json.RawMessage(out)
			}
		}
		return v
	case string:
		trimmed := strings.TrimSpace(raw)
		if strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[") {
			if decoded, ok := decodeJSONUseNumber([]byte(trimmed)); ok {
				redacted := redactValue(decoded, fields)
				if out, err := json.Marshal(redacted); err == nil {
					return string(out)
				}
			}
		}
		return v
	}

	raw, err := json.Marshal(v)
	if err != nil {
		return v
	}
	decoded, ok := decodeJSONUseNumber(raw)
	if !ok {
		return v
	}
	return redactValue(decoded, fields)
}

func redactValue(v any, fields []string) any {
	switch val := v.(type) {
	case map[string]any:
		for k, elem := range val {
			if shouldRedactKey(k, fields) {
				val[k] = redactMask
				continue
			}
			val[k] = redactValue(elem, fields)
		}
		return val
	case []any:
		for i, elem := range val {
			val[i] = redactValue(elem, fields)
		}
		return val
	default:
		return v
	}
}
