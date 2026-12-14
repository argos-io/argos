package argostest

import (
	"bufio"
	"context"
	"encoding/json"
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
	return &RecordInterceptor{
		out:               out,
		redactor:          redactor,
		sensitiveFields:   maps.Clone(sensitiveByMethod),
		sensitiveMetaKeys: []string{"authorization", "x-api-key", "cookie", "set-cookie"},
	}
}

func (r *RecordInterceptor) WrapUnary(next pipeline.Handler) pipeline.Handler {
	return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		resp, err := next(ctx, req)

		full := req.Service + "/" + req.Method
		sensitive := r.sensitiveFields[full]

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

// LoadRecordings parses NDJSON recordings produced by RecordInterceptor.
func LoadRecordings(r io.Reader) ([]RecordEntry, error) {
	scanner := bufio.NewScanner(r)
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
		return nil, err
	}
	return entries, nil
}

// ReplayHandler builds a deterministic offline pipeline.Handler replaying recorded responses.
func ReplayHandler(entries []RecordEntry) pipeline.Handler {
	var mu sync.Mutex
	idx := 0
	return func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
		mu.Lock()
		defer mu.Unlock()
		for i := idx; i < len(entries); i++ {
			e := entries[i]
			if e.Service == req.Service && e.Method == req.Method {
				idx = i + 1
				if e.ErrorCode != "" {
					code, _ := errors.ParseCode(e.ErrorCode)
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

func defaultRedactMeta(keys []string, meta message.Metadata) message.Metadata {
	if len(meta) == 0 {
		return meta
	}
	out := meta.Clone()
	for _, k := range keys {
		lk := strings.ToLower(k)
		if _, ok := out[lk]; ok {
			out[lk] = []string{"***REDACTED***"}
		}
	}
	return out
}

func defaultRedactBody(fields []string, v any) any {
	if v == nil || len(fields) == 0 {
		return v
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return v
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return v
	}
	redactMap(m, fields)
	return m
}

func redactMap(m map[string]any, fields []string) {
	for k, val := range m {
		if slices.ContainsFunc(fields, func(f string) bool { return strings.EqualFold(f, k) }) {
			m[k] = "***REDACTED***"
			continue
		}
		if sub, ok := val.(map[string]any); ok {
			redactMap(sub, fields)
		}
	}
}
