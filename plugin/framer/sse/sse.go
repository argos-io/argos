// Package sse implements a bounded Server-Sent Events (text/event-stream) transport.Framer.
package sse

import (
	"bytes"
	"io"
	"strings"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
)

// Framer frames Packets as SSE events ("event:", "id:", "data:" lines ending in "\n\n").
type Framer struct{}

func (Framer) Name() string { return "sse" }

func (Framer) ReadPacket(r io.Reader, maxBytes int) (*transport.Packet, error) {
	if maxBytes <= 0 {
		maxBytes = transport.DefaultMaxRecvMsgSize
	}
	var (
		line      []byte
		one       [1]byte
		eventName string
		eventID   string
		dataLines []string
		hasField  bool
		totalRead int
	)

	flushEvent := func() *transport.Packet {
		attrs := make(map[string]string)
		if eventName != "" {
			attrs["sse.event"] = eventName
		}
		if eventID != "" {
			attrs["sse.id"] = eventID
		}
		return &transport.Packet{
			Attrs:   attrs,
			Payload: []byte(strings.Join(dataLines, "\n")),
		}
	}

	processLine := func(rawLine string) bool {
		rawLine = strings.TrimSuffix(rawLine, "\r")
		if rawLine == "" {
			if hasField {
				return true
			}
			return false
		}
		if strings.HasPrefix(rawLine, ":") {
			return false
		}
		field, val, hasColon := strings.Cut(rawLine, ":")
		if hasColon {
			val = strings.TrimPrefix(val, " ")
		}
		switch field {
		case "event":
			eventName = val
			hasField = true
		case "id":
			eventID = val
			hasField = true
		case "data":
			dataLines = append(dataLines, val)
			hasField = true
		}
		return false
	}

	skipLF := false
	for {
		n, err := r.Read(one[:])
		if n > 0 {
			totalRead++
			if totalRead > maxBytes {
				return nil, errors.Newf(errors.CodeResourceExhausted,
					"sse event exceeded max size %d", maxBytes).
					WithDomain(errors.DomainProtocol)
			}
			b := one[0]
			if skipLF {
				skipLF = false
				if b == '\n' {
					// Second half of a CRLF terminator already processed.
					continue
				}
			}
			if b == '\n' || b == '\r' {
				// SSE terminates lines on CRLF, lone CR or lone LF.
				skipLF = b == '\r'
				done := processLine(string(line))
				line = line[:0]
				if done {
					return flushEvent(), nil
				}
				continue
			}
			line = append(line, b)
		}
		if err != nil {
			if err == io.EOF {
				if len(line) > 0 {
					processLine(string(line))
				}
				if hasField {
					return flushEvent(), nil
				}
				return nil, io.EOF
			}
			return nil, errors.Wrap(errors.CodeUnavailable, "sse read failed", err).
				WithDomain(errors.DomainProtocol)
		}
	}
}

func (Framer) WritePacket(w io.Writer, pkt *transport.Packet, maxBytes int) error {
	if pkt == nil {
		return errors.New(errors.CodeInvalidArgument, "sse cannot write nil packet").
			WithDomain(errors.DomainProtocol)
	}
	if maxBytes <= 0 {
		maxBytes = transport.DefaultMaxSendMsgSize
	}
	if len(pkt.Payload) > maxBytes {
		return errors.Newf(errors.CodeResourceExhausted,
			"sse outgoing payload %d exceeds max size %d", len(pkt.Payload), maxBytes).
			WithDomain(errors.DomainProtocol)
	}

	var buf bytes.Buffer
	if ev := pkt.Attrs["sse.event"]; ev != "" {
		buf.WriteString("event: ")
		buf.WriteString(sanitizeField(ev))
		buf.WriteByte('\n')
	}
	if id := pkt.Attrs["sse.id"]; id != "" {
		buf.WriteString("id: ")
		buf.WriteString(sanitizeField(id))
		buf.WriteByte('\n')
	}

	// SSE terminates lines on CRLF, lone CR or LF; split on all three so a
	// payload can never inject extra fields or prematurely end the event.
	for _, ln := range splitLines(string(pkt.Payload)) {
		buf.WriteString("data: ")
		buf.WriteString(ln)
		buf.WriteByte('\n')
	}
	buf.WriteByte('\n')

	out := buf.Bytes()
	if maxBytes > 0 && len(out) > maxBytes*2+1024 {
		return errors.Newf(errors.CodeResourceExhausted,
			"sse encoded frame exceeds max bounds").
			WithDomain(errors.DomainProtocol)
	}
	for len(out) > 0 {
		n, err := w.Write(out)
		if err != nil {
			return errors.Wrap(errors.CodeUnavailable, "sse write failed", err).
				WithDomain(errors.DomainProtocol)
		}
		if n <= 0 {
			return errors.Wrap(errors.CodeUnavailable, "sse write failed", io.ErrShortWrite).
				WithDomain(errors.DomainProtocol)
		}
		out = out[n:]
	}
	return nil
}

// fieldSanitizer replaces SSE line terminators so a single-line field (event,
// id) cannot inject additional fields or events.
var fieldSanitizer = strings.NewReplacer("\r\n", " ", "\r", " ", "\n", " ")

func sanitizeField(v string) string { return fieldSanitizer.Replace(v) }

// splitLines splits s on CRLF, CR or LF line terminators.
func splitLines(s string) []string {
	s = strings.ReplaceAll(s, "\r\n", "\n")
	s = strings.ReplaceAll(s, "\r", "\n")
	return strings.Split(s, "\n")
}
