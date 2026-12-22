// Package sse implements a bounded Server-Sent Events (text/event-stream) transport.Framer.
package sse

import (
	"bytes"
	"context"
	stderrors "errors"
	"io"
	"strings"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
)

const maxIdleKeepaliveLines = 4096

// Framer frames Packets as SSE events ("event:", "id:", "data:" lines ending in "\n\n").
type Framer struct{}

func (Framer) Name() string { return "sse" }

// ReadByteStreamPacket locks single-session ByteStreams across multi-line event
// reads when supported so concurrent streams cannot interleave bytes.
func (f Framer) ReadByteStreamPacket(bs transport.ByteStream, maxBytes int) (*transport.Packet, error) {
	if lr, ok := bs.(interface {
		WithLockedReader(func(io.Reader) (*transport.Packet, error)) (*transport.Packet, error)
	}); ok {
		return lr.WithLockedReader(func(r io.Reader) (*transport.Packet, error) {
			return f.ReadPacket(r, maxBytes)
		})
	}
	return f.ReadPacket(bs.Reader(), maxBytes)
}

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
		firstLine = true
		totalRead int
		idleLines int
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

	processLine := func(rawLine string) (done bool, isKeepalive bool) {
		rawLine = strings.TrimSuffix(rawLine, "\r")
		if rawLine == "" {
			if len(dataLines) > 0 {
				return true, false
			}
			// WHATWG SSE: blank line with no data resets event type and does not dispatch.
			eventName = ""
			hasField = false
			return false, true
		}
		if strings.HasPrefix(rawLine, ":") {
			return false, true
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
			if !strings.ContainsRune(val, '\x00') {
				eventID = val
				hasField = true
			}
		case "data":
			dataLines = append(dataLines, val)
			hasField = true
		}
		return false, false
	}

	skipLF := false
	br, hasByteRd := r.(io.ByteReader)
	for {
		var (
			b   byte
			n   int
			err error
		)
		if hasByteRd {
			b, err = br.ReadByte()
			if err == nil {
				n = 1
			}
		} else {
			n, err = r.Read(one[:])
			b = one[0]
		}
		if n > 0 {
			if skipLF {
				skipLF = false
				if b == '\n' {
					// Second half of a CRLF terminator already processed.
					totalRead++
					if totalRead > maxBytes {
						return nil, errors.Newf(errors.CodeResourceExhausted,
							"sse event exceeded max size %d", maxBytes).
							WithDomain(errors.DomainProtocol)
					}
					continue
				}
			}
			totalRead++
			if totalRead > maxBytes {
				return nil, errors.Newf(errors.CodeResourceExhausted,
					"sse event exceeded max size %d", maxBytes).
					WithDomain(errors.DomainProtocol)
			}
			if b == '\n' || b == '\r' {
				firstLine = false
				// SSE terminates lines on CRLF, lone CR or lone LF.
				skipLF = b == '\r'
				done, isKeepalive := processLine(string(line))
				line = line[:0]
				if done {
					return flushEvent(), nil
				}
				if !hasField && isKeepalive {
					idleLines++
					if idleLines > maxIdleKeepaliveLines {
						return nil, errors.Newf(errors.CodeResourceExhausted,
							"sse keepalive lines exceeded max %d", maxIdleKeepaliveLines).
							WithDomain(errors.DomainProtocol)
					}
				}
				continue
			}
			if len(line)+1 > maxBytes {
				return nil, errors.Newf(errors.CodeResourceExhausted,
					"sse line exceeded max size %d", maxBytes).
					WithDomain(errors.DomainProtocol)
			}
			line = append(line, b)
			if firstLine && len(line) == 3 {
				firstLine = false
				if totalRead == 3 && line[0] == 0xEF && line[1] == 0xBB && line[2] == 0xBF {
					line = line[:0]
					totalRead = 0
				}
			}
		}
		if err != nil {
			if err == io.EOF {
				if len(line) > 0 {
					processLine(string(line))
				}
				if len(dataLines) > 0 {
					return flushEvent(), nil
				}
				return nil, io.EOF
			}
			return nil, wrapIOErr("sse read failed", err)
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
	appendBounded := func(parts ...[]byte) error {
		add := 0
		for _, p := range parts {
			add += len(p)
		}
		if buf.Len()+add > maxBytes {
			return errors.Newf(errors.CodeResourceExhausted,
				"sse outgoing frame exceeds max size %d", maxBytes).
				WithDomain(errors.DomainProtocol)
		}
		for _, p := range parts {
			buf.Write(p)
		}
		return nil
	}

	if ev := pkt.Attrs["sse.event"]; ev != "" {
		if err := appendBounded([]byte("event: "), []byte(sanitizeField(ev)), []byte{'\n'}); err != nil {
			return err
		}
	}
	if id := pkt.Attrs["sse.id"]; id != "" {
		if err := appendBounded([]byte("id: "), []byte(sanitizeField(id)), []byte{'\n'}); err != nil {
			return err
		}
	}

	// Stream-scan CRLF, lone CR, or LF line terminators incrementally without
	// strings.Split or full-payload copies, checking maxBytes on every line.
	p := pkt.Payload
	start := 0
	for i := 0; i < len(p); {
		if p[i] == '\r' || p[i] == '\n' {
			if err := appendBounded([]byte("data: "), p[start:i], []byte{'\n'}); err != nil {
				return err
			}
			if p[i] == '\r' && i+1 < len(p) && p[i+1] == '\n' {
				i += 2
			} else {
				i++
			}
			start = i
			continue
		}
		i++
	}
	if err := appendBounded([]byte("data: "), p[start:], []byte{'\n', '\n'}); err != nil {
		return err
	}

	out := buf.Bytes()
	for len(out) > 0 {
		n, err := w.Write(out)
		if err != nil {
			return wrapIOErr("sse write failed", err)
		}
		if n <= 0 {
			return wrapIOErr("sse write failed", io.ErrShortWrite)
		}
		out = out[n:]
	}
	return nil
}

// fieldSanitizer replaces SSE line terminators so a single-line field (event,
// id) cannot inject additional fields or events.
var fieldSanitizer = strings.NewReplacer("\r\n", " ", "\r", " ", "\n", " ")

func sanitizeField(v string) string { return fieldSanitizer.Replace(v) }

func wrapIOErr(msg string, err error) error {
	var ae *errors.Error
	if stderrors.As(err, &ae) && ae != nil {
		return ae
	}
	switch {
	case stderrors.Is(err, context.Canceled):
		return errors.Wrap(errors.CodeCanceled, msg, err).WithDomain(errors.DomainProtocol)
	case stderrors.Is(err, context.DeadlineExceeded):
		return errors.Wrap(errors.CodeDeadlineExceeded, msg, err).WithDomain(errors.DomainProtocol)
	default:
		return errors.Wrap(errors.CodeUnavailable, msg, err).WithDomain(errors.DomainProtocol)
	}
}
