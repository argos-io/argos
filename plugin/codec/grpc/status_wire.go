// Package grpccodec implements native gRPC and gRPC-Web protocol framing,
// status serialization, timeout conversion, and binary metadata encoding using
// zero third-party RPC dependencies.
package grpccodec

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
)

const (
	typeGoogleAPIsPrefix = "type.googleapis.com/"
	maxTimeoutValue      = 99999999
)

// encodeStatusDetails encodes ae into standard google.rpc.Status wire bytes:
// message Status { int32 code = 1; string message = 2; repeated google.protobuf.Any details = 3; }
func encodeStatusDetails(ae *errors.Error) []byte {
	if ae == nil {
		return nil
	}
	var out []byte
	if ae.Code != 0 {
		out = appendTag(out, 1, 0)
		out = binary.AppendUvarint(out, uint64(uint32(int32(ae.Code))))
	}
	if ae.Message != "" {
		out = appendTag(out, 2, 2)
		out = appendBytes(out, []byte(ae.Message))
	}
	for _, d := range ae.Details {
		var anyBuf []byte
		typeURL := d.Type
		if typeURL != "" && !strings.Contains(typeURL, "/") {
			typeURL = typeGoogleAPIsPrefix + typeURL
		}
		if typeURL != "" {
			anyBuf = appendTag(anyBuf, 1, 2)
			anyBuf = appendBytes(anyBuf, []byte(typeURL))
		}
		if len(d.Value) > 0 {
			anyBuf = appendTag(anyBuf, 2, 2)
			anyBuf = appendBytes(anyBuf, d.Value)
		}
		out = appendTag(out, 3, 2)
		out = appendBytes(out, anyBuf)
	}
	return out
}

// decodeStatusDetails parses standard google.rpc.Status wire bytes.
func decodeStatusDetails(raw []byte) (errors.Code, string, []errors.Detail, error) {
	var (
		code    errors.Code
		msg     string
		details []errors.Detail
	)
	rem := raw
	for len(rem) > 0 {
		tag, n := binary.Uvarint(rem)
		if n <= 0 {
			return 0, "", nil, fmt.Errorf("invalid status varint tag")
		}
		rem = rem[n:]
		fieldNum := tag >> 3
		wireType := tag & 0x7
		if fieldNum == 0 {
			return 0, "", nil, fmt.Errorf("invalid protobuf field number 0")
		}

		switch wireType {
		case 0: // varint
			v, vn := binary.Uvarint(rem)
			if vn <= 0 {
				return 0, "", nil, fmt.Errorf("invalid status varint value")
			}
			rem = rem[vn:]
			if fieldNum == 1 {
				if v > uint64(errors.CodeUnauthenticated) {
					code = errors.CodeUnknown
				} else {
					code = errors.Code(v)
				}
			}
		case 1: // 64-bit
			if len(rem) < 8 {
				return 0, "", nil, fmt.Errorf("truncated 64-bit status field")
			}
			rem = rem[8:]
		case 2: // length-delimited
			l, ln := binary.Uvarint(rem)
			if ln <= 0 {
				return 0, "", nil, fmt.Errorf("invalid status length varint")
			}
			rem = rem[ln:]
			if l > uint64(len(rem)) {
				return 0, "", nil, fmt.Errorf("truncated length-delimited status field")
			}
			sub := rem[:l]
			rem = rem[l:]
			switch fieldNum {
			case 2:
				msg = string(sub)
			case 3:
				d, err := decodeAnyDetail(sub)
				if err != nil {
					return 0, "", nil, err
				}
				details = append(details, d)
			}
		case 5: // 32-bit
			if len(rem) < 4 {
				return 0, "", nil, fmt.Errorf("truncated 32-bit status field")
			}
			rem = rem[4:]
		default:
			return 0, "", nil, fmt.Errorf("unsupported protobuf wire type %d", wireType)
		}
	}
	return code, msg, details, nil
}

func decodeAnyDetail(raw []byte) (errors.Detail, error) {
	var d errors.Detail
	rem := raw
	for len(rem) > 0 {
		tag, n := binary.Uvarint(rem)
		if n <= 0 {
			return errors.Detail{}, fmt.Errorf("invalid Any varint tag")
		}
		rem = rem[n:]
		fieldNum := tag >> 3
		wireType := tag & 0x7
		if fieldNum == 0 {
			return errors.Detail{}, fmt.Errorf("invalid Any field number 0")
		}
		switch wireType {
		case 0:
			_, vn := binary.Uvarint(rem)
			if vn <= 0 {
				return errors.Detail{}, fmt.Errorf("invalid Any varint value")
			}
			rem = rem[vn:]
		case 1:
			if len(rem) < 8 {
				return errors.Detail{}, fmt.Errorf("truncated Any 64-bit field")
			}
			rem = rem[8:]
		case 2:
			l, ln := binary.Uvarint(rem)
			if ln <= 0 {
				return errors.Detail{}, fmt.Errorf("invalid Any length varint")
			}
			rem = rem[ln:]
			if l > uint64(len(rem)) {
				return errors.Detail{}, fmt.Errorf("truncated Any bytes field")
			}
			sub := rem[:l]
			rem = rem[l:]
			switch fieldNum {
			case 1:
				d.Type = strings.TrimPrefix(string(sub), typeGoogleAPIsPrefix)
			case 2:
				d.Value = slices.Clone(sub)
			}
		case 5:
			if len(rem) < 4 {
				return errors.Detail{}, fmt.Errorf("truncated Any 32-bit field")
			}
			rem = rem[4:]
		default:
			return errors.Detail{}, fmt.Errorf("unsupported Any wire type %d", wireType)
		}
	}
	return d, nil
}

func appendTag(dst []byte, fieldNum uint32, wireType uint8) []byte {
	return binary.AppendUvarint(dst, uint64(fieldNum<<3|uint32(wireType)))
}

func appendBytes(dst, data []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(data)))
	return append(dst, data...)
}

// percentEncodeMessage implements gRPC HTTP/2 Percent-Encoding for Grpc-Message:
// printable ASCII 0x20..0x7E excluding '%' remain literal; all other bytes become %XX.
func percentEncodeMessage(s string) string {
	if s == "" {
		return ""
	}
	const hexDigits = "0123456789ABCDEF"
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= ' ' && c <= '~' && c != '%' {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(hexDigits[c>>4])
		b.WriteByte(hexDigits[c&0x0F])
	}
	return b.String()
}

// percentDecodeMessage decodes a gRPC Percent-Encoded Grpc-Message header.
func percentDecodeMessage(s string) string {
	if !strings.ContainsRune(s, '%') {
		return s
	}
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '%' && i+2 < len(s) {
			hi, ok1 := unhex(s[i+1])
			lo, ok2 := unhex(s[i+2])
			if ok1 && ok2 {
				out = append(out, hi<<4|lo)
				i += 2
				continue
			}
		}
		out = append(out, s[i])
	}
	return string(out)
}

func unhex(b byte) (byte, bool) {
	switch {
	case b >= '0' && b <= '9':
		return b - '0', true
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10, true
	case b >= 'A' && b <= 'F':
		return b - 'A' + 10, true
	default:
		return 0, false
	}
}

// formatGRPCTimeout formats a positive duration using up to 8 digits and the most precise unit.
func formatGRPCTimeout(d time.Duration) string {
	if d <= 0 {
		return "0n"
	}
	if ns := d.Nanoseconds(); ns <= maxTimeoutValue {
		return strconv.FormatInt(ns, 10) + "n"
	}
	if us := int64(d / time.Microsecond); us <= maxTimeoutValue {
		return strconv.FormatInt(us, 10) + "u"
	}
	if ms := int64(d / time.Millisecond); ms <= maxTimeoutValue {
		return strconv.FormatInt(ms, 10) + "m"
	}
	if sec := int64(d / time.Second); sec <= maxTimeoutValue {
		return strconv.FormatInt(sec, 10) + "S"
	}
	if mins := int64(d / time.Minute); mins <= maxTimeoutValue {
		return strconv.FormatInt(mins, 10) + "M"
	}
	hrs := min(int64(d/time.Hour), maxTimeoutValue)
	return strconv.FormatInt(hrs, 10) + "H"
}

// parseGRPCTimeout parses a Grpc-Timeout header per the gRPC over HTTP2 specification.
func parseGRPCTimeout(s string) (time.Duration, error) {
	if len(s) < 2 || len(s) > 9 {
		return 0, fmt.Errorf("invalid grpc-timeout length %q", s)
	}
	unit := s[len(s)-1]
	digits := s[:len(s)-1]
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return 0, fmt.Errorf("invalid grpc-timeout value %q", s)
		}
	}
	val, err := strconv.ParseUint(digits, 10, 64)
	if err != nil {
		return 0, err
	}
	var unitDur time.Duration
	switch unit {
	case 'H':
		unitDur = time.Hour
	case 'M':
		unitDur = time.Minute
	case 'S':
		unitDur = time.Second
	case 'm':
		unitDur = time.Millisecond
	case 'u':
		unitDur = time.Microsecond
	case 'n':
		unitDur = time.Nanosecond
	default:
		return 0, fmt.Errorf("unknown grpc-timeout unit %q", unit)
	}
	if val == 0 {
		return 0, nil
	}
	if val > uint64(math.MaxInt64/unitDur) {
		return time.Duration(math.MaxInt64), nil
	}
	return time.Duration(val) * unitDur, nil
}

// encodeGRPCWebTrailers formats response trailers into an application/grpc-web 0x80 frame payload.
func encodeGRPCWebTrailers(md message.Metadata) []byte {
	if len(md) == 0 {
		return nil
	}
	keys := make([]string, 0, len(md))
	for k := range md {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		lk := strings.ToLower(k)
		for _, v := range md[k] {
			b.WriteString(lk)
			b.WriteString(": ")
			b.WriteString(v)
			b.WriteString("\r\n")
		}
	}
	return []byte(b.String())
}

// parseGRPCWebTrailers parses a gRPC-Web 0x80 trailer block payload into Metadata.
func parseGRPCWebTrailers(raw []byte) message.Metadata {
	md := make(message.Metadata)
	text := strings.ReplaceAll(string(raw), "\r\n", "\n")
	for _, line := range strings.Split(text, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		k, v, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(k))
		if key != "" {
			md.Add(key, strings.TrimSpace(v))
		}
	}
	return md
}
