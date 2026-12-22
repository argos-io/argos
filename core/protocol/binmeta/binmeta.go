// Package binmeta implements shared gRPC and Connect "-bin" Base64 header encoding
// (emitting unpadded Base64 and accepting both padded and unpadded Base64).
package binmeta

import (
	"encoding/base64"
	"strings"

	"github.com/argos-io/argos/core/errors"
)

// IsBinaryKey reports whether key follows the "-bin" binary metadata suffix convention.
func IsBinaryKey(key string) bool {
	return strings.HasSuffix(strings.ToLower(strings.TrimSpace(key)), "-bin")
}

// EncodeValue encodes binary header bytes using unpadded Base64 per gRPC/Connect specs.
func EncodeValue(raw []byte) string {
	return base64.RawStdEncoding.EncodeToString(raw)
}

// DecodeValue decodes either padded or unpadded Base64 metadata values.
func DecodeValue(encoded string) ([]byte, error) {
	encoded = strings.Trim(encoded, " \t")
	var (
		b   []byte
		err error
	)
	if strings.ContainsRune(encoded, '=') {
		b, err = base64.StdEncoding.Strict().DecodeString(encoded)
	} else {
		b, err = base64.RawStdEncoding.Strict().DecodeString(encoded)
	}
	if err != nil {
		return nil, errors.Wrap(errors.CodeInvalidArgument, "invalid base64 binary metadata", err).
			WithDomain(errors.DomainProtocol)
	}
	return b, nil
}
