package binmeta_test

import (
	"bytes"
	"testing"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/protocol/binmeta"
)

func TestBinmetaCanonicalErrorsAndRoundTrip(t *testing.T) {
	t.Parallel()

	raw := []byte{0x00, 0x01, 0xFE, 0xFF}
	enc := binmeta.EncodeValue(raw)
	dec, err := binmeta.DecodeValue(enc)
	if err != nil || !bytes.Equal(dec, raw) {
		t.Fatalf("roundtrip failed: %v", err)
	}
	if _, err := binmeta.DecodeValue("!!!not-base64!!!"); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected canonical CodeInvalidArgument on corrupt base64, got %T %v", err, err)
	}
	if _, err := binmeta.DecodeValue("bad=pad="); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected canonical CodeInvalidArgument on corrupt padded base64, got %T %v", err, err)
	}
}
