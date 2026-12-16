package cfgval_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/plugin/governance/internal/cfgval"
)

func TestNumericDecoding(t *testing.T) {
	t.Parallel()

	dec := func(v any) config.Decoder { return config.NewMapDecoder(map[string]any{"k": v}) }

	for _, v := range []any{2, int64(2), 2.0, json.Number("2"), "2", " 2 "} {
		if n, ok, err := cfgval.Int(dec(v), "k"); err != nil || !ok || n != 2 {
			t.Fatalf("Int(%T %v) = %d,%v,%v", v, v, n, ok, err)
		}
	}
	for _, v := range []any{2.5, "2.5", json.Number("x"), true, "NaN", 1e300} {
		if _, _, err := cfgval.Int(dec(v), "k"); errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Fatalf("Int(%T %v) expected InvalidArgument, got %v", v, v, err)
		}
	}
	for _, v := range []any{0.25, "0.25", json.Number("0.25"), float32(0.25)} {
		if f, ok, err := cfgval.Float(dec(v), "k"); err != nil || !ok || f != 0.25 {
			t.Fatalf("Float(%T %v) = %v,%v,%v", v, v, f, ok, err)
		}
	}
	for _, v := range []any{"abc", "Inf", true} {
		if _, _, err := cfgval.Float(dec(v), "k"); errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Fatalf("Float(%T %v) expected InvalidArgument, got %v", v, v, err)
		}
	}
	if d, ok, err := cfgval.Duration(dec("1500ms"), "k"); err != nil || !ok || d != 1500*time.Millisecond {
		t.Fatalf("Duration = %v,%v,%v", d, ok, err)
	}
	if d, ok, err := cfgval.Duration(dec(0), "k"); err != nil || !ok || d != 0 {
		t.Fatalf("Duration(0) = %v,%v,%v", d, ok, err)
	}
	for _, v := range []any{"soon", 5, int64(500), 1.5, json.Number("10")} {
		if _, _, err := cfgval.Duration(dec(v), "k"); errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Fatalf("Duration(%T %v) expected InvalidArgument, got %v", v, v, err)
		}
	}
	if _, ok, err := cfgval.Int(config.NewMapDecoder(nil), "k"); ok || err != nil {
		t.Fatalf("absent key must be (false, nil), got %v %v", ok, err)
	}
}
