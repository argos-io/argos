package config_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
)

func TestDurationRejectsBareNonZeroNumbers(t *testing.T) {
	t.Parallel()

	dec := func(v any) config.Decoder { return config.NewMapDecoder(map[string]any{"timeout": v}) }

	// Valid inputs: unit strings, time.Duration, numeric zero, absent/nil.
	if d, err := config.NewMapDecoder(nil).Duration("timeout", 3*time.Second); err != nil || d != 3*time.Second {
		t.Fatalf("absent key = %v, %v", d, err)
	}
	for _, tc := range []struct {
		raw  any
		want time.Duration
	}{
		{"5s", 5 * time.Second},
		{" 250ms ", 250 * time.Millisecond},
		{"0", 0},
		{5 * time.Second, 5 * time.Second},
		{0, 0},
		{int64(0), 0},
		{float64(0), 0},
		{json.Number("0"), 0},
	} {
		got, err := dec(tc.raw).Duration("timeout", time.Minute)
		if err != nil || got != tc.want {
			t.Fatalf("Duration(%T %v) = %v, %v; want %v", tc.raw, tc.raw, got, err, tc.want)
		}
	}

	// Ambiguous bare numbers & invalid inputs must fail with InvalidArgument + remediation.
	for _, bad := range []any{5, int64(5000), uint(10), 1.5, json.Number("5"), "5", "bad", "", true} {
		_, err := dec(bad).Duration("timeout", time.Second)
		if errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Fatalf("Duration(%T %v) expected InvalidArgument, got %v", bad, bad, err)
		}
		if ae := errors.From(err); ae.Remediation == "" {
			t.Fatalf("Duration(%T %v) expected Remediation on error", bad, bad)
		}
	}
}

func TestReloadDecoderIsLiveViewAfterCommitAndRollback(t *testing.T) {
	t.Parallel()

	s := config.NewStore()
	s.RegisterSchema(config.FieldMeta{
		Path:       "svc.level",
		Type:       "string",
		Mutability: config.MutabilityDynamic,
		Default:    "info",
	})
	startView := s.Sub("svc")

	// 1. Committed reload: saved handle from onApply reads draft during onApply,
	// and tracks subsequent committed reloads afterwards just like startView.
	var savedFromReload1 config.Decoder
	err := s.Reload(t.Context(), func(draft *config.Store) error {
		draft.SetOverride("svc.level", "debug")
		return nil
	}, func(_ context.Context, _ []string, next *config.Store) error {
		savedFromReload1 = next.Sub("svc")
		// Candidate is visible to onApply, while committed startView is still untouched.
		if got := savedFromReload1.String("level", ""); got != "debug" {
			t.Fatalf("onApply decoder saw %q, want debug", got)
		}
		if got := startView.String("level", ""); got != "info" {
			t.Fatalf("committed decoder saw uncommitted draft %q", got)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Reload #1 failed: %v", err)
	}
	if startView.String("level", "") != "debug" || savedFromReload1.String("level", "") != "debug" {
		t.Fatalf("post-commit views mismatch: start=%q reload1=%q", startView.String("level", ""), savedFromReload1.String("level", ""))
	}

	// 2. Second reload: savedFromReload1 MUST observe "warn" (live view, not frozen at reload #1).
	if err := s.Reload(t.Context(), func(draft *config.Store) error {
		draft.SetOverride("svc.level", "warn")
		return nil
	}, nil); err != nil {
		t.Fatalf("Reload #2 failed: %v", err)
	}
	if got := savedFromReload1.String("level", ""); got != "warn" {
		t.Fatalf("saved reload decoder is stale: got %q, want warn", got)
	}

	// 3. Aborted reload: a decoder saved from a failed onApply reverts to the committed store ("warn").
	var savedFromFailed config.Decoder
	err = s.Reload(t.Context(), func(draft *config.Store) error {
		draft.SetOverride("svc.level", "error")
		return nil
	}, func(_ context.Context, _ []string, next *config.Store) error {
		savedFromFailed = next.Sub("svc")
		if savedFromFailed.String("level", "") != "error" {
			t.Fatalf("expected candidate value during failed onApply")
		}
		return errors.New(errors.CodeInvalidArgument, "boom")
	})
	if errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected InvalidArgument on aborted reload, got %v", err)
	}
	if got := savedFromFailed.String("level", ""); got != "warn" {
		t.Fatalf("decoder saved from aborted reload leaked draft %q, want committed warn", got)
	}
}
