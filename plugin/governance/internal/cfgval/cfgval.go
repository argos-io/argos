// Package cfgval provides strict, zero-dependency numeric decoding helpers shared by
// governance filter plugins. Unlike config.Decoder.Int (which silently falls back to
// the default on malformed input), every helper here reports a canonical
// *errors.Error (CodeInvalidArgument) so misconfiguration fails loudly at
// construction / hot-reload time instead of silently disabling protection.
package cfgval

import (
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
)

// Invalid returns the canonical configuration error for key.
func Invalid(key, expectation string) *errors.Error {
	return errors.Newf(errors.CodeInvalidArgument, "invalid configuration %q: %s", key, expectation).
		WithDomain(errors.DomainFramework).
		WithRemediation("Fix the filter configuration value and reload.")
}

// Float decodes key as a finite float64. Accepted inputs: all Go integer and float
// kinds, json.Number and numeric strings. ok is false when key is absent or nil.
func Float(cfg config.Decoder, key string) (v float64, ok bool, err error) {
	if cfg == nil {
		return 0, false, nil
	}
	raw, present := cfg.Get(key)
	if !present || raw == nil {
		return 0, false, nil
	}
	f, valid := toFloat(raw)
	if !valid || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false, Invalid(key, "expected a finite number")
	}
	return f, true, nil
}

// Int decodes key as an int. Accepted inputs: all Go integer kinds, integral floats
// (as produced by JSON/YAML decoders), json.Number and numeric strings.
func Int(cfg config.Decoder, key string) (v int, ok bool, err error) {
	if cfg == nil {
		return 0, false, nil
	}
	raw, present := cfg.Get(key)
	if !present || raw == nil {
		return 0, false, nil
	}
	switch n := raw.(type) {
	case int:
		return n, true, nil
	case int8:
		return int(n), true, nil
	case int16:
		return int(n), true, nil
	case int32:
		return int(n), true, nil
	case int64:
		if n >= math.MinInt && n <= math.MaxInt {
			return int(n), true, nil
		}
	case uint:
		if uint64(n) <= math.MaxInt {
			return int(n), true, nil
		}
	case uint8:
		return int(n), true, nil
	case uint16:
		return int(n), true, nil
	case uint32:
		if uint64(n) <= math.MaxInt {
			return int(n), true, nil
		}
	case uint64:
		if n <= math.MaxInt {
			return int(n), true, nil
		}
	case json.Number:
		if i, perr := n.Int64(); perr == nil && i >= math.MinInt && i <= math.MaxInt {
			return int(i), true, nil
		}
		if f, perr := n.Float64(); perr == nil {
			if i, iok := integral(f); iok {
				return i, true, nil
			}
		}
	case string:
		s := strings.TrimSpace(n)
		if i, perr := strconv.ParseInt(s, 10, 0); perr == nil {
			return int(i), true, nil
		}
		if f, perr := strconv.ParseFloat(s, 64); perr == nil {
			if i, iok := integral(f); iok {
				return i, true, nil
			}
		}
	default:
		if f, fok := toFloat(raw); fok {
			if i, iok := integral(f); iok {
				return i, true, nil
			}
		}
	}
	return 0, false, Invalid(key, "expected an integer")
}

// Duration decodes key as a time.Duration using config.ParseDuration. Accepted inputs:
// time.Duration, Go duration strings with explicit units ("250ms", "2s", "0"), and numeric zero.
// Non-zero bare numbers are rejected with CodeInvalidArgument.
func Duration(cfg config.Decoder, key string) (v time.Duration, ok bool, err error) {
	if cfg == nil {
		return 0, false, nil
	}
	raw, present := cfg.Get(key)
	if !present || raw == nil {
		return 0, false, nil
	}
	d, err := config.ParseDuration(key, raw)
	if err != nil {
		return 0, false, err
	}
	return d, true, nil
}

func integral(f float64) (int, bool) {
	if math.IsNaN(f) || math.IsInf(f, 0) || f != math.Trunc(f) {
		return 0, false
	}
	if f < math.MinInt || f >= math.MaxInt {
		return 0, false
	}
	return int(f), true
}

func toFloat(raw any) (float64, bool) {
	switch n := raw.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int8:
		return float64(n), true
	case int16:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint:
		return float64(n), true
	case uint8:
		return float64(n), true
	case uint16:
		return float64(n), true
	case uint32:
		return float64(n), true
	case uint64:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(n), 64)
		return f, err == nil
	}
	return 0, false
}
