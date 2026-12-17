package config_test

import (
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
)

func TestStoreHardeningJSONSchemaRedactionPrecisionAndLists(t *testing.T) {
	t.Parallel()

	// 1. JSONSchema must not panic when a parent object path ("filters") and child paths ("filters.server") coexist.
	s := config.NewStore()
	s.RegisterSchema(
		config.FieldMeta{Path: "filters", Type: "object", Mutability: config.MutabilityDynamic},
		config.FieldMeta{Path: "filters.server", Type: "array", Mutability: config.MutabilityDynamic},
		config.FieldMeta{Path: "filters.client", Type: "object", Mutability: config.MutabilityDynamic},
		config.FieldMeta{Path: "filters.client.logical", Type: "array", Mutability: config.MutabilityDynamic},
	)
	if _, err := s.JSONSchema(); err != nil {
		t.Fatalf("JSONSchema failed with parent+child object paths: %v", err)
	}

	// 2. Explain recursively redacts secrets nested inside list/map values and returns deep clones.
	s.SetOverride("filters.packet", []any{
		map[string]any{
			"name": "sig",
			"config": map[string]any{
				"hmac_secret": "raw-hmac-secret",
				"algorithm":   "sha256",
			},
		},
	})
	s.SetOverride("security.apikey.entries", []any{
		map[string]any{"key": "sk-live-secret", "subject": "alice"},
	})
	entries := s.Explain()
	byPath := make(map[string]config.Entry, len(entries))
	for _, e := range entries {
		byPath[e.Path] = e
	}
	pktList := byPath["filters.packet"].Value.([]any)
	pktCfg := pktList[0].(map[string]any)["config"].(map[string]any)
	if pktCfg["hmac_secret"] != "***REDACTED***" || pktCfg["algorithm"] != "sha256" {
		t.Fatalf("nested rule config secret not redacted properly: %+v", pktCfg)
	}
	// Mutating Explain output must not mutate Store value.
	pktCfg["algorithm"] = "tampered"
	origPkt, _ := s.Get("filters.packet")
	if origPkt.([]any)[0].(map[string]any)["config"].(map[string]any)["algorithm"] != "sha256" {
		t.Fatalf("mutating Explain output mutated Store state")
	}
	akList := byPath["security.apikey.entries"].Value.([]any)
	if akList[0].(map[string]any)["key"] != "***REDACTED***" || akList[0].(map[string]any)["subject"] != "alice" {
		t.Fatalf("nested apikey entry not redacted properly: %+v", akList[0])
	}

	// 3. 64-bit integer precision (> 2^53) and zero-config --set list[0] materialization.
	const snowflake int64 = 9007199254740993 // 2^53 + 1
	z := config.NewStore()
	if _, err := z.LoadFlags([]string{
		"--set", "cluster.node_id=9007199254740993",
		"--set", "endpoints[0].addr=10.0.0.1:8080",
		"--set", "endpoints[1].addr=10.0.0.2:8080",
	}); err != nil {
		t.Fatalf("LoadFlags: %v", err)
	}
	var target struct {
		Cluster struct {
			NodeID int64 `json:"node_id"`
		} `json:"cluster"`
		Endpoints []struct {
			Addr string `json:"addr"`
		} `json:"endpoints"`
	}
	if err := z.Decode(&target); err != nil {
		t.Fatalf("Decode zero-config list + int64: %v", err)
	}
	if target.Cluster.NodeID != snowflake {
		t.Fatalf("lost 64-bit integer precision: got %d, want %d", target.Cluster.NodeID, snowflake)
	}
	if len(target.Endpoints) != 2 || target.Endpoints[0].Addr != "10.0.0.1:8080" || target.Endpoints[1].Addr != "10.0.0.2:8080" {
		t.Fatalf("unexpected zero-config slice decode: %+v", target.Endpoints)
	}

	// 4. Higher-precedence scalar/object parent is not clobbered by lower-precedence child keys.
	prec := config.NewStore()
	prec.SetDefault("auth.jwt.issuer", "old-issuer")
	prec.SetOverride("auth", "disabled")
	var precOut struct {
		Auth string `json:"auth"`
	}
	if err := prec.Decode(&precOut); err != nil || precOut.Auth != "disabled" {
		t.Fatalf("lower-precedence child clobbered higher-precedence scalar parent: %+v err=%v", precOut, err)
	}

	// 5. Decoder.Int guards float64/uint64 overflow & NaN/Inf.
	ov := config.NewStore()
	ov.SetOverride("nan", math.NaN())
	ov.SetOverride("inf", math.Inf(1))
	ov.SetOverride("huge_u64", uint64(math.MaxUint64))
	if ov.Sub("").Int("nan", 7) != 7 || ov.Sub("").Int("inf", 7) != 7 || ov.Sub("").Int("huge_u64", 7) != 7 {
		t.Fatalf("Decoder.Int failed to fall back to default on NaN/Inf/MaxUint64")
	}

	// 6. LoadFile rejects >16 MiB files with CodeResourceExhausted before unbounded allocation.
	bigPath := filepath.Join(t.TempDir(), "oversized.yaml")
	f, err := os.Create(bigPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(config.MaxConfigFileSize + 1); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()
	if err := s.LoadFile(fakeYAMLParser{}, bigPath); errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted on >16MiB config file, got %v", err)
	}
}
