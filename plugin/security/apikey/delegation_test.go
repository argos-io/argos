package apikey_test

import (
	"testing"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/security"
	"github.com/argos-io/argos/plugin/security/apikey"
)

func TestDelegationHeaderIgnoredByDefaultAndOptIn(t *testing.T) {
	t.Parallel()

	entries := []apikey.KeyEntry{
		{Key: "agent-key", Identity: security.Identity{Subject: "agent", Type: security.PrincipalAgent}},
		{Key: "human-key", Identity: security.Identity{Subject: "bob", Type: security.PrincipalHuman}},
		{Key: "fixed-key", Identity: security.Identity{Subject: "agent2", Type: security.PrincipalAgent, DelegatedBy: "carol"}},
	}
	meta := func(key string) map[string][]string {
		return map[string][]string{"x-api-key": {key}, "X-Delegated-By": {"mallory"}}
	}

	def := apikey.NewAuthenticator(apikey.WithEntries(entries...))
	for _, key := range []string{"agent-key", "human-key"} {
		id, err := def.Authenticate(t.Context(), meta(key))
		if err != nil {
			t.Fatalf("%s: %v", key, err)
		}
		if id.DelegatedBy != "" {
			t.Fatalf("%s: spoofed delegation accepted by default: %+v", key, id)
		}
	}
	id, err := def.Authenticate(t.Context(), meta("fixed-key"))
	if err != nil || id.DelegatedBy != "carol" {
		t.Fatalf("configured delegation must be preserved and not overridden: %+v err=%v", id, err)
	}

	trusted := apikey.NewAuthenticator(apikey.WithEntries(entries...), apikey.WithTrustedDelegationHeader(true))
	if id, err := trusted.Authenticate(t.Context(), meta("agent-key")); err != nil || id.DelegatedBy != "mallory" {
		t.Fatalf("opt-in must honor header for agents: %+v err=%v", id, err)
	}
	if id, err := trusted.Authenticate(t.Context(), meta("human-key")); err != nil || id.DelegatedBy != "" {
		t.Fatalf("human principals must never carry header delegation: %+v err=%v", id, err)
	}

	// Reload can toggle trust off again.
	if err := trusted.Reload(t.Context(), config.NewMapDecoder(map[string]any{"trust_delegation_header": false})); err != nil {
		t.Fatal(err)
	}
	if id, err := trusted.Authenticate(t.Context(), meta("agent-key")); err != nil || id.DelegatedBy != "" {
		t.Fatalf("reload must disable header trust: %+v err=%v", id, err)
	}
}
