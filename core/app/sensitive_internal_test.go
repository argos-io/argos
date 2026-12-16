package app

import (
	"slices"
	"testing"
)

func TestSensitiveSchemaPaths(t *testing.T) {
	t.Parallel()

	schema := []byte(`{
	  "type": "object",
	  "properties": {
	    "endpoint": {"type": "string"},
	    "token": {"type": "string", "writeOnly": true},
	    "tls": {
	      "type": "object",
	      "properties": {
	        "ca": {"type": "string"},
	        "key_pem": {"type": "string", "x-sensitive": true}
	      }
	    },
	    "creds": {"type": "object", "x-sensitive": true, "properties": {"user": {}}},
	    "flag": {"writeOnly": "yes"}
	  }
	}`)
	got := sensitiveSchemaPaths("transport.vault", schema)
	slices.Sort(got)
	want := []string{"transport.vault.creds", "transport.vault.tls.key_pem", "transport.vault.token"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if p := sensitiveSchemaPaths("x", []byte(`not json`)); p != nil {
		t.Fatalf("malformed schema must yield nil, got %v", p)
	}
	if p := sensitiveSchemaPaths("x", nil); p != nil {
		t.Fatalf("empty schema must yield nil, got %v", p)
	}
}
