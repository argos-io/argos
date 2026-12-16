package cli

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestEmitHandlesUnencodableData(t *testing.T) {
	t.Parallel()

	var stdout, stderr bytes.Buffer
	code := emit(&stdout, &stderr, true, "call", ExitOK, map[string]any{"bad": func() {}}, nil)
	if code != ExitInternal {
		t.Fatalf("expected ExitInternal, got %d", code)
	}
	var env Envelope
	if err := json.Unmarshal(stdout.Bytes(), &env); err != nil {
		t.Fatalf("output must remain a valid envelope: %v\n%s", err, stdout.String())
	}
	if env.OK || env.ExitCode != ExitInternal || len(env.Diagnostics) != 1 || env.Diagnostics[0].Code != "OUTPUT_ENCODING_ERROR" {
		t.Fatalf("unexpected envelope: %+v", env)
	}

	stdout.Reset()
	stderr.Reset()
	if code := emit(&stdout, &stderr, false, "call", ExitOK, map[string]any{"bad": make(chan int)}, nil); code != ExitInternal {
		t.Fatalf("plain mode: expected ExitInternal, got %d", code)
	}
	if stdout.Len() != 0 || !bytes.Contains(stderr.Bytes(), []byte("OUTPUT_ENCODING_ERROR")) {
		t.Fatalf("plain mode: stdout=%q stderr=%q", stdout.String(), stderr.String())
	}
}
