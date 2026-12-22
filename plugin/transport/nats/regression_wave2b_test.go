package natstransport

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
)

func TestNATSDeliveryExtendAfterSettledAndReleaseOnDrain(t *testing.T) {
	t.Parallel()

	t.Run("js_extend_and_release", func(t *testing.T) {
		t.Parallel()
		msg := &limitJSMsg{delivered: 1}
		d := &jsDelivery{msg: msg}
		if err := d.ReleaseOnDrain(t.Context()); err != nil {
			t.Fatalf("ReleaseOnDrain: %v", err)
		}
		if msg.naks != 1 || !d.done {
			t.Fatalf("expected Nak and done=true, got naks=%d done=%v", msg.naks, d.done)
		}
		if err := d.Extend(t.Context(), 10); errors.CodeOf(err) != errors.CodeFailedPrecondition {
			t.Fatalf("expected CodeFailedPrecondition from Extend after settled, got %v", err)
		}
	})

	t.Run("core_release_noop_without_conn", func(t *testing.T) {
		t.Parallel()
		d := &coreDelivery{dlqSubject: "dlq.core"}
		if err := d.ReleaseOnDrain(t.Context()); err != nil {
			t.Fatalf("core ReleaseOnDrain: %v", err)
		}
	})
}

func TestNATSDescriptorConfigSchemaAndNewKeys(t *testing.T) {
	t.Parallel()
	desc := Descriptor()
	var schema map[string]any
	if err := json.Unmarshal(desc.ConfigSchema, &schema); err != nil {
		t.Fatalf("invalid ConfigSchema: %v", err)
	}
	props := schema["properties"].(map[string]any)
	for _, k := range []string{"filter_subject", "ack_wait", "allowed_reply_prefixes", "allow_stream_update"} {
		if _, ok := props[k]; !ok {
			t.Fatalf("ConfigSchema missing %q", k)
		}
	}
	inst, err := desc.New(t.Context(), config.NewMapDecoder(map[string]any{
		"subject":                "orders.>",
		"filter_subject":         "orders.us",
		"ack_wait":               "12s",
		"allowed_reply_prefixes": []any{"_INBOX.", "orders.reply"},
		"allow_stream_update":    true,
	}), nil)
	if err != nil {
		t.Fatalf("Descriptor.New: %v", err)
	}
	st := inst.(*ServerTransport)
	if st.opts.FilterSubject != "orders.us" || st.opts.AckWait != 12*time.Second || !st.opts.AllowStreamUpdate || len(st.opts.AllowedReplyPrefixes) != 2 {
		t.Fatalf("unexpected decoded opts: %+v", st.opts)
	}
	var _ message.DrainReleaser = (*jsDelivery)(nil)
	var _ message.DrainReleaser = (*coreDelivery)(nil)
}
