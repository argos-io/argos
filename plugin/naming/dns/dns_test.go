package dns_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/plugin/naming/dns"
)

func TestDNSResolveAndWatchSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		records := []string{"10.0.0.2", "10.0.0.1", "10.0.0.1"} // unsorted + duplicate

		reg := dns.NewRegistry(
			dns.WithRefreshInterval(2*time.Second),
			dns.WithDefaultPort("8080"),
			dns.WithLookupFunc(func(_ context.Context, host string) ([]string, error) {
				if host != "api.internal" {
					return nil, errors.New("nxdomain")
				}
				mu.Lock()
				defer mu.Unlock()
				return append([]string(nil), records...), nil
			}),
		)

		// Resolve deduplicates and sorts deterministically
		eps, err := reg.Resolve(t.Context(), "api.internal:9000")
		if err != nil || len(eps) != 2 || eps[0].Address != "10.0.0.1:9000" || eps[1].Address != "10.0.0.2:9000" {
			t.Fatalf("unexpected Resolve output: eps=%+v err=%v", eps, err)
		}

		// Watch emits initial event, suppresses identical polls, and emits on change
		watchCtx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ch, err := reg.Watch(watchCtx, "api.internal")
		if err != nil {
			t.Fatalf("Watch failed: %v", err)
		}

		ev1 := <-ch
		if len(ev1.Endpoints) != 2 || ev1.Endpoints[0].Address != "10.0.0.1:8080" {
			t.Fatalf("unexpected initial Watch event: %+v", ev1)
		}

		// Advance 2s with identical records -> no spurious update
		time.Sleep(2 * time.Second)
		select {
		case extra := <-ch:
			t.Fatalf("did not expect Watch event when IPs unchanged, got %+v", extra)
		default:
		}

		// Update records and advance 2s -> receives updated set
		mu.Lock()
		records = []string{"10.0.0.3"}
		mu.Unlock()
		time.Sleep(2 * time.Second)
		ev2 := <-ch
		if len(ev2.Endpoints) != 1 || ev2.Endpoints[0].Address != "10.0.0.3:8080" {
			t.Fatalf("expected updated Watch event, got %+v", ev2)
		}

		// Cancel closes channel cleanly
		cancel()
		for range ch {
		}
	})
}

func TestDNSBracketedIPv6LiteralsAndDefaultPort(t *testing.T) {
	t.Parallel()

	regWithPort := dns.NewRegistry(
		dns.WithDefaultPort("8080"),
		dns.WithLookupFunc(func(_ context.Context, host string) ([]string, error) {
			t.Fatalf("unexpected DNS lookup for IP literal %q", host)
			return nil, nil
		}),
	)

	// Bracketed IPv6 literal without port uses defaultPort.
	eps, err := regWithPort.Resolve(t.Context(), "[::1]")
	if err != nil || len(eps) != 1 || eps[0].Address != "[::1]:8080" {
		t.Fatalf("Resolve([::1]) with defaultPort: eps=%+v err=%v", eps, err)
	}

	// Bracketed IPv6 literal with explicit port preserves explicit port.
	eps, err = regWithPort.Resolve(t.Context(), "[::1]:9000")
	if err != nil || len(eps) != 1 || eps[0].Address != "[::1]:9000" {
		t.Fatalf("Resolve([::1]:9000): eps=%+v err=%v", eps, err)
	}

	// Unbracketed IPv6 literal without port also formats cleanly with defaultPort.
	eps, err = regWithPort.Resolve(t.Context(), "2001:db8::1")
	if err != nil || len(eps) != 1 || eps[0].Address != "[2001:db8::1]:8080" {
		t.Fatalf("Resolve(2001:db8::1): eps=%+v err=%v", eps, err)
	}

	// Bracketed IPv6 literal without defaultPort strips brackets cleanly.
	regNoPort := dns.NewRegistry(
		dns.WithLookupFunc(func(_ context.Context, host string) ([]string, error) {
			t.Fatalf("unexpected DNS lookup for IP literal %q", host)
			return nil, nil
		}),
	)
	eps, err = regNoPort.Resolve(nil, "[::1]")
	if err != nil || len(eps) != 1 || eps[0].Address != "::1" {
		t.Fatalf("Resolve([::1]) without defaultPort: eps=%+v err=%v", eps, err)
	}

	// Empty or malformed brackets return InvalidArgument.
	for _, bad := range []string{"[]", "[::1", "::1]"} {
		if _, err := regWithPort.Resolve(t.Context(), bad); err == nil {
			t.Fatalf("expected error for malformed target %q", bad)
		}
	}
}

