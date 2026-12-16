package admin_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	argoserr "github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/plugin/admin"
)

func TestAdminAuthGuardsIntrospectionButNotProbes(t *testing.T) {
	t.Parallel()

	srv := admin.NewServer(admin.Options{
		Auth: func(r *http.Request) error {
			switch r.Header.Get("Authorization") {
			case "Bearer ok":
				return nil
			case "":
				return argoserr.New(argoserr.CodeUnauthenticated, "missing credentials")
			default:
				return argoserr.New(argoserr.CodePermissionDenied, "not an operator")
			}
		},
	})
	h := srv.Handler()

	cases := []struct {
		name, path, auth string
		want             int
	}{
		{"healthz exempt", "/healthz", "", http.StatusOK},
		{"readyz exempt", "/readyz", "", http.StatusServiceUnavailable}, // no App bound
		{"config unauthenticated", "/introspect/config", "", http.StatusUnauthorized},
		{"manifest forbidden", "/introspect/manifest", "Bearer nope", http.StatusForbidden},
		{"config authorized", "/introspect/config", "Bearer ok", http.StatusOK},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			if tc.auth != "" {
				req.Header.Set("Authorization", tc.auth)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("%s: status = %d, want %d (body %q)", tc.path, rec.Code, tc.want, rec.Body.String())
			}
		})
	}
}
