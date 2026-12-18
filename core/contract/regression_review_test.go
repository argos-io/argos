package contract_test

import (
	"fmt"
	"testing"

	"github.com/argos-io/argos/core/contract"
)

func TestContractSnapshotIsolation(t *testing.T) {
	t.Parallel()
	r := contract.NewRegistry()
	if err := r.Register(&contract.OperationSpec{Operation: &contract.Operation{Service: "demo", Name: "Create"}}); err != nil {
		t.Fatal(err)
	}
	doc := r.Document("test")
	doc.Services[0].Operations[0].Idempotent = true
	op, _ := r.LookupOperation("demo", "Create")
	if op.Operation.Idempotent {
		t.Fatal("document aliases registry")
	}
}

func BenchmarkRouteLastMatch(b *testing.B) {
	for _, n := range []int{10, 1000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			r := contract.NewRegistry()
			for i := 0; i < n; i++ {
				name := fmt.Sprintf("m%04d", i)
				if err := r.Register(&contract.OperationSpec{Operation: &contract.Operation{Service: "demo", Name: name, HTTP: &contract.HTTPBinding{Method: "GET", Path: "/tenant/{id}/" + name}}}); err != nil {
					b.Fatal(err)
				}
			}
			path := fmt.Sprintf("/tenant/42/m%04d", n-1)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, _, ok := r.MatchHTTPRoute("GET", path); !ok {
					b.Fatal("not found")
				}
			}
		})
	}
}
