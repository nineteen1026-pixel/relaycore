package registry

import (
	"errors"
	"testing"

	"relaycore/internal/model"
)

func TestRegistryLifecycleAndCopies(t *testing.T) {
	r := New()
	endpoint := model.Endpoint{ID: "a", Topics: []string{"one"}}
	if err := r.Add(endpoint); err != nil {
		t.Fatal(err)
	}
	if err := r.Add(endpoint); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("duplicate = %v", err)
	}
	endpoint.Topics[0] = "changed"
	got, _ := r.Get("a")
	if got.Topics[0] != "one" {
		t.Fatal("caller mutation leaked")
	}
	got.Topics[0] = "again"
	got, _ = r.Get("a")
	if got.Topics[0] != "one" {
		t.Fatal("returned mutation leaked")
	}
	if !r.Remove("a") || r.Remove("a") {
		t.Fatal("remove result incorrect")
	}
}
