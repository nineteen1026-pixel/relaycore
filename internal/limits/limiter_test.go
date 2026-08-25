package limits

import (
	"errors"
	"testing"
)

func TestGlobalAndKeyBudgets(t *testing.T) {
	l := MustNew(2)
	if err := l.SetKeyLimit("a", 1); err != nil {
		t.Fatal(err)
	}
	if err := l.TryAcquire("a"); err != nil {
		t.Fatal(err)
	}
	var busy *BusyError
	if err := l.TryAcquire("a"); !errors.As(err, &busy) || busy.Capacity != 1 {
		t.Fatalf("key error = %v", err)
	}
	if err := l.TryAcquire("b"); err != nil {
		t.Fatal(err)
	}
	if err := l.TryAcquire("c"); !errors.As(err, &busy) || busy.Capacity != 2 {
		t.Fatalf("global error = %v", err)
	}
	if err := l.Release("a"); err != nil {
		t.Fatal(err)
	}
	if err := l.Release("a"); !errors.Is(err, ErrNotHeld) {
		t.Fatalf("release = %v", err)
	}
}

func TestStatsAreCopies(t *testing.T) {
	l := MustNew(3)
	_ = l.SetKeyLimit("a", 2)
	_ = l.TryAcquire("a")
	stats := l.Stats()
	stats.KeyUse["a"] = 99
	if l.Stats().KeyUse["a"] != 1 {
		t.Fatal("stats exposed internal map")
	}
}
