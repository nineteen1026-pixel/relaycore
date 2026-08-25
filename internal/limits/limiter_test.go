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

func TestSetKeyLimitsReconcilesToDesired(t *testing.T) {
	l := MustNew(8)
	_ = l.SetKeyLimit("a", 1)
	_ = l.SetKeyLimit("b", 1)

	changed := l.SetKeyLimits(map[string]int{"a": 2, "c": 3})
	if len(changed) != 3 {
		t.Fatalf("expected 3 changed keys, got %v", changed)
	}
	stats := l.Stats()
	if stats.PerKey["a"] != 2 || stats.PerKey["c"] != 3 {
		t.Fatalf("reconciled per_key = %v", stats.PerKey)
	}
	if _, ok := stats.PerKey["b"]; ok {
		t.Fatalf("stale key b should be dropped: %v", stats.PerKey)
	}
}

func TestSetKeyLimitsCapsConcurrentPerKey(t *testing.T) {
	l := MustNew(8)
	_ = l.SetKeyLimits(map[string]int{"a": 1})
	if err := l.TryAcquire("a"); err != nil {
		t.Fatal(err)
	}
	var busy *BusyError
	if err := l.TryAcquire("a"); !errors.As(err, &busy) || busy.Capacity != 1 {
		t.Fatalf("second acquire = %v", err)
	}
	// A different key is still bound only by the global budget.
	if err := l.TryAcquire("b"); err != nil {
		t.Fatalf("different key acquire = %v", err)
	}
}

func TestRemoveKeyDropsLimit(t *testing.T) {
	l := MustNew(8)
	_ = l.SetKeyLimits(map[string]int{"a": 1})
	if err := l.TryAcquire("a"); err != nil {
		t.Fatal(err)
	}
	if err := l.Release("a"); err != nil {
		t.Fatal(err)
	}
	l.RemoveKey("a")
	stats := l.Stats()
	if _, ok := stats.PerKey["a"]; ok {
		t.Fatalf("key a still present: %v", stats.PerKey)
	}
	// Without the key limit, two acquisitions on "a" succeed up to the global cap.
	if err := l.TryAcquire("a"); err != nil {
		t.Fatal(err)
	}
	if err := l.TryAcquire("a"); err != nil {
		t.Fatalf("second acquire after removal = %v", err)
	}
}
