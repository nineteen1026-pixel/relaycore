package breaker

import (
	"errors"
	"testing"
	"time"

	"relaycore/internal/clock"
)

func TestOpenHalfOpenAndRecovery(t *testing.T) {
	c := clock.NewFake(time.Time{})
	b := New(Config{FailureThreshold: 2, OpenFor: time.Minute}, c)
	b.Failure()
	b.Failure()
	if !errors.Is(b.Allow(), ErrOpen) {
		t.Fatal("breaker did not open")
	}
	c.Advance(time.Minute)
	if err := b.Allow(); err != nil {
		t.Fatalf("probe rejected: %v", err)
	}
	if !errors.Is(b.Allow(), ErrOpen) {
		t.Fatal("second probe allowed")
	}
	b.Success()
	if err := b.Allow(); err != nil {
		t.Fatalf("closed breaker rejected: %v", err)
	}
}
