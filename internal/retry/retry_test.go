package retry

import (
	"errors"
	"testing"
	"time"
)

func TestDelayAndRetryable(t *testing.T) {
	p := Policy{BaseDelay: time.Second, MaxDelay: 5 * time.Second, Factor: 2}
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 5 * time.Second}
	for i, expected := range want {
		if got := p.Delay(i+1, 1); got != expected {
			t.Fatalf("delay %d = %v", i+1, got)
		}
	}
	if !Retryable(503, nil) || !Retryable(200, errors.New("network")) || Retryable(400, nil) {
		t.Fatal("retry classification incorrect")
	}
}
