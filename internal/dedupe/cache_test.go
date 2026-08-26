package dedupe

import (
	"testing"
	"time"

	"relaycore/internal/clock"
)

func TestSeenExpiresAndEvicts(t *testing.T) {
	c := clock.NewFake(time.Time{})
	cache := New(2, time.Minute, c)
	if cache.Seen("a") {
		t.Fatal("new key reported seen")
	}
	if !cache.Seen("a") {
		t.Fatal("existing key missed")
	}
	cache.Seen("b")
	cache.Seen("c")
	if cache.Len() != 2 {
		t.Fatalf("len = %d", cache.Len())
	}
	if cache.Seen("a") {
		t.Fatal("oldest key was not evicted")
	}
	c.Advance(2 * time.Minute)
	if cache.Len() != 0 {
		t.Fatalf("expired len = %d", cache.Len())
	}
	stats := cache.Stats()
	if stats.Hits != 1 || stats.Evicted == 0 {
		t.Fatalf("stats = %#v", stats)
	}
}

func TestForgetReleasesKey(t *testing.T) {
	c := clock.NewFake(time.Time{})
	cache := New(10, time.Minute, c)
	if cache.Seen("k") {
		t.Fatal("new key reported seen")
	}
	if !cache.Seen("k") {
		t.Fatal("recorded key missed")
	}
	cache.Forget("k")
	if cache.Len() != 0 {
		t.Fatalf("len after forget = %d, want 0", cache.Len())
	}
	if cache.Seen("k") {
		t.Fatal("forgotten key was still seen; client retry would be blocked")
	}
}
