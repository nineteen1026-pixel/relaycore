package idgen

import (
	"strings"
	"testing"
	"time"

	"relaycore/internal/clock"
)

func TestGeneratorUniqueAndStable(t *testing.T) {
	g := New("msg", clock.NewFake(time.Time{}))
	first := g.Next()
	second := g.Next()
	if first == second || !strings.HasPrefix(first, "msg-000001-") {
		t.Fatalf("ids = %s %s", first, second)
	}
	if Stable("x", "value") != Stable("x", "value") || Stable("x", "value") == Stable("x", "other") {
		t.Fatal("stable ids incorrect")
	}
}
