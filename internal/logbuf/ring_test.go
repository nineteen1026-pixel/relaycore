package logbuf

import (
	"testing"
	"time"

	"relaycore/internal/clock"
)

func TestRingEvictionFilteringAndOrder(t *testing.T) {
	r := New(3, clock.NewFake(time.Time{}))
	r.Append(Entry{Level: Info, Message: "one", EndpointID: "a"})
	r.Append(Entry{Level: Warn, Message: "two", EndpointID: "b"})
	r.Append(Entry{Level: Error, Message: "three", EndpointID: "a"})
	r.Append(Entry{Level: Info, Message: "four", EndpointID: "a"})
	items := r.Newest(Filter{Minimum: Warn}, 10)
	if len(items) != 2 || items[0].Message != "three" || items[1].Message != "two" {
		t.Fatalf("items = %#v", items)
	}
	if r.Evicted() != 1 || r.Len() != 3 {
		t.Fatalf("evicted=%d len=%d", r.Evicted(), r.Len())
	}
}
