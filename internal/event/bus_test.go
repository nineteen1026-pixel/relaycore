package event

import (
	"testing"
	"time"

	"relaycore/internal/clock"
)

func TestPublishSequenceAndDrop(t *testing.T) {
	b := New(clock.NewFake(time.Time{}), 1)
	ch, err := b.Subscribe("slow")
	if err != nil {
		t.Fatal(err)
	}
	first := b.Publish(Event{Kind: MessageAccepted, Fields: map[string]string{"x": "one"}})
	b.Publish(Event{Kind: DeliveryQueued})
	first.Fields["x"] = "changed"
	received := <-ch
	if received.Sequence != 1 || received.Fields["x"] != "one" {
		t.Fatalf("received = %#v", received)
	}
	stats := b.Stats()
	if stats.Published != 2 || stats.Dropped != 1 {
		t.Fatalf("stats = %#v", stats)
	}
	if !b.Unsubscribe("slow") || b.Unsubscribe("slow") {
		t.Fatal("unsubscribe result incorrect")
	}
}
