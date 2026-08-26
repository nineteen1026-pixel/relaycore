package store

import (
	"testing"
	"time"

	"relaycore/internal/model"
)

// terminalDelivery builds a terminal delivery for message id referencing the
// given message, ready to be saved into a capacity-bounded store.
func terminalDelivery(id, messageID string, createdAt time.Time) model.Delivery {
	return model.Delivery{ID: id, MessageID: messageID, EndpointID: "e", State: model.DeliverySucceeded, CreatedAt: createdAt}
}

// TestCapacityCoversWholeState reproduces a long-running scenario: a small
// delivery capacity is set, then messages with multiple deliveries each are
// submitted continuously while earlier deliveries are driven to terminal
// states. The delivery set must stay bounded by capacity, AND the message
// payloads that back evicted deliveries must be reclaimed so messages stay
// bounded too. Before the fix only deliveries were bounded while messages grew
// without limit and the payload of an evicted delivery could never be
// reclaimed — the capacity constraint covered only half the state.
func TestCapacityCoversWholeState(t *testing.T) {
	const capacity = 8
	const rounds = 200

	s := New(capacity)
	now := time.Time{}

	for round := 0; round < rounds; round++ {
		messageID := "msg-" + itoa(round)
		s.SaveMessage(model.Message{ID: messageID, Payload: []byte("payload-" + messageID)})

		// Two deliveries per message, both terminal: enough to exercise the
		// "one delivery evicted while another still references the message"
		// path within a single round before the message becomes reclaimable.
		for _, suffix := range []string{"a", "b"} {
			deliveryID := messageID + "-" + suffix
			if err := s.Save(terminalDelivery(deliveryID, messageID, now.Add(time.Duration(round)*time.Millisecond))); err != nil {
				t.Fatalf("round %d save: %v", round, err)
			}
		}
	}

	stats := s.Stats()
	if stats.Deliveries > capacity {
		t.Fatalf("deliveries not bounded: got %d want <= %d", stats.Deliveries, capacity)
	}
	// Once every delivery for a message is gone, the message payload must be
	// reclaimed too. Messages therefore must not exceed the capacity any more
	// than deliveries do — the same bound protects both halves of the state.
	if stats.Messages > stats.Deliveries {
		t.Fatalf("messages not reclaimed in lockstep with deliveries: messages=%d deliveries=%d",
			stats.Messages, stats.Deliveries)
	}

	// The defining invariant of consistent retention: a message survives iff
	// at least one delivery still references it. With two deliveries per
	// message and capacity 8, the last four rounds' messages (and only those)
	// must remain; everything older has no surviving delivery and must have
	// been reclaimed together with its evicted deliveries.
	survivors := make(map[string]bool)
	for _, delivery := range s.List(Filter{}) {
		survivors[delivery.MessageID] = true
	}
	for round := 0; round < rounds; round++ {
		messageID := "msg-" + itoa(round)
		_, present := s.Message(messageID)
		if present != survivors[messageID] {
			t.Fatalf("msg-%d retention inconsistent: present=%v but has surviving delivery=%v",
				round, present, survivors[messageID])
		}
	}
}

// TestEvictedDeliveryReclaimsSharedMessage proves the safety half of the fix:
// a message shared by two deliveries is NOT deleted when only one delivery is
// evicted, but IS reclaimed once the second (last) delivery referencing it is
// removed. Regression guard against deleting a message that another delivery
// still depends on.
func TestEvictedDeliveryReclaimsSharedMessage(t *testing.T) {
	s := New(1)
	now := time.Now()

	s.SaveMessage(model.Message{ID: "shared", Payload: []byte("payload-shared")})
	if err := s.Save(terminalDelivery("d1", "shared", now)); err != nil {
		t.Fatal(err)
	}
	// Pushing d2 (same message) evicts d1, the oldest terminal delivery.
	if err := s.Save(terminalDelivery("d2", "shared", now.Add(time.Millisecond))); err != nil {
		t.Fatal(err)
	}

	if _, ok := s.Get("d1"); ok {
		t.Fatal("d1 should have been evicted")
	}
	// d2 still references "shared", so the message MUST survive eviction of d1.
	if _, ok := s.Message("shared"); !ok {
		t.Fatal("message deleted while still referenced by d2")
	}

	// Removing the last referencing delivery reclaims the message payload.
	if !s.Delete("d2") {
		t.Fatal("delete d2 failed")
	}
	if _, ok := s.Message("shared"); ok {
		t.Fatal("message not reclaimed after last delivery removed")
	}
}

// itoa formats a non-negative int without pulling in strconv for a tiny test
// helper.
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
