package queue

import (
	"testing"
	"time"

	"relaycore/internal/model"
)

func TestPriorityAndReadiness(t *testing.T) {
	q := New()
	now := time.Now()
	for _, item := range []Item{
		{DeliveryID: "low", ReadyAt: now, Message: model.Message{ID: "m1", Priority: model.PriorityLow}},
		{DeliveryID: "later", ReadyAt: now.Add(time.Hour), Message: model.Message{ID: "m2", Priority: model.PriorityCritical}},
		{DeliveryID: "high", ReadyAt: now, Message: model.Message{ID: "m3", Priority: model.PriorityHigh}},
	} {
		if err := q.Push(item); err != nil {
			t.Fatal(err)
		}
	}
	first, ok := q.PopReady(now)
	if !ok || first.DeliveryID != "high" {
		t.Fatalf("first = %#v, %v", first, ok)
	}
	second, ok := q.PopReady(now)
	if !ok || second.DeliveryID != "low" {
		t.Fatalf("second = %#v, %v", second, ok)
	}
	if _, ok := q.PopReady(now); ok {
		t.Fatal("future item was ready")
	}
}

func TestQueueCopiesMessages(t *testing.T) {
	q := New()
	message := model.Message{ID: "m1", Headers: map[string]string{"X": "one"}}
	if err := q.Push(Item{Message: message}); err != nil {
		t.Fatal(err)
	}
	message.Headers["X"] = "changed"
	peeked, _ := q.Peek()
	if peeked.Message.Headers["X"] != "one" {
		t.Fatal("queue retained caller map")
	}
	peeked.Message.Headers["X"] = "again"
	peeked, _ = q.Peek()
	if peeked.Message.Headers["X"] != "one" {
		t.Fatal("queue exposed internal map")
	}
}
