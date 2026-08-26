package queue

import (
	"errors"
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

func TestClosedPushReturnsErrClosed(t *testing.T) {
	q := New()
	q.Close()
	if err := q.Push(Item{DeliveryID: "x", ReadyAt: time.Now()}); !errors.Is(err, ErrClosed) {
		t.Fatalf("push on closed queue = %v, want ErrClosed", err)
	}
	if q.Len() != 0 {
		t.Fatalf("closed queue accepted an item; len = %d", q.Len())
	}
}

func TestRemoveByID(t *testing.T) {
	q := New()
	now := time.Now()
	if err := q.Push(Item{DeliveryID: "x", ReadyAt: now}); err != nil {
		t.Fatal(err)
	}
	if err := q.Push(Item{DeliveryID: "y", ReadyAt: now}); err != nil {
		t.Fatal(err)
	}
	if q.Len() != 2 {
		t.Fatalf("len = %d, want 2", q.Len())
	}
	if ok := q.Remove("x"); !ok || q.Len() != 1 {
		t.Fatalf("remove x = %v, len = %d", ok, q.Len())
	}
	if ok := q.Remove("x"); ok {
		t.Fatal("removing an absent id reported success")
	}
	if ok := q.Remove("missing"); ok {
		t.Fatal("removing a never-queued id reported success")
	}
	peeked, _ := q.Peek()
	if peeked.DeliveryID != "y" {
		t.Fatalf("peek = %v, want y", peeked.DeliveryID)
	}
}
