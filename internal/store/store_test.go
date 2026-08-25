package store

import (
	"testing"
	"time"

	"relaycore/internal/model"
)

func TestSaveUpdateAndEvict(t *testing.T) {
	s := New(2)
	now := time.Now()
	for _, id := range []string{"a", "b", "c"} {
		if err := s.Save(model.Delivery{ID: id, MessageID: "m", EndpointID: "e", State: model.DeliverySucceeded, CreatedAt: now}); err != nil {
			t.Fatal(err)
		}
	}
	if _, ok := s.Get("a"); ok {
		t.Fatal("oldest item not evicted")
	}
	updated, err := s.Update("b", func(d *model.Delivery) error {
		d.State = model.DeliverySucceeded
		d.Attempts = append(d.Attempts, model.Attempt{Number: 1})
		return nil
	})
	if err != nil || updated.State != model.DeliverySucceeded {
		t.Fatalf("updated=%#v err=%v", updated, err)
	}
	updated.Attempts[0].Number = 99
	got, _ := s.Get("b")
	if got.Attempts[0].Number != 1 {
		t.Fatal("attempt mutation leaked")
	}
}

func TestMessageCopies(t *testing.T) {
	s := New(1)
	message := model.Message{ID: "m", Headers: map[string]string{"X": "one"}}
	s.SaveMessage(message)
	message.Headers["X"] = "changed"
	got, _ := s.Message("m")
	if got.Headers["X"] != "one" {
		t.Fatal("message map leaked")
	}
}

func TestDeleteMessageGatedByDeliveries(t *testing.T) {
	s := New(4)
	now := time.Now()
	s.SaveMessage(model.Message{ID: "m"})
	if err := s.Save(model.Delivery{ID: "d1", MessageID: "m", EndpointID: "e", State: model.DeliveryQueued, CreatedAt: now}); err != nil {
		t.Fatal(err)
	}

	// The message cannot be dropped while a delivery still references it.
	if s.DeleteMessage("m") {
		t.Fatal("DeleteMessage succeeded while a delivery still referenced it")
	}
	if _, ok := s.Message("m"); !ok {
		t.Fatal("message was removed while still referenced")
	}

	// Removing the last referencing delivery drops the message too (the store
	// cascades), and the explicit DeleteMessage call is an idempotent no-op.
	if !s.Delete("d1") {
		t.Fatal("Delete(d1) reported failure")
	}
	if s.DeleteMessage("m") {
		t.Fatal("DeleteMessage reported success for an already-absent message")
	}
	if _, ok := s.Message("m"); ok {
		t.Fatal("message survived after all deliveries were removed")
	}
}
