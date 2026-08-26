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
