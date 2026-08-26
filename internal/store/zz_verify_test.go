package store

import (
	"testing"
	"time"

	"relaycore/internal/model"
)

func TestVerifyEvictionReclaimsOrphanMessages(t *testing.T) {
	s := New(1); now := time.Now()
	s.SaveMessage(model.Message{ID:"m1", Payload:[]byte("one")})
	s.SaveMessage(model.Message{ID:"m2", Payload:[]byte("two")})
	if err := s.Save(model.Delivery{ID:"d1", MessageID:"m1", EndpointID:"e", State:model.DeliverySucceeded, CreatedAt:now}); err != nil { t.Fatal(err) }
	if err := s.Save(model.Delivery{ID:"d2", MessageID:"m2", EndpointID:"e", State:model.DeliverySucceeded, CreatedAt:now}); err != nil { t.Fatal(err) }
	if _, ok := s.Message("m1"); ok { t.Fatal("orphan message survived delivery eviction") }
	if _, ok := s.Message("m2"); !ok { t.Fatal("live message was removed") }

	shared := New(1); shared.SaveMessage(model.Message{ID:"m", Payload:[]byte("shared")})
	_ = shared.Save(model.Delivery{ID:"a", MessageID:"m", EndpointID:"e", State:model.DeliverySucceeded, CreatedAt:now})
	_ = shared.Save(model.Delivery{ID:"b", MessageID:"m", EndpointID:"e", State:model.DeliverySucceeded, CreatedAt:now})
	if _, ok := shared.Message("m"); !ok { t.Fatal("message still referenced by another delivery was removed") }
}
