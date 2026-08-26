package dispatcher

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"relaycore/internal/delivery"
	"relaycore/internal/model"
	"relaycore/internal/registry"
	"relaycore/internal/store"
)

func TestVerifyStoreEvictionCannotOrphanQueuedDeliveries(t *testing.T) {
	r := registry.New(); _ = r.Add(model.Endpoint{ID:"sink", URL:"https://sink", Topics:[]string{"*"}, Timeout:time.Second, MaxAttempts:1, MaxConcurrent:1, Enabled:true})
	s := store.New(1)
	d, _ := New(Options{Registry:r, Store:s, Client:&delivery.Simulator{}})
	first, _ := d.Submit(model.Message{ID:"m1", Topic:"x", Priority:model.PriorityNormal, CreatedAt:time.Now(), Payload:json.RawMessage(`{}`)})
	second, _ := d.Submit(model.Message{ID:"m2", Topic:"x", Priority:model.PriorityNormal, CreatedAt:time.Now(), Payload:json.RawMessage(`{}`)})
	if _, ok := s.Get(first.DeliveryIDs[0]); !ok { t.Fatal("first queued delivery was evicted") }
	if _, ok := s.Get(second.DeliveryIDs[0]); !ok { t.Fatal("second queued delivery is missing") }
	if _, err := d.ProcessOne(context.Background()); err != nil { t.Fatalf("queued work became orphaned: %v", err) }
}
