package dispatcher

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"relaycore/internal/delivery"
	"relaycore/internal/model"
	"relaycore/internal/queue"
	"relaycore/internal/registry"
	"relaycore/internal/store"
)

type verifyCountingClient struct{ calls atomic.Int32 }
func (c *verifyCountingClient) Deliver(context.Context, model.Endpoint, model.Message, int) (delivery.Result, error) { c.calls.Add(1); return delivery.Result{StatusCode:204}, nil }

func TestVerifyTerminalDeliveryCannotBeRedelivered(t *testing.T) {
	r := registry.New(); _ = r.Add(model.Endpoint{ID:"sink", URL:"https://sink", Topics:[]string{"*"}, Timeout:time.Second, MaxAttempts:1, MaxConcurrent:1, Enabled:true})
	s := store.New(10); q := queue.New(); c := &verifyCountingClient{}
	d, _ := New(Options{Registry:r, Store:s, Queue:q, Client:c})
	message := model.Message{ID:"m", Topic:"x", Priority:model.PriorityNormal, CreatedAt:time.Now(), Payload:json.RawMessage(`{}`)}
	terminal := model.Delivery{ID:"d", MessageID:"m", EndpointID:"sink", State:model.DeliverySucceeded, Attempts:[]model.Attempt{{Number:1}}, CreatedAt:time.Now(), UpdatedAt:time.Now()}
	s.SaveMessage(message); _ = s.Save(terminal); _ = q.Push(queue.Item{Message:message, EndpointID:"sink", DeliveryID:"d", ReadyAt:time.Now()})
	if _, err := d.ProcessOne(context.Background()); err != nil { t.Fatal(err) }
	got, _ := s.Get("d")
	if got.State != model.DeliverySucceeded || len(got.Attempts) != 1 || c.calls.Load() != 0 { t.Fatalf("state=%s attempts=%d calls=%d", got.State, len(got.Attempts), c.calls.Load()) }
}
