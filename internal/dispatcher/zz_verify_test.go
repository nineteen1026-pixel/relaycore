package dispatcher

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"relaycore/internal/breaker"
	"relaycore/internal/delivery"
	"relaycore/internal/model"
	"relaycore/internal/registry"
)

type verifyEndpointLifecycleClient struct{ healthyCalls atomic.Int32 }
func (c *verifyEndpointLifecycleClient) Deliver(_ context.Context, endpoint model.Endpoint, _ model.Message, _ int) (delivery.Result, error) {
	if endpoint.URL == "https://bad" { return delivery.Result{}, errors.New("down") }
	c.healthyCalls.Add(1); return delivery.Result{StatusCode:204}, nil
}

func TestVerifyRecreatedEndpointGetsFreshBreaker(t *testing.T) {
	r := registry.New(); _ = r.Add(model.Endpoint{ID:"sink", URL:"https://bad", Topics:[]string{"*"}, Timeout:time.Second, MaxAttempts:1, MaxConcurrent:1, Enabled:true})
	c := &verifyEndpointLifecycleClient{}
	d, _ := New(Options{Registry:r, Client:c, Breaker:breaker.Config{FailureThreshold:1, OpenFor:time.Hour}})
	_, _ = d.Submit(model.Message{ID:"m1", Topic:"x", Priority:model.PriorityNormal, CreatedAt:time.Now(), Payload:json.RawMessage(`{}`)})
	_, _ = d.ProcessOne(context.Background())
	r.Remove("sink"); _ = r.Add(model.Endpoint{ID:"sink", URL:"https://healthy", Topics:[]string{"*"}, Timeout:time.Second, MaxAttempts:1, MaxConcurrent:1, Enabled:true})
	receipt, err := d.Submit(model.Message{ID:"m2", Topic:"x", Priority:model.PriorityNormal, CreatedAt:time.Now(), Payload:json.RawMessage(`{}`)})
	if err != nil { t.Fatal(err) }
	_, _ = d.ProcessOne(context.Background())
	record, _ := d.Store().Get(receipt.DeliveryIDs[0])
	if c.healthyCalls.Load() != 1 || record.State != model.DeliverySucceeded { t.Fatalf("calls=%d state=%s", c.healthyCalls.Load(), record.State) }
}
