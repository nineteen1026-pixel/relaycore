package dispatcher

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"relaycore/internal/breaker"
	"relaycore/internal/delivery"
	"relaycore/internal/model"
	"relaycore/internal/registry"
)

type verifyContextClient struct{ calls atomic.Int32 }
func (c *verifyContextClient) Deliver(ctx context.Context, _ model.Endpoint, _ model.Message, _ int) (delivery.Result, error) {
	c.calls.Add(1)
	if err := ctx.Err(); err != nil { return delivery.Result{}, err }
	return delivery.Result{StatusCode: 204}, nil
}

func TestVerifyCancellationDoesNotBecomeEndpointFailure(t *testing.T) {
	r := registry.New(); _ = r.Add(model.Endpoint{ID:"sink", URL:"https://sink", Topics:[]string{"*"}, Timeout:time.Second, MaxAttempts:3, MaxConcurrent:1, Enabled:true})
	c := &verifyContextClient{}
	d, err := New(Options{Registry:r, Client:c, Breaker:breaker.Config{FailureThreshold:1, OpenFor:time.Hour}})
	if err != nil { t.Fatal(err) }
	ctx, cancel := context.WithCancel(context.Background()); cancel()
	first, err := d.Submit(model.Message{ID:"m1", Topic:"x", Priority:model.PriorityNormal, CreatedAt:time.Now(), Payload:json.RawMessage(`{}`)})
	if err != nil { t.Fatal(err) }
	if _, err := d.ProcessOne(ctx); err != nil { t.Fatal(err) }
	record, _ := d.Store().Get(first.DeliveryIDs[0])
	if record.State != model.DeliveryFailed || d.Queue().Len() != 0 { t.Fatalf("state=%s queue=%d", record.State, d.Queue().Len()) }
	if _, err := d.Submit(model.Message{ID:"m2", Topic:"x", Priority:model.PriorityNormal, CreatedAt:time.Now(), Payload:json.RawMessage(`{}`)}); err != nil { t.Fatal(err) }
	if _, err := d.ProcessOne(context.Background()); err != nil { t.Fatal(err) }
	if c.calls.Load() != 2 { t.Fatalf("healthy delivery did not reach client; calls=%d", c.calls.Load()) }
}
