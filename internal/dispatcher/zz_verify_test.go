package dispatcher

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"relaycore/internal/delivery"
	"relaycore/internal/model"
	"relaycore/internal/queue"
	"relaycore/internal/registry"
	"relaycore/internal/retry"
)

func TestVerifyRunReportsLostRetryWork(t *testing.T) {
	r := registry.New(); _ = r.Add(model.Endpoint{ID:"sink", URL:"https://sink", Topics:[]string{"*"}, Timeout:time.Second, MaxAttempts:3, MaxConcurrent:1, Enabled:true})
	q := queue.New()
	d, err := New(Options{Registry:r, Queue:q, Client:&delivery.Simulator{StatusCode:503}, MaxParallel:1, Retry:retry.Policy{BaseDelay:time.Millisecond, MaxDelay:time.Millisecond, Factor:1}})
	if err != nil { t.Fatal(err) }
	receipt, err := d.Submit(model.Message{ID:"m1", Topic:"x", Priority:model.PriorityNormal, CreatedAt:time.Now(), Payload:json.RawMessage(`{}`)})
	if err != nil { t.Fatal(err) }
	q.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second); defer cancel()
	if err := d.Run(ctx); !errors.Is(err, queue.ErrClosed) { t.Fatalf("Run error=%v", err) }
	record, _ := d.Store().Get(receipt.DeliveryIDs[0])
	if record.State == model.DeliveryQueued || d.Queue().Len() != 0 { t.Fatalf("lost retry state=%s queue=%d", record.State, d.Queue().Len()) }
}
