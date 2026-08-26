package dispatcher

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"relaycore/internal/dedupe"
	"relaycore/internal/model"
	"relaycore/internal/queue"
	"relaycore/internal/registry"
	"relaycore/internal/store"
)

func TestVerifyFailedSubmitIsAtomicAndRetryable(t *testing.T) {
	r := registry.New(); _ = r.Add(model.Endpoint{ID:"sink", URL:"https://sink", Topics:[]string{"*"}, Timeout:time.Second, MaxAttempts:1, MaxConcurrent:1, Enabled:true})
	q := queue.New(); q.Close()
	s := store.New(10)
	ded := dedupe.New(10, time.Minute, nil)
	d, err := New(Options{Registry:r, Queue:q, Store:s, Dedupe:ded})
	if err != nil { t.Fatal(err) }
	_, err = d.Submit(model.Message{ID:"m1", Topic:"x", Priority:model.PriorityNormal, CreatedAt:time.Now(), Payload:json.RawMessage(`{}`), IdempotencyKey:"retry-me"})
	if !errors.Is(err, queue.ErrClosed) { t.Fatalf("error=%v", err) }
	if stats := s.Stats(); stats.Messages != 0 || stats.Deliveries != 0 { t.Fatalf("partial store state=%+v", stats) }
	if ded.Len() != 0 { t.Fatalf("idempotency key remained reserved: %d", ded.Len()) }
}
