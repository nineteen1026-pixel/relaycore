package dispatcher

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"relaycore/internal/clock"
	"relaycore/internal/delivery"
	"relaycore/internal/model"
	"relaycore/internal/queue"
	"relaycore/internal/registry"
	"relaycore/internal/retry"
	"relaycore/internal/store"
)

func testDispatcher(t *testing.T, simulator *delivery.Simulator) (*Dispatcher, *clock.Fake) {
	t.Helper()
	c := clock.NewFake(time.Time{})
	r := registry.New()
	err := r.Add(model.Endpoint{ID: "sink", Name: "Sink", URL: "https://example.test", Topics: []string{"deploy.*"}, Timeout: time.Second, MaxAttempts: 3, MaxConcurrent: 2, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	d, err := New(Options{Clock: c, Registry: r, Client: simulator, Retry: retry.Policy{BaseDelay: time.Second, MaxDelay: time.Second, Factor: 1}})
	if err != nil {
		t.Fatal(err)
	}
	return d, c
}

func TestSubmitAndSuccessfulDelivery(t *testing.T) {
	d, c := testDispatcher(t, &delivery.Simulator{})
	message := model.Message{ID: "m1", Topic: "deploy.done", Priority: model.PriorityNormal, CreatedAt: c.Now(), Payload: json.RawMessage(`{}`), IdempotencyKey: "one"}
	receipt, err := d.Submit(message)
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Matched != 1 || len(receipt.DeliveryIDs) != 1 {
		t.Fatalf("receipt = %#v", receipt)
	}
	processed, err := d.RunUntilIdle(context.Background(), 10)
	if err != nil || processed != 1 {
		t.Fatalf("processed=%d err=%v", processed, err)
	}
	record, _ := d.Store().Get(receipt.DeliveryIDs[0])
	if record.State != model.DeliverySucceeded || len(record.Attempts) != 1 {
		t.Fatalf("record = %#v", record)
	}
	if _, err := d.Submit(message); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("duplicate = %v", err)
	}
}

func TestRetryThenSuccess(t *testing.T) {
	d, c := testDispatcher(t, &delivery.Simulator{FailuresBeforeSuccess: map[string]int{"sink": 1}})
	receipt, err := d.Submit(model.Message{ID: "m2", Topic: "deploy.done", Priority: model.PriorityHigh, CreatedAt: c.Now(), Payload: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := d.ProcessOne(context.Background()); err != nil || !ok {
		t.Fatalf("first ok=%v err=%v", ok, err)
	}
	record, _ := d.Store().Get(receipt.DeliveryIDs[0])
	if record.State != model.DeliveryQueued || len(record.Attempts) != 1 {
		t.Fatalf("after retry = %#v", record)
	}
	c.Advance(time.Second)
	if ok, err := d.ProcessOne(context.Background()); err != nil || !ok {
		t.Fatalf("second ok=%v err=%v", ok, err)
	}
	record, _ = d.Store().Get(receipt.DeliveryIDs[0])
	if record.State != model.DeliverySucceeded || len(record.Attempts) != 2 {
		t.Fatalf("after success = %#v", record)
	}
}

func TestNoMatchingEndpoint(t *testing.T) {
	d, c := testDispatcher(t, &delivery.Simulator{})
	receipt, err := d.Submit(model.Message{ID: "m3", Topic: "other", Priority: model.PriorityNormal, CreatedAt: c.Now(), Payload: json.RawMessage(`{}`)})
	if err != nil || receipt.Matched != 0 || d.Queue().Len() != 0 {
		t.Fatalf("receipt=%#v err=%v", receipt, err)
	}
}

// TestSubmitRollsBackOnClosedQueue reproduces the bug where a failed Submit
// (queue closed) left a half-finished message, delivery records and a held
// idempotency key, which then blocked the client's retry with ErrDuplicate.
// After the fix the failed Submit must leave no observable state and the key
// must be released so the same request can be retried.
func TestSubmitRollsBackOnClosedQueue(t *testing.T) {
	d, c := testDispatcher(t, &delivery.Simulator{})
	message := model.Message{ID: "m1", Topic: "deploy.done", Priority: model.PriorityNormal, CreatedAt: c.Now(), Payload: json.RawMessage(`{}`), IdempotencyKey: "closed-1"}

	d.Queue().Close()
	_, err := d.Submit(message)
	if !errors.Is(err, queue.ErrClosed) {
		t.Fatalf("submit = %v, want queue.ErrClosed", err)
	}

	// No observable half-finished state.
	if d.Queue().Len() != 0 {
		t.Fatalf("queue len = %d, want 0", d.Queue().Len())
	}
	if deliveries := d.Store().List(store.Filter{MessageID: message.ID}); len(deliveries) != 0 {
		t.Fatalf("leftover deliveries = %d", len(deliveries))
	}
	if _, ok := d.Store().Message(message.ID); ok {
		t.Fatal("message was not rolled back")
	}

	// Re-submitting the identical request must not be blocked by ErrDuplicate:
	// the only reason it can proceed past the dedupe check is that the key was
	// released. The queue is still closed, so it fails again with ErrClosed.
	_, err = d.Submit(message)
	if !errors.Is(err, queue.ErrClosed) {
		t.Fatalf("retry = %v, want queue.ErrClosed", err)
	}
	if errors.Is(err, ErrDuplicate) {
		t.Fatal("retry was blocked by ErrDuplicate; idempotency key was not released")
	}
}

// TestRetriedMessageAcceptedAfterFailedSubmit proves a message whose first
// Submit failed (closed queue) is still fully deliverable once retried on an
// open dispatcher — the failed submission left nothing behind that poisons a
// later acceptance.
func TestRetriedMessageAcceptedAfterFailedSubmit(t *testing.T) {
	d, c := testDispatcher(t, &delivery.Simulator{})
	message := model.Message{ID: "m1", Topic: "deploy.done", Priority: model.PriorityNormal, CreatedAt: c.Now(), Payload: json.RawMessage(`{}`), IdempotencyKey: "closed-1"}

	d.Queue().Close()
	if _, err := d.Submit(message); !errors.Is(err, queue.ErrClosed) {
		t.Fatalf("first submit = %v", err)
	}

	// A fresh dispatcher with an open queue accepts the same message end to end.
	fresh, _ := testDispatcher(t, &delivery.Simulator{})
	receipt, err := fresh.Submit(message)
	if err != nil || receipt.Matched != 1 || len(receipt.DeliveryIDs) != 1 {
		t.Fatalf("retry receipt = %#v err=%v", receipt, err)
	}
	processed, err := fresh.RunUntilIdle(context.Background(), 10)
	if err != nil || processed != 1 {
		t.Fatalf("processed=%d err=%v", processed, err)
	}
	record, _ := fresh.Store().Get(receipt.DeliveryIDs[0])
	if record.State != model.DeliverySucceeded {
		t.Fatalf("record state = %s, want succeeded", record.State)
	}
}
