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
	"relaycore/internal/registry"
	"relaycore/internal/retry"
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
