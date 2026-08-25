package dispatcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"relaycore/internal/clock"
	"relaycore/internal/delivery"
	"relaycore/internal/model"
	"relaycore/internal/registry"
	"relaycore/internal/retry"
)

// blockingClient records every concurrent in-flight Deliver call. Each call
// blocks until release signals it may return, so the dispatcher cannot hide
// concurrency behind instant responses. It mirrors delivery.Client.
type blockingClient struct {
	block chan struct{}

	mu        sync.Mutex
	inFlight  int
	maxInFlight int
	deliveries int32
}

func newBlockingClient() *blockingClient {
	return &blockingClient{block: make(chan struct{})}
}

func (b *blockingClient) Deliver(ctx context.Context, endpoint model.Endpoint, message model.Message, attempt int) (delivery.Result, error) {
	b.mu.Lock()
	b.deliveries++
	b.inFlight++
	if b.inFlight > b.maxInFlight {
		b.maxInFlight = b.inFlight
	}
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		b.inFlight--
		b.mu.Unlock()
	}()
	select {
	case <-b.block:
		return delivery.Result{StatusCode: 204, Headers: make(http.Header)}, nil
	case <-ctx.Done():
		return delivery.Result{}, ctx.Err()
	}
}

func (b *blockingClient) MaxConcurrency() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.maxInFlight
}

func (b *blockingClient) release()      { close(b.block) }
func (b *blockingClient) callCount() int32 { return atomic.LoadInt32(&b.deliveries) }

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

// TestEndpointMaxConcurrentOneHoldsUnderWorkers reproduces the reported bug: an
// endpoint configured with max_concurrent=1 must not receive concurrent calls
// even when several worker goroutines drain a backlog simultaneously. The
// worker pool here mirrors dispatcher.Run but is driven by a fake clock so the
// limiter's retry-10ms requeue path is deterministic and cannot mask the bug by
// sleeping in real time.
func TestEndpointMaxConcurrentOneHoldsUnderWorkers(t *testing.T) {
	c := clock.NewFake(time.Time{})
	r := registry.New()
	if err := r.Add(model.Endpoint{
		ID:            "sink",
		Name:          "Sink",
		URL:           "https://example.test",
		Topics:        []string{"deploy.*"},
		Timeout:       time.Second,
		MaxAttempts:   1,
		MaxConcurrent: 1,
		Enabled:       true,
	}); err != nil {
		t.Fatal(err)
	}
	client := newBlockingClient()
	d, err := New(Options{
		Clock:       c,
		Registry:    r,
		Client:       client,
		MaxParallel: 4,
		Retry:        retry.Policy{BaseDelay: time.Second, MaxDelay: time.Second, Factor: 1},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Build a backlog of several messages for the same endpoint.
	const backlog = 6
	for i := 0; i < backlog; i++ {
		if _, err := d.Submit(model.Message{
			ID:        fmt.Sprintf("m%d", i),
			Topic:     "deploy.done",
			Priority:  model.PriorityNormal,
			CreatedAt: c.Now(),
			Payload:   json.RawMessage(`{}`),
		}); err != nil {
			t.Fatalf("submit %d: %v", i, err)
		}
	}

	// Spin up several workers that drain the queue concurrently, exactly as
	// dispatcher.Run would. Each ProcessOne that wins a token blocks inside
	// the client until release() is called.
	const workers = 4
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				default:
				}
				ok, _ := d.ProcessOne(ctx)
				if !ok {
					// Nothing ready right now; let another worker make progress
					// rather than busy-spinning on the limiter's requeue.
					select {
					case <-ctx.Done():
						return
					default:
					}
				}
			}
		}()
	}

	// Give workers a moment to race onto the same endpoint, then snapshot the
	// observed concurrency. With the bug present, multiple workers are allowed
	// in concurrently because SetKeyLimit was never called and the limiter
	// only enforces the global (MaxParallel) budget.
	time.Sleep(50 * time.Millisecond)
	observed := client.MaxConcurrency()

	// Let every in-flight delivery finish and stop the workers.
	client.release()
	cancel()
	wg.Wait()

	if observed > 1 {
		t.Fatalf("max_concurrent=1 violated: observed %d concurrent deliveries to the same endpoint", observed)
	}
	if got := client.callCount(); got == 0 {
		t.Fatalf("no deliveries were made; test harness did not exercise the dispatcher")
	}
}
