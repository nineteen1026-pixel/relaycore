package dispatcher

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"relaycore/internal/delivery"
	"relaycore/internal/model"
	"relaycore/internal/registry"
)

type verifyBlockingClient struct {
	mu sync.Mutex
	active, maximum int
	started chan struct{}
	release chan struct{}
}

func (c *verifyBlockingClient) Deliver(context.Context, model.Endpoint, model.Message, int) (delivery.Result, error) {
	c.mu.Lock()
	c.active++
	if c.active > c.maximum { c.maximum = c.active }
	c.mu.Unlock()
	c.started <- struct{}{}
	<-c.release
	c.mu.Lock(); c.active--; c.mu.Unlock()
	return delivery.Result{StatusCode: 204}, nil
}

func TestVerifyEndpointMaxConcurrentIsEnforced(t *testing.T) {
	r := registry.New()
	if err := r.Add(model.Endpoint{ID: "sink", URL: "https://sink", Topics: []string{"*"}, Timeout: time.Second, MaxAttempts: 1, MaxConcurrent: 1, Enabled: true}); err != nil { t.Fatal(err) }
	c := &verifyBlockingClient{started: make(chan struct{}, 2), release: make(chan struct{})}
	d, err := New(Options{Registry: r, Client: c, MaxParallel: 4})
	if err != nil { t.Fatal(err) }
	for _, id := range []string{"m1", "m2"} {
		if _, err := d.Submit(model.Message{ID: id, Topic: "x", Priority: model.PriorityNormal, CreatedAt: time.Now(), Payload: json.RawMessage(`{}`)}); err != nil { t.Fatal(err) }
	}
	done := make(chan error, 2)
	go func() { _, err := d.ProcessOne(context.Background()); done <- err }()
	<-c.started
	go func() { _, err := d.ProcessOne(context.Background()); done <- err }()
	select {
	case <-c.started: t.Fatal("second delivery entered the client while max_concurrent=1")
	case <-time.After(40 * time.Millisecond):
	}
	if got := d.Limiter().Stats().PerKey["sink"]; got != 1 { t.Fatalf("per-key limit=%d", got) }
	close(c.release)
	for i := 0; i < 2; i++ { if err := <-done; err != nil { t.Fatal(err) } }
	c.mu.Lock(); maximum := c.maximum; c.mu.Unlock()
	if maximum != 1 { t.Fatalf("maximum concurrency=%d", maximum) }
}
