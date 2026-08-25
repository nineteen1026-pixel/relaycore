package dispatcher

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"relaycore/internal/breaker"
	"relaycore/internal/clock"
	"relaycore/internal/dedupe"
	"relaycore/internal/delivery"
	"relaycore/internal/event"
	"relaycore/internal/idgen"
	"relaycore/internal/limits"
	"relaycore/internal/logbuf"
	"relaycore/internal/matcher"
	"relaycore/internal/metrics"
	"relaycore/internal/model"
	"relaycore/internal/queue"
	"relaycore/internal/registry"
	"relaycore/internal/retry"
	"relaycore/internal/store"
	"relaycore/internal/validate"
)

var ErrDuplicate = errors.New("dispatcher: duplicate idempotency key")

type Options struct {
	Clock       clock.Clock
	Registry    *registry.Registry
	Store       *store.Memory
	Queue       *queue.Queue
	Dedupe      *dedupe.Cache
	Limiter     *limits.Limiter
	Client      delivery.Client
	Events      *event.Bus
	Logs        *logbuf.Ring
	Metrics     *metrics.Registry
	Retry       retry.Policy
	Breaker     breaker.Config
	MaxParallel int
}

type Dispatcher struct {
	clock      clock.Clock
	registry   *registry.Registry
	store      *store.Memory
	queue      *queue.Queue
	dedupe     *dedupe.Cache
	limiter    *limits.Limiter
	client     delivery.Client
	events     *event.Bus
	logs       *logbuf.Ring
	metrics    *metrics.Registry
	retry      retry.Policy
	breakerCfg breaker.Config
	id         *idgen.Generator
	mu         sync.Mutex
	breakers   map[string]*breaker.Breaker
	breakerIDs map[string]string
	parallel   int
}

func New(options Options) (*Dispatcher, error) {
	if options.Clock == nil {
		options.Clock = clock.System()
	}
	if options.Registry == nil {
		options.Registry = registry.New()
	}
	if options.Store == nil {
		options.Store = store.New(5000)
	}
	if options.Queue == nil {
		options.Queue = queue.New()
	}
	if options.Dedupe == nil {
		options.Dedupe = dedupe.New(10000, 30*time.Minute, options.Clock)
	}
	if options.MaxParallel < 1 {
		options.MaxParallel = 8
	}
	if options.Limiter == nil {
		options.Limiter = limits.MustNew(options.MaxParallel)
	}
	if options.Client == nil {
		options.Client = delivery.NewHTTP(nil)
	}
	if options.Events == nil {
		options.Events = event.New(options.Clock, 64)
	}
	if options.Logs == nil {
		options.Logs = logbuf.New(1000, options.Clock)
	}
	if options.Metrics == nil {
		options.Metrics = metrics.New()
	}
	return &Dispatcher{clock: options.Clock, registry: options.Registry, store: options.Store, queue: options.Queue, dedupe: options.Dedupe, limiter: options.Limiter, client: options.Client, events: options.Events, logs: options.Logs, metrics: options.Metrics, retry: options.Retry.Normalize(), breakerCfg: options.Breaker, id: idgen.New("delivery", options.Clock), breakers: make(map[string]*breaker.Breaker), breakerIDs: make(map[string]string), parallel: options.MaxParallel}, nil
}

type Receipt struct {
	MessageID   string   `json:"message_id"`
	DeliveryIDs []string `json:"delivery_ids"`
	Matched     int      `json:"matched"`
}

func (d *Dispatcher) Submit(message model.Message) (Receipt, error) {
	now := d.clock.Now()
	if message.CreatedAt.IsZero() {
		message.CreatedAt = now
	}
	if message.Priority == 0 {
		message.Priority = model.PriorityNormal
	}
	if err := validate.Message(message, now); err != nil {
		return Receipt{}, err
	}
	if message.IdempotencyKey != "" && d.dedupe.Seen(message.IdempotencyKey) {
		_ = d.metrics.Add("messages_duplicate", 1)
		return Receipt{}, ErrDuplicate
	}
	selected := matcher.Select(d.registry.List(), message)
	d.store.SaveMessage(message)
	receipt := Receipt{MessageID: message.ID, Matched: len(selected)}
	for _, endpoint := range selected {
		deliveryID := d.id.Next()
		record := model.Delivery{ID: deliveryID, MessageID: message.ID, EndpointID: endpoint.ID, State: model.DeliveryQueued, CreatedAt: now, UpdatedAt: now}
		if err := d.store.Save(record); err != nil {
			d.abortSubmit(message, receipt.DeliveryIDs, deliveryID)
			return Receipt{}, err
		}
		ready := message.DeliverAfter
		if ready.IsZero() || ready.Before(now) {
			ready = now
		}
		if err := d.queue.Push(queue.Item{Message: message, EndpointID: endpoint.ID, DeliveryID: deliveryID, ReadyAt: ready}); err != nil {
			d.abortSubmit(message, receipt.DeliveryIDs, deliveryID)
			return Receipt{}, err
		}
		receipt.DeliveryIDs = append(receipt.DeliveryIDs, deliveryID)
		d.events.Publish(event.Event{Kind: event.DeliveryQueued, MessageID: message.ID, DeliveryID: deliveryID, Fields: map[string]string{"endpoint": endpoint.ID}})
	}
	d.events.Publish(event.Event{Kind: event.MessageAccepted, MessageID: message.ID, Fields: map[string]string{"matched": fmt.Sprint(len(selected))}})
	d.logs.Append(logbuf.Entry{Level: logbuf.Info, Message: "message accepted", Fields: map[string]string{"message_id": message.ID, "matched": fmt.Sprint(len(selected))}})
	_ = d.metrics.Add("messages_accepted", 1)
	_ = d.metrics.Add("deliveries_queued", int64(len(selected)))
	return receipt, nil
}

func (d *Dispatcher) ProcessOne(ctx context.Context) (bool, error) {
	item, ok := d.queue.PopReady(d.clock.Now())
	if !ok {
		return false, nil
	}
	endpoint, exists := d.registry.Get(item.EndpointID)
	if !exists || !endpoint.Enabled {
		return true, d.discard(item, "endpoint unavailable")
	}
	if current, ok := d.store.Get(item.DeliveryID); ok && current.State.Terminal() {
		return true, nil
	}
	cb := d.breakerFor(endpoint)
	if err := cb.Allow(); err != nil {
		item.ReadyAt = d.clock.Now().Add(time.Second)
		_ = d.queue.Push(item)
		_ = d.metrics.Add("deliveries_deferred_breaker", 1)
		return true, nil
	}
	if err := d.limiter.SetKeyLimit(endpoint.ID, endpoint.MaxConcurrent); err != nil {
		return true, err
	}
	if err := d.limiter.TryAcquire(endpoint.ID); err != nil {
		item.ReadyAt = d.clock.Now().Add(10 * time.Millisecond)
		_ = d.queue.Push(item)
		return true, nil
	}
	defer d.limiter.Release(endpoint.ID)
	record, err := d.store.Update(item.DeliveryID, func(current *model.Delivery) error {
		current.State = model.DeliveryRunning
		current.UpdatedAt = d.clock.Now()
		return nil
	})
	if err != nil {
		return true, err
	}
	attempt := len(record.Attempts) + 1
	started := d.clock.Now()
	d.events.Publish(event.Event{Kind: event.DeliveryStarted, MessageID: item.Message.ID, DeliveryID: item.DeliveryID})
	result, deliverErr := d.client.Deliver(ctx, endpoint, item.Message, attempt)
	duration := d.clock.Now().Sub(started)
	if duration < 0 {
		duration = 0
	}
	attemptRecord := model.Attempt{Number: attempt, StartedAt: started, Duration: duration, StatusCode: result.StatusCode}
	if deliverErr != nil {
		attemptRecord.Error = deliverErr.Error()
	}
	_ = d.metrics.Observe("delivery_duration_ms", float64(duration)/float64(time.Millisecond))
	if deliverErr == nil && result.Successful() {
		cb.Success()
		_, err = d.store.Update(item.DeliveryID, func(current *model.Delivery) error {
			current.State = model.DeliverySucceeded
			current.Attempts = append(current.Attempts, attemptRecord)
			current.UpdatedAt = d.clock.Now()
			current.LastError = ""
			return nil
		})
		d.finishEvent(item, "succeeded")
		_ = d.metrics.Add("deliveries_succeeded", 1)
		return true, err
	}
	lastError := fmt.Sprintf("endpoint returned status %d", result.StatusCode)
	if deliverErr != nil {
		lastError = deliverErr.Error()
	}
	if errors.Is(deliverErr, context.Canceled) || errors.Is(deliverErr, context.DeadlineExceeded) {
		_, err = d.store.Update(item.DeliveryID, func(current *model.Delivery) error {
			current.State = model.DeliveryFailed
			current.Attempts = append(current.Attempts, attemptRecord)
			current.UpdatedAt = d.clock.Now()
			current.LastError = lastError
			return nil
		})
		d.finishEvent(item, "failed")
		return true, err
	}
	cb.Failure()
	if attempt < endpoint.MaxAttempts && retry.Retryable(result.StatusCode, deliverErr) {
		delay := d.retry.Delay(attempt, uint64(len(item.Message.ID)+len(endpoint.ID)))
		next := d.clock.Now().Add(delay)
		_, err = d.store.Update(item.DeliveryID, func(current *model.Delivery) error {
			current.State = model.DeliveryQueued
			current.Attempts = append(current.Attempts, attemptRecord)
			current.UpdatedAt = d.clock.Now()
			current.NextTryAt = next
			current.LastError = lastError
			return nil
		})
		item.ReadyAt = next
		if pushErr := d.queue.Push(item); pushErr != nil {
			_, _ = d.store.Update(item.DeliveryID, func(current *model.Delivery) error {
				current.State = model.DeliveryFailed
				current.LastError = pushErr.Error()
				return nil
			})
			return true, pushErr
		}
		d.events.Publish(event.Event{Kind: event.DeliveryRetried, MessageID: item.Message.ID, DeliveryID: item.DeliveryID, Fields: map[string]string{"attempt": fmt.Sprint(attempt)}})
		_ = d.metrics.Add("deliveries_retried", 1)
		return true, err
	}
	_, err = d.store.Update(item.DeliveryID, func(current *model.Delivery) error {
		current.State = model.DeliveryFailed
		current.Attempts = append(current.Attempts, attemptRecord)
		current.UpdatedAt = d.clock.Now()
		current.LastError = lastError
		return nil
	})
	d.finishEvent(item, "failed")
	_ = d.metrics.Add("deliveries_failed", 1)
	return true, err
}

func (d *Dispatcher) RunUntilIdle(ctx context.Context, limit int) (int, error) {
	if limit < 1 {
		limit = 10000
	}
	processed := 0
	for processed < limit {
		ok, err := d.ProcessOne(ctx)
		if err != nil {
			return processed, err
		}
		if !ok {
			return processed, nil
		}
		processed++
	}
	return processed, errors.New("dispatcher: processing limit reached")
}

func (d *Dispatcher) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	workers := d.parallel
	var wg sync.WaitGroup
	errCh := make(chan error, 1)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ticker := time.NewTicker(20 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-runCtx.Done():
					return
				case <-ticker.C:
					if _, err := d.ProcessOne(runCtx); err != nil {
						select {
						case errCh <- err:
						default:
						}
						cancel()
						return
					}
				}
			}
		}()
	}
	var result error
	select {
	case result = <-errCh:
	case <-ctx.Done():
		result = ctx.Err()
	}
	cancel()
	wg.Wait()
	return result
}

func (d *Dispatcher) discard(item queue.Item, reason string) error {
	_, err := d.store.Update(item.DeliveryID, func(current *model.Delivery) error {
		current.State = model.DeliveryDiscarded
		current.UpdatedAt = d.clock.Now()
		current.LastError = reason
		return nil
	})
	d.finishEvent(item, "discarded")
	return err
}

func (d *Dispatcher) finishEvent(item queue.Item, state string) {
	d.events.Publish(event.Event{Kind: event.DeliveryFinished, MessageID: item.Message.ID, DeliveryID: item.DeliveryID, Fields: map[string]string{"state": state}})
	d.logs.Append(logbuf.Entry{Level: logbuf.Info, Message: "delivery " + state, DeliveryID: item.DeliveryID, EndpointID: item.EndpointID})
}

// abortSubmit reverses the side effects of a partially-completed Submit so a
// failed submission leaves no observable message, delivery, queue item, or
// held idempotency key — letting the client retry freely. committed holds the
// delivery IDs that were already saved and queued before the failure; current
// is the delivery ID whose Save or Push just failed (saved to the store but
// never queued, or never persisted at all). Every operation is a no-op when
// the target is already absent, so the helper is safe to call from either
// failure branch. All delivery deletes run before DeleteMessage because the
// store refuses to drop a message while any delivery still references it.
func (d *Dispatcher) abortSubmit(message model.Message, committed []string, current string) {
	if current != "" {
		d.queue.Remove(current)
		d.store.Delete(current)
	}
	for _, id := range committed {
		d.queue.Remove(id)
		d.store.Delete(id)
	}
	d.store.DeleteMessage(message.ID)
	if message.IdempotencyKey != "" {
		d.dedupe.Forget(message.IdempotencyKey)
	}
}

func (d *Dispatcher) breakerFor(endpoint model.Endpoint) *breaker.Breaker {
	d.mu.Lock()
	defer d.mu.Unlock()
	identity := fmt.Sprintf("%s|%s|%d|%d", endpoint.URL, endpoint.Secret, endpoint.MaxAttempts, endpoint.Timeout)
	if d.breakers[endpoint.ID] == nil || d.breakerIDs[endpoint.ID] != identity {
		d.breakers[endpoint.ID] = breaker.New(d.breakerCfg, d.clock)
		d.breakerIDs[endpoint.ID] = identity
	}
	return d.breakers[endpoint.ID]
}

func (d *Dispatcher) Registry() *registry.Registry { return d.registry }
func (d *Dispatcher) Store() *store.Memory         { return d.store }
func (d *Dispatcher) Queue() *queue.Queue          { return d.queue }
func (d *Dispatcher) Events() *event.Bus           { return d.events }
func (d *Dispatcher) Logs() *logbuf.Ring           { return d.logs }
func (d *Dispatcher) Metrics() *metrics.Registry   { return d.metrics }
func (d *Dispatcher) Limiter() *limits.Limiter     { return d.limiter }
