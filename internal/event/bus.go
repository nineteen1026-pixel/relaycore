package event

import (
	"errors"
	"sort"
	"sync"
	"time"

	"relaycore/internal/clock"
)

type Kind string

const (
	MessageAccepted  Kind = "message.accepted"
	DeliveryQueued   Kind = "delivery.queued"
	DeliveryStarted  Kind = "delivery.started"
	DeliveryRetried  Kind = "delivery.retried"
	DeliveryFinished Kind = "delivery.finished"
	EndpointChanged  Kind = "endpoint.changed"
)

type Event struct {
	Sequence   uint64            `json:"sequence"`
	Kind       Kind              `json:"kind"`
	At         time.Time         `json:"at"`
	MessageID  string            `json:"message_id,omitempty"`
	DeliveryID string            `json:"delivery_id,omitempty"`
	Fields     map[string]string `json:"fields,omitempty"`
}

func (e Event) Clone() Event {
	out := e
	if e.Fields != nil {
		out.Fields = make(map[string]string, len(e.Fields))
		for key, value := range e.Fields {
			out.Fields[key] = value
		}
	}
	return out
}

type subscriber struct {
	id      string
	channel chan Event
	dropped uint64
}

type Bus struct {
	mu          sync.Mutex
	clock       clock.Clock
	buffer      int
	sequence    uint64
	published   uint64
	dropped     uint64
	subscribers map[string]*subscriber
}

func New(c clock.Clock, buffer int) *Bus {
	if c == nil {
		c = clock.System()
	}
	if buffer < 1 {
		buffer = 1
	}
	return &Bus{clock: c, buffer: buffer, subscribers: make(map[string]*subscriber)}
}

func (b *Bus) Subscribe(id string) (<-chan Event, error) {
	if id == "" {
		return nil, errors.New("event: subscriber id is required")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.subscribers[id]; exists {
		return nil, errors.New("event: subscriber already exists")
	}
	s := &subscriber{id: id, channel: make(chan Event, b.buffer)}
	b.subscribers[id] = s
	return s.channel, nil
}

func (b *Bus) Unsubscribe(id string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.subscribers[id]
	if s == nil {
		return false
	}
	delete(b.subscribers, id)
	close(s.channel)
	return true
}

func (b *Bus) Publish(event Event) Event {
	b.mu.Lock()
	b.sequence++
	event.Sequence = b.sequence
	if event.At.IsZero() {
		event.At = b.clock.Now()
	}
	b.published++
	for _, s := range b.subscribers {
		select {
		case s.channel <- event.Clone():
		default:
			s.dropped++
			b.dropped++
		}
	}
	b.mu.Unlock()
	return event
}

type SubscriberStats struct {
	ID      string `json:"id"`
	Pending int    `json:"pending"`
	Dropped uint64 `json:"dropped"`
}

type Stats struct {
	Sequence    uint64            `json:"sequence"`
	Published   uint64            `json:"published"`
	Dropped     uint64            `json:"dropped"`
	Subscribers []SubscriberStats `json:"subscribers"`
}

func (b *Bus) Stats() Stats {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := Stats{Sequence: b.sequence, Published: b.published, Dropped: b.dropped}
	for _, s := range b.subscribers {
		out.Subscribers = append(out.Subscribers, SubscriberStats{ID: s.id, Pending: len(s.channel), Dropped: s.dropped})
	}
	sort.Slice(out.Subscribers, func(i, j int) bool { return out.Subscribers[i].ID < out.Subscribers[j].ID })
	return out
}
