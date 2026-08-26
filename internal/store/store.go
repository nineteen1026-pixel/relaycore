package store

import (
	"errors"
	"sort"
	"sync"

	"relaycore/internal/model"
)

var ErrNotFound = errors.New("store: delivery not found")

type Memory struct {
	mu         sync.RWMutex
	capacity   int
	deliveries map[string]model.Delivery
	order      []string
	messages   map[string]model.Message
	saves      uint64
	evicted    uint64
}

func New(capacity int) *Memory {
	if capacity < 1 {
		capacity = 1
	}
	return &Memory{capacity: capacity, deliveries: make(map[string]model.Delivery), messages: make(map[string]model.Message)}
}

func (m *Memory) SaveMessage(message model.Message) {
	m.mu.Lock()
	m.messages[message.ID] = message.Clone()
	m.mu.Unlock()
}

func (m *Memory) DeleteMessage(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.messageReferencedLocked(id) {
		return false
	}
	if _, ok := m.messages[id]; !ok {
		return false
	}
	delete(m.messages, id)
	return true
}

func (m *Memory) Message(id string) (model.Message, bool) {
	m.mu.RLock()
	message, ok := m.messages[id]
	m.mu.RUnlock()
	return message.Clone(), ok
}

func (m *Memory) Save(delivery model.Delivery) error {
	if delivery.ID == "" || delivery.MessageID == "" || delivery.EndpointID == "" {
		return errors.New("store: delivery identity is incomplete")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.deliveries[delivery.ID]; !exists {
		m.order = append(m.order, delivery.ID)
	}
	m.deliveries[delivery.ID] = delivery.Clone()
	m.saves++
	for len(m.deliveries) > m.capacity {
		index := m.oldestTerminalLocked()
		if index < 0 {
			break
		}
		m.deleteDeliveryAtLocked(index)
		m.evicted++
	}
	return nil
}

// reclaimMessageIfUnreferenced deletes the payload for messageID when no
// surviving delivery references it. It must be called after a delivery is
// removed so that message retention tracks delivery retention. A message that
// another delivery still depends on is never deleted.
func (m *Memory) reclaimMessageIfUnreferenced(messageID string) {
	if messageID == "" {
		return
	}
	if m.messageReferencedLocked(messageID) {
		return
	}
	delete(m.messages, messageID)
}

func (m *Memory) Update(id string, mutate func(*model.Delivery) error) (model.Delivery, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delivery, ok := m.deliveries[id]
	if !ok {
		return model.Delivery{}, ErrNotFound
	}
	copy := delivery.Clone()
	if mutate != nil {
		if err := mutate(&copy); err != nil {
			return model.Delivery{}, err
		}
	}
	m.deliveries[id] = copy.Clone()
	m.saves++
	return copy, nil
}

func (m *Memory) Get(id string) (model.Delivery, bool) {
	m.mu.RLock()
	delivery, ok := m.deliveries[id]
	m.mu.RUnlock()
	return delivery.Clone(), ok
}

type Filter struct {
	State      model.DeliveryState
	EndpointID string
	MessageID  string
}

func (m *Memory) List(filter Filter) []model.Delivery {
	m.mu.RLock()
	out := make([]model.Delivery, 0, len(m.deliveries))
	for _, id := range m.order {
		delivery := m.deliveries[id]
		if filter.State != "" && delivery.State != filter.State {
			continue
		}
		if filter.EndpointID != "" && delivery.EndpointID != filter.EndpointID {
			continue
		}
		if filter.MessageID != "" && delivery.MessageID != filter.MessageID {
			continue
		}
		out = append(out, delivery.Clone())
	}
	m.mu.RUnlock()
	sort.SliceStable(out, func(i, j int) bool { return out[i].CreatedAt.After(out[j].CreatedAt) })
	return out
}

func (m *Memory) Delete(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.deliveries[id]; !exists {
		return false
	}
	for i, current := range m.order {
		if current == id {
			m.deleteDeliveryAtLocked(i)
			break
		}
	}
	return true
}

func (m *Memory) oldestTerminalLocked() int {
	for i, id := range m.order {
		if m.deliveries[id].State.Terminal() {
			return i
		}
	}
	return -1
}

// deleteDeliveryAtLocked removes the delivery at index from both the
// deliveries map and the order slice, then reclaims the message payload it
// referenced when no other surviving delivery still depends on it. This keeps
// message retention consistent with delivery retention so an evicted
// delivery's payload is collected instead of leaking, while a message shared
// with a still-live delivery is preserved.
func (m *Memory) deleteDeliveryAtLocked(index int) {
	id := m.order[index]
	messageID := m.deliveries[id].MessageID
	delete(m.deliveries, id)
	m.order = append(m.order[:index], m.order[index+1:]...)
	m.reclaimMessageIfUnreferenced(messageID)
}

func (m *Memory) messageReferencedLocked(messageID string) bool {
	for _, delivery := range m.deliveries {
		if delivery.MessageID == messageID {
			return true
		}
	}
	return false
}

type Stats struct {
	Deliveries int    `json:"deliveries"`
	Messages   int    `json:"messages"`
	Saves      uint64 `json:"saves"`
	Evicted    uint64 `json:"evicted"`
}

func (m *Memory) Stats() Stats {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return Stats{Deliveries: len(m.deliveries), Messages: len(m.messages), Saves: m.saves, Evicted: m.evicted}
}
