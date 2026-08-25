package logbuf

import (
	"sort"
	"strings"
	"sync"
	"time"

	"relaycore/internal/clock"
)

type Level string

const (
	Debug Level = "debug"
	Info  Level = "info"
	Warn  Level = "warn"
	Error Level = "error"
)

type Entry struct {
	Sequence   uint64            `json:"sequence"`
	At         time.Time         `json:"at"`
	Level      Level             `json:"level"`
	Message    string            `json:"message"`
	DeliveryID string            `json:"delivery_id,omitempty"`
	EndpointID string            `json:"endpoint_id,omitempty"`
	Fields     map[string]string `json:"fields,omitempty"`
}

type Ring struct {
	mu      sync.Mutex
	clock   clock.Clock
	entries []Entry
	start   int
	count   int
	next    uint64
	evicted uint64
}

func New(capacity int, c clock.Clock) *Ring {
	if capacity < 1 {
		capacity = 1
	}
	if c == nil {
		c = clock.System()
	}
	return &Ring{clock: c, entries: make([]Entry, capacity)}
}

func (r *Ring) Append(entry Entry) Entry {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.next++
	entry.Sequence = r.next
	if entry.At.IsZero() {
		entry.At = r.clock.Now()
	}
	entry.Fields = copyFields(entry.Fields)
	index := (r.start + r.count) % len(r.entries)
	if r.count == len(r.entries) {
		index = r.start
		r.start = (r.start + 1) % len(r.entries)
		r.evicted++
	} else {
		r.count++
	}
	r.entries[index] = entry
	return entry
}

type Filter struct {
	Minimum    Level
	DeliveryID string
	EndpointID string
	Contains   string
}

func (r *Ring) Query(filter Filter) []Entry {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Entry, 0, r.count)
	for i := 0; i < r.count; i++ {
		entry := r.entries[(r.start+i)%len(r.entries)]
		if !match(entry, filter) {
			continue
		}
		entry.Fields = copyFields(entry.Fields)
		out = append(out, entry)
	}
	return out
}

func (r *Ring) Newest(filter Filter, limit int) []Entry {
	matched := r.Query(filter)
	sort.SliceStable(matched, func(i, j int) bool { return matched[i].Sequence > matched[j].Sequence })
	if limit > 0 && len(matched) > limit {
		matched = matched[:limit]
	}
	return matched
}

func (r *Ring) Len() int { r.mu.Lock(); defer r.mu.Unlock(); return r.count }

func (r *Ring) Evicted() uint64 { r.mu.Lock(); defer r.mu.Unlock(); return r.evicted }

func match(entry Entry, filter Filter) bool {
	if filter.Minimum != "" && rank(entry.Level) < rank(filter.Minimum) {
		return false
	}
	if filter.DeliveryID != "" && entry.DeliveryID != filter.DeliveryID {
		return false
	}
	if filter.EndpointID != "" && entry.EndpointID != filter.EndpointID {
		return false
	}
	return filter.Contains == "" || strings.Contains(strings.ToLower(entry.Message), strings.ToLower(filter.Contains))
}

func rank(level Level) int {
	switch level {
	case Error:
		return 4
	case Warn:
		return 3
	case Info:
		return 2
	default:
		return 1
	}
}

func copyFields(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}
