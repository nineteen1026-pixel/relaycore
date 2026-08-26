package model

import (
	"encoding/json"
	"sort"
	"time"
)

type Priority int

const (
	PriorityLow Priority = iota + 1
	PriorityNormal
	PriorityHigh
	PriorityCritical
)

func (p Priority) Valid() bool { return p >= PriorityLow && p <= PriorityCritical }

type Message struct {
	ID             string            `json:"id"`
	Topic          string            `json:"topic"`
	Key            string            `json:"key,omitempty"`
	Headers        map[string]string `json:"headers,omitempty"`
	Payload        json.RawMessage   `json:"payload"`
	Priority       Priority          `json:"priority"`
	CreatedAt      time.Time         `json:"created_at"`
	DeliverAfter   time.Time         `json:"deliver_after,omitempty"`
	IdempotencyKey string            `json:"idempotency_key,omitempty"`
}

func (m Message) Clone() Message {
	out := m
	out.Headers = cloneMap(m.Headers)
	out.Payload = append(json.RawMessage(nil), m.Payload...)
	return out
}

func (m Message) HeaderNames() []string {
	out := make([]string, 0, len(m.Headers))
	for name := range m.Headers {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

func cloneMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}
