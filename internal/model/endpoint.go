package model

import "time"

type Endpoint struct {
	ID            string            `json:"id"`
	Name          string            `json:"name"`
	URL           string            `json:"url"`
	Topics        []string          `json:"topics"`
	HeaderMatch   map[string]string `json:"header_match,omitempty"`
	Secret        string            `json:"-"`
	Timeout       time.Duration     `json:"timeout"`
	MaxAttempts   int               `json:"max_attempts"`
	MaxConcurrent int               `json:"max_concurrent"`
	Enabled       bool              `json:"enabled"`
}

func (e Endpoint) Clone() Endpoint {
	out := e
	out.Topics = append([]string(nil), e.Topics...)
	out.HeaderMatch = cloneMap(e.HeaderMatch)
	return out
}

type DeliveryState string

const (
	DeliveryQueued    DeliveryState = "queued"
	DeliveryRunning   DeliveryState = "running"
	DeliverySucceeded DeliveryState = "succeeded"
	DeliveryFailed    DeliveryState = "failed"
	DeliveryDiscarded DeliveryState = "discarded"
)

func (s DeliveryState) Terminal() bool {
	return s == DeliverySucceeded || s == DeliveryFailed || s == DeliveryDiscarded
}

type Attempt struct {
	Number     int           `json:"number"`
	StartedAt  time.Time     `json:"started_at"`
	Duration   time.Duration `json:"duration"`
	StatusCode int           `json:"status_code,omitempty"`
	Error      string        `json:"error,omitempty"`
}

type Delivery struct {
	ID         string        `json:"id"`
	MessageID  string        `json:"message_id"`
	EndpointID string        `json:"endpoint_id"`
	State      DeliveryState `json:"state"`
	Attempts   []Attempt     `json:"attempts,omitempty"`
	CreatedAt  time.Time     `json:"created_at"`
	UpdatedAt  time.Time     `json:"updated_at"`
	NextTryAt  time.Time     `json:"next_try_at,omitempty"`
	LastError  string        `json:"last_error,omitempty"`
}

func (d Delivery) Clone() Delivery {
	out := d
	out.Attempts = append([]Attempt(nil), d.Attempts...)
	return out
}
