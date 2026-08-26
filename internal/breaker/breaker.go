package breaker

import (
	"errors"
	"sync"
	"time"

	"relaycore/internal/clock"
)

var ErrOpen = errors.New("breaker: circuit open")

type State string

const (
	Closed   State = "closed"
	Open     State = "open"
	HalfOpen State = "half_open"
)

type Config struct {
	FailureThreshold int
	OpenFor          time.Duration
}

type Breaker struct {
	mu          sync.Mutex
	clock       clock.Clock
	config      Config
	state       State
	failures    int
	openedAt    time.Time
	probeActive bool
}

func New(config Config, c clock.Clock) *Breaker {
	if config.FailureThreshold < 1 {
		config.FailureThreshold = 3
	}
	if config.OpenFor <= 0 {
		config.OpenFor = 10 * time.Second
	}
	if c == nil {
		c = clock.System()
	}
	return &Breaker{clock: c, config: config, state: Closed}
}

func (b *Breaker) Allow() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == Open && !b.clock.Now().Before(b.openedAt.Add(b.config.OpenFor)) {
		b.state = HalfOpen
		b.probeActive = false
	}
	if b.state == Open || (b.state == HalfOpen && b.probeActive) {
		return ErrOpen
	}
	if b.state == HalfOpen {
		b.probeActive = true
	}
	return nil
}

func (b *Breaker) Success() {
	b.mu.Lock()
	b.state = Closed
	b.failures = 0
	b.probeActive = false
	b.mu.Unlock()
}

func (b *Breaker) Failure() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.probeActive = false
	b.failures++
	if b.state == HalfOpen || b.failures >= b.config.FailureThreshold {
		b.state = Open
		b.openedAt = b.clock.Now()
	}
}

type Snapshot struct {
	State       State     `json:"state"`
	Failures    int       `json:"failures"`
	OpenedAt    time.Time `json:"opened_at,omitempty"`
	ProbeActive bool      `json:"probe_active"`
}

func (b *Breaker) Snapshot() Snapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	return Snapshot{State: b.state, Failures: b.failures, OpenedAt: b.openedAt, ProbeActive: b.probeActive}
}
