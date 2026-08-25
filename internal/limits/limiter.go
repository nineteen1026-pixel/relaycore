package limits

import (
	"errors"
	"fmt"
	"sync"
)

var ErrNotHeld = errors.New("limits: token not held")

type BusyError struct {
	Key      string
	Capacity int
}

func (e *BusyError) Error() string {
	return fmt.Sprintf("limits: capacity %d exhausted for %s", e.Capacity, e.Key)
}

type Limiter struct {
	mu       sync.Mutex
	global   int
	inUse    int
	perKey   map[string]int
	keyUse   map[string]int
	acquired uint64
	rejected uint64
}

func New(global int) (*Limiter, error) {
	if global < 1 {
		return nil, errors.New("limits: global capacity must be positive")
	}
	return &Limiter{global: global, perKey: make(map[string]int), keyUse: make(map[string]int)}, nil
}

func MustNew(global int) *Limiter {
	l, err := New(global)
	if err != nil {
		panic(err)
	}
	return l
}

func (l *Limiter) SetKeyLimit(key string, capacity int) error {
	if key == "" || capacity < 1 {
		return errors.New("limits: key and positive capacity are required")
	}
	l.mu.Lock()
	l.perKey[key] = capacity
	// If the new capacity is already respected by in-flight work, leave the
	// current usage untouched; otherwise TryAcquire will keep deferring until
	// enough has been released.
	l.mu.Unlock()
	return nil
}

// RemoveKey drops a per-key limit. In-flight tokens for the key are left in
// place so Release keeps accounting consistent; only future acquisitions stop
// being capped by the removed key.
func (l *Limiter) RemoveKey(key string) {
	l.mu.Lock()
	delete(l.perKey, key)
	l.mu.Unlock()
}

// SetKeyLimits reconciles the per-key limits to exactly match desired: every
// key is capped at its listed capacity, and any previously registered key that
// is no longer in desired is dropped. Returns the keys that changed.
func (l *Limiter) SetKeyLimits(desired map[string]int) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var changed []string
	for key, capacity := range desired {
		if capacity < 1 {
			continue
		}
		if l.perKey[key] != capacity {
			l.perKey[key] = capacity
			changed = append(changed, key)
		}
	}
	for key := range l.perKey {
		if _, ok := desired[key]; !ok {
			delete(l.perKey, key)
			changed = append(changed, key)
		}
	}
	return changed
}

func (l *Limiter) TryAcquire(key string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.inUse >= l.global {
		l.rejected++
		return &BusyError{Key: key, Capacity: l.global}
	}
	if capacity, ok := l.perKey[key]; ok && l.keyUse[key] >= capacity {
		l.rejected++
		return &BusyError{Key: key, Capacity: capacity}
	}
	l.inUse++
	l.keyUse[key]++
	l.acquired++
	return nil
}

func (l *Limiter) Release(key string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.inUse < 1 || l.keyUse[key] < 1 {
		return ErrNotHeld
	}
	l.inUse--
	l.keyUse[key]--
	if l.keyUse[key] == 0 {
		delete(l.keyUse, key)
	}
	return nil
}

type Stats struct {
	Global   int            `json:"global"`
	InUse    int            `json:"in_use"`
	PerKey   map[string]int `json:"per_key"`
	KeyUse   map[string]int `json:"key_use"`
	Acquired uint64         `json:"acquired"`
	Rejected uint64         `json:"rejected"`
}

func (l *Limiter) Stats() Stats {
	l.mu.Lock()
	defer l.mu.Unlock()
	return Stats{Global: l.global, InUse: l.inUse, PerKey: copyMap(l.perKey), KeyUse: copyMap(l.keyUse), Acquired: l.acquired, Rejected: l.rejected}
}

func copyMap(in map[string]int) map[string]int {
	out := make(map[string]int, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}
