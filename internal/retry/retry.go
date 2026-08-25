package retry

import (
	"math"
	"time"
)

type Policy struct {
	BaseDelay time.Duration
	MaxDelay  time.Duration
	Factor    float64
	Jitter    float64
}

func Default() Policy {
	return Policy{BaseDelay: 250 * time.Millisecond, MaxDelay: 30 * time.Second, Factor: 2, Jitter: 0.15}
}

func (p Policy) Normalize() Policy {
	if p.BaseDelay <= 0 {
		p.BaseDelay = 100 * time.Millisecond
	}
	if p.MaxDelay < p.BaseDelay {
		p.MaxDelay = p.BaseDelay
	}
	if p.Factor < 1 {
		p.Factor = 1
	}
	if p.Jitter < 0 {
		p.Jitter = 0
	}
	if p.Jitter > 1 {
		p.Jitter = 1
	}
	return p
}

func (p Policy) Delay(attempt int, seed uint64) time.Duration {
	p = p.Normalize()
	if attempt < 1 {
		attempt = 1
	}
	power := math.Pow(p.Factor, float64(attempt-1))
	base := float64(p.BaseDelay) * power
	if base > float64(p.MaxDelay) {
		base = float64(p.MaxDelay)
	}
	if p.Jitter == 0 {
		return time.Duration(base)
	}
	unit := float64(mix(seed+uint64(attempt))%10001) / 10000
	factor := 1 - p.Jitter + 2*p.Jitter*unit
	delay := time.Duration(base * factor)
	if delay > p.MaxDelay {
		return p.MaxDelay
	}
	return delay
}

func Retryable(status int, err error) bool {
	if err != nil {
		return true
	}
	return status == 408 || status == 425 || status == 429 || status >= 500
}

func mix(value uint64) uint64 {
	value ^= value >> 30
	value *= 0xbf58476d1ce4e5b9
	value ^= value >> 27
	value *= 0x94d049bb133111eb
	return value ^ (value >> 31)
}
