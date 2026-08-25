package idgen

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	"relaycore/internal/clock"
)

type Generator struct {
	mu     sync.Mutex
	prefix string
	clock  clock.Clock
	seq    uint64
}

func New(prefix string, c clock.Clock) *Generator {
	if prefix == "" {
		prefix = "id"
	}
	if c == nil {
		c = clock.System()
	}
	return &Generator{prefix: prefix, clock: c}
}

func (g *Generator) Next() string {
	g.mu.Lock()
	g.seq++
	seq := g.seq
	now := g.clock.Now().UTC()
	g.mu.Unlock()
	seed := fmt.Sprintf("%s:%d:%d", g.prefix, now.UnixNano(), seq)
	sum := sha256.Sum256([]byte(seed))
	return fmt.Sprintf("%s-%06d-%s", g.prefix, seq, hex.EncodeToString(sum[:4]))
}

func Stable(prefix, value string) string {
	sum := sha256.Sum256([]byte(value))
	return fmt.Sprintf("%s-%s", prefix, hex.EncodeToString(sum[:8]))
}

func ParseTimestamp(c clock.Clock) time.Time {
	if c == nil {
		c = clock.System()
	}
	return c.Now().UTC()
}
