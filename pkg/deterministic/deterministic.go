// Package deterministic — RL-019/020/021 deterministic kernel.
//
// C1: No time.Now() / time.time() in control flow — use DeterministicClock.
// C2: No uuid.uuid4() — use DeterministicUUIDFactory.
// C3: No random.* — use GlobalExecutionSequencer + GlobalTieBreaker.
// C4: All scheduling uses hash-based ordering.
// C9: Replay produces bit-identical output.
package deterministic

import (
	"bytes"
	"fmt"
	"hash"
	"sync"
)

// DeterministicClock provides tick-based wall time for the execution engine.
// All nodes at the same tick see the same clock value.
type DeterministicClock struct {
	epochNanos int64 // Unix nano epoch, default 2026-01-01T00:00:00Z
	tickNanos  int64 // nanoseconds per tick, default 10ms
	tick       int64 // current tick (monotonic, never decreases)
	mu         sync.Mutex
}

// NewDeterministicClock creates a clock with tick-interval in milliseconds.
func NewDeterministicClock(tickIntervalMs int64) *DeterministicClock {
	interval := tickIntervalMs * 1_000_000
	if interval <= 0 {
		interval = 10_000_000 // 10ms default
	}
	return &DeterministicClock{
		epochNanos: 1767225600000000000, // 2026-01-01T00:00:00Z in nanos
		tickNanos:  interval,
		tick:       0,
	}
}

func (c *DeterministicClock) Tick() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tick
}

func (c *DeterministicClock) Advance(n int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if n <= c.tick {
		panic("deterministic: cannot advance to past or current tick")
	}
	c.tick = n
}

func (c *DeterministicClock) WallTime(n int64) int64 {
	return c.epochNanos + (n * c.tickNanos)
}

func (c *DeterministicClock) WallTimeNow() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.epochNanos + (c.tick * c.tickNanos)
}

func (c *DeterministicClock) SetTick(t int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tick = t
}

func (c *DeterministicClock) TickInterval() int64 {
	return c.tickNanos / 1_000_000
}

// DeterministicRNG — deterministic pseudo-random number generator.
// No crypto/rand. Uses xorshift64*.
type DeterministicRNG struct {
	seed  uint64
	state uint64
}

func NewDeterministicRNG(seed uint64) *DeterministicRNG {
	return &DeterministicRNG{seed: seed, state: seed}
}

func (r *DeterministicRNG) Uint64() uint64 {
	r.state ^= r.state >> 30
	r.state *= 0xbf58476d1ce4e5b9
	r.state ^= r.state >> 27
	r.state *= 0x94d049bb133111eb
	r.state ^= r.state >> 31
	return r.state
}

func (r *DeterministicRNG) Intn(n int) int {
	if n <= 0 {
		panic("Intn: n must be positive")
	}
	return int(r.Uint64() % uint64(n))
}

func (r *DeterministicRNG) Perm(n int) []int {
	perm := make([]int, n)
	for i := range perm {
		perm[i] = i
	}
	for i := n - 1; i > 0; i-- {
		j := r.Intn(i + 1)
		perm[i], perm[j] = perm[j], perm[i]
	}
	return perm
}

func (r *DeterministicRNG) Reset() {
	r.state = r.seed
}

// DeterministicUUIDFactory — C2: no uuid.uuid4().
// Generates IDs from (tick, nodeID, counter, inputHash).
type DeterministicUUIDFactory struct {
	nodeID  string
	counter uint64
	clock   *DeterministicClock
	mu      sync.Mutex
}

func NewDeterministicUUIDFactory(nodeID string, clock *DeterministicClock) *DeterministicUUIDFactory {
	return &DeterministicUUIDFactory{nodeID: nodeID, clock: clock}
}

func (f *DeterministicUUIDFactory) Generate(tick int64, inputHash string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.counter++
	h := NewFNV64a()
	h.Write([]byte(fmt.Sprintf("%d:%s:%d:%s", tick, f.nodeID, f.counter, inputHash)))
	s := h.Sum64()
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		s&0xFFFFFFFF, s>>32&0xFFFF, s>>48&0xFFFF, s&0xFFFF, s>>16&0xFFFFFFFFFFFF)
}

// GlobalExecutionSequencer — C3/C4: deterministic task ordering.
type GlobalExecutionSequencer struct {
	nodeID    string
	tickOrder int64
	mu        sync.Mutex
}

func NewGlobalExecutionSequencer(nodeID string) *GlobalExecutionSequencer {
	return &GlobalExecutionSequencer{nodeID: nodeID}
}

type TaskKey struct {
	Tick     int64
	NodeID   string
	Priority int
	Seq      uint64
}

func (s *GlobalExecutionSequencer) OrderTasks(tasks []TaskKey) []TaskKey {
	sorted := make([]TaskKey, len(tasks))
	copy(sorted, tasks)
	for i := 0; i < len(sorted); i++ {
		for j := i + 1; j < len(sorted); j++ {
			if s.less(sorted[i], sorted[j]) > 0 {
				sorted[i], sorted[j] = sorted[j], sorted[i]
			}
		}
	}
	return sorted
}

// less returns -1 if a < b, 1 if a > b, 0 if equal.
func (s *GlobalExecutionSequencer) less(a, b TaskKey) int {
	if a.Priority != b.Priority {
		if a.Priority > b.Priority {
			return -1
		}
		return 1
	}
	if a.Seq != b.Seq {
		if a.Seq < b.Seq {
			return -1
		}
		return 1
	}
	if a.NodeID != b.NodeID {
		if a.NodeID < b.NodeID {
			return -1
		}
		return 1
	}
	return 0
}

// FNV-1a 64-bit hasher (pure Go, deterministic, no runtime randomness).
type fnv64a struct {
	offset uint64
	prime  uint64
}

func NewFNV64a() hash.Hash {
	return &fnv64a{offset: 14695981039346656037, prime: 1099511628211}
}

func (f *fnv64a) Write(p []byte) (int, error) {
	for _, b := range p {
		f.offset ^= uint64(b)
		f.offset *= f.prime
	}
	return len(p), nil
}

func (f *fnv64a) Sum(b []byte) []byte {
	h := f.Sum64()
	return append(b,
		byte(h>>56), byte(h>>48), byte(h>>40), byte(h>>32),
		byte(h>>24), byte(h>>16), byte(h>>8), byte(h))
}

func (f *fnv64a) Sum64() uint64 {
	return f.offset
}

func (f *fnv64a) Reset() {
	f.offset = 14695981039346656037
}
