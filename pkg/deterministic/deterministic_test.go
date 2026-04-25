package deterministic

import (
	"testing"
)

func TestDeterministicClock_SameTickSameWallTime(t *testing.T) {
	c1 := NewDeterministicClock(10)
	c2 := NewDeterministicClock(10)
	// Same tick → same wall time on all nodes
	if c1.WallTime(5) != c2.WallTime(5) {
		t.Errorf("WallTime(5) differs: %d vs %d", c1.WallTime(5), c2.WallTime(5))
	}
}

func TestDeterministicClock_TickMonotonic(t *testing.T) {
	c := NewDeterministicClock(10)
	c.Advance(1)
	c.Advance(5)
	c.Advance(10)
	if c.Tick() != 10 {
		t.Errorf("Tick() = %d, want 10", c.Tick())
	}
}

func TestDeterministicClock_AdvancePanicsOnPastTick(t *testing.T) {
	c := NewDeterministicClock(10)
	c.Advance(5)
	defer func() {
		if r := recover(); r == nil {
			t.Errorf("expected panic on Advance(3)")
		}
	}()
	c.Advance(3)
}

func TestDeterministicRNG_DeterministicSequence(t *testing.T) {
	r := NewDeterministicRNG(42)
	vals := make([]uint64, 100)
	for i := range vals {
		vals[i] = r.Uint64()
	}
	r.Reset()
	vals2 := make([]uint64, 100)
	for i := range vals2 {
		vals2[i] = r.Uint64()
	}
	for i, v := range vals {
		if v != vals2[i] {
			t.Errorf("RNG seq[%d]: %d != %d", i, v, vals2[i])
		}
	}
}

func TestDeterministicRNG_Intn(t *testing.T) {
	r := NewDeterministicRNG(99)
	for i := 0; i < 100; i++ {
		v := r.Intn(1000)
		if v < 0 || v >= 1000 {
			t.Errorf("Intn(1000) = %d, out of range", v)
		}
	}
}

func TestDeterministicUUIDFactory_Deterministic(t *testing.T) {
	clock := NewDeterministicClock(10)
	f := NewDeterministicUUIDFactory("node-A", clock)
	id1 := f.Generate(5, "input-hash-1")
	id2 := f.Generate(5, "input-hash-1")
	if id1 != id2 {
		t.Errorf("Same tick+hash → same ID: %s != %s", id1, id2)
	}
	id3 := f.Generate(6, "input-hash-1")
	if id1 == id3 {
		t.Errorf("Different tick → different ID: %s == %s", id1, id3)
	}
}

func TestDeterministicUUIDFactory_NodeIDDifferent(t *testing.T) {
	clock := NewDeterministicClock(10)
	fA := NewDeterministicUUIDFactory("node-A", clock)
	fB := NewDeterministicUUIDFactory("node-B", clock)
	idA := fA.Generate(5, "same-input")
	idB := fB.Generate(5, "same-input")
	if idA == idB {
		t.Errorf("Different nodeID → different ID: %s == %s", idA, idB)
	}
}

func TestGlobalExecutionSequencer_OrderTasks(t *testing.T) {
	seq := NewGlobalExecutionSequencer("node-A")
	tasks := []TaskKey{
		{Tick: 1, NodeID: "A", Priority: 5, Seq: 1},
		{Tick: 1, NodeID: "B", Priority: 10, Seq: 2},
		{Tick: 1, NodeID: "C", Priority: 10, Seq: 3},
		{Tick: 2, NodeID: "A", Priority: 1, Seq: 4},
	}
	ordered := seq.OrderTasks(tasks)
	// Priority 10 first, then 5, then 1
	if ordered[0].NodeID != "B" {
		t.Errorf("First should be B (priority 10), got %s", ordered[0].NodeID)
	}
	if ordered[1].NodeID != "C" {
		t.Errorf("Second should be C (priority 10), got %s", ordered[1].NodeID)
	}
	if ordered[2].Priority != 5 {
		t.Errorf("Third should be priority 5, got %d", ordered[2].Priority)
	}
}

func TestGlobalExecutionSequencer_DeterministicAcrossNodes(t *testing.T) {
	seqA := NewGlobalExecutionSequencer("node-A")
	seqB := NewGlobalExecutionSequencer("node-B")
	tasks := []TaskKey{
		{Tick: 1, NodeID: "A", Priority: 5, Seq: 1},
		{Tick: 1, NodeID: "B", Priority: 10, Seq: 2},
	}
	aOrdered := seqA.OrderTasks(tasks)
	bOrdered := seqB.OrderTasks(tasks)
	if len(aOrdered) != len(bOrdered) {
		t.Fatalf("Different node sequencers returned different lengths")
	}
	for i := range aOrdered {
		if aOrdered[i].NodeID != bOrdered[i].NodeID {
			t.Errorf("Deterministic order differs at [%d]: %s vs %s",
				i, aOrdered[i].NodeID, bOrdered[i].NodeID)
		}
	}
}
