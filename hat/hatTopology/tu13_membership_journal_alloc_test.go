//go:build !race

package hatTopology

import (
	"fmt"
	"path/filepath"
	"testing"
)

func TestMembershipJournalPersistentApplyAllocations(t *testing.T) {
	seed, err := NewMembershipJournal(MembershipJournalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 128 {
		id := fmt.Sprintf("n%03d", i)
		if _, err := seed.Apply(MembershipChange{Operation: "join", OperationID: id, ExpectedGeneration: uint64(i), FencingToken: uint64(i + 1), Node: TopologyNode{ID: id}}); err != nil {
			t.Fatal(err)
		}
	}
	s := seed.Snapshot()
	path := filepath.Join(t.TempDir(), "journal")
	change := MembershipChange{Operation: "leave", OperationID: "remove", ExpectedGeneration: 128, FencingToken: 129, Node: TopologyNode{ID: "n064"}}
	n := testing.AllocsPerRun(10, func() {
		j := MembershipJournal{
			path: path, maxHistory: 128, maxBytes: DefaultMembershipJournalBytes,
			generation: s.Generation, lastSequence: s.LastSequence, fencingToken: s.FencingToken,
			nodes: s.Nodes, records: s.Records,
		}
		if _, err := j.Apply(change); err != nil {
			t.Fatal(err)
		}
	})
	// Allow some variation in filesystem and encoder allocations.
	if n > 32 {
		t.Errorf("persistent apply: %v allocations, want at most 32", n)
	}
}

// Race instrumentation changes the encoder's allocation count. Wire
// compatibility and ownership are tested separately in both builds.
func TestMembershipJournalBinaryAllocations(t *testing.T) {
	journal, _, wire := membershipBinaryFixture(t)
	encode := testing.AllocsPerRun(100, func() {
		if _, err := journal.MarshalBinary(); err != nil {
			t.Fatal(err)
		}
	})
	decode := testing.AllocsPerRun(100, func() {
		if err := journal.UnmarshalBinary(wire); err != nil {
			t.Fatal(err)
		}
	})
	if encode > 3 || decode > 11 {
		t.Errorf("encode %v, restore %v allocations", encode, decode)
	}
}
