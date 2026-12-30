//go:build !race

package hatTopology

import "testing"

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
