package hatTopology

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func membershipBinaryFixture(t *testing.T) (*MembershipJournal, MembershipJournalSnapshot, []byte) {
	t.Helper()
	journal, err := NewMembershipJournal(MembershipJournalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	change := MembershipChange{Operation: "join", OperationID: "join-a", FencingToken: 1, Node: TopologyNode{ID: "node-a", Address: "a:8000", Role: "primary"}}
	if _, err := journal.Apply(change); err != nil {
		t.Fatal(err)
	}
	want := journal.Snapshot()
	wire, err := marshalMembershipJournalSnapshot(want, DefaultMembershipJournalBytes)
	if err != nil {
		t.Fatal(err)
	}
	return journal, want, wire
}

func TestMembershipJournalOrderedChanges(t *testing.T) {
	seed, err := NewMembershipJournal(MembershipJournalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for i, id := range []string{"d", "b", "f"} {
		if _, err := seed.Apply(MembershipChange{Operation: "join", OperationID: id, ExpectedGeneration: uint64(i), FencingToken: uint64(i + 1), Node: TopologyNode{ID: id}}); err != nil {
			t.Fatal(err)
		}
	}
	before := seed.Snapshot()
	for _, tc := range []struct {
		op, id, want string
		err          error
	}{
		{"join", "a", "abdf", nil},
		{"join", "c", "bcdf", nil},
		{"rejoin", "g", "bdfg", nil},
		{"leave", "b", "df", nil},
		{"evict", "d", "bf", nil},
		{"leave", "f", "bd", nil},
		{"join", "b", "", ErrMembershipJournalNodeExists},
		{"rejoin", "f", "", ErrMembershipJournalNodeExists},
		{"leave", "a", "", ErrMembershipJournalNodeMissing},
		{"evict", "g", "", ErrMembershipJournalNodeMissing},
	} {
		change := MembershipChange{Operation: tc.op, OperationID: "change", ExpectedGeneration: 3, FencingToken: 4, Node: TopologyNode{ID: tc.id}}
		n := testing.AllocsPerRun(20, func() {
			j := MembershipJournal{maxHistory: 4, generation: 3, fencingToken: 3, lastSequence: 3, nodes: seed.nodes, records: seed.records}
			record, err := j.Apply(change)
			if !errors.Is(err, tc.err) {
				t.Fatalf("%s %s: %v, want %v", tc.op, tc.id, err, tc.err)
			}
			if err != nil {
				if record != (MembershipRecord{}) || !reflect.DeepEqual(j.Snapshot(), before) {
					t.Fatalf("failed %s changed state", tc.op)
				}
				return
			}
			if record.Operation != tc.op || len(j.nodes) != len(tc.want) {
				t.Fatalf("%s %s: %+v, %+v", tc.op, tc.id, record, j.nodes)
			}
			for i := range j.nodes {
				if j.nodes[i].ID != tc.want[i:i+1] {
					t.Fatalf("%s %s: %+v, want %s", tc.op, tc.id, j.nodes, tc.want)
				}
			}
		})
		if tc.err == nil && n > 3 {
			t.Errorf("%s %s: %v allocations, want at most 3", tc.op, tc.id, n)
		}
		if !reflect.DeepEqual(seed.Snapshot(), before) {
			t.Fatal("modified previously published membership")
		}
	}
}

func TestMembershipJournalValidationOrder(t *testing.T) {
	journal, _, _ := membershipBinaryFixture(t)
	path := filepath.Join(t.TempDir(), "journal")
	journal.path = path
	for i, id := range []string{"b", "c"} {
		_, err := journal.Apply(MembershipChange{Operation: "join", OperationID: id, ExpectedGeneration: uint64(i + 1), FencingToken: uint64(i + 2), Node: TopologyNode{ID: id}})
		if err != nil {
			t.Fatal(err)
		}
	}
	stored, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	want, err := journal.MarshalBinary()
	if err != nil || !bytes.Equal(stored, want) {
		t.Fatalf("persisted bytes differ: %v", err)
	}
	for _, tc := range []struct {
		change func(MembershipJournalSnapshot)
		want   error
	}{
		{func(s MembershipJournalSnapshot) { s.Nodes[1] = s.Nodes[0] }, ErrMembershipJournalFormat},
		{func(s MembershipJournalSnapshot) { s.Nodes[2] = s.Nodes[0] }, ErrMembershipJournalFormat},
		{func(s MembershipJournalSnapshot) { s.Nodes[0], s.Nodes[1] = s.Nodes[1], s.Nodes[0] }, ErrMembershipJournalFormat},
		{func(s MembershipJournalSnapshot) { s.Nodes[1].ID = "" }, ErrMembershipJournalInvalidChange},
		{func(s MembershipJournalSnapshot) {
			s.Records[2].OperationID = s.Records[0].OperationID
			s.Records[2].Node.ID = ""
		}, ErrMembershipJournalFormat},
	} {
		s := journal.Snapshot()
		tc.change(s)
		if data, err := marshalMembershipJournalSnapshot(s, DefaultMembershipJournalBytes); err != tc.want || data != nil {
			t.Fatalf("got %v and %d bytes, want %v", err, len(data), tc.want)
		}
	}
}

func TestMembershipJournalBinaryOwnership(t *testing.T) {
	journal, want, wire := membershipBinaryFixture(t)
	got, err := journal.MarshalBinary()
	if err != nil || !bytes.Equal(got, wire) {
		t.Fatalf("encoded snapshot differs: %v", err)
	}
	if err := journal.UnmarshalBinary(wire); err != nil {
		t.Fatal(err)
	}
	snapshot := journal.Snapshot()
	snapshot.Nodes[0].ID = "changed"
	snapshot.Records[0].OperationID = "changed"
	wire[len(wire)-1] ^= 1
	if err := journal.UnmarshalBinary(wire); !errors.Is(err, ErrMembershipJournalChecksum) {
		t.Fatalf("corrupt restore: %v", err)
	}
	clear(wire)
	if !reflect.DeepEqual(journal.Snapshot(), want) {
		t.Fatal("failed restore or caller mutation changed the journal")
	}
}

func TestMembershipJournalConcurrentSave(t *testing.T) {
	journal, err := NewMembershipJournal(MembershipJournalOptions{MaxHistory: 4})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "journal")
	done := make(chan error, 1)
	go func() {
		for i := range 64 {
			id := fmt.Sprint(i)
			_, err := journal.Apply(MembershipChange{Operation: "join", OperationID: id, ExpectedGeneration: uint64(i), FencingToken: uint64(i + 1), Node: TopologyNode{ID: id}})
			if err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	for range 4 {
		if err := journal.Save(path); err != nil {
			t.Error(err)
			break
		}
		saved, err := OpenMembershipJournal(path, MembershipJournalOptions{MaxHistory: 4})
		if err != nil {
			t.Error(err)
			break
		}
		s := saved.Snapshot()
		if uint64(len(s.Nodes)) != s.Generation || s.Generation != s.LastSequence || s.CompactedThrough+uint64(len(s.Records)) != s.LastSequence {
			t.Errorf("inconsistent save at generation %d", s.Generation)
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestMembershipJournalSparseReplay(t *testing.T) {
	const count = 512
	snapshot := MembershipJournalSnapshot{
		Version: MembershipJournalVersion, CompactedThrough: 3, LastSequence: 2*count + 3,
		Generation: count, FencingToken: count, Records: make([]MembershipRecord, count),
	}
	for i := range snapshot.Records {
		id := fmt.Sprint(i)
		snapshot.Records[i] = MembershipRecord{
			Sequence: uint64(2*i + 5), ExpectedGeneration: uint64(i), Generation: uint64(i + 1),
			FencingToken: uint64(i + 1), OperationID: id, Operation: MembershipOperationJoin, Node: TopologyNode{ID: id},
		}
	}
	data, err := marshalMembershipJournalSnapshot(snapshot, DefaultMembershipJournalBytes)
	if err != nil {
		t.Fatal(err)
	}
	journal, err := NewMembershipJournal(MembershipJournalOptions{MaxHistory: count})
	if err != nil {
		t.Fatal(err)
	}
	if err := journal.UnmarshalBinary(data); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		after uint64
		limit int
		want  []MembershipRecord
		err   error
	}{
		{2, -1, nil, ErrMembershipJournalLimit},
		{2, 1, nil, ErrMembershipJournalHistoryGap},
		{3, 0, snapshot.Records[:DefaultMembershipJournalReplay], nil},
		{5, 2, snapshot.Records[1:3], nil},
		{6, 1, snapshot.Records[1:2], nil},
		{snapshot.LastSequence - 1, MaxMembershipJournalReplay, snapshot.Records[count-1:], nil},
		{snapshot.LastSequence, 0, nil, nil},
		{^uint64(0), 0, nil, nil},
	} {
		var got []MembershipRecord
		n := testing.AllocsPerRun(20, func() {
			got, err = journal.Replay(tc.after, tc.limit)
		})
		if err != tc.err || !reflect.DeepEqual(got, tc.want) || cap(got) != len(got) {
			t.Fatalf("after %d limit %d: len=%d cap=%d err=%v", tc.after, tc.limit, len(got), cap(got), err)
		}
		wantAllocs := 0.0
		if len(got) > 0 {
			wantAllocs = 1
			got[0].Node.ID = "changed"
		}
		if n != wantAllocs {
			t.Errorf("after %d limit %d: %v allocations, want %v", tc.after, tc.limit, n, wantAllocs)
		}
	}
	if !reflect.DeepEqual(journal.Snapshot().Records, snapshot.Records) {
		t.Fatal("replay exposed journal history")
	}
}

func TestMembershipJournalCompactionRetry(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "journal")
	journal, err := OpenMembershipJournal(path, MembershipJournalOptions{MaxHistory: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := journal.Apply(MembershipChange{Operation: "join", OperationID: "first", FencingToken: 1, Node: TopologyNode{ID: "a"}}); err != nil {
		t.Fatal(err)
	}
	before := journal.Snapshot()
	change := MembershipChange{Operation: "join", OperationID: "second", ExpectedGeneration: 1, FencingToken: 2, Node: TopologyNode{ID: "b"}}
	// Force rename to fail against an existing directory in the fixture.
	journal.path = filepath.Join(dir, "blocked")
	if err := os.Mkdir(journal.path, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := journal.Apply(change); !errors.Is(err, ErrMembershipJournalPersist) || !reflect.DeepEqual(journal.Snapshot(), before) {
		t.Fatalf("failed compaction: %+v, %v", journal.Snapshot(), err)
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 2 {
		t.Fatalf("unexpected persistence leftovers: %v, %v", files, err)
	}
	journal.path = path
	record, err := journal.Apply(change)
	if err != nil || record.Sequence != 2 {
		t.Fatalf("retry: %+v, %v", record, err)
	}
	snap := journal.Snapshot()
	if snap.CompactedThrough != 1 || len(snap.Records) != 1 || snap.Records[0] != record {
		t.Fatalf("compacted snapshot: %+v", snap)
	}
	if _, err := journal.Replay(0, 1); !errors.Is(err, ErrMembershipJournalHistoryGap) {
		t.Fatalf("gap: %v", err)
	}
	rows, err := journal.Replay(1, 1)
	if err != nil || !reflect.DeepEqual(rows, snap.Records) {
		t.Fatalf("boundary: %+v, %v", rows, err)
	}
	rows[0].OperationID = "changed"
	snap.Records[0].Node.ID = "changed"
	snap.Nodes[0].ID = "changed"
	reopened, err := OpenMembershipJournal(path, MembershipJournalOptions{MaxHistory: 1})
	if err != nil || !reflect.DeepEqual(journal.Snapshot(), reopened.Snapshot()) {
		t.Fatalf("reopen after mutation: %v", err)
	}
}

func TestMembershipJournalApplyAfterSparseRestore(t *testing.T) {
	j, err := NewMembershipJournal(MembershipJournalOptions{MaxHistory: 2})
	if err != nil {
		t.Fatal(err)
	}
	s := MembershipJournalSnapshot{
		Version: MembershipJournalVersion, CompactedThrough: 4, LastSequence: 30, Generation: 9, FencingToken: 40,
		Nodes: []TopologyNode{{ID: "a"}, {ID: "b"}},
		Records: []MembershipRecord{
			{Sequence: 8, Generation: 5, ExpectedGeneration: 4, FencingToken: 12, Operation: "join", OperationID: "first", Node: TopologyNode{ID: "a"}},
			{Sequence: 30, Generation: 9, ExpectedGeneration: 8, FencingToken: 40, Operation: "join", OperationID: "second", Node: TopologyNode{ID: "b"}},
		},
	}
	data, err := marshalMembershipJournalSnapshot(s, DefaultMembershipJournalBytes)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.UnmarshalBinary(data); err != nil {
		t.Fatal(err)
	}
	change := MembershipChange{Operation: " LEAVE ", OperationID: " first ", ExpectedGeneration: 9, FencingToken: 41, Node: TopologyNode{ID: " b "}}
	if _, err := j.Apply(change); !errors.Is(err, ErrMembershipJournalOperationConflict) || !reflect.DeepEqual(j.Snapshot(), s) {
		t.Fatalf("conflict with oldest retained operation: %v", err)
	}
	change.OperationID = "third"
	for i, op := range []string{"leave", "rejoin", "evict", "join"} {
		if i > 0 {
			change.Operation = op
			change.OperationID = fmt.Sprint(i)
			if i == 1 {
				change.OperationID = "first" // Already compacted.
			}
			change.ExpectedGeneration++
			change.FencingToken++
		}
		record, err := j.Apply(change)
		if err != nil || record.Sequence != uint64(31+i) || record.Operation != op {
			t.Fatalf("apply %s: %+v, %v", op, record, err)
		}
		if retry, err := j.Apply(change); err != nil || retry != record {
			t.Fatalf("retry %s: %+v, %v", op, retry, err)
		}
		snap := j.Snapshot()
		if err := validateMembershipJournalSnapshot(snap, 2); err != nil || snap.CompactedThrough != s.Records[0].Sequence {
			t.Fatalf("full validation after %s: %+v, %v", op, snap, err)
		}
		s = snap
	}
}

func TestMembershipJournalApplyBounds(t *testing.T) {
	change := MembershipChange{Operation: "join", OperationID: "join", FencingToken: 1, Node: TopologyNode{ID: "z"}}
	var j MembershipJournal
	if _, err := j.Apply(change); err != ErrMembershipJournalVersion {
		t.Fatalf("zero history limit: %v", err)
	}
	j.maxHistory = 1
	j.nodes = make([]TopologyNode, MaxMembershipJournalNodes)
	for i := range j.nodes {
		j.nodes[i].ID = fmt.Sprintf("n%05d", i)
	}
	if _, err := j.Apply(change); err != ErrMembershipJournalVersion || len(j.nodes) != MaxMembershipJournalNodes || j.generation != 0 {
		t.Fatalf("node limit: %v", err)
	}
}

func TestMembershipJournalHistoryAllocations(t *testing.T) {
	journal, err := NewMembershipJournal(MembershipJournalOptions{MaxHistory: 128})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 128 {
		op, id := "join", "b"
		if i == 0 {
			id = "a"
		} else if i%2 == 0 {
			op = "leave"
		}
		if _, err := journal.Apply(MembershipChange{Operation: op, OperationID: fmt.Sprint(i), ExpectedGeneration: uint64(i), FencingToken: uint64(i + 1), Node: TopologyNode{ID: id}}); err != nil {
			t.Fatal(err)
		}
	}
	change := MembershipChange{Operation: "leave", OperationID: "128", ExpectedGeneration: 128, FencingToken: 129, Node: TopologyNode{ID: "b"}}
	for _, limit := range []int{128, 256} {
		n := testing.AllocsPerRun(20, func() {
			j := MembershipJournal{maxHistory: limit, nodes: journal.nodes, records: journal.records, generation: 128, fencingToken: 128, lastSequence: 128}
			if _, err := j.Apply(change); err != nil || len(j.records) != min(limit, 129) || j.records[0].Sequence != j.compactedThrough+1 {
				t.Fatalf("history limit %d: %v", limit, err)
			}
		})
		if n > 3 {
			t.Errorf("limit %d: %v allocations", limit, n)
		}
	}
}

func TestMembershipJournalJoinLeaveGenerationAndIdempotency(t *testing.T) {
	journal, err := NewMembershipJournal(MembershipJournalOptions{MaxHistory: 4})
	if err != nil {
		t.Fatalf("NewMembershipJournal() error = %v", err)
	}
	joinA := MembershipChange{
		Operation:          MembershipOperationJoin,
		OperationID:        "join-a",
		ExpectedGeneration: 0,
		FencingToken:       1,
		Node:               TopologyNode{ID: "node-a", Address: "a:8000", Role: "primary"},
	}
	recordA, err := journal.Apply(joinA)
	if err != nil {
		t.Fatalf("Apply(join-a) error = %v", err)
	}
	if recordA.Sequence != 1 || recordA.Generation != 1 {
		t.Fatalf("join-a record = %#v, want sequence/generation 1", recordA)
	}
	idempotent, err := journal.Apply(joinA)
	if err != nil || idempotent != recordA {
		t.Fatalf("idempotent Apply(join-a) = %#v/%v, want %#v/nil", idempotent, err, recordA)
	}

	if _, err := journal.Apply(MembershipChange{
		Operation:          MembershipOperationJoin,
		OperationID:        "join-b",
		ExpectedGeneration: 1,
		FencingToken:       2,
		Node:               TopologyNode{ID: "node-b", Address: "b:8000", Role: "replica"},
	}); err != nil {
		t.Fatalf("Apply(join-b) error = %v", err)
	}
	leave, err := journal.Apply(MembershipChange{
		Operation:          MembershipOperationLeave,
		OperationID:        "leave-a",
		ExpectedGeneration: 2,
		FencingToken:       3,
		Node:               TopologyNode{ID: "node-a"},
	})
	if err != nil {
		t.Fatalf("Apply(leave-a) error = %v", err)
	}
	if leave.Sequence != 3 || leave.Generation != 3 {
		t.Fatalf("leave-a record = %#v, want sequence/generation 3", leave)
	}
	snapshot := journal.Snapshot()
	if snapshot.Generation != 3 || snapshot.FencingToken != 3 || len(snapshot.Nodes) != 1 || snapshot.Nodes[0].ID != "node-b" {
		t.Fatalf("snapshot = %#v, want node-b at generation 3", snapshot)
	}
	records, err := journal.Replay(1, 0)
	if err != nil || len(records) != 2 || records[0].OperationID != "join-b" || records[1].OperationID != "leave-a" {
		t.Fatalf("Replay(after=1) = %#v/%v, want join-b/leave-a", records, err)
	}
	if _, err := journal.Apply(MembershipChange{
		Operation:          MembershipOperationLeave,
		OperationID:        "leave-b",
		ExpectedGeneration: 3,
		FencingToken:       4,
		Node:               TopologyNode{ID: "node-b"},
	}); !errors.Is(err, ErrMembershipJournalLastNode) {
		t.Fatalf("Apply(leave-last) error = %v, want last-node error", err)
	}
}

func TestMembershipJournalRejectsStaleGenerationFenceAndOperationConflicts(t *testing.T) {
	journal, err := NewMembershipJournal(MembershipJournalOptions{})
	if err != nil {
		t.Fatalf("NewMembershipJournal() error = %v", err)
	}
	change := MembershipChange{
		Operation:          MembershipOperationJoin,
		OperationID:        "join-a",
		ExpectedGeneration: 0,
		FencingToken:       1,
		Node:               TopologyNode{ID: "node-a"},
	}
	if _, err := journal.Apply(change); err != nil {
		t.Fatalf("Apply() error = %v", err)
	}
	change.OperationID = "join-b"
	change.Node.ID = "node-b"
	if _, err := journal.Apply(change); !errors.Is(err, ErrMembershipJournalGenerationConflict) {
		t.Fatalf("stale generation error = %v, want generation conflict", err)
	}
	change.ExpectedGeneration = 1
	if _, err := journal.Apply(change); !errors.Is(err, ErrMembershipJournalFenceStale) {
		t.Fatalf("stale fence error = %v, want fence stale", err)
	}
	conflict := change
	conflict.OperationID = "join-a"
	conflict.FencingToken = 2
	conflict.Node.ID = "node-b"
	if _, err := journal.Apply(conflict); !errors.Is(err, ErrMembershipJournalOperationConflict) {
		t.Fatalf("operation conflict error = %v, want operation conflict", err)
	}
}

func TestMembershipJournalPersistsAndRestoresAtomically(t *testing.T) {
	path := filepath.Join(t.TempDir(), "membership.hmm")
	journal, err := OpenMembershipJournal(path, MembershipJournalOptions{MaxHistory: 8})
	if err != nil {
		t.Fatalf("OpenMembershipJournal(new) error = %v", err)
	}
	if _, err := journal.Apply(MembershipChange{
		Operation:          MembershipOperationJoin,
		OperationID:        "join-a",
		ExpectedGeneration: 0,
		FencingToken:       11,
		Node:               TopologyNode{ID: "node-a", Region: "east"},
	}); err != nil {
		t.Fatalf("Apply() error = %v", err)
	}
	restored, err := OpenMembershipJournal(path, MembershipJournalOptions{MaxHistory: 8})
	if err != nil {
		t.Fatalf("OpenMembershipJournal(restore) error = %v", err)
	}
	if got := restored.Snapshot(); got.Generation != 1 || got.FencingToken != 11 || len(got.Nodes) != 1 || got.Nodes[0].Region != "east" || len(got.Records) != 1 {
		t.Fatalf("restored snapshot = %#v, want one durable record", got)
	}
	data, err := restored.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary() error = %v", err)
	}
	data[len(data)-1] ^= 0x80
	if err := restored.UnmarshalBinary(data); !errors.Is(err, ErrMembershipJournalChecksum) {
		t.Fatalf("corrupt UnmarshalBinary() error = %v, want checksum", err)
	}
	if got := restored.Snapshot(); got.Generation != 1 || len(got.Nodes) != 1 {
		t.Fatalf("state changed after corrupt restore: %#v", got)
	}
}

func TestMembershipJournalBoundsHistoryAndRejectsInvalidChanges(t *testing.T) {
	journal, err := NewMembershipJournal(MembershipJournalOptions{MaxHistory: 2})
	if err != nil {
		t.Fatalf("NewMembershipJournal() error = %v", err)
	}
	for index, node := range []string{"node-a", "node-b", "node-c"} {
		if _, err := journal.Apply(MembershipChange{
			Operation:          MembershipOperationJoin,
			OperationID:        "join-" + node,
			ExpectedGeneration: uint64(index),
			FencingToken:       uint64(index + 1),
			Node:               TopologyNode{ID: node},
		}); err != nil {
			t.Fatalf("Apply(%s) error = %v", node, err)
		}
	}
	if got := journal.Snapshot(); got.CompactedThrough != 1 || len(got.Records) != 2 {
		t.Fatalf("bounded snapshot = %#v, want compacted sequence 1 and two records", got)
	}
	if _, err := journal.Replay(0, 0); !errors.Is(err, ErrMembershipJournalHistoryGap) {
		t.Fatalf("Replay(history gap) error = %v, want history gap", err)
	}
	if _, err := journal.Apply(MembershipChange{Operation: "update", OperationID: "bad", ExpectedGeneration: 3, FencingToken: 4, Node: TopologyNode{ID: "node-x"}}); !errors.Is(err, ErrMembershipJournalInvalidChange) {
		t.Fatalf("invalid operation error = %v, want invalid change", err)
	}
	if _, err := journal.Apply(MembershipChange{Operation: MembershipOperationLeave, OperationID: "missing", ExpectedGeneration: 3, FencingToken: 4, Node: TopologyNode{ID: "node-x"}}); !errors.Is(err, ErrMembershipJournalNodeMissing) {
		t.Fatalf("missing node error = %v, want node missing", err)
	}
}
