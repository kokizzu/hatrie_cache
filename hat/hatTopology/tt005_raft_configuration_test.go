package hatTopology

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
)

func TestTT005RaftConfigurationApplyLocalAndFollower(t *testing.T) {
	for _, local := range []bool{false, true} {
		for _, reverse := range []bool{false, true} {
			state, err := NewRaftConfigurationState([]string{"a", "b", "c"})
			if err != nil {
				t.Fatal(err)
			}
			proposer := state
			if !local {
				proposer, err = NewRaftConfigurationState(state.Snapshot().Voters)
				if err != nil {
					t.Fatal(err)
				}
			}
			entry, err := proposer.ProposeMembershipChange(1, RaftConfigurationChange{Kind: RaftConfigurationAddVoter, NodeID: "d"})
			if err != nil {
				t.Fatal(err)
			}
			want := cloneRaftConfiguration(entry.Configuration)
			bad := RaftConfigurationEntry{Configuration: cloneRaftConfiguration(want)}
			bad.Configuration.Index++
			bad.Configuration.Voters[0] = ""
			if err := state.Apply(bad); !errors.Is(err, ErrRaftConfigurationMember) {
				t.Fatalf("member before index: %v", err)
			}
			bad.Configuration.Voters[0] = "a"
			if err := state.Apply(bad); !errors.Is(err, ErrRaftConfigurationIndex) {
				t.Fatalf("index before pending mismatch: %v", err)
			}
			if reverse {
				slices.Reverse(entry.Configuration.Voters)
				slices.Reverse(entry.Configuration.JointOldVoters)
				slices.Reverse(entry.Configuration.JointNewVoters)
			}
			before := cloneRaftConfiguration(entry.Configuration)
			if err := state.Apply(entry); err != nil || !reflect.DeepEqual(entry.Configuration, before) {
				t.Fatalf("local=%v reverse=%v: entry %+v, err %v", local, reverse, entry, err)
			}
			entry.Configuration.Voters[0] = "changed"
			entry.Configuration.JointOldVoters[0] = "changed"
			entry.Configuration.JointNewVoters[0] = "changed"
			if got := state.Snapshot(); state.pending != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("local=%v reverse=%v: applied %+v, want %+v", local, reverse, got, want)
			}
		}
	}
}

func TestTT005RaftConfigurationPendingIsolation(t *testing.T) {
	state, err := NewRaftConfigurationState([]string{"a", "c", "e"})
	if err != nil {
		t.Fatal(err)
	}
	apply := func(entry RaftConfigurationEntry, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		before := state.Snapshot()
		want := cloneRaftConfiguration(entry.Configuration)
		for _, ids := range [][]string{entry.Configuration.Voters, entry.Configuration.Learners, entry.Configuration.JointOldVoters, entry.Configuration.JointNewVoters} {
			if len(ids) == 0 {
				continue
			}
			first := ids[0]
			ids[0] = "changed"
			if err := state.Apply(entry); err == nil || !reflect.DeepEqual(state.Snapshot(), before) ||
				state.pending == nil || !reflect.DeepEqual(state.pending.Configuration, want) {
				t.Fatalf("failed apply changed state or pending entry: %+v", entry)
			}
			ids[0] = first
		}
		if err := state.Apply(entry); err != nil || state.pending != nil || !reflect.DeepEqual(state.Snapshot(), want) {
			t.Fatalf("retry: %+v, %v", state.Snapshot(), err)
		}
	}
	for _, change := range []RaftConfigurationChange{
		{Kind: RaftConfigurationAddLearner, NodeID: "z"},
		{Kind: RaftConfigurationAddLearner, NodeID: "b"},
		{Kind: RaftConfigurationPromoteLearner, NodeID: "b"},
		{Kind: RaftConfigurationRemoveVoter, NodeID: "c"},
		{Kind: RaftConfigurationRemoveLearner, NodeID: "z"},
	} {
		apply(state.ProposeMembershipChange(1, change))
		if state.configuration.IsJoint() {
			apply(state.ProposeMembershipFinalize(1))
		}
	}
	if got := state.Snapshot(); !slices.Equal(got.Voters, []string{"a", "b", "e"}) || got.Learners != nil {
		t.Fatalf("final state: %+v", got)
	}
}

func TestTT005RaftConfigurationProposalAllocations(t *testing.T) {
	for _, finalize := range []bool{false, true} {
		n := testing.AllocsPerRun(100, func() {
			state, err := NewRaftConfigurationState([]string{"node-a", "node-b", "node-c"})
			if err != nil {
				t.Fatal(err)
			}
			entry, err := state.ProposeMembershipChange(1, RaftConfigurationChange{Kind: RaftConfigurationAddVoter, NodeID: "node-d"})
			if err != nil {
				t.Fatal(err)
			}
			if err := state.Apply(entry); err != nil {
				t.Fatal(err)
			}
			if finalize {
				entry, err = state.ProposeMembershipFinalize(1)
				if err != nil {
					t.Fatal(err)
				}
				if err := state.Apply(entry); err != nil {
					t.Fatal(err)
				}
			}
		})
		limit := 11
		if finalize {
			limit = 14
		}
		if n > float64(limit) {
			t.Errorf("finalize=%v: %v allocations, want at most %d", finalize, n, limit)
		}
	}
}

func TestTT005RaftConfigurationLargeQuorum(t *testing.T) {
	const size = MaxRaftConfigurationMembers
	ids := make([]string, 2*size)
	for i := range ids {
		ids[i] = fmt.Sprintf("v%04d", i)
	}
	majority := size/2 + 1
	stable := RaftConfiguration{Voters: ids[:size]}
	joint := RaftConfiguration{Voters: ids[size:], JointNewVoters: ids[size:], JointOldVoters: ids[:size]}
	overlap := RaftConfiguration{Voters: ids[size/2 : size+size/2], JointNewVoters: ids[size/2 : size+size/2], JointOldVoters: ids[:size]}
	for _, tc := range []struct {
		cfg  RaftConfiguration
		acks []string
		want RaftQuorumDecision
	}{
		{stable, ids[:majority], RaftQuorumDecision{Acknowledged: majority, Required: majority, OldAcknowledged: majority, OldRequired: majority, Satisfied: true}},
		{joint, ids, RaftQuorumDecision{Acknowledged: 2 * size, OldAcknowledged: size, NewAcknowledged: size, OldRequired: majority, NewRequired: majority, Satisfied: true}},
		{overlap, ids[:size], RaftQuorumDecision{Acknowledged: size, OldAcknowledged: size, NewAcknowledged: size / 2, OldRequired: majority, NewRequired: majority}},
	} {
		acks := slices.Clone(tc.acks)
		for _, reversed := range []bool{false, true} {
			if reversed {
				slices.Reverse(acks)
			}
			n := testing.AllocsPerRun(10, func() {
				if got, err := tc.cfg.EvaluateQuorum(acks); err != nil || got != tc.want {
					t.Fatalf("got %+v, %v, want %+v", got, err, tc.want)
				}
			})
			if n != 0 {
				t.Errorf("%d acknowledgements reversed=%v: %v allocations", len(acks), reversed, n)
			}
		}
	}
	joint.Learners = []string{"learner"}
	for _, tc := range []struct {
		acks []string
		want string
	}{
		{[]string{ids[size-1], ids[2*size-1], " " + ids[size-1], "unknown"}, fmt.Sprintf("duplicate acknowledgement %q", ids[size-1])},
		{[]string{"learner", ids[0], ids[0]}, `"learner" is not a voter`},
		{[]string{ids[0], "unknown", ids[0]}, `"unknown" is not a voter`},
	} {
		if _, err := joint.EvaluateQuorum(tc.acks); !errors.Is(err, ErrRaftConfigurationMember) || err.Error() != ErrRaftConfigurationMember.Error()+": "+tc.want {
			t.Errorf("got %v, want %s", err, tc.want)
		}
	}
}

func TestTT005RaftConfigurationQuorumNormalization(t *testing.T) {
	for _, joint := range []bool{false, true} {
		cfg := tt005BenchmarkConfiguration(joint)
		acks := []string{"node-a", "node-b", "node-c"}
		want := RaftQuorumDecision{Acknowledged: 3, Required: 3, OldAcknowledged: 3, OldRequired: 3, Satisfied: true}
		if joint {
			acks = append(acks, "node-f")
			want = RaftQuorumDecision{Acknowledged: 4, OldAcknowledged: 3, OldRequired: 3, NewAcknowledged: 4, NewRequired: 4, Satisfied: true}
		}
		n := testing.AllocsPerRun(100, func() {
			if got, err := cfg.EvaluateQuorum(acks); err != nil || got != want {
				t.Fatalf("joint=%v: got %+v, %v, want %+v", joint, got, err, want)
			}
		})
		if n != 0 {
			t.Errorf("joint=%v: %v allocations, want zero", joint, n)
		}
		cfg.Learners = []string{"z", "x"}
		for _, ids := range [][]string{cfg.Voters, cfg.JointOldVoters, cfg.JointNewVoters} {
			if len(ids) > 1 {
				ids[0], ids[1] = ids[1], ids[0]
			}
		}
		before := cloneRaftConfiguration(cfg)
		if got, err := cfg.EvaluateQuorum(acks); err != nil || got != want || !reflect.DeepEqual(cfg, before) {
			t.Fatalf("unsorted joint=%v: got %+v, %v, input %+v", joint, got, err, cfg)
		}
	}
	cfg := RaftConfiguration{Voters: []string{"x", "x", ""}, Learners: []string{"x"}}
	if _, err := cfg.EvaluateQuorum([]string{"unknown"}); !errors.Is(err, ErrRaftConfigurationMember) || err.Error() != ErrRaftConfigurationMember.Error()+": invalid voters member" {
		t.Fatalf("sorted error precedence: %v", err)
	}
}

func TestTT005RaftConfigurationStoredMembersRemainPrivate(t *testing.T) {
	ids := []string{"a", "b", "c"}
	state, err := NewRaftConfigurationState(ids)
	if err != nil {
		t.Fatal(err)
	}
	ids[0] = "changed"
	if state.Snapshot().Voters[0] != "a" {
		t.Fatal("constructor retained caller voters")
	}
	entry, err := state.ProposeMembershipChange(1, RaftConfigurationChange{Kind: RaftConfigurationAddVoter, NodeID: "d"})
	if err != nil {
		t.Fatal(err)
	}
	want := cloneRaftConfiguration(entry.Configuration)
	if err := state.Apply(entry); err != nil {
		t.Fatal(err)
	}
	for _, ids := range [][]string{entry.Configuration.Voters, entry.Configuration.JointOldVoters, entry.Configuration.JointNewVoters} {
		ids[0] = "changed"
	}
	if got := state.Snapshot(); !reflect.DeepEqual(got, want) {
		t.Fatalf("apply retained caller members: %+v", got)
	}
}

func TestTT005RaftConfigurationJointConsensusRequiresBothQuorums(t *testing.T) {
	state, err := NewRaftConfigurationState([]string{"node-a", "node-b", "node-c"})
	if err != nil {
		t.Fatal(err)
	}
	entry, err := state.ProposeMembershipChange(4, RaftConfigurationChange{Kind: RaftConfigurationAddVoter, NodeID: "node-d"})
	if err != nil {
		t.Fatalf("ProposeMembershipChange() error = %v", err)
	}
	if !entry.Configuration.IsJoint() || entry.Configuration.Index != 1 || entry.Configuration.Term != 4 {
		t.Fatalf("joint entry = %#v", entry.Configuration)
	}
	if err := state.Apply(entry); err != nil {
		t.Fatalf("Apply(joint) error = %v", err)
	}
	joint := state.Snapshot()
	if got, want := joint.Voters, []string{"node-a", "node-b", "node-c", "node-d"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("joint voters = %#v, want %#v", got, want)
	}
	decision, err := joint.EvaluateQuorum([]string{"node-a", "node-b", "node-d"})
	if err != nil {
		t.Fatalf("EvaluateQuorum() error = %v", err)
	}
	if !decision.Satisfied || decision.OldAcknowledged != 2 || decision.NewAcknowledged != 3 {
		t.Fatalf("joint quorum decision = %#v, want both majorities", decision)
	}
	decision, err = joint.EvaluateQuorum([]string{"node-a", "node-b"})
	if err != nil {
		t.Fatalf("EvaluateQuorum(partial) error = %v", err)
	}
	if decision.Satisfied {
		t.Fatalf("partial joint quorum = %#v, want unsatisfied", decision)
	}

	finalize, err := state.ProposeMembershipFinalize(4)
	if err != nil {
		t.Fatalf("ProposeMembershipFinalize() error = %v", err)
	}
	if finalize.Configuration.IsJoint() || finalize.Configuration.Index != 2 {
		t.Fatalf("finalize entry = %#v", finalize.Configuration)
	}
	if err := state.Apply(finalize); err != nil {
		t.Fatalf("Apply(finalize) error = %v", err)
	}
	if got := state.Snapshot(); got.IsJoint() || got.Index != 2 || !reflect.DeepEqual(got.Voters, []string{"node-a", "node-b", "node-c", "node-d"}) {
		t.Fatalf("final configuration = %#v", got)
	}
}

func TestTT005RaftConfigurationAppliesLearnerChangesAndRejectsStaleEntries(t *testing.T) {
	state, err := NewRaftConfigurationState([]string{"node-a", "node-b", "node-c"})
	if err != nil {
		t.Fatal(err)
	}
	addLearner, err := state.ProposeMembershipChange(1, RaftConfigurationChange{Kind: RaftConfigurationAddLearner, NodeID: "node-d"})
	if err != nil {
		t.Fatalf("add learner proposal = %v", err)
	}
	if err := state.Apply(addLearner); err != nil {
		t.Fatalf("Apply(add learner) = %v", err)
	}
	if got := state.Snapshot().Learners; !reflect.DeepEqual(got, []string{"node-d"}) {
		t.Fatalf("learners = %#v, want node-d", got)
	}
	promote, err := state.ProposeMembershipChange(2, RaftConfigurationChange{Kind: RaftConfigurationPromoteLearner, NodeID: "node-d"})
	if err != nil {
		t.Fatalf("promote learner proposal = %v", err)
	}
	if err := state.Apply(promote); err != nil {
		t.Fatalf("Apply(promote) = %v", err)
	}
	if got := state.Snapshot(); !got.IsJoint() || !reflect.DeepEqual(got.Voters, []string{"node-a", "node-b", "node-c", "node-d"}) {
		t.Fatalf("promoted joint configuration = %#v", got)
	}
	if _, err := state.ProposeMembershipChange(2, RaftConfigurationChange{Kind: RaftConfigurationAddVoter, NodeID: "node-e"}); !errors.Is(err, ErrRaftConfigurationJointPending) {
		t.Fatalf("proposal during joint state = %v, want joint-pending error", err)
	}
	if err := state.Apply(addLearner); !errors.Is(err, ErrRaftConfigurationIndex) {
		t.Fatalf("stale entry error = %v, want index error", err)
	}
}

func TestTT005RaftConfigurationValidatesChangesAndClonesSnapshots(t *testing.T) {
	state, err := NewRaftConfigurationState([]string{"node-a", "node-b", "node-c"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewRaftConfigurationState([]string{"node-a", "node-a"}); !errors.Is(err, ErrRaftConfigurationInvalid) {
		t.Fatalf("duplicate initial voter error = %v", err)
	}
	if _, err := state.ProposeMembershipChange(1, RaftConfigurationChange{Kind: RaftConfigurationRemoveVoter, NodeID: "node-a"}); err != nil {
		t.Fatalf("remove voter proposal = %v", err)
	}
	if _, err := state.ProposeMembershipChange(1, RaftConfigurationChange{Kind: RaftConfigurationAddVoter, NodeID: "node-a"}); !errors.Is(err, ErrRaftConfigurationProposal) {
		t.Fatalf("second proposal error = %v, want proposal error", err)
	}
	snapshot := state.Snapshot()
	snapshot.Voters[0] = "mutated"
	if state.Snapshot().Voters[0] == "mutated" {
		t.Fatal("Snapshot() exposed mutable voter storage")
	}
	if _, err := snapshot.EvaluateQuorum([]string{"unknown"}); !errors.Is(err, ErrRaftConfigurationMember) {
		t.Fatalf("unknown quorum member error = %v, want member error", err)
	}
}
