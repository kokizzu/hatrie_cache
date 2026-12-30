package hatTopology

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
)

func TestPartitionOwnershipDecisionMembership(t *testing.T) {
	expected := PartitionOwnership{Primary: "a", TopologyFingerprint: "fp"}
	decision := PartitionOwnershipConsensusDecision{
		Ownership: expected, Voters: []string{"a", "b", "c", "d"}, Required: 2, Satisfied: true,
	}
	for _, tc := range []struct {
		ack, reject []string
		want        string
	}{
		{[]string{"a", "c"}, []string{"b", "d"}, ""},
		{[]string{"d", " a "}, []string{" c ", "b"}, ""},
		{[]string{"a", "c"}, []string{"c"}, `voter "c" is both acknowledged and rejected`},
		{[]string{"a"}, []string{" a "}, `voter "a" is both acknowledged and rejected`},
		{[]string{"a"}, []string{"a", "x"}, `rejected voter "x" is not a voter`},
		{[]string{"a", "b"}, []string{"c", " c "}, `duplicate rejected voter "c"`},
		{[]string{"a", "a"}, []string{"x"}, `duplicate acknowledged voter "a"`},
		{[]string{"a", "x"}, []string{" "}, `acknowledged voter "x" is not a voter`},
		{[]string{"b"}, []string{"c"}, "acknowledgement threshold is not satisfied"},
	} {
		decision.Acknowledged, decision.Rejected = tc.ack, tc.reject
		err := ValidatePartitionOwnershipConsensusDecision(decision, expected)
		if tc.want == "" && err == nil {
			continue
		}
		if !errors.Is(err, ErrPartitionOwnershipConsensusInvalid) || err.Error() != ErrPartitionOwnershipConsensusInvalid.Error()+": "+tc.want {
			t.Errorf("ack %v reject %v: got %v, want %q", tc.ack, tc.reject, err, tc.want)
		}
	}
	decision.Acknowledged, decision.Rejected = []string{"a", "b"}, []string{"c"}
	decision.Voters = append(decision.Voters, " d ")
	if err := ValidatePartitionOwnershipConsensusDecision(decision, expected); !errors.Is(err, ErrPartitionOwnershipConsensusInvalid) {
		t.Fatalf("trailing duplicate voter: %v", err)
	}
}

func TestPartitionOwnershipDecisionAllocations(t *testing.T) {
	expected := PartitionOwnership{Primary: "a", TopologyFingerprint: "fp", Replicas: []string{"b"}}
	voters := make([]string, 256)
	for i := range voters {
		voters[i] = fmt.Sprintf("v%03d", i)
	}
	for _, rejected := range []int{0, 64, 127} {
		decision := PartitionOwnershipConsensusDecision{
			Ownership: expected, Voters: voters, Required: 129, Satisfied: true,
			Acknowledged: voters[:129], Rejected: voters[256-rejected:],
		}
		got := testing.AllocsPerRun(20, func() {
			if err := ValidatePartitionOwnershipConsensusDecision(decision, expected); err != nil {
				t.Fatal(err)
			}
		})
		if got != 0 {
			t.Errorf("%d rejections: %v allocations, want zero", rejected, got)
		}
	}
}

func TestPartitionOwnershipOrderedVotes(t *testing.T) {
	expected := PartitionOwnership{Primary: "a", TopologyFingerprint: "fp", Replicas: []string{"b"}}
	policy := TopologyConsensusPolicy{Voters: make([]string, 256)}
	votes := make([]PartitionOwnershipConsensusVote, len(policy.Voters))
	for i := range votes {
		id := fmt.Sprintf("v%03d", i)
		policy.Voters[i] = " " + id
		votes[i] = PartitionOwnershipConsensusVote{NodeID: id + " ", Ownership: expected, Accepted: true}
	}
	votes[127].Accepted = false
	votes[128].Ownership.FencingToken++
	for _, start := range []int{0, 127, 255, 256} {
		var got PartitionOwnershipConsensusDecision
		allocs := testing.AllocsPerRun(20, func() {
			var err error
			got, err = EvaluatePartitionOwnershipConsensus(policy, expected, votes[start:])
			if err != nil {
				t.Fatal(err)
			}
		})
		want := PartitionOwnershipConsensusDecision{Ownership: expected, Required: 129, Acknowledged: []string{}, Rejected: []string{}}
		for i := range votes {
			id := fmt.Sprintf("v%03d", i)
			want.Voters = append(want.Voters, id)
			if i < start {
				continue
			}
			if i == 127 || i == 128 {
				want.Rejected = append(want.Rejected, id)
			} else {
				want.Acknowledged = append(want.Acknowledged, id)
			}
		}
		want.Satisfied = len(want.Acknowledged) >= want.Required
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("start %d: unexpected decision %#v", start, got)
		}
		limit := 4
		if start == len(votes) {
			limit = 2
		}
		if allocs > float64(limit) {
			t.Errorf("start %d: %v allocations, want at most %d", start, allocs, limit)
		}
	}
}

func TestPartitionOwnershipOrderedFallbackErrors(t *testing.T) {
	expected := PartitionOwnership{Primary: "a", TopologyFingerprint: "fp"}
	policy := TopologyConsensusPolicy{Voters: []string{"a", "b", "c"}}
	votes := []PartitionOwnershipConsensusVote{{NodeID: "b", Ownership: expected}, {NodeID: "a", Ownership: expected}, {NodeID: " b "}}
	check := func(message string) {
		t.Helper()
		_, err := EvaluatePartitionOwnershipConsensus(policy, expected, votes)
		if !errors.Is(err, ErrPartitionOwnershipConsensusInvalid) || err.Error() != ErrPartitionOwnershipConsensusInvalid.Error()+": "+message {
			t.Fatalf("got %v, want %s", err, message)
		}
	}
	check(`duplicate vote from "b"`)
	votes[0].Ownership.Primary = ""
	check(`vote from "b": ` + ErrPartitionOwnershipConsensusInvalid.Error() + ": primary is required")
	policy.Voters = []string{"a", "c", "b", " a ", ""}
	check(`duplicate voter "a"`)
}

func TestPartitionOwnershipSparseVotes(t *testing.T) {
	expected := PartitionOwnership{Primary: "a", TopologyFingerprint: "fp", Replicas: []string{"b"}}
	policy := TopologyConsensusPolicy{Voters: []string{"d", " c ", "b", "a"}, Required: 2}
	stale := expected
	stale.FencingToken++
	votes := []PartitionOwnershipConsensusVote{
		{NodeID: " d ", Ownership: expected},
		{NodeID: "c", Ownership: stale, Accepted: true},
		{NodeID: " a ", Ownership: expected, Accepted: true},
	}
	got, err := EvaluatePartitionOwnershipConsensus(policy, expected, votes)
	want := PartitionOwnershipConsensusDecision{
		Ownership: expected, Voters: []string{"a", "b", "c", "d"}, Required: 2,
		Acknowledged: []string{"a"}, Rejected: []string{"c", "d"},
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("sparse decision = %#v, %v, want %#v", got, err, want)
	}
	// A rejected vote still occupies its slot. Duplicate and unknown IDs
	// must fail before the malformed ownership on the extra vote.
	for id, message := range map[string]string{"d": `duplicate vote from "d"`, "x": `"x" is not a voter`} {
		invalid := append(votes, PartitionOwnershipConsensusVote{NodeID: id})
		decision, err := EvaluatePartitionOwnershipConsensus(policy, expected, invalid)
		if !errors.Is(err, ErrPartitionOwnershipConsensusInvalid) || err.Error() != ErrPartitionOwnershipConsensusInvalid.Error()+": "+message ||
			!reflect.DeepEqual(decision, PartitionOwnershipConsensusDecision{}) {
			t.Fatalf("extra vote %q: %#v, %v", id, decision, err)
		}
	}
}

func TestPartitionOwnershipVoteAllocations(t *testing.T) {
	expected := PartitionOwnership{Primary: "a", TopologyFingerprint: "fp", Replicas: []string{"b"}}
	policy := TopologyConsensusPolicy{Voters: make([]string, 256)}
	votes := make([]PartitionOwnershipConsensusVote, len(policy.Voters))
	for i := range votes {
		id := fmt.Sprintf("v%03d", i)
		policy.Voters[i] = id
		votes[len(votes)-1-i] = PartitionOwnershipConsensusVote{NodeID: id, Ownership: expected, Accepted: true}
	}
	for _, n := range []int{1, 4, 256} {
		got := testing.AllocsPerRun(20, func() {
			decision, err := EvaluatePartitionOwnershipConsensus(policy, expected, votes[:n])
			if err != nil || len(decision.Acknowledged) != n || len(decision.Rejected) != 0 || decision.Satisfied != (n >= 129) {
				t.Fatalf("%d votes: %#v, %v", n, decision, err)
			}
		})
		limit := 8
		if n == len(votes) {
			limit = 12
		}
		if got > float64(limit) {
			t.Errorf("%d votes: %v allocations, want at most %d", n, got, limit)
		}
	}
}

func TestPartitionOwnershipReplicaValidation(t *testing.T) {
	ownership := PartitionOwnership{Primary: "p", TopologyFingerprint: "fp"}
	for _, tc := range []struct {
		replicas []string
		want     string
	}{
		{[]string{"a", "b", "c", "c"}, `duplicate replica "c"`},
		{[]string{"a", "c", "d", "a", "p"}, `duplicate replica "a"`},
		{[]string{"a", "d", "b", "c", "d", ""}, `duplicate replica "d"`},
		{[]string{"d", "b", "c", "b"}, `duplicate replica "b"`},
		{[]string{"b", "a", "p", "a"}, "primary is also a replica"},
		{[]string{"b", "a", " a", "p"}, "replica name is empty"},
	} {
		ownership.Replicas = tc.replicas
		before := append([]string(nil), tc.replicas...)
		// Metadata must fail before the empty voter policy is examined.
		_, err := EvaluatePartitionOwnershipConsensus(TopologyConsensusPolicy{}, ownership, nil)
		if !errors.Is(err, ErrPartitionOwnershipConsensusInvalid) || err.Error() != ErrPartitionOwnershipConsensusInvalid.Error()+": "+tc.want {
			t.Errorf("%v: got %v, want %s", before, err, tc.want)
		}
		if !reflect.DeepEqual(before, ownership.Replicas) {
			t.Fatal("validation mutated replicas")
		}
	}
}

func TestPartitionOwnershipReplicaValidationAllocations(t *testing.T) {
	ordered := make([]string, 256)
	for i := range ordered {
		ordered[i] = fmt.Sprintf("r%03d", i)
	}
	for _, replicas := range [][]string{nil, {"b"}, {"c", "a", "b"}, ordered} {
		ownership := PartitionOwnership{Primary: "p", TopologyFingerprint: "fp", Replicas: replicas}
		before := append([]string(nil), replicas...)
		got := testing.AllocsPerRun(10, func() {
			if err := validatePartitionOwnershipConsensusMetadata(ownership); err != nil {
				t.Fatal(err)
			}
		})
		if got != 0 || !reflect.DeepEqual(before, replicas) {
			t.Fatalf("%d replicas: %v allocations, input changed = %v", len(replicas), got, !reflect.DeepEqual(before, replicas))
		}
	}
}

func TestEvaluatePartitionOwnershipConsensusBindsExactMetadata(t *testing.T) {
	expected := PartitionOwnership{
		ShardID:             7,
		Primary:             "node-a",
		Replicas:            []string{"node-b", "node-c"},
		TopologyFingerprint: "topology-v7",
		FencingToken:        12,
	}
	policy := TopologyConsensusPolicy{Voters: []string{"node-c", "node-a", "node-b"}}
	votes := []PartitionOwnershipConsensusVote{
		{NodeID: "node-c", Accepted: true, Ownership: expected},
		{NodeID: "node-a", Accepted: true, Ownership: expected},
		{NodeID: "node-b", Accepted: true, Ownership: PartitionOwnership{
			ShardID:             expected.ShardID,
			Primary:             "node-old",
			Replicas:            append([]string(nil), expected.Replicas...),
			TopologyFingerprint: expected.TopologyFingerprint,
			FencingToken:        expected.FencingToken,
		}},
	}

	decision, err := EvaluatePartitionOwnershipConsensus(policy, expected, votes)
	if err != nil {
		t.Fatalf("EvaluatePartitionOwnershipConsensus() error = %v", err)
	}
	wantAcknowledged := []string{"node-a", "node-c"}
	wantRejected := []string{"node-b"}
	if !reflect.DeepEqual(decision.Acknowledged, wantAcknowledged) {
		t.Fatalf("acknowledged = %#v, want %#v", decision.Acknowledged, wantAcknowledged)
	}
	if !reflect.DeepEqual(decision.Rejected, wantRejected) {
		t.Fatalf("rejected = %#v, want %#v", decision.Rejected, wantRejected)
	}
	if !decision.Satisfied || decision.Required != 2 {
		t.Fatalf("decision = %#v, want satisfied strict majority", decision)
	}
	if err := ValidatePartitionOwnershipConsensusDecision(decision, expected); err != nil {
		t.Fatalf("ValidatePartitionOwnershipConsensusDecision() error = %v", err)
	}
}

func TestEvaluatePartitionOwnershipConsensusRejectsAnyOwnershipMetadataMismatch(t *testing.T) {
	expected := PartitionOwnership{
		ShardID:             3,
		Primary:             "node-a",
		Replicas:            []string{"node-b", "node-c"},
		TopologyFingerprint: "topology-v3",
		FencingToken:        8,
	}
	variants := []PartitionOwnership{
		{ShardID: 3, Primary: "node-a", Replicas: []string{"node-c", "node-b"}, TopologyFingerprint: "topology-v3", FencingToken: 8},
		{ShardID: 3, Primary: "node-a", Replicas: []string{"node-b", "node-c"}, TopologyFingerprint: "topology-v2", FencingToken: 8},
		{ShardID: 3, Primary: "node-a", Replicas: []string{"node-b", "node-c"}, TopologyFingerprint: "topology-v3", FencingToken: 7},
		{ShardID: 4, Primary: "node-a", Replicas: []string{"node-b", "node-c"}, TopologyFingerprint: "topology-v3", FencingToken: 8},
	}
	for index, ownership := range variants {
		decision, err := EvaluatePartitionOwnershipConsensus(
			TopologyConsensusPolicy{Voters: []string{"node-a", "node-b"}, Required: 2},
			expected,
			[]PartitionOwnershipConsensusVote{
				{NodeID: "node-a", Accepted: true, Ownership: expected},
				{NodeID: "node-b", Accepted: true, Ownership: ownership},
			},
		)
		if err != nil {
			t.Fatalf("variant %d: EvaluatePartitionOwnershipConsensus() error = %v", index, err)
		}
		if decision.Satisfied {
			t.Fatalf("variant %d: mismatched metadata satisfied consensus: %#v", index, decision)
		}
	}
}

func TestEvaluatePartitionOwnershipConsensusIsDeterministicAndDoesNotMutateInputs(t *testing.T) {
	expected := PartitionOwnership{ShardID: 1, Primary: "a", Replicas: []string{"b"}, TopologyFingerprint: "fp", FencingToken: 2}
	policy := TopologyConsensusPolicy{Voters: []string{"c", "a", "b"}, Required: 2}
	votes := []PartitionOwnershipConsensusVote{
		{NodeID: "c", Accepted: false, Ownership: expected},
		{NodeID: "b", Accepted: true, Ownership: expected},
		{NodeID: "a", Accepted: true, Ownership: expected},
	}
	policyBefore := append([]string(nil), policy.Voters...)
	votesBefore := append([]PartitionOwnershipConsensusVote(nil), votes...)
	first, err := EvaluatePartitionOwnershipConsensus(policy, expected, votes)
	if err != nil {
		t.Fatalf("first evaluation error = %v", err)
	}
	second, err := EvaluatePartitionOwnershipConsensus(policy, expected, votes)
	if err != nil {
		t.Fatalf("second evaluation error = %v", err)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("decisions differ: first=%#v second=%#v", first, second)
	}
	if !reflect.DeepEqual(policy.Voters, policyBefore) || !reflect.DeepEqual(votes, votesBefore) {
		t.Fatal("consensus evaluation mutated caller inputs")
	}
	expected.Replicas[0] = "mutated"
	if first.Ownership.Replicas[0] != "b" {
		t.Fatalf("decision ownership aliases expected replicas: %#v", first.Ownership.Replicas)
	}
}

func TestPartitionOwnershipConsensusRejectsMalformedVotesAndDecisionReuse(t *testing.T) {
	expected := PartitionOwnership{ShardID: 1, Primary: "a", TopologyFingerprint: "fp"}
	basePolicy := TopologyConsensusPolicy{Voters: []string{"a", "b"}, Required: 2}
	tests := []struct {
		name  string
		votes []PartitionOwnershipConsensusVote
		want  error
	}{
		{name: "unknown voter", votes: []PartitionOwnershipConsensusVote{{NodeID: "x", Ownership: expected}}, want: ErrPartitionOwnershipConsensusInvalid},
		{name: "duplicate voter", votes: []PartitionOwnershipConsensusVote{{NodeID: "a", Ownership: expected}, {NodeID: "a", Ownership: expected}}, want: ErrPartitionOwnershipConsensusInvalid},
		{name: "empty primary", votes: []PartitionOwnershipConsensusVote{{NodeID: "a", Ownership: PartitionOwnership{ShardID: 1, TopologyFingerprint: "fp"}}}, want: ErrPartitionOwnershipConsensusInvalid},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := EvaluatePartitionOwnershipConsensus(basePolicy, expected, test.votes)
			if !errors.Is(err, test.want) {
				t.Fatalf("error = %v, want %v", err, test.want)
			}
		})
	}

	decision, err := EvaluatePartitionOwnershipConsensus(basePolicy, expected, []PartitionOwnershipConsensusVote{
		{NodeID: "a", Accepted: true, Ownership: expected},
		{NodeID: "b", Accepted: true, Ownership: expected},
	})
	if err != nil {
		t.Fatalf("valid evaluation error = %v", err)
	}
	wrong := expected
	wrong.FencingToken++
	if err := ValidatePartitionOwnershipConsensusDecision(decision, wrong); !errors.Is(err, ErrPartitionOwnershipConsensusInvalid) {
		t.Fatalf("wrong expected ownership error = %v, want ErrPartitionOwnershipConsensusInvalid", err)
	}
	decision.Acknowledged = append(decision.Acknowledged, decision.Acknowledged[0])
	if err := ValidatePartitionOwnershipConsensusDecision(decision, expected); !errors.Is(err, ErrPartitionOwnershipConsensusInvalid) {
		t.Fatalf("duplicate acknowledgement error = %v, want ErrPartitionOwnershipConsensusInvalid", err)
	}
}

func TestEvaluatePartitionOwnershipConsensusRejectsNonCanonicalMetadata(t *testing.T) {
	expected := PartitionOwnership{ShardID: 1, Primary: "a", Replicas: []string{"b"}, TopologyFingerprint: "fp"}
	variants := []PartitionOwnership{
		{ShardID: 1, Primary: " a", Replicas: []string{"b"}, TopologyFingerprint: "fp"},
		{ShardID: 1, Primary: "a", Replicas: []string{" b"}, TopologyFingerprint: "fp"},
		{ShardID: 1, Primary: "a", Replicas: []string{"a"}, TopologyFingerprint: "fp"},
		{ShardID: 1, Primary: "a", Replicas: []string{"b"}, TopologyFingerprint: " fp"},
	}
	for index, ownership := range variants {
		_, err := EvaluatePartitionOwnershipConsensus(
			TopologyConsensusPolicy{Voters: []string{"a"}},
			expected,
			[]PartitionOwnershipConsensusVote{{NodeID: "a", Accepted: true, Ownership: ownership}},
		)
		if !errors.Is(err, ErrPartitionOwnershipConsensusInvalid) {
			t.Errorf("variant %d: error = %v, want ErrPartitionOwnershipConsensusInvalid", index, err)
		}
	}
}

func TestValidatePartitionOwnershipConsensusDecisionRequiresQuorum(t *testing.T) {
	expected := PartitionOwnership{ShardID: 1, Primary: "a", TopologyFingerprint: "fp"}
	decision, err := EvaluatePartitionOwnershipConsensus(
		TopologyConsensusPolicy{Voters: []string{"a", "b", "c"}},
		expected,
		[]PartitionOwnershipConsensusVote{{NodeID: "a", Accepted: true, Ownership: expected}},
	)
	if err != nil {
		t.Fatalf("evaluation error = %v", err)
	}
	if decision.Satisfied {
		t.Fatal("decision unexpectedly satisfied quorum")
	}
	if err := ValidatePartitionOwnershipConsensusDecision(decision, expected); !errors.Is(err, ErrPartitionOwnershipConsensusUnsatisfied) {
		t.Fatalf("validation error = %v, want ErrPartitionOwnershipConsensusUnsatisfied", err)
	}
}
