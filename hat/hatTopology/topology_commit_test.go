package hatTopology

import (
	"errors"
	"reflect"
	"slices"
	"strconv"
	"testing"
)

func TestEvaluateTopologyConsensusParity(t *testing.T) {
	policy := TopologyConsensusPolicy{Voters: []string{" c ", "a", "d", "b"}}
	votes := []TopologyConsensusVote{
		{NodeID: " d ", Accepted: true, ExpectedFingerprint: "old", CandidateFingerprint: " new "},
		{NodeID: "b", Accepted: true, ExpectedFingerprint: "other", CandidateFingerprint: "new"},
		{NodeID: "a", Accepted: true, ExpectedFingerprint: " old ", CandidateFingerprint: "new"},
		{NodeID: "c"},
	}
	want := TopologyConsensusDecision{
		ExpectedFingerprint: "old", CandidateFingerprint: "new", Required: 3,
		Voters: []string{"a", "b", "c", "d"}, Acknowledged: []string{"a", "d"}, Rejected: []string{"b", "c"},
	}
	for _, required := range []int{0, 2} {
		policy.Required = required
		if required != 0 {
			want.Required, want.Satisfied = required, true
		}
		got, err := EvaluateTopologyConsensus(policy, " old ", "new ", votes)
		if err != nil || !reflect.DeepEqual(got, want) || cap(got.Acknowledged) != 4 || cap(got.Rejected) != 4 {
			t.Fatalf("got %+v, %v, want %+v", got, err, want)
		}
		got.Voters[0] = "changed"
		got.Acknowledged[0] = "changed"
		if policy.Voters[0] != " c " || votes[0].NodeID != " d " {
			t.Fatal("changed caller input")
		}
	}
	for _, tc := range []struct {
		voters, ids []string
		want        string
	}{
		{[]string{"a", " b ", "a", ""}, nil, `duplicate voter "a"`},
		{[]string{"a", "b"}, []string{" b ", "b", "x"}, `duplicate vote from "b"`},
		{[]string{"a", "b"}, []string{" x ", "x"}, `"x" is not a voter`},
		{[]string{"a", "b"}, []string{" ", "x"}, "vote node name is empty"},
	} {
		var invalid []TopologyConsensusVote
		for _, id := range tc.ids {
			invalid = append(invalid, TopologyConsensusVote{NodeID: id})
		}
		got, err := EvaluateTopologyConsensus(TopologyConsensusPolicy{Voters: tc.voters}, "a", "b", invalid)
		if !errors.Is(err, ErrTopologyConsensusInvalid) || err.Error() != ErrTopologyConsensusInvalid.Error()+": "+tc.want || !reflect.DeepEqual(got, TopologyConsensusDecision{}) {
			t.Fatalf("%+v: got %+v, %v", tc, got, err)
		}
	}
}

func TestEvaluateTopologyConsensusAllocations(t *testing.T) {
	for _, n := range []int{3, 16, 256} {
		var policy TopologyConsensusPolicy
		var votes []TopologyConsensusVote
		for i := range n {
			id := strconv.Itoa(1000 + i)
			policy.Voters = append(policy.Voters, id)
			votes = append(votes, TopologyConsensusVote{NodeID: id, ExpectedFingerprint: "a", CandidateFingerprint: "b", Accepted: true})
		}
		for _, count := range []int{0, 1, n} {
			for _, reverse := range []bool{false, true} {
				batch := slices.Clone(votes[n-count:])
				if reverse {
					slices.Reverse(batch)
				}
				cost := testing.AllocsPerRun(100, func() {
					got, err := EvaluateTopologyConsensus(policy, "a", "b", batch)
					if err != nil || !slices.Equal(got.Acknowledged, policy.Voters[n-count:]) || got.Rejected == nil ||
						got.Acknowledged == nil || len(got.Rejected) != 0 || got.Satisfied != (count > n/2) {
						t.Fatalf("got %+v, %v", got, err)
					}
				})
				limit := 3
				if count == 0 {
					limit = 1
				} else if reverse && count > 8 {
					limit = 6
				}
				if cost > float64(limit) {
					t.Errorf("%d voters %d votes reverse=%v: %.0f allocations, want <=%d", n, count, reverse, cost, limit)
				}
			}
		}
	}
}

func TestValidateTopologyConsensusDecisionOrder(t *testing.T) {
	for _, tc := range []struct {
		voters, ack []string
		required    int
		want        string
	}{
		{[]string{" a ", "b", "c", " d"}, []string{"a", " c "}, 2, ""},
		{[]string{"c", "a", "b"}, []string{" b ", "a"}, 2, ""},
		{[]string{"a", "b"}, []string{"b", "a"}, 2, ""},
		{[]string{"a", "a"}, []string{"x"}, 2, "acknowledgement threshold is not satisfied"},
		{[]string{"a"}, []string{"a", "a"}, 2, "voter threshold is invalid"},
		{[]string{"a", " "}, []string{"a"}, 1, "voter name is empty"},
		{[]string{"a", "b", " a "}, []string{"x"}, 1, `duplicate voter "a"`},
		{[]string{"a", " a "}, []string{"a"}, 1, `duplicate voter "a"`},
		{[]string{"a", "b"}, []string{"a", " "}, 1, "acknowledged voter name is empty"},
		{[]string{"a", "b"}, []string{"x", "x"}, 1, `acknowledged node "x" is not a voter`},
		{[]string{"a", "b"}, []string{"a", "b", " a ", "x"}, 1, `duplicate acknowledged voter "a"`},
	} {
		d := TopologyConsensusDecision{
			Voters: slices.Clone(tc.voters), Acknowledged: slices.Clone(tc.ack), Required: tc.required,
			Satisfied: true, ExpectedFingerprint: "old", CandidateFingerprint: "new",
		}
		err := ValidateTopologyConsensusDecision(d, " old ", "new ")
		if !slices.Equal(tc.voters, d.Voters) || !slices.Equal(tc.ack, d.Acknowledged) {
			t.Fatal("validation changed caller slices")
		}
		if tc.want == "" && err == nil {
			continue
		}
		if !errors.Is(err, ErrTopologyConsensusInvalid) || err.Error() != ErrTopologyConsensusInvalid.Error()+": "+tc.want {
			t.Fatalf("%+v: got %v", tc, err)
		}
	}
}

func TestValidateTopologyConsensusDecisionAllocations(t *testing.T) {
	for _, n := range []int{3, 16, 256} {
		d := TopologyConsensusDecision{Required: n/2 + 1, Satisfied: true, ExpectedFingerprint: "a", CandidateFingerprint: "b"}
		for i := range n {
			id := strconv.Itoa(1000 + i)
			d.Voters = append(d.Voters, id)
			if i%2 == 0 || i == n-1 {
				d.Acknowledged = append(d.Acknowledged, id)
			}
		}
		for _, reverse := range []bool{false, true} {
			limit := 0.0
			if reverse {
				slices.Reverse(d.Acknowledged)
				if n > 8 {
					limit = 3
				}
			}
			cost := testing.AllocsPerRun(100, func() {
				if err := ValidateTopologyConsensusDecision(d, "a", "b"); err != nil {
					t.Fatal(err)
				}
			})
			if cost > limit {
				t.Errorf("%d voters reverse=%v: %.0f allocations, want <=%.0f", n, reverse, cost, limit)
			}
		}
	}
}

func TestValidateTopologyTransition(t *testing.T) {
	for _, tc := range []struct {
		expected, current, candidate string
		token                        uint64
		want                         error
	}{
		{"a", "", "", 2, ErrTopologyCommitInvalid},
		{"a", "a", "", 2, ErrTopologyCommitInvalid},
		{"a", "", "b", 2, ErrTopologyCommitInvalid},
		{" ", "a", "a", 1, ErrTopologyCommitInvalid},
		{"old", "a", "a", 1, nil},
		{"old", "a", "b", 1, ErrTopologyCommitConflict},
		{" a ", "a", "b", 1, ErrTopologyCommitStale},
		{" a ", "a", "b", 2, nil},
	} {
		got := ValidateTopologyTransition(tc.expected, tc.current, tc.candidate, 1, tc.token)
		if !errors.Is(got, tc.want) {
			t.Errorf("%+v: got %v", tc, got)
		}
	}
}
