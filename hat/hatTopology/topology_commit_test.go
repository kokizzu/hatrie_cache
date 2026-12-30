package hatTopology

import (
	"errors"
	"slices"
	"strconv"
	"testing"
)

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
