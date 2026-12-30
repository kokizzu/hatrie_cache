package hatTopology

import (
	"errors"
	"testing"
)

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
