package hatSql

import (
	"context"
	"errors"
	"testing"
)

// Both access paths encounter the same source failure after the first row.
type limitByFailingSource struct{ failure error }

func (source limitByFailingSource) ResolveSQLSource(string, string) ([]Row, error) {
	return nil, source.failure
}

func (source limitByFailingSource) StreamSQLOrderedSource(_ context.Context, _, _, _ string, _, _, _ bool, visit func(Row) error) (bool, error) {
	if err := visit(Row{"region": "us", "score": int64(10)}); err != nil {
		return true, err
	}
	return true, source.failure
}

func TestSQLLimitByPreservesLateOrderedSourceError(t *testing.T) {
	source := limitByFailingSource{failure: errors.New("ordered source read failed")}
	for _, limit := range []string{"1", "2"} {
		t.Run("limit="+limit, func(t *testing.T) {
			callbacks := 0
			err := ExecuteSQLQueryRows(context.Background(), `FROM CACHE('events') AS src
				SELECT src.region AS region, src.score AS score
				ORDER BY src.score DESC LIMIT 1 BY src.region LIMIT `+limit,
				source, nil, SQLQueryOptions{}, func(_ []string, _ SQLRow) error {
					callbacks++
					return nil
				})
			if !errors.Is(err, source.failure) || callbacks != 0 {
				t.Fatalf("got error %v and %d callbacks, want source error before any callback", err, callbacks)
			}
		})
	}
}
