package hatSql

import (
	"reflect"
	"strings"
	"testing"
)

func TestSQLAsofJoinChoosesLatestPriorMatch(t *testing.T) {
	left := []Row{
		{"symbol": "A", "at": int64(3)},
		{"symbol": "A", "at": int64(12)},
		{"symbol": "B", "at": int64(5)},
	}
	right := []Row{
		{"symbol": "A", "at": int64(1), "price": int64(10)},
		{"symbol": "A", "at": int64(10), "price": int64(20)},
		{"symbol": "A", "at": int64(15), "price": int64(30)},
		{"symbol": "B", "at": int64(7), "price": int64(70)},
	}
	resolver := SourceResolverFunc(func(_, key string) ([]Row, error) {
		switch key {
		case "trades":
			return left, nil
		case "quotes":
			return right, nil
		default:
			t.Fatalf("unexpected source %q", key)
			return nil, nil
		}
	})
	result, err := ExecuteSQLQuery(`FROM CACHE('trades') AS l ASOF JOIN CACHE('quotes') AS r ON l.symbol = r.symbol AND l.at >= r.at SELECT l.at, r.price ORDER BY l.at`, resolver)
	if err != nil {
		t.Fatalf("ASOF JOIN error = %v", err)
	}
	want := []Row{
		{"at": int64(3), "price": int64(10)},
		{"at": int64(12), "price": int64(20)},
	}
	if !reflect.DeepEqual(result.Rows, want) {
		t.Fatalf("ASOF JOIN rows = %#v, want %#v", result.Rows, want)
	}
}

func TestSQLAsofLeftJoinPreservesUnmatchedRowsAndStrictTime(t *testing.T) {
	left := []Row{
		{"symbol": "A", "at": int64(1)},
		{"symbol": "A", "at": int64(3)},
	}
	right := []Row{
		{"symbol": "A", "at": int64(1), "price": int64(10)},
		{"symbol": "A", "at": int64(2), "price": int64(20)},
	}
	resolver := SourceResolverFunc(func(_, key string) ([]Row, error) {
		if key == "trades" {
			return left, nil
		}
		return right, nil
	})
	result, err := ExecuteSQLQuery(`FROM CACHE('trades') AS l ASOF LEFT JOIN CACHE('quotes') AS r ON l.symbol = r.symbol AND l.at > r.at SELECT l.at, r.price ORDER BY l.at`, resolver)
	if err != nil {
		t.Fatalf("ASOF LEFT JOIN error = %v", err)
	}
	want := []Row{
		{"at": int64(1), "price": nil},
		{"at": int64(3), "price": int64(20)},
	}
	if !reflect.DeepEqual(result.Rows, want) {
		t.Fatalf("ASOF LEFT JOIN rows = %#v, want %#v", result.Rows, want)
	}
}

func TestSQLAsofJoinRejectsIncompleteTemporalCondition(t *testing.T) {
	_, err := ExecuteSQLQuery(`FROM CACHE('trades') AS l ASOF JOIN CACHE('quotes') AS r ON l.symbol = r.symbol SELECT l.symbol`, SourceResolverFunc(func(string, string) ([]Row, error) {
		return nil, nil
	}))
	if err == nil || !strings.Contains(err.Error(), "ASOF JOIN requires one equality and one temporal inequality") {
		t.Fatalf("incomplete ASOF JOIN error = %v", err)
	}
}

func TestCH043AsOfJoinCursorMatchesBinarySearch(t *testing.T) {
	type probe struct {
		key string
		at  int64
	}
	candidates := map[string][]sqlAsofJoinCandidate{
		"a": {{time: int64(1)}, {time: int64(1)}, {time: int64(3)}, {time: int64(5)}, {time: int64(5)}, {time: int64(8)}},
		"b": {{time: int64(0)}, {time: int64(2)}, {time: int64(2)}, {time: int64(4)}, {time: int64(9)}},
	}
	sequences := []struct {
		name   string
		probes []probe
	}{
		{
			name: "monotonic-interleaved",
			probes: []probe{
				{key: "a", at: 0}, {key: "b", at: 0}, {key: "a", at: 1}, {key: "b", at: 1},
				{key: "a", at: 1}, {key: "b", at: 2}, {key: "a", at: 3}, {key: "b", at: 4},
				{key: "a", at: 5}, {key: "b", at: 4}, {key: "a", at: 8}, {key: "b", at: 9},
				{key: "a", at: 9}, {key: "empty", at: 1}, {key: "empty", at: 2},
			},
		},
		{
			name: "out-of-order-interleaved",
			probes: []probe{
				{key: "a", at: 5}, {key: "b", at: 4}, {key: "a", at: 2}, {key: "empty", at: 1},
				{key: "b", at: 9}, {key: "a", at: 8}, {key: "b", at: 2}, {key: "a", at: 1},
				{key: "a", at: 9}, {key: "empty", at: 0},
			},
		},
	}

	for _, operator := range []string{"<=", "<", ">=", ">"} {
		for _, sequence := range sequences {
			t.Run(operator+"/"+sequence.name, func(t *testing.T) {
				cursors := make(map[string]sqlAsofJoinBoundaryCursor)
				for index, current := range sequence.probes {
					bucket := candidates[current.key]
					wantIndex, wantOK := sqlAsofJoinCandidateIndex(bucket, current.at, operator)
					cursor := cursors[current.key]
					gotIndex, gotOK := cursor.Index(bucket, current.at, operator)
					cursors[current.key] = cursor
					if gotIndex != wantIndex || gotOK != wantOK {
						t.Fatalf("probe %d (%s at %d): cursor = (%d, %v), binary search = (%d, %v)", index, current.key, current.at, gotIndex, gotOK, wantIndex, wantOK)
					}
				}
			})
		}
	}

	t.Run("operator-change", func(t *testing.T) {
		cursor := sqlAsofJoinBoundaryCursor{}
		for _, current := range []struct {
			at       int64
			operator string
		}{{at: 5, operator: "<="}, {at: 5, operator: ">"}, {at: 1, operator: "<"}, {at: 8, operator: ">="}} {
			bucket := candidates["a"]
			wantIndex, wantOK := sqlAsofJoinCandidateIndex(bucket, current.at, current.operator)
			gotIndex, gotOK := cursor.Index(bucket, current.at, current.operator)
			if gotIndex != wantIndex || gotOK != wantOK {
				t.Fatalf("at %d with %s: cursor = (%d, %v), binary search = (%d, %v)", current.at, current.operator, gotIndex, gotOK, wantIndex, wantOK)
			}
		}
	})
}
