package hatDataStructure

import (
	"math"
	"testing"
)

func TestFTS093LengthReuse(t *testing.T) {
	// MatchAny and MatchRankedInto visit the same ascending posting union.
	// Count adjacent lengths on an immutable fixture, outside timed runs.
	check := func(index *TokenPostingsIndex, query string, wantRows, wantHits int) {
		t.Helper()
		rows := index.MatchAny(query)
		hits := 0
		var last uint32
		for i, row := range rows {
			if i > 0 && rows[i-1] >= row {
				t.Fatal("posting order changed")
			}
			length := index.ranking.documents[row].length
			if i > 0 && length == last {
				hits++
			}
			last = length
		}
		t.Logf("%q rows=%d hits=%d misses=%d", query, len(rows), hits, len(rows)-hits)
		if len(rows) != wantRows || hits != wantHits {
			t.Fatalf("expected %d rows and %d adjacent repeats", wantRows, wantHits)
		}
		for _, options := range []TokenPostingsRankOptions{
			{Limit: 10}, {Limit: 100}, {Limit: 13, K1: 2.75, B: 1},
			{Limit: 7, K1: math.MaxFloat64}, {B: math.NaN()},
		} {
			prefix := []TokenPostingsRankedRow{{Row: 999999, Score: -1}}
			got, err := index.MatchRankedInto(prefix[:1:1], query, options)
			want, wantErr := chu48RankedExhaustiveReference(index, prefix[:1:1], query, options)
			if !errorsSame(err, wantErr) || !sameCHU48RankedRows(got, want) {
				t.Fatalf("%q options %+v: ranked score, order, prefix or error differs", query, options)
			}
		}
	}
	index := buildCHU48RankedTokenPostingsIndex(ch025BenchmarkDocuments())
	check(index, "needle rare", 2143, 2119)
	check(index, "common needle", 100000, 95760)
	check(index, "common needle rare", 100000, 95760)
	control := NewRankedTokenPostingsIndex()
	for i := uint32(0); i < 256; i++ {
		control.Upsert(i, []string{"token", "token token"}[i%2])
	}
	check(control, "token token", 256, 0)
	for i := uint32(0); i < 256; i += 2 {
		control.Upsert(i, "token token")
	}
	check(control, "token token", 256, 255)
	control.Delete(0)
	check(control, "token", 255, 254)
	check(control, "absent", 0, 0)
}
