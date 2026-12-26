package hatSql

import (
	"os"
	"strings"
	"testing"
)

// The primary fixture runner instruments probe construction only in its private copy.
func TestFTS082(t *testing.T) {
	for _, tc := range []struct {
		name, literal      string
		rows, filters, hit int
		saturated, limit   bool
	}{
		{"firstMiss", "needle", 79, 79, 78, false, false},
		{"saturated", "needle", 79, 79, 78, true, false},
		{"utf8", "猫é", 79, 79, 78, false, false},
		{"long", strings.Repeat("abcdefgh", 5), 79, 79, 78, true, false},
		{"partial", "needle", 79, 15, 78, false, false},
		{"absent", "needle", 79, 0, 78, false, false},
		{"limit", "needle", 79, 79, 0, false, true},
		{"single", "needle", 1, 1, 0, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pattern := "%" + tc.literal + "%"
			q, err := parseSQLQueryParameters("FROM CACHE('events') AS src WHERE src.value LIKE '"+pattern+"' SELECT src.value", nil)
			if err != nil {
				t.Fatal(err)
			}
			if tc.limit {
				q.limit = 1
			}
			values := make([]any, tc.rows)
			filters := make([]ColumnarStringNGramBloomSegment, tc.filters)
			for i := range values {
				values[i] = "no"
			}
			values[tc.hit] = "prefix" + tc.literal
			for i := range filters {
				if tc.saturated {
					for j := range filters[i].Bits {
						filters[i].Bits[j] = ^uint64(0)
					}
				} else {
					filters[i].Add(values[i].(string))
				}
			}
			batch := ColumnarBatch{Rows: tc.rows, Columns: map[string][]any{"value": values}}
			segments := &ColumnarNumericSegments{RowsPerSegment: 1,
				StringNGramBloomFilters: map[string][]ColumnarStringNGramBloomSegment{"value": filters}}
			FTS082Calls = 0
			got, matched, scanned := sqlColumnarStringNGramMaterialize(q, batch, []string{"value"}, segments, "value", pattern, tc.literal, false)
			grams := len(tc.literal) - 2
			wantScanned, calls := tc.rows-tc.filters, tc.filters
			switch {
			case tc.saturated:
				wantScanned, calls = tc.rows, tc.rows*grams
			case tc.limit:
				wantScanned, calls = 1, grams
			case tc.hit < tc.filters:
				wantScanned++
				calls += grams - 1
			}
			if os.Getenv("FTS082_ARM") == "reuse" && tc.filters > 0 && !tc.limit {
				if tc.saturated {
					calls -= (tc.filters - 1) * min(8, grams)
				} else {
					calls -= tc.filters - 1
				}
			}
			if matched != 1 || scanned != wantScanned || len(got.Rows) != 1 || got.Rows[0]["value"] != values[tc.hit] || FTS082Calls != calls {
				t.Fatalf("matched=%d scanned=%d/%d calls=%d/%d result=%v", matched, scanned, wantScanned, FTS082Calls, calls, got)
			}
			t.Logf("probes=%d scanned=%d", calls, scanned)
		})
	}
}
