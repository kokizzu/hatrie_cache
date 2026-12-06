package hatSql_test

import (
	"fmt"
	"testing"

	"hatrie_cache/hat/hatSql"
)

func TestMZ038LargePageSnapshotIsolation(t *testing.T) {
	const rowCount = 1100
	const pageOffset = 31
	const pageLimit = 1024

	table := newSortedArrangementTable(t, "mz038_large_page")
	for row := 0; row < rowCount; row++ {
		key := fmt.Sprintf("row-%04d", row)
		values := []hatSql.TypedTableValue{
			hatSql.TypedString(fmt.Sprintf("team-%02d", row%17)),
			hatSql.TypedInt64(int64(row)),
		}
		if _, err := table.Upsert(key, values); err != nil {
			t.Fatal(err)
		}
	}
	arrangement, err := hatSql.NewTypedTableSortedArrangement(table, hatSql.TypedTableSortedArrangementDefinition{Field: "score"})
	if err != nil {
		t.Fatal(err)
	}

	page := arrangement.RowsPage(pageOffset, pageLimit)
	if len(page) != pageLimit {
		t.Fatalf("page length = %d, want %d", len(page), pageLimit)
	}
	for index, row := range page {
		wantScore := int64(pageOffset + index)
		wantKey := fmt.Sprintf("row-%04d", wantScore)
		if row.Key != wantKey || row.Values[1].Int64 != wantScore {
			t.Fatalf("page row %d = (%q, %d), want (%q, %d)", index, row.Key, row.Values[1].Int64, wantKey, wantScore)
		}
		if cap(row.Values) != len(row.Values) {
			t.Fatalf("page row %d values capacity = %d, want length %d", index, cap(row.Values), len(row.Values))
		}
	}

	page[0].Values[0] = hatSql.TypedString("changed")
	if got := page[1].Values[0].String; got != "team-15" {
		t.Fatalf("mutating row zero changed row one team to %q", got)
	}
	page[0].Values = append(page[0].Values, hatSql.TypedInt64(-1))
	if got := page[1].Values[1].Int64; got != pageOffset+1 {
		t.Fatalf("appending to row zero changed row one score to %d", got)
	}

	fresh := arrangement.RowsPage(pageOffset, pageLimit)
	if got := fresh[0].Values[0].String; got != "team-14" {
		t.Fatalf("mutating returned page changed arrangement value to %q", got)
	}
	if got := fresh[1].Values[1].Int64; got != pageOffset+1 {
		t.Fatalf("appending to returned row changed arrangement score to %d", got)
	}
}

var mz038LargePageSnapshotBenchmarkSink int

func BenchmarkMZ038LargePageSnapshotCandidate(b *testing.B) {
	arrangement := mz038RangeBenchmarkArrangement(b)
	for _, pageSize := range []int{10, 32, 64, 1024} {
		pageSize := pageSize
		b.Run(fmt.Sprintf("page_%d", pageSize), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for iteration := 0; iteration < b.N; iteration++ {
				rows := arrangement.RowsPage(0, pageSize)
				if len(rows) != pageSize {
					b.Fatalf("page rows = %d, want %d", len(rows), pageSize)
				}
				mz038LargePageSnapshotBenchmarkSink += len(rows)
			}
		})
	}
	b.Run("full_snapshot", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for iteration := 0; iteration < b.N; iteration++ {
			rows := arrangement.Rows()
			if len(rows) != 10_000 {
				b.Fatalf("full snapshot rows = %d, want 10000", len(rows))
			}
			mz038LargePageSnapshotBenchmarkSink += len(rows)
		}
	})
}
