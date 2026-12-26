package hatDataStructure

import (
	"bytes"
	"testing"
)

func TestRPD114CompactionSnapshot(t *testing.T) {
	for _, limit := range []int{2, 4} {
		options := LSMTableOptions{
			MemtableMaxRecords:      2,
			MaxRunsBeforeCompaction: 8,
			RunOptions:              SealedUpsertRunOptions{MaxRecords: limit, IndexStride: 2},
		}
		table, err := NewLSMTable(options)
		if err != nil {
			t.Fatal(err)
		}
		must := func(err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		snapshot := func(table *LSMTable) []byte {
			t.Helper()
			data, err := table.MarshalBinary()
			must(err)
			return data
		}
		must(table.Put("prefix/a", bytes.Repeat([]byte{1}, 4096)))
		must(table.Put("prefix/b", []byte("obsolete")))
		must(table.Put("prefix/c", nil))
		must(table.Delete("prefix/b"))
		must(table.Put("prefix/a", []byte("latest")))
		must(table.Put("prefix/d", []byte("last")))
		before := snapshot(table)
		stats := table.Stats()
		if stats.RunCount != 3 {
			t.Fatalf("expected three input runs, got %+v", stats)
		}
		// Public visitors must never see borrowed run storage.
		for _, run := range table.runs {
			run.ForEach(func(record SealedUpsertRecord) {
				clear(record.Value)
			})
		}
		if !bytes.Equal(before, snapshot(table)) {
			t.Fatal("visitor changed immutable run data")
		}
		if limit == 2 {
			if err := table.Compact(); err != ErrLSMTableCompaction {
				t.Fatalf("over-limit compaction returned %v", err)
			}
			if table.Stats() != stats || !bytes.Equal(before, snapshot(table)) {
				t.Fatal("failed compaction changed published runs")
			}
			// Removing one more live key makes the same fold fit.
			must(table.Delete("prefix/d"))
		}
		must(table.Compact())
		options.MemtableMaxRecords = limit
		want, err := NewLSMTable(options)
		must(err)
		must(want.Put("prefix/a", []byte("latest")))
		must(want.Put("prefix/c", nil))
		if limit == 4 {
			must(want.Put("prefix/d", []byte("last")))
		}
		if !bytes.Equal(snapshot(table), snapshot(want)) || table.Stats() != want.Stats() {
			t.Fatalf("limit %d: compacted snapshot differs from a single fresh run", limit)
		}
	}
}
