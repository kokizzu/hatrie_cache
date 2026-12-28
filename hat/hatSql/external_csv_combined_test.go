package hatSql

import (
	"bytes"
	"os"
	"runtime"
	"strings"
	"testing"
)

func TestCombinedCSV(t *testing.T) {
	for _, name := range csvExportCases {
		t.Run(name, func(t *testing.T) {
			tables := csvExportFixture(t, name)
			want, err := snapshotCSV(tables, "events")
			if err != nil {
				t.Fatal(err)
			}
			for _, export := range []csvExportMethod{reuseCSVRecord, (*ExternalTables).ExportCSV} {
				got, err := export(tables, "events")
				if err != nil || !bytes.Equal(got, want) || cap(got) > cap(want) {
					t.Fatalf("export mismatch or capacity growth: %v", err)
				}
			}
		})
	}
}

func TestCombinedCSVFlush(t *testing.T) {
	tables := NewExternalTables()
	long := strings.Repeat("x", 8192)
	calls := 0
	replace := csvFormatCallback(func() string {
		calls++
		if err := tables.Register("t", ExternalTable{Columns: []string{"next"}}); err != nil {
			t.Error(err)
		}
		return "after,flush"
	})
	table := ExternalTable{
		Columns: []string{"a", "b", "c"},
		Rows: []Row{
			{"a": long, "b": "previous", "c": "clear me"},
			{"b": replace, "c": nil},
			{"a": csvExportLabel("last")},
			nil,
		},
	}
	if err := tables.Register("t", table); err != nil {
		t.Fatal(err)
	}
	want := "a,b,c\n" + long + ",previous,clear me\n,\"after,flush\",\nformatted:last,,\n,,\n"
	out, err := tables.ExportCSV(" t ")
	if err != nil || string(out) != want || calls != 1 {
		t.Fatalf("flush mismatch: length=%d callbacks=%d error=%v", len(out), calls, err)
	}
	next, err := tables.ExportCSV("t")
	if err != nil || string(next) != "next\n" {
		t.Fatalf("replacement %q: %v", next, err)
	}
	next[0] = '!'
	if string(out) != want {
		t.Fatal("output storage reused")
	}
}

func TestCSVCombinationCost(t *testing.T) {
	cell := os.Getenv("HATRIE_CSV_COMBINATION_COST")
	if cell == "" {
		t.Skip("use make inspect-sql-csv-combined-heap")
	}
	if runtime.GOMAXPROCS(0) != 1 || os.Getenv("GOGC") != "off" {
		t.Fatal("expected dedicated heap process")
	}
	fts135IsolateTimer(t)
	name, arm, _ := strings.Cut(cell, "/")
	tables := csvExportFixture(t, name)
	want, err := snapshotCSV(tables, "events")
	if err != nil {
		t.Fatal(err)
	}
	export := map[string]csvExportMethod{
		"primary":  (*ExternalTables).ExportCSV,
		"reuse":    reuseCSVRecord,
		"snapshot": snapshotCSV,
		"combined": (*ExternalTables).ExportCSV,
	}[arm]
	if export == nil {
		t.Fatal("invalid arm")
	}
	batch := func() {
		for range 4 {
			out, err := export(tables, "events")
			if err != nil || !bytes.Equal(out, want) || cap(out) > cap(want) {
				t.Fatalf("export mismatch or capacity growth: %v", err)
			}
		}
	}
	batch()
	for i := range 10 {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		batch()
		runtime.ReadMemStats(&after)
		if before.NumGC != after.NumGC {
			t.Fatal("collection during export")
		}
		t.Logf("csv-cost %s %d %d %d", cell, i, after.TotalAlloc-before.TotalAlloc, after.Mallocs-before.Mallocs)
	}
}

func BenchmarkCombinedCSV(b *testing.B) {
	for _, name := range csvExportCases {
		b.Run(name, func(b *testing.B) {
			tables := csvExportFixture(b, name)
			b.ReportAllocs()
			for b.Loop() {
				if _, err := tables.ExportCSV("events"); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
