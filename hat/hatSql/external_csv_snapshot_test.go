package hatSql

import (
	"bytes"
	"encoding/csv"
	"fmt"
	"os"
	"runtime"
	"strings"
	"testing"
)

type csvFormatCallback func() string

func (f csvFormatCallback) String() string { return f() }

func checkSnapshotCSV(t *testing.T, export csvExportMethod) {
	t.Helper()
	checkCSVExport(t, export)
	for _, name := range csvExportCases {
		t.Run(name, func(t *testing.T) {
			tables := csvExportFixture(t, name)
			want, err := tables.ExportCSV("events")
			if err != nil {
				t.Fatal(err)
			}
			got, err := export(tables, "events")
			if err != nil || !bytes.Equal(got, want) || cap(got) > cap(want) {
				t.Fatalf("export mismatch or capacity growth: %v", err)
			}
		})
	}
	tables := NewExternalTables()
	calls := 0
	replace := csvFormatCallback(func() string {
		calls++
		err := tables.Register("t", ExternalTable{Columns: []string{"new"}, Rows: []Row{{"new": "replacement"}}})
		if err != nil {
			t.Error(err)
		}
		return "old,first"
	})
	rows := []Row{{"old": replace}, {"old": "last"}}
	if err := tables.Register("t", ExternalTable{Columns: []string{"old"}, Rows: rows}); err != nil {
		t.Fatal(err)
	}
	rows[1]["old"] = "caller mutation"
	copyTable, ok := tables.Get("t")
	if !ok {
		t.Fatal("missing registered table")
	}
	copyTable.Rows[1]["old"] = "Get mutation"
	first, err := export(tables, "t")
	if err != nil || calls != 1 || string(first) != "old\n\"old,first\"\nlast\n" {
		t.Fatalf("mixed snapshot %q, calls=%d, err=%v", first, calls, err)
	}
	second, err := export(tables, "t")
	if err != nil || string(second) != "new\nreplacement\n" {
		t.Fatalf("replacement %q, err=%v", second, err)
	}
	second[0] = '!'
	if string(first) != "old\n\"old,first\"\nlast\n" {
		t.Fatal("previous export changed")
	}
}

func TestSnapshotCSVPrimary(t *testing.T) {
	checkSnapshotCSV(t, (*ExternalTables).ExportCSV)
}

// Isolate the snapshot lookup. Keep the per-row record and fmt.Sprint.
func snapshotCSV(tables *ExternalTables, name string) ([]byte, error) {
	table, ok := tables.exportTable(name)
	if !ok {
		return nil, fmt.Errorf("external table %q does not exist", strings.TrimSpace(name))
	}
	buffer := bytes.Buffer{}
	writer := csv.NewWriter(&buffer)
	if err := writer.Write(table.Columns); err != nil {
		return nil, err
	}
	for _, row := range table.Rows {
		record := make([]string, len(table.Columns))
		for column, name := range table.Columns {
			if value := row[name]; value != nil {
				record[column] = fmt.Sprint(value)
			}
		}
		if err := writer.Write(record); err != nil {
			return nil, err
		}
	}
	writer.Flush()
	if err := writer.Error(); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

func TestSnapshotCSVCandidate(t *testing.T) {
	checkSnapshotCSV(t, snapshotCSV)
}

func TestSnapshotCSVConcurrent(t *testing.T) {
	tables := NewExternalTables()
	register := func(id string) error {
		return tables.Register("t", ExternalTable{Columns: []string{id}, Rows: []Row{{id: id}, {id: id}}})
	}
	if err := register("a"); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 128; i++ {
			if err := register([]string{"b", "a"}[i%2]); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	defer func() { <-done }()
	for i := 0; i < 128; i++ {
		for _, export := range []csvExportMethod{(*ExternalTables).ExportCSV, snapshotCSV} {
			out, err := export(tables, "t")
			if err != nil || (string(out) != "a\na\na\n" && string(out) != "b\nb\nb\n") {
				t.Fatalf("mixed snapshot %q, err=%v", out, err)
			}
		}
	}
}

func BenchmarkSnapshotCSV(b *testing.B) {
	for _, name := range csvExportCases {
		b.Run(name, func(b *testing.B) {
			tables := csvExportFixture(b, name)
			run := func(export csvExportMethod) func(*testing.B) {
				return func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						if _, err := export(tables, "events"); err != nil {
							b.Fatal(err)
						}
					}
				}
			}
			b.Run("primary", run((*ExternalTables).ExportCSV))
			b.Run("snapshot", run(snapshotCSV))
		})
	}
}

func TestSnapshotCSVAllocations(t *testing.T) {
	if os.Getenv("HATRIE_CSV_SNAPSHOT_ALLOC") != "1" {
		t.Skip("use make test-sql-csv-snapshot")
	}
	const calls = 20
	type cost struct{ bytes, mallocs uint64 }
	if runtime.GOMAXPROCS(0) != 1 || os.Getenv("GOGC") != "off" {
		t.Fatal("use make test-sql-csv-snapshot")
	}
	// This dedicated allocation process formats only clock-independent values.
	fts135IsolateTimer(t)
	var comparisons []func()
	primary := csvExportMethod((*ExternalTables).ExportCSV)
	for _, name := range csvExportCases {
		tables := csvExportFixture(t, name)
		want, err := primary(tables, "events")
		if err != nil {
			t.Fatal(err)
		}
		measure := func(export csvExportMethod) cost {
			var start, end runtime.MemStats
			for i := -calls; i < calls; i++ {
				if i == 0 {
					runtime.ReadMemStats(&start)
				}
				out, err := export(tables, "events")
				if err != nil || !bytes.Equal(out, want) || cap(out) > cap(want) {
					t.Fatalf("%s: output mismatch or capacity growth: %v", name, err)
				}
			}
			runtime.ReadMemStats(&end)
			if end.NumGC != start.NumGC {
				t.Fatal("collection during sample")
			}
			return cost{end.TotalAlloc - start.TotalAlloc, end.Mallocs - start.Mallocs}
		}
		base := measure(primary)
		for pair := 0; pair < 3; pair++ {
			if a, b := measure(primary), measure(primary); a != base || b != base {
				t.Fatalf("%s unstable control %v: %v/%v", name, base, a, b)
			}
		}
		comparisons = append(comparisons, func() {
			for pair := 0; pair < 3; pair++ {
				a, b := primary, csvExportMethod(snapshotCSV)
				if pair%2 == 1 {
					a, b = b, a
				}
				left, right := measure(a), measure(b)
				if pair%2 == 1 {
					left, right = right, left
				}
				t.Logf("%s pair=%d calls=%d bytes,mallocs=%v/%v", name, pair, calls, left, right)
				if left != base || right.bytes > left.bytes || right.mallocs > left.mallocs ||
					(name != "header" && name != "one" && left.mallocs-right.mallocs < 256*calls) {
					t.Fatal("allocation budget")
				}
			}
		})
	}
	for _, compare := range comparisons {
		compare()
	}
}
