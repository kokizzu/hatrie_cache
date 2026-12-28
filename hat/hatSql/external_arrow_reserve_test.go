package hatSql

import (
	"bytes"
	"encoding/base64"
	"errors"
	"io"
	"os"
	"reflect"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
)

var arrowReserveCases = []struct {
	name string
	rows int
}{
	{"empty", 0}, {"one", 1}, {"small", 32}, {"above", 33},
	{"below64", 63}, {"exact64", 64}, {"above64", 65}, {"exact128", 128}, {"partial", 8191},
	{"full", 8192}, {"tail", 8193}, {"transfer", 10000}, {"nulls", 8192},
}

func arrowReserveTable(t testing.TB, name string, count int) (*ExternalTables, ExternalTable) {
	t.Helper()
	table := ExternalTable{Columns: []string{"id", "name", "flag"}, Rows: make([]Row, count)}
	if name == "transfer" {
		table.Columns = table.Columns[:2]
	}
	for i := range table.Rows {
		row := Row{}
		if name == "transfer" {
			row = Row{"id": int64(i), "name": "benchmark"}
		} else if name != "nulls" && i%7 != 6 {
			row = Row{"id": float64(i), "flag": i%2 == 0}
			if i%3 != 1 {
				row["name"] = "café\x00"
			}
		}
		table.Rows[i] = row
	}
	tables := NewExternalTables()
	if err := tables.Register("t", table); err != nil {
		t.Fatal(err)
	}
	return tables, table
}

type arrowReserveWriter func([]byte) (int, error)

func (w arrowReserveWriter) Write(b []byte) (int, error) { return w(b) }

func TestArrowReserve(t *testing.T) {
	for _, c := range arrowReserveCases {
		t.Run(c.name, func(t *testing.T) {
			tables, want := arrowReserveTable(t, c.name, c.rows)
			data, err := tables.ExportArrow(" t ")
			if err != nil {
				t.Fatal(err)
			}
			var buf bytes.Buffer
			replaced := false
			writer := arrowReserveWriter(func(p []byte) (int, error) {
				if !replaced {
					replaced = true
					if err := tables.Register("t", ExternalTable{Columns: []string{"new"}}); err != nil {
						return 0, err
					}
				}
				return buf.Write(p)
			})
			if err := tables.WriteArrow("t", writer); err != nil || !replaced || !bytes.Equal(data, buf.Bytes()) {
				t.Fatalf("stream changed during replacement: %v", err)
			}
			if err := tables.ImportArrow("decoded", data); err != nil {
				t.Fatal(err)
			}
			if c.name == "transfer" {
				for i, row := range want.Rows {
					row["id"] = float64(i)
				}
			}
			got, ok := tables.Get("decoded")
			if !ok || !reflect.DeepEqual(got, want) {
				t.Fatal("decoded snapshot mismatch")
			}
		})
	}
}

func TestArrowReserveErrors(t *testing.T) {
	tables, _ := arrowReserveTable(t, "one", 1)
	if err := tables.WriteArrow("missing", nil); err == nil || err.Error() != "Arrow destination is nil" {
		t.Fatalf("nil destination: %v", err)
	}
	if err := tables.WriteArrow(" missing ", io.Discard); err == nil || err.Error() != `external table "missing" does not exist` {
		t.Fatalf("missing table: %v", err)
	}
	stop := errors.New("stop export")
	fail := arrowReserveWriter(func([]byte) (int, error) { return 0, stop })
	if err := tables.WriteArrow("t", fail); err == nil || !strings.Contains(err.Error(), stop.Error()) {
		t.Fatalf("destination error: %v", err)
	}
	if err := tables.Register("mixed", ExternalTable{Columns: []string{"a"}, Rows: []Row{{"a": 1}, {"a": false}}}); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := tables.WriteArrow("mixed", &buf); err == nil || err.Error() != "mixes incompatible value types" || buf.Len() != 0 {
		t.Fatalf("mixed types: %v, wrote %d bytes", err, buf.Len())
	}
}

func TestArrowImportReplacement(t *testing.T) {
	tables, want := arrowReserveTable(t, "full", 8192)
	data, err := tables.ExportArrow("t")
	if err != nil {
		t.Fatal(err)
	}
	original := bytes.Clone(data)
	if err := tables.ImportArrow(" loaded ", data); err != nil || !bytes.Equal(original, data) {
		t.Fatalf("import failed or modified input: %v", err)
	}
	clear(data)
	if err := tables.ImportArrow("loaded", original[:len(original)/2]); err == nil {
		t.Fatal("truncated IPC accepted")
	}
	got, ok := tables.Get("loaded")
	if !ok || !reflect.DeepEqual(got, want) {
		t.Fatal("input mutation or failed replacement changed the snapshot")
	}
}

func TestArrowBatchCost(t *testing.T) {
	name := os.Getenv("HATRIE_ARROW_BATCH_COST")
	if name == "" {
		t.Skip("use make inspect-sql-arrow-reserve")
	}
	if runtime.GOMAXPROCS(0) != 1 || os.Getenv("GOGC") != "100" {
		t.Fatal("expected isolated heap process")
	}
	fts135IsolateTimer(t)
	for _, c := range arrowReserveCases {
		if c.name != name {
			continue
		}
		tables, _ := arrowReserveTable(t, name, c.rows)
		if os.Getenv("HATRIE_ARROW_WIRE_ONLY") == "1" {
			data, err := tables.ExportArrow("t")
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("arrow-ipc %s", base64.StdEncoding.EncodeToString(data))
			return
		}
		// Use the same schema with ordinary GC for the long warmup.
		warm, _ := arrowReserveTable(t, name, min(c.rows, 32))
		for range 32768 {
			if err := warm.WriteArrow("t", io.Discard); err != nil {
				t.Fatal(err)
			}
		}
		runtime.GC()
		defer debug.SetGCPercent(debug.SetGCPercent(-1))
		data, err := tables.ExportArrow("t")
		if err != nil {
			t.Fatal(err)
		}
		// Only the parent captures this synthetic IPC payload, outside the samples.
		t.Logf("arrow-ipc %s", base64.StdEncoding.EncodeToString(data))
		write := func() {
			if err := tables.WriteArrow("t", io.Discard); err != nil {
				t.Fatal(err)
			}
		}
		for range 4 {
			write()
		}
		var samples [10][2]uint64
		for i := range samples {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			write()
			runtime.ReadMemStats(&after)
			if after.NumGC != before.NumGC {
				t.Fatal("collection during sample")
			}
			samples[i] = [2]uint64{after.TotalAlloc - before.TotalAlloc, after.Mallocs - before.Mallocs}
		}
		for i, sample := range samples {
			t.Logf("arrow-cost %s %d %d %d", name, i, sample[0], sample[1])
		}
		return
	}
	t.Fatal("unknown workload")
}

func BenchmarkArrowReserve(b *testing.B) {
	for _, c := range arrowReserveCases {
		b.Run(c.name, func(b *testing.B) {
			tables, _ := arrowReserveTable(b, c.name, c.rows)
			b.ReportAllocs()
			for b.Loop() {
				if err := tables.WriteArrow("t", io.Discard); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
