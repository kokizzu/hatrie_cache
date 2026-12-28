package hatSql

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
)

type parquetNamedText string

func (v parquetNamedText) String() string { return "named:" + string(v) }

type parquetExportCase struct {
	name string
	rows int
}

var parquetTextCases = []parquetExportCase{
	{"empty", 0}, {"one", 1}, {"mixed", 32}, {"numbers", 128}, {"partial", 8191},
	{"full", 8192}, {"tail", 8193}, {"transfer", 10000}, {"nulls", 8192},
}

var parquetBlockCases = append([]parquetExportCase{
	{"below", 2047}, {"block", 2048}, {"above", 2049},
	{"single", 2048}, {"eight", 2048}, {"nine", 2048},
}, parquetTextCases...)

var parquetCombinedCases = append([]parquetExportCase{{"crossing", 8193}}, parquetBlockCases...)

func parquetTextTable(t testing.TB, name string, n int) (*ExternalTables, ExternalTable) {
	t.Helper()
	table := ExternalTable{Columns: []string{"name", "id"}, Rows: make([]Row, n)}
	want := ExternalTable{Columns: []string{"id", "name"}, Rows: make([]Row, n)}
	width := map[string]int{"single": 1, "eight": 8, "nine": 9}[name]
	if width != 0 {
		want.Columns = nil
		for i := range width {
			want.Columns = append(want.Columns, fmt.Sprintf("c%d", i))
		}
		table.Columns = want.Columns
	}
	for i := range table.Rows {
		row := Row{"id": int64(i), "name": "benchmark"}
		if width != 0 {
			row = Row{}
			for j, column := range table.Columns {
				if (i+j)%7 != 0 {
					row[column] = i*width + j
				}
			}
		}
		switch name {
		case "crossing":
			row["name"] = fmt.Sprintf("text-%d", i)
			switch i % 2048 {
			case 2046:
				delete(row, "name")
			case 2047:
				row["name"] = parquetNamedText("before")
			case 0:
				row["name"] = "after\x00é"
			}
		case "numbers":
			row["name"] = i%2 == 0
		case "nulls":
			row = Row{"id": nil}
		case "mixed":
			row["name"] = []any{"", "café\x00", parquetNamedText("x"), []byte("abc"), nil, "%v", "\xff"}[i%7]
		case "full", "tail", "partial":
			row["id"] = "identifier"
		}
		table.Rows[i] = row
		want.Rows[i] = Row{}
		for key, value := range row {
			if value != nil {
				want.Rows[i][key] = fmt.Sprint(value)
			}
		}
	}
	tables := NewExternalTables()
	if err := tables.Register("t", table); err != nil {
		t.Fatal(err)
	}
	return tables, want
}

func TestParquetText(t *testing.T) {
	for _, c := range parquetCombinedCases {
		t.Run(c.name, func(t *testing.T) {
			tables, want := parquetTextTable(t, c.name, c.rows)
			data, err := tables.ExportParquet(" t ")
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
			if err := tables.WriteParquet("t", writer); err != nil || !replaced || !bytes.Equal(data, buf.Bytes()) {
				t.Fatalf("stream changed during replacement: %v", err)
			}
			if c.rows == 0 {
				// ImportParquet loops on zero row groups. Validate the exported schema directly.
				file, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
				if err != nil || file.NumRows() != 0 || len(file.RowGroups()) != 0 {
					t.Fatalf("empty document: %v", err)
				}
				columns, err := externalParquetColumns(file.Schema().Columns())
				if err != nil || !reflect.DeepEqual(columns, want.Columns) {
					t.Fatalf("empty columns %v: %v", columns, err)
				}
				return
			}
			if err := tables.ImportParquet("decoded", data); err != nil {
				t.Fatal(err)
			}
			if got, ok := tables.Get("decoded"); !ok || !reflect.DeepEqual(got, want) {
				t.Fatal("decoded text mismatch")
			}
		})
	}
}

type parquetFormatProbe struct {
	calls int
}

func (p *parquetFormatProbe) Format(s fmt.State, verb rune) {
	p.calls++
	fmt.Fprintf(s, "%c-%d", verb, p.calls)
}

func TestParquetTextFormatting(t *testing.T) {
	probe := &parquetFormatProbe{}
	long := strings.Repeat("ä\x00%", 16385)
	tables := NewExternalTables()
	table := ExternalTable{Columns: []string{"v"}, Rows: []Row{
		{"v": probe}, {"v": long}, {"v": parquetNamedText(long)}, {"v": probe},
		{"v": ""}, {"v": nil}, {"v": []byte(nil)}, {"v": "\xff\x00"},
	}}
	if err := tables.Register("t", table); err != nil {
		t.Fatal(err)
	}
	data, err := tables.ExportParquet("t")
	if err != nil || probe.calls != 2 {
		t.Fatalf("format calls %d, export error %v", probe.calls, err)
	}
	if err := tables.ImportParquet("copy", data); err != nil {
		t.Fatal(err)
	}
	want := []Row{{"v": "v-1"}, {"v": long}, {"v": "named:" + long}, {"v": "v-2"},
		{"v": ""}, {}, {"v": "[]"}, {"v": "\xff\x00"}}
	if got, ok := tables.Get("copy"); !ok || !reflect.DeepEqual(got.Rows, want) {
		t.Fatal("formatting order or text changed")
	}
}

func TestParquetTextErrors(t *testing.T) {
	tables, _ := parquetTextTable(t, "one", 1)
	if err := tables.WriteParquet("missing", nil); err == nil || err.Error() != "Parquet destination is nil" {
		t.Fatalf("nil destination: %v", err)
	}
	if err := tables.WriteParquet(" missing ", io.Discard); err == nil || err.Error() != `external table "missing" does not exist` {
		t.Fatalf("missing table: %v", err)
	}
	stop := errors.New("stop export")
	fail := arrowReserveWriter(func([]byte) (int, error) { return 0, stop })
	if err := tables.WriteParquet("t", fail); !errors.Is(err, stop) || !strings.Contains(err.Error(), "Parquet") {
		t.Fatalf("destination error: %v", err)
	}
}

func TestParquetTextCost(t *testing.T) {
	name := os.Getenv("HATRIE_PARQUET_TEXT")
	if name == "" {
		t.Skip("use make inspect-sql-parquet-text")
	}
	if runtime.GOMAXPROCS(0) != 1 || os.Getenv("GOGC") != "100" {
		t.Fatal("expected isolated heap process")
	}
	fts135IsolateTimer(t)
	for _, c := range parquetCombinedCases {
		if c.name != name {
			continue
		}
		tables, _ := parquetTextTable(t, name, c.rows)
		data, err := tables.ExportParquet("t")
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("parquet-wire %s", base64.StdEncoding.EncodeToString(data))
		if os.Getenv("HATRIE_PARQUET_WIRE_ONLY") == "1" {
			return
		}
		// CP4706 warmup keeps short-lived schema and formatter allocations bounded.
		warm, _ := parquetTextTable(t, name, min(c.rows, 32))
		for range 32768 {
			if err := warm.WriteParquet("t", io.Discard); err != nil {
				t.Fatal(err)
			}
		}
		runtime.GC()
		defer debug.SetGCPercent(debug.SetGCPercent(-1))
		var samples [10][2]uint64
		warmups := 4
		if os.Getenv("HATRIE_PARQUET_BLOCK_COST") == "1" {
			// Nine-column writes still changed allocation counts after seven calls.
			warmups = 32
		}
		for i := -warmups; i < len(samples); i++ {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			if err := tables.WriteParquet("t", io.Discard); err != nil {
				t.Fatal(err)
			}
			runtime.ReadMemStats(&after)
			if before.NumGC != after.NumGC {
				t.Fatal("collection during sample")
			}
			if i >= 0 {
				samples[i] = [2]uint64{after.TotalAlloc - before.TotalAlloc, after.Mallocs - before.Mallocs}
			}
		}
		for i, sample := range samples {
			t.Logf("parquet-cost %s %d %d %d", name, i, sample[0], sample[1])
		}
		return
	}
	t.Fatal("unknown workload")
}

func BenchmarkParquetText(b *testing.B) {
	benchmarkParquetExport(b, parquetTextCases)
}

func BenchmarkParquetBlock(b *testing.B) {
	benchmarkParquetExport(b, parquetBlockCases)
}

func BenchmarkParquetCombined(b *testing.B) {
	benchmarkParquetExport(b, parquetCombinedCases)
}

func benchmarkParquetExport(b *testing.B, cases []parquetExportCase) {
	for _, c := range cases {
		b.Run(c.name, func(b *testing.B) {
			tables, _ := parquetTextTable(b, c.name, c.rows)
			b.ReportAllocs()
			for b.Loop() {
				if err := tables.WriteParquet("t", io.Discard); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
