package hatSql

import (
	"bytes"
	"encoding/csv"
	"fmt"
	"os"
	"strings"
	"testing"
)

type csvExportLabel string

func (label csvExportLabel) String() string { return "formatted:" + string(label) }

type csvExportMethod func(*ExternalTables, string) ([]byte, error)

func checkCSVExport(t *testing.T, export csvExportMethod) {
	t.Helper()
	tables := NewExternalTables()
	for _, source := range []*ExternalTables{nil, tables} {
		data, err := export(source, " missing ")
		if data != nil || err == nil || err.Error() != "external table \"missing\" does not exist" {
			t.Fatalf("missing export = %q, %v", data, err)
		}
	}
	columns := []string{"b", "a", "c"}
	rows := []Row{
		{"b": "x,y", "a": "say \"hi\"", "c": "line\nbreak"},
		{"a": nil, "c": 42},
		{"b": true, "a": csvExportLabel("ok")},
		{"a": " leading", "b": "\xff\x00", "c": []byte{1, 2}},
		nil,
	}
	want := "b,a,c\n\"x,y\",\"say \"\"hi\"\"\",\"line\nbreak\"\n,,42\ntrue,formatted:ok,\n\xff\x00,\" leading\",[1 2]\n,,\n"
	for _, count := range []int{0, len(rows)} {
		if err := tables.Register("t", ExternalTable{Columns: columns, Rows: rows[:count]}); err != nil {
			t.Fatal(err)
		}
		expected := want
		if count == 0 {
			expected = "b,a,c\n"
		}
		for attempt := 0; attempt < 2; attempt++ {
			data, err := export(tables, " t ")
			if err != nil || !bytes.Equal(data, []byte(expected)) {
				t.Fatalf("got %q, %v, want %q", data, err, expected)
			}
			data[0] = '!'
		}
	}
}

func TestCSVExportSnapshot(t *testing.T) {
	checkCSVExport(t, (*ExternalTables).ExportCSV)
}

func reuseCSVRecord(tables *ExternalTables, name string) ([]byte, error) {
	table, ok := tables.Get(name)
	if !ok {
		return nil, fmt.Errorf("external table %q does not exist", strings.TrimSpace(name))
	}
	buffer := bytes.Buffer{}
	writer := csv.NewWriter(&buffer)
	if err := writer.Write(table.Columns); err != nil {
		return nil, err
	}
	var record []string
	if len(table.Rows) > 0 {
		record = make([]string, len(table.Columns))
	}
	for _, row := range table.Rows {
		for column, name := range table.Columns {
			switch value := row[name].(type) {
			case nil:
				record[column] = ""
			case string:
				record[column] = value
			default:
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

func TestCSVExportReuse(t *testing.T) {
	checkCSVExport(t, reuseCSVRecord)
	for _, name := range csvExportCases {
		t.Run(name, func(t *testing.T) {
			tables := csvExportFixture(t, name)
			want, err := tables.ExportCSV("events")
			if err != nil {
				t.Fatal(err)
			}
			if got, err := reuseCSVRecord(tables, "events"); err != nil || !bytes.Equal(got, want) {
				t.Fatalf("export mismatch: %v", err)
			}
		})
	}
}

var csvExportCases = []string{"header", "one", "text", "mixed", "sparse"}

func csvExportFixture(t testing.TB, name string) *ExternalTables {
	t.Helper()
	tables := NewExternalTables()
	size := 256
	switch name {
	case "header":
		size = 0
	case "one":
		size = 1
	}
	rows := make([]Row, size)
	for i := range rows {
		row := Row{"a": "event,alpha", "b": "open", "c": "description"}
		switch name {
		case "mixed":
			row["b"], row["c"] = i, i%2 == 0
		case "sparse":
			if i%2 == 1 {
				row = Row{"b": nil}
			}
		}
		rows[i] = row
	}
	if err := tables.Register("events", ExternalTable{Columns: []string{"a", "b", "c"}, Rows: rows}); err != nil {
		t.Fatal(err)
	}
	return tables
}

func BenchmarkCSVExport(b *testing.B) {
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
			b.Run("reuse", run(reuseCSVRecord))
		})
	}
}

func TestCSVExportAllocations(t *testing.T) {
	if os.Getenv("HATRIE_CSV_EXPORT_ALLOC") != "1" {
		t.Skip("use make test-sql-csv-export-primary")
	}
	base := csvExportMethod((*ExternalTables).ExportCSV)
	for _, name := range csvExportCases {
		tables := csvExportFixture(t, name)
		want, err := base(tables, "events")
		if err != nil {
			t.Fatal(err)
		}
		measure := func(export csvExportMethod) float64 {
			return testing.AllocsPerRun(20, func() {
				got, err := export(tables, "events")
				if err != nil || !bytes.Equal(got, want) || cap(got) > cap(want) {
					t.Fatalf("%s: export mismatch or capacity increase: %v", name, err)
				}
			})
		}
		control := measure(base)
		for pair := 0; pair < 3; pair++ {
			if a, b := measure(base), measure(base); a != control || b != control {
				t.Fatalf("%s unstable control %.0f: %.0f/%.0f", name, control, a, b)
			}
		}
		for pair := 0; pair < 3; pair++ {
			first, second := base, csvExportMethod(reuseCSVRecord)
			if pair%2 == 1 {
				first, second = second, first
			}
			a, b := measure(first), measure(second)
			if pair%2 == 1 {
				a, b = b, a
			}
			t.Logf("%s pair=%d allocs=%.0f/%.0f", name, pair, a, b)
			if a != control || b > a || (name != "one" && name != "header" && b > 0.8*a) {
				t.Fatalf("%s failed allocation gate", name)
			}
		}
	}
}
