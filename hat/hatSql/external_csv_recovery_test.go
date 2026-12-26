package hatSql

import (
	"bytes"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sync"
	"testing"
)

// Reproduce the November CSV workloads, including quoted multiline fields.
func externalImportCSVBenchmarkData(rowCount int) []byte {
	var output bytes.Buffer
	writer := csv.NewWriter(&output)
	if err := writer.Write([]string{"id", "group", "value"}); err != nil {
		panic(err)
	}
	for i := 0; i < rowCount; i++ {
		value := fmt.Sprintf("value-%d", i*17)
		if i%127 == 0 {
			value = fmt.Sprintf("value-%d\ncontinued", i*17)
		}
		if err := writer.Write([]string{fmt.Sprint(i), fmt.Sprintf("group-%d", i%64), value}); err != nil {
			panic(err)
		}
	}
	writer.Flush()
	if err := writer.Error(); err != nil {
		panic(err)
	}
	return output.Bytes()
}

type csvImportMethod func(*ExternalTables, string, []byte) error

func checkCSVImport(t *testing.T, importCSV csvImportMethod) {
	t.Helper()
	for _, tc := range []struct{ name, table, data string }{
		{"empty", "events", ""},
		{"header", "events", "id,name\n"},
		{"trim", " events ", " id ,name,note\r\n1,Alice,\"first line\nsecond line\"\r\n2,,tail"},
		{"duplicate", "events", "id,id\n1,2"},
		{"parseFirst", "events", "id,id\n\"unterminated"},
		{"nameLast", "", "id\n\"unterminated"},
		{"badName", "", "id\n1"},
		{"lateWidth", "events", "id,name\n1,A\n2"},
		{"blank", "events", "\n\nid\n\nfirst\n\nlast\n"},
		{"escaped", "events", "a,b\n\"\"\"foo\"\"\",\"\xff\x00\""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := func(method csvImportMethod) (ExternalTable, error) {
				tables := NewExternalTables()
				if err := tables.ImportCSV("events", []byte("id\nold\n")); err != nil {
					t.Fatal(err)
				}
				data := []byte(tc.data)
				err := method(tables, tc.table, data)
				if string(data) != tc.data {
					t.Fatal("modified input")
				}
				clear(data)
				table, ok := tables.Get("events")
				if !ok {
					t.Fatal("lost table")
				}
				return table, err
			}
			want, before := run((*ExternalTables).ImportCSV)
			got, after := run(importCSV)
			var a, b *csv.ParseError
			if !reflect.DeepEqual(got, want) || fmt.Sprint(before) != fmt.Sprint(after) ||
				errors.As(before, &a) != errors.As(after, &b) || !reflect.DeepEqual(a, b) {
				t.Fatalf("got %#v, %v; want %#v, %v", got, after, want, before)
			}
		})
	}
}

func TestCSVImportRecoveryParity(t *testing.T) {
	checkCSVImport(t, importCSVRecovered)
	for _, rows := range []int{16, 8192} {
		t.Run(fmt.Sprint(rows), func(t *testing.T) {
			data := externalImportCSVBenchmarkData(rows)
			run := func(method csvImportMethod) ExternalTable {
				tables := NewExternalTables()
				if err := method(tables, "events", data); err != nil {
					t.Fatal(err)
				}
				table, ok := tables.Get("events")
				if !ok || len(table.Rows) != rows {
					t.Fatal("incomplete CSV snapshot")
				}
				return table
			}
			want := run((*ExternalTables).ImportCSV)
			if !reflect.DeepEqual(run(importCSVRecovered), want) || !reflect.DeepEqual(run(importCSVBounded), want) {
				t.Fatal("snapshot mismatch")
			}
		})
	}
}

func TestCSVImportRecoveryBudget(t *testing.T) {
	data := externalImportCSVBenchmarkData(128)
	allocations := func(method csvImportMethod) float64 {
		return testing.AllocsPerRun(5, func() {
			if err := method(NewExternalTables(), "events", data); err != nil {
				t.Fatal(err)
			}
		})
	}
	base := allocations((*ExternalTables).ImportCSV)
	candidate := allocations(importCSVRecovered)
	t.Logf("128 rows, primary %.0f, recovered %.0f allocations", base, candidate)
	if base-candidate < 128 {
		t.Fatalf("want at least one allocation saved per row, got %.0f vs %.0f", base, candidate)
	}
}

func checkCSVImportLarge(t *testing.T, method csvImportMethod) {
	valueBytes := (16 << 20) + 1
	header := []byte("value\n")
	input := make([]byte, len(header)+valueBytes+1)
	copy(input, header)
	for i := len(header); i < len(input)-1; i++ {
		input[i] = 'x'
	}
	input[len(input)-1] = '\n'

	tables := NewExternalTables()
	if err := method(tables, "large", input); err != nil {
		t.Fatalf("ImportCSV() rejected %d-byte field: %v", valueBytes, err)
	}
	got, ok := tables.Get("large")
	if !ok || len(got.Rows) != 1 {
		t.Fatalf("Get(large) = (%#v, %v), want one row", got, ok)
	}
	value, ok := got.Rows[0]["value"].(string)
	if !ok || len(value) != valueBytes {
		t.Fatalf("large CSV field length = (%d, %v), want (%d, true)", len(value), ok, valueBytes)
	}
}

func TestExternalTablesRegisterCopiesCallerRows(t *testing.T) {
	tables := NewExternalTables()
	input := ExternalTable{
		Columns: []string{"value"},
		Rows:    []Row{{"value": "before"}},
	}
	if err := tables.Register("events", input); err != nil {
		t.Fatal(err)
	}
	input.Columns[0] = "changed"
	input.Rows[0]["value"] = "changed"
	got, ok := tables.Get("events")
	if !ok || !reflect.DeepEqual(got, ExternalTable{Columns: []string{"value"}, Rows: []Row{{"value": "before"}}}) {
		t.Fatalf("Register did not retain an isolated snapshot: %#v", got)
	}
}

func checkCSVImportGetSnapshotsStayDetached(t *testing.T, method csvImportMethod) {
	tables := NewExternalTables()
	if err := method(tables, "events", []byte("id,value\n1,first\n")); err != nil {
		t.Fatal(err)
	}
	first, ok := tables.Get("events")
	if !ok {
		t.Fatal("Get() did not find imported table")
	}
	first.Columns[0] = "changed"
	first.Rows[0]["value"] = "changed"
	second, ok := tables.Get("events")
	want := ExternalTable{Columns: []string{"id", "value"}, Rows: []Row{{"id": "1", "value": "first"}}}
	if !ok || !reflect.DeepEqual(second, want) {
		t.Fatalf("mutating a Get() snapshot changed the imported table: got %#v, want %#v", second, want)
	}
}

func checkCSVImportConcurrentSnapshots(t *testing.T, method csvImportMethod) {
	tables := NewExternalTables()
	oldData := []byte("id,generation\n1,old\n2,old\n")
	newData := []byte("id,generation\n3,new\n4,new\n5,new\n")
	if err := method(tables, "events", oldData); err != nil {
		t.Fatal(err)
	}

	const readers = 4
	const iterations = 128
	start := make(chan struct{})
	var wait sync.WaitGroup
	wait.Add(readers + 1)
	go func() {
		defer wait.Done()
		<-start
		for iteration := 0; iteration < iterations; iteration++ {
			data := oldData
			if iteration%2 != 0 {
				data = newData
			}
			if err := method(tables, "events", data); err != nil {
				t.Errorf("concurrent ImportCSV() error = %v", err)
				return
			}
		}
	}()
	for reader := 0; reader < readers; reader++ {
		go func() {
			defer wait.Done()
			<-start
			for iteration := 0; iteration < iterations; iteration++ {
				table, ok := tables.Get("events")
				if !ok || (len(table.Rows) != 2 && len(table.Rows) != 3) {
					t.Errorf("Get() returned a partial or missing snapshot: %#v", table)
					return
				}
				generation := table.Rows[0]["generation"]
				for _, row := range table.Rows {
					if row["generation"] != generation {
						t.Errorf("Get() mixed generations in one snapshot: %#v", table.Rows)
						return
					}
				}
				table.Rows[0]["generation"] = "mutated snapshot"
			}
		}()
	}
	close(start)
	wait.Wait()
}

func TestCSVImportRecoveryContract(t *testing.T) {
	for _, method := range []csvImportMethod{(*ExternalTables).ImportCSV, importCSVRecovered} {
		checkCSVImportLarge(t, method)
		checkCSVImportGetSnapshotsStayDetached(t, method)
		checkCSVImportConcurrentSnapshots(t, method)
	}
}

// Only freshly created maps may use the non-cloning registration path.
// Keep reading after a bad header so later parse errors still take priority.
func importCSVRecovered(tables *ExternalTables, name string, data []byte) error {
	reader := csv.NewReader(bytes.NewReader(data))
	reader.ReuseRecord = true
	header, err := reader.Read()
	if err == io.EOF {
		return fmt.Errorf("CSV requires a header row")
	}
	if err != nil {
		return fmt.Errorf("parse CSV: %w", err)
	}
	columns, columnErr := externalTableColumns(header)
	rows := make([]Row, 0)
	rowIndex := 2
	for {
		record, readErr := reader.Read()
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return fmt.Errorf("parse CSV: %w", readErr)
		}
		if columnErr != nil {
			continue
		}
		if len(record) != len(columns) {
			return fmt.Errorf("CSV row %d has %d fields, want %d", rowIndex, len(record), len(columns))
		}
		row := make(Row, len(columns))
		for column, value := range record {
			row[columns[column]] = value
		}
		rows = append(rows, row)
		rowIndex++
	}
	if columnErr != nil {
		return columnErr
	}
	return tables.registerExternalTable(name, ExternalTable{Columns: columns, Rows: rows}, false)
}

func importCSVBounded(tables *ExternalTables, name string, data []byte) error {
	return tables.ImportCSVReader(name, bytes.NewReader(data), ExternalImportOptions{})
}

func BenchmarkCSVImportRecovery(b *testing.B) {
	for _, rows := range []int{16, 8192} {
		data := externalImportCSVBenchmarkData(rows)
		b.Run(fmt.Sprint(rows), func(b *testing.B) {
			run := func(method csvImportMethod) func(*testing.B) {
				return func(b *testing.B) {
					tables := NewExternalTables()
					b.ReportAllocs()
					for b.Loop() {
						if err := method(tables, "events", data); err != nil {
							b.Fatal(err)
						}
					}
				}
			}
			b.Run("primary", run((*ExternalTables).ImportCSV))
			b.Run("recovered", run(importCSVRecovered))
			if rows == 8192 {
				b.Run("reader", run(importCSVBounded))
			}
		})
	}
}
