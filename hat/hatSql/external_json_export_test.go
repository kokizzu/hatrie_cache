package hatSql

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"strings"
	"testing"
)

type jsonExportFunc func(*ExternalTables, string) ([]byte, error)

type jsonExportCase struct {
	name              string
	primary, snapshot jsonExportFunc
}

func jsonExportFormats() []jsonExportCase {
	return []jsonExportCase{
		{"json", (*ExternalTables).ExportJSON, snapshotJSON},
		{"ndjson", (*ExternalTables).ExportNDJSON, snapshotNDJSON},
	}
}

func snapshotJSON(tables *ExternalTables, name string) ([]byte, error) {
	table, ok := tables.exportTable(name)
	if !ok {
		return nil, fmt.Errorf("external table %q does not exist", strings.TrimSpace(name))
	}
	return json.Marshal(table.Rows)
}

func snapshotNDJSON(tables *ExternalTables, name string) ([]byte, error) {
	table, ok := tables.exportTable(name)
	if !ok {
		return nil, fmt.Errorf("external table %q does not exist", strings.TrimSpace(name))
	}
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	for _, row := range table.Rows {
		if err := encoder.Encode(row); err != nil {
			return nil, err
		}
	}
	return buffer.Bytes(), nil
}

type jsonExportHook func() ([]byte, error)

func (hook jsonExportHook) MarshalJSON() ([]byte, error) { return hook() }

func jsonExportTable(tb testing.TB, rows []Row) *ExternalTables {
	tb.Helper()
	tables := NewExternalTables()
	if err := tables.Register("t", ExternalTable{Columns: []string{"id", "value"}, Rows: rows}); err != nil {
		tb.Fatal(err)
	}
	return tables
}

func TestJSONExportContract(t *testing.T) {
	for _, format := range jsonExportFormats() {
		t.Run(format.name, func(t *testing.T) {
			failure := errors.New("encoder failed")
			for _, tables := range []*ExternalTables{
				nil, NewExternalTables(), jsonExportTable(t, nil), jsonExportTable(t, []Row{}),
				jsonExportTable(t, []Row{nil, {"value": []byte{0, 255}}, {"id": nil}}),
				jsonExportTable(t, []Row{{"id": 1}, {"value": math.Inf(1)}}),
				jsonExportTable(t, []Row{{"value": jsonExportHook(func() ([]byte, error) { return nil, failure })}}),
			} {
				want, before := format.primary(tables, " t ")
				got, after := format.snapshot(tables, " t ")
				if !reflect.DeepEqual(got, want) || reflect.TypeOf(before) != reflect.TypeOf(after) ||
					fmt.Sprint(before) != fmt.Sprint(after) || errors.Is(before, failure) != errors.Is(after, failure) {
					t.Fatalf("got %q, %v, want %q, %v", got, after, want, before)
				}
			}
			for _, export := range []jsonExportFunc{format.primary, format.snapshot} {
				tables := NewExternalTables()
				calls := 0
				hook := jsonExportHook(func() ([]byte, error) {
					calls++
					return []byte("1"), tables.Register("t", ExternalTable{Columns: []string{"id"}, Rows: []Row{{"id": 3}}})
				})
				if err := tables.Register("t", ExternalTable{Columns: []string{"id"}, Rows: []Row{{"id": hook}, {"id": 2}}}); err != nil {
					t.Fatal(err)
				}
				want, next := `[{"id":1},{"id":2}]`, `[{"id":3}]`
				if format.name == "ndjson" {
					want, next = "{\"id\":1}\n{\"id\":2}\n", "{\"id\":3}\n"
				}
				for _, expected := range []string{want, next, next} {
					data, err := export(tables, "t")
					if err != nil || string(data) != expected || calls != 1 {
						t.Fatalf("snapshot %q, %v, calls %d", data, err, calls)
					}
					data[0] = '!'
				}
			}
		})
	}
}

func TestJSONExportConcurrentReplacement(t *testing.T) {
	for _, format := range jsonExportFormats() {
		t.Run(format.name, func(t *testing.T) {
			first := []Row{{"id": 1}, {"id": 1}}
			second := []Row{{"id": 2}, {"id": 2}}
			tables := jsonExportTable(t, first)
			a, err := format.primary(tables, "t")
			if err != nil {
				t.Fatal(err)
			}
			b, err := format.primary(jsonExportTable(t, second), "t")
			if err != nil || bytes.Equal(a, b) {
				t.Fatalf("invalid second snapshot: %q, %v", b, err)
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				for i := 0; i < 128; i++ {
					rows := second
					if i%2 != 0 {
						rows = first
					}
					if err := tables.Register("t", ExternalTable{Columns: []string{"id", "value"}, Rows: rows}); err != nil {
						t.Error(err)
						return
					}
				}
			}()
			defer func() { <-done }()
			for i := 0; i < 128; i++ {
				out, err := format.snapshot(tables, "t")
				if err != nil || (!bytes.Equal(out, a) && !bytes.Equal(out, b)) {
					t.Fatalf("mixed snapshot %q, %v", out, err)
				}
			}
		})
	}
}

func jsonExportWorkload(tb testing.TB, cell string) *ExternalTables {
	count := map[string]int{"empty": 0, "one": 1, "scalar": 256, "nested": 256}[cell]
	rows := make([]Row, count)
	for i := range rows {
		rows[i] = Row{"id": i, "value": "<tag>\xff\n"}
		if cell == "nested" {
			if i%2 == 0 {
				rows[i] = Row{"value": []any{i, nil, Row{"a": true}}}
			} else {
				rows[i] = Row{"id": i}
			}
		}
	}
	return jsonExportTable(tb, rows)
}

var jsonExportCells = []string{"empty", "one", "scalar", "nested"}

func TestJSONExportWorkloads(t *testing.T) {
	for _, format := range jsonExportFormats() {
		for _, cell := range jsonExportCells {
			t.Run(format.name+"/"+cell, func(t *testing.T) {
				tables := jsonExportWorkload(t, cell)
				want, err := format.primary(tables, "t")
				got, other := format.snapshot(tables, "t")
				if err != nil || other != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("export mismatch %v, %v", err, other)
				}
				if os.Getenv("HATRIE_JSON_EXPORT_ALLOC") != "1" {
					return
				}
				measure := func(export jsonExportFunc) float64 {
					return testing.AllocsPerRun(10, func() {
						out, err := export(tables, "t")
						if err != nil || !bytes.Equal(out, want) {
							t.Fatal("export changed")
						}
					})
				}
				base := measure(format.primary)
				for i := 0; i < 3; i++ {
					if measure(format.primary) != base || measure(format.primary) != base {
						t.Fatal("unstable allocation controls")
					}
				}
				for i := 0; i < 3; i++ {
					a, b := format.primary, format.snapshot
					if i%2 == 1 {
						a, b = b, a
					}
					left, right := measure(a), measure(b)
					if i%2 == 1 {
						left, right = right, left
					}
					t.Logf("primary %.0f snapshot %.0f", left, right)
					if left != base || right > left || ((cell == "scalar" || cell == "nested") && left-right < 256) {
						t.Fatal("allocation budget")
					}
				}
			})
		}
	}
}

func BenchmarkJSONExport(b *testing.B) {
	for _, format := range jsonExportFormats() {
		for _, cell := range jsonExportCells {
			tables := jsonExportWorkload(b, cell)
			run := func(export jsonExportFunc) func(*testing.B) {
				return func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						if _, err := export(tables, "t"); err != nil {
							b.Fatal(err)
						}
					}
				}
			}
			b.Run(format.name+"/"+cell+"/primary", run(format.primary))
			b.Run(format.name+"/"+cell+"/snapshot", run(format.snapshot))
		}
	}
}
