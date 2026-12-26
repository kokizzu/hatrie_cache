package hatSql

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
)

type externalOwnedJSONImportCase struct {
	name      string
	rowCount  int
	fixture   func(int) []byte
	run       func(*ExternalTables, string, []byte) error
	reference func(*ExternalTables, string, []byte) error
}

func externalOwnedJSONFixture(rowCount int) []byte {
	var data bytes.Buffer
	data.WriteByte('[')
	for row := 0; row < rowCount; row++ {
		if row != 0 {
			data.WriteByte(',')
		}
		id := strconv.Itoa(row)
		fmt.Fprintf(&data, `{"id":%s,"value":"value-%s","group":%d,"nullable":null}`, id, id, row%16)
	}
	data.WriteByte(']')
	return data.Bytes()
}

func externalOwnedNDJSONFixture(rowCount int) []byte {
	var data bytes.Buffer
	for row := 0; row < rowCount; row++ {
		id := strconv.Itoa(row)
		fmt.Fprintf(&data, `{"id":%s,"value":"value-%s","group":%d,"nullable":null}`, id, id, row%16)
		if row+1 != rowCount {
			data.WriteByte('\n')
		}
	}
	return data.Bytes()
}

func recoveredJSON(tables *ExternalTables, name string, data []byte) error {
	rows, err := ParseJSONRows(data)
	if err != nil {
		return err
	}
	// Match CloneRows even for callbacks that bypass Get's second copy.
	for i, row := range rows {
		if row == nil {
			rows[i] = Row{}
		}
	}
	return tables.registerExternalTable(name, ExternalTable{Columns: externalTableRowColumns(rows), Rows: rows}, false)
}

func recoveredNDJSON(tables *ExternalTables, name string, data []byte) error {
	lines := bytes.Split(data, []byte{'\n'})
	rows := make([]Row, 0, len(lines))
	for lineNumber, line := range lines {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		var row Row
		if err := json.Unmarshal(line, &row); err != nil {
			return fmt.Errorf("parse NDJSON record %d: %w", lineNumber+1, err)
		}
		if row == nil {
			return fmt.Errorf("NDJSON record %d must be an object", lineNumber+1)
		}
		rows = append(rows, row)
	}
	if len(rows) == 0 {
		return fmt.Errorf("NDJSON requires at least one object record")
	}
	return tables.registerExternalTable(name, ExternalTable{Columns: externalTableRowColumns(rows), Rows: rows}, false)
}

func externalOwnedJSONImportCases() []externalOwnedJSONImportCase {
	return []externalOwnedJSONImportCase{
		{
			name:      "json",
			rowCount:  128,
			fixture:   externalOwnedJSONFixture,
			run:       recoveredJSON,
			reference: (*ExternalTables).ImportJSON,
		},
		{
			name:      "ndjson",
			rowCount:  128,
			fixture:   externalOwnedNDJSONFixture,
			run:       recoveredNDJSON,
			reference: (*ExternalTables).ImportNDJSON,
		},
	}
}

func TestExternalTablesImportJSONOwnedRegistrationAllocationBudget(t *testing.T) {
	for _, testCase := range externalOwnedJSONImportCases() {
		t.Run(testCase.name, func(t *testing.T) {
			data := testCase.fixture(testCase.rowCount)
			referenceAllocs := testing.AllocsPerRun(5, func() {
				tables := NewExternalTables()
				if err := testCase.reference(tables, "events", data); err != nil {
					panic(err)
				}
			})
			importAllocs := testing.AllocsPerRun(5, func() {
				tables := NewExternalTables()
				if err := testCase.run(tables, "events", data); err != nil {
					panic(err)
				}
			})
			t.Logf("128 rows: primary %.0f recovered %.0f", referenceAllocs, importAllocs)
			if saved := referenceAllocs - importAllocs; saved < float64(testCase.rowCount) {
				t.Fatalf("owned-row allocation gate: Import%s saved %.1f allocations for %d rows, want at least one row-map allocation per row (reference %.1f, import %.1f)", strings.ToUpper(testCase.name), saved, testCase.rowCount, referenceAllocs, importAllocs)
			}

			reference := NewExternalTables()
			if err := testCase.reference(reference, "events", data); err != nil {
				t.Fatal(err)
			}
			got := NewExternalTables()
			if err := testCase.run(got, "events", data); err != nil {
				t.Fatal(err)
			}
			wantTable, wantOK := reference.Get("events")
			gotTable, gotOK := got.Get("events")
			if !wantOK || !gotOK || !reflect.DeepEqual(gotTable, wantTable) {
				t.Fatalf("Import%s differs from cloned-registration reference: got=%#v want=%#v", strings.ToUpper(testCase.name), gotTable, wantTable)
			}
		})
	}
}

func TestExternalTablesImportJSONPreservesLegacySemantics(t *testing.T) {
	cases := []struct {
		name      string
		inputs    [][]byte
		run       func(*ExternalTables, string, []byte) error
		reference func(*ExternalTables, string, []byte) error
	}{
		{
			name:      "json",
			inputs:    [][]byte{[]byte(`{"id":1,"value":"one"}`), []byte(`[{"id":1,"value":"one"},{"id":2,"value":"two"}]`)},
			run:       recoveredJSON,
			reference: (*ExternalTables).ImportJSON,
		},
		{
			name:      "ndjson",
			inputs:    [][]byte{[]byte("{\"id\":1,\"value\":\"one\"}\n\n{\"id\":2,\"value\":\"two\"} \t")},
			run:       recoveredNDJSON,
			reference: (*ExternalTables).ImportNDJSON,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			for index, data := range testCase.inputs {
				reference := NewExternalTables()
				if err := testCase.reference(reference, "events", data); err != nil {
					t.Fatalf("reference input %d: %v", index, err)
				}
				got := NewExternalTables()
				if err := testCase.run(got, "events", data); err != nil {
					t.Fatalf("input %d: %v", index, err)
				}
				wantTable, wantOK := reference.Get("events")
				gotTable, gotOK := got.Get("events")
				if !wantOK || !gotOK || !reflect.DeepEqual(gotTable, wantTable) {
					t.Fatalf("input %d differs from reference: got=%#v want=%#v", index, gotTable, wantTable)
				}
			}
		})
	}
}

func TestExternalTablesImportJSONFailureAtomicityAndValidationOrder(t *testing.T) {
	cases := []struct {
		name     string
		valid    []byte
		invalid  []byte
		importer func(*ExternalTables, string, []byte) error
	}{
		{
			name:     "json",
			valid:    []byte(`[{"id":1,"value":"stable"}]`),
			invalid:  []byte(`[{"id":2,"value":"partial"},`),
			importer: recoveredJSON,
		},
		{
			name:     "ndjson",
			valid:    []byte("{\"id\":1,\"value\":\"stable\"}"),
			invalid:  []byte("{\"id\":2,\"value\":\"partial\"}\n{"),
			importer: recoveredNDJSON,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			tables := NewExternalTables()
			if err := testCase.importer(tables, "events", testCase.valid); err != nil {
				t.Fatal(err)
			}
			before, ok := tables.Get("events")
			if !ok {
				t.Fatal("valid import did not publish a table")
			}
			if err := testCase.importer(tables, "events", testCase.invalid); err == nil {
				t.Fatal("invalid input unexpectedly replaced the table")
			}
			after, ok := tables.Get("events")
			if !ok || !reflect.DeepEqual(after, before) {
				t.Fatalf("failed import changed the prior snapshot: got=%#v want=%#v", after, before)
			}
			if err := testCase.importer(tables, "", testCase.invalid); err == nil || strings.Contains(err.Error(), "name is required") {
				t.Fatalf("invalid input must fail before table-name validation, got %v", err)
			}
			if err := testCase.importer(tables, "", testCase.valid); err == nil || !strings.Contains(err.Error(), "name is required") {
				t.Fatalf("valid input must retain table-name validation, got %v", err)
			}
		})
	}
	if err := recoveredNDJSON(NewExternalTables(), "events", nil); err == nil || !strings.Contains(err.Error(), "requires at least one object") {
		t.Fatalf("empty NDJSON error = %v", err)
	}
}

func TestExternalTablesImportJSONInputAndGetOwnership(t *testing.T) {
	cases := []struct {
		name     string
		fixture  func(int) []byte
		importer func(*ExternalTables, string, []byte) error
	}{
		{"json", externalOwnedJSONFixture, recoveredJSON},
		{"ndjson", externalOwnedNDJSONFixture, recoveredNDJSON},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			data := testCase.fixture(3)
			tables := NewExternalTables()
			if err := testCase.importer(tables, "events", data); err != nil {
				t.Fatal(err)
			}
			before, ok := tables.Get("events")
			if !ok {
				t.Fatal("Get() did not find imported table")
			}
			for index := range data {
				data[index] = 'x'
			}
			first, ok := tables.Get("events")
			if !ok || !reflect.DeepEqual(first, before) {
				t.Fatalf("mutating input bytes changed the registered table: got=%#v want=%#v", first, before)
			}
			first.Columns[0] = "changed"
			first.Rows[0]["value"] = "changed"
			second, ok := tables.Get("events")
			if !ok || !reflect.DeepEqual(second, before) {
				t.Fatalf("mutating a Get() snapshot changed the registered table: got=%#v want=%#v", second, before)
			}
		})
	}
}

func externalOwnedJSONGenerationFixture(format string, rowCount int, generation string) []byte {
	var data bytes.Buffer
	if format == "json" {
		data.WriteByte('[')
	}
	for row := 0; row < rowCount; row++ {
		if format == "json" && row != 0 {
			data.WriteByte(',')
		}
		fmt.Fprintf(&data, `{"id":%d,"generation":"%s"}`, row, generation)
		if format == "ndjson" && row+1 != rowCount {
			data.WriteByte('\n')
		}
	}
	if format == "json" {
		data.WriteByte(']')
	}
	return data.Bytes()
}

func TestExternalTablesImportJSONConcurrentSnapshots(t *testing.T) {
	for _, format := range []string{"json", "ndjson"} {
		t.Run(format, func(t *testing.T) {
			tables := NewExternalTables()
			importer := recoveredJSON
			if format == "ndjson" {
				importer = recoveredNDJSON
			}
			oldData := externalOwnedJSONGenerationFixture(format, 4, "old")
			newData := externalOwnedJSONGenerationFixture(format, 4, "new")
			if err := importer(tables, "events", oldData); err != nil {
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
					if err := importer(tables, "events", data); err != nil {
						t.Errorf("concurrent import: %v", err)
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
						if !ok || len(table.Rows) != 4 {
							t.Errorf("Get() returned a partial or missing snapshot: %#v", table)
							return
						}
						generation, ok := table.Rows[0]["generation"].(string)
						if !ok {
							t.Errorf("generation has unexpected type: %#v", table.Rows[0]["generation"])
							return
						}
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
		})
	}
}

func TestJSONImportStreamNullRows(t *testing.T) {
	data := []byte(`[null,{"value":null},{},null]`)
	for _, method := range []jsonImportMethod{(*ExternalTables).ImportJSON, recoveredJSON} {
		seen := jsonImportStream(t, method, data)
		if !reflect.DeepEqual(seen, []Row{{}, {"value": nil}, {}, {}}) {
			t.Fatalf("unexpected streamed rows: %#v", seen)
		}
	}
}

type jsonImportMethod func(*ExternalTables, string, []byte) error

func jsonImportStream(t *testing.T, method jsonImportMethod, data []byte) []Row {
	t.Helper()
	tables := NewExternalTables()
	if err := method(tables, "events", data); err != nil {
		t.Fatal(err)
	}
	var seen []Row
	if err := tables.StreamSQLExternalSource(context.Background(), "events", func(row Row) error {
		seen = append(seen, row)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return seen
}

func jsonImportWorkloads(visit func(string, []byte, jsonImportMethod, jsonImportMethod)) {
	for _, tc := range externalOwnedJSONImportCases() {
		for _, size := range []int{16, 8192} {
			visit(fmt.Sprintf("%s%d", tc.name, size), tc.fixture(size), tc.reference, tc.run)
		}
	}
	mixed := "[" + strings.Repeat(`null,{"value":null},{},`, 64) + "null]"
	visit("mixed", []byte(mixed), (*ExternalTables).ImportJSON, recoveredJSON)
}

func TestJSONImportWorkloads(t *testing.T) {
	jsonImportWorkloads(func(name string, data []byte, primary, owned jsonImportMethod) {
		t.Run(name, func(t *testing.T) {
			want := jsonImportStream(t, primary, data)
			got := jsonImportStream(t, owned, data)
			if !reflect.DeepEqual(want, got) {
				t.Fatal("streamed rows differ")
			}
		})
	})
}

func BenchmarkJSONImportRecovery(b *testing.B) {
	jsonImportWorkloads(func(name string, data []byte, primary, owned jsonImportMethod) {
		b.Run(name, func(b *testing.B) {
			run := func(importer jsonImportMethod) func(*testing.B) {
				return func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						if err := importer(NewExternalTables(), "events", data); err != nil {
							b.Fatal(err)
						}
					}
				}
			}
			b.Run("primary", run(primary))
			b.Run("owned", run(owned))
		})
	})
}
