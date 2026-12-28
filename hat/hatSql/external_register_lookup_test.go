package hatSql

import (
	"fmt"
	"os"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

var registerCases = []struct {
	name        string
	width, rows int
	sparse      bool
}{
	{"empty", 64, 0, false},
	{"small", 3, 32, false},
	{"eight", 8, 32, false},
	{"nine", 9, 32, false},
	{"dense", 64, 32, false},
	{"wide", 256, 32, false},
	{"sparse", 256, 32, true},
}

func lookupTable(width, rows int, sparse bool) ExternalTable {
	table := ExternalTable{Columns: make([]string, width), Rows: make([]Row, rows)}
	for i := range table.Columns {
		table.Columns[i] = fmt.Sprintf("column_%03d", i)
	}
	for i := range table.Rows {
		row := Row{}
		for j, name := range table.Columns {
			if !sparse || j == 0 || j == width-1 {
				row[name] = i*width + j
			}
		}
		table.Rows[i] = row
	}
	return table
}

func TestRegisterLookup(t *testing.T) {
	for _, c := range registerCases {
		t.Run(c.name, func(t *testing.T) {
			for _, owner := range []string{"copied", "owned"} {
				t.Run(owner, func(t *testing.T) {
					clone := owner == "copied"
					tables := NewExternalTables()
					table := lookupTable(c.width, c.rows, c.sparse)
					want := lookupTable(c.width, c.rows, c.sparse)
					table.Columns[0] = " column_000 "
					if err := tables.registerExternalTable(" events ", table, clone); err != nil {
						t.Fatal(err)
					}
					table.Columns[0] = "changed"
					if clone && c.rows > 0 {
						table.Rows[0]["column_000"] = -1
					}
					check := func() {
						got, ok := tables.Get("events")
						if !ok || !reflect.DeepEqual(got, want) {
							t.Fatal("registered snapshot changed")
						}
					}
					check()
					invalid := ExternalTable{Columns: want.Columns, Rows: []Row{nil, {"column_000": nil}, {" Column_000": 1}}}
					err := tables.registerExternalTable(" events ", invalid, clone)
					if err == nil || err.Error() != `external table "events" row 3 has undeclared column " Column_000"` {
						t.Fatalf("row error = %v", err)
					}
					check()
					invalid.Columns = append([]string(nil), want.Columns...)
					invalid.Columns[c.width-1] = " column_000 "
					err = tables.registerExternalTable("events", invalid, clone)
					if err == nil || err.Error() != `external table column "column_000" is duplicated` {
						t.Fatalf("schema error = %v", err)
					}
					check()
				})
			}
		})
	}
}

func TestRegisterCosts(t *testing.T) {
	cell := os.Getenv("HATRIE_REGISTER_COST")
	if cell == "" {
		t.Skip("use make inspect-sql-register-heap")
	}
	name, ownership, ok := strings.Cut(cell, "/")
	if !ok || (ownership != "copied" && ownership != "owned") {
		t.Fatal("invalid ownership")
	}
	if runtime.GOMAXPROCS(0) != 1 || os.Getenv("GOGC") != "off" {
		t.Fatal("expected isolated heap process")
	}
	fts135IsolateTimer(t)
	for _, c := range registerCases {
		if c.name != name {
			continue
		}
		input := lookupTable(c.width, c.rows, c.sparse)
		want := lookupTable(c.width, c.rows, c.sparse)
		tables := NewExternalTables()
		batch := func() {
			for range 4 {
				if err := tables.registerExternalTable("events", input, ownership == "copied"); err != nil {
					t.Fatal(err)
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
				t.Fatal("collection during registration")
			}
			got, found := tables.Get("events")
			if !found || !reflect.DeepEqual(got, want) {
				t.Fatal("snapshot mismatch")
			}
			t.Logf("register-cost %s %d %d %d", cell, i, after.TotalAlloc-before.TotalAlloc, after.Mallocs-before.Mallocs)
		}
		return
	}
	t.Fatal("unknown workload")
}

func BenchmarkRegisterLookup(b *testing.B) {
	for _, c := range registerCases {
		for _, owner := range []string{"copied", "owned"} {
			b.Run(c.name+"/"+owner, func(b *testing.B) {
				table := lookupTable(c.width, c.rows, c.sparse)
				tables := NewExternalTables()
				clone := owner == "copied"
				b.ReportAllocs()
				for b.Loop() {
					if err := tables.registerExternalTable("events", table, clone); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
