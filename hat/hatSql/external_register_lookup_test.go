package hatSql

import (
	"fmt"
	"reflect"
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
			for _, clone := range []bool{true, false} {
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
			}
		})
	}
}

func BenchmarkRegisterLookup(b *testing.B) {
	for _, c := range registerCases {
		b.Run(c.name, func(b *testing.B) {
			table := lookupTable(c.width, c.rows, c.sparse)
			tables := NewExternalTables()
			b.ReportAllocs()
			for b.Loop() {
				if err := tables.Register("events", table); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
