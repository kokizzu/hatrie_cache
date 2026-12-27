package hatSql

import (
	"fmt"
	"math"
	"testing"
)

func TestRPD202DecodeWire(t *testing.T) {
	columns := []SQLRowBinaryColumn{{Name: "x", Type: SQLRowBinaryUint64, Nullable: true}}
	// First value follows a null. A second null must preserve the predictor.
	for _, wire := range []string{"HSD1\x04\x01\x00\x06\x01\x00\x06", "HSD2\x04\x01\x00\x06\x01\x00\x00"} {
		rows, err := DecodeSQLRowBinaryDelta(columns, []byte(wire))
		if err != nil || len(rows) != 4 || rows[0]["x"] != nil || rows[1]["x"] != uint64(3) ||
			rows[2]["x"] != nil || rows[3]["x"] != uint64(6) {
			t.Fatalf("wire %x got %v, %v", wire, rows, err)
		}
		for input, want := range map[string]string{
			wire[:len(wire)-1]: "RowBinary delta row 3 column \"x\": RowBinary delta value delta is truncated",
			wire + "x":         "RowBinary delta has 1 trailing bytes",
		} {
			got, err := DecodeSQLRowBinaryDelta(columns, []byte(input))
			if got != nil || err == nil || err.Error() != want {
				t.Fatalf("wire %x got %v, %v", input, got, err)
			}
		}
	}
}

func (tc rpd202Case) decodeRunner(tb testing.TB) func() {
	encode := EncodeSQLRowBinaryDelta
	if tc.double {
		encode = EncodeSQLRowBinaryDoubleDelta
	}
	columns := make([]SQLRowBinaryColumn, tc.width)
	for c := range columns {
		columns[c] = SQLRowBinaryColumn{Name: fmt.Sprintf("c%d", c), Type: SQLRowBinaryUint64, Nullable: true}
	}
	rows := make([]SQLRow, tc.rows)
	for r := range rows {
		rows[r] = make(SQLRow, tc.width)
		for c, column := range columns {
			v := uint64(11*(r/2) + c)
			if (r+c)%17 == 2 {
				v = math.MaxUint64
			}
			if (r+c)%7 != 6 {
				rows[r][column.Name] = v
			} else {
				rows[r][column.Name] = nil
			}
		}
	}
	wire, err := encode(columns, rows)
	if err != nil {
		tb.Fatal(err)
	}
	return func() {
		got, err := DecodeSQLRowBinaryDelta(columns, wire)
		if err != nil || len(got) != len(rows) {
			tb.Fatalf("got %d rows, %v", len(got), err)
		}
		for r, row := range got {
			if len(row) != tc.width {
				tb.Fatalf("row %d width %d", r, len(row))
			}
			for _, column := range columns {
				if v, ok := row[column.Name]; !ok || v != rows[r][column.Name] {
					tb.Fatalf("row %d column %s got %v", r, column.Name, v)
				}
			}
		}
	}
}

func TestRPD202Decode(t *testing.T) {
	for _, tc := range rpd202Cases {
		t.Run(tc.name, func(t *testing.T) {
			run := tc.decodeRunner(t)
			run()
			t.Logf("RPD202 %s allocs=%.0f", tc.name, testing.AllocsPerRun(20, run))
		})
	}
}

func BenchmarkRPD202Decode(b *testing.B) {
	for _, tc := range rpd202Cases {
		b.Run(tc.name, func(b *testing.B) {
			run := tc.decodeRunner(b)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
