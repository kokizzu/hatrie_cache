package hatSql

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"testing"
)

func TestRPD202Wire(t *testing.T) {
	columns := []SQLRowBinaryColumn{{Name: "v", Type: SQLRowBinaryInt64}}
	rows := []SQLRow{{"v": int64(1)}, {"v": int64(2)}, {"v": int64(5)}}
	for _, tc := range []struct {
		encode func([]SQLRowBinaryColumn, []SQLRow) ([]byte, error)
		want   string
	}{
		{EncodeSQLRowBinaryDelta, "HSD1\x03\x02\x02\x06"},
		{EncodeSQLRowBinaryDoubleDelta, "HSD2\x03\x02\x00\x04"},
	} {
		got, err := tc.encode(columns, rows)
		if err != nil || string(got) != tc.want {
			t.Fatalf("got %x, %v, want %x", got, err, tc.want)
		}
	}
}

type rpd202Case struct {
	name        string
	width, rows int
	double      bool
}

var rpd202Cases = []rpd202Case{
	{"wide", 128, 1, false}, {"wideDouble", 128, 1, true},
	{"one", 1, 1, false}, {"oneDouble", 1, 1, true},
	{"batch", 8, 128, false}, {"batchDouble", 8, 128, true},
	{"nullable", 33, 128, false}, {"nullableDouble", 33, 128, true},
}

func (tc rpd202Case) runner(tb testing.TB) func() {
	encode, marker := EncodeSQLRowBinaryDelta, "HSD1"
	if tc.double {
		encode, marker = EncodeSQLRowBinaryDoubleDelta, "HSD2"
	}
	columns := make([]SQLRowBinaryColumn, tc.width)
	for i := range columns {
		columns[i] = SQLRowBinaryColumn{Name: fmt.Sprintf("c%d", i), Type: SQLRowBinaryInt64, Nullable: true}
	}
	rows := make([]SQLRow, tc.rows)
	want := binary.AppendUvarint([]byte(marker), uint64(tc.rows))
	// Keep the last two non-null samples, independently of the encoder's
	// delta state. Unsigned arithmetic models wrapping at the signed limits.
	last, older := make([]uint64, tc.width), make([]uint64, tc.width)
	for r := range rows {
		rows[r] = make(SQLRow, tc.width)
		for c, column := range columns {
			if (r+c)%7 == 6 {
				want = append(want, 1)
				continue
			}
			v := int64(17*r + c)
			switch (r + c) % 19 {
			case 4:
				v = math.MinInt64
			case 5:
				v = math.MaxInt64
			}
			rows[r][column.Name] = v
			diff := uint64(v) - last[c]
			if tc.double {
				diff = uint64(v) - 2*last[c] + older[c]
			}
			want = binary.AppendVarint(append(want, 0), int64(diff))
			older[c], last[c] = last[c], uint64(v)
		}
	}
	return func() {
		got, err := encode(columns, rows)
		if err != nil || !bytes.Equal(got, want) {
			tb.Fatalf("wire mismatch for %s, got %d bytes, want %d, error %v", tc.name, len(got), len(want), err)
		}
	}
}

func TestRPD202History(t *testing.T) {
	for _, tc := range rpd202Cases {
		t.Run(tc.name, func(t *testing.T) {
			run := tc.runner(t)
			run()
			t.Logf("RPD202 %s allocs=%.0f", tc.name, testing.AllocsPerRun(20, run))
		})
	}
}

func BenchmarkRPD202History(b *testing.B) {
	for _, tc := range rpd202Cases {
		b.Run(tc.name, func(b *testing.B) {
			run := tc.runner(b)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
