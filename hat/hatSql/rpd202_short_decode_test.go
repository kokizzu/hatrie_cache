package hatSql

import (
	"fmt"
	"os"
	"reflect"
	"testing"
)

func TestRPD202ShortWire(t *testing.T) {
	columns := []SQLRowBinaryColumn{
		{Name: "a", Type: SQLRowBinaryInt64, Nullable: true},
		{Name: "b", Type: SQLRowBinaryBool},
		{Name: "c", Type: SQLRowBinaryUint64},
	}
	for _, magic := range []string{"HSD1", "HSD2"} {
		for _, tc := range []struct {
			body string
			want []SQLRow
			err  string
		}{
			{"\x00", []SQLRow{}, ""},
			{"\x00x", nil, "RowBinary delta has 1 trailing bytes"},
			{"\x01\x01\x01\x01", []SQLRow{{"a": nil, "b": true, "c": ^uint64(0)}}, ""},
			{"\x01\x00\x03\x00\x04", []SQLRow{{"a": int64(-2), "b": false, "c": uint64(2)}}, ""},
			{"\x01\x02", nil, `RowBinary delta row 0 column "a" has invalid NULL marker 2`},
			{"\x01\x01\x02", nil, `RowBinary delta row 0 column "b" has invalid bool value 2`},
			{"\x01\x01\x01", nil, `RowBinary delta row 0 column "c": RowBinary delta value delta is truncated`},
			{"\x01\x01\x01\x80", nil, `RowBinary delta row 0 column "c": RowBinary delta value delta is invalid`},
			{"\x01\x01\x01\x01x", nil, "RowBinary delta has 1 trailing bytes"},
		} {
			got, err := DecodeSQLRowBinaryDelta(columns, []byte(magic+tc.body))
			if !reflect.DeepEqual(got, tc.want) || (err == nil) != (tc.err == "") || err != nil && err.Error() != tc.err {
				t.Fatalf("%s %x got %#v, %v, want %#v, %q", magic, tc.body, got, err, tc.want, tc.err)
			}
		}
	}
}

func TestRPD202ShortWidths(t *testing.T) {
	for _, width := range []int{4, 5, 32, 33, 128} {
		for _, double := range []bool{false, true} {
			name := fmt.Sprintf("w%d", width)
			if double {
				name += "Double"
			}
			t.Run(name, func(t *testing.T) {
				run := (rpd202Case{name, width, 1, double}).decodeRunner(t)
				run()
				if os.Getenv("RPD202_SINGLE_BYTES") == "1" {
					rpd202Sample(t, name, run)
				}
			})
		}
	}
}
