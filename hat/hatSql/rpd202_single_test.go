package hatSql

import (
	"fmt"
	"os"
	"testing"
)

func TestRPD202SingleWire(t *testing.T) {
	columns := []SQLRowBinaryColumn{
		{Name: "a", Type: SQLRowBinaryInt64, Nullable: true},
		{Name: "b", Type: SQLRowBinaryBool},
		{Name: "c", Type: SQLRowBinaryUint64},
		{Name: "d", Type: SQLRowBinaryInt64},
	}
	for _, tc := range []struct {
		encode func([]SQLRowBinaryColumn, []SQLRow) ([]byte, error)
		magic  string
	}{{EncodeSQLRowBinaryDelta, "HSD1"}, {EncodeSQLRowBinaryDoubleDelta, "HSD2"}} {
		for _, test := range []struct {
			row  SQLRow
			body string
			err  string
		}{
			{SQLRow{"b": true, "c": ^uint64(0), "d": int64(-2)}, "\x01\x01\x01\x03", ""},
			{SQLRow{"a": int64(-1), "b": false, "c": uint64(2), "d": int64(3)}, "\x00\x01\x00\x04\x06", ""},
			{nil, "", `RowBinary delta row 0 column "b" is NULL but not nullable`},
			{SQLRow{"a": int64(1), "b": "bad"}, "", `RowBinary delta row 0 column "b" expects bool, got string`},
		} {
			got, err := tc.encode(columns, []SQLRow{test.row})
			if test.err != "" {
				if got != nil || err == nil || err.Error() != test.err {
					t.Fatalf("%s got %x, %v, want nil and %q", tc.magic, got, err, test.err)
				}
			} else if err != nil || string(got) != tc.magic+"\x01"+test.body {
				t.Fatalf("%s got %x, %v, want body %x", tc.magic, got, err, test.body)
			}
		}
	}
}

func TestRPD202SingleWidths(t *testing.T) {
	for _, width := range []int{4, 5, 32, 33, 128} {
		for _, double := range []bool{false, true} {
			name := fmt.Sprintf("w%d", width)
			if double {
				name += "Double"
			}
			t.Run(name, func(t *testing.T) {
				run := (rpd202Case{name, width, 1, double}).runner(t)
				run()
				if os.Getenv("RPD202_SINGLE_BYTES") == "1" {
					rpd202Sample(t, name, run)
				}
			})
		}
	}
}
