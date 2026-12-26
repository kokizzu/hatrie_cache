package hatSql

import (
	"bufio"
	"bytes"
	"io"
	"reflect"
	"strings"
	"testing"
)

func TestRPD159Boundaries(t *testing.T) {
	for _, kind := range []SQLRowBinaryType{
		SQLRowBinaryInt64, SQLRowBinaryUint64, SQLRowBinaryFloat64, SQLRowBinaryDateTime,
		SQLRowBinaryDuration, SQLRowBinaryBool, SQLRowBinaryDate, SQLRowBinaryUUID,
		SQLRowBinaryIPv4, SQLRowBinaryIPv6, SQLRowBinaryEnum8, SQLRowBinaryEnum16,
		SQLRowBinaryDecimal128, SQLRowBinaryDecimal256, SQLRowBinaryString,
	} {
		data := bytes.Repeat([]byte{1}, sqlRowBinaryStreamFixedWidth(kind))
		if kind == SQLRowBinaryString {
			data = []byte("\x05a\x00\xffbc")
		}
		for n := 0; n <= len(data); n++ {
			r := bufio.NewReader(bytes.NewReader(data[:n]))
			_, _ = r.Peek(n)
			got, err := readSQLRowBinaryStreamValue(r, kind, 0, "v")
			if n < len(data) {
				want := error(io.ErrUnexpectedEOF)
				if n == 0 || kind == SQLRowBinaryString && n == 1 {
					want = io.EOF
				}
				if err != want || r.Buffered() != 0 {
					t.Fatalf("kind %d cut %d got %v buffered %d", kind, n, err, r.Buffered())
				}
				continue
			}
			want, _, decodeErr := decodeSQLRowBinaryValue(kind, data, 0, 0, "v")
			if err != nil || decodeErr != nil || !reflect.DeepEqual(got, want) || r.Buffered() != 0 {
				t.Fatalf("kind %d got %v/%v want %v/%v", kind, got, err, want, decodeErr)
			}
			if err := r.UnreadByte(); err != nil {
				t.Fatal(err)
			}
			if last, err := r.ReadByte(); err != nil || last != data[n-1] {
				t.Fatalf("kind %d last byte %x/%v", kind, last, err)
			}
		}
	}
}

type rpd159Case struct {
	name string
	size int
}

var rpd159Cases = []rpd159Case{
	{"fixed", 4096}, {"strings", 4096}, {"mixed", 4096}, {"tiny", 16},
	{"large", 4096}, {"bytes", 4096}, {"empty", 4096}, {"single", 4096},
}

func (c rpd159Case) runner(tb testing.TB) func() {
	var wire bytes.Buffer
	cols := []string{"id", "value"}
	if c.name == "strings" || c.name == "bytes" || c.name == "large" {
		cols = cols[1:]
	}
	w := NewSQLRowBinaryStreamWriter(&wire, cols)
	count := 128
	if c.name == "single" {
		count = 1
	}
	rows := make([]Row, count)
	for i := range rows {
		s := strings.Repeat(string(rune('a'+i%26)), 39)
		row := Row{"id": int64(i), "value": s}
		switch c.name {
		case "fixed":
			row["value"] = int64(i + 1000)
		case "strings":
			delete(row, "id")
		case "large":
			row = Row{"value": strings.Repeat(s, 120)}
		case "bytes":
			row = Row{"value": []byte(s)}
		case "empty":
			row["value"] = ""
		}
		rows[i] = row
		if err := w.WriteRow(row); err != nil {
			tb.Fatal(err)
		}
	}
	if err := w.Finish(); err != nil {
		tb.Fatal(err)
	}
	open := func() *SQLRowBinaryStreamReader {
		r, err := NewSQLRowBinaryStreamReader(bufio.NewReaderSize(bytes.NewReader(wire.Bytes()), c.size))
		if err != nil {
			tb.Fatal(err)
		}
		return r
	}
	r := open()
	var got []Row
	for r.Next() {
		got = append(got, r.Row())
	}
	if r.Err() != nil || !reflect.DeepEqual(got, rows) {
		tb.Fatalf("%s: retained rows differ, count %d, err %v", c.name, len(got), r.Err())
	}
	return func() {
		r := open()
		n := 0
		for r.Next() {
			n++
		}
		if n != count || r.Err() != nil {
			tb.Fatalf("rows %d, err %v", n, r.Err())
		}
	}
}

func TestRPD159Stream(t *testing.T) {
	for _, c := range rpd159Cases {
		t.Run(c.name, func(t *testing.T) {
			t.Logf("RPD159 %s allocs=%.0f", c.name, testing.AllocsPerRun(5, c.runner(t)))
		})
	}
}

func BenchmarkRPD159Stream(b *testing.B) {
	for _, c := range rpd159Cases {
		b.Run(c.name, func(b *testing.B) {
			run := c.runner(b)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
