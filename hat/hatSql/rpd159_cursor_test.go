package hatSql

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"reflect"
	"testing"
)

func TestRPD159Cursor(t *testing.T) {
	var wire bytes.Buffer
	writer := NewSQLRowBinaryStreamWriter(&wire, []string{"s", "ok"})
	first := Row{"s": "keep\x00\xff", "ok": true}
	if err := writer.WriteRow(first); err != nil {
		t.Fatal(err)
	}
	if err := writer.WriteRow(Row{"s": "abcdefgh", "ok": false}); err != nil {
		t.Fatal(err)
	}
	if err := writer.Finish(); err != nil {
		t.Fatal(err)
	}
	for _, size := range []int{16, 4096} {
		for _, cut := range []int{0, 1, 4} {
			data := bytes.Clone(wire.Bytes()[:wire.Len()-cut])
			want := `SQL RowBinary stream row 1 column "ok": RowBinary row 1 column "ok" has invalid bool value 7`
			if cut == 0 {
				data[len(data)-1] = 7
				data = append(data, 99)
			} else if cut == 1 {
				want = `SQL RowBinary stream row 1 column "ok": unexpected EOF`
			} else {
				want = `SQL RowBinary stream row 1 column "s": unexpected EOF`
			}
			source := bufio.NewReaderSize(bytes.NewReader(data), size)
			reader, err := NewSQLRowBinaryStreamReader(source)
			if err != nil {
				t.Fatal(err)
			}
			if !reader.Next() || reader.Next() {
				t.Fatalf("size=%d cut=%d expected one good row", size, cut)
			}
			failure := reader.Err()
			if failure == nil || failure.Error() != want || errors.Is(failure, io.ErrUnexpectedEOF) != (cut != 0) {
				t.Fatalf("size=%d cut=%d got %v want %s", size, cut, failure, want)
			}
			if reader.Next() || reader.Err() != failure || !reflect.DeepEqual(reader.Row(), first) {
				t.Fatal("lost last row or terminal error")
			}
			if cut == 0 {
				if err := source.UnreadByte(); err != nil {
					t.Fatal(err)
				}
				tail, err := io.ReadAll(source)
				if err != nil || !bytes.Equal(tail, []byte{7, 99}) {
					t.Fatalf("caller tail %v error %v", tail, err)
				}
			}
		}
	}
}
