package hatSql

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"testing"
	"testing/iotest"
)

func TestRPD159Width(t *testing.T) {
	stop := errors.New("source stopped")
	for _, kind := range []SQLRowBinaryType{
		SQLRowBinaryBool, SQLRowBinaryEnum16, SQLRowBinaryDate,
		SQLRowBinaryInt64, SQLRowBinaryUUID, SQLRowBinaryDecimal256,
	} {
		width := sqlRowBinaryStreamFixedWidth(kind)
		for n := 0; n <= width; n++ {
			input := io.MultiReader(iotest.OneByteReader(bytes.NewReader(bytes.Repeat([]byte{1}, n))), iotest.ErrReader(stop))
			r := bufio.NewReaderSize(input, 16)
			_, err := readSQLRowBinaryStreamValue(r, kind, 0, "field")
			if n < width {
				if err != stop {
					t.Fatalf("width=%d cut=%d lost source error: %v", width, n, err)
				}
				continue
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, err := r.ReadByte(); err != stop {
				t.Fatalf("width=%d lost trailing error: %v", width, err)
			}
		}
	}
}
