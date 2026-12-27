package hatSql

import (
	"bufio"
	"bytes"
	"io"
	"testing"
)

type rpd159DirectSource struct {
	*bytes.Reader
	length, capacity int
}

func (s *rpd159DirectSource) Read(p []byte) (int, error) {
	s.length, s.capacity = len(p), cap(p)
	return s.Reader.Read(p)
}

func TestRPD159Direct(t *testing.T) {
	var wire bytes.Buffer
	writer, err := NewSQLRowBinaryStreamWriterWithColumns(&wire, []SQLRowBinaryColumn{
		{Name: "ok", Type: SQLRowBinaryBool},
		{Name: "id", Type: SQLRowBinaryUUID},
	})
	if err != nil {
		t.Fatal(err)
	}
	id := [16]byte{1, 2, 3}
	if err := writer.WriteRow(Row{"ok": true, "id": id}); err != nil {
		t.Fatal(err)
	}
	if err := writer.Finish(); err != nil {
		t.Fatal(err)
	}
	// End the first source after the bool so the UUID bypasses the empty buffer.
	cut := wire.Len() - len(id)
	tail := &rpd159DirectSource{Reader: bytes.NewReader(wire.Bytes()[cut:])}
	input := io.MultiReader(bytes.NewReader(wire.Bytes()[:cut]), tail)
	reader, err := NewSQLRowBinaryStreamReader(bufio.NewReaderSize(input, 16))
	if err != nil {
		t.Fatal(err)
	}
	if !reader.Next() || reader.Row()["id"] != id {
		t.Fatalf("row=%v err=%v", reader.Row(), reader.Err())
	}
	if tail.length != 16 || tail.capacity != 32 {
		t.Fatalf("direct UUID read len=%d cap=%d, want 16/32", tail.length, tail.capacity)
	}
}
