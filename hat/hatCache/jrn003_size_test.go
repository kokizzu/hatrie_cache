package hatCache

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"reflect"
	"testing"
	"testing/iotest"
)

func TestJRN003Size(t *testing.T) {
	want := commandJournalEntry{Version: commandJournalVersion, Sequence: 1,
		Request: CacheCommandRequest{Command: "SETSTR", Key: "k", Value: "v"}}
	body, err := marshalCommandJournalEntryBinaryPayload(want)
	if err != nil || len(body) >= 128 {
		t.Fatalf("expected short payload, got %d bytes, %v", len(body), err)
	}
	frame := func(prefix []byte, rest ...byte) []byte {
		data := append([]byte(nil), commandJournalBinaryMagic...)
		return append(append(data, prefix...), rest...)
	}
	read := func(r io.Reader) *bufio.Reader {
		return bufio.NewReader(iotest.OneByteReader(r))
	}
	// Preserve non-minimal encodings and count every consumed prefix byte.
	for width := 1; width <= binary.MaxVarintLen64; width++ {
		prefix := make([]byte, width)
		prefix[0] = byte(len(body))
		for i := 0; i < width-1; i++ {
			prefix[i] |= 0x80
		}
		data := frame(prefix, body...)
		r := read(bytes.NewReader(append(data, 42)))
		got, n, complete, err := readCommandJournalEntry(r)
		if err != nil || !complete || n != len(data) || !reflect.DeepEqual(got, want) {
			t.Fatalf("width %d: entry %#v, bytes %d, complete %v, err %v", width, got, n, complete, err)
		}
		if next, err := r.ReadByte(); next != 42 || err != nil {
			t.Fatalf("width %d: next byte %d, %v", width, next, err)
		}
	}
	for width := 0; width < binary.MaxVarintLen64; width++ {
		data := frame(bytes.Repeat([]byte{0x80}, width))
		for _, failure := range []error{io.EOF, io.ErrUnexpectedEOF, io.ErrClosedPipe} {
			r := read(io.MultiReader(bytes.NewReader(data), iotest.ErrReader(failure)))
			_, n, complete, err := readCommandJournalEntry(r)
			if failure == io.EOF {
				failure = nil
			}
			if n != 0 || complete || err != failure {
				t.Fatalf("partial width %d: bytes %d, complete %v, err %v, want %v", width, n, complete, err, failure)
			}
		}
	}
	for _, last := range []byte{1, 2, 127, 128, 255} {
		prefix := append(bytes.Repeat([]byte{0xff}, 9), last)
		r := read(bytes.NewReader(frame(prefix, 42)))
		_, n, complete, err := readCommandJournalEntry(r)
		if n != 0 || complete || err == nil {
			t.Fatalf("last byte %d: bytes %d, complete %v, err %v", last, n, complete, err)
		}
		if last == 1 {
			if !errors.Is(err, errCommandJournalBinaryRecordTooLarge) {
				t.Fatalf("max uint64: %v", err)
			}
		} else if err.Error() != "hatriecache: invalid binary command journal record size" {
			t.Fatalf("overflow: %v", err)
		}
		if next, err := r.ReadByte(); next != 42 || err != nil {
			t.Fatalf("overflow consumed following byte: %d, %v", next, err)
		}
	}
}

func BenchmarkJRN003Size(b *testing.B) {
	BenchmarkJRN001Scan(b)
}
