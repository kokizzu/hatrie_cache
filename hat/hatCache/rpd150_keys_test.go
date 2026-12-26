package hatCache

import (
	"bytes"
	"io"
	"strings"
	"testing"
)

func TestRPD150KeyOwnership(t *testing.T) {
	spool := rpd149Spool(t)
	keys := []string{"", "a", "b", "one", "two", "\x00\xff\x80", "猫", strings.Repeat("x", 255),
		strings.Repeat("y", 256), strings.Repeat("z", 256), strings.Repeat("a", 257),
		"short", strings.Repeat("b", 65537), "last", ""}
	var size int64
	for i, key := range keys {
		if err := spool.append(key, []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
		size += int64(9 + len(key))
	}
	var retained []string
	for range 2 {
		if err := spool.rewind(); err != nil {
			t.Fatal(err)
		}
		for i, want := range keys {
			key, value, ok, err := spool.next()
			if err != nil || !ok || key != want || !bytes.Equal(value, []byte{byte(i)}) {
				t.Fatalf("record %d: ok=%t error=%v", i, ok, err)
			}
			retained = append(retained, key)
		}
		if _, _, ok, err := spool.next(); err != nil || ok {
			t.Fatalf("end: ok=%t error=%v", ok, err)
		}
	}
	for i, key := range retained {
		if key != keys[i%len(keys)] {
			t.Fatalf("retained key %d changed", i)
		}
	}
	// A partial header following a valid record must never reuse stale lengths.
	if err := spool.file.Truncate(size - 2); err != nil {
		t.Fatal(err)
	}
	if err := spool.rewind(); err != nil {
		t.Fatal(err)
	}
	for range len(keys) - 1 {
		if _, _, ok, err := spool.next(); !ok || err != nil {
			t.Fatal("lost a complete record")
		}
	}
	if _, _, ok, err := spool.next(); ok || err != io.ErrUnexpectedEOF {
		t.Fatalf("partial header: ok=%t error=%v", ok, err)
	}
}
