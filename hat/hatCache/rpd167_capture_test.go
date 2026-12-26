package hatCache

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"testing"
)

type rpd167ShortWriter struct{ calls int }

func (w *rpd167ShortWriter) Write(p []byte) (int, error) {
	w.calls++
	return len(p) - 1, nil
}

func TestRPD167HeaderBoundary(t *testing.T) {
	for free := 0; free <= 9; free++ {
		prefix := bytes.Repeat([]byte{0x91}, 16-free)
		for _, fail := range []bool{false, true} {
			var output bytes.Buffer
			short := &rpd167ShortWriter{}
			var dst io.Writer = &output
			if fail {
				dst = short
			}
			spool := pebbleRecordSpool{writer: bufio.NewWriterSize(dst, 16)}
			if _, err := spool.writer.Write(prefix); err != nil {
				t.Fatal(err)
			}
			err := spool.append("ab", []byte{5})
			if fail {
				if err != io.ErrShortWrite || spool.count != 0 || short.calls != 1 {
					t.Fatalf("free %d error %v count %d calls %d", free, err, spool.count, short.calls)
				}
				if err := spool.append("", nil); err != io.ErrShortWrite || short.calls != 1 || spool.count != 0 {
					t.Fatalf("free %d lost sticky failure", free)
				}
				continue
			}
			if err != nil || spool.count != 1 || spool.writer.Flush() != nil {
				t.Fatalf("free %d append failed: %v", free, err)
			}
			want := append(prefix, 0, 0, 0, 2, 0, 0, 0, 1, 'a', 'b', 5)
			if !bytes.Equal(output.Bytes(), want) {
				t.Fatalf("free %d frame %x", free, output.Bytes())
			}
		}
	}
}

func rpd167Capture(tb testing.TB, count, size int) func() {
	spool := rpd149Spool(tb)
	keys := make([]string, count)
	data := bytes.Repeat([]byte{0x93}, size)
	var want []byte
	for i := range keys {
		keys[i] = fmt.Sprintf("key%08d", i)
		want = binary.BigEndian.AppendUint32(want, uint32(len(keys[i])))
		want = binary.BigEndian.AppendUint32(want, uint32(size))
		want = append(want, keys[i]...)
		want = append(want, data...)
	}
	run := func() {
		if _, err := spool.file.Seek(0, io.SeekStart); err != nil {
			tb.Fatal(err)
		}
		spool.count = 0
		for _, key := range keys {
			if err := spool.append(key, data); err != nil {
				tb.Fatal(err)
			}
		}
		if err := spool.writer.Flush(); err != nil || spool.count != count {
			tb.Fatalf("count %d flush %v", spool.count, err)
		}
	}
	run()
	got, err := os.ReadFile(spool.path)
	if err != nil || !bytes.Equal(got, want) {
		tb.Fatalf("capture mismatch: got %d bytes, want %d, err %v", len(got), len(want), err)
	}
	return run
}

func TestRPD167Capture(t *testing.T) {
	for _, tc := range rpd149Cases {
		t.Run(tc.name, func(t *testing.T) {
			run := rpd167Capture(t, tc.count, tc.size)
			t.Logf("RPD167 %s allocs=%.0f", tc.name, testing.AllocsPerRun(5, run))
		})
	}
}

func BenchmarkRPD167Capture(b *testing.B) {
	for _, tc := range rpd149Cases {
		b.Run(tc.name, func(b *testing.B) {
			run := rpd167Capture(b, tc.count, tc.size)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
