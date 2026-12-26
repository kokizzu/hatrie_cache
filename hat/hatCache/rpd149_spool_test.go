package hatCache

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

type rpd149Window struct {
	src    io.Reader
	window []byte
	pos    int
	err    error
}

func (w *rpd149Window) Read(dst []byte) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	if w.pos == len(w.window) {
		if len(dst) >= cap(w.window) {
			return w.src.Read(dst)
		}
		n, err := w.src.Read(w.window[:cap(w.window)])
		if n == 0 {
			return 0, err
		}
		w.window = w.window[:n]
		w.pos = 0
		w.err = err
	}
	n := copy(dst, w.window[w.pos:])
	w.pos += n
	if w.pos == len(w.window) {
		err := w.err
		w.err = nil
		return n, err
	}
	return n, nil
}

type rpd149ErrorReader struct{ sent bool }

func (r *rpd149ErrorReader) Read(p []byte) (int, error) {
	if r.sent {
		return 0, io.EOF
	}
	r.sent = true
	return copy(p, "abcdef"), io.ErrClosedPipe
}

func TestRPD149ReadError(t *testing.T) {
	window := &rpd149Window{src: &rpd149ErrorReader{}, window: make([]byte, 0, 16)}
	var dst [8]byte
	if _, err := io.ReadFull(window, dst[:3]); err != nil {
		t.Fatal(err)
	}
	n, err := io.ReadFull(window, dst[3:])
	if n != 3 || err != io.ErrClosedPipe || string(dst[:6]) != "abcdef" {
		t.Fatalf("second read: %d, %v, %q", n, err, dst)
	}
}

func rpd149Spool(tb testing.TB) *pebbleRecordSpool {
	tb.Helper()
	spool, err := newPebbleRecordSpool(tb.TempDir(), "records")
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(spool.remove)
	return spool
}

func TestRPD149Fallback(t *testing.T) {
	dir := t.TempDir()
	store, err := OpenPebbleStore(filepath.Join(dir, "cache"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	trie := newTestTrie(t)
	value := strings.Repeat("x", 1024)
	for i := 0; i < 256; i++ {
		trie.UpsertString(fmt.Sprintf("key:%03d", i), value)
	}
	attempts := 0
	trie.snapshotCapturePageHook = func(page int) {
		if page != 1 {
			return
		}
		attempts++
		trie.UpsertString("key:000", fmt.Sprint(attempts))
		if attempts == pebbleGenerationOptimisticAttempts+1 {
			trie.Delete("key:001")
			trie.UpsertString("key:001:new", "inserted")
		}
	}
	if err := store.Save(trie); err != nil {
		t.Fatal(err)
	}
	if attempts != pebbleGenerationOptimisticAttempts+1 {
		t.Fatalf("expected spool after retries, got %d captures", attempts)
	}
	restored := newTestTrie(t)
	if _, err := store.Load(restored); err != nil {
		t.Fatal(err)
	}
	if restored.GetString("key:000") != fmt.Sprint(attempts) || restored.Exists("key:001") ||
		restored.GetString("key:001:new") != "inserted" || len(restored.Entries(true)) != 256 {
		t.Fatal("spool did not reconcile the final replacements")
	}
	for i := 2; i < 256; i++ {
		if restored.GetString(fmt.Sprintf("key:%03d", i)) != value {
			t.Fatalf("record %d changed", i)
		}
	}
	paths, err := filepath.Glob(filepath.Join(dir, "cache.capture-*"))
	if err != nil || len(paths) != 0 {
		t.Fatalf("spool cleanup: %v, %v", paths, err)
	}
}

func TestRPD149Truncated(t *testing.T) {
	spool := rpd149Spool(t)
	if err := spool.append("key", []byte("data")); err != nil {
		t.Fatal(err)
	}
	if err := spool.rewind(); err != nil {
		t.Fatal(err)
	}
	for length := int64(14); length >= 0; length-- {
		if err := spool.file.Truncate(length); err != nil {
			t.Fatal(err)
		}
		if err := spool.rewind(); err != nil {
			t.Fatal(err)
		}
		_, _, ok, err := spool.next()
		want := io.ErrUnexpectedEOF
		switch length {
		case 0:
			want = nil
		case 8, 11:
			want = io.EOF
		}
		if ok || err != want {
			t.Fatalf("length %d: ok=%t error=%v want %v", length, ok, err, want)
		}
	}
}

var rpd149Cases = []struct {
	name        string
	count, size int
}{
	{"small", 512, 32},
	{"batch", 4096, 128},
	{"medium", 256, 1024},
	{"empty", 0, 0},
	{"one", 1, 32},
	{"zero", 16, 0},
	{"boundary", 4, 65517},
	{"large", 4, 131072},
}

func rpd149Replay(tb testing.TB, count, size int) func() {
	spool := rpd149Spool(tb)
	keys := make([]string, count)
	values := make([][]byte, count)
	for i := range keys {
		keys[i] = fmt.Sprintf("key%08d", i)
		values[i] = bytes.Repeat([]byte{byte(i)}, size)
		if err := spool.append(keys[i], values[i]); err != nil {
			tb.Fatal(err)
		}
	}
	if err := spool.rewind(); err != nil {
		tb.Fatal(err)
	}
	return func() {
		if err := spool.rewind(); err != nil {
			tb.Fatal(err)
		}
		var first []byte
		for i := range keys {
			key, data, ok, err := spool.next()
			if err != nil || !ok || key != keys[i] || !bytes.Equal(data, values[i]) {
				tb.Fatalf("record %d mismatch: %v", i, err)
			}
			if i == 0 {
				first = data
			}
		}
		if _, _, ok, err := spool.next(); ok || err != nil {
			tb.Fatalf("end: ok=%t error=%v", ok, err)
		}
		if count > 0 && !bytes.Equal(first, values[0]) {
			tb.Fatal("first record overwritten")
		}
	}
}

// A single proc read contributes one call to the following sample.
func rpd149Reads() int64 {
	f, err := os.Open("/proc/thread-self/io")
	if err != nil {
		return -1
	}
	defer f.Close()
	var buf [512]byte
	n, err := f.Read(buf[:])
	if err == nil {
		for _, line := range strings.Split(string(buf[:n]), "\n") {
			var count int64
			if _, err := fmt.Sscanf(line, "syscr: %d", &count); err == nil {
				return count
			}
		}
	}
	return -1
}

func TestRPD149Spool(t *testing.T) {
	for _, tc := range rpd149Cases {
		t.Run(tc.name, func(t *testing.T) {
			run := rpd149Replay(t, tc.count, tc.size)
			run()
			allocs := testing.AllocsPerRun(5, run)
			runtime.LockOSThread()
			defer runtime.UnlockOSThread()
			start := rpd149Reads()
			before := rpd149Reads()
			run()
			after := rpd149Reads()
			reads := int64(-1)
			if start >= 0 && before == start+1 && after > before {
				reads = after - before - 1
			}
			t.Logf("RPD149 %s allocs=%.0f reads=%d", tc.name, allocs, reads)
		})
	}
}

func BenchmarkRPD149Spool(b *testing.B) {
	for _, tc := range rpd149Cases {
		b.Run(tc.name, func(b *testing.B) {
			run := rpd149Replay(b, tc.count, tc.size)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
