package hatCache

import (
	"bytes"
	"io"
	"os"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

var rpd150Shapes = []string{"ascending", "descending", "crossing"}

func rpd150ReplayKeys(t testing.TB, shape string) (func(), []string) {
	spool := rpd149Spool(t)
	keys := make([]string, 256)
	for i := range keys {
		size := i + 1
		switch shape {
		case "descending":
			size = len(keys) - i
		case "crossing":
			size = 255 + i%3
		}
		keys[i] = strings.Repeat(string([]byte{byte(i)}), size)
		if err := spool.append(keys[i], []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	held := make([]string, len(keys))
	run := func() {
		if err := spool.rewind(); err != nil {
			t.Fatal(err)
		}
		for i := range keys {
			key, data, ok, err := spool.next()
			if err != nil || !ok || len(data) != 1 || data[0] != byte(i) {
				t.Fatalf("record %d: ok=%t err=%v", i, ok, err)
			}
			held[i] = key
		}
		for i := range keys {
			if held[i] != keys[i] {
				t.Fatalf("record %d changed after replay", i)
			}
		}
	}
	return run, held
}

func BenchmarkRPD150VariableKeys(b *testing.B) {
	for _, shape := range rpd150Shapes {
		b.Run(shape, func(b *testing.B) {
			run, _ := rpd150ReplayKeys(b, shape)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}

func TestRPD150VariableKeys(t *testing.T) {
	for _, shape := range rpd150Shapes {
		t.Run(shape, func(t *testing.T) {
			run, held := rpd150ReplayKeys(t, shape)
			if os.Getenv("RPD150_PROFILE") == "keys" {
				rpd150KeyProfile(t, shape, run, held)
				return
			}
			t.Logf("RPD149 variable-%s allocs=%.0f", shape, testing.AllocsPerRun(5, run))
		})
	}
}

// Profile one cold replay per process. Include the caller's local header
// and everything below the replay closure, excluding fixture construction.
func rpd150KeyProfile(t *testing.T, shape string, run func(), held []string) {
	t.Helper()
	if runtime.MemProfileRate != 1 {
		t.Fatal("key profiling requires memprofilerate=1")
	}
	name := runtime.FuncForPC(reflect.ValueOf(run).Pointer()).Name()
	sample := func() (allocated, live int64) {
		for range 3 {
			runtime.GC()
		}
		n, _ := runtime.MemProfile(nil, true)
		records := make([]runtime.MemProfileRecord, n+256)
		n, ok := runtime.MemProfile(records, true)
		if !ok {
			t.Fatal("incomplete key profile")
		}
		for _, record := range records[:n] {
			frames := runtime.CallersFrames(record.Stack())
			for {
				frame, more := frames.Next()
				if frame.Function == name {
					allocated += record.AllocBytes
					live += record.InUseBytes()
					break
				}
				if !more {
					break
				}
			}
		}
		return allocated, live
	}
	run()
	allocated, live := sample()
	runtime.KeepAlive(held)
	clear(held)
	total, released := sample()
	if total != allocated || live == 0 || released != 0 {
		t.Fatalf("unexpected key bytes: allocated=%d total=%d held=%d released=%d", allocated, total, live, released)
	}
	t.Logf("RPD150-profile %s allocated=%d held=%d released=%d", shape, allocated, live, released)
}

func TestRPD150PartialReplay(t *testing.T) {
	for _, size := range []int{255, 256, 257} {
		spool := rpd149Spool(t)
		first := strings.Repeat("a", 256)
		if err := spool.append(first, []byte("seed")); err != nil {
			t.Fatal(err)
		}
		if err := spool.append(strings.Repeat("b", size), []byte("data")); err != nil {
			t.Fatal(err)
		}
		if err := spool.rewind(); err != nil {
			t.Fatal(err)
		}
		for n := 8 + size + 3; n >= 0; n-- {
			if err := spool.file.Truncate(int64(8 + len(first) + 4 + n)); err != nil {
				t.Fatal(err)
			}
			if err := spool.rewind(); err != nil {
				t.Fatal(err)
			}
			key, data, ok, err := spool.next()
			if err != nil || !ok || key != first || string(data) != "seed" {
				t.Fatalf("bad seed at size %d cut %d", size, n)
			}
			want := io.ErrUnexpectedEOF
			switch n {
			case 0:
				want = nil
			case 8, 8 + size:
				want = io.EOF
			}
			k, v, valid, got := spool.next()
			if got != want || valid || k != "" || v != nil || key != first || string(data) != "seed" {
				t.Fatalf("size %d cut %d: ok=%t err=%v want %v", size, n, valid, got, want)
			}
		}
	}
}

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
