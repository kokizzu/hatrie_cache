package hatCache

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
)

func TestRPD150MergeTruncation(t *testing.T) {
	dir := t.TempDir()
	db := filepath.Join(dir, "cache")
	spool := rpd149Spool(t)
	if err := spool.append("a", []byte("first")); err != nil {
		t.Fatal(err)
	}
	const size = 2*(64<<10) + 1
	if err := spool.append("b", make([]byte, size)); err != nil {
		t.Fatal(err)
	}
	if err := spool.rewind(); err != nil {
		t.Fatal(err)
	}
	for _, n := range []int64{size - 1, 65537, 65536, 65535, 1, 0} {
		if err := spool.file.Truncate(8 + 1 + 5 + 8 + 1 + n); err != nil {
			t.Fatal(err)
		}
		for _, present := range []bool{false, true} {
			replacements := map[string]snapshotCaptureReplacement{"b": {present: present}}
			path, count, err := buildPebbleGenerationSST(db, 1, StorageFormatBinary, spool, replacements, nil)
			want := io.ErrUnexpectedEOF
			if n == 0 {
				want = io.EOF
			}
			if err != want || count != 0 || path != "" {
				t.Fatalf("n=%d present=%t path=%q count=%d err=%v", n, present, path, count, err)
			}
			if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
				t.Fatalf("partial generation left behind: %v %v", entries, err)
			}
		}
	}
}

func TestRPD150MergeSave(t *testing.T) {
	save, verify := rpd150Fallback(t, 8, 131073)
	for range 2 {
		save()
		verify()
	}
}

func TestRPD150MergeBytes(t *testing.T) {
	if os.Getenv("RPD150_MERGE_BYTES") != "1" {
		t.Skip("use make rpd150merge-bytes")
	}
	if runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires single-P measurement")
	}
	for _, size := range []int{0, 65535, 65536, 65537, 131072, 1048576} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			db := filepath.Join(t.TempDir(), "cache")
			spool := rpd149Spool(t)
			replacements := make(map[string]snapshotCaptureReplacement)
			for i := range 8 {
				key := fmt.Sprintf("%d", i) + strings.Repeat("k", 254+i%3)
				if err := spool.append(key, make([]byte, size)); err != nil {
					t.Fatal(err)
				}
				replacements[key] = snapshotCaptureReplacement{}
			}
			run := func() {
				path, count, err := buildPebbleGenerationSST(db, 1, StorageFormatBinary, spool, replacements, nil)
				if err != nil || count != 0 || path != "" {
					t.Fatalf("expected empty generation: %q %d %v", path, count, err)
				}
			}
			run()
			runtime.GC()
			defer debug.SetGCPercent(debug.SetGCPercent(-1))
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			for range 4 {
				run()
			}
			runtime.ReadMemStats(&after)
			if before.NumGC != after.NumGC {
				t.Fatal("collection during sample")
			}
			t.Logf("merge4 %d %d %d", size, after.TotalAlloc-before.TotalAlloc, after.Mallocs-before.Mallocs)
		})
	}
}
