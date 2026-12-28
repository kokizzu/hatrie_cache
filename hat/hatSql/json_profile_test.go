package hatSql

import (
	"encoding/json"
	"os"
	"runtime"
	"testing"
)

// Only count allocations below anchor. Finish profile parsing before resetting
// the tiny allocator, and keep any pool warmup outside the measured stack.
func profileJSONPairs(t *testing.T, anchor any, count int, name func(int) string,
	prepare func(i int, candidate bool) (warm, batch func() bool)) {
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires single-P full allocation profiles")
	}
	base := make([]int64, count)
	total, _ := batchMemoryBytes(t, anchor, false)
	measure := func(i int, candidate bool) int64 {
		warm, batch := prepare(i, candidate)
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		if (warm != nil && !warm()) || !batch() {
			t.Fatalf("%s unexpected JSON, candidate=%t", name(i), candidate)
		}
		runtime.ReadMemStats(&after)
		if before.NumGC != after.NumGC {
			t.Fatal("collection during batch")
		}
		next, _ := batchMemoryBytes(t, anchor, false)
		delta := next - total
		total = next
		if delta <= 0 {
			t.Fatal("missing batch allocations")
		}
		return delta
	}
	for i := range count {
		for pair := range 3 {
			a, b := measure(i, false), measure(i, false)
			if a != b || (pair > 0 && a != base[i]) {
				t.Fatalf("%s control %d: %d/%d previous=%d", name(i), pair, a, b, base[i])
			}
			base[i] = a
		}
	}
	for i := range count {
		var first int64
		for pair := range 3 {
			reverse := pair%2 != 0
			a, b := measure(i, reverse), measure(i, !reverse)
			if reverse {
				a, b = b, a
			}
			t.Logf("%s pair=%d bytes=%d/%d", name(i), pair, a, b)
			if a != base[i] || b > a || (pair > 0 && b != first) {
				t.Fatalf("%s comparison drift or regression", name(i))
			}
			first = b
		}
	}
}

//go:noinline
func bitmapJSONProfileBatch(encode func() bool) bool {
	// Include complete groups of both two- and three-byte tiny results.
	for range 120 {
		if !encode() {
			return false
		}
	}
	return true
}

func TestSQLBitmapJSONProfile(t *testing.T) {
	if os.Getenv("HATRIE_BITMAP_PROFILE") != "1" {
		t.Skip("use test-sql-bitmap-json-primary BITMAP_JSON_PROFILE=1")
	}
	profileJSONPairs(t, bitmapJSONProfileBatch, len(bitmapJSONCases),
		func(i int) string { return bitmapJSONCases[i] },
		func(i int, candidate bool) (warm, batch func() bool) {
			bitmap := bitmapJSONFixture(bitmapJSONCases[i])
			raw, err := json.Marshal(bitmap.Values())
			if err != nil {
				t.Fatal(err)
			}
			want := string(raw)
			encode := func() bool {
				if candidate {
					out := bitmapJSONVisitor(bitmap)
					return cap(out) == len(out) && string(out) == want
				}
				out, err := bitmap.MarshalJSON()
				return err == nil && string(out) == want
			}
			return encode, func() bool { return bitmapJSONProfileBatch(encode) }
		})
}
