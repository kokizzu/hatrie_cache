package hatSql

import (
	"encoding/json"
	"os"
	"runtime"
	"testing"
)

// Anchor the profile below the harness and include every encoder allocation.
//
//go:noinline
func ipJSONProfileBatch(ip json.Marshaler, want string) bool {
	for range ipJSONProfileCalls {
		out, err := ip.MarshalJSON()
		if err != nil || string(out) != want {
			return false
		}
	}
	return true
}

const ipJSONProfileCalls = 1024

func TestSQLIPJSONProfile(t *testing.T) {
	if os.Getenv("HATRIE_IP_PROFILE") != "1" {
		t.Skip("use test-sql-ip-json-primary IP_JSON_PROFILE=1")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires single-P full allocation profiles")
	}
	cases := ipJSONCases()
	base := make([]int64, len(cases))
	total, _ := batchMemoryBytes(t, ipJSONProfileBatch, false)
	measure := func(ip json.Marshaler, want string) int64 {
		// Profile parsing can leave a partially filled tiny allocation
		// block. Start every batch after that work and charge whole blocks.
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		if !ipJSONProfileBatch(ip, want) {
			t.Fatalf("unexpected JSON for %T", ip)
		}
		runtime.ReadMemStats(&after)
		if before.NumGC != after.NumGC {
			t.Fatal("collection during batch")
		}
		next, _ := batchMemoryBytes(t, ipJSONProfileBatch, false)
		delta := next - total
		total = next
		if delta <= 0 {
			t.Fatal("missing batch allocations")
		}
		return delta
	}
	for i, tc := range cases {
		want := `"` + tc.want + `"`
		for pair := range 3 {
			a, b := measure(tc.ip, want), measure(tc.ip, want)
			if a != b || (pair > 0 && a != base[i]) {
				t.Fatalf("%s control %d: %d/%d previous=%d", tc.name, pair, a, b, base[i])
			}
			base[i] = a
		}
	}
	for i, tc := range cases {
		want := `"` + tc.want + `"`
		var first int64
		for pair := range 3 {
			left, right := tc.ip, tc.candidate()
			if pair%2 != 0 {
				left, right = right, left
			}
			a, b := measure(left, want), measure(right, want)
			if pair%2 != 0 {
				a, b = b, a
			}
			t.Logf("%s pair=%d bytes=%d/%d", tc.name, pair, a, b)
			if a != base[i] || b > a || (pair > 0 && b != first) {
				t.Fatalf("%s comparison drift or regression", tc.name)
			}
			first = b
		}
	}
}
