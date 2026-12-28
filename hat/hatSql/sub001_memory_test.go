package hatSql

import (
	"os"
	"reflect"
	"runtime"
	"testing"
)

func TestSUB001RetainedOwnership(t *testing.T) {
	tc := sub001Case{"durable", 3, 1}
	f := newSub001Fixture(t, tc)
	sub := f.subs[0]
	if err := f.refresh(tc, 1); err != nil {
		t.Fatal(err)
	}
	check := func(revision uint64, first int64) {
		t.Helper()
		snap, ok := sub.Snapshot()
		if !ok || snap.Revision != revision || !reflect.DeepEqual(snap.Result.Columns, []string{"v"}) ||
			len(snap.Result.Rows) == 0 || snap.Result.Rows[0]["v"] != first {
			t.Fatalf("snapshot changed: %+v", snap)
		}
		snap.Result.Rows[0]["v"] = int64(-1)
		snap.Result.Columns[0] = "reader"
	}
	check(2, 4)
	f.data[0]["v"] = int64(-2)
	if len(f.durable) != 1 || len(sub.Updates()) != 1 {
		t.Fatal("missing durable or channel update")
	}
	update := <-sub.Updates()
	f.durable[0].Result.Rows[0]["v"] = int64(-3)
	update.Result.Columns[0] = "consumer"
	check(2, 4)

	// The ordinary publisher still receives a caller-owned result.
	input := QueryResult{Columns: []string{"v"}, Rows: []Row{{"v": int64(99)}}}
	sub.publish(input)
	input.Rows[0]["v"] = int64(-4)
	input.Columns[0] = "caller"
	check(3, 99)
	check(3, 99)
}

func TestSUB001CloneMemory(t *testing.T) {
	if os.Getenv("SUB001_MEMORY") != "1" {
		t.Skip("use make inspect-sub001-storage")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires isolated single-P allocation profiling")
	}
	for _, tc := range sub001Cases {
		t.Run(tc.name, func(t *testing.T) {
			// Start GC workers before any clone stack can be charged
			// for runtime.gcBgMarkStartWorkers (CP4697).
			runtime.GC()
			f := newSub001Fixture(t, tc)
			// Warm both alternating values and fill the coalescing queue.
			f.cycle(t, tc, 1)
			f.cycle(t, tc, 2)
			before, held := batchMemoryBytes(t, cloneQueryResult, false)
			for frontier := uint64(3); frontier <= 10; frontier++ {
				f.cycle(t, tc, frontier)
			}
			after, live := batchMemoryBytes(t, cloneQueryResult, false)
			runtime.KeepAlive(f)
			if held == 0 || live != held || after < before || (after == before) != (tc.name == "unrelated") {
				t.Fatalf("invalid clone profile before=%d held=%d after=%d live=%d", before, held, after, live)
			}
			t.Logf("subscription-memory %s calls=8 allocated=%d live=%d", tc.name, after-before, live)
		})
	}
}
