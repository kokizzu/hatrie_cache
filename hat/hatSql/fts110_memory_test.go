package hatSql

import (
	"os"
	"runtime"
	"testing"
)

// Include one known allocation so a missing stack cannot pass as zero.
//
//go:noinline
func bitmapMemoryBatch(expr sqlExpr, want any) (*[1024]byte, int) {
	marker := new([1024]byte)
	correct := 0
	for range 8 {
		if evalSQLExpr(expr, nil, sqlExecRow{}) == want {
			correct++
		}
	}
	return marker, correct
}

func TestBitmapQueryMemory(t *testing.T) {
	if os.Getenv("BITMAP_PROFILE") != "query" {
		t.Skip("use make fts110multi-memory")
	}
	for _, q := range fts110Queries() {
		profileBitmapExpr(t, "bitmap", q.name, q.expr, q.want)
	}
}

func TestMembershipQueryMemory(t *testing.T) {
	if os.Getenv("MEMBERSHIP_PROFILE") != "query" {
		t.Skip("use make fts111-memory")
	}
	for _, q := range fts111Queries() {
		profileBitmapExpr(t, "membership", q.name, q.expr, q.want)
	}
}

func profileBitmapExpr(t *testing.T, kind, name string, expr sqlExpr, want any) {
	if expr.kind == "" {
		return
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires isolated single-P full profiling")
	}
	t.Run(name, func(t *testing.T) {
		runtime.GC()
		marker, correct := bitmapMemoryBatch(expr, want)
		total, held := batchMemoryBytes(t, bitmapMemoryBatch, false)
		runtime.KeepAlive(marker)
		size := int64(len(marker))
		if correct != 8 || held != size || total < size {
			t.Fatalf("correct=%d total=%d held=%d", correct, total, held)
		}
		allocated, live := batchMemoryBytes(t, bitmapMemoryBatch, true)
		runtime.KeepAlive(expr)
		if allocated != total || live != 0 {
			t.Fatalf("total=%d allocated=%d live=%d", total, allocated, live)
		}
		t.Logf("%s-memory %s calls=8 allocated=%d live=%d", kind, name, allocated-size, live)
	})
}
