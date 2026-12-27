package hatSql

import (
	"os"
	"runtime"
	"testing"
)

// Include one known allocation so a missing stack cannot pass as zero.
//
//go:noinline
func bitmapMemoryBatch(q fts110Query) (*[1024]byte, int) {
	marker := new([1024]byte)
	correct := 0
	for range 8 {
		if evalSQLExpr(q.expr, nil, sqlExecRow{}) == q.want {
			correct++
		}
	}
	return marker, correct
}

func TestBitmapQueryMemory(t *testing.T) {
	if os.Getenv("BITMAP_PROFILE") != "query" {
		t.Skip("use make fts110multi-memory")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires isolated single-P full profiling")
	}
	for _, q := range fts110Queries() {
		if q.expr.kind == "" {
			continue
		}
		t.Run(q.name, func(t *testing.T) {
			runtime.GC()
			marker, correct := bitmapMemoryBatch(q)
			total, held := batchMemoryBytes(t, bitmapMemoryBatch, false)
			runtime.KeepAlive(marker)
			size := int64(len(marker))
			if correct != 8 || held != size || total < size {
				t.Fatalf("correct=%d total=%d held=%d", correct, total, held)
			}
			allocated, live := batchMemoryBytes(t, bitmapMemoryBatch, true)
			runtime.KeepAlive(q)
			if allocated != total || live != 0 {
				t.Fatalf("total=%d allocated=%d live=%d", total, allocated, live)
			}
			t.Logf("bitmap-memory %s calls=8 allocated=%d live=%d", q.name, allocated-size, live)
		})
	}
}
