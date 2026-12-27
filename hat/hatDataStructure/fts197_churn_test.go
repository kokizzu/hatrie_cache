package hatDataStructure

import (
	"fmt"
	"runtime"
	"strings"
	"testing"
)

func fts197LiveBytes() int64 {
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return int64(stats.HeapAlloc)
}

func TestFTS197Churn(t *testing.T) {
	for _, tc := range []struct {
		name   string
		prefix string
	}{
		{"released", ""},
		{"first", "a"},
		{"last", "z"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const count = 64
			long := strings.Repeat("m", 65536)
			before := fts197LiveBytes()
			index := NewTokenPostingsIndex()
			for i := uint32(1); i <= count; i++ {
				short := fmt.Sprintf("%s%d", tc.prefix, i)
				// The long term is deleted and its ID reused on the next iteration.
				index.Upsert(0, short+" "+long)
				if tc.prefix != "" {
					index.Upsert(i, short)
				}
				if !index.Delete(0) || len(index.RowsForToken(long)) != 0 {
					t.Fatal("deleted long term is still indexed")
				}
			}
			want := uint64(count)
			if tc.prefix == "" {
				want = 0
			}
			info := index.Info()
			if info.Terms != want || info.Rows != want || info.Postings != want {
				t.Fatalf("unexpected live index %+v", info)
			}
			for i := uint32(1); i <= count; i++ {
				rows := index.RowsForToken(fmt.Sprintf("%s%d", tc.prefix, i))
				if tc.prefix == "" {
					if len(rows) != 0 {
						t.Fatal("deleted short term is still indexed")
					}
				} else if len(rows) != 1 || rows[0] != i {
					t.Fatalf("term %d returned %v", i, rows)
				}
			}
			retained := fts197LiveBytes() - before
			runtime.KeepAlive(index)
			runtime.KeepAlive(long)
			t.Logf("FTS197 %s retained=%d", tc.name, retained)
		})
	}
}
