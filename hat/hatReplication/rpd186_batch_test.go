package hatReplication

import (
	"slices"
	"sync"
	"testing"
)

var rpd186Cases = []struct {
	name  string
	items int
}{
	{"one", 1}, {"normal", 32}, {"kilo", 1024}, {"gap", 1025},
	{"tail", 4097}, {"overflow", 16385}, {"mixed", 0}, {"snapshot", -1},
}

var rpd186Mix = [...]int{1, 32, 1024, 1025, 4097, 16385, 64, 256}

func rpd186Fixture(items int) (*Metrics, func()) {
	m := new(Metrics)
	m.ObserveTargetBatchItems("node-b", 32)
	switch items {
	case -1:
		return m, func() { m.Snapshot() }
	case 0:
		i := 0
		return m, func() {
			m.ObserveTargetBatchItems("node-b", rpd186Mix[i&7])
			i++
		}
	default:
		return m, func() { m.ObserveTargetBatchItems("node-b", items) }
	}
}

func TestRPD186Batch(t *testing.T) {
	for _, tc := range rpd186Cases {
		t.Run(tc.name, func(t *testing.T) {
			m, run := rpd186Fixture(tc.items)
			n := testing.AllocsPerRun(15, run)
			t.Logf("RPD186 %s allocs=%.0f", tc.name, n)
			if tc.items >= 0 && n != 0 {
				t.Fatal("steady-state observation allocated")
			}
			want := make([]uint64, len(targetBatchItemsBuckets))
			want[5] = 1
			count, sum := uint64(1), 32
			for i := 0; tc.items >= 0 && i < 16; i++ {
				size := tc.items
				if size == 0 {
					size = rpd186Mix[i&7]
				}
				count++
				sum += size
				for j, bound := range targetBatchItemsBuckets {
					if float64(size) <= bound {
						want[j]++
						break
					}
				}
			}
			got := m.Snapshot().TargetBatchItems["node-b"]
			if got.Count != count || got.Sum != float64(sum) || !slices.Equal(got.Buckets, want) {
				t.Fatalf("unexpected snapshot %+v", got)
			}
		})
	}
}

func TestRPD186Concurrent(t *testing.T) {
	var m Metrics
	if m.Snapshot().TargetBatchItems != nil {
		t.Fatal("expected nil map before first observation")
	}
	var wg sync.WaitGroup
	for _, key := range []string{"a", "b", "a", "b"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 256 {
				m.ObserveTargetBatchItems(key, 1025)
			}
		}()
	}
	for range 64 {
		for _, h := range m.Snapshot().TargetBatchItems {
			h.Bounds[11], h.Buckets[11] = 0, 0
		}
	}
	wg.Wait()
	first := m.Snapshot()
	first.TargetBatchItems["a"].Buckets[11] = 0
	first.TargetBatchItems["a"].Bounds[11] = 0
	last := m.Snapshot()
	for _, key := range []string{"a", "b"} {
		h := last.TargetBatchItems[key]
		if h.Count != 512 || h.Sum != 512*1025 || h.Buckets[11] != 512 || h.Bounds[11] != 4096 {
			t.Fatalf("target %s changed: %+v", key, h)
		}
	}
}

func BenchmarkRPD186Batch(b *testing.B) {
	for _, tc := range rpd186Cases {
		b.Run(tc.name, func(b *testing.B) {
			_, run := rpd186Fixture(tc.items)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
