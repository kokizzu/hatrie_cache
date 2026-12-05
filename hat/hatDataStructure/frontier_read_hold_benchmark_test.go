package hatDataStructure

import (
	"strconv"
	"testing"
)

var frontierReadHoldBenchmarkSink uint64

func BenchmarkFrontierReadHoldSafeSince(b *testing.B) {
	for _, active := range []int{0, 1, 8, 64} {
		b.Run("active="+strconv.Itoa(active), func(b *testing.B) {
			holds := NewFrontierReadHoldSet()
			for index := 0; index < active; index++ {
				if _, err := holds.Acquire(uint64(index), uint64(index)+100); err != nil {
					b.Fatal(err)
				}
			}
			b.ResetTimer()
			for index := 0; index < b.N; index++ {
				frontierReadHoldBenchmarkSink = holds.SafeSince(^uint64(0))
			}
		})
	}
}

func BenchmarkFrontierReadHoldLifecycle(b *testing.B) {
	holds := NewFrontierReadHoldSet()
	b.ReportAllocs()
	b.ResetTimer()
	for index := 0; index < b.N; index++ {
		hold, err := holds.Acquire(uint64(index), uint64(index)+1)
		if err != nil {
			b.Fatal(err)
		}
		if err := hold.Advance(uint64(index)+1, uint64(index)+2); err != nil {
			b.Fatal(err)
		}
		if err := hold.Release(); err != nil {
			b.Fatal(err)
		}
	}
}

func newFrontierReadHoldBenchmarkSet(b *testing.B, active int) (*FrontierReadHoldSet, []*FrontierReadHold) {
	b.Helper()
	holds := NewFrontierReadHoldSet()
	leases := make([]*FrontierReadHold, active)
	for index := range leases {
		lease, err := holds.Acquire(uint64(index), uint64(index)+100)
		if err != nil {
			b.Fatal(err)
		}
		leases[index] = lease
	}
	return holds, leases
}

func BenchmarkFrontierReadHoldSafeSinceReadHeavy(b *testing.B) {
	const active = 64
	const readsPerUpdate = 16
	holds, leases := newFrontierReadHoldBenchmarkSet(b, active)
	minimumIndex := 0
	nextSince := uint64(active)
	b.ReportAllocs()
	b.ResetTimer()
	for index := 0; index < b.N; index++ {
		for read := 0; read < readsPerUpdate; read++ {
			frontierReadHoldBenchmarkSink = holds.SafeSince(^uint64(0))
		}
		if err := leases[minimumIndex].Advance(nextSince, nextSince+100); err != nil {
			b.Fatal(err)
		}
		minimumIndex = (minimumIndex + 1) % active
		nextSince++
	}
}

func BenchmarkFrontierReadHoldMinimumAdvance64(b *testing.B) {
	const active = 64
	_, leases := newFrontierReadHoldBenchmarkSet(b, active)
	minimumIndex := 0
	nextSince := uint64(active)
	b.ReportAllocs()
	b.ResetTimer()
	for index := 0; index < b.N; index++ {
		if err := leases[minimumIndex].Advance(nextSince, nextSince+100); err != nil {
			b.Fatal(err)
		}
		minimumIndex = (minimumIndex + 1) % active
		nextSince++
	}
}
