package hatCache

import (
	"context"
	"errors"
	"os"
	"runtime"
	"slices"
	"testing"
)

// Mirror BenchmarkRPD066Public without a timer or live marker.
func TestRPD066Costs(t *testing.T) {
	name := os.Getenv("RPD066_COST")
	if name == "" {
		t.Skip("run make inspect-rpd066-costs")
	}
	if !slices.Contains(rpd066Cases, name) || runtime.GOMAXPROCS(0) != 1 ||
		os.Getenv("GOGC") != "off" || os.Getenv("GOMEMLIMIT") != "off" {
		t.Fatal("need a replay fixture and one P with automatic GC disabled")
	}
	f := rpd066Fixture(t, name)
	ctx := context.Background()
	run := func() {
		sub, err := f.subscribe(ctx)
		if name == "limit" {
			if sub != nil {
				sub.Close()
				t.Fatal("unexpected replay success")
			}
			if !errors.Is(err, ErrCommandJournalSubscriptionReplayLimit) {
				t.Fatalf("unexpected replay error %v", err)
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		for _, seq := range f.want {
			record, ok := <-sub.Records()
			if !ok || record.Sequence != seq || record.Request.Key != f.keys[seq-1] {
				sub.Close()
				t.Fatalf("wrong replay at sequence %d", seq)
			}
		}
		sub.Close()
		if err := sub.Err(); err != nil {
			t.Fatal(err)
		}
	}
	run()
	run()
	var samples [10][2]uint64
	var before, after runtime.MemStats
	for i := range samples {
		runtime.ReadMemStats(&before)
		run()
		runtime.ReadMemStats(&after)
		if after.NumGC != before.NumGC {
			t.Fatal("collection during replay")
		}
		samples[i] = [2]uint64{after.TotalAlloc - before.TotalAlloc, after.Mallocs - before.Mallocs}
	}
	for i, sample := range samples {
		t.Logf("replay-cost %s %d %d %d", name, i, sample[0], sample[1])
	}
}
