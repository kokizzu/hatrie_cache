//go:build !race

package hatPipeline

import (
	"context"
	"testing"
)

// Race instrumentation adds one allocation per grown event slice.
func TestMU01ConnectorRestoreAllocations(t *testing.T) {
	source := newMU01BenchmarkRegistry(t)
	defer source.Close(context.Background())
	wire, err := source.MarshalSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	impl := make(map[string]Connector)
	for _, status := range source.Snapshot() {
		impl[status.ID] = benchmarkLifecycleConnector{}
	}
	for _, stop := range []bool{false, true} {
		allocs := testing.AllocsPerRun(50, func() {
			var dst ConnectorRegistry
			if err := dst.RestoreSnapshot(wire, impl); err != nil {
				t.Fatal(err)
			}
			if stop {
				for id := range impl {
					if err := dst.Stop(context.Background(), id); err != nil {
						t.Fatal(err)
					}
				}
			}
		})
		t.Logf("stop=%v allocations=%g", stop, allocs)
		if (!stop && allocs > 200) || allocs > 264 {
			t.Errorf("stop=%v allocations=%g", stop, allocs)
		}
	}
}
