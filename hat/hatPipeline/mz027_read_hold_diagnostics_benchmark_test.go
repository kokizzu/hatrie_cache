package hatPipeline

import "testing"

func BenchmarkMZ027RetentionSnapshotSummary(b *testing.B) {
	retention := benchmarkMZ027Retention(b, 64)
	defer func() { _ = retention.Close() }()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := retention.Snapshot("events"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMZ027ActiveLeases(b *testing.B) {
	retention := benchmarkMZ027Retention(b, 64)
	defer func() { _ = retention.Close() }()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		leases, err := retention.ActiveLeases("events")
		if err != nil {
			b.Fatal(err)
		}
		if len(leases) != 64 {
			b.Fatalf("ActiveLeases() length = %d, want 64", len(leases))
		}
	}
}

func BenchmarkMZ027ActiveLeasesNoHolds(b *testing.B) {
	retention := benchmarkMZ027Retention(b, 0)
	defer func() { _ = retention.Close() }()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		leases, err := retention.ActiveLeases("events")
		if err != nil {
			b.Fatal(err)
		}
		if len(leases) != 0 {
			b.Fatalf("ActiveLeases() length = %d, want 0", len(leases))
		}
	}
}

func TestMZ027ActiveLeasesAcrossIDWrap(t *testing.T) {
	retention := benchmarkMZ027Retention(t, 0)
	defer retention.Close()
	retention.nextID = ^uint64(0) - 1
	high, err := retention.Acquire("events", 1)
	if err != nil {
		t.Fatal(err)
	}
	low, err := retention.Acquire("events", 1000)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := retention.ActiveLeases("events")
	if err != nil || len(rows) != 2 || rows[0] != low || rows[1] != high {
		t.Fatalf("got %v, %v, want [%v %v]", rows, err, low, high)
	}
}

func TestMZ027ActiveLeasesAllocations(t *testing.T) {
	for _, count := range []int{0, 1, 2, 64, 128} {
		retention := benchmarkMZ027Retention(t, count)
		allocs := testing.AllocsPerRun(100, func() {
			rows, err := retention.ActiveLeases("events")
			if err != nil || len(rows) != count || (count == 0 && rows != nil) {
				t.Fatalf("count=%d got %v, %v", count, rows, err)
			}
			for i, row := range rows {
				id := uint64(i + 1)
				if row != (FrontierRetentionLease{ID: id, FrontierID: "events", AsOf: id}) {
					t.Fatalf("row %d: %v", i, row)
				}
			}
		})
		retention.Close()
		if allocs > float64(min(count, 1)) {
			t.Errorf("count=%d allocations=%g, expected only the result slice", count, allocs)
		}
	}
}

func benchmarkMZ027Retention(b testing.TB, leaseCount int) *FrontierRetentionRegistry {
	b.Helper()
	frontiers, err := NewFrontierRegistry(FrontierRegistryOptions{})
	if err != nil {
		b.Fatal(err)
	}
	if err := frontiers.Register("events"); err != nil {
		b.Fatal(err)
	}
	if err := frontiers.Advance("events", 1, 1000); err != nil {
		b.Fatal(err)
	}
	retention, err := NewFrontierRetentionRegistry(frontiers, FrontierRetentionOptions{MaxLeases: 128})
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < leaseCount; i++ {
		if _, err := retention.Acquire("events", uint64(i+1)); err != nil {
			_ = retention.Close()
			_ = frontiers.Close()
			b.Fatal(err)
		}
	}
	return retention
}
