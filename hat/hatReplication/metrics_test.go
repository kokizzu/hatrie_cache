package hatReplication

import (
	"math"
	"math/bits"
	"slices"
	"testing"
	"time"
)

// rpd186Bucket adapts logarithmic indexing to inclusive batch limits.
// The last two finite buckets span two powers of two apiece.
func rpd186Bucket(items int) int {
	if items <= 0 || items > 16384 {
		return -1
	}
	if items > 4096 {
		return 12
	}
	if items > 1024 {
		return 11
	}
	return bits.Len(uint(items - 1))
}

func TestMetricsBatchBucketParity(t *testing.T) {
	var metrics Metrics
	metrics.ObserveTargetBatchItems("peer", -1)
	metrics.ObserveTargetBatchItems("peer", 0)
	if len(metrics.Snapshot().TargetBatchItems) != 0 {
		t.Fatal("nonpositive observations created a histogram")
	}
	bounds := []float64{1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 4096, 16384}
	want := make([]uint64, len(bounds))
	var count uint64
	var sum float64
	check := func(items int) {
		t.Helper()
		metrics.ObserveTargetBatchItems("peer", items)
		count++
		sum += float64(items)
		if slot := rpd186Bucket(items); slot >= 0 {
			want[slot]++
		}
		got := metrics.Snapshot().TargetBatchItems["peer"]
		if got.Count != count || got.Sum != sum || !slices.Equal(got.Bounds, bounds) || !slices.Equal(got.Buckets, want) {
			t.Fatalf("after %d items got %+v, want count=%d sum=%g buckets=%v", items, got, count, sum, want)
		}
	}
	for items := 1; items <= 16385; items++ {
		check(items)
	}
	check(math.MaxInt)
}

func TestMetricsFractionalLatency(t *testing.T) {
	var metrics Metrics
	metrics.ObserveTargetLatency("peer", time.Millisecond)
	metrics.ObserveTargetLatency("peer", 1500*time.Microsecond)
	got := metrics.Snapshot().TargetLatencyMillis["peer"]
	if got.Count != 2 || got.Sum != 2.5 || got.Buckets[0] != 1 || got.Buckets[1] != 1 {
		t.Fatalf("fractional milliseconds or independent counts lost: %+v", got)
	}
}

func TestMetricsRecordsIndependentHistogramsAndTransitions(t *testing.T) {
	var metrics Metrics
	metrics.ObserveTargetLatency("node-b", 12*time.Millisecond)
	metrics.ObserveTargetBatchItems("node-b", 3)
	metrics.ObserveRetryDelay(25 * time.Millisecond)
	metrics.RecordCircuitTransition("node-b", "open")

	snapshot := metrics.Snapshot()
	if got := snapshot.TargetLatencyMillis["node-b"]; got.Count != 1 || got.Sum != 12 {
		t.Fatalf("latency = %#v, want one 12ms observation", got)
	}
	if got := snapshot.TargetBatchItems["node-b"]; got.Count != 1 || got.Sum != 3 {
		t.Fatalf("batch = %#v, want one three-item observation", got)
	}
	if got := snapshot.RetryDelayMillis; got.Count != 1 || got.Sum != 25 {
		t.Fatalf("retry = %#v, want one 25ms observation", got)
	}
	if got := snapshot.CircuitBreakerTransitions["node-b"]["open"]; got != 1 {
		t.Fatalf("transitions = %#v, want node-b/open=1", snapshot.CircuitBreakerTransitions)
	}
	delete(snapshot.TargetLatencyMillis, "node-b")
	if _, exists := metrics.Snapshot().TargetLatencyMillis["node-b"]; !exists {
		t.Fatal("snapshot aliases metrics state")
	}
}

func TestMetricsRecordsWireBytesByEncoding(t *testing.T) {
	var metrics Metrics
	metrics.ObserveTargetWireBytes("node-b", "gzip", 17)
	metrics.ObserveTargetWireBytes("node-b", "gzip", 3)
	metrics.ObserveTargetWireBytes("node-b", "", 11)

	snapshot := metrics.Snapshot()
	if got := snapshot.TargetWireBytes["node-b"]["gzip"]; got != 20 {
		t.Fatalf("gzip wire bytes = %d, want 20", got)
	}
	if got := snapshot.TargetWireBytes["node-b"]["identity"]; got != 11 {
		t.Fatalf("identity wire bytes = %d, want 11", got)
	}
	if got := snapshot.TargetWireRequests["node-b"]["gzip"]; got != 2 {
		t.Fatalf("gzip wire requests = %d, want 2", got)
	}
	if got := snapshot.TargetWireRequests["node-b"]["identity"]; got != 1 {
		t.Fatalf("identity wire requests = %d, want 1", got)
	}

	delete(snapshot.TargetWireBytes["node-b"], "gzip")
	if got := metrics.Snapshot().TargetWireBytes["node-b"]["gzip"]; got != 20 {
		t.Fatal("wire byte snapshot aliases metrics state")
	}
}

func TestMetricsRecordsQueueTiming(t *testing.T) {
	var metrics Metrics
	metrics.ObserveQueueWait(7 * time.Millisecond)
	metrics.ObserveQueueService(19 * time.Millisecond)

	snapshot := metrics.Snapshot()
	if got := snapshot.QueueWaitMillis; got.Count != 1 || got.Sum != 7 {
		t.Fatalf("queue wait = %#v, want one 7ms observation", got)
	}
	if got := snapshot.QueueServiceMillis; got.Count != 1 || got.Sum != 19 {
		t.Fatalf("queue service = %#v, want one 19ms observation", got)
	}
}

func BenchmarkMetricsObserveQueueTiming(b *testing.B) {
	var metrics Metrics
	b.ReportAllocs()
	b.ResetTimer()
	for idx := 0; idx < b.N; idx++ {
		metrics.ObserveQueueWait(time.Microsecond)
		metrics.ObserveQueueService(2 * time.Microsecond)
	}
}
