package hatCache

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"
)

func TestQuerySQLTimeSeriesPrunesConfiguredTimePartitions(t *testing.T) {
	t.Parallel()
	trie := newTestTrie(t)
	janStart := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	febStart := janStart.AddDate(0, 1, 0)
	marStart := febStart.AddDate(0, 1, 0)
	trie.UpsertString("events:2026-01", `[{"at":"2026-01-15T00:00:00Z","value":2}]`)
	trie.UpsertString("events:2026-02", `[{"at":"2026-02-15T00:00:00Z","value":8}]`)
	if err := trie.ConfigureSQLTimePartitions("events", []SQLTimePartition{
		{Key: "events:2026-01", Start: janStart, End: febStart},
		{Key: "events:2026-02", Start: febStart, End: marStart},
	}); err != nil {
		t.Fatalf("ConfigureSQLTimePartitions() error = %v", err)
	}
	plan, available := trie.SQLTimePartitionPruningPlan("events", febStart, marStart)
	if !available || len(plan.Keys) != 1 || plan.Keys[0] != "events:2026-02" {
		t.Fatalf("SQLTimePartitionPruningPlan() = %#v, %t", plan, available)
	}
	result, err := QuerySQLTimeSeries(context.Background(), "FROM CACHE('events') AS event SELECT event.at, event.value", trie, nil, SQLQueryOptions{}, SQLTimeSeriesOptions{TimeField: "at", ValueField: "value", Start: febStart, End: marStart, Interval: 24 * time.Hour})
	if err != nil {
		t.Fatalf("QuerySQLTimeSeries() error = %v", err)
	}
	if len(result.Buckets) != 28 || result.Buckets[14].Count != 1 || result.Buckets[14].Average != 8 {
		t.Fatalf("time-partitioned result = %#v", result)
	}
}

func TestSQLTimePartitionPruningBenchmarkHostGateBoundaries(t *testing.T) {
	tests := []struct {
		name     string
		loadavg  string
		cpus     int
		procs    int
		wantFail string
	}{
		{name: "inclusive limits", loadavg: "8 8 8 8/32 100", cpus: 32, procs: 1},
		{name: "load15 over", loadavg: "1 1 8.01 1/32 100", cpus: 32, procs: 1, wantFail: "load15 exceeds 8"},
		{name: "runnable over", loadavg: "1 1 1 9/32 100", cpus: 32, procs: 1, wantFail: "runnable exceeds 8"},
		{name: "wrong CPU count", loadavg: "1 1 1 1/32 100", cpus: 16, procs: 1, wantFail: "logical CPU count is not 32"},
		{name: "wrong GOMAXPROCS", loadavg: "1 1 1 1/32 100", cpus: 32, procs: 2, wantFail: "GOMAXPROCS is not 1"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := sqlTimePartitionPruningBenchmarkHostGateFailure(test.loadavg, test.cpus, test.procs); got != test.wantFail {
				t.Fatalf("host gate failure = %q, want %q", got, test.wantFail)
			}
		})
	}
}

func TestSQLTimePartitionPruningBenchmarkArmOrderAlternates(t *testing.T) {
	want := [][2]string{{"A", "B"}, {"B", "A"}, {"A", "B"}, {"B", "A"}, {"A", "B"}, {"B", "A"}}
	for round, expected := range want {
		if got := sqlTimePartitionPruningBenchmarkArmOrder(round); got != expected {
			t.Errorf("round %d arm order = %v, want %v", round, got, expected)
		}
	}
}

func TestConfigureSQLTimePartitionsRejectsOverlappingRanges(t *testing.T) {
	t.Parallel()
	trie := newTestTrie(t)
	start := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	err := trie.ConfigureSQLTimePartitions("events", []SQLTimePartition{
		{Key: "events:a", Start: start, End: start.Add(24 * time.Hour)},
		{Key: "events:b", Start: start.Add(12 * time.Hour), End: start.Add(36 * time.Hour)},
	})
	if err == nil {
		t.Fatal("ConfigureSQLTimePartitions() accepted overlapping ranges")
	}
}

func TestSQLTimePartitionPruningPlanMatchesLinearOracle(t *testing.T) {
	t.Parallel()

	const partitionCount = 512
	origin := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	partitions := make([]SQLTimePartition, 0, partitionCount)
	for index := partitionCount - 1; index >= 0; index-- {
		start := origin.Add(time.Duration(index*3) * time.Hour)
		partitions = append(partitions, SQLTimePartition{
			Key:   fmt.Sprintf("events:%04d", index),
			Start: start,
			End:   start.Add(time.Hour),
		})
	}
	trie := newTestTrie(t)
	if err := trie.ConfigureSQLTimePartitions("events", partitions); err != nil {
		t.Fatalf("ConfigureSQLTimePartitions() error = %v", err)
	}

	type timeWindow struct {
		start time.Time
		end   time.Time
	}
	windows := []timeWindow{
		{start: origin.Add(-time.Hour), end: origin},
		{start: origin, end: origin.Add(time.Hour)},
		{start: origin.Add(time.Hour), end: origin.Add(3 * time.Hour)},
		{start: origin.Add(3 * time.Hour), end: origin.Add(4 * time.Hour)},
		{start: origin.Add(3*time.Hour - time.Nanosecond), end: origin.Add(4*time.Hour + time.Nanosecond)},
	}
	for index := 0; index < 2000; index++ {
		startOffset := (index*7919 + 17) % (partitionCount*3 + 128)
		width := 1 + (index*37)%64
		start := origin.Add(time.Duration(startOffset) * time.Hour)
		windows = append(windows, timeWindow{start: start, end: start.Add(time.Duration(width) * time.Hour)})
	}

	for windowIndex, window := range windows {
		got, available := trie.SQLTimePartitionPruningPlan("events", window.start, window.end)
		if !available {
			t.Fatalf("window %d: SQLTimePartitionPruningPlan() available = false", windowIndex)
		}
		want := SQLTimePartitionPruningPlan{
			Key:        "events",
			Start:      window.start.UTC(),
			End:        window.end.UTC(),
			Partitions: partitionCount,
		}
		for index := 0; index < partitionCount; index++ {
			partitionStart := origin.Add(time.Duration(index*3) * time.Hour)
			partitionEnd := partitionStart.Add(time.Hour)
			if partitionStart.Before(window.end) && window.start.Before(partitionEnd) {
				want.Keys = append(want.Keys, fmt.Sprintf("events:%04d", index))
			}
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("window %d [%s,%s): plan = %#v, want %#v", windowIndex, window.start, window.end, got, want)
		}
	}
}

func TestSQLTimePartitionPruningBenchmarkFixturesMatchRegisteredWorkloads(t *testing.T) {
	cases := buildSQLTimePartitionPruningBenchmarkCases(t)
	want := []struct {
		name           string
		partitionCount int
		keyCount       int
		firstKey       string
		lastKey        string
	}{
		{name: "8-selective", partitionCount: 8, keyCount: 1, firstKey: "events:p00004", lastKey: "events:p00004"},
		{name: "16384-first", partitionCount: 16384, keyCount: 1, firstKey: "events:p00000", lastKey: "events:p00000"},
		{name: "16384-middle", partitionCount: 16384, keyCount: 1, firstKey: "events:p08192", lastKey: "events:p08192"},
		{name: "16384-last", partitionCount: 16384, keyCount: 1, firstKey: "events:p16383", lastKey: "events:p16383"},
		{name: "16384-empty", partitionCount: 16384, keyCount: 0},
		{name: "16384-full", partitionCount: 16384, keyCount: 16384, firstKey: "events:p00000", lastKey: "events:p16383"},
	}
	if len(cases) != len(want) {
		t.Fatalf("benchmark fixture count = %d, want %d", len(cases), len(want))
	}
	for index, benchmarkCase := range cases {
		expected := want[index]
		if benchmarkCase.name != expected.name || benchmarkCase.partitionCount != expected.partitionCount {
			t.Errorf("fixture %d = %q/%d, want %q/%d", index, benchmarkCase.name, benchmarkCase.partitionCount, expected.name, expected.partitionCount)
			continue
		}
		plan, available := benchmarkCase.trie.SQLTimePartitionPruningPlan("events", benchmarkCase.start, benchmarkCase.end)
		if !available || plan.Partitions != expected.partitionCount || len(plan.Keys) != expected.keyCount {
			t.Errorf("fixture %q: plan available=%t partitions=%d keys=%d", benchmarkCase.name, available, plan.Partitions, len(plan.Keys))
			continue
		}
		if expected.keyCount > 0 && (plan.Keys[0] != expected.firstKey || plan.Keys[len(plan.Keys)-1] != expected.lastKey) {
			t.Errorf("fixture %q key endpoints = %q..%q, want %q..%q", benchmarkCase.name, plan.Keys[0], plan.Keys[len(plan.Keys)-1], expected.firstKey, expected.lastKey)
		}
		if benchmarkCase.name == "16384-full" {
			for keyIndex, key := range plan.Keys {
				if wantKey := fmt.Sprintf("events:p%05d", keyIndex); key != wantKey {
					t.Fatalf("full-range key %d = %q, want %q", keyIndex, key, wantKey)
				}
			}
		}
	}
}
