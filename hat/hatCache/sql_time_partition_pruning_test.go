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
