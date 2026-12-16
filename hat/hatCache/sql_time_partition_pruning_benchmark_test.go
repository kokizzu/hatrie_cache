package hatCache

import (
	"fmt"
	"math"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

const sqlTimePartitionPruningBenchmarkRoundCount = 6

type sqlTimePartitionPruningBenchmarkCase struct {
	name           string
	partitionCount int
	start          time.Time
	end            time.Time
	wantKeyCount   int
	trie           *HatTrie
}

var sqlTimePartitionPruningBenchmarkPlanSink SQLTimePartitionPruningPlan

func buildSQLTimePartitionPruningBenchmarkCases(tb testing.TB) []sqlTimePartitionPruningBenchmarkCase {
	tb.Helper()
	origin := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	partitionCounts := []int{8, 16384}
	tries := make(map[int]*HatTrie, len(partitionCounts))
	for _, partitionCount := range partitionCounts {
		trie := CreateHatTrie()
		tb.Cleanup(trie.Destroy)
		partitions := make([]SQLTimePartition, partitionCount)
		for index := range partitions {
			start := origin.Add(time.Duration(index*2) * time.Hour)
			partitions[index] = SQLTimePartition{
				Key:   fmt.Sprintf("events:p%05d", index),
				Start: start,
				End:   start.Add(time.Hour),
			}
		}
		if err := trie.ConfigureSQLTimePartitions("events", partitions); err != nil {
			tb.Fatalf("ConfigureSQLTimePartitions(%d ranges) error = %v", partitionCount, err)
		}
		tries[partitionCount] = trie
	}

	queryForIndex := func(index int) (time.Time, time.Time) {
		start := origin.Add(time.Duration(index*2) * time.Hour)
		return start, start.Add(time.Hour)
	}
	firstStart, firstEnd := queryForIndex(0)
	middleStart, middleEnd := queryForIndex(8192)
	lastStart, lastEnd := queryForIndex(16383)
	emptyEnd := lastEnd.Add(time.Hour)
	smallStart, smallEnd := queryForIndex(4)
	return []sqlTimePartitionPruningBenchmarkCase{
		{name: "8-selective", partitionCount: 8, start: smallStart, end: smallEnd, wantKeyCount: 1, trie: tries[8]},
		{name: "16384-first", partitionCount: 16384, start: firstStart, end: firstEnd, wantKeyCount: 1, trie: tries[16384]},
		{name: "16384-middle", partitionCount: 16384, start: middleStart, end: middleEnd, wantKeyCount: 1, trie: tries[16384]},
		{name: "16384-last", partitionCount: 16384, start: lastStart, end: lastEnd, wantKeyCount: 1, trie: tries[16384]},
		{name: "16384-empty", partitionCount: 16384, start: lastEnd, end: emptyEnd, wantKeyCount: 0, trie: tries[16384]},
		{name: "16384-full", partitionCount: 16384, start: origin, end: lastEnd, wantKeyCount: 16384, trie: tries[16384]},
	}
}

func sqlTimePartitionPruningBenchmarkHostGateFailure(loadavg string, logicalCPUs, gomaxprocs int) string {
	fields := strings.Fields(loadavg)
	if len(fields) < 4 {
		return "malformed /proc/loadavg"
	}
	for index, name := range []string{"load1", "load5", "load15"} {
		load, err := strconv.ParseFloat(fields[index], 64)
		if err != nil || math.IsNaN(load) || math.IsInf(load, 0) || load < 0 {
			return "invalid " + name
		}
		if load > 8 {
			return name + " exceeds 8"
		}
	}
	runnableFields := strings.Split(fields[3], "/")
	if len(runnableFields) != 2 {
		return "malformed runnable count"
	}
	runnable, err := strconv.Atoi(runnableFields[0])
	if err != nil || runnable < 0 {
		return "invalid runnable count"
	}
	total, err := strconv.Atoi(runnableFields[1])
	if err != nil || total < runnable {
		return "invalid runnable total"
	}
	if runnable > 8 {
		return "runnable exceeds 8"
	}
	if logicalCPUs != 32 {
		return "logical CPU count is not 32"
	}
	if gomaxprocs != 1 {
		return "GOMAXPROCS is not 1"
	}
	return ""
}

func currentSQLTimePartitionPruningBenchmarkHostGateFailure() string {
	loadavg, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return "cannot read /proc/loadavg: " + err.Error()
	}
	return sqlTimePartitionPruningBenchmarkHostGateFailure(string(loadavg), runtime.NumCPU(), runtime.GOMAXPROCS(0))
}

func sqlTimePartitionPruningBenchmarkArmOrder(round int) [2]string {
	if round%2 == 0 {
		return [2]string{"A", "B"}
	}
	return [2]string{"B", "A"}
}

func BenchmarkSQLTimePartitionPruningPlanCurrentAA(b *testing.B) {
	if runtime.GOMAXPROCS(0) != 1 {
		b.Fatalf("GOMAXPROCS = %d, want 1", runtime.GOMAXPROCS(0))
	}
	b.StopTimer()
	cases := buildSQLTimePartitionPruningBenchmarkCases(b)
	for _, benchmarkCase := range cases {
		plan, available := benchmarkCase.trie.SQLTimePartitionPruningPlan("events", benchmarkCase.start, benchmarkCase.end)
		if !available || len(plan.Keys) != benchmarkCase.wantKeyCount {
			b.Fatalf("fixture %q: plan available=%t keys=%d, want %d", benchmarkCase.name, available, len(plan.Keys), benchmarkCase.wantKeyCount)
		}
		for round := 0; round < sqlTimePartitionPruningBenchmarkRoundCount; round++ {
			if failure := currentSQLTimePartitionPruningBenchmarkHostGateFailure(); failure != "" {
				b.Skipf("host gate failed before %s round %02d: %s", benchmarkCase.name, round, failure)
			}
			for _, arm := range sqlTimePartitionPruningBenchmarkArmOrder(round) {
				arm := arm
				benchmarkName := fmt.Sprintf("%s/r%02d/%s", benchmarkCase.name, round, arm)
				b.Run(benchmarkName, func(sub *testing.B) {
					sub.ReportAllocs()
					for operation := 0; operation < sub.N; operation++ {
						got, available := benchmarkCase.trie.SQLTimePartitionPruningPlan("events", benchmarkCase.start, benchmarkCase.end)
						if !available {
							sub.Fatal("SQLTimePartitionPruningPlan() available = false")
						}
						sqlTimePartitionPruningBenchmarkPlanSink = got
					}
				})
			}
		}
	}
}
