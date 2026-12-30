package hatCache

import (
	"encoding/json"
	"os"
	"runtime"
	"testing"
)

func TestQuantileCacheMemory(t *testing.T) {
	mode := os.Getenv("HATRIE_QUANTILE_PHASE")
	if mode == "" {
		t.Skip("use make test-quantile-cache-memory")
	}
	command := os.Getenv("HATRIE_QUANTILE_COMMAND")
	shape := os.Getenv("HATRIE_QUANTILE_SHAPE")
	if (mode != "cold" && mode != "warm") || (command != "GET" && command != "INFOQ") ||
		(shape != "wide" && shape != "compressed") || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("invalid quantile memory configuration")
	}
	epsilon, samples, encoded := DefaultQuantileSketchEpsilon, uint64(129), int64(4390)
	if shape == "wide" {
		epsilon, samples, encoded = minQuantileSketchEpsilon, 4096, 134101
	}
	ht := newTestTrie(t)
	req := CacheCommandRequest{Command: command, Key: "latency"}
	if err := ht.UpsertQuantileSketch(req.Key, epsilon); err != nil {
		t.Fatal(err)
	}
	var values [4096]float64
	for i := range values {
		values[i] = float64(i * 997 % len(values))
	}
	if _, err := ht.AddQuantileSketchChecked(req.Key, values[0], values[1:]...); err != nil {
		t.Fatal(err)
	}
	var reply CacheCommandResponse
	run := func() {
		next := ht.ExecuteCommand(req)
		if !next.OK || next.Message != "ok" || next.Value == "" || next.Code != "" || next.Responses != nil ||
			(reply.OK && reply.Value != next.Value) {
			t.Fatalf("unexpected %s response %+v", command, next)
		}
		reply = next
	}
	n := 1
	if mode == "warm" {
		run()
		n = 64
	}
	var before, after, retained runtime.MemStats
	runtime.ReadMemStats(&before)
	for range n {
		run()
	}
	runtime.ReadMemStats(&after)
	runtime.GC()
	runtime.ReadMemStats(&retained)
	runtime.KeepAlive(ht)
	var info QuantileSketchInfo
	if err := json.Unmarshal([]byte(reply.Value), &info); err != nil || info.Count != 4096 ||
		info.SummarySize != samples || info.EncodedBytes != encoded || info.Epsilon != epsilon {
		t.Fatalf("unexpected %s metadata %+v (%v)", command, info, err)
	}
	t.Logf("quantile-memory %d %d %d %d %s", after.TotalAlloc-before.TotalAlloc,
		after.HeapAlloc, retained.HeapAlloc, after.NumGC-before.NumGC, reply.Value)
	if os.Getenv("HATRIE_QUANTILE_CLASSES") == "1" {
		// Format only after both observations to avoid measuring the report.
		sample := func(stats *runtime.MemStats) map[string]any {
			classes := make([][3]uint64, len(stats.BySize))
			for i, c := range stats.BySize {
				classes[i] = [3]uint64{uint64(c.Size), c.Mallocs, c.Frees}
			}
			return map[string]any{
				"heap": stats.HeapAlloc, "objects": stats.HeapObjects, "mallocs": stats.Mallocs,
				"frees": stats.Frees, "total": stats.TotalAlloc, "classes": classes,
			}
		}
		data, err := json.Marshal([]map[string]any{sample(&before), sample(&retained)})
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("quantile-classes %s", data)
	}
}
