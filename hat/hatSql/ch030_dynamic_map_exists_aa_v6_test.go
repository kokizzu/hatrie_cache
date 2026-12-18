package hatSql

import (
	"fmt"
	"os"
	"reflect"
	"sort"
	"testing"
	"time"
)

const (
	ch030DynamicMapExistsAAV6ResourceSampleCount = 8
	ch030DynamicMapExistsAAV6ResourceQueryCount  = 4
	ch030DynamicMapExistsAAV6Env                 = "HATRIE_CH030_DYNAMIC_MAP_EXISTS_AA_V6"
	ch030DynamicMapExistsAAV6BlockCount          = 8
	ch030DynamicMapExistsAAV6ArmDuration         = time.Second
	ch030DynamicMapExistsAAV6MaxSpread           = 0.05
)

var (
	ch030DynamicMapExistsAAV6RowCounts           = []int{10_000}
	ch030DynamicMapExistsAAV6PresencePercentages = []int{10, 75}
	ch030DynamicMapExistsAAV6PathCounts          = []int{2, 8, 32}
)

type ch030DynamicMapExistsAAV6ResourceSample struct {
	queries uint64
	bytes   uint64
	allocs  uint64
}

type ch030DynamicMapExistsAAV6ResourceSummary struct {
	queries      uint64
	samples      int
	medianBytes  uint64
	p80Bytes     uint64
	maxBytes     uint64
	medianAllocs uint64
	p80Allocs    uint64
	maxAllocs    uint64
}

type ch030DynamicMapExistsAAV6Cell struct {
	rows             int
	presence         int
	paths            int
	checksum         uint64
	controlResources ch030DynamicMapExistsAAV6ResourceSummary
	controlA         []float64
	controlB         []float64
	controlR         []float64
	candidateCurrent []float64
	candidate        []float64
	candidateR       []float64
}

func TestCH030DynamicMapExistsAAV6ResourceSummary(t *testing.T) {
	samples := []ch030DynamicMapExistsAAV6ResourceSample{
		{queries: 4, bytes: 100, allocs: 10},
		{queries: 4, bytes: 100, allocs: 10},
		{queries: 4, bytes: 100, allocs: 10},
		{queries: 4, bytes: 100, allocs: 10},
		{queries: 4, bytes: 100, allocs: 10},
		{queries: 4, bytes: 100, allocs: 10},
		{queries: 4, bytes: 100, allocs: 10},
		{queries: 4, bytes: 124, allocs: 11},
	}
	summary, err := ch030DynamicMapExistsAAV6SummarizeResources(samples)
	if err != nil {
		t.Fatalf("summarize resource samples: %v", err)
	}
	want := ch030DynamicMapExistsAAV6ResourceSummary{
		queries:      4,
		samples:      8,
		medianBytes:  100,
		p80Bytes:     100,
		maxBytes:     124,
		medianAllocs: 10,
		p80Allocs:    10,
		maxAllocs:    11,
	}
	if summary != want {
		t.Fatalf("resource summary = %+v, want %+v", summary, want)
	}
	if _, err := ch030DynamicMapExistsAAV6SummarizeResources(nil); err == nil {
		t.Fatal("empty resource samples were accepted")
	}
	if _, err := ch030DynamicMapExistsAAV6SummarizeResources(samples[:7]); err == nil {
		t.Fatal("resource sample count below the preregistered count was accepted")
	}
	wrongQueryCount := append([]ch030DynamicMapExistsAAV6ResourceSample(nil), samples...)
	wrongQueryCount[0].queries--
	if _, err := ch030DynamicMapExistsAAV6SummarizeResources(wrongQueryCount); err == nil {
		t.Fatal("resource sample with the wrong query count was accepted")
	}
	inconsistentQueryCount := append([]ch030DynamicMapExistsAAV6ResourceSample(nil), samples...)
	inconsistentQueryCount[len(inconsistentQueryCount)-1].queries--
	if _, err := ch030DynamicMapExistsAAV6SummarizeResources(inconsistentQueryCount); err == nil {
		t.Fatal("resource samples with inconsistent query counts were accepted")
	}
}

func TestCH030DynamicMapExistsAAV6ControlResourcesStable(t *testing.T) {
	base := make([]ch030DynamicMapExistsAAV6ResourceSample, ch030DynamicMapExistsAAV6ResourceSampleCount)
	withOneOutlier := make([]ch030DynamicMapExistsAAV6ResourceSample, ch030DynamicMapExistsAAV6ResourceSampleCount)
	for index := range base {
		base[index] = ch030DynamicMapExistsAAV6ResourceSample{queries: 4, bytes: 100, allocs: 10}
		withOneOutlier[index] = base[index]
	}
	withOneOutlier[len(withOneOutlier)-1] = ch030DynamicMapExistsAAV6ResourceSample{queries: 4, bytes: 124, allocs: 11}
	if !ch030DynamicMapExistsAAV6ControlResourcesStable(base, withOneOutlier) {
		t.Fatal("a single outlier changed the registered median/p80 control envelope")
	}

	shifted := make([]ch030DynamicMapExistsAAV6ResourceSample, ch030DynamicMapExistsAAV6ResourceSampleCount)
	for index := range shifted {
		shifted[index] = ch030DynamicMapExistsAAV6ResourceSample{queries: 4, bytes: 124, allocs: 11}
	}
	if ch030DynamicMapExistsAAV6ControlResourcesStable(base, shifted) {
		t.Fatal("a consistent resource increase passed the unchanged-source control")
	}
}

func TestCH030DynamicMapExistsAAV6CandidateResourcesNoWorse(t *testing.T) {
	control := ch030DynamicMapExistsAAV6ResourceSummary{
		queries: 4, samples: 8,
		medianBytes: 100, p80Bytes: 100, maxBytes: 124,
		medianAllocs: 10, p80Allocs: 10, maxAllocs: 11,
	}
	candidate := control
	candidate.maxBytes = 123
	candidate.maxAllocs = 10
	if !ch030DynamicMapExistsAAV6CandidateResourcesNoWorse(control, candidate) {
		t.Fatal("candidate below the control envelope was rejected")
	}

	worseP80 := candidate
	worseP80.p80Bytes++
	if ch030DynamicMapExistsAAV6CandidateResourcesNoWorse(control, worseP80) {
		t.Fatal("candidate p80 resource increase was accepted")
	}
	worseMaximum := candidate
	worseMaximum.maxAllocs = control.maxAllocs + 1
	if ch030DynamicMapExistsAAV6CandidateResourcesNoWorse(control, worseMaximum) {
		t.Fatal("candidate maximum resource increase was accepted")
	}
	differentWork := candidate
	differentWork.queries++
	if ch030DynamicMapExistsAAV6CandidateResourcesNoWorse(control, differentWork) {
		t.Fatal("different query work was accepted")
	}
}

func TestCH030DynamicMapExistsAAV6Schedule(t *testing.T) {
	if !reflect.DeepEqual(ch030DynamicMapExistsAAV6RowCounts, []int{10_000}) {
		t.Fatalf("row counts = %v, want [10000]", ch030DynamicMapExistsAAV6RowCounts)
	}
	if !reflect.DeepEqual(ch030DynamicMapExistsAAV6PresencePercentages, []int{10, 75}) {
		t.Fatalf("presence percentages = %v, want [10 75]", ch030DynamicMapExistsAAV6PresencePercentages)
	}
	if !reflect.DeepEqual(ch030DynamicMapExistsAAV6PathCounts, []int{2, 8, 32}) {
		t.Fatalf("path counts = %v, want [2 8 32]", ch030DynamicMapExistsAAV6PathCounts)
	}
	if ch030DynamicMapExistsAAV6ResourceSampleCount != 8 ||
		ch030DynamicMapExistsAAV6ResourceQueryCount != 4 ||
		ch030DynamicMapExistsAAV6BlockCount != 8 ||
		ch030DynamicMapExistsAAV6ArmDuration != time.Second ||
		ch030DynamicMapExistsAAV6MaxSpread != 0.05 {
		t.Fatalf("unexpected v6 resource/timing schedule: samples=%d queries=%d blocks=%d duration=%s spread=%f",
			ch030DynamicMapExistsAAV6ResourceSampleCount,
			ch030DynamicMapExistsAAV6ResourceQueryCount,
			ch030DynamicMapExistsAAV6BlockCount,
			ch030DynamicMapExistsAAV6ArmDuration,
			ch030DynamicMapExistsAAV6MaxSpread,
		)
	}
}

func TestCH030DynamicMapExistsAAV6CollectResources(t *testing.T) {
	var calls int64
	run := func() (SQLQueryResult, error) {
		calls++
		return SQLQueryResult{Rows: []SQLRow{{"id": calls}}}, nil
	}
	samples, last, err := ch030DynamicMapExistsAAV6CollectResources(run)
	if err != nil {
		t.Fatalf("collect fixed-work resource samples: %v", err)
	}
	if len(samples) != ch030DynamicMapExistsAAV6ResourceSampleCount {
		t.Fatalf("sample count = %d, want %d", len(samples), ch030DynamicMapExistsAAV6ResourceSampleCount)
	}
	if calls != ch030DynamicMapExistsAAV6ResourceSampleCount*ch030DynamicMapExistsAAV6ResourceQueryCount {
		t.Fatalf("query calls = %d, want %d", calls, ch030DynamicMapExistsAAV6ResourceSampleCount*ch030DynamicMapExistsAAV6ResourceQueryCount)
	}
	for index, sample := range samples {
		if sample.queries != ch030DynamicMapExistsAAV6ResourceQueryCount {
			t.Fatalf("sample %d query count = %d, want %d", index, sample.queries, ch030DynamicMapExistsAAV6ResourceQueryCount)
		}
	}
	wantLast := SQLQueryResult{Rows: []SQLRow{{"id": calls}}}
	if !reflect.DeepEqual(last, wantLast) {
		t.Fatalf("last result = %#v, want %#v", last, wantLast)
	}
}

func TestCH030DynamicMapExistsAAV6CollectResourcesRejectsInvalidRunner(t *testing.T) {
	if _, _, err := ch030DynamicMapExistsAAV6CollectResources(nil); err == nil {
		t.Fatal("nil query runner was accepted")
	}
	calls := 0
	_, _, err := ch030DynamicMapExistsAAV6CollectResources(func() (SQLQueryResult, error) {
		calls++
		if calls == 3 {
			return SQLQueryResult{}, fmt.Errorf("fixture query failure")
		}
		return SQLQueryResult{}, nil
	})
	if err == nil {
		t.Fatal("query failure was ignored")
	}
	if calls != 3 {
		t.Fatalf("query calls after failure = %d, want 3", calls)
	}
}

func TestCH030DynamicMapExistsAAV6RunResourceArm(t *testing.T) {
	want := SQLQueryResult{Columns: []string{"id"}, Rows: []SQLRow{{"id": int64(1)}}}
	calls := 0
	run := func() (SQLQueryResult, error) {
		calls++
		return want, nil
	}
	samples, summary, last, err := ch030DynamicMapExistsAAV6RunResourceArm(run, []int64{1})
	if err != nil {
		t.Fatalf("run warmed resource arm: %v", err)
	}
	wantCalls := 1 + ch030DynamicMapExistsAAV6ResourceSampleCount*ch030DynamicMapExistsAAV6ResourceQueryCount
	if calls != wantCalls {
		t.Fatalf("query calls = %d, want one warmup plus %d measured queries", calls, wantCalls-1)
	}
	if len(samples) != ch030DynamicMapExistsAAV6ResourceSampleCount ||
		summary.samples != ch030DynamicMapExistsAAV6ResourceSampleCount ||
		summary.queries != ch030DynamicMapExistsAAV6ResourceQueryCount {
		t.Fatalf("resource arm samples=%d summary=%+v", len(samples), summary)
	}
	if !reflect.DeepEqual(last, want) {
		t.Fatalf("last measured result = %#v, want %#v", last, want)
	}
}

func TestCH030DynamicMapExistsAAV6RunResourceArmRejectsBadWarmup(t *testing.T) {
	calls := 0
	_, _, _, err := ch030DynamicMapExistsAAV6RunResourceArm(func() (SQLQueryResult, error) {
		calls++
		return SQLQueryResult{Columns: []string{"id"}, Rows: []SQLRow{{"id": int64(2)}}}, nil
	}, []int64{1})
	if err == nil {
		t.Fatal("resource arm with an invalid warmup result was accepted")
	}
	if calls != 1 {
		t.Fatalf("query calls after invalid warmup = %d, want 1", calls)
	}
}

func TestCH030DynamicMapExistsAAV6ControlEnvelope(t *testing.T) {
	a := ch030DynamicMapExistsAAV6ResourceSummary{
		queries: 4, samples: 8, medianBytes: 100, p80Bytes: 100, maxBytes: 124,
		medianAllocs: 10, p80Allocs: 10, maxAllocs: 11,
	}
	b := a
	b.maxBytes = 130
	b.maxAllocs = 13
	envelope, err := ch030DynamicMapExistsAAV6ControlEnvelope(a, b)
	if err != nil {
		t.Fatalf("combine control envelope: %v", err)
	}
	if envelope.medianBytes != a.medianBytes || envelope.p80Bytes != a.p80Bytes ||
		envelope.maxBytes != b.maxBytes || envelope.medianAllocs != a.medianAllocs ||
		envelope.p80Allocs != a.p80Allocs || envelope.maxAllocs != b.maxAllocs {
		t.Fatalf("control envelope = %+v, want A/A quantiles and max(A,B)", envelope)
	}
	b.p80Allocs++
	if _, err := ch030DynamicMapExistsAAV6ControlEnvelope(a, b); err == nil {
		t.Fatal("control with a changed p80 was accepted")
	}
}

func TestCH030DynamicMapExistsAAV6OptInGate(t *testing.T) {
	t.Setenv(ch030DynamicMapExistsAAV6Env, "")
	if ch030DynamicMapExistsAAV6Enabled() {
		t.Fatal("v6 one-shot gate enabled without its opt-in")
	}
	t.Setenv(ch030DynamicMapExistsAAV6Env, "1")
	if !ch030DynamicMapExistsAAV6Enabled() {
		t.Fatal("v6 one-shot gate did not enable")
	}
}

func TestCH030DynamicMapExistsAAV6CompleteExecutorParity(t *testing.T) {
	for _, presence := range ch030DynamicMapExistsAAV6PresencePercentages {
		for _, pathCount := range ch030DynamicMapExistsAAV6PathCounts {
			t.Run(fmt.Sprintf("presence_%d_paths_%d", presence, pathCount), func(t *testing.T) {
				workload, err := newCH030DynamicMapExistsAAWorkload(10_000, presence, pathCount)
				if err != nil {
					t.Fatalf("build workload: %v", err)
				}
				current, handled, err := executeSQLColumnarMapScan(workload.query, workload.resolver, nil, nil, nil)
				if err != nil || !handled {
					t.Fatalf("current map scan handled=%v err=%v", handled, err)
				}
				candidate, err := ch030DynamicMapExistsAAV5CandidateRun(workload)
				if err != nil {
					t.Fatalf("candidate map scan: %v", err)
				}
				if !reflect.DeepEqual(candidate, current) {
					t.Fatalf("candidate result differs from current: candidate=%#v current=%#v", candidate, current)
				}
			})
		}
	}
}

func TestCH030DynamicMapExistsUnchangedSourceAAV6(t *testing.T) {
	if !ch030DynamicMapExistsAAV6Enabled() {
		t.Skip("run only through the preregistered FTS-011 v6 one-shot target")
	}
	if !ch030DynamicMapExistsAACheckLiveHost(t, "v6 before fixture setup") {
		t.Fatalf("host gate failed before v6 starts; close this one-shot schedule")
	}
	controls := make([]ch030DynamicMapExistsAAV6Cell, 0,
		len(ch030DynamicMapExistsAAV6RowCounts)*len(ch030DynamicMapExistsAAV6PresencePercentages)*len(ch030DynamicMapExistsAAV6PathCounts))
	for _, rowCount := range ch030DynamicMapExistsAAV6RowCounts {
		for _, presence := range ch030DynamicMapExistsAAV6PresencePercentages {
			for _, pathCount := range ch030DynamicMapExistsAAV6PathCounts {
				cell, err := ch030DynamicMapExistsAAV6RunControlCell(t, rowCount, presence, pathCount)
				if err != nil {
					t.Fatalf("control cell rows=%d presence=%d paths=%d: %v; close this one-shot schedule", rowCount, presence, pathCount, err)
				}
				controls = append(controls, cell)
			}
		}
	}
	for index := range controls {
		if err := ch030DynamicMapExistsAAV6RunCandidateCell(t, &controls[index]); err != nil {
			cell := controls[index]
			t.Fatalf("candidate cell rows=%d presence=%d paths=%d: %v; close this one-shot schedule", cell.rows, cell.presence, cell.paths, err)
		}
	}
}

func ch030DynamicMapExistsAAV6Enabled() bool {
	return os.Getenv(ch030DynamicMapExistsAAV6Env) == "1"
}

func ch030DynamicMapExistsAAV6CollectResources(
	run func() (SQLQueryResult, error),
) ([]ch030DynamicMapExistsAAV6ResourceSample, SQLQueryResult, error) {
	if run == nil {
		return nil, SQLQueryResult{}, fmt.Errorf("query runner is nil")
	}
	samples := make([]ch030DynamicMapExistsAAV6ResourceSample, 0, ch030DynamicMapExistsAAV6ResourceSampleCount)
	var last SQLQueryResult
	for sampleIndex := 0; sampleIndex < ch030DynamicMapExistsAAV6ResourceSampleCount; sampleIndex++ {
		sample, result, err := ch030DynamicMapExistsAAV5RunFixedResourceArm(run, ch030DynamicMapExistsAAV6ResourceQueryCount)
		if err != nil {
			return nil, SQLQueryResult{}, fmt.Errorf("resource sample %d: %w", sampleIndex+1, err)
		}
		samples = append(samples, ch030DynamicMapExistsAAV6ResourceSample{
			queries: sample.queries,
			bytes:   sample.bytes,
			allocs:  sample.allocs,
		})
		last = result
	}
	return samples, last, nil
}

func ch030DynamicMapExistsAAV6RunResourceArm(
	run func() (SQLQueryResult, error),
	expectedIDs []int64,
) ([]ch030DynamicMapExistsAAV6ResourceSample, ch030DynamicMapExistsAAV6ResourceSummary, SQLQueryResult, error) {
	if run == nil {
		return nil, ch030DynamicMapExistsAAV6ResourceSummary{}, SQLQueryResult{}, fmt.Errorf("query runner is nil")
	}
	warmup, err := run()
	if err != nil {
		return nil, ch030DynamicMapExistsAAV6ResourceSummary{}, SQLQueryResult{}, fmt.Errorf("resource warmup: %w", err)
	}
	if err := ch030DynamicMapExistsAACheckExpectedRows(warmup, expectedIDs); err != nil {
		return nil, ch030DynamicMapExistsAAV6ResourceSummary{}, SQLQueryResult{}, fmt.Errorf("resource warmup result: %w", err)
	}
	warmup = SQLQueryResult{}
	samples, last, err := ch030DynamicMapExistsAAV6CollectResources(run)
	if err != nil {
		return nil, ch030DynamicMapExistsAAV6ResourceSummary{}, SQLQueryResult{}, err
	}
	if err := ch030DynamicMapExistsAACheckExpectedRows(last, expectedIDs); err != nil {
		return nil, ch030DynamicMapExistsAAV6ResourceSummary{}, SQLQueryResult{}, fmt.Errorf("resource sample result: %w", err)
	}
	summary, err := ch030DynamicMapExistsAAV6SummarizeResources(samples)
	if err != nil {
		return nil, ch030DynamicMapExistsAAV6ResourceSummary{}, SQLQueryResult{}, fmt.Errorf("summarize resource samples: %w", err)
	}
	return samples, summary, last, nil
}

func ch030DynamicMapExistsAAV6ControlEnvelope(
	a, b ch030DynamicMapExistsAAV6ResourceSummary,
) (ch030DynamicMapExistsAAV6ResourceSummary, error) {
	if !ch030DynamicMapExistsAAV6ControlSummariesStable(a, b) {
		return ch030DynamicMapExistsAAV6ResourceSummary{}, fmt.Errorf("unchanged-source resource medians or p80 differ: A=%+v B=%+v", a, b)
	}
	envelope := a
	if b.maxBytes > envelope.maxBytes {
		envelope.maxBytes = b.maxBytes
	}
	if b.maxAllocs > envelope.maxAllocs {
		envelope.maxAllocs = b.maxAllocs
	}
	return envelope, nil
}

func ch030DynamicMapExistsAAV6ControlSummariesStable(
	a, b ch030DynamicMapExistsAAV6ResourceSummary,
) bool {
	return a.queries == ch030DynamicMapExistsAAV6ResourceQueryCount &&
		b.queries == a.queries &&
		a.samples == ch030DynamicMapExistsAAV6ResourceSampleCount &&
		b.samples == a.samples &&
		a.medianBytes == b.medianBytes &&
		a.p80Bytes == b.p80Bytes &&
		a.medianAllocs == b.medianAllocs &&
		a.p80Allocs == b.p80Allocs
}

func ch030DynamicMapExistsAAV6RunControlCell(
	t *testing.T,
	rowCount, presence, pathCount int,
) (ch030DynamicMapExistsAAV6Cell, error) {
	t.Helper()
	if !ch030DynamicMapExistsAACheckLiveHost(t, "v6 before control cell setup") {
		return ch030DynamicMapExistsAAV6Cell{}, fmt.Errorf("host gate failed before fixture setup")
	}
	workload, err := newCH030DynamicMapExistsAAWorkload(rowCount, presence, pathCount)
	if err != nil {
		return ch030DynamicMapExistsAAV6Cell{}, fmt.Errorf("build workload: %w", err)
	}
	current := func() (SQLQueryResult, error) {
		return ch030DynamicMapExistsAAV5RunCurrent(workload)
	}
	initial, err := current()
	if err != nil {
		return ch030DynamicMapExistsAAV6Cell{}, fmt.Errorf("initial current scan: %w", err)
	}
	if err := ch030DynamicMapExistsAACheckExpectedRows(initial, workload.expectedIDs); err != nil {
		return ch030DynamicMapExistsAAV6Cell{}, fmt.Errorf("initial current result: %w", err)
	}
	checksum, err := ch030DynamicMapExistsAAResultChecksum(initial)
	if err != nil {
		return ch030DynamicMapExistsAAV6Cell{}, fmt.Errorf("initial current checksum: %w", err)
	}
	initial = SQLQueryResult{}
	_, resourcesA, _, err := ch030DynamicMapExistsAAV6RunResourceArm(current, workload.expectedIDs)
	if err != nil {
		return ch030DynamicMapExistsAAV6Cell{}, fmt.Errorf("first warmed fixed-work resource arm: %w", err)
	}
	_, resourcesB, _, err := ch030DynamicMapExistsAAV6RunResourceArm(current, workload.expectedIDs)
	if err != nil {
		return ch030DynamicMapExistsAAV6Cell{}, fmt.Errorf("second warmed fixed-work resource arm: %w", err)
	}
	controlEnvelope, err := ch030DynamicMapExistsAAV6ControlEnvelope(resourcesA, resourcesB)
	if err != nil {
		return ch030DynamicMapExistsAAV6Cell{}, err
	}
	cell := ch030DynamicMapExistsAAV6Cell{
		rows: rowCount, presence: presence, paths: pathCount, checksum: checksum,
		controlResources: controlEnvelope,
	}
	cell.controlA, cell.controlB, cell.controlR, err = ch030DynamicMapExistsAAV6RunTimedBlocks(
		t, &cell, current, nil, workload.expectedIDs, checksum, "control",
	)
	if err != nil {
		return ch030DynamicMapExistsAAV6Cell{}, err
	}
	t.Logf("v6 control rows=%d presence=%d paths=%d checksum=%016x samples=%d queries_per_sample=%d A_bytes_median/p80/max=%d/%d/%d B_bytes_median/p80/max=%d/%d/%d A_allocs_median/p80/max=%d/%d/%d B_allocs_median/p80/max=%d/%d/%d timing_spreads=%.4f/%.4f/%.4f",
		rowCount, presence, pathCount, checksum,
		ch030DynamicMapExistsAAV6ResourceSampleCount, ch030DynamicMapExistsAAV6ResourceQueryCount,
		resourcesA.medianBytes, resourcesA.p80Bytes, resourcesA.maxBytes,
		resourcesB.medianBytes, resourcesB.p80Bytes, resourcesB.maxBytes,
		resourcesA.medianAllocs, resourcesA.p80Allocs, resourcesA.maxAllocs,
		resourcesB.medianAllocs, resourcesB.p80Allocs, resourcesB.maxAllocs,
		ch030DynamicMapExistsAASpread(cell.controlA),
		ch030DynamicMapExistsAASpread(cell.controlB),
		ch030DynamicMapExistsAASpread(cell.controlR))
	return cell, nil
}

func ch030DynamicMapExistsAAV6RunCandidateCell(
	t *testing.T,
	cell *ch030DynamicMapExistsAAV6Cell,
) error {
	t.Helper()
	if cell == nil {
		return fmt.Errorf("cell is nil")
	}
	if !ch030DynamicMapExistsAACheckLiveHost(t, "v6 before candidate cell setup") {
		return fmt.Errorf("host gate failed before candidate fixture setup")
	}
	workload, err := newCH030DynamicMapExistsAAWorkload(cell.rows, cell.presence, cell.paths)
	if err != nil {
		return fmt.Errorf("build workload: %w", err)
	}
	current := func() (SQLQueryResult, error) {
		return ch030DynamicMapExistsAAV5RunCurrent(workload)
	}
	candidate := func() (SQLQueryResult, error) {
		return ch030DynamicMapExistsAAV5CandidateRun(workload)
	}
	currentResult, err := current()
	if err != nil {
		return fmt.Errorf("current scan before candidate: %w", err)
	}
	if err := ch030DynamicMapExistsAACheckExpectedRows(currentResult, workload.expectedIDs); err != nil {
		return fmt.Errorf("current result before candidate: %w", err)
	}
	candidateResult, err := candidate()
	if err != nil {
		return fmt.Errorf("candidate scan before sampling: %w", err)
	}
	if !reflect.DeepEqual(candidateResult, currentResult) {
		return fmt.Errorf("candidate result differs from current SQL result before sampling")
	}
	currentResult = SQLQueryResult{}
	candidateResult = SQLQueryResult{}
	_, candidateResources, _, err := ch030DynamicMapExistsAAV6RunResourceArm(candidate, workload.expectedIDs)
	if err != nil {
		return fmt.Errorf("candidate warmed fixed-work resource arm: %w", err)
	}
	if !ch030DynamicMapExistsAAV6CandidateResourcesNoWorse(cell.controlResources, candidateResources) {
		return fmt.Errorf("candidate resource summary exceeds unchanged-source envelope: control=%+v candidate=%+v", cell.controlResources, candidateResources)
	}
	cell.candidateCurrent, cell.candidate, cell.candidateR, err = ch030DynamicMapExistsAAV6RunTimedBlocks(
		t, cell, current, candidate, workload.expectedIDs, cell.checksum, "candidate",
	)
	if err != nil {
		return err
	}
	medianRatio := ch030DynamicMapExistsAAV5Median(cell.candidateR)
	limit := 1.03
	if cell.paths >= 8 {
		limit = 0.95
	}
	if medianRatio > limit {
		return fmt.Errorf("median candidate/current latency ratio %.5f exceeds %.2f gate", medianRatio, limit)
	}
	t.Logf("v6 candidate rows=%d presence=%d paths=%d samples=%d control_bytes_median/p80/max=%d/%d/%d candidate_bytes_median/p80/max=%d/%d/%d control_allocs_median/p80/max=%d/%d/%d candidate_allocs_median/p80/max=%d/%d/%d current_ns=%v candidate_ns=%v candidate_over_current=%v median_ratio=%.5f limit=%.2f",
		cell.rows, cell.presence, cell.paths, candidateResources.samples,
		cell.controlResources.medianBytes, cell.controlResources.p80Bytes, cell.controlResources.maxBytes,
		candidateResources.medianBytes, candidateResources.p80Bytes, candidateResources.maxBytes,
		cell.controlResources.medianAllocs, cell.controlResources.p80Allocs, cell.controlResources.maxAllocs,
		candidateResources.medianAllocs, candidateResources.p80Allocs, candidateResources.maxAllocs,
		cell.candidateCurrent, cell.candidate, cell.candidateR, medianRatio, limit)
	return nil
}

func ch030DynamicMapExistsAAV6RunTimedBlocks(
	t *testing.T,
	cell *ch030DynamicMapExistsAAV6Cell,
	current, candidate func() (SQLQueryResult, error),
	expectedIDs []int64,
	checksum uint64,
	phase string,
) (aMeans, bMeans, ratios []float64, err error) {
	t.Helper()
	if current == nil {
		return nil, nil, nil, fmt.Errorf("current query runner is nil")
	}
	if cell == nil {
		return nil, nil, nil, fmt.Errorf("timing cell is nil")
	}
	aMeans = make([]float64, 0, ch030DynamicMapExistsAAV6BlockCount)
	bMeans = make([]float64, 0, ch030DynamicMapExistsAAV6BlockCount)
	ratios = make([]float64, 0, ch030DynamicMapExistsAAV6BlockCount)
	for block := 0; block < ch030DynamicMapExistsAAV6BlockCount; block++ {
		if !ch030DynamicMapExistsAACheckLiveHost(t, fmt.Sprintf("v6 %s before block %d", phase, block+1)) {
			return nil, nil, nil, fmt.Errorf("host gate failed before %s block %d", phase, block+1)
		}
		var arms [4]ch030DynamicMapExistsAAV5TimedSample
		for arm, condition := range ch030DynamicMapExistsAAV3BlockOrder(block) {
			run := current
			if candidate != nil && condition == 'B' {
				run = candidate
			}
			sample, runErr := ch030DynamicMapExistsAAV5RunTimedArm(run, ch030DynamicMapExistsAAV6ArmDuration, expectedIDs)
			if runErr != nil {
				return nil, nil, nil, fmt.Errorf("%s block %d arm %d %c: %w", phase, block+1, arm+1, condition, runErr)
			}
			if sample.checksum != checksum {
				return nil, nil, nil, fmt.Errorf("%s block %d arm %d %c checksum=%016x, want %016x", phase, block+1, arm+1, condition, sample.checksum, checksum)
			}
			arms[arm] = sample
		}
		aMean, bMean, ratio, meansErr := ch030DynamicMapExistsAAV5BlockMeans(block, arms)
		if meansErr != nil {
			return nil, nil, nil, fmt.Errorf("%s block %d means: %w", phase, block+1, meansErr)
		}
		aMeans = append(aMeans, aMean)
		bMeans = append(bMeans, bMean)
		ratios = append(ratios, ratio)
	}
	aSpread := ch030DynamicMapExistsAASpread(aMeans)
	bSpread := ch030DynamicMapExistsAASpread(bMeans)
	ratioSpread := ch030DynamicMapExistsAASpread(ratios)
	if aSpread > ch030DynamicMapExistsAAV6MaxSpread || bSpread > ch030DynamicMapExistsAAV6MaxSpread || ratioSpread > ch030DynamicMapExistsAAV6MaxSpread {
		return nil, nil, nil, fmt.Errorf("%s timing spread exceeds 5%%: A=%.4f B=%.4f paired=%.4f", phase, aSpread, bSpread, ratioSpread)
	}
	return aMeans, bMeans, ratios, nil
}

func ch030DynamicMapExistsAAV6SummarizeResources(
	samples []ch030DynamicMapExistsAAV6ResourceSample,
) (ch030DynamicMapExistsAAV6ResourceSummary, error) {
	if len(samples) != ch030DynamicMapExistsAAV6ResourceSampleCount {
		return ch030DynamicMapExistsAAV6ResourceSummary{}, fmt.Errorf(
			"got %d resource samples, want %d",
			len(samples), ch030DynamicMapExistsAAV6ResourceSampleCount,
		)
	}

	queries := samples[0].queries
	if queries != ch030DynamicMapExistsAAV6ResourceQueryCount {
		return ch030DynamicMapExistsAAV6ResourceSummary{}, fmt.Errorf(
			"got %d queries per sample, want %d",
			queries, ch030DynamicMapExistsAAV6ResourceQueryCount,
		)
	}
	bytes := make([]uint64, len(samples))
	allocs := make([]uint64, len(samples))
	for index, sample := range samples {
		if sample.queries != queries {
			return ch030DynamicMapExistsAAV6ResourceSummary{}, fmt.Errorf(
				"sample %d has %d queries, want %d",
				index, sample.queries, queries,
			)
		}
		bytes[index] = sample.bytes
		allocs[index] = sample.allocs
	}
	sort.Slice(bytes, func(i, j int) bool { return bytes[i] < bytes[j] })
	sort.Slice(allocs, func(i, j int) bool { return allocs[i] < allocs[j] })
	upperMedian := len(samples) / 2
	p80 := (80*len(samples)+99)/100 - 1
	return ch030DynamicMapExistsAAV6ResourceSummary{
		queries:      queries,
		samples:      len(samples),
		medianBytes:  bytes[upperMedian],
		p80Bytes:     bytes[p80],
		maxBytes:     bytes[len(bytes)-1],
		medianAllocs: allocs[upperMedian],
		p80Allocs:    allocs[p80],
		maxAllocs:    allocs[len(allocs)-1],
	}, nil
}

func ch030DynamicMapExistsAAV6ControlResourcesStable(
	a, b []ch030DynamicMapExistsAAV6ResourceSample,
) bool {
	summaryA, err := ch030DynamicMapExistsAAV6SummarizeResources(a)
	if err != nil {
		return false
	}
	summaryB, err := ch030DynamicMapExistsAAV6SummarizeResources(b)
	if err != nil {
		return false
	}
	return summaryA.queries == summaryB.queries &&
		summaryA.medianBytes == summaryB.medianBytes &&
		summaryA.p80Bytes == summaryB.p80Bytes &&
		summaryA.medianAllocs == summaryB.medianAllocs &&
		summaryA.p80Allocs == summaryB.p80Allocs
}

func ch030DynamicMapExistsAAV6CandidateResourcesNoWorse(
	control, candidate ch030DynamicMapExistsAAV6ResourceSummary,
) bool {
	if control.queries != ch030DynamicMapExistsAAV6ResourceQueryCount ||
		candidate.queries != control.queries ||
		control.samples != ch030DynamicMapExistsAAV6ResourceSampleCount ||
		candidate.samples != control.samples {
		return false
	}
	return candidate.medianBytes <= control.medianBytes &&
		candidate.p80Bytes <= control.p80Bytes &&
		candidate.maxBytes <= control.maxBytes &&
		candidate.medianAllocs <= control.medianAllocs &&
		candidate.p80Allocs <= control.p80Allocs &&
		candidate.maxAllocs <= control.maxAllocs
}
