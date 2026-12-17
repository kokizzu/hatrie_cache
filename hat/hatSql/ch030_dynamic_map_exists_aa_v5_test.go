package hatSql

import (
	"fmt"
	"math"
	"os"
	"reflect"
	"runtime"
	"runtime/debug"
	"sort"
	"testing"
	"time"
)

const (
	ch030DynamicMapExistsAAV5Env           = "HATRIE_CH030_DYNAMIC_MAP_EXISTS_AA_V5"
	ch030DynamicMapExistsAAV5BlockCount    = 8
	ch030DynamicMapExistsAAV5ResourceCount = 4
	ch030DynamicMapExistsAAV5ArmDuration   = time.Second
	ch030DynamicMapExistsAAV5MaxSpread     = 0.05
)

var (
	ch030DynamicMapExistsAAV5RowCounts           = []int{10_000}
	ch030DynamicMapExistsAAV5PresencePercentages = []int{10, 75}
	ch030DynamicMapExistsAAV5PathCounts          = []int{2, 8, 32}
)

type ch030DynamicMapExistsAAV5ResourceSample struct {
	queries uint64
	bytes   uint64
	allocs  uint64
}

type ch030DynamicMapExistsAAV5TimedSample struct {
	nsPerScan float64
	scans     uint64
	checksum  uint64
}

type ch030DynamicMapExistsAAV5Cell struct {
	rows             int
	presence         int
	paths            int
	checksum         uint64
	resource         ch030DynamicMapExistsAAV5ResourceSample
	controlA         []float64
	controlB         []float64
	controlR         []float64
	candidateCurrent []float64
	candidate        []float64
	candidateR       []float64
}

func TestCH030DynamicMapExistsAAV5FixedResourceArm(t *testing.T) {
	var calls uint64
	run := func() (SQLQueryResult, error) {
		calls++
		return SQLQueryResult{
			Columns: []string{"id"},
			Rows:    []SQLRow{{"id": int64(calls)}},
		}, nil
	}

	sample, last, err := ch030DynamicMapExistsAAV5RunFixedResourceArm(run, 4)
	if err != nil {
		t.Fatalf("fixed resource arm: %v", err)
	}
	if sample.queries != 4 || calls != 4 {
		t.Fatalf("queries = %d, calls = %d, want both 4", sample.queries, calls)
	}
	wantLast := SQLQueryResult{Columns: []string{"id"}, Rows: []SQLRow{{"id": int64(4)}}}
	if !reflect.DeepEqual(last, wantLast) {
		t.Fatalf("last result = %#v, want %#v", last, wantLast)
	}
}

func TestCH030DynamicMapExistsAAV5FixedResourceArmRejectsInvalidCounts(t *testing.T) {
	for _, queries := range []int{0, -1} {
		t.Run(fmt.Sprintf("queries_%d", queries), func(t *testing.T) {
			calls := 0
			_, _, err := ch030DynamicMapExistsAAV5RunFixedResourceArm(func() (SQLQueryResult, error) {
				calls++
				return SQLQueryResult{}, nil
			}, queries)
			if err == nil {
				t.Fatalf("query count %d was accepted", queries)
			}
			if calls != 0 {
				t.Fatalf("run called %d times for invalid query count", calls)
			}
		})
	}
}

func TestCH030DynamicMapExistsAAV5ResourcesEqual(t *testing.T) {
	tests := []struct {
		name string
		a    ch030DynamicMapExistsAAV5ResourceSample
		b    ch030DynamicMapExistsAAV5ResourceSample
		want bool
	}{
		{
			name: "raw totals and fixed work match",
			a:    ch030DynamicMapExistsAAV5ResourceSample{queries: 4, bytes: 1_000_001, allocs: 120_001},
			b:    ch030DynamicMapExistsAAV5ResourceSample{queries: 4, bytes: 1_000_001, allocs: 120_001},
			want: true,
		},
		{
			name: "one raw byte differs",
			a:    ch030DynamicMapExistsAAV5ResourceSample{queries: 4, bytes: 1_000_001, allocs: 120_001},
			b:    ch030DynamicMapExistsAAV5ResourceSample{queries: 4, bytes: 1_000_002, allocs: 120_001},
			want: false,
		},
		{
			name: "one allocation differs",
			a:    ch030DynamicMapExistsAAV5ResourceSample{queries: 4, bytes: 1_000_001, allocs: 120_001},
			b:    ch030DynamicMapExistsAAV5ResourceSample{queries: 4, bytes: 1_000_001, allocs: 120_002},
			want: false,
		},
		{
			name: "query counts differ",
			a:    ch030DynamicMapExistsAAV5ResourceSample{queries: 4, bytes: 1_000_001, allocs: 120_001},
			b:    ch030DynamicMapExistsAAV5ResourceSample{queries: 3, bytes: 1_000_001, allocs: 120_001},
			want: false,
		},
		{
			name: "empty arm",
			a:    ch030DynamicMapExistsAAV5ResourceSample{},
			b:    ch030DynamicMapExistsAAV5ResourceSample{queries: 4, bytes: 1, allocs: 1},
			want: false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := ch030DynamicMapExistsAAV5ResourcesEqual(test.a, test.b); got != test.want {
				t.Fatalf("resources equal = %v, want %v", got, test.want)
			}
		})
	}
}

func TestCH030DynamicMapExistsAAV5CompleteExecutorParity(t *testing.T) {
	for _, presence := range []int{10, 75} {
		for _, pathCount := range []int{2, 8, 32} {
			t.Run(fmt.Sprintf("presence_%d_paths_%d", presence, pathCount), func(t *testing.T) {
				workload, err := newCH030DynamicMapExistsAAWorkload(10_000, presence, pathCount)
				if err != nil {
					t.Fatalf("build workload: %v", err)
				}
				current, handled, err := executeSQLColumnarMapScan(workload.query, workload.resolver, nil, nil, nil)
				if err != nil {
					t.Fatalf("current scan: %v", err)
				}
				if !handled {
					t.Fatal("current columnar map scan declined the workload")
				}
				if err := ch030DynamicMapExistsAACheckExpectedRows(current, workload.expectedIDs); err != nil {
					t.Fatalf("current result: %v", err)
				}

				candidate, err := ch030DynamicMapExistsAAV5CandidateRun(workload)
				if err != nil {
					t.Fatalf("candidate scan: %v", err)
				}
				if !reflect.DeepEqual(candidate, current) {
					t.Fatalf("candidate result differs from current scan: candidate=%#v current=%#v", candidate, current)
				}
			})
		}
	}
}

func ch030DynamicMapExistsAAV5RunFixedResourceArm(
	run func() (SQLQueryResult, error),
	queryCount int,
) (ch030DynamicMapExistsAAV5ResourceSample, SQLQueryResult, error) {
	if run == nil {
		return ch030DynamicMapExistsAAV5ResourceSample{}, SQLQueryResult{}, fmt.Errorf("query runner is nil")
	}
	if queryCount <= 0 {
		return ch030DynamicMapExistsAAV5ResourceSample{}, SQLQueryResult{}, fmt.Errorf("query count must be positive")
	}

	runtime.GC()
	previousGCPercent := debug.SetGCPercent(-1)
	defer func() {
		debug.SetGCPercent(previousGCPercent)
		runtime.GC()
	}()

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	var last SQLQueryResult
	for query := 0; query < queryCount; query++ {
		result, err := run()
		if err != nil {
			return ch030DynamicMapExistsAAV5ResourceSample{}, SQLQueryResult{}, err
		}
		last = result
	}
	runtime.ReadMemStats(&after)
	if after.TotalAlloc < before.TotalAlloc || after.Mallocs < before.Mallocs {
		return ch030DynamicMapExistsAAV5ResourceSample{}, SQLQueryResult{}, fmt.Errorf("runtime allocation counters moved backwards")
	}

	return ch030DynamicMapExistsAAV5ResourceSample{
		queries: uint64(queryCount),
		bytes:   after.TotalAlloc - before.TotalAlloc,
		allocs:  after.Mallocs - before.Mallocs,
	}, last, nil
}

func ch030DynamicMapExistsAAV5ResourcesEqual(
	a, b ch030DynamicMapExistsAAV5ResourceSample,
) bool {
	return a.queries > 0 && a.queries == b.queries && a.bytes == b.bytes && a.allocs == b.allocs
}

func ch030DynamicMapExistsAAV5CandidateRun(
	workload ch030DynamicMapExistsAAWorkload,
) (SQLQueryResult, error) {
	if workload.query == nil {
		return SQLQueryResult{}, fmt.Errorf("query is nil")
	}
	field, keys, ok := ch030DynamicMapExistsCandidatePaths(workload.query.where, workload.query.from.alias)
	if !ok {
		return SQLQueryResult{}, fmt.Errorf("query is outside the row-local JSON_EXISTS disjunction shape")
	}
	batch := workload.resolver.batch
	if batch.Rows < 0 {
		return SQLQueryResult{}, fmt.Errorf("columnar map source returned a negative row count")
	}
	column, ok := batch.MapColumns[field]
	if !ok {
		return SQLQueryResult{}, fmt.Errorf("columnar map field %q is absent", field)
	}
	if err := column.Validate(batch.Rows); err != nil {
		return SQLQueryResult{}, fmt.Errorf("validate columnar map field %q: %w", field, err)
	}

	result := SQLQueryResult{Columns: sqlColumns(workload.query.selects), Rows: []SQLRow{}}
	matched := 0
	for rowIndex := 0; rowIndex < batch.Rows; rowIndex++ {
		if !ch030DynamicMapExistsCandidateMatch(column, rowIndex, keys) {
			continue
		}
		position := matched
		matched++
		if position < workload.query.offset {
			continue
		}
		if workload.query.limit >= 0 && len(result.Rows) >= workload.query.limit {
			break
		}
		row := newSQLColumnarSourceExecRow(workload.query.from.alias, &batch, rowIndex)
		output := make(SQLRow, len(workload.query.selects))
		for index, item := range workload.query.selects {
			value, err := evalSQLStreamExpr(item.expr, row, nil)
			if err != nil {
				return SQLQueryResult{}, fmt.Errorf("evaluate select item %d: %w", index, err)
			}
			output[result.Columns[index]] = value
		}
		result.Rows = append(result.Rows, output)
	}
	return result, nil
}

func TestCH030DynamicMapExistsAAV5Schedule(t *testing.T) {
	if !reflect.DeepEqual(ch030DynamicMapExistsAAV5RowCounts, []int{10_000}) {
		t.Fatalf("v5 row counts = %v, want [10000]", ch030DynamicMapExistsAAV5RowCounts)
	}
	if !reflect.DeepEqual(ch030DynamicMapExistsAAV5PresencePercentages, []int{10, 75}) {
		t.Fatalf("v5 presence percentages = %v, want [10 75]", ch030DynamicMapExistsAAV5PresencePercentages)
	}
	if !reflect.DeepEqual(ch030DynamicMapExistsAAV5PathCounts, []int{2, 8, 32}) {
		t.Fatalf("v5 path counts = %v, want [2 8 32]", ch030DynamicMapExistsAAV5PathCounts)
	}
	if ch030DynamicMapExistsAAV5BlockCount != 8 || ch030DynamicMapExistsAAV5ResourceCount != 4 {
		t.Fatalf("v5 blocks/resources = %d/%d, want 8/4", ch030DynamicMapExistsAAV5BlockCount, ch030DynamicMapExistsAAV5ResourceCount)
	}
	if ch030DynamicMapExistsAAV5ArmDuration != time.Second {
		t.Fatalf("v5 arm duration = %s, want 1s", ch030DynamicMapExistsAAV5ArmDuration)
	}
	if ch030DynamicMapExistsAAV5MaxSpread != 0.05 {
		t.Fatalf("v5 maximum spread = %.4f, want 0.05", ch030DynamicMapExistsAAV5MaxSpread)
	}
	for block := 0; block < ch030DynamicMapExistsAAV5BlockCount; block++ {
		want := [4]byte{'A', 'B', 'B', 'A'}
		if block%2 == 1 {
			want = [4]byte{'B', 'A', 'A', 'B'}
		}
		if got := ch030DynamicMapExistsAAV3BlockOrder(block); got != want {
			t.Errorf("v5 block %d order = %q, want %q", block, got, want)
		}
	}
}

func TestCH030DynamicMapExistsAAV5OptInGate(t *testing.T) {
	t.Setenv(ch030DynamicMapExistsAAV5Env, "")
	if ch030DynamicMapExistsAAV5Enabled() {
		t.Fatal("v5 schedule enabled without the one-shot opt-in")
	}
	t.Setenv(ch030DynamicMapExistsAAV5Env, "1")
	if !ch030DynamicMapExistsAAV5Enabled() {
		t.Fatal("v5 schedule ignored its one-shot opt-in")
	}
}

func TestCH030DynamicMapExistsAAV5BlockMeans(t *testing.T) {
	for block, order := range [][4]byte{
		{'A', 'B', 'B', 'A'},
		{'B', 'A', 'A', 'B'},
	} {
		arms := [4]ch030DynamicMapExistsAAV5TimedSample{
			{nsPerScan: 100, scans: 1, checksum: 42},
			{nsPerScan: 200, scans: 1, checksum: 42},
			{nsPerScan: 220, scans: 1, checksum: 42},
			{nsPerScan: 120, scans: 1, checksum: 42},
		}
		wantA, wantB, wantRatio := 110.0, 210.0, 210.0/110.0
		if block == 1 {
			arms = [4]ch030DynamicMapExistsAAV5TimedSample{
				{nsPerScan: 200, scans: 1, checksum: 42},
				{nsPerScan: 100, scans: 1, checksum: 42},
				{nsPerScan: 220, scans: 1, checksum: 42},
				{nsPerScan: 120, scans: 1, checksum: 42},
			}
			wantA, wantB, wantRatio = 160, 160, 1
		}
		if order != ch030DynamicMapExistsAAV3BlockOrder(block) {
			t.Fatalf("fixture block %d order = %q, want %q", block, order, ch030DynamicMapExistsAAV3BlockOrder(block))
		}
		aMean, bMean, ratio, err := ch030DynamicMapExistsAAV5BlockMeans(block, arms)
		if err != nil {
			t.Fatalf("block %d means: %v", block, err)
		}
		if aMean != wantA || bMean != wantB || math.Abs(ratio-wantRatio) > 1e-12 {
			t.Fatalf("block %d means = A %.2f B %.2f B/A %.12f, want %.2f/%.2f and %.12f", block, aMean, bMean, ratio, wantA, wantB, wantRatio)
		}
	}

	bad := [4]ch030DynamicMapExistsAAV5TimedSample{
		{nsPerScan: 100, scans: 1, checksum: 42},
		{nsPerScan: 200, scans: 1, checksum: 42},
		{nsPerScan: 220, scans: 1, checksum: 43},
		{nsPerScan: 120, scans: 1, checksum: 42},
	}
	if _, _, _, err := ch030DynamicMapExistsAAV5BlockMeans(0, bad); err == nil {
		t.Fatal("block means accepted different output checksums")
	}
	if _, _, _, err := ch030DynamicMapExistsAAV5BlockMeans(ch030DynamicMapExistsAAV5BlockCount, bad); err == nil {
		t.Fatal("block means accepted an out-of-range block")
	}
}

func TestCH030DynamicMapExistsAAV5Median(t *testing.T) {
	for _, test := range []struct {
		values []float64
		want   float64
	}{
		{values: []float64{3, 1, 2}, want: 2},
		{values: []float64{4, 1, 3, 2}, want: 2.5},
	} {
		if got := ch030DynamicMapExistsAAV5Median(test.values); got != test.want {
			t.Errorf("median(%v) = %v, want %v", test.values, got, test.want)
		}
	}
	if !math.IsInf(ch030DynamicMapExistsAAV5Median(nil), 1) {
		t.Fatal("median of no observations should be positive infinity")
	}
}

func TestCH030DynamicMapExistsAAV5CandidateResourcesNoWorse(t *testing.T) {
	base := ch030DynamicMapExistsAAV5ResourceSample{queries: 4, bytes: 100, allocs: 10}
	for _, test := range []struct {
		name      string
		candidate ch030DynamicMapExistsAAV5ResourceSample
		want      bool
	}{
		{name: "equal", candidate: base, want: true},
		{name: "lower totals", candidate: ch030DynamicMapExistsAAV5ResourceSample{queries: 4, bytes: 99, allocs: 9}, want: true},
		{name: "more bytes", candidate: ch030DynamicMapExistsAAV5ResourceSample{queries: 4, bytes: 101, allocs: 10}},
		{name: "more allocations", candidate: ch030DynamicMapExistsAAV5ResourceSample{queries: 4, bytes: 100, allocs: 11}},
		{name: "different work", candidate: ch030DynamicMapExistsAAV5ResourceSample{queries: 3, bytes: 1, allocs: 1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := ch030DynamicMapExistsAAV5CandidateResourcesNoWorse(base, test.candidate); got != test.want {
				t.Fatalf("candidate resource gate = %v, want %v", got, test.want)
			}
		})
	}
}

func TestCH030DynamicMapExistsAAV5TimedArm(t *testing.T) {
	result := SQLQueryResult{Columns: []string{"id"}, Rows: []SQLRow{{"id": int64(1)}}}
	sample, err := ch030DynamicMapExistsAAV5RunTimedArm(
		func() (SQLQueryResult, error) { return result, nil },
		time.Millisecond,
		[]int64{1},
	)
	if err != nil {
		t.Fatalf("timed arm: %v", err)
	}
	if sample.scans == 0 || sample.nsPerScan <= 0 || sample.checksum == 0 {
		t.Fatalf("invalid timed sample: %+v", sample)
	}
}

func TestCH030DynamicMapExistsUnchangedSourceAAV5(t *testing.T) {
	if !ch030DynamicMapExistsAAV5Enabled() {
		t.Skip("run only through the preregistered FTS-011 v5 one-shot target")
	}
	if !ch030DynamicMapExistsAACheckLiveHost(t, "v5 before fixture setup") {
		t.Fatalf("host gate failed before v5 starts; close this one-shot schedule")
	}

	controls := make([]ch030DynamicMapExistsAAV5Cell, 0,
		len(ch030DynamicMapExistsAAV5RowCounts)*len(ch030DynamicMapExistsAAV5PresencePercentages)*len(ch030DynamicMapExistsAAV5PathCounts))
	for _, rowCount := range ch030DynamicMapExistsAAV5RowCounts {
		for _, presence := range ch030DynamicMapExistsAAV5PresencePercentages {
			for _, pathCount := range ch030DynamicMapExistsAAV5PathCounts {
				cell, err := ch030DynamicMapExistsAAV5RunControlCell(t, rowCount, presence, pathCount)
				if err != nil {
					t.Fatalf("control cell rows=%d presence=%d paths=%d: %v; close this one-shot schedule", rowCount, presence, pathCount, err)
				}
				controls = append(controls, cell)
			}
		}
	}

	for index := range controls {
		if err := ch030DynamicMapExistsAAV5RunCandidateCell(t, &controls[index]); err != nil {
			cell := controls[index]
			t.Fatalf("candidate cell rows=%d presence=%d paths=%d: %v; close this one-shot schedule", cell.rows, cell.presence, cell.paths, err)
		}
	}
}

func ch030DynamicMapExistsAAV5Enabled() bool {
	return os.Getenv(ch030DynamicMapExistsAAV5Env) == "1"
}

func ch030DynamicMapExistsAAV5RunCurrent(workload ch030DynamicMapExistsAAWorkload) (SQLQueryResult, error) {
	result, handled, err := executeSQLColumnarMapScan(workload.query, workload.resolver, nil, nil, nil)
	if err != nil {
		return SQLQueryResult{}, err
	}
	if !handled {
		return SQLQueryResult{}, fmt.Errorf("current columnar map scan declined the registered query")
	}
	return result, nil
}

func ch030DynamicMapExistsAAV5RunControlCell(
	t *testing.T,
	rowCount, presence, pathCount int,
) (ch030DynamicMapExistsAAV5Cell, error) {
	t.Helper()
	if !ch030DynamicMapExistsAACheckLiveHost(t, "v5 before control cell setup") {
		return ch030DynamicMapExistsAAV5Cell{}, fmt.Errorf("host gate failed before fixture setup")
	}
	workload, err := newCH030DynamicMapExistsAAWorkload(rowCount, presence, pathCount)
	if err != nil {
		return ch030DynamicMapExistsAAV5Cell{}, fmt.Errorf("build workload: %w", err)
	}
	current := func() (SQLQueryResult, error) {
		return ch030DynamicMapExistsAAV5RunCurrent(workload)
	}
	initial, err := current()
	if err != nil {
		return ch030DynamicMapExistsAAV5Cell{}, fmt.Errorf("initial current scan: %w", err)
	}
	if err := ch030DynamicMapExistsAACheckExpectedRows(initial, workload.expectedIDs); err != nil {
		return ch030DynamicMapExistsAAV5Cell{}, fmt.Errorf("initial result: %w", err)
	}
	checksum, err := ch030DynamicMapExistsAAResultChecksum(initial)
	if err != nil {
		return ch030DynamicMapExistsAAV5Cell{}, fmt.Errorf("initial checksum: %w", err)
	}
	initial = SQLQueryResult{}

	warmup, err := current()
	if err != nil {
		return ch030DynamicMapExistsAAV5Cell{}, fmt.Errorf("resource warmup: %w", err)
	}
	if err := ch030DynamicMapExistsAACheckExpectedRows(warmup, workload.expectedIDs); err != nil {
		return ch030DynamicMapExistsAAV5Cell{}, fmt.Errorf("resource warmup result: %w", err)
	}
	warmup = SQLQueryResult{}

	resourceA, lastA, err := ch030DynamicMapExistsAAV5RunFixedResourceArm(current, ch030DynamicMapExistsAAV5ResourceCount)
	if err != nil {
		return ch030DynamicMapExistsAAV5Cell{}, fmt.Errorf("first fixed-work resource arm: %w", err)
	}
	if err := ch030DynamicMapExistsAACheckExpectedRows(lastA, workload.expectedIDs); err != nil {
		return ch030DynamicMapExistsAAV5Cell{}, fmt.Errorf("first resource result: %w", err)
	}
	lastA = SQLQueryResult{}
	resourceB, lastB, err := ch030DynamicMapExistsAAV5RunFixedResourceArm(current, ch030DynamicMapExistsAAV5ResourceCount)
	if err != nil {
		return ch030DynamicMapExistsAAV5Cell{}, fmt.Errorf("second fixed-work resource arm: %w", err)
	}
	if err := ch030DynamicMapExistsAACheckExpectedRows(lastB, workload.expectedIDs); err != nil {
		return ch030DynamicMapExistsAAV5Cell{}, fmt.Errorf("second resource result: %w", err)
	}
	lastB = SQLQueryResult{}
	if !ch030DynamicMapExistsAAV5ResourcesEqual(resourceA, resourceB) {
		return ch030DynamicMapExistsAAV5Cell{}, fmt.Errorf("unchanged-source raw resource totals differ: A=%+v B=%+v", resourceA, resourceB)
	}

	cell := ch030DynamicMapExistsAAV5Cell{
		rows: rowCount, presence: presence, paths: pathCount, checksum: checksum,
		resource: resourceA,
		controlA: make([]float64, 0, ch030DynamicMapExistsAAV5BlockCount),
		controlB: make([]float64, 0, ch030DynamicMapExistsAAV5BlockCount),
		controlR: make([]float64, 0, ch030DynamicMapExistsAAV5BlockCount),
	}
	for block := 0; block < ch030DynamicMapExistsAAV5BlockCount; block++ {
		if !ch030DynamicMapExistsAACheckLiveHost(t, fmt.Sprintf("v5 control before block %d", block+1)) {
			return ch030DynamicMapExistsAAV5Cell{}, fmt.Errorf("host gate failed before control block %d", block+1)
		}
		var arms [4]ch030DynamicMapExistsAAV5TimedSample
		order := ch030DynamicMapExistsAAV3BlockOrder(block)
		for arm := range order {
			sample, err := ch030DynamicMapExistsAAV5RunTimedArm(current, ch030DynamicMapExistsAAV5ArmDuration, workload.expectedIDs)
			if err != nil {
				return ch030DynamicMapExistsAAV5Cell{}, fmt.Errorf("control block %d arm %d: %w", block+1, arm+1, err)
			}
			if sample.checksum != checksum {
				return ch030DynamicMapExistsAAV5Cell{}, fmt.Errorf("control block %d arm %d checksum=%016x, want %016x", block+1, arm+1, sample.checksum, checksum)
			}
			arms[arm] = sample
		}
		aMean, bMean, ratio, err := ch030DynamicMapExistsAAV5BlockMeans(block, arms)
		if err != nil {
			return ch030DynamicMapExistsAAV5Cell{}, fmt.Errorf("control block %d means: %w", block+1, err)
		}
		cell.controlA = append(cell.controlA, aMean)
		cell.controlB = append(cell.controlB, bMean)
		cell.controlR = append(cell.controlR, ratio)
	}
	aSpread := ch030DynamicMapExistsAASpread(cell.controlA)
	bSpread := ch030DynamicMapExistsAASpread(cell.controlB)
	ratioSpread := ch030DynamicMapExistsAASpread(cell.controlR)
	if aSpread > ch030DynamicMapExistsAAV5MaxSpread || bSpread > ch030DynamicMapExistsAAV5MaxSpread || ratioSpread > ch030DynamicMapExistsAAV5MaxSpread {
		return ch030DynamicMapExistsAAV5Cell{}, fmt.Errorf("same-source control spread exceeds 5%%: A=%.4f B=%.4f paired=%.4f", aSpread, bSpread, ratioSpread)
	}
	t.Logf("v5 control rows=%d presence=%d paths=%d checksum=%016x resource_queries=%d raw_bytes=%d raw_allocs=%d A_ns=%v B_ns=%v B_over_A=%v spreads=%.4f/%.4f/%.4f", rowCount, presence, pathCount, checksum, resourceA.queries, resourceA.bytes, resourceA.allocs, cell.controlA, cell.controlB, cell.controlR, aSpread, bSpread, ratioSpread)
	return cell, nil
}

func ch030DynamicMapExistsAAV5RunCandidateCell(
	t *testing.T,
	cell *ch030DynamicMapExistsAAV5Cell,
) error {
	t.Helper()
	if cell == nil {
		return fmt.Errorf("cell is nil")
	}
	if !ch030DynamicMapExistsAACheckLiveHost(t, "v5 before candidate cell setup") {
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

	warmup, err := candidate()
	if err != nil {
		return fmt.Errorf("candidate resource warmup: %w", err)
	}
	if err := ch030DynamicMapExistsAACheckExpectedRows(warmup, workload.expectedIDs); err != nil {
		return fmt.Errorf("candidate resource warmup result: %w", err)
	}
	warmup = SQLQueryResult{}
	candidateResources, last, err := ch030DynamicMapExistsAAV5RunFixedResourceArm(candidate, ch030DynamicMapExistsAAV5ResourceCount)
	if err != nil {
		return fmt.Errorf("candidate fixed-work resource arm: %w", err)
	}
	if err := ch030DynamicMapExistsAACheckExpectedRows(last, workload.expectedIDs); err != nil {
		return fmt.Errorf("candidate resource result: %w", err)
	}
	last = SQLQueryResult{}
	if !ch030DynamicMapExistsAAV5CandidateResourcesNoWorse(cell.resource, candidateResources) {
		return fmt.Errorf("candidate raw resources exceed unchanged source at equal work: current=%+v candidate=%+v", cell.resource, candidateResources)
	}

	cell.candidateCurrent = make([]float64, 0, ch030DynamicMapExistsAAV5BlockCount)
	cell.candidate = make([]float64, 0, ch030DynamicMapExistsAAV5BlockCount)
	cell.candidateR = make([]float64, 0, ch030DynamicMapExistsAAV5BlockCount)
	for block := 0; block < ch030DynamicMapExistsAAV5BlockCount; block++ {
		if !ch030DynamicMapExistsAACheckLiveHost(t, fmt.Sprintf("v5 candidate before block %d", block+1)) {
			return fmt.Errorf("host gate failed before candidate block %d", block+1)
		}
		var arms [4]ch030DynamicMapExistsAAV5TimedSample
		order := ch030DynamicMapExistsAAV3BlockOrder(block)
		for arm, condition := range order {
			run := current
			if condition == 'B' {
				run = candidate
			}
			sample, err := ch030DynamicMapExistsAAV5RunTimedArm(run, ch030DynamicMapExistsAAV5ArmDuration, workload.expectedIDs)
			if err != nil {
				return fmt.Errorf("candidate block %d arm %d %c: %w", block+1, arm+1, condition, err)
			}
			if sample.checksum != cell.checksum {
				return fmt.Errorf("candidate block %d arm %d %c checksum=%016x, want %016x", block+1, arm+1, condition, sample.checksum, cell.checksum)
			}
			arms[arm] = sample
		}
		aMean, bMean, ratio, err := ch030DynamicMapExistsAAV5BlockMeans(block, arms)
		if err != nil {
			return fmt.Errorf("candidate block %d means: %w", block+1, err)
		}
		cell.candidateCurrent = append(cell.candidateCurrent, aMean)
		cell.candidate = append(cell.candidate, bMean)
		cell.candidateR = append(cell.candidateR, ratio)
	}
	currentSpread := ch030DynamicMapExistsAASpread(cell.candidateCurrent)
	candidateSpread := ch030DynamicMapExistsAASpread(cell.candidate)
	ratioSpread := ch030DynamicMapExistsAASpread(cell.candidateR)
	if currentSpread > ch030DynamicMapExistsAAV5MaxSpread || candidateSpread > ch030DynamicMapExistsAAV5MaxSpread || ratioSpread > ch030DynamicMapExistsAAV5MaxSpread {
		return fmt.Errorf("candidate timing spread exceeds 5%%: current=%.4f candidate=%.4f paired=%.4f", currentSpread, candidateSpread, ratioSpread)
	}
	medianRatio := ch030DynamicMapExistsAAV5Median(cell.candidateR)
	limit := 1.03
	if cell.paths >= 8 {
		limit = 0.95
	}
	if medianRatio > limit {
		return fmt.Errorf("median candidate/current latency ratio %.5f exceeds %.2f gate", medianRatio, limit)
	}
	t.Logf("v5 candidate rows=%d presence=%d paths=%d resource_queries=%d current_raw_bytes=%d candidate_raw_bytes=%d current_raw_allocs=%d candidate_raw_allocs=%d current_ns=%v candidate_ns=%v candidate_over_current=%v spreads=%.4f/%.4f/%.4f median_ratio=%.5f limit=%.2f", cell.rows, cell.presence, cell.paths, candidateResources.queries, cell.resource.bytes, candidateResources.bytes, cell.resource.allocs, candidateResources.allocs, cell.candidateCurrent, cell.candidate, cell.candidateR, currentSpread, candidateSpread, ratioSpread, medianRatio, limit)
	return nil
}

func ch030DynamicMapExistsAAV5RunTimedArm(
	run func() (SQLQueryResult, error),
	duration time.Duration,
	expectedIDs []int64,
) (ch030DynamicMapExistsAAV5TimedSample, error) {
	if run == nil {
		return ch030DynamicMapExistsAAV5TimedSample{}, fmt.Errorf("timed query runner is nil")
	}
	if duration <= 0 {
		return ch030DynamicMapExistsAAV5TimedSample{}, fmt.Errorf("timed arm duration must be positive")
	}
	runtime.GC()
	started := time.Now()
	var scans uint64
	var last SQLQueryResult
	for time.Since(started) < duration {
		result, err := run()
		if err != nil {
			return ch030DynamicMapExistsAAV5TimedSample{}, err
		}
		last = result
		scans++
	}
	elapsed := time.Since(started)
	if scans == 0 {
		return ch030DynamicMapExistsAAV5TimedSample{}, fmt.Errorf("timed arm completed no scans")
	}
	if err := ch030DynamicMapExistsAACheckExpectedRows(last, expectedIDs); err != nil {
		return ch030DynamicMapExistsAAV5TimedSample{}, fmt.Errorf("validate final timed result: %w", err)
	}
	checksum, err := ch030DynamicMapExistsAAResultChecksum(last)
	if err != nil {
		return ch030DynamicMapExistsAAV5TimedSample{}, err
	}
	return ch030DynamicMapExistsAAV5TimedSample{
		nsPerScan: float64(elapsed.Nanoseconds()) / float64(scans),
		scans:     scans,
		checksum:  checksum,
	}, nil
}

func ch030DynamicMapExistsAAV5BlockMeans(
	block int,
	arms [4]ch030DynamicMapExistsAAV5TimedSample,
) (float64, float64, float64, error) {
	if block < 0 || block >= ch030DynamicMapExistsAAV5BlockCount {
		return 0, 0, 0, fmt.Errorf("block index %d is outside the v5 schedule", block)
	}
	for index, sample := range arms {
		if sample.scans == 0 {
			return 0, 0, 0, fmt.Errorf("arm %d completed no scans", index+1)
		}
		if sample.nsPerScan <= 0 || math.IsNaN(sample.nsPerScan) || math.IsInf(sample.nsPerScan, 0) {
			return 0, 0, 0, fmt.Errorf("arm %d has invalid ns/scan %.4f", index+1, sample.nsPerScan)
		}
		if sample.checksum != arms[0].checksum {
			return 0, 0, 0, fmt.Errorf("arm %d result checksum differs", index+1)
		}
	}
	var aSum, bSum float64
	var aCount, bCount int
	for index, condition := range ch030DynamicMapExistsAAV3BlockOrder(block) {
		switch condition {
		case 'A':
			aSum += arms[index].nsPerScan
			aCount++
		case 'B':
			bSum += arms[index].nsPerScan
			bCount++
		default:
			return 0, 0, 0, fmt.Errorf("block %d has invalid arm label %q", block, condition)
		}
	}
	if aCount != 2 || bCount != 2 {
		return 0, 0, 0, fmt.Errorf("block %d has %d A and %d B arms, want two each", block, aCount, bCount)
	}
	aMean, bMean := aSum/float64(aCount), bSum/float64(bCount)
	return aMean, bMean, bMean / aMean, nil
}

func ch030DynamicMapExistsAAV5Median(values []float64) float64 {
	if len(values) == 0 {
		return math.Inf(1)
	}
	ordered := append([]float64(nil), values...)
	sort.Float64s(ordered)
	middle := len(ordered) / 2
	if len(ordered)%2 == 1 {
		return ordered[middle]
	}
	return (ordered[middle-1] + ordered[middle]) / 2
}

func ch030DynamicMapExistsAAV5CandidateResourcesNoWorse(
	current, candidate ch030DynamicMapExistsAAV5ResourceSample,
) bool {
	return current.queries > 0 && current.queries == candidate.queries &&
		candidate.bytes <= current.bytes && candidate.allocs <= current.allocs
}
