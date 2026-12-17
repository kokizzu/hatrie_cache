package hatSql

import (
	"fmt"
	"math"
	"os"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	ch030DynamicMapExistsAAHostCPULimitEnv = "HATRIE_OPTIMIZATION_HOST_CPU_LIMIT"
	ch030DynamicMapExistsAAV4Env           = "HATRIE_CH030_DYNAMIC_MAP_EXISTS_AA_V4"
	ch030DynamicMapExistsAAPairCount       = 8
	ch030DynamicMapExistsAAArmDuration     = 2 * time.Second
	ch030DynamicMapExistsAAV3BlockCount    = 8
	ch030DynamicMapExistsAAV3ArmDuration   = time.Second
	ch030DynamicMapExistsAAV4BlockCount    = 8
	ch030DynamicMapExistsAAV4ArmDuration   = time.Second
	ch030DynamicMapExistsAALoadLimit       = 8.0
	ch030DynamicMapExistsAARunnable        = 8
	ch030DynamicMapExistsAACPUCount        = 32
)

var (
	ch030DynamicMapExistsAARowCounts           = []int{1024, 10_000}
	ch030DynamicMapExistsAAPresencePercentages = []int{10, 75}
	ch030DynamicMapExistsAAPathCounts          = []int{2, 8, 32}
	ch030DynamicMapExistsAAV3RowCounts         = []int{10_000}
	ch030DynamicMapExistsAAV4RowCounts         = []int{10_000}
)

type ch030DynamicMapExistsAAHostSample struct {
	load1    float64
	load5    float64
	load15   float64
	runnable int
	total    int
	cpus     int
}

type ch030DynamicMapExistsAAArmSample struct {
	nsPerScan     float64
	bytesPerScan  float64
	allocsPerScan float64
	scans         uint64
	checksum      uint64
}

type ch030DynamicMapExistsAAWorkload struct {
	query       *sqlQuery
	resolver    ch030BenchmarkMapResolver
	pathKeys    []string
	expectedIDs []int64
	rows        int
	presence    int
}

type ch030DynamicMapExistsAACellResult struct {
	rows        int
	presence    int
	paths       int
	resultRows  int
	checksum    uint64
	a           []ch030DynamicMapExistsAAArmSample
	b           []ch030DynamicMapExistsAAArmSample
	ratios      []float64
	aSpread     float64
	bSpread     float64
	ratioSpread float64
}

func TestCH030DynamicMapExistsAAHostGateParsing(t *testing.T) {
	sample, failures, err := ch030DynamicMapExistsAAInspectHostGate("8 8 8 8/32 100", 32)
	if err != nil {
		t.Fatalf("inclusive host sample: %v", err)
	}
	if sample.runnable != 8 || sample.cpus != 32 || len(failures) != 0 {
		t.Fatalf("inclusive host sample = %+v, failures = %v", sample, failures)
	}

	_, failures, err = ch030DynamicMapExistsAAInspectHostGate("8.1 8.2 8.3 9/40 100", 16)
	if err != nil {
		t.Fatalf("over-limit host sample: %v", err)
	}
	want := []string{"load1", "load5", "load15", "runnable", "cpus"}
	if !reflect.DeepEqual(failures, want) {
		t.Fatalf("over-limit failures = %v, want %v", failures, want)
	}

	for _, input := range []string{"", "1 1 1", "nan 1 1 1/10 1", "1 1 1 2/x 1"} {
		if _, _, err := ch030DynamicMapExistsAAInspectHostGate(input, 32); err == nil {
			t.Errorf("malformed load sample %q was accepted", input)
		}
	}
}

func TestCH030DynamicMapExistsAAResourcesEqual(t *testing.T) {
	tests := []struct {
		name string
		a    ch030DynamicMapExistsAAArmSample
		b    ch030DynamicMapExistsAAArmSample
		want bool
	}{
		{
			name: "same reported integer metrics",
			a:    ch030DynamicMapExistsAAArmSample{bytesPerScan: 361137.59, allocsPerScan: 4419.03, scans: 6},
			b:    ch030DynamicMapExistsAAArmSample{bytesPerScan: 361137.55, allocsPerScan: 4419.02, scans: 6},
			want: true,
		},
		{
			name: "same reported metrics across rounding boundary",
			a:    ch030DynamicMapExistsAAArmSample{bytesPerScan: 361137.54, allocsPerScan: 4419.03, scans: 6},
			b:    ch030DynamicMapExistsAAArmSample{bytesPerScan: 361137.48, allocsPerScan: 4419.02, scans: 6},
			want: true,
		},
		{
			name: "different reported bytes",
			a:    ch030DynamicMapExistsAAArmSample{bytesPerScan: 361137.99, allocsPerScan: 4419, scans: 6},
			b:    ch030DynamicMapExistsAAArmSample{bytesPerScan: 361138.01, allocsPerScan: 4419, scans: 6},
			want: false,
		},
		{
			name: "different reported allocations",
			a:    ch030DynamicMapExistsAAArmSample{bytesPerScan: 361138, allocsPerScan: 4418.99, scans: 6},
			b:    ch030DynamicMapExistsAAArmSample{bytesPerScan: 361138, allocsPerScan: 4419.01, scans: 6},
			want: false,
		},
		{
			name: "empty arm",
			a:    ch030DynamicMapExistsAAArmSample{bytesPerScan: 361138, allocsPerScan: 4419, scans: 0},
			b:    ch030DynamicMapExistsAAArmSample{bytesPerScan: 361138, allocsPerScan: 4419, scans: 6},
			want: false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := ch030DynamicMapExistsAAResourcesEqual(test.a, test.b); got != test.want {
				t.Fatalf("resources equal = %v, want %v", got, test.want)
			}
		})
	}
}

func TestCH030DynamicMapExistsAASetup(t *testing.T) {
	if os.Getenv("HATRIE_CH030_DYNAMIC_MAP_EXISTS_AA_SETUP") != "1" {
		t.Skip("run only through the focused CH-030 A/A setup target")
	}

	for _, rowCount := range ch030DynamicMapExistsAARowCounts {
		for _, presence := range ch030DynamicMapExistsAAPresencePercentages {
			for _, pathCount := range ch030DynamicMapExistsAAPathCounts {
				name := fmt.Sprintf("rows_%d_presence_%d_paths_%d", rowCount, presence, pathCount)
				t.Run(name, func(t *testing.T) {
					workload, err := newCH030DynamicMapExistsAAWorkload(rowCount, presence, pathCount)
					if err != nil {
						t.Fatalf("build workload: %v", err)
					}
					result, handled, err := executeSQLColumnarMapScan(workload.query, workload.resolver, nil, nil, nil)
					if err != nil {
						t.Fatalf("current columnar scan: %v", err)
					}
					if !handled {
						t.Fatal("current columnar map scan declined the registered query")
					}
					if err := ch030DynamicMapExistsAACheckExpectedRows(result, workload.expectedIDs); err != nil {
						t.Fatalf("query result parity: %v", err)
					}
					column := workload.resolver.batch.MapColumns["doc"]
					for pathIndex, key := range workload.pathKeys {
						present := 0
						for row := 0; row < rowCount; row++ {
							if _, ok := column.Lookup(row, key); ok {
								present++
							}
						}
						wantPresent := rowCount * presence / 100
						if present != wantPresent {
							t.Fatalf("path %d presence count = %d, want %d", pathIndex, present, wantPresent)
						}
					}
				})
			}
		}
	}
}

func TestCH030DynamicMapExistsUnchangedSourceAA(t *testing.T) {
	if os.Getenv("HATRIE_CH030_DYNAMIC_MAP_EXISTS_AA") != "1" {
		t.Skip("closed FTS-011 v2 schedule")
	}
	t.Fatal("FTS-011 v2 schedule is closed; use the separately preregistered v3 target")
	if !ch030DynamicMapExistsAACheckLiveHost(t, "before setup") {
		t.Skip("host gate deferred the A/A schedule before setup")
	}
	cellResults := make([]ch030DynamicMapExistsAACellResult, 0, len(ch030DynamicMapExistsAARowCounts)*len(ch030DynamicMapExistsAAPresencePercentages)*len(ch030DynamicMapExistsAAPathCounts))

	for _, rowCount := range ch030DynamicMapExistsAARowCounts {
		for _, presence := range ch030DynamicMapExistsAAPresencePercentages {
			for _, pathCount := range ch030DynamicMapExistsAAPathCounts {
				if !ch030DynamicMapExistsAACheckLiveHost(t, "before workload setup") {
					t.Skip("host gate deferred the A/A schedule; partial samples are not a result")
				}
				workload, err := newCH030DynamicMapExistsAAWorkload(rowCount, presence, pathCount)
				if err != nil {
					t.Fatalf("build rows=%d presence=%d paths=%d workload: %v", rowCount, presence, pathCount, err)
				}
				current := func() (SQLQueryResult, error) {
					result, handled, err := executeSQLColumnarMapScan(workload.query, workload.resolver, nil, nil, nil)
					if err != nil {
						return SQLQueryResult{}, err
					}
					if !handled {
						return SQLQueryResult{}, fmt.Errorf("current columnar map scan declined the registered query")
					}
					return result, nil
				}
				initialResult, err := current()
				if err != nil {
					t.Fatalf("initial rows=%d presence=%d paths=%d scan: %v", rowCount, presence, pathCount, err)
				}
				if err := ch030DynamicMapExistsAACheckExpectedRows(initialResult, workload.expectedIDs); err != nil {
					t.Fatalf("initial rows=%d presence=%d paths=%d result: %v", rowCount, presence, pathCount, err)
				}
				initialChecksum, err := ch030DynamicMapExistsAAResultChecksum(initialResult)
				if err != nil {
					t.Fatalf("initial rows=%d presence=%d paths=%d checksum: %v", rowCount, presence, pathCount, err)
				}

				a := make([]ch030DynamicMapExistsAAArmSample, ch030DynamicMapExistsAAPairCount)
				b := make([]ch030DynamicMapExistsAAArmSample, ch030DynamicMapExistsAAPairCount)
				for pair := 0; pair < ch030DynamicMapExistsAAPairCount; pair++ {
					if !ch030DynamicMapExistsAACheckLiveHost(t, fmt.Sprintf("before pair %d", pair+1)) {
						t.Skip("host gate deferred the A/A schedule; partial samples are not a result")
					}
					if pair%2 == 0 {
						a[pair], err = ch030DynamicMapExistsAAArm(current)
						if err == nil {
							b[pair], err = ch030DynamicMapExistsAAArm(current)
						}
					} else {
						b[pair], err = ch030DynamicMapExistsAAArm(current)
						if err == nil {
							a[pair], err = ch030DynamicMapExistsAAArm(current)
						}
					}
					if err != nil {
						t.Fatalf("rows=%d presence=%d paths=%d pair=%d current scan: %v", rowCount, presence, pathCount, pair+1, err)
					}
					if a[pair].checksum != initialChecksum || b[pair].checksum != initialChecksum {
						t.Fatalf("rows=%d presence=%d paths=%d pair=%d output checksum differs from expected: expected=%016x A=%016x B=%016x", rowCount, presence, pathCount, pair+1, initialChecksum, a[pair].checksum, b[pair].checksum)
					}
					if a[pair].checksum != b[pair].checksum {
						t.Fatalf("rows=%d presence=%d paths=%d pair=%d output checksum differs: A=%016x B=%016x", rowCount, presence, pathCount, pair+1, a[pair].checksum, b[pair].checksum)
					}
					if !ch030DynamicMapExistsAAResourcesEqual(a[pair], b[pair]) {
						t.Fatalf("rows=%d presence=%d paths=%d pair=%d resources differ: A=%.2f B=%.2f bytes/op, A=%.2f B=%.2f allocs/op", rowCount, presence, pathCount, pair+1, a[pair].bytesPerScan, b[pair].bytesPerScan, a[pair].allocsPerScan, b[pair].allocsPerScan)
					}
				}

				aNS := ch030DynamicMapExistsAAValues(a, func(sample ch030DynamicMapExistsAAArmSample) float64 { return sample.nsPerScan })
				bNS := ch030DynamicMapExistsAAValues(b, func(sample ch030DynamicMapExistsAAArmSample) float64 { return sample.nsPerScan })
				ratios := make([]float64, len(aNS))
				for index := range ratios {
					ratios[index] = aNS[index] / bNS[index]
				}
				aSpread := ch030DynamicMapExistsAASpread(aNS)
				bSpread := ch030DynamicMapExistsAASpread(bNS)
				ratioSpread := ch030DynamicMapExistsAASpread(ratios)
				if aSpread > 0.05 || bSpread > 0.05 || ratioSpread > 0.05 {
					t.Logf("closed unstable cell rows=%d presence=%d paths=%d ns/op A=%v B=%v ratio=%v spreads=%.4f/%.4f/%.4f", rowCount, presence, pathCount, aNS, bNS, ratios, aSpread, bSpread, ratioSpread)
					t.Fatalf("A/A stability spread exceeded 5%%; close this schedule before candidate timing")
				}
				cellResults = append(cellResults, ch030DynamicMapExistsAACellResult{
					rows: rowCount, presence: presence, paths: pathCount,
					resultRows: len(workload.expectedIDs), checksum: initialChecksum,
					a: a, b: b, ratios: ratios,
					aSpread: aSpread, bSpread: bSpread, ratioSpread: ratioSpread,
				})
			}
		}
	}
	for _, cell := range cellResults {
		t.Logf("cell rows=%d presence=%d paths=%d result_rows=%d checksum=%016x", cell.rows, cell.presence, cell.paths, cell.resultRows, cell.checksum)
		t.Logf("ns_per_scan A=%v B=%v ratio=%v spreads=%.4f/%.4f/%.4f", ch030DynamicMapExistsAAValues(cell.a, func(sample ch030DynamicMapExistsAAArmSample) float64 { return sample.nsPerScan }), ch030DynamicMapExistsAAValues(cell.b, func(sample ch030DynamicMapExistsAAArmSample) float64 { return sample.nsPerScan }), cell.ratios, cell.aSpread, cell.bSpread, cell.ratioSpread)
		t.Logf("bytes_per_scan A=%v B=%v allocs_per_scan A=%v B=%v", ch030DynamicMapExistsAAValues(cell.a, func(sample ch030DynamicMapExistsAAArmSample) float64 { return sample.bytesPerScan }), ch030DynamicMapExistsAAValues(cell.b, func(sample ch030DynamicMapExistsAAArmSample) float64 { return sample.bytesPerScan }), ch030DynamicMapExistsAAValues(cell.a, func(sample ch030DynamicMapExistsAAArmSample) float64 { return sample.allocsPerScan }), ch030DynamicMapExistsAAValues(cell.b, func(sample ch030DynamicMapExistsAAArmSample) float64 { return sample.allocsPerScan }))
	}
}

func TestCH030DynamicMapExistsUnchangedSourceAAV3(t *testing.T) {
	if os.Getenv("HATRIE_CH030_DYNAMIC_MAP_EXISTS_AA_V3") != "1" {
		t.Skip("closed FTS-011 v3 schedule")
	}
	t.Fatal("FTS-011 v3 schedule is closed after its pinned-CPU host gate mismatch")
}

func TestCH030DynamicMapExistsUnchangedSourceAAV4(t *testing.T) {
	if !ch030DynamicMapExistsAAV4Enabled() {
		t.Skip("run only through the preregistered FTS-011 v4 one-shot target")
	}
	ch030DynamicMapExistsAARunBalancedControl(
		t,
		"v4",
		ch030DynamicMapExistsAAV4RowCounts,
		ch030DynamicMapExistsAAV4BlockCount,
		ch030DynamicMapExistsAAV4ArmDuration,
		ch030DynamicMapExistsAAV3BlockOrder,
		ch030DynamicMapExistsAAV3BlockMeans,
	)
}

func ch030DynamicMapExistsAAV4Enabled() bool {
	return os.Getenv(ch030DynamicMapExistsAAV4Env) == "1"
}

func TestCH030DynamicMapExistsAAV4OptInGate(t *testing.T) {
	t.Setenv(ch030DynamicMapExistsAAV4Env, "")
	if ch030DynamicMapExistsAAV4Enabled() {
		t.Fatal("v4 control was enabled without the one-shot opt-in")
	}
	t.Setenv(ch030DynamicMapExistsAAV4Env, "1")
	if !ch030DynamicMapExistsAAV4Enabled() {
		t.Fatal("v4 control ignored the one-shot opt-in")
	}
}

func ch030DynamicMapExistsAARunBalancedControl(
	t *testing.T,
	schedule string,
	rowCounts []int,
	blockCount int,
	armDuration time.Duration,
	blockOrder func(int) [4]byte,
	blockMeans func(int, [4]ch030DynamicMapExistsAAArmSample) (float64, float64, float64, error),
) {
	t.Helper()
	if !ch030DynamicMapExistsAACheckLiveHost(t, schedule+" before fixture setup") {
		t.Fatalf("host gate failed after %s start; close this one-shot schedule", schedule)
	}
	cellResults := make([]ch030DynamicMapExistsAACellResult, 0, len(rowCounts)*len(ch030DynamicMapExistsAAPresencePercentages)*len(ch030DynamicMapExistsAAPathCounts))

	for _, rowCount := range rowCounts {
		for _, presence := range ch030DynamicMapExistsAAPresencePercentages {
			for _, pathCount := range ch030DynamicMapExistsAAPathCounts {
				name := fmt.Sprintf("rows_%d_presence_%d_paths_%d", rowCount, presence, pathCount)
				if !t.Run(name, func(t *testing.T) {
					if !ch030DynamicMapExistsAACheckLiveHost(t, fmt.Sprintf("%s before workload setup", schedule)) {
						t.Fatalf("host gate failed before fixture setup; close this one-shot schedule")
					}
					workload, err := newCH030DynamicMapExistsAAWorkload(rowCount, presence, pathCount)
					if err != nil {
						t.Fatalf("build rows=%d presence=%d paths=%d workload: %v", rowCount, presence, pathCount, err)
					}
					current := func() (SQLQueryResult, error) {
						result, handled, err := executeSQLColumnarMapScan(workload.query, workload.resolver, nil, nil, nil)
						if err != nil {
							return SQLQueryResult{}, err
						}
						if !handled {
							return SQLQueryResult{}, fmt.Errorf("current columnar map scan declined the registered query")
						}
						return result, nil
					}
					initialResult, err := current()
					if err != nil {
						t.Fatalf("initial rows=%d presence=%d paths=%d scan: %v", rowCount, presence, pathCount, err)
					}
					if err := ch030DynamicMapExistsAACheckExpectedRows(initialResult, workload.expectedIDs); err != nil {
						t.Fatalf("initial rows=%d presence=%d paths=%d result: %v", rowCount, presence, pathCount, err)
					}
					initialChecksum, err := ch030DynamicMapExistsAAResultChecksum(initialResult)
					if err != nil {
						t.Fatalf("initial rows=%d presence=%d paths=%d checksum: %v", rowCount, presence, pathCount, err)
					}

					validateRows := func(result SQLQueryResult) error {
						return ch030DynamicMapExistsAACheckExpectedRows(result, workload.expectedIDs)
					}
					aMeans := make([]ch030DynamicMapExistsAAArmSample, blockCount)
					bMeans := make([]ch030DynamicMapExistsAAArmSample, blockCount)
					ratios := make([]float64, blockCount)
					for block := 0; block < blockCount; block++ {
						if !ch030DynamicMapExistsAACheckLiveHost(t, fmt.Sprintf("%s before block %d", schedule, block+1)) {
							t.Fatalf("host gate failed before block %d; close this one-shot schedule", block+1)
						}
						order := blockOrder(block)
						var arms [4]ch030DynamicMapExistsAAArmSample
						for armIndex := range order {
							arms[armIndex], err = ch030DynamicMapExistsAAArmFor(current, armDuration, validateRows)
							if err != nil {
								t.Fatalf("rows=%d presence=%d paths=%d block=%d arm=%d %c: %v", rowCount, presence, pathCount, block+1, armIndex+1, order[armIndex], err)
							}
							if arms[armIndex].checksum != initialChecksum {
								t.Fatalf("rows=%d presence=%d paths=%d block=%d arm=%d result checksum=%016x, want %016x", rowCount, presence, pathCount, block+1, armIndex+1, arms[armIndex].checksum, initialChecksum)
							}
						}
						aNS, bNS, ratio, err := blockMeans(block, arms)
						if err != nil {
							t.Fatalf("rows=%d presence=%d paths=%d block=%d: %v", rowCount, presence, pathCount, block+1, err)
						}
						aMeans[block] = ch030DynamicMapExistsAAArmSample{nsPerScan: aNS, bytesPerScan: arms[0].bytesPerScan, allocsPerScan: arms[0].allocsPerScan, scans: 1, checksum: initialChecksum}
						bMeans[block] = ch030DynamicMapExistsAAArmSample{nsPerScan: bNS, bytesPerScan: arms[0].bytesPerScan, allocsPerScan: arms[0].allocsPerScan, scans: 1, checksum: initialChecksum}
						ratios[block] = ratio
					}

					aNS := ch030DynamicMapExistsAAValues(aMeans, func(sample ch030DynamicMapExistsAAArmSample) float64 { return sample.nsPerScan })
					bNS := ch030DynamicMapExistsAAValues(bMeans, func(sample ch030DynamicMapExistsAAArmSample) float64 { return sample.nsPerScan })
					aSpread := ch030DynamicMapExistsAASpread(aNS)
					bSpread := ch030DynamicMapExistsAASpread(bNS)
					ratioSpread := ch030DynamicMapExistsAASpread(ratios)
					if aSpread > 0.05 || bSpread > 0.05 || ratioSpread > 0.05 {
						t.Logf("closed unstable %s cell rows=%d presence=%d paths=%d A block means=%v B block means=%v paired ratios=%v spreads=%.4f/%.4f/%.4f", schedule, rowCount, presence, pathCount, aNS, bNS, ratios, aSpread, bSpread, ratioSpread)
						t.Fatalf("%s A/A stability spread exceeded 5%%; close this one-shot schedule before candidate timing", schedule)
					}
					cellResults = append(cellResults, ch030DynamicMapExistsAACellResult{
						rows: rowCount, presence: presence, paths: pathCount,
						resultRows: len(workload.expectedIDs), checksum: initialChecksum,
						a: aMeans, b: bMeans, ratios: ratios,
						aSpread: aSpread, bSpread: bSpread, ratioSpread: ratioSpread,
					})
				}) {
					t.Fatalf("%s cell %s failed; stop the one-shot schedule", schedule, name)
				}
			}
		}
	}
	for _, cell := range cellResults {
		t.Logf("%s cell rows=%d presence=%d paths=%d result_rows=%d checksum=%016x", schedule, cell.rows, cell.presence, cell.paths, cell.resultRows, cell.checksum)
		t.Logf("%s ns_per_scan A_block_means=%v B_block_means=%v paired_ratio=%v spreads=%.4f/%.4f/%.4f", schedule, ch030DynamicMapExistsAAValues(cell.a, func(sample ch030DynamicMapExistsAAArmSample) float64 { return sample.nsPerScan }), ch030DynamicMapExistsAAValues(cell.b, func(sample ch030DynamicMapExistsAAArmSample) float64 { return sample.nsPerScan }), cell.ratios, cell.aSpread, cell.bSpread, cell.ratioSpread)
		t.Logf("%s bytes_per_scan A_block_means=%v B_block_means=%v allocs_per_scan A_block_means=%v B_block_means=%v", schedule, ch030DynamicMapExistsAAValues(cell.a, func(sample ch030DynamicMapExistsAAArmSample) float64 { return sample.bytesPerScan }), ch030DynamicMapExistsAAValues(cell.b, func(sample ch030DynamicMapExistsAAArmSample) float64 { return sample.bytesPerScan }), ch030DynamicMapExistsAAValues(cell.a, func(sample ch030DynamicMapExistsAAArmSample) float64 { return sample.allocsPerScan }), ch030DynamicMapExistsAAValues(cell.b, func(sample ch030DynamicMapExistsAAArmSample) float64 { return sample.allocsPerScan }))
	}
}

func ch030DynamicMapExistsAAInspectHostGate(loadavg string, cpus int) (ch030DynamicMapExistsAAHostSample, []string, error) {
	fields := strings.Fields(loadavg)
	if len(fields) < 4 {
		return ch030DynamicMapExistsAAHostSample{}, nil, fmt.Errorf("loadavg must contain three load averages and a runnable/total field")
	}
	loads := [3]float64{}
	for index := range loads {
		value, err := strconv.ParseFloat(fields[index], 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
			return ch030DynamicMapExistsAAHostSample{}, nil, fmt.Errorf("invalid load average %q", fields[index])
		}
		loads[index] = value
	}
	runnableFields := strings.Split(fields[3], "/")
	if len(runnableFields) != 2 {
		return ch030DynamicMapExistsAAHostSample{}, nil, fmt.Errorf("runnable field must have the form running/total")
	}
	runnable, err := strconv.Atoi(runnableFields[0])
	if err != nil {
		return ch030DynamicMapExistsAAHostSample{}, nil, fmt.Errorf("invalid runnable count %q", runnableFields[0])
	}
	total, err := strconv.Atoi(runnableFields[1])
	if err != nil || runnable < 0 || total < runnable {
		return ch030DynamicMapExistsAAHostSample{}, nil, fmt.Errorf("invalid runnable/total count %q", fields[3])
	}
	if cpus < 1 {
		return ch030DynamicMapExistsAAHostSample{}, nil, fmt.Errorf("logical CPU count must be positive")
	}
	sample := ch030DynamicMapExistsAAHostSample{loads[0], loads[1], loads[2], runnable, total, cpus}
	failures := make([]string, 0, 5)
	if loads[0] > ch030DynamicMapExistsAALoadLimit {
		failures = append(failures, "load1")
	}
	if loads[1] > ch030DynamicMapExistsAALoadLimit {
		failures = append(failures, "load5")
	}
	if loads[2] > ch030DynamicMapExistsAALoadLimit {
		failures = append(failures, "load15")
	}
	if runnable > ch030DynamicMapExistsAARunnable {
		failures = append(failures, "runnable")
	}
	if cpus != ch030DynamicMapExistsAACPUCount {
		failures = append(failures, "cpus")
	}
	return sample, failures, nil
}

func ch030DynamicMapExistsAACheckLiveHost(t *testing.T, stage string) bool {
	t.Helper()
	hostCPUs, err := ch030DynamicMapExistsAAHostCPULimit()
	if err != nil {
		t.Fatalf("host gate at %s: %v", stage, err)
	}
	if runtime.NumCPU() != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatalf("host gate at %s: measurement runner requires one process CPU and GOMAXPROCS=1 (process_cpus=%d gomaxprocs=%d)", stage, runtime.NumCPU(), runtime.GOMAXPROCS(0))
	}
	contents, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		t.Fatalf("host gate at %s: read /proc/loadavg: %v", stage, err)
	}
	sample, failures, err := ch030DynamicMapExistsAAInspectHostGate(string(contents), hostCPUs)
	if err != nil {
		t.Fatalf("host gate at %s: %v", stage, err)
	}
	if len(failures) > 0 {
		t.Logf("host_gate=defer stage=%s load=%.2f/%.2f/%.2f runnable=%d host_cpus=%d process_cpus=%d gomaxprocs=%d failed=%s", stage, sample.load1, sample.load5, sample.load15, sample.runnable, sample.cpus, runtime.NumCPU(), runtime.GOMAXPROCS(0), strings.Join(failures, ","))
		return false
	}
	t.Logf("host_gate=pass stage=%s load=%.2f/%.2f/%.2f runnable=%d host_cpus=%d process_cpus=%d gomaxprocs=%d", stage, sample.load1, sample.load5, sample.load15, sample.runnable, sample.cpus, runtime.NumCPU(), runtime.GOMAXPROCS(0))
	return true
}

func ch030DynamicMapExistsAAHostCPULimit() (int, error) {
	value, ok := os.LookupEnv(ch030DynamicMapExistsAAHostCPULimitEnv)
	if !ok {
		return 0, fmt.Errorf("missing pre-pin host CPU count from isolated optimization runner")
	}
	cpus, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("invalid pre-pin host CPU count %q: %w", value, err)
	}
	if cpus < 1 {
		return 0, fmt.Errorf("invalid pre-pin host CPU count %q: must be positive", value)
	}
	return cpus, nil
}

func newCH030DynamicMapExistsAAWorkload(rowCount, presence, pathCount int) (ch030DynamicMapExistsAAWorkload, error) {
	if rowCount <= 0 || presence < 0 || presence > 100 || pathCount < 1 {
		return ch030DynamicMapExistsAAWorkload{}, fmt.Errorf("invalid workload dimensions rows=%d presence=%d paths=%d", rowCount, presence, pathCount)
	}
	pathKeys := make([]string, pathCount)
	conditions := make([]string, pathCount)
	for index := range pathKeys {
		pathKeys[index] = fmt.Sprintf("key%02d", index)
		conditions[index] = fmt.Sprintf("JSON_EXISTS(src.doc, '$.%s')", pathKeys[index])
	}
	query, err := parseSQLQuery("FROM CACHE('docs') AS src WHERE " + strings.Join(conditions, " OR ") + " SELECT id")
	if err != nil {
		return ch030DynamicMapExistsAAWorkload{}, fmt.Errorf("parse query: %w", err)
	}
	presentCount := rowCount * presence / 100
	rows := make([]Row, rowCount)
	mapRows := make([]map[string]interface{}, rowCount)
	ids := make([]interface{}, rowCount)
	expectedIDs := make([]int64, 0, rowCount)
	for row := 0; row < rowCount; row++ {
		values := make(map[string]interface{}, pathCount)
		matched := false
		for path := 0; path < pathCount; path++ {
			permuted := (row*1023 + path*313) % rowCount
			if permuted < presentCount {
				values[pathKeys[path]] = nil
				matched = true
			}
		}
		id := int64(row)
		rows[row] = Row{"id": id, "doc": values}
		mapRows[row] = values
		ids[row] = id
		if matched {
			expectedIDs = append(expectedIDs, id)
		}
	}
	column, err := NewColumnarMapColumn(mapRows)
	if err != nil {
		return ch030DynamicMapExistsAAWorkload{}, fmt.Errorf("build map column: %w", err)
	}
	resolver := ch030BenchmarkMapResolver{
		rows: rows,
		batch: ColumnarBatch{
			Columns:    map[string][]interface{}{"id": ids},
			MapColumns: map[string]ColumnarMapColumn{"doc": column},
			Rows:       rowCount,
		},
	}
	return ch030DynamicMapExistsAAWorkload{query: query, resolver: resolver, pathKeys: pathKeys, expectedIDs: expectedIDs, rows: rowCount, presence: presence}, nil
}

func ch030DynamicMapExistsAACheckExpectedRows(result SQLQueryResult, expected []int64) error {
	if len(result.Columns) != 1 || result.Columns[0] != "id" {
		return fmt.Errorf("result columns = %v, want [id]", result.Columns)
	}
	if len(result.Rows) != len(expected) {
		return fmt.Errorf("result row count = %d, want %d", len(result.Rows), len(expected))
	}
	for index, row := range result.Rows {
		id, ok := row["id"].(int64)
		if !ok || id != expected[index] {
			return fmt.Errorf("result row %d id = %v, want %d", index, row["id"], expected[index])
		}
	}
	return nil
}

func ch030DynamicMapExistsAAResultChecksum(result SQLQueryResult) (uint64, error) {
	if len(result.Columns) != 1 || result.Columns[0] != "id" {
		return 0, fmt.Errorf("result columns = %v, want [id]", result.Columns)
	}
	checksum := uint64(1469598103934665603)
	for index, row := range result.Rows {
		id, ok := row["id"].(int64)
		if !ok {
			return 0, fmt.Errorf("result row %d id has type %T, want int64", index, row["id"])
		}
		checksum ^= uint64(id)
		checksum *= 1099511628211
	}
	checksum ^= uint64(len(result.Rows))
	return checksum, nil
}

func ch030DynamicMapExistsAAArm(run func() (SQLQueryResult, error)) (ch030DynamicMapExistsAAArmSample, error) {
	return ch030DynamicMapExistsAAArmFor(run, ch030DynamicMapExistsAAArmDuration, nil)
}

func ch030DynamicMapExistsAAArmFor(run func() (SQLQueryResult, error), duration time.Duration, validate func(SQLQueryResult) error) (ch030DynamicMapExistsAAArmSample, error) {
	if duration <= 0 {
		return ch030DynamicMapExistsAAArmSample{}, fmt.Errorf("arm duration must be positive")
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	started := time.Now()
	var scans uint64
	var lastResult SQLQueryResult
	for time.Since(started) < duration {
		result, err := run()
		if err != nil {
			return ch030DynamicMapExistsAAArmSample{}, err
		}
		lastResult = result
		scans++
	}
	elapsed := time.Since(started)
	runtime.ReadMemStats(&after)
	if scans == 0 {
		return ch030DynamicMapExistsAAArmSample{}, fmt.Errorf("arm completed no scans")
	}
	if validate != nil {
		if err := validate(lastResult); err != nil {
			return ch030DynamicMapExistsAAArmSample{}, fmt.Errorf("validate final arm result: %w", err)
		}
	}
	checksum, err := ch030DynamicMapExistsAAResultChecksum(lastResult)
	if err != nil {
		return ch030DynamicMapExistsAAArmSample{}, err
	}
	return ch030DynamicMapExistsAAArmSample{
		nsPerScan:     float64(elapsed.Nanoseconds()) / float64(scans),
		bytesPerScan:  float64(after.TotalAlloc-before.TotalAlloc) / float64(scans),
		allocsPerScan: float64(after.Mallocs-before.Mallocs) / float64(scans),
		scans:         scans,
		checksum:      checksum,
	}, nil
}

func ch030DynamicMapExistsAAResourcesEqual(a, b ch030DynamicMapExistsAAArmSample) bool {
	// testing reports integer B/op and allocs/op by truncating each per-op quotient.
	return a.scans > 0 && b.scans > 0 &&
		math.Trunc(a.bytesPerScan) == math.Trunc(b.bytesPerScan) &&
		math.Trunc(a.allocsPerScan) == math.Trunc(b.allocsPerScan)
}

func ch030DynamicMapExistsAAValues(samples []ch030DynamicMapExistsAAArmSample, metric func(ch030DynamicMapExistsAAArmSample) float64) []float64 {
	values := make([]float64, len(samples))
	for index, sample := range samples {
		values[index] = metric(sample)
	}
	return values
}

func ch030DynamicMapExistsAASpread(values []float64) float64 {
	if len(values) == 0 {
		return math.Inf(1)
	}
	minimum, maximum := values[0], values[0]
	for _, value := range values[1:] {
		if value < minimum {
			minimum = value
		}
		if value > maximum {
			maximum = value
		}
	}
	if minimum <= 0 || math.IsNaN(minimum) || math.IsNaN(maximum) || math.IsInf(maximum, 0) {
		return math.Inf(1)
	}
	return maximum/minimum - 1
}

func TestCH030DynamicMapExistsAAV3Schedule(t *testing.T) {
	if !reflect.DeepEqual(ch030DynamicMapExistsAAV3RowCounts, []int{10_000}) {
		t.Fatalf("v3 row counts = %v, want [10000]", ch030DynamicMapExistsAAV3RowCounts)
	}
	if ch030DynamicMapExistsAAV3BlockCount != 8 {
		t.Fatalf("v3 block count = %d, want 8", ch030DynamicMapExistsAAV3BlockCount)
	}
	if ch030DynamicMapExistsAAV3ArmDuration != time.Second {
		t.Fatalf("v3 arm duration = %s, want 1s", ch030DynamicMapExistsAAV3ArmDuration)
	}
	want := [][4]byte{
		{'A', 'B', 'B', 'A'},
		{'B', 'A', 'A', 'B'},
		{'A', 'B', 'B', 'A'},
		{'B', 'A', 'A', 'B'},
		{'A', 'B', 'B', 'A'},
		{'B', 'A', 'A', 'B'},
		{'A', 'B', 'B', 'A'},
		{'B', 'A', 'A', 'B'},
	}
	for block, expected := range want {
		if got := ch030DynamicMapExistsAAV3BlockOrder(block); got != expected {
			t.Errorf("block %d order = %q, want %q", block, got, expected)
		}
	}
}

func TestCH030DynamicMapExistsAAV4Schedule(t *testing.T) {
	if !reflect.DeepEqual(ch030DynamicMapExistsAAV4RowCounts, []int{10_000}) {
		t.Fatalf("v4 row counts = %v, want [10000]", ch030DynamicMapExistsAAV4RowCounts)
	}
	if !reflect.DeepEqual(ch030DynamicMapExistsAAPresencePercentages, []int{10, 75}) {
		t.Fatalf("v4 presence percentages = %v, want [10 75]", ch030DynamicMapExistsAAPresencePercentages)
	}
	if !reflect.DeepEqual(ch030DynamicMapExistsAAPathCounts, []int{2, 8, 32}) {
		t.Fatalf("v4 path counts = %v, want [2 8 32]", ch030DynamicMapExistsAAPathCounts)
	}
	if ch030DynamicMapExistsAAV4BlockCount != 8 {
		t.Fatalf("v4 block count = %d, want 8", ch030DynamicMapExistsAAV4BlockCount)
	}
	if ch030DynamicMapExistsAAV4ArmDuration != time.Second {
		t.Fatalf("v4 arm duration = %s, want 1s", ch030DynamicMapExistsAAV4ArmDuration)
	}
	want := [][4]byte{
		{'A', 'B', 'B', 'A'},
		{'B', 'A', 'A', 'B'},
		{'A', 'B', 'B', 'A'},
		{'B', 'A', 'A', 'B'},
		{'A', 'B', 'B', 'A'},
		{'B', 'A', 'A', 'B'},
		{'A', 'B', 'B', 'A'},
		{'B', 'A', 'A', 'B'},
	}
	for block, expected := range want {
		if got := ch030DynamicMapExistsAAV3BlockOrder(block); got != expected {
			t.Errorf("v4 block %d order = %q, want %q", block, got, expected)
		}
	}
}

func ch030DynamicMapExistsAAV3BlockOrder(block int) [4]byte {
	if block%2 == 0 {
		return [4]byte{'A', 'B', 'B', 'A'}
	}
	return [4]byte{'B', 'A', 'A', 'B'}
}

func ch030DynamicMapExistsAAV3BlockMeans(block int, arms [4]ch030DynamicMapExistsAAArmSample) (float64, float64, float64, error) {
	if block < 0 || block >= ch030DynamicMapExistsAAV3BlockCount {
		return 0, 0, 0, fmt.Errorf("block index %d is outside the v3 schedule", block)
	}
	for index, sample := range arms {
		if !ch030DynamicMapExistsAAResourcesEqual(arms[0], sample) {
			return 0, 0, 0, fmt.Errorf("arm %d has different integer-reported resources", index+1)
		}
		if sample.checksum != arms[0].checksum {
			return 0, 0, 0, fmt.Errorf("arm %d has a different result checksum", index+1)
		}
		if sample.nsPerScan <= 0 || math.IsNaN(sample.nsPerScan) || math.IsInf(sample.nsPerScan, 0) {
			return 0, 0, 0, fmt.Errorf("arm %d has invalid ns/op %.4f", index+1, sample.nsPerScan)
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
	return aMean, bMean, aMean / bMean, nil
}

func TestCH030DynamicMapExistsAAV3BlockMeans(t *testing.T) {
	tests := []struct {
		name  string
		block int
		arms  [4]ch030DynamicMapExistsAAArmSample
	}{
		{
			name:  "ABBA",
			block: 0,
			arms: [4]ch030DynamicMapExistsAAArmSample{
				{nsPerScan: 100, bytesPerScan: 1000, allocsPerScan: 10, scans: 10},
				{nsPerScan: 200, bytesPerScan: 1000, allocsPerScan: 10, scans: 10},
				{nsPerScan: 220, bytesPerScan: 1000, allocsPerScan: 10, scans: 10},
				{nsPerScan: 120, bytesPerScan: 1000, allocsPerScan: 10, scans: 10},
			},
		},
		{
			name:  "BAAB",
			block: 1,
			arms: [4]ch030DynamicMapExistsAAArmSample{
				{nsPerScan: 200, bytesPerScan: 1000, allocsPerScan: 10, scans: 10},
				{nsPerScan: 100, bytesPerScan: 1000, allocsPerScan: 10, scans: 10},
				{nsPerScan: 120, bytesPerScan: 1000, allocsPerScan: 10, scans: 10},
				{nsPerScan: 220, bytesPerScan: 1000, allocsPerScan: 10, scans: 10},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			aMean, bMean, ratio, err := ch030DynamicMapExistsAAV3BlockMeans(test.block, test.arms)
			if err != nil {
				t.Fatalf("block means: %v", err)
			}
			if aMean != 110 || bMean != 210 || math.Abs(ratio-110.0/210.0) > 1e-12 {
				t.Fatalf("block means = A %.2f, B %.2f, ratio %.12f; want A 110, B 210, ratio %.12f", aMean, bMean, ratio, 110.0/210.0)
			}
		})
	}

	unequalResources := tests[0].arms
	unequalResources[2].bytesPerScan++
	if _, _, _, err := ch030DynamicMapExistsAAV3BlockMeans(0, unequalResources); err == nil {
		t.Fatal("block means accepted unequal integer-reported resources")
	}
}

func TestCH030DynamicMapExistsAAHostCPULimitUsesRunnerValue(t *testing.T) {
	t.Setenv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT", "32")

	got, err := ch030DynamicMapExistsAAHostCPULimit()
	if err != nil {
		t.Fatalf("read pre-pin host CPU limit: %v", err)
	}
	if got != ch030DynamicMapExistsAACPUCount {
		t.Fatalf("pre-pin host CPU limit = %d, want %d", got, ch030DynamicMapExistsAACPUCount)
	}
	if runtime.NumCPU() != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatalf("test runner was not pinned to one process CPU (runtime.NumCPU=%d GOMAXPROCS=%d)", runtime.NumCPU(), runtime.GOMAXPROCS(0))
	}
	t.Logf("FTS011_HOST_CPU_LIMIT pre_pin=%d runtime_num_cpu=%d", got, runtime.NumCPU())
}

func TestCH030DynamicMapExistsAAHostCPULimitRejectsInvalidRunnerValue(t *testing.T) {
	for _, value := range []string{"", "not-a-number", "0", "-1"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT", value)
			if got, err := ch030DynamicMapExistsAAHostCPULimit(); err == nil {
				t.Fatalf("invalid pre-pin host CPU limit %q accepted as %d", value, got)
			}
		})
	}
}
