package hatSql

import (
	"fmt"
	"math"
	"os"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

const ch048NumericORAAIterations = 12
const ch048NumericORAAArmDuration = time.Second

func TestCH048CrossFieldNumericORAASetup(t *testing.T) {
	if os.Getenv("HATRIE_CH048_NUMERIC_OR_AA_SETUP") != "1" {
		t.Skip("run only through the focused CH-048 A/A setup target")
	}

	batch := newCH048NumericORAAData(20_000)
	for _, fields := range []int{2, 4, 8} {
		for _, target := range []float64{0.02, 0.20, 0.75} {
			name := fmt.Sprintf("%d_fields_%.0f_percent", fields, target*100)
			t.Run(name, func(t *testing.T) {
				query, actual, err := ch048NumericORAAQuery(batch, fields, target)
				if err != nil {
					t.Fatalf("build workload: %v", err)
				}
				if query == nil {
					t.Fatal("query is nil")
				}
				tolerance := 0.02
				if target < 0.05 {
					tolerance = 0.005
				} else if target < 0.5 {
					tolerance = 0.01
				}
				if math.Abs(actual-target) > tolerance {
					t.Fatalf("actual selectivity %.4f is outside %.3f tolerance for target %.3f", actual, tolerance, target)
				}

				columnarMatcher := sqlColumnarQueryRowsMatcher(query, batch, nil)
				want := make([]int, 0)
				for row := 0; row < batch.Rows; row++ {
					keep, err := columnarMatcher(row)
					if err != nil {
						t.Fatalf("columnar matcher row %d: %v", row, err)
					}
					if keep {
						want = append(want, row)
					}
				}
				got, err := ch048NumericORGeneralScan(query, batch)
				if err != nil {
					t.Fatalf("general evaluator: %v", err)
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("general evaluator and columnar matcher differ: got %d rows, want %d", len(got), len(want))
				}
			})
		}
	}
}

type ch048NumericORAAWorkload struct {
	fields int
	target float64
	actual float64
	query  *sqlQuery
	batch  ColumnarBatch
}

type ch048NumericORAAArmSample struct {
	nsPerScan     float64
	bytesPerScan  float64
	allocsPerScan float64
	scans         uint64
	matches       []int
}

func TestCH048CrossFieldNumericORUnchangedSourceAA(t *testing.T) {
	if os.Getenv("HATRIE_CH048_NUMERIC_OR_AA_RUN") != "1" {
		t.Skip("unchanged-source A/A schedule is closed; register a materially revised schedule before running")
	}
	if !ch048NumericORAAHostEligible(t) {
		return
	}

	batch := newCH048NumericORAAData(20_000)
	workloads := make([]ch048NumericORAAWorkload, 0, 9)
	for _, fields := range []int{2, 4, 8} {
		for _, target := range []float64{0.02, 0.20, 0.75} {
			query, actual, err := ch048NumericORAAQuery(batch, fields, target)
			if err != nil {
				t.Fatalf("build %d-field %.0f%% workload: %v", fields, target*100, err)
			}
			tolerance := 0.02
			if target < 0.05 {
				tolerance = 0.005
			} else if target < 0.5 {
				tolerance = 0.01
			}
			if math.Abs(actual-target) > tolerance {
				t.Fatalf("%d-field target %.3f selectivity = %.4f, outside %.3f tolerance", fields, target, actual, tolerance)
			}
			workloads = append(workloads, ch048NumericORAAWorkload{
				fields: fields,
				target: target,
				actual: actual,
				query:  query,
				batch:  batch,
			})
		}
	}

	if !ch048NumericORAAHostEligible(t) {
		return
	}
	t.Logf("schedule pairs=%d arm_duration=%s gomaxprocs=1 cpu=1 workloads=%d", ch048NumericORAAIterations, ch048NumericORAAArmDuration, len(workloads))

	for _, workload := range workloads {
		name := fmt.Sprintf("%d_fields_%.0f_percent", workload.fields, workload.target*100)
		t.Run(name, func(t *testing.T) {
			baseline := func() ([]int, error) {
				return ch048NumericORGeneralScan(workload.query, workload.batch)
			}
			a := make([]ch048NumericORAAArmSample, ch048NumericORAAIterations)
			b := make([]ch048NumericORAAArmSample, ch048NumericORAAIterations)
			for pair := 0; pair < ch048NumericORAAIterations; pair++ {
				var err error
				if pair%2 == 0 {
					a[pair], err = ch048NumericORAAArm(baseline)
					if err == nil {
						b[pair], err = ch048NumericORAAArm(baseline)
					}
				} else {
					b[pair], err = ch048NumericORAAArm(baseline)
					if err == nil {
						a[pair], err = ch048NumericORAAArm(baseline)
					}
				}
				if err != nil {
					t.Fatalf("pair %d general evaluator: %v", pair, err)
				}
				if !reflect.DeepEqual(a[pair].matches, b[pair].matches) {
					t.Fatalf("pair %d A/B outputs differ (%d rows, %d rows)", pair, len(a[pair].matches), len(b[pair].matches))
				}
			}

			aNS := ch048NumericORAAMetric(a, func(sample ch048NumericORAAArmSample) float64 { return sample.nsPerScan })
			bNS := ch048NumericORAAMetric(b, func(sample ch048NumericORAAArmSample) float64 { return sample.nsPerScan })
			ratioNS := ch048NumericORAARatios(aNS, bNS)
			aBytes := ch048NumericORAAMetric(a, func(sample ch048NumericORAAArmSample) float64 { return sample.bytesPerScan })
			bBytes := ch048NumericORAAMetric(b, func(sample ch048NumericORAAArmSample) float64 { return sample.bytesPerScan })
			ratioBytes := ch048NumericORAARatios(aBytes, bBytes)
			aAllocs := ch048NumericORAAMetric(a, func(sample ch048NumericORAAArmSample) float64 { return sample.allocsPerScan })
			bAllocs := ch048NumericORAAMetric(b, func(sample ch048NumericORAAArmSample) float64 { return sample.allocsPerScan })
			ratioAllocs := ch048NumericORAARatios(aAllocs, bAllocs)

			t.Logf("fields=%d target_selectivity=%.4f actual_selectivity=%.4f matched_rows=%d", workload.fields, workload.target, workload.actual, len(a[len(a)-1].matches))
			t.Logf("ns_per_scan A=%v B=%v ratio=%v medians=%.2f/%.2f spreads=%.4f/%.4f/%.4f", aNS, bNS, ratioNS, ch048NumericORAAMedian(aNS), ch048NumericORAAMedian(bNS), ch048NumericORAASpread(aNS), ch048NumericORAASpread(bNS), ch048NumericORAASpread(ratioNS))
			t.Logf("bytes_per_scan A=%v B=%v ratio=%v spreads=%.4f/%.4f/%.4f", aBytes, bBytes, ratioBytes, ch048NumericORAASpread(aBytes), ch048NumericORAASpread(bBytes), ch048NumericORAASpread(ratioBytes))
			t.Logf("allocs_per_scan A=%v B=%v ratio=%v spreads=%.4f/%.4f/%.4f", aAllocs, bAllocs, ratioAllocs, ch048NumericORAASpread(aAllocs), ch048NumericORAASpread(bAllocs), ch048NumericORAASpread(ratioAllocs))

			for _, gate := range []struct {
				name   string
				spread float64
			}{
				{name: "A timing", spread: ch048NumericORAASpread(aNS)},
				{name: "B timing", spread: ch048NumericORAASpread(bNS)},
				{name: "paired timing ratio", spread: ch048NumericORAASpread(ratioNS)},
				{name: "A bytes", spread: ch048NumericORAASpread(aBytes)},
				{name: "B bytes", spread: ch048NumericORAASpread(bBytes)},
				{name: "paired bytes ratio", spread: ch048NumericORAASpread(ratioBytes)},
				{name: "A allocations", spread: ch048NumericORAASpread(aAllocs)},
				{name: "B allocations", spread: ch048NumericORAASpread(bAllocs)},
				{name: "paired allocation ratio", spread: ch048NumericORAASpread(ratioAllocs)},
			} {
				if gate.spread > 0.05 {
					t.Errorf("%s max/min spread %.4f exceeds 0.05; close A/A before candidate timing", gate.name, gate.spread)
				}
			}
		})
	}
}

func ch048NumericORAAHostEligible(t *testing.T) bool {
	t.Helper()
	data, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		t.Fatalf("read /proc/loadavg: %v", err)
	}
	fields := strings.Fields(string(data))
	if len(fields) < 4 {
		t.Fatalf("unexpected /proc/loadavg format: %q", string(data))
	}
	load1, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		t.Fatalf("parse one-minute load average: %v", err)
	}
	runnableParts := strings.Split(fields[3], "/")
	if len(runnableParts) != 2 {
		t.Fatalf("unexpected runnable count in /proc/loadavg: %q", fields[3])
	}
	runnable, err := strconv.Atoi(runnableParts[0])
	if err != nil {
		t.Fatalf("parse runnable count: %v", err)
	}
	logicalCPUs := runtime.NumCPU()
	eligible := load1 <= float64(logicalCPUs) && runnable <= logicalCPUs
	t.Logf("host_gate load1=%.2f runnable=%d logical_cpus=%d eligible=%t", load1, runnable, logicalCPUs, eligible)
	if !eligible {
		t.Skipf("host gate ineligible: load1 %.2f or runnable %d exceeds logical CPUs %d; no timing started", load1, runnable, logicalCPUs)
	}
	return true
}

func newCH048NumericORAAData(rows int) ColumnarBatch {
	columns := map[string][]interface{}{"id": make([]interface{}, rows)}
	for row := range columns["id"] {
		columns["id"][row] = int64(row)
	}
	for field := 0; field < 8; field++ {
		values := make([]interface{}, rows)
		for row := range values {
			if (row+field*17)%1009 == 0 {
				values[row] = nil
				continue
			}
			raw := ch048NumericORAAMix(uint64(row+1) + uint64(field+1)*0x9e3779b97f4a7c15)
			if field%2 == 0 {
				values[row] = int64(raw%2_000_003) - 1_000_001
			} else {
				values[row] = float64(raw%2_000_003)/1000 - 1000.001
			}
		}
		if field == 1 && rows > 65 {
			values[41] = math.NaN()
			values[65] = math.Copysign(0, -1)
		}
		if field == 3 && rows > 97 {
			values[73] = math.Inf(1)
			values[97] = math.Inf(-1)
		}
		columns[fmt.Sprintf("n%d", field)] = values
	}
	batch := ColumnarBatch{Columns: columns, Rows: rows}
	batch.PackNumericColumns()
	return batch
}

func ch048NumericORAAMix(value uint64) uint64 {
	value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9
	value = (value ^ (value >> 27)) * 0x94d049bb133111eb
	return value ^ (value >> 31)
}

func ch048NumericORAAQuery(batch ColumnarBatch, fieldCount int, targetSelectivity float64) (*sqlQuery, float64, error) {
	fieldValues := make([][]float64, fieldCount)
	for field := 0; field < fieldCount; field++ {
		fieldName := fmt.Sprintf("n%d", field)
		column, ok := batch.NumericColumns[fieldName]
		if !ok || column.RowCount() != batch.Rows {
			return nil, 0, fmt.Errorf("packed numeric column %s is missing or malformed", fieldName)
		}
		values := make([]float64, 0, batch.Rows)
		for row := 0; row < batch.Rows; row++ {
			value, valid := column.Value(row)
			if !valid {
				return nil, 0, fmt.Errorf("packed numeric column %s row %d is malformed", fieldName, row)
			}
			number, ok := sqlNumber(value)
			if ok && !math.IsNaN(number) && !math.IsInf(number, 0) {
				values = append(values, number)
			}
		}
		if len(values) == 0 {
			return nil, 0, fmt.Errorf("packed numeric column %s has no finite values", fieldName)
		}
		sort.Float64s(values)
		fieldValues[field] = values
	}

	build := func(quantile float64) (*sqlQuery, float64, error) {
		clauses := make([]string, fieldCount)
		for field, values := range fieldValues {
			index := int(quantile * float64(len(values)))
			var threshold float64
			switch {
			case index <= 0:
				threshold = math.Nextafter(values[0], math.Inf(-1))
			case index >= len(values):
				threshold = math.Nextafter(values[len(values)-1], math.Inf(1))
			default:
				threshold = values[index-1] + (values[index]-values[index-1])/2
			}
			clauses[field] = fmt.Sprintf("src.n%d < %s", field, strconv.FormatFloat(threshold, 'g', -1, 64))
		}
		queryText := fmt.Sprintf("FROM CACHE('events') AS src WHERE (%s) SELECT src.id", strings.Join(clauses, " OR "))
		query, err := parseSQLQueryParameters(queryText, nil)
		if err != nil {
			return nil, 0, err
		}
		matcher := sqlColumnarQueryRowsMatcher(query, batch, nil)
		matched := 0
		for row := 0; row < batch.Rows; row++ {
			keep, err := matcher(row)
			if err != nil {
				return nil, 0, err
			}
			if keep {
				matched++
			}
		}
		return query, float64(matched) / float64(batch.Rows), nil
	}

	low, high := 0.0, 1.0
	bestDistance := math.Inf(1)
	var bestQuery *sqlQuery
	var bestSelectivity float64
	for iteration := 0; iteration < 32; iteration++ {
		quantile := (low + high) / 2
		query, actual, err := build(quantile)
		if err != nil {
			return nil, 0, err
		}
		distance := math.Abs(actual - targetSelectivity)
		if distance < bestDistance {
			bestQuery, bestSelectivity, bestDistance = query, actual, distance
		}
		if distance < 1/float64(batch.Rows) {
			break
		}
		if actual < targetSelectivity {
			low = quantile
		} else {
			high = quantile
		}
	}
	return bestQuery, bestSelectivity, nil
}

func ch048NumericORGeneralScan(query *sqlQuery, batch ColumnarBatch) ([]int, error) {
	rows := make([]sqlExecRow, batch.Rows)
	for row := 0; row < batch.Rows; row++ {
		rows[row] = newSQLColumnarSourceExecRow(query.from.alias, &batch, row)
	}
	values, err := evalSQLExprBatch(query.where, rows, nil)
	if err != nil {
		return nil, err
	}
	matches := make([]int, 0, batch.Rows)
	for row, value := range values {
		if err := sqlExpressionError(value); err != nil {
			return nil, err
		}
		if sqlTruthy(value) {
			matches = append(matches, row)
		}
	}
	return matches, nil
}

func ch048NumericORAAArm(run func() ([]int, error)) (ch048NumericORAAArmSample, error) {
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	started := time.Now()
	deadline := started.Add(ch048NumericORAAArmDuration)
	var scans uint64
	var matches []int
	for time.Now().Before(deadline) {
		result, err := run()
		if err != nil {
			return ch048NumericORAAArmSample{}, err
		}
		matches = result
		scans++
	}
	elapsed := time.Since(started)
	runtime.ReadMemStats(&after)
	if scans == 0 {
		return ch048NumericORAAArmSample{}, fmt.Errorf("timed arm completed no scans")
	}
	return ch048NumericORAAArmSample{
		nsPerScan:     float64(elapsed.Nanoseconds()) / float64(scans),
		bytesPerScan:  float64(after.TotalAlloc-before.TotalAlloc) / float64(scans),
		allocsPerScan: float64(after.Mallocs-before.Mallocs) / float64(scans),
		scans:         scans,
		matches:       matches,
	}, nil
}

func ch048NumericORAAMetric(samples []ch048NumericORAAArmSample, value func(ch048NumericORAAArmSample) float64) []float64 {
	metrics := make([]float64, len(samples))
	for index, sample := range samples {
		metrics[index] = value(sample)
	}
	return metrics
}

func ch048NumericORAARatios(a, b []float64) []float64 {
	ratios := make([]float64, len(a))
	for index := range a {
		ratios[index] = a[index] / b[index]
	}
	return ratios
}

func ch048NumericORAAMedian(values []float64) float64 {
	ordered := append([]float64(nil), values...)
	sort.Float64s(ordered)
	middle := len(ordered) / 2
	if len(ordered)%2 == 0 {
		return (ordered[middle-1] + ordered[middle]) / 2
	}
	return ordered[middle]
}

func ch048NumericORAASpread(values []float64) float64 {
	minimum, maximum := math.Inf(1), math.Inf(-1)
	for _, value := range values {
		if value < minimum {
			minimum = value
		}
		if value > maximum {
			maximum = value
		}
	}
	if minimum <= 0 || math.IsInf(minimum, 0) {
		return math.Inf(1)
	}
	return maximum/minimum - 1
}
