package hatCache

import (
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"hatrie_cache/hat/hatDataStructure"
)

const sqlBitmapStringDictionaryBuildAllocationBudget = 512

var (
	sqlBitmapStringDictionaryBuildSink  *sqlJSONBitmapIndex
	sqlBitmapStringDictionaryLookupSink []SQLRow
)

func TestSQLJSONBitmapStringDictionaryBuildAllocationBudget(t *testing.T) {
	rows := sqlBitmapStringDictionaryRows(4096, 4)
	source := sqlJSONSource{raw: "sql-bitmap-string-dictionary-allocation-fixture", generation: 1}
	var retained *sqlJSONBitmapIndex
	var buildErr error
	allocations := testing.AllocsPerRun(5, func() {
		index := &sqlJSONBitmapIndex{}
		buildErr = refreshSQLJSONBitmapIndexSourceRows(index, "state", source, rows)
		retained = index
	})
	if buildErr != nil {
		t.Fatalf("refreshSQLJSONBitmapIndexSourceRows() error = %v", buildErr)
	}
	runtime.KeepAlive(retained)
	if allocations > sqlBitmapStringDictionaryBuildAllocationBudget {
		t.Fatalf("string bitmap build allocations = %.0f; budget = %d for %d rows and 4 distinct strings", allocations, sqlBitmapStringDictionaryBuildAllocationBudget, len(rows))
	}
}

func TestSQLJSONBitmapStringDictionaryContracts(t *testing.T) {
	trie := newTestTrie(t)
	trie.UpsertString("jobs", "[{\"id\":1,\"state\":\"queued\",\"team\":\"core\"},{\"id\":2,\"state\":\"running\",\"team\":\"edge\"},{\"id\":3,\"state\":\"queued\",\"team\":\"edge\"},{\"id\":4,\"state\":null,\"team\":\"core\"},{\"id\":5,\"team\":\"edge\"},{\"id\":6,\"state\":\"\",\"team\":\"core\"},{\"id\":7,\"state\":7,\"team\":\"edge\"},{\"id\":8,\"state\":\"queued\",\"team\":\"core\"}]")
	if err := trie.CreateSQLJSONBitmapIndex("jobs", "state"); err != nil {
		t.Fatalf("CreateSQLJSONBitmapIndex(state): %v", err)
	}
	if err := trie.CreateSQLJSONBitmapIndex("jobs", "team"); err != nil {
		t.Fatalf("CreateSQLJSONBitmapIndex(team): %v", err)
	}

	queued, available, err := trie.ResolveSQLIndexedSource("CACHE", "jobs", "state", "queued")
	if err != nil || !available {
		t.Fatalf("queued lookup available/error = %t/%v", available, err)
	}
	if got, want := sqlBitmapStringDictionaryRowIDs(queued), []int{1, 3, 8}; !reflect.DeepEqual(got, want) {
		t.Fatalf("queued row IDs = %v, want %v", got, want)
	}
	queued[0]["id"] = float64(999)
	queuedAgain, available, err := trie.ResolveSQLIndexedSource("CACHE", "jobs", "state", "queued")
	if err != nil || !available {
		t.Fatalf("queued ownership lookup available/error = %t/%v", available, err)
	}
	if got, want := sqlBitmapStringDictionaryRowIDs(queuedAgain), []int{1, 3, 8}; !reflect.DeepEqual(got, want) {
		t.Fatalf("mutating returned rows changed index results: got %v, want %v", got, want)
	}

	empty, available, err := trie.ResolveSQLIndexedSource("CACHE", "jobs", "state", "")
	if err != nil || !available {
		t.Fatalf("empty-string lookup available/error = %t/%v", available, err)
	}
	if got, want := sqlBitmapStringDictionaryRowIDs(empty), []int{6}; !reflect.DeepEqual(got, want) {
		t.Fatalf("empty-string row IDs = %v, want %v", got, want)
	}
	numeric, available, err := trie.ResolveSQLIndexedSource("CACHE", "jobs", "state", float64(7))
	if err != nil || !available {
		t.Fatalf("mixed-type lookup available/error = %t/%v", available, err)
	}
	if got, want := sqlBitmapStringDictionaryRowIDs(numeric), []int{7}; !reflect.DeepEqual(got, want) {
		t.Fatalf("numeric row IDs = %v, want %v", got, want)
	}

	andRows, available, err := trie.ResolveSQLSecondaryIndexedSource("CACHE", "jobs", "AND", []string{"state", "team"}, []interface{}{"queued", "edge"})
	if err != nil || !available {
		t.Fatalf("secondary AND available/error = %t/%v", available, err)
	}
	if got, want := sqlBitmapStringDictionaryRowIDs(andRows), []int{3}; !reflect.DeepEqual(got, want) {
		t.Fatalf("secondary AND row IDs = %v, want %v", got, want)
	}
	orRows, available, err := trie.ResolveSQLSecondaryIndexedSource("CACHE", "jobs", "OR", []string{"state", "team"}, []interface{}{"queued", "edge"})
	if err != nil || !available {
		t.Fatalf("secondary OR available/error = %t/%v", available, err)
	}
	if got, want := sqlBitmapStringDictionaryRowIDs(orRows), []int{1, 2, 3, 5, 7, 8}; !reflect.DeepEqual(got, want) {
		t.Fatalf("secondary OR row IDs = %v, want %v", got, want)
	}

	count, exact, available, err := trie.SQLJSONIndexValueEstimate("jobs", "state", "queued")
	if err != nil || !available || !exact || count != 3 {
		t.Fatalf("SQLJSONIndexValueEstimate() = %d, %t, %t, %v; want 3/true/true/nil", count, exact, available, err)
	}
	health, ok, err := trie.SQLJSONBitmapIndexHealth("jobs", "state")
	if err != nil || !ok {
		t.Fatalf("SQLJSONBitmapIndexHealth() ok/error = %t/%v", ok, err)
	}
	if health.Rows != 8 || health.NullRows != 2 || health.IndexedRows != 6 || health.DistinctKeys != 4 || health.EncodedBytes == 0 || !health.Current {
		t.Fatalf("bitmap health = %#v", health)
	}

	trie.UpsertString("jobs", "[{\"id\":9,\"state\":\"queued\",\"team\":\"edge\"},{\"id\":10,\"state\":\"running\",\"team\":\"core\"}]")
	refreshed, available, err := trie.ResolveSQLIndexedSource("CACHE", "jobs", "state", "queued")
	if err != nil || !available {
		t.Fatalf("refreshed lookup available/error = %t/%v", available, err)
	}
	if got, want := sqlBitmapStringDictionaryRowIDs(refreshed), []int{9}; !reflect.DeepEqual(got, want) {
		t.Fatalf("refreshed row IDs = %v, want %v", got, want)
	}
}

func TestSQLJSONBitmapStringDictionaryRetainedHeap(t *testing.T) {
	for _, distinct := range []int{2, 8, 64, 1024} {
		rows := sqlBitmapStringDictionaryRows(4096, distinct)
		source := sqlJSONSource{raw: "sql-bitmap-string-dictionary-retained-fixture", generation: 1}
		measurements := make([]uint64, 0, 5)
		for sample := 0; sample < 5; sample++ {
			runtime.GC()
			var before runtime.MemStats
			runtime.ReadMemStats(&before)
			indexes := make([]*sqlJSONBitmapIndex, 32)
			for indexNumber := range indexes {
				index := &sqlJSONBitmapIndex{}
				if err := refreshSQLJSONBitmapIndexSourceRows(index, "state", source, rows); err != nil {
					t.Fatalf("refresh index %d for %d distinct values: %v", indexNumber, distinct, err)
				}
				indexes[indexNumber] = index
			}
			runtime.GC()
			var after runtime.MemStats
			runtime.ReadMemStats(&after)
			if after.HeapAlloc >= before.HeapAlloc {
				measurements = append(measurements, after.HeapAlloc-before.HeapAlloc)
			} else {
				measurements = append(measurements, 0)
			}
			runtime.KeepAlive(indexes)
			indexes = nil
		}
		sort.Slice(measurements, func(i, j int) bool { return measurements[i] < measurements[j] })
		t.Logf("distinct=%d retained_heap_bytes_per_index=%d samples=%v", distinct, measurements[len(measurements)/2]/32, measurements)
	}
}

func TestSQLJSONBitmapStringDictionaryPairedMetricSpreads(t *testing.T) {
	baseline := []sqlBitmapStringDictionaryPairSample{
		{nanosecondsPerOp: 100},
		{nanosecondsPerOp: 200},
	}
	current := []sqlBitmapStringDictionaryPairSample{
		{nanosecondsPerOp: 110},
		{nanosecondsPerOp: 240},
	}
	if got := sqlBitmapStringDictionaryLatencySpread(baseline); got != 100 {
		t.Fatalf("baseline latency spread = %.2f, want 100", got)
	}
	if got := sqlBitmapStringDictionaryLatencySpread(current); got < 118.18 || got > 118.19 {
		t.Fatalf("current latency spread = %.2f, want 118.18", got)
	}
	if got := sqlBitmapStringDictionaryPairedLatencyRatioSpread(baseline, current); got < 9.09 || got > 9.10 {
		t.Fatalf("paired latency-ratio spread = %.2f, want 9.09", got)
	}
	formatted := sqlBitmapStringDictionaryFormatSample(sqlBitmapStringDictionaryPairSample{
		nanosecondsPerOp: 123.45,
		bytesPerOp:       678.91,
		allocationsPerOp: 2.34,
	})
	if formatted != "123.5/678.9/2.3" {
		t.Fatalf("formatted sample = %q, want %q", formatted, "123.5/678.9/2.3")
	}
}

func BenchmarkSQLJSONBitmapStringDictionaryBuild(b *testing.B) {
	for _, distinct := range []int{2, 8, 64, 1024} {
		b.Run("distinct_"+strconv.Itoa(distinct), func(b *testing.B) {
			rows := sqlBitmapStringDictionaryRows(16384, distinct)
			source := sqlJSONSource{raw: "sql-bitmap-string-dictionary-build-benchmark", generation: 1}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				index := &sqlJSONBitmapIndex{}
				if err := refreshSQLJSONBitmapIndexSourceRows(index, "state", source, rows); err != nil {
					b.Fatal(err)
				}
				sqlBitmapStringDictionaryBuildSink = index
			}
		})
	}
}

func BenchmarkSQLJSONBitmapStringDictionaryLookup(b *testing.B) {
	for _, distinct := range []int{8, 1024} {
		b.Run("distinct_"+strconv.Itoa(distinct), func(b *testing.B) {
			trie := sqlBitmapStringDictionaryBenchmarkTrie(b, distinct)
			if rows, available, err := trie.ResolveSQLIndexedSource("CACHE", "events", "state", "state-0"); err != nil || !available || len(rows) == 0 {
				b.Fatalf("warm lookup available/rows/error = %t/%d/%v", available, len(rows), err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				rows, available, err := trie.ResolveSQLIndexedSource("CACHE", "events", "state", "state-0")
				if err != nil || !available || len(rows) == 0 {
					b.Fatalf("lookup available/rows/error = %t/%d/%v", available, len(rows), err)
				}
				sqlBitmapStringDictionaryLookupSink = rows
			}
		})
	}
}

func BenchmarkSQLJSONBitmapStringDictionaryPublicQuery(b *testing.B) {
	for _, distinct := range []int{8, 1024} {
		b.Run("distinct_"+strconv.Itoa(distinct), func(b *testing.B) {
			trie := sqlBitmapStringDictionaryBenchmarkTrie(b, distinct)
			query := "FROM CACHE('events') AS event WHERE event.state = 'state-0' SELECT event.id"
			if result, err := ExecuteSQLQuery(query, trie); err != nil || len(result.Rows) == 0 {
				b.Fatalf("warm public query rows/error = %d/%v", len(result.Rows), err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				result, err := ExecuteSQLQuery(query, trie)
				if err != nil || len(result.Rows) == 0 {
					b.Fatalf("public query rows/error = %d/%v", len(result.Rows), err)
				}
				sqlBitmapStringDictionaryLookupSink = result.Rows
			}
		})
	}
}

func sqlBitmapStringDictionaryRows(rows, distinct int) []SQLRow {
	labels := make([]string, distinct)
	for value := range labels {
		labels[value] = "state-" + strconv.Itoa(value)
	}
	result := make([]SQLRow, rows)
	for row := range result {
		value := labels[row%distinct]
		result[row] = SQLRow{"id": float64(row), "state": string([]byte(value))}
	}
	return result
}

func sqlBitmapStringDictionaryBenchmarkTrie(b testing.TB, distinct int) *HatTrie {
	b.Helper()
	trie := CreateHatTrie()
	b.Cleanup(trie.Destroy)
	trie.UpsertString("events", sqlBitmapStringDictionaryJSON(16384, distinct))
	if err := trie.CreateSQLJSONBitmapIndex("events", "state"); err != nil {
		b.Fatal(err)
	}
	return trie
}

type sqlBitmapStringDictionaryPairSample struct {
	nanosecondsPerOp float64
	bytesPerOp       float64
	allocationsPerOp float64
}

func BenchmarkSQLJSONBitmapStringDictionaryPaired(b *testing.B) {
	if b.N != 1 {
		b.Fatalf("paired comparison requires -benchtime=1x, got N=%d", b.N)
	}
	const sampleDuration = 200 * time.Millisecond
	var pairedReports []string
	for _, distinct := range []int{2, 8, 64, 1024} {
		rows := sqlBitmapStringDictionaryRows(16384, distinct)
		source := sqlJSONSource{raw: "sql-bitmap-string-dictionary-paired-build", generation: 1}
		baselineBuild := func() {
			sqlBitmapStringDictionaryBuildSink = sqlBitmapStringDictionaryLegacyIndex(b, "state", source, rows)
		}
		candidateBuild := func() {
			index := &sqlJSONBitmapIndex{}
			if err := refreshSQLJSONBitmapIndexSourceRows(index, "state", source, rows); err != nil {
				b.Fatalf("candidate build for %d distinct values: %v", distinct, err)
			}
			sqlBitmapStringDictionaryBuildSink = index
		}
		sqlBitmapStringDictionaryRunPairs(b, &pairedReports, "build/distinct_"+strconv.Itoa(distinct), sampleDuration, nil, baselineBuild, nil, candidateBuild)
	}

	for _, distinct := range []int{8, 1024} {
		trie := sqlBitmapStringDictionaryBenchmarkTrie(b, distinct)
		source, err := trie.sqlJSONSource("events")
		if err != nil {
			b.Fatal(err)
		}
		rows, err := sqlJSONRowsString("events", source.raw)
		if err != nil {
			b.Fatal(err)
		}
		baseline := sqlBitmapStringDictionaryLegacyIndex(b, "state", source, rows)
		candidate := &sqlJSONBitmapIndex{}
		if err := refreshSQLJSONBitmapIndexSourceRows(candidate, "state", source, rows); err != nil {
			b.Fatal(err)
		}
		baselineSetup := func() { sqlBitmapStringDictionaryInstallIndex(trie, "state", baseline) }
		candidateSetup := func() { sqlBitmapStringDictionaryInstallIndex(trie, "state", candidate) }
		lookup := func() {
			result, available, err := trie.ResolveSQLIndexedSource("CACHE", "events", "state", "state-0")
			if err != nil || !available || len(result) == 0 {
				b.Fatalf("paired lookup failed: available=%v rows=%d err=%v", available, len(result), err)
			}
			sqlBitmapStringDictionaryLookupSink = result
		}
		baselineSetup()
		lookup()
		candidateSetup()
		lookup()
		sqlBitmapStringDictionaryRunPairs(b, &pairedReports, "lookup/distinct_"+strconv.Itoa(distinct), sampleDuration, baselineSetup, lookup, candidateSetup, lookup)

		query := "FROM CACHE('events') AS event WHERE event.state = 'state-0' SELECT event.id"
		publicQuery := func() {
			result, err := ExecuteSQLQuery(query, trie)
			if err != nil || len(result.Rows) == 0 {
				b.Fatalf("paired public query failed: rows=%d err=%v", len(result.Rows), err)
			}
			sqlBitmapStringDictionaryLookupSink = result.Rows
		}
		sqlBitmapStringDictionaryRunPairs(b, &pairedReports, "public_query/distinct_"+strconv.Itoa(distinct), sampleDuration, baselineSetup, publicQuery, candidateSetup, publicQuery)
	}

	trie := CreateHatTrie()
	b.Cleanup(trie.Destroy)
	trie.UpsertString("events", sqlBitmapStringDictionaryCH060Data(100_000))
	for _, field := range []string{"state", "team"} {
		if err := trie.CreateSQLJSONBitmapIndex("events", field); err != nil {
			b.Fatal(err)
		}
	}
	source, err := trie.sqlJSONSource("events")
	if err != nil {
		b.Fatal(err)
	}
	rows, err := sqlJSONRowsString("events", source.raw)
	if err != nil {
		b.Fatal(err)
	}
	baselineIndexes := make(map[string]*sqlJSONBitmapIndex, 2)
	candidateIndexes := make(map[string]*sqlJSONBitmapIndex, 2)
	for _, field := range []string{"state", "team"} {
		baselineIndexes[field] = sqlBitmapStringDictionaryLegacyIndex(b, field, source, rows)
		candidateIndexes[field] = &sqlJSONBitmapIndex{}
		if err := refreshSQLJSONBitmapIndexSourceRows(candidateIndexes[field], field, source, rows); err != nil {
			b.Fatal(err)
		}
	}
	installIndexes := func(indexes map[string]*sqlJSONBitmapIndex) {
		trie.sqlIndexMu.Lock()
		for field, index := range indexes {
			trie.sqlJSONBitmapIndexes["events"][field] = index
		}
		trie.sqlIndexMu.Unlock()
	}
	for _, operation := range []string{"AND", "OR"} {
		baselineSetup := func() { installIndexes(baselineIndexes) }
		candidateSetup := func() { installIndexes(candidateIndexes) }
		query := func() {
			result, available, err := trie.ResolveSQLSecondaryIndexedSource("CACHE", "events", operation, []string{"state", "team"}, []interface{}{"ready", "edge"})
			if err != nil || !available || len(result) == 0 {
				b.Fatalf("paired %s query failed: available=%v rows=%d err=%v", operation, available, len(result), err)
			}
			sqlBitmapStringDictionaryLookupSink = result
		}
		baselineSetup()
		query()
		candidateSetup()
		query()
		sqlBitmapStringDictionaryRunPairs(b, &pairedReports, "CH060_"+operation, sampleDuration, baselineSetup, query, candidateSetup, query)
	}
	b.Logf("paired-results %s", strings.Join(pairedReports, " | "))
}

func sqlBitmapStringDictionaryLegacyIndex(t testing.TB, field string, source sqlJSONSource, rows []SQLRow) *sqlJSONBitmapIndex {
	t.Helper()
	index := &sqlJSONBitmapIndex{
		sqlJSONIndexState: sqlJSONIndexState{raw: source.raw, generation: source.generation, ready: true},
		rows:              rows,
		postings:          make(map[string]hatDataStructure.RoaringBitmap),
	}
	for rowIndex, row := range rows {
		value, exists, err := sqlJSONIndexRowValue(row, field)
		if err != nil {
			t.Fatalf("read %s row %d: %v", field, rowIndex, err)
		}
		if !exists {
			index.nulls = append(index.nulls, row)
			continue
		}
		key, ok := sqlIndexValueKey(value)
		if !ok {
			index.nulls = append(index.nulls, row)
			continue
		}
		posting := index.postings[key]
		posting.Add(uint32(rowIndex))
		index.postings[key] = posting
	}
	return index
}

func sqlBitmapStringDictionaryInstallIndex(trie *HatTrie, field string, index *sqlJSONBitmapIndex) {
	trie.sqlIndexMu.Lock()
	trie.sqlJSONBitmapIndexes["events"][field] = index
	trie.sqlIndexMu.Unlock()
}

func sqlBitmapStringDictionaryRunPairs(b *testing.B, reports *[]string, name string, duration time.Duration, baselineSetup, baseline, candidateSetup, candidate func()) {
	b.Helper()
	baselineSamples := make([]sqlBitmapStringDictionaryPairSample, 0, 10)
	candidateSamples := make([]sqlBitmapStringDictionaryPairSample, 0, 10)
	blocks := make([]string, 0, 10)
	for block := 0; block < 10; block++ {
		order := "baseline-candidate"
		firstSetup, first, secondSetup, second := baselineSetup, baseline, candidateSetup, candidate
		if block%2 == 1 {
			order = "candidate-baseline"
			firstSetup, first, secondSetup, second = candidateSetup, candidate, baselineSetup, baseline
		}
		if firstSetup != nil {
			firstSetup()
		}
		firstSample := sqlBitmapStringDictionaryMeasure(first, duration)
		if secondSetup != nil {
			secondSetup()
		}
		secondSample := sqlBitmapStringDictionaryMeasure(second, duration)
		if order == "baseline-candidate" {
			baselineSamples = append(baselineSamples, firstSample)
			candidateSamples = append(candidateSamples, secondSample)
		} else {
			candidateSamples = append(candidateSamples, firstSample)
			baselineSamples = append(baselineSamples, secondSample)
		}
		blocks = append(blocks, strconv.Itoa(block+1)+":"+order+":b="+sqlBitmapStringDictionaryFormatSample(baselineSamples[len(baselineSamples)-1])+":c="+sqlBitmapStringDictionaryFormatSample(candidateSamples[len(candidateSamples)-1]))
	}
	baselineMedian := sqlBitmapStringDictionaryMedian(baselineSamples)
	candidateMedian := sqlBitmapStringDictionaryMedian(candidateSamples)
	*reports = append(*reports, "name="+name+
		" baseline="+sqlBitmapStringDictionaryFormatSample(baselineMedian)+
		" current="+sqlBitmapStringDictionaryFormatSample(candidateMedian)+
		" latency_delta_pct="+sqlBitmapStringDictionaryFormatFloat((candidateMedian.nanosecondsPerOp/baselineMedian.nanosecondsPerOp-1)*100)+
		" bytes_delta_pct="+sqlBitmapStringDictionaryFormatFloat((candidateMedian.bytesPerOp/baselineMedian.bytesPerOp-1)*100)+
		" baseline_latency_spread_pct="+sqlBitmapStringDictionaryFormatFloat(sqlBitmapStringDictionaryLatencySpread(baselineSamples))+
		" current_latency_spread_pct="+sqlBitmapStringDictionaryFormatFloat(sqlBitmapStringDictionaryLatencySpread(candidateSamples))+
		" paired_latency_ratio_spread_pct="+sqlBitmapStringDictionaryFormatFloat(sqlBitmapStringDictionaryPairedLatencyRatioSpread(baselineSamples, candidateSamples))+
		" samples="+strings.Join(blocks, ","))
}

func sqlBitmapStringDictionaryFormatFloat(value float64) string {
	return strconv.FormatFloat(value, 'f', 1, 64)
}

func sqlBitmapStringDictionaryFormatSample(sample sqlBitmapStringDictionaryPairSample) string {
	return sqlBitmapStringDictionaryFormatFloat(sample.nanosecondsPerOp) + "/" +
		sqlBitmapStringDictionaryFormatFloat(sample.bytesPerOp) + "/" +
		sqlBitmapStringDictionaryFormatFloat(sample.allocationsPerOp)
}

func sqlBitmapStringDictionaryLatencySpread(samples []sqlBitmapStringDictionaryPairSample) float64 {
	minimum, maximum := samples[0].nanosecondsPerOp, samples[0].nanosecondsPerOp
	for _, sample := range samples[1:] {
		if sample.nanosecondsPerOp < minimum {
			minimum = sample.nanosecondsPerOp
		}
		if sample.nanosecondsPerOp > maximum {
			maximum = sample.nanosecondsPerOp
		}
	}
	return (maximum/minimum - 1) * 100
}

func sqlBitmapStringDictionaryPairedLatencyRatioSpread(baseline, current []sqlBitmapStringDictionaryPairSample) float64 {
	minimum := current[0].nanosecondsPerOp / baseline[0].nanosecondsPerOp
	maximum := minimum
	for index := 1; index < len(baseline); index++ {
		ratio := current[index].nanosecondsPerOp / baseline[index].nanosecondsPerOp
		if ratio < minimum {
			minimum = ratio
		}
		if ratio > maximum {
			maximum = ratio
		}
	}
	return (maximum/minimum - 1) * 100
}

func sqlBitmapStringDictionaryMeasure(run func(), duration time.Duration) sqlBitmapStringDictionaryPairSample {
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	started := time.Now()
	operations := 0
	for {
		run()
		operations++
		if time.Since(started) >= duration {
			break
		}
	}
	elapsed := time.Since(started)
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	return sqlBitmapStringDictionaryPairSample{
		nanosecondsPerOp: float64(elapsed.Nanoseconds()) / float64(operations),
		bytesPerOp:       float64(after.TotalAlloc-before.TotalAlloc) / float64(operations),
		allocationsPerOp: float64(after.Mallocs-before.Mallocs) / float64(operations),
	}
}

func sqlBitmapStringDictionaryMedian(samples []sqlBitmapStringDictionaryPairSample) sqlBitmapStringDictionaryPairSample {
	median := func(values []float64) float64 {
		sort.Float64s(values)
		middle := len(values) / 2
		if len(values)%2 == 1 {
			return values[middle]
		}
		return (values[middle-1] + values[middle]) / 2
	}
	nanoseconds := make([]float64, len(samples))
	bytes := make([]float64, len(samples))
	allocations := make([]float64, len(samples))
	for index, sample := range samples {
		nanoseconds[index], bytes[index], allocations[index] = sample.nanosecondsPerOp, sample.bytesPerOp, sample.allocationsPerOp
	}
	return sqlBitmapStringDictionaryPairSample{
		nanosecondsPerOp: median(nanoseconds),
		bytesPerOp:       median(bytes),
		allocationsPerOp: median(allocations),
	}
}

func sqlBitmapStringDictionaryJSON(rows, distinct int) string {
	var data strings.Builder
	data.Grow(rows * 40)
	data.WriteByte('[')
	for row := 0; row < rows; row++ {
		if row > 0 {
			data.WriteByte(',')
		}
		value := 1 + row%(distinct-1)
		if row%100 == 0 {
			value = 0
		}
		data.WriteString("{\"id\":")
		data.WriteString(strconv.Itoa(row))
		data.WriteString(",\"state\":\"state-")
		data.WriteString(strconv.Itoa(value))
		data.WriteString("\"}")
	}
	data.WriteByte(']')
	return data.String()
}

func sqlBitmapStringDictionaryRowIDs(rows []SQLRow) []int {
	ids := make([]int, 0, len(rows))
	for _, row := range rows {
		id, ok := row["id"].(float64)
		if !ok {
			panic("indexed row id is not float64")
		}
		ids = append(ids, int(id))
	}
	return ids
}

func sqlBitmapStringDictionaryCH060Data(rows int) string {
	var data strings.Builder
	data.Grow(rows * 72)
	data.WriteByte('[')
	for index := 0; index < rows; index++ {
		if index > 0 {
			data.WriteByte(',')
		}
		team := "core"
		if index%4 == 0 {
			team = "edge"
		}
		data.WriteString(`{"id":`)
		data.WriteString(strconv.Itoa(index))
		data.WriteString(`,"state":"`)
		if index%2 == 0 {
			data.WriteString("ready")
		} else {
			data.WriteString("idle")
		}
		data.WriteString(`","team":"`)
		data.WriteString(team)
		data.WriteString(`"}`)
	}
	data.WriteByte(']')
	return data.String()
}
