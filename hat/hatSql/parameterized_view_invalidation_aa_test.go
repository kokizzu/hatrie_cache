package hatSql

import (
	"fmt"
	"math"
	"os"
	"reflect"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	m235ParameterizedViewsAATotalViews       = 4096
	m235ParameterizedViewsAAPairs            = 8
	m235ParameterizedViewsAAArmDuration      = time.Second
	m235ParameterizedViewsAAHostLimit        = 8
	m235ParameterizedViewsAAExpectedHostCPUs = 32
	m235ParameterizedViewsAAArgumentsPerView = 2
	m235ParameterizedViewsResourceSamples    = 16
)

type m235LoadavgSample struct {
	load1     float64
	load5     float64
	load15    float64
	runnable  int
	processes int
}

func parseM235Loadavg(contents string) (m235LoadavgSample, error) {
	fields := strings.Fields(contents)
	if len(fields) < 4 {
		return m235LoadavgSample{}, fmt.Errorf("load average has %d fields, want at least 4", len(fields))
	}

	loads := [3]float64{}
	for index := range loads {
		load, err := strconv.ParseFloat(fields[index], 64)
		if err != nil || math.IsNaN(load) || math.IsInf(load, 0) || load < 0 {
			return m235LoadavgSample{}, fmt.Errorf("invalid load average field %d", index+1)
		}
		loads[index] = load
	}

	runnableFields := strings.Split(fields[3], "/")
	if len(runnableFields) != 2 {
		return m235LoadavgSample{}, fmt.Errorf("invalid runnable/process field")
	}
	runnable, err := strconv.Atoi(runnableFields[0])
	if err != nil || runnable < 0 {
		return m235LoadavgSample{}, fmt.Errorf("invalid runnable count")
	}
	processes, err := strconv.Atoi(runnableFields[1])
	if err != nil || processes < runnable {
		return m235LoadavgSample{}, fmt.Errorf("invalid total process count")
	}

	return m235LoadavgSample{
		load1: loads[0], load5: loads[1], load15: loads[2],
		runnable: runnable, processes: processes,
	}, nil
}

func TestM235ParameterizedViewsLoadavgParser(t *testing.T) {
	sample, err := parseM235Loadavg("0.25 1.50 7.75 3/100 12345\n")
	if err != nil {
		t.Fatalf("parseM235Loadavg() error = %v", err)
	}
	if sample.load1 != 0.25 || sample.load5 != 1.5 || sample.load15 != 7.75 || sample.runnable != 3 || sample.processes != 100 {
		t.Fatalf("parsed sample = %+v", sample)
	}

	for _, malformed := range []string{
		"",
		"0.1 0.2",
		"NaN 0.2 0.3 1/4 5",
		"0.1 +Inf 0.3 1/4 5",
		"-0.1 0.2 0.3 1/4 5",
		"0.1 0.2 0.3 1 5",
		"0.1 0.2 0.3 5/4 5",
	} {
		if _, err := parseM235Loadavg(malformed); err == nil {
			t.Errorf("parseM235Loadavg(%q) unexpectedly succeeded", malformed)
		}
	}
}

type m235ParameterizedViewsWorkload struct {
	name         string
	totalViews   int
	affectedView int
}

type m235ParameterizedViewCacheEntry struct {
	key   string
	value QueryResult
}

type m235ParameterizedViewsFixture struct {
	views                  *ParameterizedViews
	changed                []string
	expectedNames          []string
	affectedCacheEntries   []m235ParameterizedViewCacheEntry
	untouchedCacheKeys     []string
	initialCacheEntryCount int
}

func m235BuildParameterizedViewsFixture(tb testing.TB, totalViews, affectedViews int) *m235ParameterizedViewsFixture {
	tb.Helper()
	if totalViews < 2 || affectedViews < 1 || affectedViews >= totalViews {
		tb.Fatalf("invalid M235 fixture dimensions: total=%d affected=%d", totalViews, affectedViews)
	}

	fixture := &m235ParameterizedViewsFixture{
		views:         NewParameterizedViews(),
		changed:       []string{" shared-source "},
		expectedNames: make([]string, 0, affectedViews),
	}
	for index := 0; index < totalViews; index++ {
		name := fmt.Sprintf("view-%04d", index)
		dependency := fmt.Sprintf("independent-source-%04d", index)
		if index < affectedViews {
			dependency = "shared-source"
			fixture.expectedNames = append(fixture.expectedNames, name)
		}
		if err := fixture.views.Create(ParameterizedViewDefinition{
			Name: name, Query: "SELECT 1", Dependencies: []string{dependency},
		}); err != nil {
			tb.Fatalf("Create(%q) error = %v", name, err)
		}

		for argument := 0; argument < m235ParameterizedViewsAAArgumentsPerView; argument++ {
			key, err := parameterizedViewCacheKey(name, []interface{}{int64(argument)})
			if err != nil {
				tb.Fatalf("parameterizedViewCacheKey(%q) error = %v", name, err)
			}
			value := QueryResult{Rows: []SQLRow{{"id": int64(index)}}}
			fixture.views.cache[key] = value
			if index < affectedViews {
				fixture.affectedCacheEntries = append(fixture.affectedCacheEntries, m235ParameterizedViewCacheEntry{key: key, value: value})
			} else if index == affectedViews {
				fixture.untouchedCacheKeys = append(fixture.untouchedCacheKeys, key)
			}
		}
	}
	sort.Strings(fixture.expectedNames)
	fixture.initialCacheEntryCount = len(fixture.views.cache)
	return fixture
}

func (fixture *m235ParameterizedViewsFixture) restoreAffectedCache() {
	for _, entry := range fixture.affectedCacheEntries {
		fixture.views.cache[entry.key] = entry.value
	}
}

// m235ParameterizedViewsInvalidateFrozenCurrent is an exact frozen copy of
// ParameterizedViews.Invalidate at the M235 preregistration checkpoint.
func m235ParameterizedViewsInvalidateFrozenCurrent(views *ParameterizedViews, changed []string) []string {
	if views == nil {
		return nil
	}
	changedSet := make(map[string]struct{}, len(changed))
	for _, dependency := range changed {
		if dependency = strings.TrimSpace(dependency); dependency != "" {
			changedSet[dependency] = struct{}{}
		}
	}
	if len(changedSet) == 0 {
		return nil
	}
	views.mu.Lock()
	defer views.mu.Unlock()
	invalidated := make([]string, 0)
	for name, definition := range views.definitions {
		if !parameterizedViewDependsOn(definition, changedSet) {
			continue
		}
		invalidated = append(invalidated, name)
		prefix := name + "\x00"
		for key := range views.cache {
			if strings.HasPrefix(key, prefix) {
				delete(views.cache, key)
			}
		}
	}
	sort.Strings(invalidated)
	return invalidated
}

// m235BuildReverseDependencyIndexCandidate builds the test-only index proposed
// for M235. It is kept outside production until the registered gates qualify.
func m235BuildReverseDependencyIndexCandidate(views *ParameterizedViews) map[string][]string {
	index := make(map[string][]string)
	if views == nil {
		return index
	}
	views.mu.RLock()
	defer views.mu.RUnlock()
	for name, definition := range views.definitions {
		for _, dependency := range definition.Dependencies {
			index[dependency] = append(index[dependency], name)
		}
	}
	return index
}

// m235ParameterizedViewsInvalidateReverseIndexCandidate is the test-only
// candidate: find affected views through the reverse index, then scan cache
// keys once while preserving current nil/empty and stable-order behavior.
func m235ParameterizedViewsInvalidateReverseIndexCandidate(views *ParameterizedViews, changed []string, index map[string][]string) []string {
	if views == nil {
		return nil
	}
	changedSet := make(map[string]struct{}, len(changed))
	for _, dependency := range changed {
		if dependency = strings.TrimSpace(dependency); dependency != "" {
			changedSet[dependency] = struct{}{}
		}
	}
	if len(changedSet) == 0 {
		return nil
	}

	views.mu.Lock()
	defer views.mu.Unlock()
	affected := make(map[string]struct{})
	for dependency := range changedSet {
		for _, name := range index[dependency] {
			affected[name] = struct{}{}
		}
	}
	invalidated := make([]string, 0, len(affected))
	for name := range affected {
		invalidated = append(invalidated, name)
	}
	sort.Strings(invalidated)
	for key := range views.cache {
		separator := strings.IndexByte(key, '\x00')
		if separator < 0 {
			continue
		}
		if _, ok := affected[key[:separator]]; ok {
			delete(views.cache, key)
		}
	}
	return invalidated
}

type m235ParameterizedViewsInvalidateFunc func(*ParameterizedViews, []string) []string

func m235VerifyParameterizedViewsInvalidation(tb testing.TB, fixture *m235ParameterizedViewsFixture, cacheEntriesBefore int, got []string) {
	tb.Helper()
	if !m235SameNames(got, fixture.expectedNames) {
		tb.Fatalf("Invalidate() names = %v, want %v", got, fixture.expectedNames)
	}
	removed := cacheEntriesBefore - len(fixture.views.cache)
	if removed != len(fixture.affectedCacheEntries) {
		tb.Fatalf("Invalidate() removed %d cache entries, want %d", removed, len(fixture.affectedCacheEntries))
	}
	for _, entry := range fixture.affectedCacheEntries {
		if _, exists := fixture.views.cache[entry.key]; exists {
			tb.Fatalf("Invalidate() retained affected cache key %q", entry.key)
		}
	}
	for _, key := range fixture.untouchedCacheKeys {
		if _, exists := fixture.views.cache[key]; !exists {
			tb.Fatalf("Invalidate() removed unrelated cache key %q", key)
		}
	}
}

func m235SameNames(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

func TestM235ParameterizedViewsAAFixtures(t *testing.T) {
	for _, workload := range []m235ParameterizedViewsWorkload{
		{name: "small", totalViews: 16, affectedView: 1},
		{name: "sparse", totalViews: m235ParameterizedViewsAATotalViews, affectedView: 1},
		{name: "fanout", totalViews: m235ParameterizedViewsAATotalViews, affectedView: 64},
	} {
		t.Run(workload.name, func(t *testing.T) {
			live := m235BuildParameterizedViewsFixture(t, workload.totalViews, workload.affectedView)
			frozen := m235BuildParameterizedViewsFixture(t, workload.totalViews, workload.affectedView)
			candidate := m235BuildParameterizedViewsFixture(t, workload.totalViews, workload.affectedView)
			candidateIndex := m235BuildReverseDependencyIndexCandidate(candidate.views)
			liveCacheCount := len(live.views.cache)
			frozenCacheCount := len(frozen.views.cache)
			candidateCacheCount := len(candidate.views.cache)
			liveNames := live.views.Invalidate(live.changed)
			frozenNames := m235ParameterizedViewsInvalidateFrozenCurrent(frozen.views, frozen.changed)
			candidateNames := m235ParameterizedViewsInvalidateReverseIndexCandidate(candidate.views, candidate.changed, candidateIndex)
			m235VerifyParameterizedViewsInvalidation(t, live, liveCacheCount, liveNames)
			m235VerifyParameterizedViewsInvalidation(t, frozen, frozenCacheCount, frozenNames)
			m235VerifyParameterizedViewsInvalidation(t, candidate, candidateCacheCount, candidateNames)
			if !m235SameNames(liveNames, frozenNames) || !m235SameNames(liveNames, candidateNames) ||
				!reflect.DeepEqual(live.views.cache, frozen.views.cache) || !reflect.DeepEqual(live.views.cache, candidate.views.cache) {
				t.Fatalf("invalidation state differs: live=%v frozen=%v candidate=%v", liveNames, frozenNames, candidateNames)
			}
		})
	}

	t.Run("multiple-dependencies-and-normalized-changes", func(t *testing.T) {
		definitions := []ParameterizedViewDefinition{
			{Name: "orders_by_region", Query: "SELECT 1", Dependencies: []string{"orders", "regions"}},
			{Name: "orders_summary", Query: "SELECT 1", Dependencies: []string{"orders"}},
			{Name: "regions_summary", Query: "SELECT 1", Dependencies: []string{"regions"}},
			{Name: "inventory_summary", Query: "SELECT 1", Dependencies: []string{"inventory"}},
			{Name: "orders_archive_summary", Query: "SELECT 1", Dependencies: []string{"orders_archive"}},
		}
		buildViews := func() *ParameterizedViews {
			views := NewParameterizedViews()
			for viewIndex, definition := range definitions {
				if err := views.Create(definition); err != nil {
					t.Fatalf("Create(%q) error = %v", definition.Name, err)
				}
				for argument := 0; argument < m235ParameterizedViewsAAArgumentsPerView; argument++ {
					key, err := parameterizedViewCacheKey(definition.Name, []interface{}{int64(argument)})
					if err != nil {
						t.Fatalf("parameterizedViewCacheKey(%q) error = %v", definition.Name, err)
					}
					views.cache[key] = QueryResult{Rows: []SQLRow{{"view": int64(viewIndex), "argument": int64(argument)}}}
				}
			}
			return views
		}
		live := buildViews()
		frozen := buildViews()
		candidate := buildViews()
		candidateIndex := m235BuildReverseDependencyIndexCandidate(candidate)
		changed := []string{" regions ", "", "orders", " orders ", "regions"}
		liveNames := live.Invalidate(changed)
		frozenNames := m235ParameterizedViewsInvalidateFrozenCurrent(frozen, changed)
		candidateNames := m235ParameterizedViewsInvalidateReverseIndexCandidate(candidate, changed, candidateIndex)
		wantNames := []string{"orders_by_region", "orders_summary", "regions_summary"}
		if !m235SameNames(liveNames, wantNames) || !m235SameNames(frozenNames, wantNames) || !m235SameNames(candidateNames, wantNames) {
			t.Fatalf("invalidated names: live=%v frozen=%v candidate=%v want=%v", liveNames, frozenNames, candidateNames, wantNames)
		}
		if !reflect.DeepEqual(live.cache, frozen.cache) || !reflect.DeepEqual(live.cache, candidate.cache) {
			t.Fatalf("remaining cached snapshots differ: live=%v frozen=%v candidate=%v", live.cache, frozen.cache, candidate.cache)
		}
		if len(candidate.cache) != 2*m235ParameterizedViewsAAArgumentsPerView {
			t.Fatalf("candidate retained %d cache entries, want only the two unrelated views", len(candidate.cache))
		}
		if got := m235ParameterizedViewsInvalidateReverseIndexCandidate(candidate, []string{" ", ""}, candidateIndex); got != nil {
			t.Fatalf("candidate invalidation for empty changes = %#v, want nil", got)
		}
		if got := m235ParameterizedViewsInvalidateReverseIndexCandidate(candidate, []string{"missing"}, candidateIndex); got == nil || len(got) != 0 {
			t.Fatalf("candidate invalidation for unmatched change = %#v, want non-nil empty slice", got)
		}
		if got := m235ParameterizedViewsInvalidateReverseIndexCandidate(nil, changed, candidateIndex); got != nil {
			t.Fatalf("candidate invalidation for nil registry = %#v, want nil", got)
		}
	})
}

func TestM235ParameterizedViewsResourceProtocolV2(t *testing.T) {
	baseSamples := make([]m235ResourceSample, 16)
	for index := range baseSamples {
		baseSamples[index] = m235ResourceSample{bytes: 100, allocations: 4}
	}
	baseSamples[0] = m235ResourceSample{bytes: 1000, allocations: 40}
	baseSamples[1] = m235ResourceSample{bytes: 1200, allocations: 48}
	base := m235SummarizeResourceSamples(baseSamples)
	if want := (m235ResourceSummary{medianBytes: 100, p80Bytes: 100, medianAllocs: 4, p80Allocs: 4}); base != want {
		t.Fatalf("sparse outlier summary = %+v, want %+v", base, want)
	}

	increasedSamples := make([]m235ResourceSample, 16)
	for index := range increasedSamples {
		increasedSamples[index] = m235ResourceSample{bytes: 108, allocations: 5}
	}
	increased := m235SummarizeResourceSamples(increasedSamples)
	if want := (m235ResourceSummary{medianBytes: 108, p80Bytes: 108, medianAllocs: 5, p80Allocs: 5}); increased != want {
		t.Fatalf("consistent increase summary = %+v, want %+v", increased, want)
	}
	if m235ResourceSummariesEqual(base, increased) {
		t.Fatalf("resource summaries hide a consistent increase: base=%+v increased=%+v", base, increased)
	}
	if m235ResourceSummaryDoesNotIncrease(increased, base) {
		t.Fatalf("candidate resource gate accepted a consistent increase: baseline=%+v candidate=%+v", base, increased)
	}
	if !m235ResourceSummaryDoesNotIncrease(base, increased) {
		t.Fatalf("candidate resource gate rejected a lower summary: baseline=%+v candidate=%+v", increased, base)
	}
	if !m235ResourceSummariesEqual(base, base) {
		t.Fatalf("identical resource summaries compare unequal: %+v", base)
	}

	m235ResourceProbeRetained = nil
	reset := func() { m235ResourceProbeRetained = make([]byte, 64*1024) }
	runtime.GC()
	var beforeReset, afterReset runtime.MemStats
	runtime.ReadMemStats(&beforeReset)
	reset()
	runtime.ReadMemStats(&afterReset)
	if afterReset.TotalAlloc-beforeReset.TotalAlloc < 64*1024 {
		t.Fatalf("fixture reset did not allocate the expected 64 KiB")
	}
	probe := m235MeasureResourceProbe(reset, func() {})
	runtime.KeepAlive(m235ResourceProbeRetained)
	if probe != (m235ResourceSample{}) {
		t.Fatalf("resource probe included fixture-reset allocation: %+v", probe)
	}
	m235ResourceProbeRetained = nil
}

func TestM235ParameterizedViewsResourceProtocolV3MaxEnvelope(t *testing.T) {
	baseline := make([]m235ResourceSummary, m235ParameterizedViewsAAPairs)
	for index := range baseline {
		baseline[index] = m235ResourceSummary{
			medianBytes:  2160,
			p80Bytes:     2184,
			medianAllocs: 7,
			p80Allocs:    8,
		}
	}

	lowerOutlier := append([]m235ResourceSummary(nil), baseline...)
	lowerOutlier[5].p80Bytes = 2160
	lowerOutlier[5].p80Allocs = 7
	want := m235MaxResourceSummary(baseline)
	if got := m235MaxResourceSummary(lowerOutlier); got != want {
		t.Fatalf("a lower single-probe resource sample changed the arm envelope: got=%+v want=%+v", got, want)
	}

	increasedOutlier := append([]m235ResourceSummary(nil), baseline...)
	increasedOutlier[5].medianBytes = 2184
	increasedOutlier[5].p80Bytes = 2208
	increasedOutlier[5].medianAllocs = 8
	increasedOutlier[5].p80Allocs = 9
	if got := m235MaxResourceSummary(increasedOutlier); got == want {
		t.Fatalf("an increased single-probe resource sample disappeared from the arm envelope: got=%+v", got)
	}
}

var m235ResourceProbeRetained []byte

type m235ResourceSample struct {
	bytes       uint64
	allocations uint64
}

type m235ResourceSummary struct {
	medianBytes  uint64
	p80Bytes     uint64
	medianAllocs uint64
	p80Allocs    uint64
}

func m235SummarizeResourceSamples(samples []m235ResourceSample) m235ResourceSummary {
	if len(samples) == 0 {
		return m235ResourceSummary{}
	}
	bytes := make([]uint64, len(samples))
	allocations := make([]uint64, len(samples))
	for index, sample := range samples {
		bytes[index] = sample.bytes
		allocations[index] = sample.allocations
	}
	sort.Slice(bytes, func(left, right int) bool { return bytes[left] < bytes[right] })
	sort.Slice(allocations, func(left, right int) bool { return allocations[left] < allocations[right] })
	medianIndex := len(samples) / 2
	p80Index := (len(samples)*4+4)/5 - 1
	return m235ResourceSummary{
		medianBytes:  bytes[medianIndex],
		p80Bytes:     bytes[p80Index],
		medianAllocs: allocations[medianIndex],
		p80Allocs:    allocations[p80Index],
	}
}

func m235ResourceSummariesEqual(left, right m235ResourceSummary) bool {
	return left == right
}

func m235ResourceSummaryDoesNotIncrease(candidate, baseline m235ResourceSummary) bool {
	return candidate.medianBytes <= baseline.medianBytes && candidate.p80Bytes <= baseline.p80Bytes &&
		candidate.medianAllocs <= baseline.medianAllocs && candidate.p80Allocs <= baseline.p80Allocs
}

// m235MaxResourceSummary keeps the largest per-pair median and p80 observations
// for each arm. A lower noisy probe cannot fail the unchanged-source control;
// an observation above the current per-metric maximum changes the gate input.
func m235MaxResourceSummary(summaries []m235ResourceSummary) m235ResourceSummary {
	var maximum m235ResourceSummary
	for _, summary := range summaries {
		if summary.medianBytes > maximum.medianBytes {
			maximum.medianBytes = summary.medianBytes
		}
		if summary.p80Bytes > maximum.p80Bytes {
			maximum.p80Bytes = summary.p80Bytes
		}
		if summary.medianAllocs > maximum.medianAllocs {
			maximum.medianAllocs = summary.medianAllocs
		}
		if summary.p80Allocs > maximum.p80Allocs {
			maximum.p80Allocs = summary.p80Allocs
		}
	}
	return maximum
}

func m235MeasureResourceProbe(reset, operation func()) m235ResourceSample {
	if reset != nil {
		reset()
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	operation()
	runtime.ReadMemStats(&after)
	return m235ResourceSample{bytes: after.TotalAlloc - before.TotalAlloc, allocations: after.Mallocs - before.Mallocs}
}

func m235MeasureParameterizedViewsResourceSummary(tb testing.TB, fixture *m235ParameterizedViewsFixture, invalidate m235ParameterizedViewsInvalidateFunc) m235ResourceSummary {
	tb.Helper()
	previousGCPercent := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(previousGCPercent)
	runtime.GC()
	samples := make([]m235ResourceSample, m235ParameterizedViewsResourceSamples)
	for index := range samples {
		var got []string
		samples[index] = m235MeasureResourceProbe(fixture.restoreAffectedCache, func() {
			got = invalidate(fixture.views, fixture.changed)
		})
		m235VerifyParameterizedViewsInvalidation(tb, fixture, fixture.initialCacheEntryCount, got)
	}
	return m235SummarizeResourceSamples(samples)
}

type m235ParameterizedViewsAAArm struct {
	elapsed    time.Duration
	operations int
}

func (arm m235ParameterizedViewsAAArm) nsPerOperation() float64 {
	return float64(arm.elapsed) / float64(arm.operations)
}

func m235MeasureParameterizedViewsAAArm(b *testing.B, fixture *m235ParameterizedViewsFixture, invalidate m235ParameterizedViewsInvalidateFunc) m235ParameterizedViewsAAArm {
	b.Helper()
	b.StopTimer()
	runtime.GC()
	fixture.restoreAffectedCache()
	arm := m235ParameterizedViewsAAArm{}
	for arm.elapsed < m235ParameterizedViewsAAArmDuration {
		fixture.restoreAffectedCache()
		if len(fixture.views.cache) != fixture.initialCacheEntryCount {
			b.Fatalf("fixture restore left %d cache entries, want %d", len(fixture.views.cache), fixture.initialCacheEntryCount)
		}
		cacheEntriesBefore := len(fixture.views.cache)
		b.StartTimer()
		started := time.Now()
		got := invalidate(fixture.views, fixture.changed)
		operationTime := time.Since(started)
		b.StopTimer()
		arm.elapsed += operationTime
		arm.operations++
		m235VerifyParameterizedViewsInvalidation(b, fixture, cacheEntriesBefore, got)
	}
	return arm
}

func m235Spread(values []float64) float64 {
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
	if minimum <= 0 {
		return math.Inf(1)
	}
	return maximum/minimum - 1
}

func m235Median(values []float64) float64 {
	ordered := append([]float64(nil), values...)
	sort.Float64s(ordered)
	middle := len(ordered) / 2
	if len(ordered)%2 == 0 {
		return (ordered[middle-1] + ordered[middle]) / 2
	}
	return ordered[middle]
}

func BenchmarkM235ParameterizedViewsInvalidateAA(b *testing.B) {
	b.Skip("M235 v1 A/A schedule closed after its resource gate counted fixture reset; use benchmark-sql-parameterized-views-aa-v3")
}

func BenchmarkM235ParameterizedViewsInvalidateAAProtocolV2(b *testing.B) {
	b.Skip("M235 v2 A/A schedule closed at its pairwise resource gate; use the v3 maximum-envelope control")
}

func BenchmarkM235ParameterizedViewsInvalidateAAProtocolV3(b *testing.B) {
	b.StopTimer()
	if os.Getenv("HATRIE_M235_AA_V3") != "1" {
		b.Skip("run the preregistered M235 v3 schedule through benchmark-sql-parameterized-views-aa-v3")
	}
	if b.N != 1 {
		b.Fatalf("M235 v3 A/A requires -benchtime=1x, got N=%d", b.N)
	}
	m235ParameterizedViewsCheckHostGate(b)

	for _, workload := range []m235ParameterizedViewsWorkload{
		{name: "small", totalViews: 16, affectedView: 1},
		{name: "sparse", totalViews: m235ParameterizedViewsAATotalViews, affectedView: 1},
		{name: "fanout", totalViews: m235ParameterizedViewsAATotalViews, affectedView: 64},
	} {
		workload := workload
		b.Run(workload.name, func(b *testing.B) {
			b.StopTimer()
			if b.N != 1 {
				b.Fatalf("M235 v3 A/A subbenchmark requires -benchtime=1x, got N=%d", b.N)
			}
			fixture := m235BuildParameterizedViewsFixture(b, workload.totalViews, workload.affectedView)
			liveWarmup := fixture.views.Invalidate(fixture.changed)
			m235VerifyParameterizedViewsInvalidation(b, fixture, fixture.initialCacheEntryCount, liveWarmup)
			fixture.restoreAffectedCache()
			frozenWarmup := m235ParameterizedViewsInvalidateFrozenCurrent(fixture.views, fixture.changed)
			m235VerifyParameterizedViewsInvalidation(b, fixture, fixture.initialCacheEntryCount, frozenWarmup)
			fixture.restoreAffectedCache()

			liveArms := make([]m235ParameterizedViewsAAArm, m235ParameterizedViewsAAPairs)
			frozenArms := make([]m235ParameterizedViewsAAArm, m235ParameterizedViewsAAPairs)
			liveResources := make([]m235ResourceSummary, m235ParameterizedViewsAAPairs)
			frozenResources := make([]m235ResourceSummary, m235ParameterizedViewsAAPairs)
			b.ResetTimer()
			for pair := 0; pair < m235ParameterizedViewsAAPairs; pair++ {
				b.StopTimer()
				if pair%2 == 0 {
					liveResources[pair] = m235MeasureParameterizedViewsResourceSummary(b, fixture, (*ParameterizedViews).Invalidate)
					frozenResources[pair] = m235MeasureParameterizedViewsResourceSummary(b, fixture, m235ParameterizedViewsInvalidateFrozenCurrent)
					liveArms[pair] = m235MeasureParameterizedViewsAAArm(b, fixture, (*ParameterizedViews).Invalidate)
					frozenArms[pair] = m235MeasureParameterizedViewsAAArm(b, fixture, m235ParameterizedViewsInvalidateFrozenCurrent)
				} else {
					frozenResources[pair] = m235MeasureParameterizedViewsResourceSummary(b, fixture, m235ParameterizedViewsInvalidateFrozenCurrent)
					liveResources[pair] = m235MeasureParameterizedViewsResourceSummary(b, fixture, (*ParameterizedViews).Invalidate)
					frozenArms[pair] = m235MeasureParameterizedViewsAAArm(b, fixture, m235ParameterizedViewsInvalidateFrozenCurrent)
					liveArms[pair] = m235MeasureParameterizedViewsAAArm(b, fixture, (*ParameterizedViews).Invalidate)
				}
			}
			b.StopTimer()

			liveTimes := make([]float64, m235ParameterizedViewsAAPairs)
			frozenTimes := make([]float64, m235ParameterizedViewsAAPairs)
			pairedRatios := make([]float64, m235ParameterizedViewsAAPairs)
			liveResourceMaximum := m235MaxResourceSummary(liveResources)
			frozenResourceMaximum := m235MaxResourceSummary(frozenResources)
			resourcesEqual := m235ResourceSummariesEqual(liveResourceMaximum, frozenResourceMaximum)
			for pair := 0; pair < m235ParameterizedViewsAAPairs; pair++ {
				liveTimes[pair] = liveArms[pair].nsPerOperation()
				frozenTimes[pair] = frozenArms[pair].nsPerOperation()
				pairedRatios[pair] = liveTimes[pair] / frozenTimes[pair]
			}
			liveSpread := m235Spread(liveTimes)
			frozenSpread := m235Spread(frozenTimes)
			ratioSpread := m235Spread(pairedRatios)

			b.ReportMetric(m235Median(liveTimes), "live-ns/op")
			b.ReportMetric(m235Median(frozenTimes), "frozen-ns/op")
			b.ReportMetric(m235Median(pairedRatios), "live/frozen")
			b.Logf("m235_aa_v3 workload=%s live_ns/op=%v frozen_ns/op=%v paired_live/frozen=%v spreads=%.4f/%.4f/%.4f resource_max_summaries_equal=%t live_resource_max_summary=%+v frozen_resource_max_summary=%+v live_resource_summaries=%+v frozen_resource_summaries=%+v",
				workload.name, liveTimes, frozenTimes, pairedRatios, liveSpread, frozenSpread, ratioSpread, resourcesEqual, liveResourceMaximum, frozenResourceMaximum, liveResources, frozenResources)
			if liveSpread > 0.05 || frozenSpread > 0.05 || ratioSpread > 0.05 || !resourcesEqual {
				b.Fatalf("M235 v3 A/A acceptance failed for %s; close this schedule and do not run candidate timing", workload.name)
			}
		})
	}
}

func m235ParameterizedViewsCheckHostGate(b *testing.B) {
	b.Helper()
	hostCPULimitText, ok := os.LookupEnv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT")
	if !ok {
		b.Skip("missing pre-pin host CPU count from isolated optimization runner")
	}
	hostCPULimit, err := strconv.Atoi(hostCPULimitText)
	if err != nil || hostCPULimit != m235ParameterizedViewsAAExpectedHostCPUs || runtime.NumCPU() != 1 || runtime.GOMAXPROCS(0) != 1 {
		b.Skipf("requires pre-pin host CPUs=%d with one pinned process CPU and GOMAXPROCS=1 (host=%q process=%d GOMAXPROCS=%d)",
			m235ParameterizedViewsAAExpectedHostCPUs, hostCPULimitText, runtime.NumCPU(), runtime.GOMAXPROCS(0))
	}
	data, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		b.Fatalf("read /proc/loadavg: %v", err)
	}
	sample, err := parseM235Loadavg(string(data))
	if err != nil {
		b.Fatalf("parse /proc/loadavg: %v", err)
	}
	eligible := sample.load1 <= m235ParameterizedViewsAAHostLimit &&
		sample.load5 <= m235ParameterizedViewsAAHostLimit &&
		sample.load15 <= m235ParameterizedViewsAAHostLimit &&
		sample.runnable <= m235ParameterizedViewsAAHostLimit
	b.Logf("host_gate load=%.2f/%.2f/%.2f runnable=%d host_cpus=%d process_cpus=%d gomaxprocs=%d eligible=%t",
		sample.load1, sample.load5, sample.load15, sample.runnable, hostCPULimit, runtime.NumCPU(), runtime.GOMAXPROCS(0), eligible)
	if !eligible {
		b.Skipf("host gate requires load1/load5/load15 and runnable count <= %d on %d CPUs; no workload setup or timing started",
			m235ParameterizedViewsAAHostLimit, m235ParameterizedViewsAAExpectedHostCPUs)
	}
}
