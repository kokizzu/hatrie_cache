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

const (
	m235ParameterizedViewsAATotalViews       = 4096
	m235ParameterizedViewsAAPairs            = 8
	m235ParameterizedViewsAAArmDuration      = time.Second
	m235ParameterizedViewsAAHostLimit        = 8
	m235ParameterizedViewsAAExpectedHostCPUs = 32
	m235ParameterizedViewsAAArgumentsPerView = 2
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

type m235ParameterizedViewsAAArm struct {
	elapsed        time.Duration
	operations     int
	allocatedBytes uint64
	allocations    uint64
}

func (arm m235ParameterizedViewsAAArm) nsPerOperation() float64 {
	return float64(arm.elapsed) / float64(arm.operations)
}

func (arm m235ParameterizedViewsAAArm) bytesPerOperation() float64 {
	return float64(arm.allocatedBytes) / float64(arm.operations)
}

func (arm m235ParameterizedViewsAAArm) allocationsPerOperation() float64 {
	return float64(arm.allocations) / float64(arm.operations)
}

func m235MeasureParameterizedViewsAAArm(b *testing.B, fixture *m235ParameterizedViewsFixture, invalidate m235ParameterizedViewsInvalidateFunc) m235ParameterizedViewsAAArm {
	b.Helper()
	b.StopTimer()
	runtime.GC()
	fixture.restoreAffectedCache()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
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
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	arm.allocatedBytes = after.TotalAlloc - before.TotalAlloc
	arm.allocations = after.Mallocs - before.Mallocs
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

func m235ParameterizedViewsResourcesEqual(left, right m235ParameterizedViewsAAArm) bool {
	return left.allocatedBytes*uint64(right.operations) == right.allocatedBytes*uint64(left.operations) &&
		left.allocations*uint64(right.operations) == right.allocations*uint64(left.operations)
}

func BenchmarkM235ParameterizedViewsInvalidateAA(b *testing.B) {
	b.StopTimer()
	if os.Getenv("HATRIE_M235_AA") != "1" {
		b.Skip("run the preregistered M235 A/A schedule through benchmark-sql-parameterized-views-aa")
	}
	if b.N != 1 {
		b.Fatalf("M235 A/A requires -benchtime=1x, got N=%d", b.N)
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
				b.Fatalf("M235 A/A subbenchmark requires -benchtime=1x, got N=%d", b.N)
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
			b.ResetTimer()
			for pair := 0; pair < m235ParameterizedViewsAAPairs; pair++ {
				if pair%2 == 0 {
					liveArms[pair] = m235MeasureParameterizedViewsAAArm(b, fixture, (*ParameterizedViews).Invalidate)
					frozenArms[pair] = m235MeasureParameterizedViewsAAArm(b, fixture, m235ParameterizedViewsInvalidateFrozenCurrent)
				} else {
					frozenArms[pair] = m235MeasureParameterizedViewsAAArm(b, fixture, m235ParameterizedViewsInvalidateFrozenCurrent)
					liveArms[pair] = m235MeasureParameterizedViewsAAArm(b, fixture, (*ParameterizedViews).Invalidate)
				}
			}
			b.StopTimer()

			liveTimes := make([]float64, m235ParameterizedViewsAAPairs)
			frozenTimes := make([]float64, m235ParameterizedViewsAAPairs)
			pairedRatios := make([]float64, m235ParameterizedViewsAAPairs)
			for pair := 0; pair < m235ParameterizedViewsAAPairs; pair++ {
				liveTimes[pair] = liveArms[pair].nsPerOperation()
				frozenTimes[pair] = frozenArms[pair].nsPerOperation()
				pairedRatios[pair] = liveTimes[pair] / frozenTimes[pair]
			}
			liveSpread := m235Spread(liveTimes)
			frozenSpread := m235Spread(frozenTimes)
			ratioSpread := m235Spread(pairedRatios)
			resourcesEqual := true
			firstArm := liveArms[0]
			for pair := 0; pair < m235ParameterizedViewsAAPairs; pair++ {
				if !m235ParameterizedViewsResourcesEqual(firstArm, liveArms[pair]) ||
					!m235ParameterizedViewsResourcesEqual(firstArm, frozenArms[pair]) {
					resourcesEqual = false
				}
			}

			b.ReportMetric(m235Median(liveTimes), "live-ns/op")
			b.ReportMetric(m235Median(frozenTimes), "frozen-ns/op")
			b.ReportMetric(m235Median(pairedRatios), "live/frozen")
			b.Logf("m235_aa workload=%s live_ns/op=%v frozen_ns/op=%v paired_live/frozen=%v spreads=%.4f/%.4f/%.4f resources_equal=%t live_B/op=%.2f frozen_B/op=%.2f live_allocs/op=%.2f frozen_allocs/op=%.2f",
				workload.name, liveTimes, frozenTimes, pairedRatios, liveSpread, frozenSpread, ratioSpread, resourcesEqual,
				liveArms[0].bytesPerOperation(), frozenArms[0].bytesPerOperation(),
				liveArms[0].allocationsPerOperation(), frozenArms[0].allocationsPerOperation())
			if liveSpread > 0.05 || frozenSpread > 0.05 || ratioSpread > 0.05 || !resourcesEqual {
				b.Fatalf("M235 A/A acceptance failed for %s; close this schedule and do not run candidate timing", workload.name)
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
