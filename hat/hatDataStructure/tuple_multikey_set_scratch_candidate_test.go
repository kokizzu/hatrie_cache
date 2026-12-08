package hatDataStructure

import (
	"errors"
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

type tupleMultikeySetFunc func(*TupleMultikeyIndex, uint64, []TupleFieldValue) error

type tupleMultikeySetOp struct {
	id     uint64
	keys   []TupleFieldValue
	delete bool
}

type tupleMultikeySetSample struct {
	nsPerOp     float64
	bytesPerOp  float64
	allocsPerOp float64
}

const (
	tupleMultikeyScratchRows       = 128
	tupleMultikeyScratchOperations = 200_000
	tupleMultikeyScratchAAPairs    = 12
)

func tupleMultikeySetOriginal(index *TupleMultikeyIndex, id uint64, keys []TupleFieldValue) error {
	if index == nil || index.index == nil {
		return errors.New("hatDataStructure: nil tuple multikey index")
	}
	encoded := make([]string, len(keys))
	for position, key := range keys {
		value, err := encodeTupleMultikeyKey(key)
		if err != nil {
			return fmt.Errorf("tuple multikey key %d: %w", position, err)
		}
		encoded[position] = value
	}
	return index.index.Set(id, encoded)
}

func tupleMultikeySetSmallScratch(index *TupleMultikeyIndex, id uint64, keys []TupleFieldValue) error {
	if index == nil || index.index == nil {
		return errors.New("hatDataStructure: nil tuple multikey index")
	}
	var inline [8]string
	var encoded []string
	if len(keys) <= len(inline) {
		encoded = inline[:len(keys)]
	} else {
		encoded = make([]string, len(keys))
	}
	for position, key := range keys {
		value, err := encodeTupleMultikeyKey(key)
		if err != nil {
			return fmt.Errorf("tuple multikey key %d: %w", position, err)
		}
		encoded[position] = value
	}
	return index.index.Set(id, encoded)
}

func tupleMultikeySetCandidateKeys() [2][]TupleFieldValue {
	return [2][]TupleFieldValue{
		{TupleString("route:0"), TupleInt64(0)},
		{TupleString("route:1"), TupleInt64(1)},
	}
}

func tupleMultikeySetAssertSameState(t *testing.T, label string, left, right *TupleMultikeyIndex) {
	t.Helper()
	if !reflect.DeepEqual(left.index.byKey, right.index.byKey) {
		t.Fatalf("%s byKey differs", label)
	}
	if !reflect.DeepEqual(left.index.byID, right.index.byID) {
		t.Fatalf("%s byID differs", label)
	}
	if left.Len() != right.Len() || left.KeyCount() != right.KeyCount() {
		t.Fatalf("%s counts = (%d, %d), want (%d, %d)", label, left.Len(), left.KeyCount(), right.Len(), right.KeyCount())
	}
}

func tupleMultikeySetAssertSameError(t *testing.T, label string, left, right error) {
	t.Helper()
	if (left == nil) != (right == nil) {
		t.Fatalf("%s errors = %v / %v", label, left, right)
	}
	if left != nil && left.Error() != right.Error() {
		t.Fatalf("%s error strings = %q / %q", label, left, right)
	}
}

func TestTupleMultikeyIndexSmallScratchCandidateParity(t *testing.T) {
	options := TupleMultikeyIndexOptions{MaxKeysPerItem: 12, MaxItems: 3}
	production := NewTupleMultikeyIndex(options)
	reference := NewTupleMultikeyIndex(options)
	candidate := NewTupleMultikeyIndex(options)

	date := time.Date(2024, time.January, 2, 0, 0, 0, 0, time.UTC)
	timestamp := date.Add(123 * time.Nanosecond)
	largeKeys := make([]TupleFieldValue, 10)
	for position := range largeKeys {
		largeKeys[position] = TupleString("large-" + strconv.Itoa(position))
	}
	eightKeys := largeKeys[:8]
	tooManyKeys := make([]TupleFieldValue, 13)
	for position := range tooManyKeys {
		tooManyKeys[position] = TupleInt64(int64(position))
	}
	invalid := TupleFieldValue{Kind: TupleFieldInvalid, Valid: true}
	operations := []tupleMultikeySetOp{
		{id: 1, keys: []TupleFieldValue{
			TupleString("7"), TupleInt64(7), TupleUint64(7), TupleBytes([]byte("7")),
			TupleNull(), TupleBool(true), TupleDate(date), TupleTimestamp(timestamp), TupleFloat64(math.Pi),
		}},
		{id: 2, keys: []TupleFieldValue{TupleString("7"), TupleInt64(7)}},
		{id: 3, keys: eightKeys},
		{id: 3, keys: largeKeys},
		{id: 1, keys: []TupleFieldValue{TupleString("red"), TupleInt64(2), TupleString("red")}},
		{id: 1, keys: []TupleFieldValue{TupleInt64(2), TupleString("red")}},
		{id: 2, keys: []TupleFieldValue{TupleString("changed"), invalid}},
		{id: 1, keys: tooManyKeys},
		{id: 4, keys: []TupleFieldValue{TupleString("item-limit")}},
		{id: 2, delete: true},
		{id: 4, keys: []TupleFieldValue{TupleString("item-limit")}},
		{id: 3, delete: true},
		{id: 1, keys: nil},
	}
	for position, operation := range operations {
		label := fmt.Sprintf("operation-%d", position)
		if operation.delete {
			productionDeleted := production.Delete(operation.id)
			referenceDeleted := reference.Delete(operation.id)
			candidateDeleted := candidate.Delete(operation.id)
			if productionDeleted != referenceDeleted || productionDeleted != candidateDeleted {
				t.Fatalf("%s delete results = %t/%t/%t", label, productionDeleted, referenceDeleted, candidateDeleted)
			}
		} else {
			productionErr := production.Set(operation.id, operation.keys)
			referenceErr := tupleMultikeySetOriginal(reference, operation.id, operation.keys)
			candidateErr := tupleMultikeySetSmallScratch(candidate, operation.id, operation.keys)
			tupleMultikeySetAssertSameError(t, label+" production/reference", productionErr, referenceErr)
			tupleMultikeySetAssertSameError(t, label+" production/candidate", productionErr, candidateErr)
		}
		tupleMultikeySetAssertSameState(t, label+" production/reference", production, reference)
		tupleMultikeySetAssertSameState(t, label+" production/candidate", production, candidate)
	}

	var nilIndex *TupleMultikeyIndex
	productionErr := nilIndex.Set(1, nil)
	referenceErr := tupleMultikeySetOriginal(nilIndex, 1, nil)
	candidateErr := tupleMultikeySetSmallScratch(nilIndex, 1, nil)
	tupleMultikeySetAssertSameError(t, "nil receiver production/reference", productionErr, referenceErr)
	tupleMultikeySetAssertSameError(t, "nil receiver production/candidate", productionErr, candidateErr)
}

func tupleMultikeyScratchHostGate() (float64, int, int, error) {
	data, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return 0, 0, 0, fmt.Errorf("read /proc/loadavg: %w", err)
	}
	fields := strings.Fields(string(data))
	if len(fields) < 4 {
		return 0, 0, 0, fmt.Errorf("unexpected /proc/loadavg: %q", data)
	}
	load1, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("parse load1: %w", err)
	}
	runnableText := strings.SplitN(fields[3], "/", 2)[0]
	runnable, err := strconv.Atoi(runnableText)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("parse runnable tasks: %w", err)
	}
	cpus := runtime.NumCPU()
	limit := cpus
	if limit > 32 {
		limit = 32
	}
	return load1, runnable, limit, nil
}

func tupleMultikeyScratchNewIndex() (*TupleMultikeyIndex, error) {
	index := NewTupleMultikeyIndex(TupleMultikeyIndexOptions{MaxItems: tupleMultikeyScratchRows})
	keys := tupleMultikeySetCandidateKeys()
	for id := 0; id < tupleMultikeyScratchRows; id++ {
		if err := tupleMultikeySetOriginal(index, uint64(id), keys[1]); err != nil {
			return nil, err
		}
	}
	return index, nil
}

func tupleMultikeyScratchMeasure(set tupleMultikeySetFunc) (tupleMultikeySetSample, *TupleMultikeyIndex, error) {
	index, err := tupleMultikeyScratchNewIndex()
	if err != nil {
		return tupleMultikeySetSample{}, nil, err
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	keys := tupleMultikeySetCandidateKeys()
	started := time.Now()
	for operation := 0; operation < tupleMultikeyScratchOperations; operation++ {
		id := uint64(operation % tupleMultikeyScratchRows)
		keySet := keys[(operation/tupleMultikeyScratchRows)&1]
		if err := set(index, id, keySet); err != nil {
			return tupleMultikeySetSample{}, nil, err
		}
	}
	elapsed := time.Since(started)
	runtime.ReadMemStats(&after)
	return tupleMultikeySetSample{
		nsPerOp:     float64(elapsed.Nanoseconds()) / tupleMultikeyScratchOperations,
		bytesPerOp:  float64(after.TotalAlloc-before.TotalAlloc) / tupleMultikeyScratchOperations,
		allocsPerOp: float64(after.Mallocs-before.Mallocs) / tupleMultikeyScratchOperations,
	}, index, nil
}

func tupleMultikeyScratchMedian(values []float64) float64 {
	ordered := append([]float64(nil), values...)
	sort.Float64s(ordered)
	if len(ordered)%2 == 1 {
		return ordered[len(ordered)/2]
	}
	return (ordered[len(ordered)/2-1] + ordered[len(ordered)/2]) / 2
}

func tupleMultikeyScratchSpread(values []float64) float64 {
	if len(values) < 2 {
		return 0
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
	median := tupleMultikeyScratchMedian(values)
	if median == 0 {
		return 0
	}
	return (maximum - minimum) / median * 100
}

func tupleMultikeyScratchValues(samples []tupleMultikeySetSample, selectValue func(tupleMultikeySetSample) float64) []float64 {
	values := make([]float64, len(samples))
	for position, sample := range samples {
		values[position] = selectValue(sample)
	}
	return values
}

func tupleMultikeyScratchResourcesStable(samples []tupleMultikeySetSample) bool {
	if len(samples) < 2 {
		return true
	}
	bytesPerOp, allocsPerOp := samples[0].bytesPerOp, samples[0].allocsPerOp
	for _, sample := range samples[1:] {
		if sample.bytesPerOp != bytesPerOp || sample.allocsPerOp != allocsPerOp {
			return false
		}
	}
	return true
}

func tupleMultikeyScratchCheckStable(t *testing.T, label string, armA, armB []tupleMultikeySetSample, requireEqualResources bool) bool {
	t.Helper()
	if len(armA) != tupleMultikeyScratchAAPairs || len(armB) != tupleMultikeyScratchAAPairs {
		t.Fatalf("%s samples = %d/%d, want %d/%d", label, len(armA), len(armB), tupleMultikeyScratchAAPairs, tupleMultikeyScratchAAPairs)
	}
	ratios := make([]float64, len(armA))
	for position := range armA {
		if armA[position].nsPerOp == 0 {
			t.Fatalf("%s pair %d has zero ns/op", label, position)
		}
		ratios[position] = armB[position].nsPerOp / armA[position].nsPerOp
	}
	spreadA := tupleMultikeyScratchSpread(tupleMultikeyScratchValues(armA, func(sample tupleMultikeySetSample) float64 { return sample.nsPerOp }))
	spreadB := tupleMultikeyScratchSpread(tupleMultikeyScratchValues(armB, func(sample tupleMultikeySetSample) float64 { return sample.nsPerOp }))
	spreadRatio := tupleMultikeyScratchSpread(ratios)
	resourcesStable := tupleMultikeyScratchResourcesStable(armA) && tupleMultikeyScratchResourcesStable(armB)
	if requireEqualResources && (armA[0].bytesPerOp != armB[0].bytesPerOp || armA[0].allocsPerOp != armB[0].allocsPerOp) {
		resourcesStable = false
	}
	t.Logf("%s: A=%+v B=%+v spreads=%.2f%%/%.2f%% ratio=%.2f%% resources_stable=%t", label, armA, armB, spreadA, spreadB, spreadRatio, resourcesStable)
	return spreadA <= 5 && spreadB <= 5 && spreadRatio <= 5 && resourcesStable
}

func tupleMultikeyScratchRequireHost(t *testing.T, label string) {
	t.Helper()
	load1, runnable, limit, err := tupleMultikeyScratchHostGate()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%s host gate: load1=%.2f runnable=%d limit=%d", label, load1, runnable, limit)
	if load1 > float64(limit) || runnable > limit {
		t.Fatalf("%s host gate failed before timing: load1 %.2f and runnable %d must each be <= %d", label, load1, runnable, limit)
	}
}

func tupleMultikeyScratchCompare(t *testing.T, candidate tupleMultikeySetFunc, candidateName string) {
	t.Helper()
	tupleMultikeyScratchRequireHost(t, "initial")
	armA := make([]tupleMultikeySetSample, 0, tupleMultikeyScratchAAPairs)
	armB := make([]tupleMultikeySetSample, 0, tupleMultikeyScratchAAPairs)
	for pair := 0; pair < tupleMultikeyScratchAAPairs; pair++ {
		var sampleA, sampleB tupleMultikeySetSample
		var indexA, indexB *TupleMultikeyIndex
		var errA, errB error
		if pair%2 == 0 {
			sampleA, indexA, errA = tupleMultikeyScratchMeasure(tupleMultikeySetOriginal)
			sampleB, indexB, errB = tupleMultikeyScratchMeasure(tupleMultikeySetOriginal)
		} else {
			sampleB, indexB, errB = tupleMultikeyScratchMeasure(tupleMultikeySetOriginal)
			sampleA, indexA, errA = tupleMultikeyScratchMeasure(tupleMultikeySetOriginal)
		}
		if errA != nil || errB != nil {
			t.Fatalf("same-source pair %d errors = %v / %v", pair, errA, errB)
		}
		tupleMultikeySetAssertSameState(t, fmt.Sprintf("same-source pair %d", pair), indexA, indexB)
		armA = append(armA, sampleA)
		armB = append(armB, sampleB)
	}
	if !tupleMultikeyScratchCheckStable(t, "same-source", armA, armB, true) {
		t.Fatal("same-source A/A failed the 5% timing/resource gate; candidate comparison was skipped")
	}
	tupleMultikeyScratchRequireHost(t, "candidate")

	baseline := make([]tupleMultikeySetSample, 0, tupleMultikeyScratchAAPairs)
	candidateSamples := make([]tupleMultikeySetSample, 0, tupleMultikeyScratchAAPairs)
	for pair := 0; pair < tupleMultikeyScratchAAPairs; pair++ {
		var baselineSample, candidateSample tupleMultikeySetSample
		var baselineIndex, candidateIndex *TupleMultikeyIndex
		var baselineErr, candidateErr error
		if pair%2 == 0 {
			baselineSample, baselineIndex, baselineErr = tupleMultikeyScratchMeasure(tupleMultikeySetOriginal)
			candidateSample, candidateIndex, candidateErr = tupleMultikeyScratchMeasure(candidate)
		} else {
			candidateSample, candidateIndex, candidateErr = tupleMultikeyScratchMeasure(candidate)
			baselineSample, baselineIndex, baselineErr = tupleMultikeyScratchMeasure(tupleMultikeySetOriginal)
		}
		if baselineErr != nil || candidateErr != nil {
			t.Fatalf("candidate pair %d errors = %v / %v", pair, baselineErr, candidateErr)
		}
		tupleMultikeySetAssertSameState(t, fmt.Sprintf("candidate pair %d", pair), baselineIndex, candidateIndex)
		baseline = append(baseline, baselineSample)
		candidateSamples = append(candidateSamples, candidateSample)
	}
	if !tupleMultikeyScratchCheckStable(t, "baseline/candidate", baseline, candidateSamples, false) {
		t.Fatal("baseline/candidate timing or resource samples failed the 5% stability gate")
	}
	baselineMedian := tupleMultikeyScratchMedian(tupleMultikeyScratchValues(baseline, func(sample tupleMultikeySetSample) float64 { return sample.nsPerOp }))
	candidateMedian := tupleMultikeyScratchMedian(tupleMultikeyScratchValues(candidateSamples, func(sample tupleMultikeySetSample) float64 { return sample.nsPerOp }))
	baselineBytes := tupleMultikeyScratchMedian(tupleMultikeyScratchValues(baseline, func(sample tupleMultikeySetSample) float64 { return sample.bytesPerOp }))
	candidateBytes := tupleMultikeyScratchMedian(tupleMultikeyScratchValues(candidateSamples, func(sample tupleMultikeySetSample) float64 { return sample.bytesPerOp }))
	baselineAllocs := tupleMultikeyScratchMedian(tupleMultikeyScratchValues(baseline, func(sample tupleMultikeySetSample) float64 { return sample.allocsPerOp }))
	candidateAllocs := tupleMultikeyScratchMedian(tupleMultikeyScratchValues(candidateSamples, func(sample tupleMultikeySetSample) float64 { return sample.allocsPerOp }))
	t.Logf("%s candidate gate: baseline/candidate median ns/op=%.1f/%.1f bytes/op=%.1f/%.1f allocs/op=%.3f/%.3f", candidateName, baselineMedian, candidateMedian, baselineBytes, candidateBytes, baselineAllocs, candidateAllocs)
	if candidateMedian > baselineMedian*1.03 {
		t.Fatalf("%s candidate latency %.1f ns/op exceeds 3%% slowdown ceiling over %.1f ns/op", candidateName, candidateMedian, baselineMedian)
	}
	if candidateAllocs > baselineAllocs-1 || candidateBytes >= baselineBytes {
		t.Fatalf("%s candidate resources = %.3f allocs/op, %.1f bytes/op; want at least one fewer allocation and lower bytes than %.3f, %.1f", candidateName, candidateAllocs, candidateBytes, baselineAllocs, baselineBytes)
	}
}

func TestTupleMultikeySetSmallScratchCandidateAA(t *testing.T) {
	if os.Getenv("HATRIE_TUPLE_MULTIKEY_SCRATCH_CANDIDATE_AA") != "1" {
		t.Skip("set HATRIE_TUPLE_MULTIKEY_SCRATCH_CANDIDATE_AA=1 to run the registered timing schedule")
	}
	tupleMultikeyScratchCompare(t, tupleMultikeySetSmallScratch, "test-only small scratch")
}

func TestTupleMultikeySetSmallScratchProductionAA(t *testing.T) {
	if os.Getenv("HATRIE_TUPLE_MULTIKEY_SCRATCH_PRODUCTION_AA") != "1" {
		t.Skip("set HATRIE_TUPLE_MULTIKEY_SCRATCH_PRODUCTION_AA=1 to run the registered timing schedule")
	}
	tupleMultikeyScratchCompare(t, func(index *TupleMultikeyIndex, id uint64, keys []TupleFieldValue) error {
		return index.Set(id, keys)
	}, "production small scratch")
}
