package hatDataStructure

import (
	"reflect"
	"testing"
	"time"
)

var benchmarkSparseBitsetAppendBuildSink SparseBitset

type sparseBitsetAppendStep struct {
	add   bool
	value uint64
}

func sparseBitsetAddMonotonicAppendReference(bitset *SparseBitset, value uint64) bool {
	key, low := sparseBitsetSplit(value)
	idx, found := bitset.findContainer(key)
	if !found {
		container := sparseBitsetContainer{key: key}
		container.add(low)
		bitset.containers = insertSparseBitsetContainer(bitset.containers, idx, container)
		bitset.count++
		return true
	}
	if bitset.containers[idx].add(low) {
		bitset.count++
		return true
	}
	return false
}

func sparseBitsetAddMonotonicAppendCandidate(bitset *SparseBitset, value uint64) bool {
	key, low := sparseBitsetSplit(value)
	containers := bitset.containers
	last := len(containers) - 1
	if last < 0 || key > containers[last].key {
		container := sparseBitsetContainer{key: key}
		container.add(low)
		bitset.containers = append(containers, container)
		bitset.count++
		return true
	}
	idx, found := bitset.findContainer(key)
	if !found {
		container := sparseBitsetContainer{key: key}
		container.add(low)
		bitset.containers = insertSparseBitsetContainer(containers, idx, container)
		bitset.count++
		return true
	}
	if bitset.containers[idx].add(low) {
		bitset.count++
		return true
	}
	return false
}

func TestSparseBitsetMonotonicContainerAppendParity(t *testing.T) {
	steps := []sparseBitsetAppendStep{
		{add: true, value: uint64(7)<<sparseBitsetContainerBits | 5},
		{add: true, value: uint64(7)<<sparseBitsetContainerBits | 5},  // duplicate first value
		{add: true, value: uint64(8)<<sparseBitsetContainerBits | 1},  // ascending key
		{add: true, value: uint64(8)<<sparseBitsetContainerBits | 3},  // same last container
		{add: true, value: uint64(8)<<sparseBitsetContainerBits | 1},  // duplicate in last container
		{add: true, value: uint64(10)<<sparseBitsetContainerBits | 2}, // ascending key
		{add: true, value: uint64(4)<<sparseBitsetContainerBits | 9},  // lower out-of-order key
		{add: true, value: uint64(8)<<sparseBitsetContainerBits | 7},  // existing middle key
		{add: true, value: uint64(9)<<sparseBitsetContainerBits | 1},  // middle out-of-order key
		{add: false, value: uint64(8)<<sparseBitsetContainerBits | 3},
		{add: false, value: uint64(99)<<sparseBitsetContainerBits | 1}, // missing key
		{add: false, value: uint64(7)<<sparseBitsetContainerBits | 5},  // remove container
		{add: false, value: uint64(8)<<sparseBitsetContainerBits | 1},
		{add: false, value: uint64(8)<<sparseBitsetContainerBits | 7},  // remove middle container
		{add: false, value: uint64(10)<<sparseBitsetContainerBits | 2}, // remove last container
		{add: false, value: uint64(4)<<sparseBitsetContainerBits | 9},  // empty set
		{add: true, value: uint64(12) << sparseBitsetContainerBits},    // first insert after empty
		{add: true, value: uint64(1)<<sparseBitsetContainerBits | 1},   // lower than last
		{add: true, value: uint64(12) << sparseBitsetContainerBits},    // duplicate last
	}

	var reference, candidate, production SparseBitset
	checked := make([]uint64, 0, len(steps)+4)
	for _, step := range steps {
		checked = append(checked, step.value)
	}
	checked = append(checked, 0, 1<<sparseBitsetContainerBits, 99<<sparseBitsetContainerBits, ^uint64(0))

	for index, step := range steps {
		var want bool
		if step.add {
			want = sparseBitsetAddMonotonicAppendReference(&reference, step.value)
		} else {
			want = reference.remove(step.value)
		}

		var gotCandidate, gotProduction bool
		if step.add {
			gotCandidate = sparseBitsetAddMonotonicAppendCandidate(&candidate, step.value)
			gotProduction = production.add(step.value)
		} else {
			gotCandidate = candidate.remove(step.value)
			gotProduction = production.remove(step.value)
		}
		if gotCandidate != want || gotProduction != want {
			t.Fatalf("step %d result: reference=%t candidate=%t production=%t", index, want, gotCandidate, gotProduction)
		}

		assertSparseBitsetAppendState(t, index, "candidate", &reference, &candidate, checked)
		assertSparseBitsetAppendState(t, index, "production", &reference, &production, checked)
	}
}

func assertSparseBitsetAppendState(t *testing.T, step int, name string, want, got *SparseBitset, checked []uint64) {
	t.Helper()
	if want.Count() != got.Count() || want.ContainerCount() != got.ContainerCount() {
		t.Fatalf("step %d %s count/container count = %d/%d, want %d/%d", step, name, got.Count(), got.ContainerCount(), want.Count(), want.ContainerCount())
	}
	if gotValues, wantValues := got.Values(), want.Values(); !reflect.DeepEqual(gotValues, wantValues) {
		t.Fatalf("step %d %s Values() = %#v, want %#v", step, name, gotValues, wantValues)
	}
	wantSnapshot, gotSnapshot := want.Snapshot(), got.Snapshot()
	if !reflect.DeepEqual(gotSnapshot, wantSnapshot) {
		t.Fatalf("step %d %s Snapshot() differs from reference", step, name)
	}
	if gotInfo, wantInfo := got.Info(), want.Info(); gotInfo != wantInfo {
		t.Fatalf("step %d %s Info() = %#v, want %#v", step, name, gotInfo, wantInfo)
	}
	if err := ValidateSparseBitsetSnapshot(gotSnapshot); err != nil {
		t.Fatalf("step %d %s snapshot validation: %v", step, name, err)
	}
	restored, err := NewSparseBitsetFromSnapshot(gotSnapshot)
	if err != nil {
		t.Fatalf("step %d %s snapshot restore: %v", step, name, err)
	}
	if gotValues, wantValues := restored.Values(), want.Values(); !reflect.DeepEqual(gotValues, wantValues) {
		t.Fatalf("step %d %s restored Values() = %#v, want %#v", step, name, gotValues, wantValues)
	}
	for _, value := range checked {
		if gotContains, wantContains := got.Contains(value), want.Contains(value); gotContains != wantContains {
			t.Fatalf("step %d %s Contains(%d) = %t, want %t", step, name, value, gotContains, wantContains)
		}
	}
}

type sparseBitsetAppendWorkload struct {
	name   string
	values []uint64
}

func sparseBitsetMonotonicAppendWorkloads() []sparseBitsetAppendWorkload {
	ascending := func(count int) []uint64 {
		values := make([]uint64, count)
		for index := range values {
			values[index] = uint64(index) << sparseBitsetContainerBits
		}
		return values
	}
	descending := func(count int) []uint64 {
		values := make([]uint64, count)
		for index := range values {
			values[index] = uint64(count-index) << sparseBitsetContainerBits
		}
		return values
	}
	sameContainer := make([]uint64, SparseBitsetArrayMaxSize)
	for index := range sameContainer {
		sameContainer[index] = uint64(index)
	}
	return []sparseBitsetAppendWorkload{
		{name: "ascending_16384", values: ascending(1 << 14)},
		{name: "ascending_256", values: ascending(256)},
		{name: "descending_256", values: descending(256)},
		{name: "single_container_4096", values: sameContainer},
	}
}

func sparseBitsetBuildMonotonicAppendReference(values []uint64) SparseBitset {
	var bitset SparseBitset
	for _, value := range values {
		sparseBitsetAddMonotonicAppendReference(&bitset, value)
	}
	return bitset
}

func sparseBitsetBuildMonotonicAppendCandidate(values []uint64) SparseBitset {
	var bitset SparseBitset
	for _, value := range values {
		sparseBitsetAddMonotonicAppendCandidate(&bitset, value)
	}
	return bitset
}

func benchmarkSparseBitsetMonotonicAppendPair(b *testing.B, values []uint64, armA, armB func([]uint64) SparseBitset) {
	b.ReportAllocs()
	var elapsedA, elapsedB time.Duration
	for iteration := 0; iteration < b.N; iteration++ {
		if iteration&1 == 0 {
			started := time.Now()
			benchmarkSparseBitsetAppendBuildSink = armA(values)
			elapsedA += time.Since(started)
			started = time.Now()
			benchmarkSparseBitsetAppendBuildSink = armB(values)
			elapsedB += time.Since(started)
		} else {
			started := time.Now()
			benchmarkSparseBitsetAppendBuildSink = armB(values)
			elapsedB += time.Since(started)
			started = time.Now()
			benchmarkSparseBitsetAppendBuildSink = armA(values)
			elapsedA += time.Since(started)
		}
	}
	pairs := float64(b.N)
	b.ReportMetric(float64(elapsedA.Nanoseconds())/pairs, "a-ns/build")
	b.ReportMetric(float64(elapsedB.Nanoseconds())/pairs, "b-ns/build")
	b.ReportMetric(float64(elapsedB)/float64(elapsedA), "b/a")
}

func BenchmarkSparseBitsetMonotonicContainerAppendOriginalAA(b *testing.B) {
	for _, workload := range sparseBitsetMonotonicAppendWorkloads() {
		b.Run(workload.name, func(b *testing.B) {
			benchmarkSparseBitsetMonotonicAppendPair(b, workload.values, sparseBitsetBuildMonotonicAppendReference, sparseBitsetBuildMonotonicAppendReference)
		})
	}
}

func BenchmarkSparseBitsetMonotonicContainerAppendCandidate(b *testing.B) {
	for _, workload := range sparseBitsetMonotonicAppendWorkloads() {
		b.Run(workload.name, func(b *testing.B) {
			benchmarkSparseBitsetMonotonicAppendPair(b, workload.values, sparseBitsetBuildMonotonicAppendReference, sparseBitsetBuildMonotonicAppendCandidate)
		})
	}
}
