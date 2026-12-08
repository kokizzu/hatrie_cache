package hatDataStructure

import (
	"math/bits"
	"os"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

func TestCHU13MatchAnyPairwiseUnionCandidateParity(t *testing.T) {
	var nilIndex *TokenPostingsIndex
	assertParity := func(stage string, index *TokenPostingsIndex) {
		t.Helper()
		queries := []string{
			"",
			"!!!",
			"absent",
			"absent denseLeft",
			"common",
			"COMMON common",
			"smallA smallB",
			"denseArray smallB",
			"smallA denseLeft",
			"denseLeft denseOther",
			"boundaryA boundaryB",
			"smallA smallB common",
			"reusedTerm denseLeft",
		}
		for _, query := range queries {
			seed := []uint32{^uint32(0), 17}
			want := chu13MatchAnyReference(index, append([]uint32(nil), seed...), query)
			production := index.MatchAnyInto(append([]uint32(nil), seed...), query)
			if !reflect.DeepEqual(production, want) {
				t.Fatalf("%s production query %q = %v, want %v", stage, query, production, want)
			}
			candidate := chu13MatchAnyPairwiseCandidate(index, append([]uint32(nil), seed...), query)
			if !reflect.DeepEqual(candidate, want) {
				t.Fatalf("%s candidate query %q = %v, want %v", stage, query, candidate, want)
			}
			if !reflect.DeepEqual(candidate[:len(seed)], seed) {
				t.Fatalf("%s candidate query %q changed destination prefix: %v", stage, query, candidate[:len(seed)])
			}
			for i := len(seed) + 1; i < len(candidate); i++ {
				if candidate[i-1] >= candidate[i] {
					t.Fatalf("%s candidate query %q is not strictly ascending at %d: %v", stage, query, i, candidate[len(seed):])
				}
			}
		}
	}

	assertParity("nil index", nilIndex)
	index := chu13MatchAnyPairwiseIndex()
	chu13RequireMatchAnyContainer(t, index, "smalla", false)
	chu13RequireMatchAnyContainer(t, index, "densearray", false)
	chu13RequireMatchAnyContainer(t, index, "denseleft", true)
	chu13RequireMatchAnyContainer(t, index, "denseother", true)
	if got := index.postings[index.termIDs["boundarya"]].ContainerCount(); got < 3 {
		t.Fatalf("boundaryA container count = %d, want at least 3", got)
	}
	assertParity("initial", index)

	index.Upsert(1234, "smallB denseArray denseOther replacement")
	if !index.Delete(1235) {
		t.Fatal("Delete(1235) = false, want true")
	}
	index.Upsert(7000, "retiredTerm")
	retiredID := index.termIDs["retiredterm"]
	if !index.Delete(7000) {
		t.Fatal("Delete(7000) = false, want true")
	}
	index.Upsert(7001, "reusedTerm")
	if got := index.termIDs["reusedterm"]; got != retiredID {
		t.Fatalf("reused term ID = %d, want released ID %d", got, retiredID)
	}
	assertParity("after update, delete, and term reuse", index)

	index.Clear()
	assertParity("after clear", index)
}

func chu13MatchAnyReference(index *TokenPostingsIndex, dst []uint32, query string) []uint32 {
	if index == nil {
		return dst
	}
	tokens := tokenPostingsTokens(query)
	if len(tokens) == 0 {
		return dst
	}

	index.mu.RLock()
	defer index.mu.RUnlock()
	termIDs := index.lookupTermIDsLocked(tokens)
	if len(termIDs) == 0 {
		return dst
	}
	if len(termIDs) == 1 {
		return appendTokenPostingRows(dst, index.postings[termIDs[0]])
	}
	union := NewRoaringBitmap()
	for _, termID := range termIDs {
		visitTokenPostingRows(index.postings[termID], func(row uint32) bool {
			union.Add(row)
			return true
		})
	}
	return appendTokenPostingRows(dst, union)
}

func chu13MatchAnyPairwiseCandidate(index *TokenPostingsIndex, dst []uint32, query string) []uint32 {
	if index == nil {
		return dst
	}
	tokens := tokenPostingsTokens(query)
	if len(tokens) == 0 {
		return dst
	}

	index.mu.RLock()
	defer index.mu.RUnlock()
	termIDs := index.lookupTermIDsLocked(tokens)
	switch len(termIDs) {
	case 0:
		return dst
	case 1:
		return appendTokenPostingRows(dst, index.postings[termIDs[0]])
	case 2:
		return chu13AppendRoaringPairUnion(dst, index.postings[termIDs[0]], index.postings[termIDs[1]])
	default:
		union := NewRoaringBitmap()
		for _, termID := range termIDs {
			visitTokenPostingRows(index.postings[termID], func(row uint32) bool {
				union.Add(row)
				return true
			})
		}
		return appendTokenPostingRows(dst, union)
	}
}

func chu13AppendRoaringPairUnion(dst []uint32, left, right RoaringBitmap) []uint32 {
	leftIndex, rightIndex := 0, 0
	for leftIndex < len(left.containers) && rightIndex < len(right.containers) {
		leftContainer := &left.containers[leftIndex]
		rightContainer := &right.containers[rightIndex]
		switch {
		case leftContainer.key < rightContainer.key:
			dst = leftContainer.appendValues(dst)
			leftIndex++
		case rightContainer.key < leftContainer.key:
			dst = rightContainer.appendValues(dst)
			rightIndex++
		default:
			dst = chu13AppendRoaringContainerUnion(dst, leftContainer.key, leftContainer, rightContainer)
			leftIndex++
			rightIndex++
		}
	}
	for ; leftIndex < len(left.containers); leftIndex++ {
		dst = left.containers[leftIndex].appendValues(dst)
	}
	for ; rightIndex < len(right.containers); rightIndex++ {
		dst = right.containers[rightIndex].appendValues(dst)
	}
	return dst
}

func chu13AppendRoaringContainerUnion(dst []uint32, key uint16, left, right *roaringBitmapContainer) []uint32 {
	leftCursor := chu13RoaringContainerCursor{container: left}
	rightCursor := chu13RoaringContainerCursor{container: right}
	leftValue, hasLeft := leftCursor.next()
	rightValue, hasRight := rightCursor.next()
	base := uint32(key) << 16
	for hasLeft && hasRight {
		switch {
		case leftValue < rightValue:
			dst = append(dst, base|uint32(leftValue))
			leftValue, hasLeft = leftCursor.next()
		case rightValue < leftValue:
			dst = append(dst, base|uint32(rightValue))
			rightValue, hasRight = rightCursor.next()
		default:
			dst = append(dst, base|uint32(leftValue))
			leftValue, hasLeft = leftCursor.next()
			rightValue, hasRight = rightCursor.next()
		}
	}
	for hasLeft {
		dst = append(dst, base|uint32(leftValue))
		leftValue, hasLeft = leftCursor.next()
	}
	for hasRight {
		dst = append(dst, base|uint32(rightValue))
		rightValue, hasRight = rightCursor.next()
	}
	return dst
}

type chu13RoaringContainerCursor struct {
	container  *roaringBitmapContainer
	arrayIndex int
	wordIndex  int
	wordBase   uint32
	word       uint64
}

func (cursor *chu13RoaringContainerCursor) next() (uint16, bool) {
	if cursor.container.bits == nil {
		if cursor.arrayIndex >= len(cursor.container.values) {
			return 0, false
		}
		value := cursor.container.values[cursor.arrayIndex]
		cursor.arrayIndex++
		return value, true
	}
	for {
		if cursor.word != 0 {
			value := cursor.wordBase + uint32(bits.TrailingZeros64(cursor.word))
			cursor.word &= cursor.word - 1
			return uint16(value), true
		}
		if cursor.wordIndex >= len(cursor.container.bits) {
			return 0, false
		}
		cursor.wordBase = uint32(cursor.wordIndex * 64)
		cursor.word = cursor.container.bits[cursor.wordIndex]
		cursor.wordIndex++
	}
}

func chu13MatchAnyPairwiseIndex() *TokenPostingsIndex {
	index := NewTokenPostingsIndex()
	for row := uint32(0); row < 6000; row++ {
		var tokens []string
		if row < 180 {
			tokens = append(tokens, "smallA")
		}
		if row < 300 && row%3 == 0 {
			tokens = append(tokens, "smallB")
		}
		if row < 3200 {
			tokens = append(tokens, "denseArray")
		}
		tokens = append(tokens, "denseLeft")
		if row%5 != 0 {
			tokens = append(tokens, "denseOther")
		}
		if row%7 == 0 {
			tokens = append(tokens, "common")
		}
		index.Upsert(row, strings.Join(tokens, " "))
	}
	index.Upsert(65535, "boundaryA denseLeft denseOther")
	index.Upsert(65536, "boundaryA boundaryB denseLeft denseOther")
	index.Upsert(0xFFFF0000, "boundaryA boundaryB denseLeft denseOther")
	index.Upsert(^uint32(0), "boundaryA boundaryB denseLeft denseOther")
	return index
}

func chu13RequireMatchAnyContainer(t *testing.T, index *TokenPostingsIndex, token string, wantBitmap bool) {
	t.Helper()
	termID, ok := index.termIDs[token]
	if !ok {
		t.Fatalf("fixture term %q is missing", token)
	}
	info := index.postings[termID].Info()
	if gotBitmap := info.BitmapContainers > 0; gotBitmap != wantBitmap {
		t.Fatalf("fixture term %q bitmap container presence = %t, want %t (info=%+v)", token, gotBitmap, wantBitmap, info)
	}
}

var chu13MatchAnyPairwiseUnionSink uint64

type chu13MatchAnyWorkload struct {
	name  string
	query string
}

func TestCHU13MatchAnyPinnedHostGateCPULimit(t *testing.T) {
	chu13MatchAnyVerifySingleCPU(t)

	configured := os.Getenv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT")
	if configured == "" {
		t.Fatal("pinned runner did not pass the pre-pin host CPU limit")
	}
	want, err := strconv.Atoi(configured)
	if err != nil || want < 1 {
		t.Fatalf("invalid pre-pin host CPU limit %q", configured)
	}
	if got := chu13MatchAnyHostCPULimit(t); got != want {
		t.Fatalf("host gate CPU limit = %d, want pre-pin limit %d (runtime.NumCPU=%d)", got, want, runtime.NumCPU())
	}
	t.Logf("CHU13_MATCHANY_HOST_CPU_LIMIT pre_pin=%d runtime_num_cpu=%d", want, runtime.NumCPU())
}

func TestCHU13MatchAnyPairwiseUnionCalibration(t *testing.T) {
	if os.Getenv("HATRIE_CHU13_MATCHANY_AA") != "1" {
		t.Skip("set HATRIE_CHU13_MATCHANY_AA=1 through the cleanup-owning Make target")
	}
	chu13MatchAnyVerifySingleCPU(t)
	if !chu13MatchAnyHostEligible(t, "before A/A") {
		t.Skip("host gate failed before A/A; no corpus setup or timing ran")
	}

	index := buildCH025TokenPostingsIndex(ch025BenchmarkDocuments())
	workloads := []chu13MatchAnyWorkload{
		{name: "needle-rare-sparse-overlap", query: "needle rare"},
		{name: "common-needle-dense-overlap", query: "common needle"},
	}
	for _, workload := range workloads {
		want := chu13MatchAnyReference(index, nil, workload.query)
		if got := index.MatchAnyInto(nil, workload.query); !reflect.DeepEqual(got, want) {
			t.Fatalf("production parity before timing for %s: got %d rows, want %d", workload.name, len(got), len(want))
		}
		if got := chu13MatchAnyPairwiseCandidate(index, nil, workload.query); !reflect.DeepEqual(got, want) {
			t.Fatalf("candidate parity before timing for %s: got %d rows, want %d", workload.name, len(got), len(want))
		}
	}

	t.Log("CHU13_MATCHANY_PHASE=A/A pairs=8 arm=production-or-exact-frozen-copy")
	for _, workload := range workloads {
		current, frozen, ratios := chu13MatchAnySourceAA(t, index, workload)
		if !chu13MatchAllStable(current, frozen, ratios) {
			t.Fatalf("A/A stability failed for %s; candidate timing must not run", workload.name)
		}
	}
	if !chu13MatchAnyHostEligible(t, "before candidate timing") {
		t.Fatalf("host gate failed after A/A; candidate timing did not run")
	}

	t.Log("CHU13_MATCHANY_PHASE=candidate pairs=8 arm=frozen-reference-or-pairwise-union")
	for _, workload := range workloads {
		frozen, candidate, ratios := chu13MatchAnyCandidateComparison(t, index, workload)
		if !chu13MatchAllStable(frozen, candidate, ratios) {
			t.Fatalf("candidate comparison stability failed for %s", workload.name)
		}
		frozenAllocs := chu13MatchAllMedianInt(frozen, func(sample chu13MatchAllMeasurement) int64 { return sample.allocs })
		candidateAllocs := chu13MatchAllMedianInt(candidate, func(sample chu13MatchAllMeasurement) int64 { return sample.allocs })
		if candidateAllocs > frozenAllocs-1 {
			t.Fatalf("candidate did not remove at least one allocation/op for %s", workload.name)
		}
		frozenBytes := chu13MatchAllMedianUint(frozen, func(sample chu13MatchAllMeasurement) uint64 { return sample.bytes })
		candidateBytes := chu13MatchAllMedianUint(candidate, func(sample chu13MatchAllMeasurement) uint64 { return sample.bytes })
		if candidateBytes > frozenBytes {
			t.Fatalf("candidate increased bytes/op for %s", workload.name)
		}
		frozenNS := chu13MatchAllMedianInt(frozen, func(sample chu13MatchAllMeasurement) int64 { return sample.nsPerOp })
		candidateNS := chu13MatchAllMedianInt(candidate, func(sample chu13MatchAllMeasurement) int64 { return sample.nsPerOp })
		if float64(candidateNS) > float64(frozenNS)*1.03 {
			t.Fatalf("candidate exceeded the 3%% latency regression limit for %s", workload.name)
		}
	}
}

func chu13MatchAnySourceAA(t *testing.T, index *TokenPostingsIndex, workload chu13MatchAnyWorkload) ([]chu13MatchAllMeasurement, []chu13MatchAllMeasurement, []float64) {
	t.Helper()
	current := make([]chu13MatchAllMeasurement, 0, 8)
	frozen := make([]chu13MatchAllMeasurement, 0, 8)
	ratios := make([]float64, 0, 8)
	for pair := 0; pair < 8; pair++ {
		var a, b chu13MatchAllMeasurement
		if pair%2 == 0 {
			a = chu13MeasureMatchAny(chu13MatchAnyProduction, index, workload.query)
			b = chu13MeasureMatchAny(chu13MatchAnyReference, index, workload.query)
		} else {
			b = chu13MeasureMatchAny(chu13MatchAnyReference, index, workload.query)
			a = chu13MeasureMatchAny(chu13MatchAnyProduction, index, workload.query)
		}
		current = append(current, a)
		frozen = append(frozen, b)
		ratios = append(ratios, float64(b.nsPerOp)/float64(a.nsPerOp))
		t.Logf("CHU13_MATCHANY_AA workload=%s pair=%02d current_ns=%d frozen_ns=%d ratio=%.5f current_B=%d frozen_B=%d current_allocs=%d frozen_allocs=%d", workload.name, pair+1, a.nsPerOp, b.nsPerOp, ratios[len(ratios)-1], a.bytes, b.bytes, a.allocs, b.allocs)
	}
	return current, frozen, ratios
}

func chu13MatchAnyCandidateComparison(t *testing.T, index *TokenPostingsIndex, workload chu13MatchAnyWorkload) ([]chu13MatchAllMeasurement, []chu13MatchAllMeasurement, []float64) {
	t.Helper()
	frozen := make([]chu13MatchAllMeasurement, 0, 8)
	candidate := make([]chu13MatchAllMeasurement, 0, 8)
	ratios := make([]float64, 0, 8)
	for pair := 0; pair < 8; pair++ {
		var a, b chu13MatchAllMeasurement
		if pair%2 == 0 {
			a = chu13MeasureMatchAny(chu13MatchAnyReference, index, workload.query)
			b = chu13MeasureMatchAny(chu13MatchAnyPairwiseCandidate, index, workload.query)
		} else {
			b = chu13MeasureMatchAny(chu13MatchAnyPairwiseCandidate, index, workload.query)
			a = chu13MeasureMatchAny(chu13MatchAnyReference, index, workload.query)
		}
		frozen = append(frozen, a)
		candidate = append(candidate, b)
		ratios = append(ratios, float64(b.nsPerOp)/float64(a.nsPerOp))
		t.Logf("CHU13_MATCHANY_CANDIDATE workload=%s pair=%02d frozen_ns=%d candidate_ns=%d ratio=%.5f frozen_B=%d candidate_B=%d frozen_allocs=%d candidate_allocs=%d", workload.name, pair+1, a.nsPerOp, b.nsPerOp, ratios[len(ratios)-1], a.bytes, b.bytes, a.allocs, b.allocs)
	}
	return frozen, candidate, ratios
}

func chu13MeasureMatchAny(match func(*TokenPostingsIndex, []uint32, string) []uint32, index *TokenPostingsIndex, query string) chu13MatchAllMeasurement {
	result := testing.Benchmark(func(b *testing.B) {
		dst := make([]uint32, 0, index.Len())
		b.ReportAllocs()
		b.ResetTimer()
		for iteration := 0; iteration < b.N; iteration++ {
			dst = match(index, dst[:0], query)
			chu13MatchAnyPairwiseUnionSink = uint64(len(dst))
		}
	})
	return chu13MatchAllMeasurement{
		nsPerOp: result.NsPerOp(),
		bytes:   uint64(result.AllocedBytesPerOp()),
		allocs:  result.AllocsPerOp(),
	}
}

func chu13MatchAnyProduction(index *TokenPostingsIndex, dst []uint32, query string) []uint32 {
	return index.MatchAnyInto(dst, query)
}

func chu13MatchAnyVerifySingleCPU(t *testing.T) {
	t.Helper()
	status, err := os.ReadFile("/proc/self/status")
	if err != nil {
		t.Fatalf("read process CPU mask: %v", err)
	}
	for _, line := range strings.Split(string(status), "\n") {
		if !strings.HasPrefix(line, "Cpus_allowed_list:") {
			continue
		}
		allowed := strings.TrimSpace(strings.TrimPrefix(line, "Cpus_allowed_list:"))
		if allowed == "" || strings.ContainsAny(allowed, ",- ") {
			t.Fatalf("Go test is not pinned to exactly one CPU: %q", allowed)
		}
		t.Logf("CHU13_MATCHANY_PROCESS cpu=%s", allowed)
		return
	}
	t.Fatal("Cpus_allowed_list missing from /proc/self/status")
}

func chu13MatchAnyHostEligible(t *testing.T, phase string) bool {
	t.Helper()
	loadavg, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		t.Fatalf("read host load: %v", err)
	}
	fields := strings.Fields(string(loadavg))
	if len(fields) < 4 {
		t.Fatalf("unexpected /proc/loadavg: %q", loadavg)
	}
	load1, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		t.Fatalf("parse load1: %v", err)
	}
	runnableText := strings.SplitN(fields[3], "/", 2)[0]
	runnable, err := strconv.Atoi(runnableText)
	if err != nil {
		t.Fatalf("parse runnable task count: %v", err)
	}
	logicalCPUs := chu13MatchAnyHostCPULimit(t)
	t.Logf("CHU13_MATCHANY_HOST_GATE phase=%s load1=%.2f runnable=%d limit=%d/%d", phase, load1, runnable, logicalCPUs, logicalCPUs)
	return load1 <= float64(logicalCPUs) && runnable <= logicalCPUs
}

func chu13MatchAnyHostCPULimit(t *testing.T) int {
	t.Helper()
	configured := os.Getenv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT")
	if configured == "" {
		return runtime.NumCPU()
	}
	limit, err := strconv.Atoi(configured)
	if err != nil || limit < 1 {
		t.Fatalf("invalid pre-pin host CPU limit %q", configured)
	}
	return limit
}
