package hatDataStructure

import (
	"container/heap"
	"fmt"
	"math"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
)

func TestCHU48RankedOutputReuseIdenticalAAArmsShareCallable(t *testing.T) {
	arms := chu48RankedOutputReuseIdenticalAAArms()
	if arms[0].name != "A_live" || arms[1].name != "B_same_live" {
		t.Fatalf("unexpected identical-source arms: %q, %q", arms[0].name, arms[1].name)
	}
	if arms[0].run == nil || arms[1].run == nil {
		t.Fatal("identical-source control arm has no callable")
	}
	if reflect.ValueOf(arms[0].run).Pointer() != reflect.ValueOf(arms[1].run).Pointer() {
		t.Fatal("unchanged-source A/A arms must use the same callable")
	}
}

func TestCHU48RankedOutputReuseCandidateParity(t *testing.T) {
	documents := ch025BenchmarkDocuments()[:10_000]
	index := buildCHU48RankedTokenPostingsIndex(documents)
	prefix := []TokenPostingsRankedRow{
		{Row: 9001, Score: 91.25},
		{Row: 9002, Score: 92.5},
		{Row: 9003, Score: 93.75},
	}

	for _, limit := range []int{10, 100} {
		options := TokenPostingsRankOptions{Limit: limit}
		destinations := []struct {
			name string
			dst  []TokenPostingsRankedRow
		}{
			{name: "nil destination"},
			{name: "empty reusable destination", dst: make([]TokenPostingsRankedRow, 0, limit)},
			{name: "prefix and reusable capacity", dst: append(make([]TokenPostingsRankedRow, 0, len(prefix)+limit), prefix...)},
		}
		for _, destination := range destinations {
			t.Run(destination.name+"/limit_"+rankedOutputReuseLimitName(limit), func(t *testing.T) {
				assertCHU48RankedOutputReuseParity(t, index, "needle rare", options, destination.dst)
			})
		}
	}

	t.Run("row id tie order and top k", func(t *testing.T) {
		tieIndex := NewRankedTokenPostingsIndex()
		for _, row := range []uint32{50, 9, 1, 20, math.MaxUint32} {
			tieIndex.Upsert(row, "same same")
		}
		got, err := assertCHU48RankedOutputReuseParity(t, tieIndex, "same", TokenPostingsRankOptions{Limit: 2}, nil)
		if err != nil {
			t.Fatalf("ranked output reuse returned error: %v", err)
		}
		if rows := rankedTokenPostingRows(got); len(rows) != 2 || rows[0] != 1 || rows[1] != 9 {
			t.Fatalf("tied top-K row IDs = %v, want [1 9]", rows)
		}
	})

	t.Run("tokenless and invalid options", func(t *testing.T) {
		assertCHU48RankedOutputReuseParity(t, index, "!!!", TokenPostingsRankOptions{Limit: 10}, prefix)
		assertCHU48RankedOutputReuseParity(t, index, "needle", TokenPostingsRankOptions{Limit: -1}, prefix)
		assertCHU48RankedOutputReuseParity(t, index, "needle", TokenPostingsRankOptions{K1: -1}, prefix)
		assertCHU48RankedOutputReuseParity(t, index, "needle", TokenPostingsRankOptions{B: 2}, prefix)
	})

	t.Run("nil disabled and empty indexes", func(t *testing.T) {
		assertCHU48RankedOutputReuseParity(t, nil, "needle", TokenPostingsRankOptions{Limit: 10}, prefix)
		plain := NewTokenPostingsIndex()
		plain.Upsert(1, "needle rare")
		assertCHU48RankedOutputReuseParity(t, plain, "needle", TokenPostingsRankOptions{Limit: 10}, prefix)
		assertCHU48RankedOutputReuseParity(t, NewRankedTokenPostingsIndex(), "needle", TokenPostingsRankOptions{Limit: 10}, prefix)
	})

	t.Run("update delete clear lifecycle", func(t *testing.T) {
		lifecycle := NewRankedTokenPostingsIndex()
		lifecycle.Upsert(1, "needle common")
		lifecycle.Upsert(2, "needle rare")
		assertCHU48RankedOutputReuseParity(t, lifecycle, "needle common", TokenPostingsRankOptions{Limit: 10}, prefix)
		lifecycle.Upsert(1, "needle rare rare")
		assertCHU48RankedOutputReuseParity(t, lifecycle, "needle rare", TokenPostingsRankOptions{Limit: 10}, prefix)
		lifecycle.Delete(2)
		assertCHU48RankedOutputReuseParity(t, lifecycle, "needle rare", TokenPostingsRankOptions{Limit: 10}, prefix)
		lifecycle.Clear()
		assertCHU48RankedOutputReuseParity(t, lifecycle, "needle rare", TokenPostingsRankOptions{Limit: 10}, prefix)
		lifecycle.Upsert(3, "needle after clear")
		assertCHU48RankedOutputReuseParity(t, lifecycle, "needle after", TokenPostingsRankOptions{Limit: 10}, prefix)
	})
}

func assertCHU48RankedOutputReuseParity(t *testing.T, index *TokenPostingsIndex, query string, options TokenPostingsRankOptions, dst []TokenPostingsRankedRow) ([]TokenPostingsRankedRow, error) {
	t.Helper()
	productionDst := cloneCHU48RankedDestination(dst)
	referenceDst := cloneCHU48RankedDestination(dst)
	candidateDst := cloneCHU48RankedDestination(dst)

	production, productionErr := index.MatchRankedInto(productionDst, query, options)
	reference, referenceErr := chu48RankedExhaustiveReference(index, referenceDst, query, options)
	candidate, candidateErr := chu48RankedOutputReuseCandidate(index, candidateDst, query, options)
	if !errorsSame(productionErr, referenceErr) || !errorsSame(candidateErr, referenceErr) {
		t.Fatalf("production/reference/candidate errors = %v/%v/%v", productionErr, referenceErr, candidateErr)
	}
	if !sameCHU48RankedRows(production, reference) || !sameCHU48RankedRows(candidate, reference) {
		t.Fatalf("production/reference/candidate rows differ for %q with %+v\nproduction: %v\nreference: %v\ncandidate: %v", query, options, production, reference, candidate)
	}
	if len(dst) > 0 && !sameCHU48RankedRows(candidate[:len(dst)], dst) {
		t.Fatalf("candidate changed destination prefix: got %v, want %v", candidate[:len(dst)], dst)
	}
	return candidate, candidateErr
}

func cloneCHU48RankedDestination(dst []TokenPostingsRankedRow) []TokenPostingsRankedRow {
	if dst == nil {
		return nil
	}
	clone := make([]TokenPostingsRankedRow, len(dst), cap(dst))
	copy(clone, dst)
	return clone
}

func rankedOutputReuseLimitName(limit int) string {
	if limit == 10 {
		return "10"
	}
	return "100"
}

// chu48RankedOutputReuseCandidate freezes the current scoring path and changes
// only final output assembly: it sorts the private top-K heap in place.
func chu48RankedOutputReuseCandidate(index *TokenPostingsIndex, dst []TokenPostingsRankedRow, query string, options TokenPostingsRankOptions) ([]TokenPostingsRankedRow, error) {
	if index == nil {
		return dst, nil
	}
	tokens := tokenPostingsOrderedTokens(query)
	if len(tokens) == 0 {
		return dst, nil
	}
	queryTokens, queryFrequencies := tokenPostingsUniqueTokenFrequencies(tokens)
	limit, k1, b, err := options.normalized()
	if err != nil {
		return dst, err
	}

	index.mu.RLock()
	defer index.mu.RUnlock()
	if index.ranking == nil {
		return dst, ErrTokenPostingsRankingDisabled
	}
	if len(index.ranking.documents) == 0 {
		return dst, nil
	}

	terms := make([]tokenPostingsRankTerm, 0, len(queryTokens))
	queryPositions := make(map[uint32]int, len(queryTokens))
	documentCount := float64(len(index.ranking.documents))
	averageLength := float64(index.ranking.totalLength) / documentCount
	if averageLength <= 0 {
		return dst, nil
	}
	for tokenIndex, token := range queryTokens {
		termID, exists := index.termIDs[token]
		if !exists {
			continue
		}
		documentFrequency := float64(index.termRefRows[termID])
		idf := math.Log1p((documentCount - documentFrequency + 0.5) / (documentFrequency + 0.5))
		term := tokenPostingsRankTerm{
			termID:      termID,
			queryWeight: tokenPostingsBM25QueryWeight(queryFrequencies[tokenIndex]),
			idf:         idf,
		}
		queryPositions[termID] = len(terms)
		terms = append(terms, term)
	}
	if len(terms) == 0 {
		return dst, nil
	}

	candidates := NewRoaringBitmap()
	for _, term := range terms {
		visitTokenPostingRows(index.postings[term.termID], func(row uint32) bool {
			candidates.Add(row)
			return true
		})
	}

	top := rankedTokenPostingsHeap{}
	heap.Init(&top)
	visitTokenPostingRows(candidates, func(row uint32) bool {
		document, exists := index.ranking.documents[row]
		if !exists {
			return true
		}
		score := tokenPostingsBM25Score(index.rows[row], document, terms, queryPositions, averageLength, k1, b)
		if score <= 0 {
			return true
		}
		candidate := TokenPostingsRankedRow{Row: row, Score: score}
		if top.Len() < limit {
			heap.Push(&top, candidate)
			return true
		}
		if rankedTokenPostingsBetter(candidate, top[0]) {
			top[0] = candidate
			heap.Fix(&top, 0)
		}
		return true
	})

	sort.Slice(top, func(left, right int) bool {
		return rankedTokenPostingsBetter(top[left], top[right])
	})
	return append(dst, top...), nil
}

type chu48RankedOutputReuseAAWorkload struct {
	name       string
	query      string
	limit      int
	withPrefix bool
}

type chu48RankedOutputReuseAAArm struct {
	name string
	run  func(*TokenPostingsIndex, []TokenPostingsRankedRow, string, TokenPostingsRankOptions) ([]TokenPostingsRankedRow, error)
}

func chu48RankedOutputReuseLiveAAFunction(index *TokenPostingsIndex, dst []TokenPostingsRankedRow, query string, options TokenPostingsRankOptions) ([]TokenPostingsRankedRow, error) {
	return index.MatchRankedInto(dst, query, options)
}

func chu48RankedOutputReuseIdenticalAAArms() [2]chu48RankedOutputReuseAAArm {
	return [2]chu48RankedOutputReuseAAArm{
		{name: "A_live", run: chu48RankedOutputReuseLiveAAFunction},
		{name: "B_same_live", run: chu48RankedOutputReuseLiveAAFunction},
	}
}

var chu48RankedOutputReuseAABenchmarkSink []TokenPostingsRankedRow

// BenchmarkCHU48RankedOutputReuseAAIdenticalControl verifies the same live
// callable through both alternating unchanged-source control arms.
func BenchmarkCHU48RankedOutputReuseAAIdenticalControl(b *testing.B) {
	b.StopTimer()
	eligible, gate := chu48RankedOutputReuseHostGate()
	b.Logf("host eligibility: %s", gate)
	if !eligible {
		b.Skipf("host gate requires a 32-CPU host and all loads/runnable count <= 8: %s", gate)
	}

	documents := ch025BenchmarkDocuments()
	index := buildCHU48RankedTokenPostingsIndex(documents)
	prefix := []TokenPostingsRankedRow{
		{Row: math.MaxUint32 - 2, Score: 101.25},
		{Row: math.MaxUint32 - 1, Score: 102.5},
		{Row: math.MaxUint32, Score: 103.75},
	}
	workloads := []chu48RankedOutputReuseAAWorkload{
		{name: "needle_rare_limit_10_nil", query: "needle rare", limit: 10},
		{name: "needle_rare_limit_10_prefix", query: "needle rare", limit: 10, withPrefix: true},
		{name: "needle_rare_limit_100_nil", query: "needle rare", limit: 100},
		{name: "needle_rare_limit_100_prefix", query: "needle rare", limit: 100, withPrefix: true},
	}
	arms := chu48RankedOutputReuseIdenticalAAArms()
	for _, workload := range workloads {
		workload := workload
		options := TokenPostingsRankOptions{Limit: workload.limit}
		first := chu48RankedOutputReuseAABenchmarkDestination(prefix, workload)
		second := chu48RankedOutputReuseAABenchmarkDestination(prefix, workload)
		firstRows, firstErr := arms[0].run(index, first, workload.query, options)
		secondRows, secondErr := arms[1].run(index, second, workload.query, options)
		if !errorsSame(firstErr, secondErr) || !sameCHU48RankedRows(firstRows, secondRows) {
			b.Fatalf("same-callable baseline mismatch for %s: errors %v/%v, rows equal=%t", workload.name, firstErr, secondErr, sameCHU48RankedRows(firstRows, secondRows))
		}
		expectedRows := len(firstRows)
		for pair := 0; pair < 8; pair++ {
			pairArms := arms
			if pair%2 == 1 {
				pairArms[0], pairArms[1] = arms[1], arms[0]
			}
			for _, arm := range pairArms {
				arm := arm
				benchmarkName := fmt.Sprintf("%s/pair_%02d/%s", workload.name, pair+1, arm.name)
				b.Run(benchmarkName, func(b *testing.B) {
					dst := chu48RankedOutputReuseAABenchmarkDestination(prefix, workload)
					b.ReportAllocs()
					b.ResetTimer()
					for iteration := 0; iteration < b.N; iteration++ {
						rows, err := arm.run(index, dst, workload.query, options)
						if err != nil {
							b.Fatal(err)
						}
						if len(rows) != expectedRows {
							b.Fatalf("%s returned %d rows, want %d", arm.name, len(rows), expectedRows)
						}
						chu48RankedOutputReuseAABenchmarkSink = rows
						if workload.withPrefix {
							dst = rows[:len(prefix)]
						}
					}
				})
			}
		}
	}
}

func chu48RankedOutputReuseAABenchmarkDestination(prefix []TokenPostingsRankedRow, workload chu48RankedOutputReuseAAWorkload) []TokenPostingsRankedRow {
	if !workload.withPrefix {
		return nil
	}
	dst := make([]TokenPostingsRankedRow, len(prefix), len(prefix)+workload.limit)
	copy(dst, prefix)
	return dst
}

func chu48RankedOutputReuseHostGate() (bool, string) {
	data, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return false, fmt.Sprintf("cannot read /proc/loadavg: %v", err)
	}
	logicalCPUs, err := parseCHU48RankedOutputReuseHostCPUCount(os.Getenv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT"))
	if err != nil {
		return false, err.Error()
	}
	return parseCHU48RankedOutputReuseHostGate(string(data), logicalCPUs)
}

func parseCHU48RankedOutputReuseHostCPUCount(value string) (int, error) {
	logicalCPUs, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("invalid HATRIE_OPTIMIZATION_HOST_CPU_LIMIT %q: %w", value, err)
	}
	if logicalCPUs < 1 {
		return 0, fmt.Errorf("invalid HATRIE_OPTIMIZATION_HOST_CPU_LIMIT %q: must be positive", value)
	}
	return logicalCPUs, nil
}

func parseCHU48RankedOutputReuseHostGate(loadavg string, logicalCPUs int) (bool, string) {
	fields := strings.Fields(loadavg)
	if len(fields) < 4 {
		return false, fmt.Sprintf("malformed /proc/loadavg: %q", loadavg)
	}
	load := [3]float64{}
	var err error
	for index := range load {
		load[index], err = strconv.ParseFloat(fields[index], 64)
		if err != nil {
			return false, fmt.Sprintf("invalid load average %q: %v", fields[index], err)
		}
	}
	runnableField := strings.Split(fields[3], "/")
	if len(runnableField) != 2 {
		return false, fmt.Sprintf("invalid runnable count %q", fields[3])
	}
	runnable, err := strconv.Atoi(runnableField[0])
	if err != nil {
		return false, fmt.Sprintf("invalid runnable count %q: %v", runnableField[0], err)
	}
	eligible := logicalCPUs == 32 && load[0] <= 8 && load[1] <= 8 && load[2] <= 8 && runnable <= 8
	return eligible, fmt.Sprintf("logical_cpus=%d load1=%.2f load5=%.2f load15=%.2f runnable=%d limit=8/8", logicalCPUs, load[0], load[1], load[2], runnable)
}

func TestCHU48RankedOutputReuseHostGate(t *testing.T) {
	for _, test := range []struct {
		name  string
		value string
		want  int
		valid bool
	}{
		{name: "runner preserves pre-pin host CPU count", value: "32", want: 32, valid: true},
		{name: "missing runner host CPU count", value: ""},
		{name: "invalid runner host CPU count", value: "many"},
		{name: "non-positive runner host CPU count", value: "0"},
	} {
		t.Run("host_cpu_count/"+test.name, func(t *testing.T) {
			got, err := parseCHU48RankedOutputReuseHostCPUCount(test.value)
			if (err == nil) != test.valid {
				t.Fatalf("host CPU count error = %v, valid = %t; want valid = %t", err, err == nil, test.valid)
			}
			if test.valid && got != test.want {
				t.Fatalf("host CPU count = %d, want %d", got, test.want)
			}
		})
	}

	tests := []struct {
		name        string
		loadavg     string
		logicalCPUs int
		want        bool
	}{
		{name: "eligible at boundaries", loadavg: "8.00 8.00 8.00 8/100 1", logicalCPUs: 32, want: true},
		{name: "load one above limit", loadavg: "8.01 1.00 1.00 1/100 1", logicalCPUs: 32},
		{name: "load five above limit", loadavg: "1.00 8.01 1.00 1/100 1", logicalCPUs: 32},
		{name: "load fifteen above limit", loadavg: "1.00 1.00 8.01 1/100 1", logicalCPUs: 32},
		{name: "runnable count above limit", loadavg: "1.00 1.00 1.00 9/100 1", logicalCPUs: 32},
		{name: "different cpu count", loadavg: "1.00 1.00 1.00 1/100 1", logicalCPUs: 16},
		{name: "malformed sample", loadavg: "1.00 2.00", logicalCPUs: 32},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, detail := parseCHU48RankedOutputReuseHostGate(test.loadavg, test.logicalCPUs)
			if got != test.want {
				t.Fatalf("host eligibility = %t, want %t (%s)", got, test.want, detail)
			}
		})
	}
}
