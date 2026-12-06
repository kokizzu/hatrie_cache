package hatDataStructure

import (
	"container/heap"
	"fmt"
	"math"
	"math/bits"
	"math/rand"
	"sort"
	"strings"
	"testing"
)

func TestCHU48WANDCandidateParity(t *testing.T) {
	// Keep correctness checks fast while retaining the benchmark corpus shape.
	documents := ch025BenchmarkDocuments()[:10_000]
	index := buildCHU48RankedTokenPostingsIndex(documents)

	cases := []struct {
		name       string
		query      string
		options    TokenPostingsRankOptions
		wantWAND   bool
		wantPruned bool
	}{
		{name: "common and rare top ten", query: "common needle", options: TokenPostingsRankOptions{Limit: 10}, wantWAND: true, wantPruned: true},
		{name: "common and rare top one hundred", query: "common needle", options: TokenPostingsRankOptions{Limit: 100}, wantWAND: true},
		{name: "sparse terms", query: "needle rare", options: TokenPostingsRankOptions{Limit: 10}, wantWAND: true},
		{name: "three terms", query: "common needle rare", options: TokenPostingsRankOptions{Limit: 10}, wantWAND: true},
		{name: "repeated query token", query: "needle needle common", options: TokenPostingsRankOptions{Limit: 10}, wantWAND: true},
		{name: "one known term", query: "common missing", options: TokenPostingsRankOptions{Limit: 10}},
		{name: "custom k1 and b", query: "common needle", options: TokenPostingsRankOptions{Limit: 10, K1: 1.7, B: 0.4}},
		{name: "large top k", query: "common needle", options: TokenPostingsRankOptions{Limit: 101}},
		{name: "invalid limit", query: "common needle", options: TokenPostingsRankOptions{Limit: -1}},
		{name: "tokenless query", query: "!!!", options: TokenPostingsRankOptions{Limit: 10}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			assertCHU48WANDParity(t, index, test.query, test.options, test.wantWAND, test.wantPruned)
		})
	}

	prefix := []TokenPostingsRankedRow{{Row: 777, Score: 12.5}}
	assertCHU48WANDParityWithPrefix(t, index, "common needle", TokenPostingsRankOptions{Limit: 10}, prefix, true)

	tieIndex := NewRankedTokenPostingsIndex()
	tieIndex.Upsert(900, "alpha beta")
	tieIndex.Upsert(100, "alpha beta")
	tieIndex.Upsert(901, "alpha beta")
	tieOptions := TokenPostingsRankOptions{Limit: 2}
	assertCHU48WANDParity(t, tieIndex, "alpha beta", tieOptions, true, false)
	tied, usedWAND, _, err := chu48RankedWANDCandidate(tieIndex, nil, "alpha beta", tieOptions)
	if err != nil {
		t.Fatalf("tied-score WAND candidate returned error: %v", err)
	}
	if !usedWAND {
		t.Fatal("tied-score case did not use the eligible WAND path")
	}
	wantTied := []TokenPostingsRankedRow{{Row: 100, Score: tied[0].Score}, {Row: 900, Score: tied[1].Score}}
	if !sameCHU48RankedRows(tied, wantTied) {
		t.Fatalf("tied-score rows = %v, want lowest row IDs first: %v", tied, wantTied)
	}
}

func TestCHU48WANDCandidateRandomizedLifecycleParity(t *testing.T) {
	index := NewRankedTokenPostingsIndex()
	rng := rand.New(rand.NewSource(48))
	vocabulary := []string{"common", "rare", "alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta"}
	for row := uint32(0); row < 4096; row++ {
		words := []string{"common"}
		for count := 1 + rng.Intn(8); count > 0; count-- {
			words = append(words, vocabulary[rng.Intn(len(vocabulary))])
		}
		if row%7 == 0 {
			words = append(words, "rare")
		}
		index.Upsert(65_000+row*17, strings.Join(words, " "))
	}
	index.Upsert(^uint32(0), "common rare rare alpha")

	queries := []string{
		"common rare",
		"alpha beta gamma",
		"delta epsilon zeta eta",
		"common common rare",
		"common missing",
		"alpha beta gamma delta epsilon zeta eta theta iota",
	}
	options := []TokenPostingsRankOptions{
		{Limit: 1},
		{Limit: 10},
		{Limit: 100},
		{Limit: 10, K1: 0.9, B: 0.25},
	}
	for _, query := range queries {
		for _, option := range options {
			assertCHU48WANDParity(t, index, query, option, wantCHU48WANDCandidate(index, query, option), false)
		}
	}

	index.Upsert(65_000+17, "common rare rare beta")
	if !index.Delete(65_000 + 34) {
		t.Fatal("Delete() = false, want true")
	}
	query, rankOptions := "common rare", TokenPostingsRankOptions{Limit: 10}
	assertCHU48WANDParity(t, index, query, rankOptions, wantCHU48WANDCandidate(index, query, rankOptions), false)

	index.Clear()
	index.Upsert(^uint32(0), "common rare")
	index.Upsert(65_535, "common alpha")
	query, rankOptions = "common rare", TokenPostingsRankOptions{Limit: 10}
	assertCHU48WANDParity(t, index, query, rankOptions, wantCHU48WANDCandidate(index, query, rankOptions), false)
}

func wantCHU48WANDCandidate(index *TokenPostingsIndex, query string, options TokenPostingsRankOptions) bool {
	if index == nil {
		return false
	}
	tokens := tokenPostingsOrderedTokens(query)
	if len(tokens) == 0 {
		return false
	}
	queryTokens, queryFrequencies := tokenPostingsUniqueTokenFrequencies(tokens)
	limit, k1, b, err := options.normalized()
	if err != nil || k1 != DefaultTokenPostingsRankK1 || b != DefaultTokenPostingsRankB || limit > DefaultTokenPostingsRankLimit {
		return false
	}

	index.mu.RLock()
	defer index.mu.RUnlock()
	if index.ranking == nil || len(index.ranking.documents) == 0 {
		return false
	}
	documentCount := float64(len(index.ranking.documents))
	terms := 0
	for tokenIndex, token := range queryTokens {
		termID, exists := index.termIDs[token]
		if !exists {
			continue
		}
		documentFrequency := float64(index.termRefRows[termID])
		idf := math.Log1p((documentCount - documentFrequency + 0.5) / (documentFrequency + 0.5))
		upperBound := chu48WANDTermUpperBound(tokenPostingsRankTerm{
			idf:         idf,
			queryWeight: tokenPostingsBM25QueryWeight(queryFrequencies[tokenIndex]),
		}, k1)
		if math.IsNaN(upperBound) || math.IsInf(upperBound, 0) || upperBound < 0 {
			return false
		}
		terms++
	}
	return terms >= 2 && terms <= 8
}

func assertCHU48WANDParity(t *testing.T, index *TokenPostingsIndex, query string, options TokenPostingsRankOptions, wantWAND, wantPruned bool) {
	t.Helper()
	assertCHU48WANDParityWithPrefix(t, index, query, options, nil, wantWAND)
	if !wantPruned {
		return
	}
	_, usedWAND, scored, err := chu48RankedWANDCandidate(index, nil, query, options)
	if err != nil {
		t.Fatalf("WAND candidate %q returned error: %v", query, err)
	}
	if !usedWAND {
		t.Fatalf("WAND candidate %q did not use the eligible path", query)
	}
	if scored >= len(index.MatchAny(query)) {
		t.Fatalf("WAND candidate scored %d rows, want fewer than the %d-row posting union", scored, len(index.MatchAny(query)))
	}
}

func assertCHU48WANDParityWithPrefix(t *testing.T, index *TokenPostingsIndex, query string, options TokenPostingsRankOptions, prefix []TokenPostingsRankedRow, wantWAND bool) {
	t.Helper()
	candidatePrefix := append([]TokenPostingsRankedRow(nil), prefix...)
	referencePrefix := append([]TokenPostingsRankedRow(nil), prefix...)
	productionPrefix := append([]TokenPostingsRankedRow(nil), prefix...)
	candidate, usedWAND, _, candidateErr := chu48RankedWANDCandidate(index, candidatePrefix, query, options)
	reference, referenceErr := chu48RankedExhaustiveReference(index, referencePrefix, query, options)
	production, productionErr := index.MatchRankedInto(productionPrefix, query, options)
	if !errorsSame(productionErr, referenceErr) {
		t.Fatalf("production/reference errors = %v/%v, want same error", productionErr, referenceErr)
	}
	if candidateErr != nil || referenceErr != nil {
		if !errorsSame(candidateErr, referenceErr) {
			t.Fatalf("candidate/reference errors = %v/%v, want same error", candidateErr, referenceErr)
		}
		return
	}
	if !sameCHU48RankedRows(production, reference) {
		t.Fatalf("production result for %q with %+v differs from frozen exhaustive reference\n got: %v\nwant: %v", query, options, production, reference)
	}
	if usedWAND != wantWAND {
		t.Fatalf("WAND eligibility for %q with %+v = %t, want %t", query, options, usedWAND, wantWAND)
	}
	if !sameCHU48RankedRows(candidate, reference) {
		t.Fatalf("WAND result for %q with %+v differs from exhaustive reference\n got: %v\nwant: %v", query, options, candidate, reference)
	}
	if !sameCHU48RankedRows(candidate[:len(prefix)], prefix) {
		t.Fatalf("WAND candidate changed destination prefix: got %v, want %v", candidate[:len(prefix)], prefix)
	}
}

func errorsSame(left, right error) bool {
	if left == nil || right == nil {
		return left == right
	}
	return left.Error() == right.Error()
}

func sameCHU48RankedRows(left, right []TokenPostingsRankedRow) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index].Row != right[index].Row || math.Float64bits(left[index].Score) != math.Float64bits(right[index].Score) {
			return false
		}
	}
	return true
}

// chu48RankedExhaustiveReference freezes the current MatchRankedInto path for
// test-only candidate comparison.
func chu48RankedExhaustiveReference(index *TokenPostingsIndex, dst []TokenPostingsRankedRow, query string, options TokenPostingsRankOptions) ([]TokenPostingsRankedRow, error) {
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

	results := make([]TokenPostingsRankedRow, top.Len())
	copy(results, top)
	sort.Slice(results, func(left, right int) bool {
		return rankedTokenPostingsBetter(results[left], results[right])
	})
	return append(dst, results...), nil
}

// chu48RankedWANDCandidate is a test-only prototype. Its scored count verifies
// that the eligible common-plus-rare workload actually skips candidate rows.
func chu48RankedWANDCandidate(index *TokenPostingsIndex, dst []TokenPostingsRankedRow, query string, options TokenPostingsRankOptions) ([]TokenPostingsRankedRow, bool, int, error) {
	if index == nil {
		return dst, false, 0, nil
	}
	tokens := tokenPostingsOrderedTokens(query)
	if len(tokens) == 0 {
		return dst, false, 0, nil
	}
	queryTokens, queryFrequencies := tokenPostingsUniqueTokenFrequencies(tokens)
	limit, k1, b, err := options.normalized()
	if err != nil {
		return dst, false, 0, err
	}
	if k1 != DefaultTokenPostingsRankK1 || b != DefaultTokenPostingsRankB || limit > 100 {
		result, err := chu48RankedExhaustiveReference(index, dst, query, options)
		return result, false, 0, err
	}

	index.mu.RLock()
	if index.ranking == nil {
		index.mu.RUnlock()
		return dst, false, 0, ErrTokenPostingsRankingDisabled
	}
	if len(index.ranking.documents) == 0 {
		index.mu.RUnlock()
		return dst, false, 0, nil
	}
	terms := make([]tokenPostingsRankTerm, 0, len(queryTokens))
	queryPositions := make(map[uint32]int, len(queryTokens))
	documentCount := float64(len(index.ranking.documents))
	averageLength := float64(index.ranking.totalLength) / documentCount
	if averageLength <= 0 {
		index.mu.RUnlock()
		return dst, false, 0, nil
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
		index.mu.RUnlock()
		return dst, false, 0, nil
	}
	if len(terms) < 2 || len(terms) > 8 {
		index.mu.RUnlock()
		result, err := chu48RankedExhaustiveReference(index, dst, query, options)
		return result, false, 0, err
	}

	cursors := make([]chu48WANDCursor, len(terms))
	for termIndex, term := range terms {
		upperBound := chu48WANDTermUpperBound(term, k1)
		if math.IsNaN(upperBound) || math.IsInf(upperBound, 0) || upperBound < 0 {
			index.mu.RUnlock()
			result, err := chu48RankedExhaustiveReference(index, dst, query, options)
			return result, false, 0, err
		}
		cursors[termIndex] = newCHU48WANDCursor(index.postings[term.termID], upperBound)
	}

	top := rankedTokenPostingsHeap{}
	heap.Init(&top)
	scored := 0
	for {
		active := 0
		for cursorIndex := range cursors {
			if !cursors[cursorIndex].valid {
				continue
			}
			if active != cursorIndex {
				cursors[active] = cursors[cursorIndex]
			}
			active++
		}
		for cursorIndex := active; cursorIndex < len(cursors); cursorIndex++ {
			cursors[cursorIndex].valid = false
		}
		if active == 0 {
			break
		}
		sort.Slice(cursors[:active], func(left, right int) bool {
			return cursors[left].row < cursors[right].row
		})

		threshold := 0.0
		if top.Len() == limit {
			threshold = top[0].Score
		}
		boundSum := 0.0
		pivot := -1
		for cursorIndex := 0; cursorIndex < active; cursorIndex++ {
			boundSum = math.Nextafter(boundSum+cursors[cursorIndex].upperBound, math.Inf(1))
			if boundSum >= threshold {
				pivot = cursorIndex
				break
			}
		}
		if pivot < 0 {
			break
		}

		pivotRow := cursors[pivot].row
		if cursors[0].row == pivotRow {
			scored++
			document, exists := index.ranking.documents[pivotRow]
			if exists {
				score := tokenPostingsBM25Score(index.rows[pivotRow], document, terms, queryPositions, averageLength, k1, b)
				if score > 0 {
					candidate := TokenPostingsRankedRow{Row: pivotRow, Score: score}
					if top.Len() < limit {
						heap.Push(&top, candidate)
					} else if rankedTokenPostingsBetter(candidate, top[0]) {
						top[0] = candidate
						heap.Fix(&top, 0)
					}
				}
			}
			for cursorIndex := 0; cursorIndex < active; cursorIndex++ {
				if cursors[cursorIndex].row == pivotRow {
					cursors[cursorIndex].advance()
				}
			}
			continue
		}
		for cursorIndex := 0; cursorIndex < active && cursors[cursorIndex].row < pivotRow; cursorIndex++ {
			cursors[cursorIndex].advanceTo(pivotRow)
		}
	}

	results := make([]TokenPostingsRankedRow, top.Len())
	copy(results, top)
	sort.Slice(results, func(left, right int) bool {
		return rankedTokenPostingsBetter(results[left], results[right])
	})
	index.mu.RUnlock()
	return append(dst, results...), true, scored, nil
}

func chu48WANDTermUpperBound(term tokenPostingsRankTerm, k1 float64) float64 {
	bound := term.idf * term.queryWeight * (k1 + 1)
	if math.IsNaN(bound) || math.IsInf(bound, 0) || bound < 0 {
		return math.NaN()
	}
	return math.Nextafter(bound*(1+1e-12), math.Inf(1))
}

type chu48WANDCursor struct {
	posting        RoaringBitmap
	upperBound     float64
	containerIndex int
	arrayIndex     int
	wordIndex      int
	word           uint64
	row            uint32
	valid          bool
}

func newCHU48WANDCursor(posting RoaringBitmap, upperBound float64) chu48WANDCursor {
	cursor := chu48WANDCursor{posting: posting, upperBound: upperBound, wordIndex: -1}
	cursor.advance()
	return cursor
}

func (cursor *chu48WANDCursor) advance() bool {
	cursor.valid = false
	for cursor.containerIndex < len(cursor.posting.containers) {
		container := &cursor.posting.containers[cursor.containerIndex]
		base := uint32(container.key) << 16
		if container.bits == nil {
			if cursor.arrayIndex < len(container.values) {
				cursor.row = base | uint32(container.values[cursor.arrayIndex])
				cursor.arrayIndex++
				cursor.valid = true
				return true
			}
			cursor.containerIndex++
			cursor.arrayIndex = 0
			cursor.wordIndex = -1
			cursor.word = 0
			continue
		}
		if cursor.word != 0 {
			bitIndex := uint(bits.TrailingZeros64(cursor.word))
			cursor.row = base | uint32(cursor.wordIndex*64) | uint32(bitIndex)
			cursor.word &= cursor.word - 1
			cursor.valid = true
			return true
		}
		cursor.wordIndex++
		for cursor.wordIndex < roaringBitmapBitmapWords {
			cursor.word = container.bits[cursor.wordIndex]
			if cursor.word != 0 {
				break
			}
			cursor.wordIndex++
		}
		if cursor.wordIndex >= roaringBitmapBitmapWords {
			cursor.containerIndex++
			cursor.wordIndex = -1
			cursor.word = 0
		}
	}
	return false
}

func (cursor *chu48WANDCursor) advanceTo(target uint32) bool {
	if cursor.valid && cursor.row >= target {
		return true
	}
	key, low := roaringBitmapSplit(target)
	containerIndex, found := cursor.posting.findContainer(key)
	cursor.containerIndex = containerIndex
	cursor.arrayIndex = 0
	cursor.wordIndex = -1
	cursor.word = 0
	cursor.valid = false
	if found {
		container := &cursor.posting.containers[containerIndex]
		if container.bits == nil {
			cursor.arrayIndex = sort.Search(len(container.values), func(index int) bool {
				return container.values[index] >= low
			})
		} else {
			cursor.wordIndex = int(low) / 64
			cursor.word = container.bits[cursor.wordIndex] & (^uint64(0) << (low % 64))
		}
	}
	return cursor.advance()
}

var chu48WANDAAExpandedBenchmarkSink []TokenPostingsRankedRow

type chu48WANDAAExpandedMatch func(*TokenPostingsIndex, string, TokenPostingsRankOptions) ([]TokenPostingsRankedRow, error)

type chu48WANDAAExpandedArm struct {
	name string
	run  chu48WANDAAExpandedMatch
}

type chu48WANDAAExpandedWorkload struct {
	name  string
	query string
	limit int
}

// BenchmarkCHU48WANDAAExpandedControl compares unchanged production with the
// frozen exhaustive reference using the preregistered alternating schedule.
func BenchmarkCHU48WANDAAExpandedControl(b *testing.B) {
	b.StopTimer()
	documents := ch025BenchmarkDocuments()
	index := buildCHU48RankedTokenPostingsIndex(documents)
	workloads := []chu48WANDAAExpandedWorkload{
		{name: "common_needle_limit_10", query: "common needle", limit: 10},
		{name: "common_needle_limit_100", query: "common needle", limit: 100},
		{name: "needle_rare_limit_10", query: "needle rare", limit: 10},
		{name: "needle_rare_limit_100", query: "needle rare", limit: 100},
		{name: "three_terms_limit_10", query: "common needle rare", limit: 10},
		{name: "three_terms_limit_100", query: "common needle rare", limit: 100},
	}
	arms := [2]chu48WANDAAExpandedArm{
		{
			name: "A_live",
			run: func(index *TokenPostingsIndex, query string, options TokenPostingsRankOptions) ([]TokenPostingsRankedRow, error) {
				return index.MatchRanked(query, options)
			},
		},
		{
			name: "B_frozen",
			run: func(index *TokenPostingsIndex, query string, options TokenPostingsRankOptions) ([]TokenPostingsRankedRow, error) {
				return chu48RankedExhaustiveReference(index, nil, query, options)
			},
		},
	}
	for _, workload := range workloads {
		workload := workload
		options := TokenPostingsRankOptions{Limit: workload.limit}
		production, productionErr := index.MatchRanked(workload.query, options)
		reference, referenceErr := chu48RankedExhaustiveReference(index, nil, workload.query, options)
		if !errorsSame(productionErr, referenceErr) || !sameCHU48RankedRows(production, reference) {
			b.Fatalf("production/frozen baseline mismatch for %s: errors %v/%v, rows equal=%t", workload.name, productionErr, referenceErr, sameCHU48RankedRows(production, reference))
		}
		for pair := 0; pair < 12; pair++ {
			pairArms := arms
			if pair%2 == 1 {
				pairArms[0], pairArms[1] = arms[1], arms[0]
			}
			for _, arm := range pairArms {
				arm := arm
				benchmarkName := fmt.Sprintf("%s/pair_%02d/%s", workload.name, pair+1, arm.name)
				b.Run(benchmarkName, func(b *testing.B) {
					b.ReportAllocs()
					b.ResetTimer()
					for iteration := 0; iteration < b.N; iteration++ {
						rows, err := arm.run(index, workload.query, options)
						if err != nil {
							b.Fatal(err)
						}
						chu48WANDAAExpandedBenchmarkSink = rows
					}
				})
			}
		}
	}
}
