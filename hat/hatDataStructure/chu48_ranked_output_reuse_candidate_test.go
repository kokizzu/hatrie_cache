package hatDataStructure

import (
	"container/heap"
	"math"
	"sort"
	"testing"
)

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
