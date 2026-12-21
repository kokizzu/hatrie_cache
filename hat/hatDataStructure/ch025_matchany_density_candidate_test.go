package hatDataStructure

import (
	"reflect"
	"sort"
	"strings"
	"testing"
)

func TestCH025MatchAnyDensityCandidateParity(t *testing.T) {
	index := buildCH025MatchAnyDensityCandidateIndex(10_000)
	cases := []struct {
		name       string
		query      string
		wantSparse bool
	}{
		{name: "empty query", query: ""},
		{name: "tokenless", query: " , ! "},
		{name: "missing", query: "missing-term"},
		{name: "single term", query: "rarea"},
		{name: "repeated normalized term", query: "rarea RAREA"},
		{name: "two-term sparse overlap", query: "rarea rareb", wantSparse: true},
		{name: "three-term sparse", query: "rarea rareb rarec", wantSparse: true},
		{name: "four-term sparse", query: "rarea rareb rarec rared", wantSparse: true},
		{name: "dense estimate", query: "common rarea"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			backing := make([]uint32, 2, 32)
			backing[0], backing[1] = 0xfedcba98, 17
			prefix := append([]uint32(nil), backing[:len(backing)]...)

			want := ch025MatchAnyFrozenInto(index, append([]uint32(nil), backing[:2]...), testCase.query)
			got, usedSparsePath := ch025MatchAnyDensityCandidateInto(index, backing[:2], testCase.query)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("candidate rows = %v, frozen production rows = %v", got, want)
			}
			if !reflect.DeepEqual(got[:2], prefix) {
				t.Fatalf("destination prefix changed: got %v, want %v", got[:2], prefix)
			}
			if usedSparsePath != testCase.wantSparse {
				t.Fatalf("used sparse path = %v, want %v", usedSparsePath, testCase.wantSparse)
			}
			if production := index.MatchAnyInto(append([]uint32(nil), prefix...), testCase.query); !reflect.DeepEqual(production, want) {
				t.Fatalf("live production rows = %v, frozen production rows = %v", production, want)
			}
		})
	}

	t.Run("minimum estimate threshold boundary", func(t *testing.T) {
		boundary := NewTokenPostingsIndex()
		for row := uint32(0); row < 32; row++ {
			document := "left right"
			if row == 0 {
				document += " extra"
			}
			boundary.Upsert(row, document)
		}
		assertCH025MatchAnyDensityParity(t, boundary, "left right", true)
		assertCH025MatchAnyDensityParity(t, boundary, "left right extra", false)
	})

	t.Run("row-count-scaled threshold boundary", func(t *testing.T) {
		boundary := NewTokenPostingsIndex()
		for row := uint32(0); row < 4_096; row++ {
			document := "common"
			if row < 64 {
				document += " left"
			} else if row < 128 {
				document += " right"
			}
			if row == 4_095 {
				document += " extra"
			}
			boundary.Upsert(row, document)
		}
		assertCH025MatchAnyDensityParity(t, boundary, "left right", true)
		assertCH025MatchAnyDensityParity(t, boundary, "left right extra", false)
	})

	t.Run("nil destination", func(t *testing.T) {
		want := ch025MatchAnyFrozenInto(index, nil, "rarea rareb")
		got, usedSparsePath := ch025MatchAnyDensityCandidateInto(index, nil, "rarea rareb")
		if !reflect.DeepEqual(got, want) || !usedSparsePath {
			t.Fatalf("nil destination candidate = %v/%v, frozen production = %v", got, usedSparsePath, want)
		}
	})

	t.Run("updates deletes reuse and clear", func(t *testing.T) {
		lifecycle := NewTokenPostingsIndex()
		lifecycle.Upsert(4, "rarea rareb")
		lifecycle.Upsert(6, "rareb rarec")
		lifecycle.Upsert(8, "rarea rarec rared")
		assertCH025MatchAnyDensityParity(t, lifecycle, "rarea rareb rarec rared", true)

		lifecycle.Upsert(4, "rared")
		lifecycle.Delete(6)
		lifecycle.Upsert(10, "rarea rareb")
		assertCH025MatchAnyDensityParity(t, lifecycle, "rarea rareb rarec rared", true)

		lifecycle.Clear()
		assertCH025MatchAnyDensityParity(t, lifecycle, "rarea rareb rarec rared", false)
	})

	t.Run("roaring container boundaries and max row", func(t *testing.T) {
		boundary := NewTokenPostingsIndex()
		for _, row := range []uint32{0, 65_535, 65_536, 131_072, ^uint32(0)} {
			boundary.Upsert(row, "left right")
		}
		assertCH025MatchAnyDensityParity(t, boundary, "left right", true)
	})

	t.Run("nil receiver", func(t *testing.T) {
		var nilIndex *TokenPostingsIndex
		prefix := []uint32{12}
		want := nilIndex.MatchAnyInto(append([]uint32(nil), prefix...), "left right")
		got, usedSparsePath := ch025MatchAnyDensityCandidateInto(nilIndex, append([]uint32(nil), prefix...), "left right")
		if !reflect.DeepEqual(got, want) || usedSparsePath {
			t.Fatalf("nil receiver candidate = %v/%v, production = %v", got, usedSparsePath, want)
		}
	})
}

func assertCH025MatchAnyDensityParity(t *testing.T, index *TokenPostingsIndex, query string, wantSparse bool) {
	t.Helper()
	prefix := []uint32{^uint32(0), 5}
	want := ch025MatchAnyFrozenInto(index, append([]uint32(nil), prefix...), query)
	got, usedSparsePath := ch025MatchAnyDensityCandidateInto(index, append([]uint32(nil), prefix...), query)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("candidate rows = %v, frozen production rows = %v", got, want)
	}
	if usedSparsePath != wantSparse {
		t.Fatalf("used sparse path = %v, want %v", usedSparsePath, wantSparse)
	}
	if production := index.MatchAnyInto(append([]uint32(nil), prefix...), query); !reflect.DeepEqual(production, want) {
		t.Fatalf("live production rows = %v, frozen production rows = %v", production, want)
	}
}

func buildCH025MatchAnyDensityCandidateIndex(rows int) *TokenPostingsIndex {
	index := NewTokenPostingsIndex()
	for row := 0; row < rows; row++ {
		var document strings.Builder
		document.Grow(48)
		document.WriteString("common")
		if row%211 == 0 {
			document.WriteString(" rarea")
		}
		if row%223 == 0 {
			document.WriteString(" rareb")
		}
		if row%227 == 0 {
			document.WriteString(" rarec")
		}
		if row%229 == 0 {
			document.WriteString(" rared")
		}
		index.Upsert(uint32(row), document.String())
	}
	return index
}

func ch025MatchAnyFrozenInto(index *TokenPostingsIndex, dst []uint32, query string) []uint32 {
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

func ch025MatchAnyDensityCandidateInto(index *TokenPostingsIndex, dst []uint32, query string) ([]uint32, bool) {
	if index == nil {
		return dst, false
	}
	tokens := tokenPostingsTokens(query)
	if len(tokens) == 0 {
		return dst, false
	}

	index.mu.RLock()
	defer index.mu.RUnlock()
	termIDs := index.lookupTermIDsLocked(tokens)
	if len(termIDs) == 0 {
		return dst, false
	}
	if len(termIDs) == 1 {
		return appendTokenPostingRows(dst, index.postings[termIDs[0]]), false
	}

	var estimatedMatches uint64
	for _, termID := range termIDs {
		count := index.postings[termID].Count()
		if ^uint64(0)-estimatedMatches < count {
			estimatedMatches = ^uint64(0)
			break
		}
		estimatedMatches += count
	}
	limit := uint64(len(index.rows) / 32)
	if limit < 64 {
		limit = 64
	}
	if estimatedMatches <= limit {
		start := len(dst)
		for _, termID := range termIDs {
			visitTokenPostingRows(index.postings[termID], func(row uint32) bool {
				dst = append(dst, row)
				return true
			})
		}
		sort.Slice(dst[start:], func(left, right int) bool {
			return dst[start+left] < dst[start+right]
		})
		write := start
		for read := start; read < len(dst); read++ {
			if read == start || dst[read] != dst[write-1] {
				dst[write] = dst[read]
				write++
			}
		}
		return dst[:write], true
	}

	union := NewRoaringBitmap()
	for _, termID := range termIDs {
		visitTokenPostingRows(index.postings[termID], func(row uint32) bool {
			union.Add(row)
			return true
		})
	}
	return appendTokenPostingRows(dst, union), false
}
