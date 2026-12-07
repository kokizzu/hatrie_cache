package hatDataStructure

import (
	"math/bits"
	"reflect"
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
