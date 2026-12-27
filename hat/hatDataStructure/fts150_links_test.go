package hatDataStructure

import (
	"fmt"
	"strings"
	"testing"
)

func TestFTS150Links(t *testing.T) {
	for _, slots := range []int{255, 256, 257} {
		idx := NewRankedTokenPostingsIndex()
		words := make([]string, slots)
		for i := range words {
			words[i] = fmt.Sprintf("term%03d", i)
			idx.Upsert(uint32(i), words[i])
		}
		idx.Upsert(1000, strings.Join(words, " "))
		// Sixteen IDs in the same bucket, including the bucket owner.
		var collisions []string
		for i := 0; i < 256; i += 16 {
			collisions = append(collisions, words[i])
		}
		for _, terms := range [][]string{
			collisions[:8], collisions[:9], collisions, words,
			{"a", "b", "c", "d", "e", "f", "g", "h", words[slots-1]},
			{"a", "b", "c", "d", "e", "f", "g", "h", "z"},
		} {
			for _, limit := range []int{1, 300} {
				checkFTS112(t, idx, strings.Join(terms, " "), TokenPostingsRankOptions{Limit: limit})
			}
		}
	}
}
