package hatDataStructure

import (
	"fmt"
	"strings"
	"testing"
)

func TestFTS150Byte(t *testing.T) {
	for _, slots := range []int{9, 255, 256, 257} {
		idx := NewRankedTokenPostingsIndex()
		words := make([]string, slots)
		for i := range words {
			// Reverse the query sort order relative to term IDs.
			words[i] = fmt.Sprintf("t%03d", slots-i)
			idx.Upsert(uint32(i), words[i])
		}
		idx.Upsert(1000, strings.Join(words, " "))
		// Absent terms and the first resolved term both read index zero.
		// A full 256-term query must also preserve position 255.
		for _, selected := range [][]string{words, words[:8], words[:9], words[1:], words[slots-1:]} {
			q := strings.Join(selected, " ") + " absent0 absent1 absent2 absent3 absent4 absent5 absent6 absent7"
			checkFTS112(t, idx, q, TokenPostingsRankOptions{Limit: 300})
		}
	}
}
