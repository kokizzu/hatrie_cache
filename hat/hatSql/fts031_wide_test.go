package hatSql

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// Stress the opposite cardinality from the long-document projections.
// Every distinct term must match even after crossing machine-word widths.
func TestFTS031WideQuery(t *testing.T) {
	for _, size := range []int{31, 32, 33} {
		query := "a b c d e f g h i j k l m n o p" + strings.Repeat("!", size-31)
		if !textContains("p o n m l k j i h g f e d c b a", query) || textContains("a b c d e f g h i j k l m n o o", query) {
			t.Fatalf("wrong membership at %d bytes", size)
		}
	}
	for _, width := range []int{16, 64, 65, 256, 1024} {
		terms := make([]string, width)
		for i := range terms {
			terms[i] = fmt.Sprintf("word%04d", i)
		}
		query := strings.Join(terms, " ")
		slices.Reverse(terms)
		if !textContains(strings.Join(terms, "/"), query+" WORD0000") {
			t.Fatalf("lost a distinct term at width %d", width)
		}
		if textContains(strings.Join(terms[1:], "/")+" word0000", query) {
			t.Fatalf("duplicate hid a missing term at width %d", width)
		}
		tc := fts135Case{fmt.Sprintf("wide%d", width), "word0000", query, false}
		run := tc.runner(t)
		t.Logf("FTS031 %s allocs=%.0f", tc.name, testing.AllocsPerRun(5, run))
	}
}
