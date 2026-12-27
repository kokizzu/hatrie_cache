package hatSql

import (
	"fmt"
	"strings"
	"testing"
)

func sizedTermCases() []fts135Case {
	var cases []fts135Case
	for _, n := range []int{15, 16, 17} {
		query := "a b c d e f g h" + strings.Repeat("!", n-15)
		cases = append(cases, fts135Case{fmt.Sprintf("cut%d", n), "h g f e d c b a", query, true})
	}
	for _, width := range []int{16, 64, 65, 256, 1024} {
		words := make([]string, width)
		for i := range words {
			words[i] = fmt.Sprintf("word%04d", i)
		}
		cases = append(cases, fts135Case{fmt.Sprintf("wide%d", width), words[0], strings.Join(words, " "), false})
	}
	return append(cases,
		fts135Case{"duplicateQuery", "k 猫²", strings.Repeat("K K 猫² ", 128), true},
		fts135Case{"missingQuery", "k 猫²", strings.Repeat("K K 猫² ", 128) + "z", false},
		fts135Case{"onlySeparators", "anything", strings.Repeat("!\xff", 64), false})
}

func TestFTS031SizedQuery(t *testing.T) {
	for _, tc := range sizedTermCases() {
		if textContains(tc.value, tc.query) != tc.want {
			t.Fatal(tc.name)
		}
	}
}
