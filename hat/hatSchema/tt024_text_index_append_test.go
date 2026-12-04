package hatSchema

import (
	"reflect"
	"testing"
)

func TestTT024MaterializedTextIndexAddMaintainsOrderedPostings(t *testing.T) {
	index := &materializedTextIndex{postings: make(map[string][]materializedTextPosting)}
	index.add(1, "alpha beta alpha")
	index.add(3, "alpha beta")
	index.add(2, "alpha alpha")
	index.add(1, "alpha alpha beta")

	index.remove(3, "alpha beta")
	index.add(3, "beta beta")

	assertTT024PostingRows(t, index.postings["alpha"], []int{1, 2}, [][]int{{0, 1}, {0, 1}})
	assertTT024PostingRows(t, index.postings["beta"], []int{1, 3}, [][]int{{2}, {0, 1}})
	if index.postingCount != 4 {
		t.Fatalf("posting count = %d, want 4", index.postingCount)
	}
	if got := index.matchingRows("alpha beta", 0); !reflect.DeepEqual(got, []int{1}) {
		t.Fatalf("matching rows = %v, want [1]", got)
	}
}

func assertTT024PostingRows(t *testing.T, postings []materializedTextPosting, wantRows []int, wantPositions [][]int) {
	t.Helper()
	if len(postings) != len(wantRows) {
		t.Fatalf("posting count = %d, want %d", len(postings), len(wantRows))
	}
	for index, posting := range postings {
		if posting.row != wantRows[index] {
			t.Errorf("posting %d row = %d, want %d", index, posting.row, wantRows[index])
		}
		if !reflect.DeepEqual(posting.positions, wantPositions[index]) {
			t.Errorf("posting %d positions = %v, want %v", index, posting.positions, wantPositions[index])
		}
	}
}
