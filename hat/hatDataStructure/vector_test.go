package hatDataStructure_test

import (
	"slices"
	"testing"

	"hatrie_cache/hat/hatDataStructure"
)

func TestVectorIndexExactCosineAndTruncatedOrder(t *testing.T) {
	index, err := hatDataStructure.NewVectorIndex(2)
	if err != nil {
		t.Fatal(err)
	}
	for id, values := range map[string][]float32{
		"axis":     {10, 0},
		"oblique":  {3, 4},
		"long":     {30, 40},
		"normal":   {0, 1},
		"opposite": {-1, 0},
	} {
		if err := index.Upsert(id, values); err != nil {
			t.Fatal(err)
		}
	}
	query := []float32{1, 0}
	want := []hatDataStructure.VectorMatch{
		{ID: "axis", Score: 1},
		{ID: "long", Score: 0.6},
		{ID: "oblique", Score: 0.6},
		{ID: "normal", Score: 0},
		{ID: "opposite", Score: -1},
	}
	got, err := index.Search(query, 2, nil)
	if err != nil || !slices.Equal(got, want[:2]) {
		t.Fatalf("top two = %v, error %v", got, err)
	}
	// Search sorts before slicing. A caller can still observe the remaining
	// matches by reslicing, including the other side of the tie at rank two.
	if cap(got) < len(want) || !slices.Equal(got[:len(want)], want) {
		t.Fatalf("backing results = %v, want %v", got[:cap(got)], want)
	}
	visits := make(map[string]int)
	filtered, err := index.Search(query, 1, func(id string) bool {
		visits[id]++
		return id == "opposite" || id == "normal"
	})
	if err != nil || !slices.Equal(filtered, want[3:4]) {
		t.Fatalf("filtered = %v, error %v", filtered, err)
	}
	for _, match := range want {
		if visits[match.ID] != 1 {
			t.Fatalf("filter visited %q %d times", match.ID, visits[match.ID])
		}
	}
}

func TestVectorIndexSearchFiltersAndRanksCosineSimilarity(t *testing.T) {
	index, err := hatDataStructure.NewVectorIndex(2)
	if err != nil {
		t.Fatal(err)
	}
	if err := index.Upsert("near", []float32{1, 0}); err != nil {
		t.Fatal(err)
	}
	if err := index.Upsert("other", []float32{0, 1}); err != nil {
		t.Fatal(err)
	}
	matches, err := index.Search([]float32{1, 0}, 2, func(id string) bool { return id != "near" })
	if err != nil || len(matches) != 1 || matches[0].ID != "other" || matches[0].Score != 0 {
		t.Fatalf("Search() = %#v, %v", matches, err)
	}
}
