package hatSchema

import (
	"reflect"
	"sort"
	"testing"
)

func TestTT024TextIndexUpdateDeltaParity(t *testing.T) {
	t.Run("repairs missing unchanged posting", func(t *testing.T) {
		const value = "alpha beta"
		baseline := &materializedTextIndex{postings: make(map[string][]materializedTextPosting)}
		candidate := &materializedTextIndex{postings: make(map[string][]materializedTextPosting)}
		baseline.add(0, value)
		candidate.add(0, value)
		baseline.remove(0, "alpha")
		candidate.remove(0, "alpha")

		baseline.remove(0, value)
		baseline.add(0, value)
		tt024TextIndexUpdateDelta(candidate, 0, value, value)
		if !reflect.DeepEqual(candidate, baseline) {
			t.Fatalf("unchanged update did not restore a missing posting: candidate=%#v baseline=%#v", candidate, baseline)
		}
	})

	t.Run("repairs stale shared position", func(t *testing.T) {
		candidate := &materializedTextIndex{postings: make(map[string][]materializedTextPosting)}
		candidate.add(0, "alpha beta")
		candidate.postings["alpha"][0].positions[0] = 99
		tt024TextIndexUpdateDelta(candidate, 0, "alpha beta", "alpha gamma")
		want := &materializedTextIndex{postings: make(map[string][]materializedTextPosting)}
		want.add(0, "alpha gamma")
		if !reflect.DeepEqual(candidate, want) {
			t.Fatal("delta update retained a stale position for a shared token")
		}
	})

	values := []interface{}{
		"alpha beta alpha",
		"gamma alpha",
		"delta delta",
		nil,
		int64(42),
		[]byte("ignored value"),
		"UPPER Case!",
		"",
	}
	baseline := &materializedTextIndex{postings: make(map[string][]materializedTextPosting)}
	candidate := &materializedTextIndex{postings: make(map[string][]materializedTextPosting)}
	for row, value := range values {
		baseline.add(row, value)
		candidate.add(row, value)
	}

	updates := []struct {
		row  int
		next interface{}
	}{
		{row: 0, next: "beta alpha beta"},
		{row: 1, next: "alpha gamma"},
		{row: 2, next: "delta word delta"},
		{row: 3, next: "new token"},
		{row: 4, next: "number becomes text"},
		{row: 5, next: "ignored value is now text"},
		{row: 6, next: "upper case"},
		{row: 7, next: "!!!"},
		{row: 0, next: "alpha"},
		{row: 3, next: nil},
	}
	for _, update := range updates {
		before := values[update.row]
		baseline.remove(update.row, before)
		baseline.add(update.row, update.next)
		tt024TextIndexUpdateDelta(candidate, update.row, before, update.next)
		values[update.row] = update.next

		if !reflect.DeepEqual(candidate, baseline) {
			t.Fatalf("index differs after row %d update from %#v to %#v\ncandidate: %#v\nbaseline: %#v", update.row, before, update.next, candidate, baseline)
		}
		for _, query := range []string{"alpha", "alpha beta", "beta alpha", "delta delta", "new token", "upper case", "missing"} {
			for _, maxGap := range []int{0, 1, 3} {
				candidateRows := candidate.matchingRows(query, maxGap)
				baselineRows := baseline.matchingRows(query, maxGap)
				if !reflect.DeepEqual(candidateRows, baselineRows) {
					t.Fatalf("query %q maxGap %d rows differ after row %d update: candidate=%v baseline=%v", query, maxGap, update.row, candidateRows, baselineRows)
				}
			}
		}
	}
}

func TestTT024TextIndexUpsertDeltaPublicParity(t *testing.T) {
	source := NewMaterializedSource([]DerivedColumn{{Name: "id", Indexed: true}, {Name: "body"}})
	if _, err := source.BuildUniqueIndex("id"); err != nil {
		t.Fatal(err)
	}
	rows := []Row{
		{"id": int64(1), "body": "alpha beta alpha"},
		{"id": int64(2), "body": "alpha alpha beta"},
		{"id": int64(3), "body": nil},
		{"id": int64(4), "body": int64(7)},
		{"id": int64(5), "body": "UPPER Case!"},
		{"id": int64(6), "body": "unrelated"},
	}
	for _, row := range rows {
		if _, err := source.Insert(row); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := source.BuildTextIndex("body"); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Insert(Row{"id": int64(7), "body": "late insert alpha"}); err != nil {
		t.Fatal(err)
	}
	source.mu.RLock()
	insertedIndex := &materializedTextIndex{postings: make(map[string][]materializedTextPosting)}
	for position, row := range source.rows {
		insertedIndex.add(position, row["body"])
	}
	if !reflect.DeepEqual(source.textIndexes["body"], insertedIndex) {
		source.mu.RUnlock()
		t.Fatal("insert after text-index build differs from cold rebuild")
	}
	source.mu.RUnlock()

	updates := []Row{
		{"id": int64(1), "body": "beta alpha beta"},
		{"id": int64(3), "body": "new token"},
		{"id": int64(4), "body": "alpha delta"},
		{"id": int64(2), "body": nil},
		{"id": int64(5), "body": "upper case"},
	}
	for _, update := range updates {
		result, err := source.Upsert(update, MaterializedUpsertOptions{
			ConflictField: "id",
			OnConflict:    func(_, incoming Row) (Row, error) { return incoming, nil },
		})
		if err != nil {
			t.Fatal(err)
		}
		if !result.Updated || result.Inserted {
			t.Fatalf("upsert result = %#v, want update", result)
		}

		source.mu.RLock()
		want := &materializedTextIndex{postings: make(map[string][]materializedTextPosting)}
		for position, row := range source.rows {
			want.add(position, row["body"])
		}
		got := source.textIndexes["body"]
		source.mu.RUnlock()
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("maintained text index differs from rebuild after upsert id %v", update["id"])
		}

		for _, query := range []string{"alpha", "alpha beta", "beta alpha", "new token", "upper case", "delta", "late insert", "missing"} {
			for _, maxGap := range []int{0, 1} {
				wantRows := want.matchingRows(query, maxGap)
				wantIDs := make([]int64, 0, len(wantRows))
				source.mu.RLock()
				for _, position := range wantRows {
					wantIDs = append(wantIDs, source.rows[position]["id"].(int64))
				}
				source.mu.RUnlock()
				gotRows := source.LookupText("body", query, maxGap)
				gotIDs := make([]int64, 0, len(gotRows))
				for _, row := range gotRows {
					gotIDs = append(gotIDs, row["id"].(int64))
				}
				if !reflect.DeepEqual(gotIDs, wantIDs) {
					t.Fatalf("LookupText(%q, %d) ids = %v, want %v", query, maxGap, gotIDs, wantIDs)
				}
			}
		}
	}
}

func tt024TextIndexUpdateDelta(index *materializedTextIndex, row int, before, after interface{}) {
	oldPositions := materializedTextPositions(before)
	newPositions := materializedTextPositions(after)
	for token := range oldPositions {
		positions, exists := newPositions[token]
		if !exists {
			tt024TextIndexRemovePosting(index, row, token)
			continue
		}
		if !tt024TextIndexPostingMatches(index, row, token, positions) {
			tt024TextIndexSetPosting(index, row, token, positions)
		}
		delete(newPositions, token)
	}
	for token, positions := range newPositions {
		tt024TextIndexSetPosting(index, row, token, positions)
	}
}

func tt024TextPositionsEqual(left, right []int) bool {
	if len(left) != len(right) {
		return false
	}
	for position := range left {
		if left[position] != right[position] {
			return false
		}
	}
	return true
}

func tt024TextIndexPostingMatches(index *materializedTextIndex, row int, token string, positions []int) bool {
	postings := index.postings[token]
	at := sort.Search(len(postings), func(offset int) bool { return postings[offset].row >= row })
	return at < len(postings) && postings[at].row == row && tt024TextPositionsEqual(postings[at].positions, positions)
}

func tt024TextIndexRemovePosting(index *materializedTextIndex, row int, token string) {
	postings := index.postings[token]
	at := sort.Search(len(postings), func(offset int) bool { return postings[offset].row >= row })
	if at >= len(postings) || postings[at].row != row {
		return
	}
	postings = append(postings[:at], postings[at+1:]...)
	if len(postings) == 0 {
		delete(index.postings, token)
	} else {
		index.postings[token] = postings
	}
	index.postingCount--
}

func tt024TextIndexSetPosting(index *materializedTextIndex, row int, token string, positions []int) {
	postings := index.postings[token]
	at := sort.Search(len(postings), func(offset int) bool { return postings[offset].row >= row })
	if at < len(postings) && postings[at].row == row {
		postings[at].positions = append(postings[at].positions[:0], positions...)
		index.postings[token] = postings
		return
	}
	postings = append(postings, materializedTextPosting{})
	copy(postings[at+1:], postings[at:])
	postings[at] = materializedTextPosting{row: row, positions: append([]int(nil), positions...)}
	index.postings[token] = postings
	index.postingCount++
}
