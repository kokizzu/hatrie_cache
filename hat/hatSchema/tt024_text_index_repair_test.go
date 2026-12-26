package hatSchema

import (
	"reflect"
	"testing"
)

func TestTT024TextIndexUpsertRepairsSharedPosting(t *testing.T) {
	for _, damage := range []string{"missing", "stale"} {
		t.Run(damage, func(t *testing.T) {
			source := NewMaterializedSource([]DerivedColumn{{Name: "id", Indexed: true}, {Name: "body"}})
			if _, err := source.BuildUniqueIndex("id"); err != nil {
				t.Fatal(err)
			}
			if _, err := source.Insert(Row{"id": int64(1), "body": "alpha beta"}); err != nil {
				t.Fatal(err)
			}
			if _, err := source.BuildTextIndex("body"); err != nil {
				t.Fatal(err)
			}
			// Inject a defensive repair case. The new text keeps alpha at
			// the same position, so comparing only old and new text misses it.
			source.mu.Lock()
			index := source.textIndexes["body"]
			if damage == "missing" {
				index.remove(0, "alpha")
			} else {
				index.postings["alpha"][0].positions[0] = 99
			}
			source.mu.Unlock()

			update := Row{"id": int64(1), "body": "alpha gamma"}
			result, err := source.Upsert(update, MaterializedUpsertOptions{
				ConflictField: "id",
				OnConflict:    func(_, incoming Row) (Row, error) { return incoming, nil },
			})
			if err != nil || !result.Updated {
				t.Fatalf("upsert = %+v, error = %v", result, err)
			}
			want := &materializedTextIndex{postings: make(map[string][]materializedTextPosting)}
			want.add(0, update["body"])
			if got := source.LookupText("body", "alpha gamma", 0); !reflect.DeepEqual(got, []Row{update}) {
				t.Errorf("exact phrase lookup = %#v, want updated row", got)
			}
			if !reflect.DeepEqual(source.textIndexes["body"], want) {
				t.Error("updated postings differ from cold rebuild")
			}
		})
	}
}
