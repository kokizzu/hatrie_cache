package hatSql

import (
	"errors"
	"math"
	"math/rand"
	"reflect"
	"testing"
)

const incrementalMultisetRandomizedTestBatchLimit = 8

func TestMZ035IncrementalMultisetRepeatedRowConflict(t *testing.T) {
	for _, tc := range []struct {
		name string
		row  Row
	}{
		{"shared NaN", Row{"value": math.NaN()}},
		{"typed nil bytes", Row{"value": []byte(nil)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Reuse the same map for both occurrences. The generic path
			// validates against a clone, never the caller's map identity.
			updates := []DifferentialRow{
				{Key: "a", Diff: 1, Row: tc.row},
				{Key: "b", Diff: 1, Row: Row{"value": 2}},
				{Key: "a", Diff: 1, Row: tc.row},
			}
			multiset := NewIncrementalMultiset()
			changes, err := multiset.Apply(updates)
			if !errors.Is(err, ErrIncrementalMultisetRowConflict) || len(changes) != 0 || len(multiset.Snapshot()) != 0 {
				t.Fatalf("got error %v, %d changes and %d retained rows, want atomic row conflict", err, len(changes), len(multiset.Snapshot()))
			}
		})
	}
}

func TestMZ035IncrementalMultisetPreservesMultiplicityAndEmitsDeltas(t *testing.T) {
	multiset := NewIncrementalMultiset()
	row := Row{"id": int64(1), "value": "alpha"}

	changes, err := multiset.Apply([]DifferentialRow{{Key: "a", Time: 7, Diff: 2, Row: row}})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(changes, []DifferentialRow{{Key: "a", Time: 7, Diff: 2, Row: row}}) {
		t.Fatalf("initial changes = %#v", changes)
	}
	row["value"] = "mutated"

	changes, err = multiset.Apply([]DifferentialRow{{Key: "a", Time: 8, Diff: 3, Row: Row{"id": int64(1), "value": "alpha"}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(changes) != 1 || changes[0].Diff != 3 {
		t.Fatalf("second changes = %#v, want +3", changes)
	}
	if count, ok := multiset.Count("a"); !ok || count != 5 {
		t.Fatalf("Count(a) = %d/%v, want 5/true", count, ok)
	}

	changes, err = multiset.Apply([]DifferentialRow{
		{Key: "a", Time: 9, Diff: -1, Row: Row{"id": int64(1), "value": "alpha"}},
		{Key: "a", Time: 9, Diff: -1, Row: Row{"id": int64(1), "value": "alpha"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(changes) != 1 || changes[0].Diff != -2 {
		t.Fatalf("retraction changes = %#v, want -2", changes)
	}
	snapshot := multiset.Snapshot()
	if len(snapshot) != 1 || snapshot[0].Diff != 3 || snapshot[0].Row["value"] != "alpha" {
		t.Fatalf("snapshot = %#v, want multiplicity 3 and cloned alpha row", snapshot)
	}

	snapshot[0].Row["value"] = "changed"
	if multiset.Snapshot()[0].Row["value"] != "alpha" {
		t.Fatal("Snapshot() leaked mutable row state")
	}
}

func TestMZ035IncrementalMultisetAppliesBatchesAtomically(t *testing.T) {
	multiset := NewIncrementalMultiset()
	if _, err := multiset.Apply([]DifferentialRow{{Key: "a", Diff: 2, Row: Row{"id": int64(1)}}}); err != nil {
		t.Fatal(err)
	}

	_, err := multiset.Apply([]DifferentialRow{
		{Key: "b", Diff: 1, Row: Row{"id": int64(2)}},
		{Key: "a", Diff: -3, Row: Row{"id": int64(1)}},
	})
	if !errors.Is(err, ErrIncrementalMultisetNegativeMultiplicity) {
		t.Fatalf("invalid batch error = %v, want negative multiplicity", err)
	}
	if count, ok := multiset.Count("a"); !ok || count != 2 {
		t.Fatalf("a after rejected batch = %d/%v, want 2/true", count, ok)
	}
	if _, ok := multiset.Count("b"); ok {
		t.Fatal("rejected batch published key b")
	}
}

func TestMZ035IncrementalMultisetRejectsConflictsAndOverflow(t *testing.T) {
	multiset := NewIncrementalMultiset()
	if _, err := multiset.Apply([]DifferentialRow{{Key: "a", Diff: 1, Row: Row{"id": int64(1)}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := multiset.Apply([]DifferentialRow{{Key: "a", Diff: 1, Row: Row{"id": int64(2)}}}); !errors.Is(err, ErrIncrementalMultisetRowConflict) {
		t.Fatalf("row conflict error = %v", err)
	}
	if _, err := multiset.Apply([]DifferentialRow{{Key: "a", Diff: -1, Row: Row{"id": int64(2)}}}); !errors.Is(err, ErrIncrementalMultisetRowConflict) {
		t.Fatalf("retraction row conflict error = %v", err)
	}

	max := NewIncrementalMultiset()
	if _, err := max.Apply([]DifferentialRow{{Key: "max", Diff: int64(^uint64(0) >> 1), Row: Row{"id": int64(3)}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := max.Apply([]DifferentialRow{{Key: "max", Diff: 1, Row: Row{"id": int64(3)}}}); !errors.Is(err, ErrIncrementalMultisetOverflow) {
		t.Fatalf("overflow error = %v", err)
	}
}

func TestMZ035IncrementalMultisetRejectsInvalidKeysAndTreatsZeroDiffAsNoOp(t *testing.T) {
	multiset := NewIncrementalMultiset()

	if _, err := multiset.Apply([]DifferentialRow{{Diff: 1}}); err != ErrIncrementalMultisetInvalidKey {
		t.Fatalf("empty key error = %v, want %v", err, ErrIncrementalMultisetInvalidKey)
	}
	if changes, err := multiset.Apply([]DifferentialRow{{Key: "ignored", Diff: 0}}); err != nil || changes != nil {
		t.Fatalf("zero-diff update = %#v, %v; want nil, nil", changes, err)
	}
	if count, ok := multiset.Count("ignored"); ok || count != 0 {
		t.Fatalf("zero-diff count = %d, %v; want 0, false", count, ok)
	}
}

func TestMZ035IncrementalMultisetSmallBatchesMatchGeneric(t *testing.T) {
	for _, shape := range []struct {
		name      string
		keyCount  int
		batchSize int
	}{
		{name: "two_updates", keyCount: 2, batchSize: 2},
		{name: "four_updates", keyCount: 2, batchSize: 4},
		{name: "eight_updates", keyCount: 8, batchSize: 8},
		{name: "nine_updates_fallback", keyCount: 9, batchSize: 9},
	} {
		updates := make([]DifferentialRow, shape.batchSize)
		for index := range updates {
			keyIndex := index % shape.keyCount
			key := string(rune('a' + keyIndex))
			updates[index] = DifferentialRow{
				Key:  key,
				Time: uint64(index + 1),
				Diff: 1,
				Row:  Row{"id": int64(keyIndex)},
			}
		}

		generic := NewIncrementalMultiset()
		dispatched := NewIncrementalMultiset()
		want, err := generic.applyGenericBatch(updates)
		if err != nil {
			t.Fatalf("%s generic apply error = %v", shape.name, err)
		}
		got, err := dispatched.Apply(updates)
		if err != nil {
			t.Fatalf("%s Apply error = %v", shape.name, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s Apply changes = %#v, want %#v", shape.name, got, want)
		}
		if !reflect.DeepEqual(dispatched.Snapshot(), generic.Snapshot()) {
			t.Fatalf("%s Apply state = %#v, want %#v", shape.name, dispatched.Snapshot(), generic.Snapshot())
		}
	}
}

func TestMZ035IncrementalMultisetSmallBatchesMatchGenericFromExistingState(t *testing.T) {
	generic := NewIncrementalMultiset()
	dispatched := NewIncrementalMultiset()
	seed := []DifferentialRow{
		{Key: "a", Time: 5, Diff: 3, Row: Row{"id": int64(1), "value": "alpha"}},
		{Key: "b", Time: 7, Diff: 2, Row: Row{"id": int64(2), "value": "beta"}},
	}
	if _, err := generic.applyGenericBatch(seed); err != nil {
		t.Fatalf("generic seed error = %v", err)
	}
	if _, err := dispatched.Apply(seed); err != nil {
		t.Fatalf("dispatched seed error = %v", err)
	}

	updates := []DifferentialRow{
		{Key: "b", Time: 8, Diff: -1},
		{Key: "c", Time: 9, Diff: 2, Row: Row{"id": int64(3), "value": "gamma"}},
		{Key: "a", Diff: -2},
		{Key: "d", Time: 10, Diff: 0},
		{Key: "b", Time: 11, Diff: 1},
		{Key: "a", Time: 12, Diff: 1, Row: Row{"id": int64(1), "value": "alpha"}},
	}
	want, err := generic.applyGenericBatch(updates)
	if err != nil {
		t.Fatalf("generic update error = %v", err)
	}
	got, err := dispatched.Apply(updates)
	if err != nil {
		t.Fatalf("dispatched update error = %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("dispatched changes = %#v, want %#v", got, want)
	}
	if !reflect.DeepEqual(dispatched.Snapshot(), generic.Snapshot()) {
		t.Fatalf("dispatched state = %#v, want %#v", dispatched.Snapshot(), generic.Snapshot())
	}
}

func TestMZ035IncrementalMultisetSmallBatchesMatchGenericRandomized(t *testing.T) {
	random := rand.New(rand.NewSource(35035))
	keys := []string{"", "a", "b", "c", "d"}

	for iteration := 0; iteration < 512; iteration++ {
		generic := NewIncrementalMultiset()
		dispatched := NewIncrementalMultiset()
		seed := []DifferentialRow{
			{Key: "a", Time: 1, Diff: 3, Row: Row{"id": int64(1)}},
			{Key: "b", Time: 2, Diff: 2, Row: Row{"id": int64(2)}},
		}
		if _, err := generic.applyGenericBatch(seed); err != nil {
			t.Fatalf("iteration %d generic seed error = %v", iteration, err)
		}
		if _, err := dispatched.Apply(seed); err != nil {
			t.Fatalf("iteration %d dispatched seed error = %v", iteration, err)
		}

		updateCount := 2 + random.Intn(incrementalMultisetRandomizedTestBatchLimit-1)
		updates := make([]DifferentialRow, updateCount)
		for index := range updates {
			key := keys[random.Intn(len(keys))]
			if index == 0 {
				key = "a"
			} else if index == 1 {
				key = "b"
			}

			var row Row
			switch random.Intn(3) {
			case 1:
				var id int64
				switch key {
				case "a":
					id = 1
				case "b":
					id = 2
				case "c":
					id = 3
				case "d":
					id = 4
				}
				row = Row{"id": id}
			case 2:
				row = Row{"id": "conflicting"}
			}

			updates[index] = DifferentialRow{
				Key:  key,
				Time: uint64(random.Intn(8)),
				Diff: int64(random.Intn(7) - 3),
				Row:  row,
			}
		}

		beforeGeneric := generic.Snapshot()
		beforeDispatched := dispatched.Snapshot()
		want, wantErr := generic.applyGenericBatch(updates)
		got, gotErr := dispatched.Apply(updates)
		if gotErr != wantErr {
			t.Fatalf("iteration %d error = %v, want %v; updates=%#v", iteration, gotErr, wantErr, updates)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("iteration %d changes = %#v, want %#v; updates=%#v", iteration, got, want, updates)
		}
		if gotErr != nil && (!reflect.DeepEqual(generic.Snapshot(), beforeGeneric) || !reflect.DeepEqual(dispatched.Snapshot(), beforeDispatched)) {
			t.Fatalf("iteration %d rejected batch changed state: generic %#v -> %#v, dispatched %#v -> %#v", iteration, beforeGeneric, generic.Snapshot(), beforeDispatched, dispatched.Snapshot())
		}
		if !reflect.DeepEqual(dispatched.Snapshot(), generic.Snapshot()) {
			t.Fatalf("iteration %d state = %#v, want %#v; updates=%#v", iteration, dispatched.Snapshot(), generic.Snapshot(), updates)
		}
	}
}

func TestMZ035IncrementalMultisetSmallBatchesStayAtomicAndCloneRows(t *testing.T) {
	multiset := NewIncrementalMultiset()
	first := Row{"id": int64(1), "value": "alpha"}
	second := Row{"id": int64(2), "value": "beta"}
	if _, err := multiset.Apply([]DifferentialRow{
		{Key: "b", Diff: 1, Row: first},
		{Key: "a", Diff: 1, Row: second},
	}); err != nil {
		t.Fatal(err)
	}
	first["value"] = "changed"
	second["value"] = "changed"
	if snapshot := multiset.Snapshot(); snapshot[0].Row["value"] != "beta" || snapshot[1].Row["value"] != "alpha" {
		t.Fatalf("small-batch retained caller rows: %#v", snapshot)
	}

	before := multiset.Snapshot()
	_, err := multiset.Apply([]DifferentialRow{
		{Key: "a", Diff: -100, Row: Row{"id": int64(2), "value": "beta"}},
		{Key: "b", Diff: 1, Row: Row{"id": int64(1), "value": "alpha"}},
	})
	if !errors.Is(err, ErrIncrementalMultisetNegativeMultiplicity) {
		t.Fatalf("invalid small-batch error = %v, want negative multiplicity", err)
	}
	if after := multiset.Snapshot(); !reflect.DeepEqual(after, before) {
		t.Fatalf("rejected small batch changed state: %#v -> %#v", before, after)
	}

	multiset.counts["c"] = math.MaxInt64
	multiset.rows["c"] = Row{"id": int64(3), "value": "gamma"}
	multiset.times["c"] = 3
	before = multiset.Snapshot()
	_, err = multiset.Apply([]DifferentialRow{
		{Key: "c", Diff: 1, Row: Row{"id": int64(3), "value": "gamma"}},
		{Key: "a", Diff: 1, Row: Row{"id": int64(2), "value": "beta"}},
	})
	if !errors.Is(err, ErrIncrementalMultisetOverflow) {
		t.Fatalf("overflow small-batch error = %v, want overflow", err)
	}
	if after := multiset.Snapshot(); !reflect.DeepEqual(after, before) {
		t.Fatalf("overflow rejection changed state: %#v -> %#v", before, after)
	}
}
