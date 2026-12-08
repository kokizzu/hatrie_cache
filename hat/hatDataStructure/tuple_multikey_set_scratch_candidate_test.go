package hatDataStructure

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"testing"
	"time"
)

type tupleMultikeySetOp struct {
	id     uint64
	keys   []TupleFieldValue
	delete bool
}

func tupleMultikeySetOriginal(index *TupleMultikeyIndex, id uint64, keys []TupleFieldValue) error {
	if index == nil || index.index == nil {
		return errors.New("hatDataStructure: nil tuple multikey index")
	}
	encoded := make([]string, len(keys))
	for position, key := range keys {
		value, err := encodeTupleMultikeyKey(key)
		if err != nil {
			return fmt.Errorf("tuple multikey key %d: %w", position, err)
		}
		encoded[position] = value
	}
	return index.index.Set(id, encoded)
}

func tupleMultikeySetSmallScratch(index *TupleMultikeyIndex, id uint64, keys []TupleFieldValue) error {
	if index == nil || index.index == nil {
		return errors.New("hatDataStructure: nil tuple multikey index")
	}
	var inline [8]string
	var encoded []string
	if len(keys) <= len(inline) {
		encoded = inline[:len(keys)]
	} else {
		encoded = make([]string, len(keys))
	}
	for position, key := range keys {
		value, err := encodeTupleMultikeyKey(key)
		if err != nil {
			return fmt.Errorf("tuple multikey key %d: %w", position, err)
		}
		encoded[position] = value
	}
	return index.index.Set(id, encoded)
}

func tupleMultikeySetAssertSameState(t *testing.T, label string, left, right *TupleMultikeyIndex) {
	t.Helper()
	if !reflect.DeepEqual(left.index.byKey, right.index.byKey) {
		t.Fatalf("%s byKey differs", label)
	}
	if !reflect.DeepEqual(left.index.byID, right.index.byID) {
		t.Fatalf("%s byID differs", label)
	}
	if left.Len() != right.Len() || left.KeyCount() != right.KeyCount() {
		t.Fatalf("%s counts = (%d, %d), want (%d, %d)", label, left.Len(), left.KeyCount(), right.Len(), right.KeyCount())
	}
}

func tupleMultikeySetAssertSameError(t *testing.T, label string, left, right error) {
	t.Helper()
	if (left == nil) != (right == nil) {
		t.Fatalf("%s errors = %v / %v", label, left, right)
	}
	if left != nil && left.Error() != right.Error() {
		t.Fatalf("%s error strings = %q / %q", label, left, right)
	}
}

func TestTupleMultikeyIndexSmallScratchCandidateParity(t *testing.T) {
	options := TupleMultikeyIndexOptions{MaxKeysPerItem: 12, MaxItems: 3}
	production := NewTupleMultikeyIndex(options)
	reference := NewTupleMultikeyIndex(options)
	candidate := NewTupleMultikeyIndex(options)

	date := time.Date(2024, time.January, 2, 0, 0, 0, 0, time.UTC)
	timestamp := date.Add(123 * time.Nanosecond)
	largeKeys := make([]TupleFieldValue, 10)
	for position := range largeKeys {
		largeKeys[position] = TupleString("large-" + strconv.Itoa(position))
	}
	eightKeys := largeKeys[:8]
	tooManyKeys := make([]TupleFieldValue, 13)
	for position := range tooManyKeys {
		tooManyKeys[position] = TupleInt64(int64(position))
	}
	invalid := TupleFieldValue{Kind: TupleFieldInvalid, Valid: true}
	operations := []tupleMultikeySetOp{
		{id: 1, keys: []TupleFieldValue{
			TupleString("7"), TupleInt64(7), TupleUint64(7), TupleBytes([]byte("7")),
			TupleNull(), TupleBool(true), TupleDate(date), TupleTimestamp(timestamp), TupleFloat64(math.Pi),
		}},
		{id: 2, keys: []TupleFieldValue{TupleString("7"), TupleInt64(7)}},
		{id: 3, keys: eightKeys},
		{id: 3, keys: largeKeys},
		{id: 1, keys: []TupleFieldValue{TupleString("red"), TupleInt64(2), TupleString("red")}},
		{id: 1, keys: []TupleFieldValue{TupleInt64(2), TupleString("red")}},
		{id: 2, keys: []TupleFieldValue{TupleString("changed"), invalid}},
		{id: 1, keys: tooManyKeys},
		{id: 4, keys: []TupleFieldValue{TupleString("item-limit")}},
		{id: 2, delete: true},
		{id: 4, keys: []TupleFieldValue{TupleString("item-limit")}},
		{id: 3, delete: true},
		{id: 1, keys: nil},
	}
	for position, operation := range operations {
		label := fmt.Sprintf("operation-%d", position)
		if operation.delete {
			productionDeleted := production.Delete(operation.id)
			referenceDeleted := reference.Delete(operation.id)
			candidateDeleted := candidate.Delete(operation.id)
			if productionDeleted != referenceDeleted || productionDeleted != candidateDeleted {
				t.Fatalf("%s delete results = %t/%t/%t", label, productionDeleted, referenceDeleted, candidateDeleted)
			}
		} else {
			productionErr := production.Set(operation.id, operation.keys)
			referenceErr := tupleMultikeySetOriginal(reference, operation.id, operation.keys)
			candidateErr := tupleMultikeySetSmallScratch(candidate, operation.id, operation.keys)
			tupleMultikeySetAssertSameError(t, label+" production/reference", productionErr, referenceErr)
			tupleMultikeySetAssertSameError(t, label+" production/candidate", productionErr, candidateErr)
		}
		tupleMultikeySetAssertSameState(t, label+" production/reference", production, reference)
		tupleMultikeySetAssertSameState(t, label+" production/candidate", production, candidate)
	}

	var nilIndex *TupleMultikeyIndex
	productionErr := nilIndex.Set(1, nil)
	referenceErr := tupleMultikeySetOriginal(nilIndex, 1, nil)
	candidateErr := tupleMultikeySetSmallScratch(nilIndex, 1, nil)
	tupleMultikeySetAssertSameError(t, "nil receiver production/reference", productionErr, referenceErr)
	tupleMultikeySetAssertSameError(t, "nil receiver production/candidate", productionErr, candidateErr)
}
