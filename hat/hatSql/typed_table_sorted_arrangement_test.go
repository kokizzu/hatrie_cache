package hatSql_test

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"testing"

	"hatrie_cache/hat/hatSql"
)

func TestTypedTableSortedArrangementOrdersAndMaintainsRows(t *testing.T) {
	table := newSortedArrangementTable(t, "sorted_rows")
	for _, row := range []struct {
		key, team string
		score     int64
	}{
		{key: "c", team: "blue", score: 2},
		{key: "a", team: "red", score: 3},
		{key: "b", team: "red", score: 1},
	} {
		if _, err := table.Upsert(row.key, []hatSql.TypedTableValue{hatSql.TypedString(row.team), hatSql.TypedInt64(row.score)}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := table.Upsert("null", []hatSql.TypedTableValue{hatSql.TypedNull(), hatSql.TypedInt64(0)}); err != nil {
		t.Fatal(err)
	}

	arrangement, err := hatSql.NewTypedTableSortedArrangement(table, hatSql.TypedTableSortedArrangementDefinition{Field: "team"})
	if err != nil {
		t.Fatal(err)
	}
	assertSortedArrangementKeys(t, arrangement.Rows(), "c", "a", "b", "null")
	rows := arrangement.Rows()
	rows[0].Values[0] = hatSql.TypedString("mutated")
	if fresh := arrangement.Rows(); fresh[0].Values[0].String != "blue" {
		t.Fatalf("sorted arrangement exposed row storage: %#v", fresh)
	}

	change, err := table.Upsert("c", []hatSql.TypedTableValue{hatSql.TypedString("green"), hatSql.TypedInt64(4)})
	if err != nil {
		t.Fatal(err)
	}
	if err := arrangement.Apply([]hatSql.TypedTableChange{change}); err != nil {
		t.Fatal(err)
	}
	assertSortedArrangementKeys(t, arrangement.Rows(), "c", "a", "b", "null")

	change, err = table.Delete("a")
	if err != nil {
		t.Fatal(err)
	}
	if err := arrangement.Apply([]hatSql.TypedTableChange{change}); err != nil {
		t.Fatal(err)
	}
	assertSortedArrangementKeys(t, arrangement.Rows(), "c", "b", "null")

	change, err = table.Upsert("d", []hatSql.TypedTableValue{hatSql.TypedString("alpha"), hatSql.TypedInt64(5)})
	if err != nil {
		t.Fatal(err)
	}
	if err := arrangement.Apply([]hatSql.TypedTableChange{change}); err != nil {
		t.Fatal(err)
	}
	assertSortedArrangementKeys(t, arrangement.Rows(), "d", "c", "b", "null")
}

func TestTypedTableSortedArrangementSupportsDescendingAndNullOrdering(t *testing.T) {
	table := newSortedArrangementTable(t, "sorted_descending")
	for _, row := range []struct {
		key   string
		score int64
	}{
		{key: "one", score: 1},
		{key: "two", score: 2},
	} {
		if _, err := table.Upsert(row.key, []hatSql.TypedTableValue{hatSql.TypedString(row.key), hatSql.TypedInt64(row.score)}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := table.Upsert("null", []hatSql.TypedTableValue{hatSql.TypedString("null"), hatSql.TypedNull()}); err != nil {
		t.Fatal(err)
	}
	arrangement, err := hatSql.NewTypedTableSortedArrangement(table, hatSql.TypedTableSortedArrangementDefinition{Field: "score", Descending: true, NullsFirst: true})
	if err != nil {
		t.Fatal(err)
	}
	assertSortedArrangementKeys(t, arrangement.Rows(), "null", "two", "one")
}

func TestTypedTableSortedArrangementSupportsCompositeOrder(t *testing.T) {
	table := newSortedArrangementTable(t, "sorted_composite")
	for _, row := range []struct {
		key, team string
		score     int64
	}{
		{key: "red-high", team: "red", score: 9},
		{key: "red-low", team: "red", score: 1},
		{key: "blue-low", team: "blue", score: 1},
		{key: "blue-high", team: "blue", score: 9},
	} {
		if _, err := table.Upsert(row.key, []hatSql.TypedTableValue{hatSql.TypedString(row.team), hatSql.TypedInt64(row.score)}); err != nil {
			t.Fatal(err)
		}
	}
	arrangement, err := hatSql.NewTypedTableSortedArrangement(table, hatSql.TypedTableSortedArrangementDefinition{
		OrderBy: []hatSql.TypedTableSortedArrangementOrder{
			{Field: "team", DictionaryEncoded: true},
			{Field: "score", Descending: true},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	assertSortedArrangementKeys(t, arrangement.Rows(), "blue-high", "blue-low", "red-high", "red-low")

	change, err := table.Upsert("red-low", []hatSql.TypedTableValue{hatSql.TypedString("blue"), hatSql.TypedInt64(12)})
	if err != nil {
		t.Fatal(err)
	}
	if err := arrangement.Apply([]hatSql.TypedTableChange{change}); err != nil {
		t.Fatal(err)
	}
	assertSortedArrangementKeys(t, arrangement.Rows(), "red-low", "blue-high", "blue-low", "red-high")
}

func TestTypedTableSortedArrangementCompositeOrderPreservesNullOrdering(t *testing.T) {
	table := newSortedArrangementTable(t, "sorted_composite_null")
	for _, row := range []struct {
		key, team string
		score     hatSql.TypedTableValue
	}{
		{key: "red-null", team: "red", score: hatSql.TypedNull()},
		{key: "red-value", team: "red", score: hatSql.TypedInt64(1)},
		{key: "blue-null", team: "blue", score: hatSql.TypedNull()},
	} {
		if _, err := table.Upsert(row.key, []hatSql.TypedTableValue{hatSql.TypedString(row.team), row.score}); err != nil {
			t.Fatal(err)
		}
	}
	arrangement, err := hatSql.NewTypedTableSortedArrangement(table, hatSql.TypedTableSortedArrangementDefinition{
		OrderBy: []hatSql.TypedTableSortedArrangementOrder{
			{Field: "team"},
			{Field: "score", NullsFirst: true},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	assertSortedArrangementKeys(t, arrangement.Rows(), "blue-null", "red-null", "red-value")
}

func TestTypedTableSortedArrangementCompositeOrderDictionariesEachStringField(t *testing.T) {
	table, err := hatSql.NewTypedTable(hatSql.TypedTableSchema{
		Name: "sorted_composite_dictionary",
		Columns: []hatSql.TypedTableColumn{
			{Name: "region", Kind: hatSql.TypedTableString},
			{Name: "team", Kind: hatSql.TypedTableString},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range []struct {
		key, region, team string
	}{
		{key: "north-zulu", region: "north", team: "zulu"},
		{key: "north-alpha", region: "north", team: "alpha"},
		{key: "south-beta", region: "south", team: "beta"},
		{key: "south-alpha", region: "south", team: "alpha"},
	} {
		if _, err := table.Upsert(row.key, []hatSql.TypedTableValue{hatSql.TypedString(row.region), hatSql.TypedString(row.team)}); err != nil {
			t.Fatal(err)
		}
	}
	arrangement, err := hatSql.NewTypedTableSortedArrangement(table, hatSql.TypedTableSortedArrangementDefinition{
		OrderBy: []hatSql.TypedTableSortedArrangementOrder{
			{Field: "region", DictionaryEncoded: true},
			{Field: "team", Descending: true, DictionaryEncoded: true},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	assertSortedArrangementKeys(t, arrangement.Rows(), "north-zulu", "north-alpha", "south-beta", "south-alpha")

	change, err := table.Upsert("north-alpha", []hatSql.TypedTableValue{hatSql.TypedString("south"), hatSql.TypedString("omega")})
	if err != nil {
		t.Fatal(err)
	}
	if err := arrangement.Apply([]hatSql.TypedTableChange{change}); err != nil {
		t.Fatal(err)
	}
	assertSortedArrangementKeys(t, arrangement.Rows(), "north-zulu", "north-alpha", "south-beta", "south-alpha")
}

func TestTypedTableSortedArrangementRejectsInvalidCompositeOrder(t *testing.T) {
	table := newSortedArrangementTable(t, "sorted_composite_invalid")
	for name, definition := range map[string]hatSql.TypedTableSortedArrangementDefinition{
		"empty order":            {OrderBy: []hatSql.TypedTableSortedArrangementOrder{}},
		"missing field":          {OrderBy: []hatSql.TypedTableSortedArrangementOrder{{Field: "missing"}}},
		"duplicate field":        {OrderBy: []hatSql.TypedTableSortedArrangementOrder{{Field: "team"}, {Field: "team"}}},
		"dictionary non-string":  {OrderBy: []hatSql.TypedTableSortedArrangementOrder{{Field: "score", DictionaryEncoded: true}}},
		"ambiguous legacy field": {Field: "team", OrderBy: []hatSql.TypedTableSortedArrangementOrder{{Field: "score"}}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := hatSql.NewTypedTableSortedArrangement(table, definition); !errors.Is(err, hatSql.ErrTypedTableSortedArrangementOrder) && !errors.Is(err, hatSql.ErrTypedTableSortedArrangementField) && !errors.Is(err, hatSql.ErrTypedTableSortedArrangementDictionaryKind) {
				t.Fatalf("composite definition error = %v, want order or field error", err)
			}
		})
	}
}

func TestTypedTableSortedArrangementRowsPageReturnsBoundedIndependentSnapshot(t *testing.T) {
	table := newSortedArrangementTable(t, "sorted_page")
	for _, row := range []struct {
		key, team string
		score     int64
	}{
		{key: "c", team: "blue", score: 2},
		{key: "a", team: "red", score: 3},
		{key: "b", team: "red", score: 1},
		{key: "d", team: "yellow", score: 4},
	} {
		if _, err := table.Upsert(row.key, []hatSql.TypedTableValue{hatSql.TypedString(row.team), hatSql.TypedInt64(row.score)}); err != nil {
			t.Fatal(err)
		}
	}
	arrangement, err := hatSql.NewTypedTableSortedArrangement(table, hatSql.TypedTableSortedArrangementDefinition{Field: "team"})
	if err != nil {
		t.Fatal(err)
	}
	assertSortedArrangementKeys(t, arrangement.RowsPage(1, 2), "a", "b")
	assertSortedArrangementKeys(t, arrangement.RowsPage(3, 10), "d")
	if got := arrangement.RowsPage(4, 10); len(got) != 0 {
		t.Fatalf("page beyond end = %#v, want empty", got)
	}
	if got := arrangement.RowsPage(0, 0); len(got) != 0 {
		t.Fatalf("zero-limit page = %#v, want empty", got)
	}
	assertSortedArrangementKeys(t, arrangement.RowsPage(-1, 2), "c", "a")

	page := arrangement.RowsPage(0, 2)
	page[0].Values[0] = hatSql.TypedString("mutated")
	if page[1].Values[0].String != "red" {
		t.Fatalf("mutating one row changed the next row's values: %#v", page[1])
	}
	page[0].Values = append(page[0].Values, hatSql.TypedInt64(99))
	if page[1].Values[0].String != "red" {
		t.Fatalf("appending to one row changed the next row's values: %#v", page[1])
	}
	if fresh := arrangement.RowsPage(0, 1); fresh[0].Values[0].String != "blue" {
		t.Fatalf("sorted arrangement page exposed row storage: %#v", fresh)
	}
}

func TestTypedTableSortedArrangementDictionaryEncodedMatchesLegacyRows(t *testing.T) {
	table := newSortedArrangementTable(t, "sorted_dictionary")
	for index, team := range []string{"red", "blue", "red", "green", "blue"} {
		if _, err := table.Upsert(fmt.Sprintf("key-%d", index), []hatSql.TypedTableValue{hatSql.TypedString(team), hatSql.TypedInt64(int64(index))}); err != nil {
			t.Fatal(err)
		}
	}
	legacy, err := hatSql.NewTypedTableSortedArrangement(table, hatSql.TypedTableSortedArrangementDefinition{Field: "team"})
	if err != nil {
		t.Fatal(err)
	}
	compressed, err := hatSql.NewTypedTableSortedArrangement(table, hatSql.TypedTableSortedArrangementDefinition{Field: "team", DictionaryEncoded: true})
	if err != nil {
		t.Fatal(err)
	}
	assertSortedArrangementRowsEqual(t, legacy.Rows(), compressed.Rows())

	change, err := table.Upsert("key-0", []hatSql.TypedTableValue{hatSql.TypedString("blue"), hatSql.TypedInt64(10)})
	if err != nil {
		t.Fatal(err)
	}
	if err := legacy.Apply([]hatSql.TypedTableChange{change}); err != nil {
		t.Fatal(err)
	}
	if err := compressed.Apply([]hatSql.TypedTableChange{change}); err != nil {
		t.Fatal(err)
	}
	assertSortedArrangementRowsEqual(t, legacy.Rows(), compressed.Rows())

	change, err = table.Delete("key-1")
	if err != nil {
		t.Fatal(err)
	}
	if err := legacy.Apply([]hatSql.TypedTableChange{change}); err != nil {
		t.Fatal(err)
	}
	if err := compressed.Apply([]hatSql.TypedTableChange{change}); err != nil {
		t.Fatal(err)
	}
	assertSortedArrangementRowsEqual(t, legacy.Rows(), compressed.Rows())

	change, err = table.Upsert("key-1", []hatSql.TypedTableValue{hatSql.TypedString("red"), hatSql.TypedInt64(11)})
	if err != nil {
		t.Fatal(err)
	}
	if err := legacy.Apply([]hatSql.TypedTableChange{change}); err != nil {
		t.Fatal(err)
	}
	if err := compressed.Apply([]hatSql.TypedTableChange{change}); err != nil {
		t.Fatal(err)
	}
	assertSortedArrangementRowsEqual(t, legacy.Rows(), compressed.Rows())

	page := compressed.RowsPage(0, 1)
	page[0].Values[0] = hatSql.TypedString("mutated")
	if got := compressed.RowsPage(0, 1); reflect.DeepEqual(got, page) {
		t.Fatalf("dictionary encoded page exposed arrangement storage: %#v", got)
	}
}

func TestTypedTableSortedArrangementDictionaryEncodedPreservesNulls(t *testing.T) {
	table := newSortedArrangementTable(t, "sorted_dictionary_null")
	if _, err := table.Upsert("null", []hatSql.TypedTableValue{hatSql.TypedNull(), hatSql.TypedInt64(0)}); err != nil {
		t.Fatal(err)
	}
	if _, err := table.Upsert("value", []hatSql.TypedTableValue{hatSql.TypedString("same"), hatSql.TypedInt64(1)}); err != nil {
		t.Fatal(err)
	}
	arrangement, err := hatSql.NewTypedTableSortedArrangement(table, hatSql.TypedTableSortedArrangementDefinition{Field: "team", DictionaryEncoded: true, NullsFirst: true})
	if err != nil {
		t.Fatal(err)
	}
	assertSortedArrangementKeys(t, arrangement.Rows(), "null", "value")
	if got := arrangement.Rows()[0].Values[0]; got.Valid {
		t.Fatalf("dictionary encoded NULL = %#v, want invalid value", got)
	}
}

func TestTypedTableSortedArrangementDictionaryEncodedRejectsNonStringField(t *testing.T) {
	table := newSortedArrangementTable(t, "sorted_dictionary_invalid")
	if _, err := hatSql.NewTypedTableSortedArrangement(table, hatSql.TypedTableSortedArrangementDefinition{Field: "score", DictionaryEncoded: true}); !errors.Is(err, hatSql.ErrTypedTableSortedArrangementDictionaryKind) {
		t.Fatalf("dictionary encoded non-string error = %v, want dictionary kind error", err)
	}
}

func assertSortedArrangementRowsEqual(t testing.TB, left, right []hatSql.TypedTableMergeJoinInput) {
	t.Helper()
	if !reflect.DeepEqual(left, right) {
		t.Fatalf("sorted arrangement rows differ:\nleft=%#v\nright=%#v", left, right)
	}
}

func TestTypedTableSortedArrangementRejectsGapsAndInvalidDefinitions(t *testing.T) {
	table := newSortedArrangementTable(t, "sorted_validation")
	if _, err := hatSql.NewTypedTableSortedArrangement(table, hatSql.TypedTableSortedArrangementDefinition{Field: "missing"}); !errors.Is(err, hatSql.ErrTypedTableSortedArrangementField) {
		t.Fatalf("missing field error = %v, want field error", err)
	}
	arrangement, err := hatSql.NewTypedTableSortedArrangement(table, hatSql.TypedTableSortedArrangementDefinition{Field: "team"})
	if err != nil {
		t.Fatal(err)
	}
	first := hatSql.TypedTableChange{Sequence: 1, Operation: "INSERT", Key: "a", After: []hatSql.TypedTableValue{hatSql.TypedString("red"), hatSql.TypedInt64(1)}}
	gap := first
	gap.Sequence = 3
	if err := arrangement.Apply([]hatSql.TypedTableChange{first, gap}); !errors.Is(err, hatSql.ErrTypedTableSortedArrangementSequenceGap) {
		t.Fatalf("gap error = %v, want sequence gap", err)
	}
	if arrangement.Checkpoint() != 1 {
		t.Fatalf("checkpoint = %d, want 1", arrangement.Checkpoint())
	}
	assertSortedArrangementKeys(t, arrangement.Rows(), "a")
	if err := arrangement.Apply([]hatSql.TypedTableChange{first}); err != nil {
		t.Fatalf("replayed change error = %v", err)
	}
	if got := arrangement.Rows(); !reflect.DeepEqual(got[0].Values, first.After) {
		t.Fatalf("replayed row = %#v, want %#v", got[0].Values, first.After)
	}
}

func TestTypedTableSortedArrangementTreatsNaNAsNullLike(t *testing.T) {
	table, err := hatSql.NewTypedTable(hatSql.TypedTableSchema{
		Name:    "sorted_nan",
		Columns: []hatSql.TypedTableColumn{{Name: "value", Kind: hatSql.TypedTableFloat64}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range []struct {
		key   string
		value hatSql.TypedTableValue
	}{
		{key: "one", value: hatSql.TypedFloat64(1)},
		{key: "nan", value: hatSql.TypedFloat64(math.NaN())},
	} {
		if _, err := table.Upsert(row.key, []hatSql.TypedTableValue{row.value}); err != nil {
			t.Fatal(err)
		}
	}
	arrangement, err := hatSql.NewTypedTableSortedArrangement(table, hatSql.TypedTableSortedArrangementDefinition{Field: "value"})
	if err != nil {
		t.Fatal(err)
	}
	assertSortedArrangementKeys(t, arrangement.Rows(), "one", "nan")
}

func TestTypedTableSortedArrangementBulkApplyRebuildsDeterministicOrder(t *testing.T) {
	table := newSortedArrangementTable(t, "sorted_bulk")
	arrangement, err := hatSql.NewTypedTableSortedArrangement(table, hatSql.TypedTableSortedArrangementDefinition{Field: "team"})
	if err != nil {
		t.Fatal(err)
	}
	changes := make([]hatSql.TypedTableChange, 128)
	for index := range changes {
		value := len(changes) - index - 1
		changes[index] = hatSql.TypedTableChange{
			Sequence:  uint64(index + 1),
			Operation: "INSERT",
			Key:       fmt.Sprintf("key-%03d", value),
			After:     []hatSql.TypedTableValue{hatSql.TypedString(fmt.Sprintf("team-%03d", value)), hatSql.TypedInt64(int64(value))},
		}
	}
	if err := arrangement.Apply(changes); err != nil {
		t.Fatal(err)
	}
	want := make([]string, len(changes))
	for index := range want {
		want[index] = fmt.Sprintf("key-%03d", index)
	}
	assertSortedArrangementKeys(t, arrangement.Rows(), want...)
}

func TestTypedTableSortedArrangementBulkAppendPreservesOrder(t *testing.T) {
	table := newSortedArrangementTable(t, "sorted_bulk_append")
	arrangement, err := hatSql.NewTypedTableSortedArrangement(table, hatSql.TypedTableSortedArrangementDefinition{Field: "team"})
	if err != nil {
		t.Fatal(err)
	}
	changes := make([]hatSql.TypedTableChange, 128)
	for index := range changes {
		changes[index] = hatSql.TypedTableChange{
			Sequence:  uint64(index + 1),
			Operation: "INSERT",
			Key:       fmt.Sprintf("key-%03d", index),
			After:     []hatSql.TypedTableValue{hatSql.TypedString(fmt.Sprintf("team-%03d", index)), hatSql.TypedInt64(int64(index))},
		}
	}
	if err := arrangement.Apply(changes); err != nil {
		t.Fatal(err)
	}
	want := make([]string, len(changes))
	for index := range want {
		want[index] = fmt.Sprintf("key-%03d", index)
	}
	assertSortedArrangementKeys(t, arrangement.Rows(), want...)
}

func TestTypedTableSortedArrangementBulkAppendFallsBackForDuplicateKey(t *testing.T) {
	table := newSortedArrangementTable(t, "sorted_bulk_append_duplicate")
	arrangement, err := hatSql.NewTypedTableSortedArrangement(table, hatSql.TypedTableSortedArrangementDefinition{Field: "team"})
	if err != nil {
		t.Fatal(err)
	}
	changes := make([]hatSql.TypedTableChange, 64)
	for index := range changes {
		changes[index] = hatSql.TypedTableChange{
			Sequence:  uint64(index + 1),
			Operation: "INSERT",
			Key:       fmt.Sprintf("key-%03d", index),
			After:     []hatSql.TypedTableValue{hatSql.TypedString(fmt.Sprintf("team-%03d", index)), hatSql.TypedInt64(int64(index))},
		}
	}
	changes[len(changes)-1].Key = changes[len(changes)-2].Key
	changes[len(changes)-1].After = []hatSql.TypedTableValue{hatSql.TypedString("team-final"), hatSql.TypedInt64(999)}
	if err := arrangement.Apply(changes); err != nil {
		t.Fatal(err)
	}
	rows := arrangement.Rows()
	if len(rows) != len(changes)-1 {
		t.Fatalf("row count = %d, want %d", len(rows), len(changes)-1)
	}
	for _, row := range rows {
		if row.Key == changes[len(changes)-1].Key {
			if row.Values[0].String != "team-final" {
				t.Fatalf("duplicate key value = %#v, want final value", row.Values)
			}
			return
		}
	}
	t.Fatalf("duplicate key %q missing from rows", changes[len(changes)-1].Key)
}

func TestTypedTableSortedArrangementTailInsertPreservesOrder(t *testing.T) {
	table := newSortedArrangementTable(t, "sorted_tail_insert")
	if _, err := table.Upsert("first", []hatSql.TypedTableValue{hatSql.TypedString("alpha"), hatSql.TypedInt64(1)}); err != nil {
		t.Fatal(err)
	}
	arrangement, err := hatSql.NewTypedTableSortedArrangement(table, hatSql.TypedTableSortedArrangementDefinition{Field: "team"})
	if err != nil {
		t.Fatal(err)
	}
	change := hatSql.TypedTableChange{
		Sequence:  2,
		Operation: "INSERT",
		Key:       "last",
		After:     []hatSql.TypedTableValue{hatSql.TypedString("omega"), hatSql.TypedInt64(2)},
	}
	if err := arrangement.Apply([]hatSql.TypedTableChange{change}); err != nil {
		t.Fatal(err)
	}
	assertSortedArrangementKeys(t, arrangement.Rows(), "first", "last")
}

func TestTypedTableSortedArrangementBulkApplyHandlesDeleteAndReinsert(t *testing.T) {
	table := newSortedArrangementTable(t, "sorted_bulk_reinsert")
	if _, err := table.Upsert("same", []hatSql.TypedTableValue{hatSql.TypedString("old"), hatSql.TypedInt64(1)}); err != nil {
		t.Fatal(err)
	}
	arrangement, err := hatSql.NewTypedTableSortedArrangement(table, hatSql.TypedTableSortedArrangementDefinition{Field: "team"})
	if err != nil {
		t.Fatal(err)
	}
	changes := make([]hatSql.TypedTableChange, 64)
	for index := range changes {
		changes[index] = hatSql.TypedTableChange{
			Sequence:  uint64(index + 2),
			Operation: "INSERT",
			Key:       fmt.Sprintf("key-%03d", index),
			After:     []hatSql.TypedTableValue{hatSql.TypedString(fmt.Sprintf("team-%03d", index)), hatSql.TypedInt64(int64(index))},
		}
	}
	changes[0] = hatSql.TypedTableChange{Sequence: 2, Operation: "DELETE", Key: "same"}
	changes[1] = hatSql.TypedTableChange{Sequence: 3, Operation: "INSERT", Key: "same", After: []hatSql.TypedTableValue{hatSql.TypedString("team-999"), hatSql.TypedInt64(999)}}
	if err := arrangement.Apply(changes); err != nil {
		t.Fatal(err)
	}
	rows := arrangement.Rows()
	if len(rows) != len(changes)-1 {
		t.Fatalf("row count = %d, want %d", len(rows), len(changes)-1)
	}
	count := 0
	for _, row := range rows {
		if row.Key == "same" {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("reinserted key count = %d, want 1", count)
	}
}

func TestMZ038SortedArrangementBulkUpdatesPreserveAndRebuildOrder(t *testing.T) {
	for _, dictionaryEncoded := range []bool{false, true} {
		name := "legacy"
		if dictionaryEncoded {
			name = "dictionary"
		}
		t.Run(name, func(t *testing.T) {
			table := newSortedArrangementTable(t, "sorted_bulk_update_"+name)
			arrangement, err := hatSql.NewTypedTableSortedArrangement(table, hatSql.TypedTableSortedArrangementDefinition{
				Field:             "team",
				DictionaryEncoded: dictionaryEncoded,
			})
			if err != nil {
				t.Fatal(err)
			}

			const rowCount = 128
			initial := make([]hatSql.TypedTableChange, rowCount)
			for index := range initial {
				initial[index] = hatSql.TypedTableChange{
					Sequence:  uint64(index + 1),
					Operation: "INSERT",
					Key:       fmt.Sprintf("key-%03d", index),
					After: []hatSql.TypedTableValue{
						hatSql.TypedString(fmt.Sprintf("team-%03d", index)),
						hatSql.TypedInt64(int64(index)),
					},
				}
			}
			if err := arrangement.Apply(initial); err != nil {
				t.Fatal(err)
			}

			preserving := make([]hatSql.TypedTableChange, rowCount)
			for index := range preserving {
				preserving[index] = hatSql.TypedTableChange{
					Sequence:  uint64(rowCount + index + 1),
					Operation: "UPDATE",
					Key:       fmt.Sprintf("key-%03d", index),
					After: []hatSql.TypedTableValue{
						hatSql.TypedString(fmt.Sprintf("team-%03d", index)),
						hatSql.TypedInt64(int64(index + 1000)),
					},
				}
			}
			if err := arrangement.Apply(preserving); err != nil {
				t.Fatal(err)
			}
			wantPreserved := make([]string, rowCount)
			for index := range wantPreserved {
				wantPreserved[index] = fmt.Sprintf("key-%03d", index)
			}
			assertSortedArrangementKeys(t, arrangement.Rows(), wantPreserved...)
			for index, row := range arrangement.Rows() {
				if row.Values[1].Int64 != int64(index+1000) {
					t.Fatalf("preserving update score for %q = %d, want %d", row.Key, row.Values[1].Int64, index+1000)
				}
			}
			if got := arrangement.Checkpoint(); got != 2*rowCount {
				t.Fatalf("checkpoint after preserving updates = %d, want %d", got, 2*rowCount)
			}

			reordering := make([]hatSql.TypedTableChange, rowCount)
			for index := range reordering {
				team := fmt.Sprintf("team-%03d", index)
				if index == 0 {
					team = "team-999"
				}
				reordering[index] = hatSql.TypedTableChange{
					Sequence:  uint64(2*rowCount + index + 1),
					Operation: "UPDATE",
					Key:       fmt.Sprintf("key-%03d", index),
					After:     []hatSql.TypedTableValue{hatSql.TypedString(team), hatSql.TypedInt64(int64(index + 2000))},
				}
			}
			if err := arrangement.Apply(reordering); err != nil {
				t.Fatal(err)
			}
			wantAfterReorder := make([]string, rowCount)
			for index := range wantAfterReorder {
				if index == rowCount-1 {
					wantAfterReorder[index] = "key-000"
				} else {
					wantAfterReorder[index] = fmt.Sprintf("key-%03d", index+1)
				}
			}
			assertSortedArrangementKeys(t, arrangement.Rows(), wantAfterReorder...)

			if err := arrangement.Apply([]hatSql.TypedTableChange{{
				Sequence:  3*rowCount + 1,
				Operation: "UPDATE",
				Key:       "key-000",
				After:     []hatSql.TypedTableValue{hatSql.TypedString("team-000"), hatSql.TypedInt64(3000)},
			}}); err != nil {
				t.Fatal(err)
			}
			wantRestored := make([]string, rowCount)
			for index := range wantRestored {
				wantRestored[index] = fmt.Sprintf("key-%03d", index)
			}
			assertSortedArrangementKeys(t, arrangement.Rows(), wantRestored...)
			if got := arrangement.Checkpoint(); got != 3*rowCount+1 {
				t.Fatalf("checkpoint after fallback and single update = %d, want %d", got, 3*rowCount+1)
			}
		})
	}
}

func newSortedArrangementTable(t testing.TB, name string) *hatSql.TypedTable {
	t.Helper()
	table, err := hatSql.NewTypedTable(hatSql.TypedTableSchema{
		Name: name,
		Columns: []hatSql.TypedTableColumn{
			{Name: "team", Kind: hatSql.TypedTableString},
			{Name: "score", Kind: hatSql.TypedTableInt64},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return table
}

func assertSortedArrangementKeys(t *testing.T, rows []hatSql.TypedTableMergeJoinInput, want ...string) {
	t.Helper()
	got := make([]string, len(rows))
	for index, row := range rows {
		got[index] = row.Key
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("sorted arrangement keys = %v, want %v", got, want)
	}
}
