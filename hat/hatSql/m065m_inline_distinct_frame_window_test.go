package hatSql

import (
	"testing"
)

func TestM065mDistinctWindowSingletonParity(t *testing.T) {
	const framePreceding = 2
	window := m065mNewInlineDistinctWindow(t, framePreceding)
	rowsByPartition := make(map[string][]interface{})
	rows := []Row{
		{"id": "singleton-1", "partition": "singleton", "order": int64(1), "value": int64(0)},
		{"id": "singleton-2", "partition": "singleton", "order": int64(2), "value": nil},
		{"id": "singleton-3", "partition": "singleton", "order": int64(3), "value": int64(0)},
		{"id": "singleton-4", "partition": "singleton", "order": int64(4), "value": int64(0)},
	}
	for _, row := range rows {
		m065mAppendAndCheckDistinctOutput(t, window, rowsByPartition, row, framePreceding)
	}

}

func TestM065mDistinctWindowPromotionParity(t *testing.T) {
	const framePreceding = 1
	window := m065mNewInlineDistinctWindow(t, framePreceding)
	rowsByPartition := make(map[string][]interface{})
	rows := []Row{
		{"id": "positive-1", "partition": "positive", "order": int64(1), "value": int64(17)},
		{"id": "positive-2", "partition": "positive", "order": int64(2), "value": nil},
		{"id": "positive-3", "partition": "positive", "order": int64(3), "value": int64(17)},
		{"id": "positive-4", "partition": "positive", "order": int64(4), "value": int64(9223372036854775807)},
		{"id": "negative-1", "partition": "negative", "order": int64(1), "value": int64(-9223372036854775808)},
		{"id": "positive-5", "partition": "positive", "order": int64(5), "value": nil},
		{"id": "positive-6", "partition": "positive", "order": int64(6), "value": int64(9223372036854775807)},
	}
	for _, row := range rows {
		m065mAppendAndCheckDistinctOutput(t, window, rowsByPartition, row, framePreceding)
	}
}

func m065mNewInlineDistinctWindow(t *testing.T, framePreceding int) *IncrementalFrameWindow {
	t.Helper()
	window, err := NewIncrementalFrameWindow(IncrementalFrameWindowDefinition{
		Kind:           IncrementalWindowFrameCountDistinctInt64,
		OutputColumn:   "distinct_count",
		FramePreceding: framePreceding,
		PartitionKey:   func(row Row) (string, error) { return row["partition"].(string), nil },
		OrderKey:       func(row Row) (interface{}, error) { return row["order"], nil },
		RowKey:         func(row Row) (string, error) { return row["id"].(string), nil },
		ValueKey:       func(row Row) (interface{}, error) { return row["value"], nil },
	})
	if err != nil {
		t.Fatalf("new inline distinct window: %v", err)
	}
	return window
}

func m065mAppendAndCheckDistinctOutput(
	t *testing.T,
	window *IncrementalFrameWindow,
	rowsByPartition map[string][]interface{},
	row Row,
	framePreceding int,
) {
	t.Helper()
	updates, err := window.Append([]Row{row})
	if err != nil {
		t.Fatalf("append row %q: %v", row["id"], err)
	}
	if len(updates) != 1 {
		t.Fatalf("append row %q returned %d updates, want 1", row["id"], len(updates))
	}
	partition := row["partition"].(string)
	rowsByPartition[partition] = append(rowsByPartition[partition], row["value"])
	want := m065mReferenceDistinctCount(rowsByPartition[partition], framePreceding)
	got, ok := updates[0].Row["distinct_count"].(int64)
	if !ok || got != want {
		t.Fatalf("row %q distinct_count = %#v, want %d", row["id"], updates[0].Row["distinct_count"], want)
	}
}

func m065mReferenceDistinctCount(values []interface{}, framePreceding int) int64 {
	first := len(values) - framePreceding - 1
	if first < 0 {
		first = 0
	}
	distinct := make(map[int64]struct{}, len(values)-first)
	for _, value := range values[first:] {
		if value, ok := value.(int64); ok {
			distinct[value] = struct{}{}
		}
	}
	return int64(len(distinct))
}
