package hatSql

import (
	"fmt"
	"reflect"
	"testing"
	"time"
)

func TestMZ028BatchedNewGroupsMergeOrderedReferences(t *testing.T) {
	table, err := NewTypedTable(TypedTableSchema{
		Name: "events_merge",
		Columns: []TypedTableColumn{
			{Name: "team", Kind: TypedTableString},
			{Name: "points", Kind: TypedTableInt64},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	aggregate, err := NewTypedTableAggregate(table, TypedTableAggregateDefinition{
		GroupBy:  []string{"team"},
		SumField: "points",
	})
	if err != nil {
		t.Fatal(err)
	}
	initial := make([]TypedTableChange, 256)
	for index := range initial {
		initial[index] = TypedTableChange{
			Sequence: uint64(index + 1),
			After:    []TypedTableValue{TypedString(fmt.Sprintf("team-%03d", index)), TypedInt64(int64(index))},
		}
	}
	if err := aggregate.Apply(initial); err != nil {
		t.Fatal(err)
	}
	aggregate.Rows()
	compactions := aggregate.compactionCount
	pending := []TypedTableChange{
		{Sequence: 257, After: []TypedTableValue{TypedString("team-000-new"), TypedInt64(1000)}},
		{Sequence: 258, After: []TypedTableValue{TypedString("team-200-new"), TypedInt64(2000)}},
	}
	if err := aggregate.Apply(pending); err != nil {
		t.Fatal(err)
	}
	got := aggregate.Rows()
	if aggregate.compactionCount != compactions {
		t.Fatalf("batched merge compaction count = %d, want unchanged %d", aggregate.compactionCount, compactions)
	}

	expectedTable, err := NewTypedTable(TypedTableSchema{
		Name: "events_merge_expected",
		Columns: []TypedTableColumn{
			{Name: "team", Kind: TypedTableString},
			{Name: "points", Kind: TypedTableInt64},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	expected, err := NewTypedTableAggregate(expectedTable, TypedTableAggregateDefinition{
		GroupBy:  []string{"team"},
		SumField: "points",
	})
	if err != nil {
		t.Fatal(err)
	}
	all := append(append([]TypedTableChange(nil), initial...), pending...)
	if err := expected.Apply(all); err != nil {
		t.Fatal(err)
	}
	if want := expected.Rows(); !reflect.DeepEqual(got, want) {
		t.Fatalf("batched merge rows = %#v, want %#v", got, want)
	}
}

var mz028BatchedMergeBenchmarkRows []Row

func BenchmarkMZ028BatchedNewGroups(b *testing.B) {
	const initialGroups = 4096
	const batchGroups = 128
	b.ReportAllocs()
	b.ResetTimer()
	for iteration := 0; iteration < b.N; iteration++ {
		b.StopTimer()
		table, err := NewTypedTable(TypedTableSchema{
			Name: fmt.Sprintf("events_benchmark_%d", iteration),
			Columns: []TypedTableColumn{
				{Name: "team", Kind: TypedTableString},
				{Name: "points", Kind: TypedTableInt64},
			},
		})
		if err != nil {
			b.Fatal(err)
		}
		aggregate, err := NewTypedTableAggregate(table, TypedTableAggregateDefinition{
			GroupBy:  []string{"team"},
			SumField: "points",
		})
		if err != nil {
			b.Fatal(err)
		}
		initial := make([]TypedTableChange, initialGroups)
		for index := range initial {
			initial[index] = TypedTableChange{
				Sequence: uint64(index + 1),
				After:    []TypedTableValue{TypedString(fmt.Sprintf("team-%05d", index)), TypedInt64(int64(index))},
			}
		}
		if err := aggregate.Apply(initial); err != nil {
			b.Fatal(err)
		}
		aggregate.Rows()
		pending := make([]TypedTableChange, batchGroups)
		for index := range pending {
			pending[index] = TypedTableChange{
				Sequence: uint64(initialGroups + index + 1),
				After:    []TypedTableValue{TypedString(fmt.Sprintf("team-%05d-new", index*32)), TypedInt64(int64(index))},
			}
		}
		b.StartTimer()
		if err := aggregate.Apply(pending); err != nil {
			b.Fatal(err)
		}
		mz028BatchedMergeBenchmarkRows = aggregate.Rows()
	}
}

func TestMZ028BatchedNewGroupsSmallBatchParity(t *testing.T) {
	for _, batchGroups := range []int{2, 4, 8} {
		t.Run(fmt.Sprintf("batch_%d", batchGroups), func(t *testing.T) {
			const initialGroups = 256
			table, err := NewTypedTable(TypedTableSchema{
				Name: "events_small_batch",
				Columns: []TypedTableColumn{
					{Name: "team", Kind: TypedTableString},
					{Name: "points", Kind: TypedTableInt64},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			aggregate, err := NewTypedTableAggregate(table, TypedTableAggregateDefinition{
				GroupBy:  []string{"team"},
				SumField: "points",
			})
			if err != nil {
				t.Fatal(err)
			}
			initial := make([]TypedTableChange, initialGroups)
			for index := range initial {
				initial[index] = TypedTableChange{
					Sequence: uint64(index + 1),
					After:    []TypedTableValue{TypedString(fmt.Sprintf("team-%03d", index)), TypedInt64(int64(index))},
				}
			}
			if err := aggregate.Apply(initial); err != nil {
				t.Fatal(err)
			}
			aggregate.Rows()
			if batchGroups == 2 {
				ordered := aggregate.compactGroupOrder
				withSpareCapacity := make([]typedTableAggregateGroupReference, len(ordered), len(ordered)+16)
				copy(withSpareCapacity, ordered)
				aggregate.compactGroupOrder = withSpareCapacity
			}
			compactions := aggregate.compactionCount
			pending := make([]TypedTableChange, batchGroups)
			for index := range pending {
				pending[index] = TypedTableChange{
					Sequence: uint64(initialGroups + index + 1),
					After: []TypedTableValue{
						TypedString(fmt.Sprintf("team-%03d-new-%02d", batchGroups-index, index)),
						TypedInt64(int64(index + 1000)),
					},
				}
			}
			if err := aggregate.Apply(pending); err != nil {
				t.Fatal(err)
			}
			got := aggregate.Rows()
			if aggregate.compactionCount != compactions {
				t.Fatalf("small-batch merge compaction count = %d, want unchanged %d", aggregate.compactionCount, compactions)
			}
			if cap(aggregate.compactGroupOrder) != len(aggregate.compactGroupOrder) {
				t.Fatalf("small-batch cached reference capacity = %d, want exact length %d", cap(aggregate.compactGroupOrder), len(aggregate.compactGroupOrder))
			}

			expectedTable, err := NewTypedTable(TypedTableSchema{
				Name: "events_small_batch_expected",
				Columns: []TypedTableColumn{
					{Name: "team", Kind: TypedTableString},
					{Name: "points", Kind: TypedTableInt64},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			expected, err := NewTypedTableAggregate(expectedTable, TypedTableAggregateDefinition{
				GroupBy:  []string{"team"},
				SumField: "points",
			})
			if err != nil {
				t.Fatal(err)
			}
			all := append(append([]TypedTableChange(nil), initial...), pending...)
			if err := expected.Apply(all); err != nil {
				t.Fatal(err)
			}
			if want := expected.Rows(); !reflect.DeepEqual(got, want) {
				t.Fatalf("small-batch rows = %#v, want %#v", got, want)
			}
		})
	}
}

var mz028PairedOrderBenchmarkRows []typedTableAggregateGroup

func mz028PreparePairedOrderAggregate(tb testing.TB, batchGroups int, suffix string) (*TypedTableAggregate, []typedTableAggregateGroupReference, []typedTableAggregateGroupReference, []typedTableAggregateGroupReference) {
	const initialGroups = 4096
	table, err := NewTypedTable(TypedTableSchema{
		Name: "events_paired_order_" + suffix,
		Columns: []TypedTableColumn{
			{Name: "team", Kind: TypedTableString},
			{Name: "points", Kind: TypedTableInt64},
		},
	})
	if err != nil {
		tb.Fatal(err)
	}
	aggregate, err := NewTypedTableAggregate(table, TypedTableAggregateDefinition{
		GroupBy:  []string{"team"},
		SumField: "points",
	})
	if err != nil {
		tb.Fatal(err)
	}
	initial := make([]TypedTableChange, initialGroups)
	for index := range initial {
		initial[index] = TypedTableChange{
			Sequence: uint64(index + 1),
			After:    []TypedTableValue{TypedString(fmt.Sprintf("team-%05d", index)), TypedInt64(int64(index))},
		}
	}
	if err := aggregate.Apply(initial); err != nil {
		tb.Fatal(err)
	}
	aggregate.Rows()
	ordered := append([]typedTableAggregateGroupReference(nil), aggregate.compactGroupOrder...)
	working := make([]typedTableAggregateGroupReference, len(ordered), len(ordered)+batchGroups)
	copy(working, ordered)
	pending := make([]TypedTableChange, batchGroups)
	for index := range pending {
		pending[index] = TypedTableChange{
			Sequence: uint64(initialGroups + index + 1),
			After: []TypedTableValue{
				TypedString(fmt.Sprintf("team-%05d-new-%02d", batchGroups-index, index)),
				TypedInt64(int64(index + 1000)),
			},
		}
	}
	if err := aggregate.Apply(pending); err != nil {
		tb.Fatal(err)
	}
	pendingOrder := append([]typedTableAggregateGroupReference(nil), aggregate.pendingGroupOrder...)
	return aggregate, ordered, working, pendingOrder
}

func mz028RunPairedOrderAggregate(aggregate *TypedTableAggregate, ordered, working, pending []typedTableAggregateGroupReference) time.Duration {
	copy(working, ordered)
	aggregate.compactGroupOrder = working[:len(ordered)]
	aggregate.pendingGroupOrder = pending
	aggregate.groupKeysReady = false
	started := time.Now()
	mz028PairedOrderBenchmarkRows = aggregate.compactOrderedGroups()
	return time.Since(started)
}

func BenchmarkMZ028SmallBatchOrderPairedAA(b *testing.B) {
	for _, batchGroups := range []int{2, 4, 8, 128} {
		batchGroups := batchGroups
		b.Run(fmt.Sprintf("batch_%d", batchGroups), func(b *testing.B) {
			aggregateA, orderedA, workingA, pendingA := mz028PreparePairedOrderAggregate(b, batchGroups, "a")
			aggregateB, orderedB, workingB, pendingB := mz028PreparePairedOrderAggregate(b, batchGroups, "b")
			mz028RunPairedOrderAggregate(aggregateA, orderedA, workingA, pendingA)
			rowsA := append([]typedTableAggregateGroup(nil), mz028PairedOrderBenchmarkRows...)
			mz028RunPairedOrderAggregate(aggregateB, orderedB, workingB, pendingB)
			rowsB := append([]typedTableAggregateGroup(nil), mz028PairedOrderBenchmarkRows...)
			if !reflect.DeepEqual(rowsA, rowsB) {
				b.Fatal("paired aggregate fixtures produced different ordered rows")
			}
			b.ReportAllocs()
			b.ResetTimer()
			var elapsedA, elapsedB time.Duration
			for iteration := 0; iteration < b.N; iteration++ {
				if iteration%2 == 0 {
					elapsedA += mz028RunPairedOrderAggregate(aggregateA, orderedA, workingA, pendingA)
					elapsedB += mz028RunPairedOrderAggregate(aggregateB, orderedB, workingB, pendingB)
				} else {
					elapsedB += mz028RunPairedOrderAggregate(aggregateB, orderedB, workingB, pendingB)
					elapsedA += mz028RunPairedOrderAggregate(aggregateA, orderedA, workingA, pendingA)
				}
			}
			b.ReportMetric(float64(elapsedA.Nanoseconds())/float64(b.N), "aa-a-ns/op")
			b.ReportMetric(float64(elapsedB.Nanoseconds())/float64(b.N), "aa-b-ns/op")
			b.ReportMetric(float64(elapsedA)/float64(elapsedB), "aa-ratio")
		})
	}
}

var mz028SmallBatchBenchmarkRows []Row

func BenchmarkMZ028BatchedNewGroupsSmallBatch(b *testing.B) {
	for _, batchGroups := range []int{2, 4, 8} {
		batchGroups := batchGroups
		b.Run(fmt.Sprintf("batch_%d", batchGroups), func(b *testing.B) {
			const initialGroups = 4096
			b.ReportAllocs()
			b.ResetTimer()
			for iteration := 0; iteration < b.N; iteration++ {
				b.StopTimer()
				table, err := NewTypedTable(TypedTableSchema{
					Name: fmt.Sprintf("events_small_batch_benchmark_%d", iteration),
					Columns: []TypedTableColumn{
						{Name: "team", Kind: TypedTableString},
						{Name: "points", Kind: TypedTableInt64},
					},
				})
				if err != nil {
					b.Fatal(err)
				}
				aggregate, err := NewTypedTableAggregate(table, TypedTableAggregateDefinition{
					GroupBy:  []string{"team"},
					SumField: "points",
				})
				if err != nil {
					b.Fatal(err)
				}
				initial := make([]TypedTableChange, initialGroups)
				for index := range initial {
					initial[index] = TypedTableChange{
						Sequence: uint64(index + 1),
						After:    []TypedTableValue{TypedString(fmt.Sprintf("team-%05d", index)), TypedInt64(int64(index))},
					}
				}
				if err := aggregate.Apply(initial); err != nil {
					b.Fatal(err)
				}
				aggregate.Rows()
				pending := make([]TypedTableChange, batchGroups)
				for index := range pending {
					pending[index] = TypedTableChange{
						Sequence: uint64(initialGroups + index + 1),
						After: []TypedTableValue{
							TypedString(fmt.Sprintf("team-%05d-new-%02d", batchGroups-index, index)),
							TypedInt64(int64(index + 1000)),
						},
					}
				}
				b.StartTimer()
				if err := aggregate.Apply(pending); err != nil {
					b.Fatal(err)
				}
				mz028SmallBatchBenchmarkRows = aggregate.Rows()
			}
		})
	}
}
