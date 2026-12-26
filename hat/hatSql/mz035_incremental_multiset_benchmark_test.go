package hatSql

import "testing"

var mz035IncrementalMultisetSink []DifferentialRow

func BenchmarkMZ035IncrementalMultisetApply(b *testing.B) {
	multiset := NewIncrementalMultiset()
	if _, err := multiset.Apply(mz035BenchmarkMultisetSeed()); err != nil {
		b.Fatal(err)
	}
	update := []DifferentialRow{{Key: "key-0001", Time: 100, Diff: 1}}
	b.ReportAllocs()
	for range b.N {
		changes, err := multiset.Apply(update)
		if err != nil {
			b.Fatal(err)
		}
		mz035IncrementalMultisetSink = changes
	}
}

func BenchmarkMZ035SmallBatchConsolidation(b *testing.B) {
	for _, shape := range []struct {
		name          string
		keyCount      int
		updatesPerKey int
	}{
		{name: "TwoKeys", keyCount: 2, updatesPerKey: 2},
		{name: "FourKeys", keyCount: 4, updatesPerKey: 2},
		{name: "EightKeys", keyCount: 8, updatesPerKey: 1},
	} {
		updates := make([]DifferentialRow, 0, shape.keyCount*shape.updatesPerKey)
		for keyIndex := 0; keyIndex < shape.keyCount; keyIndex++ {
			key := string(rune('a' + keyIndex))
			for updateIndex := 0; updateIndex < shape.updatesPerKey; updateIndex++ {
				updates = append(updates, DifferentialRow{
					Key:  key,
					Time: uint64(keyIndex*shape.updatesPerKey + updateIndex + 1),
					Diff: 1,
					Row:  Row{"id": int64(keyIndex), "value": key},
				})
			}
		}

		b.Run(shape.name, func(b *testing.B) {
			b.SetBytes(int64(len(updates)))
			b.Run("GenericMap", func(b *testing.B) {
				multiset := NewIncrementalMultiset()
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					changes, err := multiset.applyGenericBatch(updates)
					if err != nil {
						b.Fatal(err)
					}
					mz035IncrementalMultisetSink = changes
				}
			})
			b.Run("ApplyDispatch", func(b *testing.B) {
				multiset := NewIncrementalMultiset()
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					changes, err := multiset.Apply(updates)
					if err != nil {
						b.Fatal(err)
					}
					mz035IncrementalMultisetSink = changes
				}
			})
		})
	}
}
