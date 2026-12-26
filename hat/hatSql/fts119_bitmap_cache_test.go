package hatSql

import (
	"context"
	"reflect"
	"testing"

	"hatrie_cache/hat/hatDataStructure"
)

func TestFTS119BitmapAggregateCache(t *testing.T) {
	for name, size := range map[string]int{"sparse": 3, "dense": 4097} {
		t.Run(name, func(t *testing.T) {
			resolver := &sqlResultCacheVersionedResolver{version: "v1"}
			for i := 0; i < size; i++ {
				resolver.rows = append(resolver.rows, Row{"v": int64(2 * i)})
			}
			options := SQLQueryOptions{ResultCache: NewSQLResultCache(2)}
			get := func() SQLBitmap {
				t.Helper()
				result, err := ExecuteSQLQueryParameters(context.Background(),
					"FROM CACHE('events') SELECT BITMAP_AGG(v) AS members", resolver, nil, options)
				if err != nil {
					t.Fatal(err)
				}
				return result.Rows[0]["members"].(SQLBitmap)
			}
			first := get()
			want := first.Values()
			if len(want) != size || first.Add(1) != 1 {
				t.Fatal("unexpected aggregate")
			}
			hit := get()
			if hit.Contains(1) || !reflect.DeepEqual(hit.Values(), want) {
				t.Error("mutation of initial response reached the cache")
			}
			hit.Add(3)
			next := get()
			if next.Count() != uint64(size) || next.Contains(3) || !reflect.DeepEqual(next.Values(), want) {
				t.Error("mutation of a hit reached the next reader")
			}
			if resolver.sourceCalls != 1 {
				t.Fatalf("source reads = %d, want one", resolver.sourceCalls)
			}
		})
	}
}

func TestFTS119TypedBitmapCache(t *testing.T) {
	var raw hatDataStructure.RoaringBitmap
	for i := uint32(0); i < 4097; i++ {
		raw.Add(i)
	}
	// The dense container stays dense below the promotion threshold.
	raw.Remove(0, 1, 2)
	raw.Add(1 << 20)
	want := raw.Snapshot()
	wrapped := SQLBitmap{bitmap: raw}
	row := Row{"items": []any{raw, &raw, wrapped, &wrapped, (*SQLBitmap)(nil), (*hatDataStructure.RoaringBitmap)(nil)}}
	items := cloneResultCacheRow(row)["items"].([]any)
	copies := []hatDataStructure.RoaringBitmap{
		items[0].(hatDataStructure.RoaringBitmap), *items[1].(*hatDataStructure.RoaringBitmap),
		items[2].(SQLBitmap).bitmap, items[3].(*SQLBitmap).bitmap,
	}
	for i, bitmap := range copies {
		if !reflect.DeepEqual(bitmap.Snapshot(), want) {
			t.Fatalf("copy %d changed representation", i)
		}
		bitmap.Add(0, 1<<20+1)
	}
	if !reflect.DeepEqual(raw.Snapshot(), want) || items[1] == &raw || items[3] == &wrapped ||
		items[4].(*SQLBitmap) != nil || items[5].(*hatDataStructure.RoaringBitmap) != nil {
		t.Fatal("bitmap ownership or typed nil changed")
	}
}
