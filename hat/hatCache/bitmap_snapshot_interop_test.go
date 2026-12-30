package hatCache

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestBitmapSnapshotInterop(t *testing.T) {
	save, load := os.Getenv("HATRIE_BITMAP_SAVE_DIR"), os.Getenv("HATRIE_BITMAP_LOAD_DIR")
	if save != "" && load != "" {
		t.Fatal("select one snapshot directory")
	}
	if save != "" {
		if err := os.Mkdir(save, 0700); err != nil {
			t.Fatal(err)
		}
	} else if load == "" {
		save = t.TempDir()
	}

	// Exercise the two sides of promotion, small arrays and the highest key.
	var roaring []uint32
	var sparse []uint64
	for key, count := range []int{1, 2, 3, 4096, 4097} {
		for i := range count {
			low := i
			if i == count-1 {
				low = 65535
			}
			roaring = append(roaring, uint32(key)<<16|uint32(low))
			sparse = append(sparse, uint64(key)<<40|uint64(low))
		}
	}
	roaring = append(roaring, ^uint32(0))
	sparse = append(sparse, ^uint64(0))
	source := newTestTrie(t)
	source.UpsertRoaringBitmap("empty32")
	source.UpsertSparseBitset("empty64")
	source.AddRoaringBitmap("mixed32", roaring[0], roaring[1:]...)
	source.AddSparseBitset("mixed64", sparse[0], sparse[1:]...)
	want32, ok32 := source.RoaringBitmapInfo("mixed32")
	want64, ok64 := source.SparseBitsetInfo("mixed64")
	if !ok32 || !ok64 || want32.ArrayContainers != 5 || want32.BitmapContainers != 1 ||
		want64.ArrayContainers != 5 || want64.BitmapContainers != 1 {
		t.Fatalf("unexpected input shapes %+v and %+v", want32, want64)
	}
	check := func(t *testing.T, ht *HatTrie) {
		t.Helper()
		if count, ok := ht.CountRoaringBitmap("empty32"); !ok || count != 0 {
			t.Fatal("empty Roaring key changed")
		}
		if count, ok := ht.CountSparseBitset("empty64"); !ok || count != 0 {
			t.Fatal("empty sparse key changed")
		}
		if info, ok := ht.RoaringBitmapInfo("mixed32"); !ok || info != want32 || !slices.Equal(ht.GetRoaringBitmap("mixed32"), roaring) {
			t.Fatalf("Roaring values or container metadata differ: %+v", info)
		}
		if info, ok := ht.SparseBitsetInfo("mixed64"); !ok || info != want64 || !slices.Equal(ht.GetSparseBitset("mixed64"), sparse) {
			t.Fatalf("sparse values or container metadata differ: %+v", info)
		}
	}
	check(t, source)
	for _, format := range []SnapshotFormat{
		SnapshotFormatBinary, SnapshotFormatGzipBinary, SnapshotFormatGzipBestBinary,
		SnapshotFormatJSON, SnapshotFormatGzipJSON, SnapshotFormatGzipBestJSON,
	} {
		t.Run(string(format), func(t *testing.T) {
			path := filepath.Join(load, string(format))
			if save != "" {
				path = filepath.Join(save, string(format))
				if err := source.SaveSnapshotWithFormat(path, format); err != nil {
					t.Fatal(err)
				}
			}
			restored := newTestTrie(t)
			if err := restored.LoadSnapshot(path); err != nil {
				t.Fatal(err)
			}
			check(t, restored)
		})
	}
}
