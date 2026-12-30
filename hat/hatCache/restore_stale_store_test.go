package hatCache

import (
	"fmt"
	"path/filepath"
	"slices"
	"testing"
)

func restoreStaleStoreFixture(tb testing.TB, backend StorageBackend) (PersistentStore, []string) {
	tb.Helper()
	store, err := OpenPersistentStoreWithFormat(filepath.Join(tb.TempDir(), "store"), backend, DefaultStorageFormat)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := store.Close(); err != nil {
			tb.Error(err)
		}
	})
	source := CreateHatTrie()
	defer source.Destroy()
	keys := make([]string, 1024)
	for i := range keys {
		keys[i] = fmt.Sprintf("keep:%04d", i)
		source.UpsertString(keys[i], "saved:"+keys[i])
	}
	if err := store.Save(source); err != nil {
		tb.Fatal(err)
	}
	return store, keys
}

func restoreStaleStoreOnce(tb testing.TB, store PersistentStore, keys []string, partitions, stale int, timer *testing.B) {
	tb.Helper()
	target := CreateHatTrie()
	defer target.Destroy()
	if partitions != 0 {
		if err := target.ConfigureLocalPartitions(partitions); err != nil {
			tb.Fatal(err)
		}
	}
	for i := 0; i < len(keys); i += 2 {
		target.UpsertString(keys[i], "old")
	}
	for i := 0; i < stale; i++ {
		target.UpsertString(fmt.Sprintf("stale:%04d", i), "remove")
	}
	if timer != nil {
		timer.StartTimer()
	}
	count, err := store.Load(target)
	if timer != nil {
		timer.StopTimer()
	}
	if err != nil || count != len(keys) {
		tb.Fatalf("Load returned %d, %v, want %d, nil", count, err, len(keys))
	}
	if !slices.Equal(target.Keys(true), keys) {
		tb.Fatal("restored keys differ from saved keys")
	}
	for _, key := range keys {
		if got := target.GetString(key); got != "saved:"+key {
			tb.Fatalf("wrong restored value for %q: %q", key, got)
		}
	}
}

func restoreStaleStoreCases(run func(string, StorageBackend, int, int)) {
	for _, backend := range []StorageBackend{StorageBackendLevelDB, StorageBackendPebble} {
		for _, partitions := range []int{0, 8} {
			for _, stale := range []int{0, 1, 1024, 1025} {
				run(fmt.Sprintf("%s/p%d/stale%d", backend, partitions, stale), backend, partitions, stale)
			}
		}
	}
}

func TestRestoreStaleStore(t *testing.T) {
	restoreStaleStoreCases(func(name string, backend StorageBackend, partitions, stale int) {
		t.Run(name, func(t *testing.T) {
			store, keys := restoreStaleStoreFixture(t, backend)
			restoreStaleStoreOnce(t, store, keys, partitions, stale, nil)
		})
	})
}

func BenchmarkRestoreStaleStore(b *testing.B) {
	restoreStaleStoreCases(func(name string, backend StorageBackend, partitions, stale int) {
		b.Run(name, func(b *testing.B) {
			b.StopTimer()
			store, keys := restoreStaleStoreFixture(b, backend)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				restoreStaleStoreOnce(b, store, keys, partitions, stale, b)
			}
		})
	})
}
