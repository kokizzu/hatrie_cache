package hatCache

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Match the three replay targets, including key lengths on both sides
// of the metadata overlay's scratch limit in each generation.
func rpd150Fallback(tb testing.TB, count, size int) (save, verify func()) {
	return rpd150FallbackWithChanges(tb, count, size, -1)
}

// Negative overwrite keeps the original alternating delete/insert workload.
func rpd150FallbackWithChanges(tb testing.TB, count, size, overwrite int) (save, verify func()) {
	dir := tb.TempDir()
	store, err := OpenPebbleStore(filepath.Join(dir, "cache"))
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := store.Close(); err != nil {
			tb.Error(err)
		}
	})
	trie := CreateHatTrie()
	tb.Cleanup(trie.Destroy)
	keys := make([]string, count)
	values := make([]string, count)
	for i := range keys {
		keys[i] = fmt.Sprintf("key%08d", i)
		if i >= 2 && i <= 4 {
			keys[i] += strings.Repeat("x", 253+i-len(keys[i]))
		}
		values[i] = fmt.Sprintf("%08d", i) + strings.Repeat("v", size-8)
		trie.UpsertString(keys[i], values[i])
	}
	original, alternate := keys[1], keys[1]+":new"
	attempts, generation := 0, 0
	trie.snapshotCapturePageHook = func(page int) {
		if page != 1 {
			return
		}
		attempts++
		if overwrite >= 0 {
			// Force fallback without shrinking any value. On the final
			// capture overwrite a spread of keys, leaving the others intact.
			for i, key := range keys {
				if attempts <= pebbleGenerationOptimisticAttempts {
					if i != 0 {
						continue
					}
				} else if (i*3)%count >= overwrite {
					continue
				}
				values[i] = fmt.Sprintf("%08d", (generation*10+attempts)*count+i) + values[i][8:]
				trie.UpsertString(key, values[i])
			}
			return
		}
		// Invalidate each optimistic capture. During the final spool
		// capture also replace one key, alternating on successive saves.
		values[0] = fmt.Sprintf("%d/%d", generation, attempts)
		trie.UpsertString(keys[0], values[0])
		if attempts == pebbleGenerationOptimisticAttempts+1 {
			trie.Delete(keys[1])
			keys[1] = alternate
			if generation%2 == 0 {
				keys[1] = original
			}
			trie.UpsertString(keys[1], values[1])
		}
	}
	save = func() {
		attempts = 0
		generation++
		if err := store.Save(trie); err != nil {
			tb.Fatal(err)
		}
		if attempts != pebbleGenerationOptimisticAttempts+1 {
			tb.Fatalf("generation %d: expected fallback, got %d captures", generation, attempts)
		}
	}
	verify = func() {
		restored := CreateHatTrie()
		defer restored.Destroy()
		n, err := store.Load(restored)
		if err != nil || n != count {
			tb.Fatalf("generation %d: loaded %d of %d: %v", generation, n, count, err)
		}
		for i, key := range keys {
			if restored.GetString(key) != values[i] {
				tb.Fatalf("generation %d: changed record %d", generation, i)
			}
		}
		if restored.Exists(original) && restored.Exists(alternate) {
			tb.Fatalf("generation %d: stale replacement", generation)
		}
		files, err := os.ReadDir(dir)
		if err != nil {
			tb.Fatal(err)
		}
		for _, file := range files {
			if strings.HasPrefix(file.Name(), "cache.capture-") || strings.HasPrefix(file.Name(), "cache.generation-") {
				tb.Fatalf("save left %s", file.Name())
			}
		}
	}
	return save, verify
}

var rpd150MergeCases = []struct {
	name      string
	overwrite int
}{{"retained", 0}, {"mixed", 4}, {"full", 8}}

func TestRPD150MergeFallback(t *testing.T) {
	for _, tc := range rpd150MergeCases {
		t.Run(tc.name, func(t *testing.T) {
			save, verify := rpd150FallbackWithChanges(t, 8, 131073, tc.overwrite)
			for range 2 {
				save()
				verify()
			}
		})
	}
}

func BenchmarkRPD150MergeFallback(b *testing.B) {
	for _, tc := range rpd150MergeCases {
		b.Run(tc.name, func(b *testing.B) {
			save, verify := rpd150FallbackWithChanges(b, 8, 131073, tc.overwrite)
			b.ReportAllocs()
			for b.Loop() {
				save()
			}
			verify()
		})
	}
}

func TestRPD150FallbackSave(t *testing.T) {
	for _, tc := range rpd149Cases[:3] {
		t.Run(tc.name, func(t *testing.T) {
			save, verify := rpd150Fallback(t, tc.count, tc.size)
			for i := 0; i < 2; i++ {
				save()
				verify()
			}
		})
	}
}

func BenchmarkRPD150FallbackSave(b *testing.B) {
	for _, tc := range rpd149Cases[:3] {
		b.Run(tc.name, func(b *testing.B) {
			save, verify := rpd150Fallback(b, tc.count, tc.size)
			b.ReportAllocs()
			for b.Loop() {
				save()
			}
			verify()
		})
	}
}
