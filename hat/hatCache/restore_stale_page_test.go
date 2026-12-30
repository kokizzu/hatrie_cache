package hatCache

import (
	"fmt"
	"reflect"
	"testing"
	"time"
)

func TestSortedStalePageParity(t *testing.T) {
	ht := newTestTrie(t)
	for _, key := range []string{"", "a", "aa", "b", "c", "z"} {
		ht.UpsertString(key, "value:"+key)
	}
	ht.mu.Lock()
	defer ht.mu.Unlock()
	for _, keep := range [][]string{nil, {"", "aa", "c"}, {"", "a", "aa", "b", "c", "z"}} {
		keys := make(map[string]bool)
		for _, key := range keep {
			keys[key] = true
		}
		for _, limit := range []int{-1, 0, 1, 2, 3, defaultDeleteKeysNotInBatchSize} {
			after, hasAfter := "", false
			for {
				want := ht.staleKeysNotInPageLocked(keys, time.Time{}, after, hasAfter, limit)
				got := ht.staleKeysNotInSortedPageLocked(keep, time.Time{}, after, hasAfter, limit)
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("keep=%q limit=%d after=%q (%t): got %#v, want %#v", keep, limit, after, hasAfter, got, want)
				}
				if !want.hasMore {
					break
				}
				after, hasAfter = want.nextAfterKey, true
			}
		}
	}
}

func BenchmarkSortedStalePage(b *testing.B) {
	for _, stale := range []int{0, 1, defaultDeleteKeysNotInBatchSize} {
		b.Run(fmt.Sprintf("stale%d", stale), func(b *testing.B) {
			ht := CreateHatTrie()
			b.Cleanup(ht.Destroy)
			var keep []string
			for i := 0; i < defaultDeleteKeysNotInBatchSize; i++ {
				key := fmt.Sprintf("key:%04d", i)
				ht.UpsertString(key, "v")
				if i >= stale {
					keep = append(keep, key)
				}
			}
			ht.mu.Lock()
			defer ht.mu.Unlock()
			b.ReportAllocs()
			for b.Loop() {
				page := ht.staleKeysNotInSortedPageLocked(keep, time.Time{}, "", false, defaultDeleteKeysNotInBatchSize)
				if len(page.entries) != stale || page.hasMore != (stale == defaultDeleteKeysNotInBatchSize) {
					b.Fatal("unexpected stale page")
				}
			}
		})
	}
}
