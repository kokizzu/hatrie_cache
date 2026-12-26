package hatCache_test

import (
	"path/filepath"
	"testing"

	"hatrie_cache/hat/hatCache"
)

// Each case uses a fresh journal so the first probe cannot evict the
// key under test in a later probe. A hit on A must not refresh its age.
func TestCommandJournalIdempotencyInsertionOrder(t *testing.T) {
	for _, tc := range []struct {
		keys string
		want uint64
	}{
		{"ABA", 2},
		{"ABCA", 4},
		{"ABCB", 3},
		{"ABACA", 4},
		{"ABACB", 3},
	} {
		t.Run(tc.keys, func(t *testing.T) {
			options := idempotentCommandJournalOptions()
			options.IdempotencyCapacity = 2
			journal, err := hatCache.OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), options)
			if err != nil {
				t.Fatal(err)
			}
			defer journal.Close()
			trie := hatCache.CreateHatTrie()
			defer trie.Destroy()
			for _, key := range tc.keys {
				response := journal.ExecuteCommand(trie, hatCache.CacheCommandRequest{
					Command: "INC", Key: "counter", Value: "1", IdempotencyKey: string(key),
				})
				if !response.OK {
					t.Fatal(response)
				}
			}
			if got := journal.Sequence(); got != tc.want {
				t.Fatalf("sequence=%d want=%d", got, tc.want)
			}
		})
	}
}
