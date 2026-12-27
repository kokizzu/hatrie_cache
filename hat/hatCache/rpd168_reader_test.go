package hatCache

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
)

func TestRPD168JournalReader(t *testing.T) {
	t.Run("countAfterLargeRecord", func(t *testing.T) {
		journal, trie := openJournalSubscriptionTestFixture(t)
		value := strings.Repeat("x", 70*1024)
		if result := journal.ExecuteCommand(trie, CacheCommandRequest{
			Command: "SETSTR", Key: "large", Value: value,
		}); !result.OK {
			t.Fatal(result.Message)
		}
		appendJournalSubscriptionTestCommand(t, journal, trie, "second")
		page, err := journal.Tail(0, 2)
		if err != nil || page.HasMore || len(page.Entries) != 2 || page.Entries[1].Sequence != 2 {
			t.Fatalf("expected both entries, got %d, hasMore=%t, err=%v", len(page.Entries), page.HasMore, err)
		}
	})

	t.Run("filteredArchives", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "commands.journal")
		journal, err := OpenCommandJournalWithOptions(path, CommandJournalOptions{
			Format: DefaultCommandJournalFormat, GroupCommitMaxBatch: 1,
			SegmentMaxBytes: 1, RetainedSegments: 8,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer journal.Close()
		trie := newTestTrie(t)
		for _, key := range []string{"other1", "hit2", "other3", "hit4"} {
			appendJournalSubscriptionTestCommand(t, journal, trie, key)
		}
		segments, err := listCommandJournalSegments(path)
		if err != nil || len(segments) != 3 {
			t.Fatalf("expected three archives, got %v, %v", segments, err)
		}
		sub, err := journal.Subscribe(context.Background(), CommandJournalSubscribeOptions{
			KeyPrefix: "hit", ReplayLimit: 2, Buffer: 4,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer sub.Close()
		for _, seq := range []uint64{2, 4} {
			if got := receiveJournalSubscriptionRecord(t, sub); got.Sequence != seq {
				t.Fatalf("filtered replay returned %d, want %d", got.Sequence, seq)
			}
		}
		appendJournalSubscriptionTestCommand(t, journal, trie, "hit5")
		if got := receiveJournalSubscriptionRecord(t, sub); got.Sequence != 5 {
			t.Fatalf("live handoff returned %d, want 5", got.Sequence)
		}
	})

	for _, tc := range []struct {
		name string
		seq  uint64
		want string
	}{
		{"duplicate", 1, "does not continue after 1"},
		{"gap", 3, "does not continue after 1"},
		{"noProgress", 0, "without returning entries"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			journal, trie := openJournalSubscriptionTestFixture(t)
			tail := CommandJournalTail{LastSequence: 3, HasMore: true}
			if tc.seq != 0 {
				for _, seq := range []uint64{1, tc.seq} {
					tail.Entries = append(tail.Entries, CommandJournalRecord{
						Sequence: seq, Request: CacheCommandRequest{Command: "SETSTR", Key: "key", Value: "value"},
					})
				}
			}
			result, err := applyCommandJournalTail(trie, journal, "source", 0, tail)
			if err == nil || !strings.Contains(err.Error(), tc.want) || result.Applied != 0 || trie.GetString("key") != "" {
				t.Fatalf("tail applied or wrong error: %+v, %v", result, err)
			}
			local, err := journal.Tail(0, 0)
			if err != nil || local.LastSequence != 0 || len(local.Entries) != 0 {
				t.Fatalf("local journal changed: %+v, %v", local, err)
			}
		})
	}
}
