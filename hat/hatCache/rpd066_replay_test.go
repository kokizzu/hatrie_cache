package hatCache

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestRPD066FilteredReplay(t *testing.T) {
	journal, trie := openJournalSubscriptionTestFixture(t)
	keys := []string{"users/a", "orders/a", "users/b", "orders/b", "other"}
	for _, key := range keys {
		appendJournalSubscriptionTestCommand(t, journal, trie, key)
	}
	for _, tc := range []struct {
		name, space, prefix string
		after               uint64
		limit               int
		more                bool
		want                []uint64
	}{
		{"missingPrefix", "", "unused/", 0, DefaultCommandJournalTailLimit, false, nil},
		{"missingSpace", "unused", "", 0, MaxCommandJournalTailLimit, false, nil},
		{"atTail", "", "users/", 5, DefaultCommandJournalTailLimit, false, nil},
		{"one", "users/b", "", 0, DefaultCommandJournalTailLimit, false, []uint64{3}},
		{"limit", "", "orders/", 0, 1, true, []uint64{2}},
		{"exact", "", "orders/", 0, 2, false, []uint64{2, 4}},
		{"after", "", "orders/", 2, 1, false, []uint64{4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tail, err := journal.commandJournalSubscriptionKeyTail(tc.after, tc.limit, tc.space, tc.prefix)
			if err != nil || tail.Entries == nil || tail.LastSequence != 5 || tail.CompactedThrough != 0 ||
				tail.Limit != tc.limit || tail.HasMore != tc.more || len(tail.Entries) != len(tc.want) {
				t.Fatalf("tail=%+v err=%v", tail, err)
			}
			for i, seq := range tc.want {
				record := tail.Entries[i]
				key := keys[seq-1]
				if record.Sequence != seq || record.Request.Key != key || record.Request.Value != "value-"+key {
					t.Fatalf("record=%+v", record)
				}
			}
			t.Logf("reserved=%d slots=%d", uintptr(cap(tail.Entries))*reflect.TypeOf(CommandJournalRecord{}).Size(), cap(tail.Entries))
			if arm := os.Getenv("RPD066_FIXTURE_ARM"); arm != "" {
				want := tc.limit
				if arm == "lazy" && len(tc.want) == 0 {
					want = 0
				}
				if cap(tail.Entries) != want {
					t.Fatalf("%s slots=%d want=%d", arm, cap(tail.Entries), want)
				}
			}
		})
	}
	if err := journal.SaveSnapshot(trie, filepath.Join(t.TempDir(), "snapshot.json")); err != nil {
		t.Fatal(err)
	}
	if _, err := journal.SubscribeSpace(context.Background(), "unused", CommandJournalSubscribeOptions{}); !errors.Is(err, ErrCommandJournalCompacted) {
		t.Fatalf("missing compacted gap: %v", err)
	}
}

func TestRPD066LiveAfterMiss(t *testing.T) {
	journal, trie := openJournalSubscriptionTestFixture(t)
	appendJournalSubscriptionTestCommand(t, journal, trie, "users/1")
	sub, err := journal.Subscribe(context.Background(), CommandJournalSubscribeOptions{KeyPrefix: "orders/"})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	appendJournalSubscriptionTestCommand(t, journal, trie, "orders/1")
	got := receiveJournalSubscriptionRecord(t, sub)
	if got.Sequence != 2 || got.Request.Key != "orders/1" {
		t.Fatalf("unexpected live record %+v", got)
	}
}
