package hatCache

import (
	"context"
	"errors"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

var rpd066Cases = []string{"missingPrefix", "missingSpace", "atTail", "one", "limit", "exact", "after", "full", "mixed"}

type rpd066Replay struct {
	journal *CommandJournal
	trie    *HatTrie
	options CommandJournalSubscribeOptions
	space   string
	keys    []string
	want    []uint64
}

func rpd066Fixture(t testing.TB, name string) *rpd066Replay {
	t.Helper()
	journal, err := OpenCommandJournal(filepath.Join(t.TempDir(), "commands.journal"))
	if err != nil {
		t.Fatal(err)
	}
	f := &rpd066Replay{journal: journal, trie: CreateHatTrie(),
		keys:    []string{"users/a", "orders/a", "users/b", "orders/b", "other"},
		options: CommandJournalSubscribeOptions{Buffer: 4, PollInterval: time.Hour}}
	t.Cleanup(func() {
		if err := journal.Close(); err != nil {
			t.Error(err)
		}
		f.trie.Destroy()
	})
	switch name {
	case "missingPrefix":
		f.options.KeyPrefix = "unused/"
	case "missingSpace":
		f.space, f.options.ReplayLimit = "unused", MaxCommandJournalTailLimit
	case "atTail":
		f.options.KeyPrefix, f.options.AfterSequence = "users/", 5
	case "one":
		f.space, f.want = "users/b", []uint64{3}
	case "limit":
		f.options.KeyPrefix, f.options.ReplayLimit = "orders/", 1
	case "exact":
		f.options.KeyPrefix, f.options.ReplayLimit = "orders/", 2
		f.want = []uint64{2, 4}
	case "after":
		f.options.KeyPrefix, f.options.AfterSequence, f.options.ReplayLimit = "orders/", 2, 1
		f.want = []uint64{4}
	case "full", "mixed":
		f.options.Buffer = 128
		f.keys = make([]string, 100)
		if name == "mixed" {
			f.space = "space:orders"
		} else {
			f.options.KeyPrefix = "space:"
		}
		for i := range f.keys {
			f.keys[i] = "space:orders"
			if name == "mixed" && i%2 != 0 {
				f.keys[i] = "space:users"
			} else {
				f.want = append(f.want, uint64(i+1))
			}
		}
	default:
		t.Fatal(name)
	}
	for i, key := range f.keys {
		res := journal.ExecuteCommand(f.trie, CacheCommandRequest{Command: "SETSTR", Key: key, Value: strconv.Itoa(i)})
		if !res.OK {
			t.Fatal(res.Message)
		}
	}
	return f
}

func (f *rpd066Replay) subscribe(ctx context.Context) (*CommandJournalSubscription, error) {
	if f.space != "" {
		return f.journal.SubscribeSpace(ctx, f.space, f.options)
	}
	return f.journal.Subscribe(ctx, f.options)
}

func BenchmarkRPD066Public(b *testing.B) {
	for _, name := range rpd066Cases {
		b.Run(name, func(b *testing.B) {
			f := rpd066Fixture(b, name)
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				sub, err := f.subscribe(ctx)
				if name == "limit" {
					if sub != nil {
						sub.Close()
						b.Fatal("unexpected replay success")
					}
					if !errors.Is(err, ErrCommandJournalSubscriptionReplayLimit) {
						b.Fatalf("unexpected replay error %v", err)
					}
					continue
				}
				if err != nil {
					b.Fatal(err)
				}
				for _, seq := range f.want {
					got, ok := <-sub.Records()
					if !ok || got.Sequence != seq || got.Request.Key != f.keys[seq-1] {
						sub.Close()
						b.Fatalf("expected sequence %d, got %+v", seq, got)
					}
				}
				sub.Close()
				if sub.Err() != nil {
					b.Fatal(sub.Err())
				}
			}
		})
	}
}

func TestRPD066Public(t *testing.T) {
	for _, name := range rpd066Cases {
		t.Run(name, func(t *testing.T) {
			f := rpd066Fixture(t, name)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			sub, err := f.subscribe(ctx)
			if sub != nil {
				defer sub.Close()
			}
			if name == "limit" {
				if sub != nil || !errors.Is(err, ErrCommandJournalSubscriptionReplayLimit) {
					t.Fatalf("expected replay limit, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, seq := range f.want {
				got := receiveJournalSubscriptionRecord(t, sub)
				if got.Sequence != seq || got.Request.Key != f.keys[seq-1] || got.Request.Value != strconv.Itoa(int(seq)-1) {
					t.Fatalf("want sequence %d, got %+v", seq, got)
				}
			}
			// A live marker also exposes unexpected extra replay entries on empty results.
			key := f.space
			if key == "" {
				key = f.options.KeyPrefix + "live"
			}
			appendJournalSubscriptionTestCommand(t, f.journal, f.trie, key)
			if got := receiveJournalSubscriptionRecord(t, sub); got.Sequence != uint64(len(f.keys)+1) || got.Request.Key != key {
				t.Fatalf("unexpected live record %+v", got)
			}
			cancel()
			waitForJournalSubscriptionError(t, sub, context.Canceled)
		})
	}
}
