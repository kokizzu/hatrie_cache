package hatCache

import (
	"errors"
	"path/filepath"
	"testing"
)

// Characterize the current discrepancy for scan optimizations. The writer
// caches the newest rotation checkpoint, while a scan sees only the oldest
// retained checkpoint. Changing which records can be replayed is a separate fix.
func TestCommandJournalReplayRotationBoundary(t *testing.T) {
	for _, tc := range []struct {
		name     string
		retained int
		boundary uint64
	}{
		{"all retained", 8, 0},
		{"oldest pruned", 1, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "commands.journal")
			open := func() *CommandJournal {
				t.Helper()
				j, err := OpenCommandJournalWithOptions(path, CommandJournalOptions{
					Format: DefaultCommandJournalFormat, GroupCommitMaxBatch: 1,
					SegmentMaxBytes: 1, RetainedSegments: tc.retained,
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := j.Close(); err != nil {
						t.Error(err)
					}
				})
				return j
			}
			writer := open()
			src := newTestTrie(t)
			keys := []string{"one", "two", "three", "four"}
			for _, value := range keys {
				if r := writer.ExecuteCommand(src, CacheCommandRequest{Command: "SETSTR", Key: value, Value: value}); !r.OK {
					t.Fatalf("write %s: %#v", value, r)
				}
			}
			check := func(j *CommandJournal, live bool) {
				t.Helper()
				tail, err := j.Tail(tc.boundary, 1)
				if err != nil || tail.CompactedThrough != tc.boundary || tail.LastSequence != 4 || len(tail.Entries) != 1 || tail.Entries[0].Sequence != tc.boundary+1 {
					t.Fatalf("live=%v tail = %#v, %v", live, tail, err)
				}
				for _, progress := range []bool{false, true} {
					replay, boundary := j.ReplayThrough, tc.boundary
					if progress {
						replay = j.ReplayWithProgress
					} else if live {
						boundary = 3
					}
					if boundary > 0 {
						dst := newTestTrie(t)
						seq, err := replay(dst, boundary-1, 4)
						if seq != 0 || !errors.Is(err, ErrCommandJournalCompacted) {
							t.Fatalf("live=%v progress=%v below boundary: %d, %v", live, progress, seq, err)
						}
						for _, key := range keys {
							if dst.GetString(key) != "" {
								t.Fatalf("rejected replay applied %q", key)
							}
						}
					}
					dst := newTestTrie(t)
					seq, err := replay(dst, boundary, 4)
					if seq != 4 || err != nil {
						t.Fatalf("live=%v progress=%v at boundary: %d, %v", live, progress, seq, err)
					}
					for i, key := range keys {
						want := ""
						if uint64(i+1) > boundary {
							want = key
						}
						if got := dst.GetString(key); got != want {
							t.Fatalf("live=%v progress=%v key %q = %q, want %q", live, progress, key, got, want)
						}
					}
				}
			}
			check(writer, true)
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			check(open(), false)
		})
	}
}

func TestCommandJournalCachesReplayCompactionBoundary(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}
	defer journal.Close()

	trie := newTestTrie(t)
	for index := 1; index <= 3; index++ {
		response := journal.ExecuteCommand(trie, CacheCommandRequest{
			Command: "SETSTR",
			Key:     filepath.Join("key", string(rune('0'+index))),
			Value:   "value",
		})
		if !response.OK {
			t.Fatalf("ExecuteCommand(%d) = %#v, want ok", index, response)
		}
	}

	journal.mu.Lock()
	err = journal.compactLocked(2)
	journal.mu.Unlock()
	if err != nil {
		t.Fatalf("compactLocked() error = %v", err)
	}
	if journal.compactedThrough != 2 {
		t.Fatalf("compactedThrough = %d, want 2", journal.compactedThrough)
	}

	if err := journal.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	reopened, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal(reopen) error = %v", err)
	}
	defer reopened.Close()
	if reopened.compactedThrough != 2 {
		t.Fatalf("reopened compactedThrough = %d, want 2", reopened.compactedThrough)
	}
}
