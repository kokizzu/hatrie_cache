package hatCache

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"hatrie_cache/hat/hatJournal"
)

func TestJRN004PhysicalBoundaries(t *testing.T) {
	for _, mode := range []string{"plain", "encrypted"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "records")
			opts := CommandJournalOptions{Format: CommandJournalFormatBinary, GroupCommitMaxBatch: 1}
			if mode == "encrypted" {
				opts.Encryption = hatJournal.EncryptionOptions{KeyID: "fixture", Key: make([]byte, 32)}
			}
			trie := newTestTrie(t)
			ends := []int64{0}
			func() {
				j, err := OpenCommandJournalWithOptions(path, opts)
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := j.Close(); err != nil {
						t.Fatal(err)
					}
				}()
				for _, size := range []int{3, 8193, 19} {
					req := CacheCommandRequest{Command: "SETSTR", Key: "row", Value: strings.Repeat("x", size)}
					if !j.ExecuteCommand(trie, req).OK {
						t.Fatal("journal write failed")
					}
					info, err := os.Stat(path)
					if err != nil {
						t.Fatal(err)
					}
					if info.Size() <= ends[len(ends)-1] {
						t.Fatal("journal did not grow")
					}
					ends = append(ends, info.Size())
				}
			}()
			stop := errors.New("stop")
			for accepted, want := range ends {
				seen := 0
				got, err := scanCommandJournalEntriesWithEncryption(path, opts.Encryption, func(entry commandJournalEntry) error {
					if entry.Sequence != uint64(seen+1) {
						t.Fatalf("unexpected sequence %d", entry.Sequence)
					}
					if seen == accepted {
						return stop
					}
					seen++
					return nil
				})
				var wantErr error
				if accepted < len(ends)-1 {
					wantErr = stop
				}
				if got != want || err != wantErr || seen != accepted {
					t.Fatalf("accepted %d, got (%d, %v, %d), want (%d, %v, %d)", accepted, got, err, seen, want, wantErr, accepted)
				}
			}
		})
	}
}
