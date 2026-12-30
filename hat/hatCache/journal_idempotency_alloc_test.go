//go:build !race

package hatCache

import (
	"path/filepath"
	"testing"
)

func TestCommandJournalFingerprintAppendAllocations(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{Format: format, GroupCommitMaxBatch: 1})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()
		j.mu.Lock()
		defer j.mu.Unlock()
		// Keep sequence widths fixed across both arms and all inputs.
		j.nextSequence = 1000
		for _, fp := range [][]byte{nil, {}, make([]byte, commandIdempotencyFingerprintSize)} {
			req := CacheCommandRequest{Command: "INC", Key: "counter", Value: "1"}
			if len(fp) != 0 {
				req.IdempotencyKey = "retry"
			}
			before := testing.AllocsPerRun(100, func() {
				seq, err := j.nextAppendSequenceLocked()
				if err != nil {
					t.Fatal(err)
				}
				entry := commandJournalEntry{Version: commandJournalVersion, Sequence: seq, Request: req,
					IdempotencyFingerprint: append([]byte(nil), fp...)}
				data, err := marshalCommandJournalEntry(entry, format)
				if err != nil {
					t.Fatal(err)
				}
				if n, err := j.encryptor.WriteRecord(j.file, data); err != nil || n != len(data) {
					t.Fatalf("control write: %d bytes, %v", n, err)
				}
				j.markAppendedLocked(seq)
			})
			after := testing.AllocsPerRun(100, func() {
				if _, err := j.writeWithoutSyncLockedWithIdempotency(req, fp); err != nil {
					t.Fatal(err)
				}
			})
			t.Logf("%s nil=%t size=%d allocations %.0f to %.0f", format, fp == nil, len(fp), before, after)
			if after > before || (len(fp) != 0 && after >= before) {
				t.Errorf("%s unexpected allocation count", format)
			}
		}
	}
}
