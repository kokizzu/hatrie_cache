//go:build !race

package hatCache

import (
	"path/filepath"
	"testing"
)

func TestCommandJournalGroupedFingerprintAllocations(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{Format: format, GroupCommitMaxBatch: 1, IdempotencyCapacity: 64})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()
		j.syncHook = func() error { return nil }
		trie := newTestTrie(t)
		j.nextSequence = 10000
		for _, n := range []int{1, 16} {
			var unkeyed [2]float64
			for keyed := 0; keyed <= n; keyed += max(1, n/2) {
				jobs := make([]*commandJournalJob, n)
				records := make([]CommandJournalRecord, n)
				for i := range jobs {
					req := CacheCommandRequest{Command: "SETSTR", Key: "key", Value: "value"}
					if i < keyed {
						req.IdempotencyKey = string(rune('a' + i))
					}
					check, err := newCommandIdempotencyCheck(req)
					if err != nil {
						t.Fatal(err)
					}
					jobs[i] = &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, result: make(chan CacheCommandResponse, 1)}
					records[i].Request = req
				}
				for arm, group := range []bool{true, false} {
					allocs := testing.AllocsPerRun(25, func() {
						clear(j.idempotency.entries)
						j.idempotency.order = j.idempotency.order[:0]
						j.idempotency.orderIndex = 0
						if group {
							j.mu.Lock()
							j.processIdempotentGroupCommitLocked(jobs)
							j.mu.Unlock()
							for _, job := range jobs {
								if resp := <-job.result; !resp.OK {
									t.Fatal(resp.Message)
								}
							}
						} else if applied, resp := j.executeJournalRecordsBatch(trie, records); !resp.OK || applied != n {
							t.Fatal(resp.Message)
						}
					})
					t.Logf("%s group=%t n=%d keyed=%d allocations %.0f", format, group, n, keyed, allocs)
					if keyed == 0 {
						unkeyed[arm] = allocs
					} else if n == 16 && keyed == n {
						// Record batches also construct checks (two allocations per
						// key). Allow noise below the cost of copying all 16 keys.
						limit := [...]float64{8, 40}[arm]
						if allocs-unkeyed[arm] > limit {
							t.Errorf("keyed batch added %.0f allocations, limit %.0f", allocs-unkeyed[arm], limit)
						}
					}
				}
			}
		}
	}
}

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
