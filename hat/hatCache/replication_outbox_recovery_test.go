package hatCache

import (
	"path/filepath"
	"reflect"
	"testing"
)

func outboxRecoveryJob(id uint64) replicationJob {
	job := replicationOutboxBenchmarkJob(id, 4096)
	stamp := &job.enqueuedAt
	job.result.StartedAt = stamp
	job.result.FinishedAt = stamp
	job.result.Queue = &ReplicationQueueStats{
		OldestQueuedAt: stamp, OldestQueuedTargets: []string{"a", "b", "c"},
		DroppedByTarget: map[string]uint64{"a": id},
	}
	job.result.Targets = []ReplicationTargetResult{{Node: "a", CircuitOpenUntil: stamp}, {Node: "b"}, {Node: "c"}}
	job.result.DeadLetters = []ReplicationDeadLetter{{FailedAt: stamp, Targets: job.result.Targets}}
	job.result.CircuitBreakers = []ReplicationCircuitBreakerTarget{{OpenedAt: stamp}}
	return job
}

func newOutboxRecoveryJournal(t *testing.T, format CommandJournalFormat) *CommandJournal {
	t.Helper()
	return newOutboxJournalWithOptions(t, CommandJournalOptions{
		Format: format, GroupCommitWindow: DefaultJournalGroupCommitWindow, GroupCommitMaxBatch: DefaultJournalGroupCommitMaxBatch,
	})
}

func newOutboxJournalWithOptions(t *testing.T, options CommandJournalOptions) *CommandJournal {
	t.Helper()
	journal, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { journal.Close() })
	for id := uint64(1); id <= 4; id++ {
		record := newReplicationOutboxJob(outboxRecoveryJob(id))
		request := CacheCommandRequest{Command: "SETSTR", Key: record.Result.Key, Value: "value"}
		journal.mu.Lock()
		_, err := journal.currentAppendStateLocked()
		if err == nil {
			_, _, err = journal.writeWithOutboxWithoutSyncLocked(request, &record)
		}
		journal.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
	}
	return journal
}

func TestReplicationOutboxJournalSuffix(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatJSON, CommandJournalFormatBinary} {
		t.Run(string(format), func(t *testing.T) {
			options := CommandJournalOptions{Format: format, GroupCommitMaxBatch: 1, SegmentMaxBytes: 256, RetainedSegments: 8}
			journal := newOutboxJournalWithOptions(t, options)
			segments, err := listCommandJournalSegments(journal.path)
			if err != nil || len(segments) < 2 {
				t.Fatalf("expected multiple archived segments, got %d: %v", len(segments), err)
			}
			if _, err := InspectCommandJournal(journal.path, options); err != nil {
				t.Fatal(err)
			}
			// Resolution is best effort. Full inspection must still reject a corrupt tail.
			if _, err := journal.file.Write([]byte("invalid journal record\n")); err != nil {
				t.Fatal(err)
			}
			for _, seqs := range [][]uint64{{1, 1}, {2, 1}, {1, 4, 5}, {5, 4, 1}} {
				jobs := make([]replicationJob, len(seqs))
				for i, seq := range seqs {
					jobs[i] = replicationJob{id: uint64(100 + i), journalSeq: seq}
				}
				got := resolveJournalReplicationJobs(journal, jobs)
				for i, seq := range seqs {
					want := replicationJob{}
					if seq <= 4 {
						want = outboxRecoveryJob(seq)
					}
					want.id, want.journalSeq = uint64(100+i), seq
					if !reflect.DeepEqual(got[i], want) {
						t.Fatalf("sequence %d changed in %v", seq, seqs)
					}
				}
			}
			if _, err := InspectCommandJournal(journal.path, options); err == nil {
				t.Fatal("inspection accepted corrupt suffix")
			}
		})
	}
}

func TestReplicationOutboxJournalResultOwnership(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatJSON, CommandJournalFormatBinary} {
		t.Run(string(format), func(t *testing.T) {
			journal := newOutboxRecoveryJournal(t, format)
			for _, seqs := range [][]uint64{{1, 1, 2, 3, 4}, {4, 1, 3, 2, 1}} {
				for range 2 {
					jobs := make([]replicationJob, len(seqs))
					for i, seq := range seqs {
						jobs[i] = replicationJob{id: uint64(i + 100), journalSeq: seq}
					}
					got := resolveJournalReplicationJobs(journal, jobs)
					for i, seq := range seqs {
						want := outboxRecoveryJob(seq)
						if !reflect.DeepEqual(got[i].result, want.result) || !reflect.DeepEqual(got[i].tasks, want.tasks) {
							t.Fatalf("sequence %d changed after scanning %v", seq, seqs)
						}
					}
					shared := got[1].result
					shared.Queue.DroppedByTarget["a"] = 99
					shared.Targets[0].Node = "changed"
					*shared.DeadLetters[0].Targets[0].CircuitOpenUntil = shared.StartedAt.Add(1)
					for i, seq := range seqs {
						if seq == 1 {
							if !reflect.DeepEqual(got[i].result, shared) {
								t.Fatal("duplicate references no longer share a resolved result")
							}
						} else if !reflect.DeepEqual(got[i].result, outboxRecoveryJob(seq).result) {
							t.Fatal("mutation leaked across journal entries")
						}
					}
				}
			}
		})
	}
}

func TestReplicationOutboxRecoveryIsolation(t *testing.T) {
	for _, kind := range []string{"binary", "json", "snapshot"} {
		t.Run(kind, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "outbox")
			var store *ReplicationOutboxStore
			var err error
			if kind == "snapshot" {
				store, err = OpenReplicationOutbox(path)
			} else {
				store, err = OpenLevelDBReplicationOutboxWithOptions(path, ReplicationOutboxOptions{Codec: ReplicationOutboxCodec(kind)})
			}
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			var want []ReplicationResult
			for id := uint64(1); id <= 2; id++ {
				job := outboxRecoveryJob(id)
				if err := store.putJob(job); err != nil {
					t.Fatal(err)
				}
				want = append(want, cloneReplicationResult(job.result))
			}
			if store.levelDB {
				// Older JSON may encode an explicit empty list even with omitempty today.
				data := []byte(`{"id":3,"result":{"queue":{"oldest_queued_targets":[]},"targets":[]}}`)
				if err := store.db.Put(replicationOutboxLevelDBJobKey(3), data, nil); err != nil {
					t.Fatal(err)
				}
				want = append(want, ReplicationResult{Queue: &ReplicationQueueStats{}, Targets: []ReplicationTargetResult{}})
			}
			check := func(i int, got ReplicationResult) {
				t.Helper()
				if !reflect.DeepEqual(got, want[i]) || cap(got.Targets) != len(got.Targets) {
					t.Fatalf("record %d changed value or target capacity", i+1)
				}
				if i == 2 {
					return
				}
				if cap(got.DeadLetters[0].Targets) != len(got.DeadLetters[0].Targets) {
					t.Fatal("nested targets have spare capacity")
				}
				got.Queue.DroppedByTarget["a"]++
				got.Queue.OldestQueuedTargets[0] = "changed"
				got.Targets[0].Node = "changed"
				*got.DeadLetters[0].Targets[0].CircuitOpenUntil = got.StartedAt.Add(1)
				*got.CircuitBreakers[0].OpenedAt = got.StartedAt.Add(2)
			}
			for range 2 {
				all := store.jobs()
				if len(all) != len(want) {
					t.Fatalf("got %d jobs", len(all))
				}
				for i := range want {
					page, cursor, more := store.jobPage(uint64(i), 1)
					if len(page) != 1 || cursor != uint64(i+1) || more != (i+1 < len(want)) {
						t.Fatalf("bad page at %d", i)
					}
					check(i, page[0].result)
					check(i, all[i].result)
				}
			}
		})
	}
}
