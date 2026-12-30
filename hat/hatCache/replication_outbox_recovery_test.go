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

func TestReplicationOutboxLevelDBPage(t *testing.T) {
	store, err := OpenLevelDBReplicationOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	put := func(id uint64, value []byte) {
		t.Helper()
		if err := store.db.Put(replicationOutboxLevelDBJobKey(id), value, nil); err != nil {
			t.Fatal(err)
		}
	}
	for id := uint64(1); id <= 64; id++ {
		put(id, marshalReplicationOutboxReferenceBinary(id, id))
	}
	check := func(after uint64, limit, count, capacity int, cursor uint64, more bool) {
		t.Helper()
		page, got, next := store.jobPage(after, limit)
		if got != cursor || next != more || len(page) != count || (page == nil) != (limit <= 0 || after == ^uint64(0)) {
			t.Fatalf("after %d limit %d got len=%d cursor=%d more=%t", after, limit, len(page), got, next)
		}
		for i, job := range page {
			if job.id != after+uint64(i)+1 || job.journalSeq != job.id {
				t.Fatalf("unexpected job %d at %d", job.id, i)
			}
		}
		if cap(page) != capacity {
			t.Errorf("after %d limit %d got capacity %d want %d", after, limit, cap(page), capacity)
		}
	}
	check(0, 0, 0, 0, 0, false)
	check(^uint64(0), 1024, 0, 0, ^uint64(0), false)
	check(0, 1, 1, 1, 1, true)
	check(0, 4, 4, 4, 4, true)
	check(0, 64, 64, 64, 64, false)
	check(0, 32, 32, 32, 32, true)
	check(61, 1024, 3, 3, 64, false)
	check(64, 1024, 0, 0, 64, false)
	put(65, []byte("invalid"))
	check(60, 4, 4, 4, 64, true)
	check(64, 1024, 0, 0, 65, false)
	check(60, 1024, 4, 4, 65, false)
	store.journal = newOutboxRecoveryJournal(t, CommandJournalFormatBinary)
	storePage, cursor, more := store.jobPage(0, 3)
	if cursor != 3 || !more || len(storePage) != 3 || len(storePage[2].tasks) == 0 {
		t.Fatal("journal references did not resolve")
	}
}

func TestReplicationOutboxSnapshotSearchWork(t *testing.T) {
	store := &ReplicationOutboxStore{path: filepath.Join(t.TempDir(), "outbox")}
	for id := uint64(2); id <= 2048; id += 2 {
		store.snapshot.Jobs = append(store.snapshot.Jobs, replicationOutboxJob{ID: id})
	}
	if store.maxJobID() != 2048 {
		t.Fatal("wrong restore maximum")
	}
	for _, id := range []uint64{2050, 2048} {
		if err := store.putJob(replicationJob{id: id, result: ReplicationResult{Key: "updated"}}); err != nil {
			t.Fatal(err)
		}
	}
	if len(store.snapshot.Jobs) != 1025 || store.snapshot.Jobs[1023].Result.Key != "updated" {
		t.Fatal("tail replacement changed order")
	}
	for _, id := range []uint64{2047, 2048, 2} {
		if err := store.deleteJob(id); err != nil {
			t.Fatal(err)
		}
	}
	reloaded, err := OpenReplicationOutbox(store.path)
	if err != nil {
		t.Fatal(err)
	}
	jobs := reloaded.snapshot.Jobs
	if len(jobs) != 1023 || jobs[0].ID != 4 || jobs[1021].ID != 2046 || jobs[1022].ID != 2050 || jobs[1022].Result.Key != "updated" {
		t.Fatal("unexpected persisted jobs")
	}
}

func TestReplicationOutboxSnapshotSearchDuplicates(t *testing.T) {
	for _, ids := range [][]uint64{{1, 4, 4, 9}, {9, 4, 1, 4}, {4, 4}, {1, 4, 4}} {
		store := &ReplicationOutboxStore{path: filepath.Join(t.TempDir(), "outbox")}
		for i, id := range ids {
			store.snapshot.Jobs = append(store.snapshot.Jobs, replicationOutboxJob{ID: id, JournalSequence: uint64(i + 1)})
		}
		store.maxJobID()
		if err := store.putJob(replicationJob{id: 4, journalSeq: 99}); err != nil {
			t.Fatal(err)
		}
		first := true
		var want []uint64
		for i, id := range ids {
			if id == 4 && first {
				first = false
				if store.snapshot.Jobs[i].JournalSequence != 99 {
					t.Fatal("first duplicate was not replaced")
				}
				continue
			}
			want = append(want, uint64(i+1))
		}
		if err := store.deleteJob(4); err != nil {
			t.Fatal(err)
		}
		if err := store.completeJob(8, 17, nil, true); err != nil {
			t.Fatal(err)
		}
		got, err := OpenReplicationOutbox(store.path)
		if err != nil || got.snapshot.DeadSeq != 17 || len(got.snapshot.Jobs) != len(want) {
			t.Fatalf("missing job completion lost state: %v", err)
		}
		for i, seq := range want {
			if got.snapshot.Jobs[i].JournalSequence != seq {
				t.Fatalf("wrong surviving duplicate for %v", ids)
			}
		}
	}
}

func TestReplicationOutboxSnapshotSearchSaveFailure(t *testing.T) {
	store := &ReplicationOutboxStore{path: filepath.Join(t.TempDir(), "absent", "outbox")}
	store.snapshot.Jobs = []replicationOutboxJob{{ID: 2}, {ID: 9}}
	store.maxJobID()
	if store.deleteJob(7) != nil || store.putJob(replicationJob{id: 7}) == nil {
		t.Fatal("missing completion should skip save and insertion should report failure")
	}
	if store.putJob(replicationJob{id: 7, journalSeq: 12}) == nil || len(store.snapshot.Jobs) != 3 ||
		store.snapshot.Jobs[2].JournalSequence != 12 {
		t.Fatal("failed save changed replacement semantics")
	}
	if store.deleteJob(7) == nil || len(store.snapshot.Jobs) != 2 {
		t.Fatal("failed save changed removal semantics")
	}
}

func TestReplicationOutboxSnapshotPageTail(t *testing.T) {
	store := &ReplicationOutboxStore{}
	store.snapshot.Jobs = make([]replicationOutboxJob, 4096)
	for i := range store.snapshot.Jobs {
		store.snapshot.Jobs[i].ID = uint64(i + 1)
	}
	if store.maxJobID() != 4096 {
		t.Fatal("wrong restore maximum")
	}
	page, cursor, more := store.jobPage(4093, 1024)
	if len(page) != 3 || page[0].id != 4094 || page[1].id != 4095 || page[2].id != 4096 || cursor != 4096 || more {
		t.Fatal("wrong last page")
	}
	empty, cursor, more := store.jobPage(cursor, 1024)
	if empty == nil || len(empty) != 0 || cursor != 4096 || more {
		t.Fatal("wrong exhausted page")
	}
	if cap(page) != 3 || cap(empty) != 0 {
		t.Fatalf("page capacities %d and %d", cap(page), cap(empty))
	}
}

func TestReplicationOutboxSnapshotPageOrder(t *testing.T) {
	path := filepath.Join(t.TempDir(), "outbox")
	store, err := OpenReplicationOutbox(path)
	if err != nil {
		t.Fatal(err)
	}
	check := func() {
		t.Helper()
		for _, after := range []uint64{0, 1, 2, 3, 6, 8, 9, ^uint64(0)} {
			for _, limit := range []int{-1, 0, 1, 2, 8} {
				var want []uint64
				cursor, more := after, false
				if limit > 0 {
					for _, record := range store.snapshot.Jobs {
						if record.ID > after {
							if len(want) == limit {
								more = true
								break
							}
							want = append(want, record.ID)
							cursor = record.ID
						}
					}
				}
				page, got, hasMore := store.jobPage(after, limit)
				if (page == nil) != (limit <= 0) || got != cursor || more != hasMore || len(page) != len(want) {
					t.Fatalf("after=%d limit=%d cursor=%d more=%t length=%d", after, limit, got, hasMore, len(page))
				}
				for i, id := range want {
					if page[i].id != id {
						t.Fatalf("after=%d limit=%d want %v", after, limit, want)
					}
				}
			}
		}
	}
	reload := func() {
		t.Helper()
		store, err = OpenReplicationOutbox(path)
		if err != nil || store.maxJobID() != 9 {
			t.Fatalf("restore failed: %v", err)
		}
		check()
	}
	check()
	for _, id := range []uint64{1, 3, 9} {
		if err := store.putJob(replicationJob{id: id}); err != nil {
			t.Fatal(err)
		}
	}
	reload()
	for _, id := range []uint64{3, 2, 7} {
		if err := store.putJob(replicationJob{id: id}); err != nil {
			t.Fatal(err)
		}
		check()
	}
	reload()
	if err := store.deleteJob(3); err != nil {
		t.Fatal(err)
	}
	check()
}

func TestReplicationOutboxSnapshotPageJournal(t *testing.T) {
	store := &ReplicationOutboxStore{journal: newOutboxRecoveryJournal(t, CommandJournalFormatBinary)}
	for _, id := range []uint64{1, 2, 2, 3, 4} {
		store.snapshot.Jobs = append(store.snapshot.Jobs, replicationOutboxJob{ID: id, JournalSequence: id})
	}
	store.maxJobID()
	page, cursor, more := store.jobPage(2, 1)
	if len(page) != 1 || cursor != 3 || !more || page[0].journalSeq != 3 || len(page[0].tasks) == 0 {
		t.Fatal("journal reference after duplicate boundary did not resolve")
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
