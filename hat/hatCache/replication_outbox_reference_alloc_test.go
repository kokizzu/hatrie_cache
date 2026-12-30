//go:build !race

package hatCache

import (
	"encoding/json"
	"runtime"
	"strconv"
	"testing"

	"github.com/syndtr/goleveldb/leveldb/util"
)

func TestReplicationOutboxStoredResultAllocations(t *testing.T) {
	plain := replicationOutboxBenchmarkJob(300, 4096)
	planned := plain
	planned.result.Targets = []ReplicationTargetResult{{Node: "a"}}
	for _, codec := range []ReplicationOutboxCodec{ReplicationOutboxCodecJSON, ReplicationOutboxCodecBinary} {
		store := &ReplicationOutboxStore{codec: codec, levelDB: true}
		for i, job := range []replicationJob{plain, planned, outboxNestedJob()} {
			cost := func(build func(replicationJob) replicationOutboxJob) float64 {
				return testing.AllocsPerRun(100, func() {
					data, err := store.marshalJob(build(job))
					if err != nil || len(data) == 0 {
						t.Fatalf("%s encode: %v", codec, err)
					}
				})
			}
			before := cost(newReplicationOutboxJob)
			after := cost(outboxJobForEncoding)
			t.Logf("%s case %d allocations %.0f to %.0f", codec, i, before, after)
			if before-after < [...]float64{0, 1, 10}[i] {
				t.Errorf("%s case %d: insufficient savings", codec, i)
			}
		}
	}
}

func TestReplicationOutboxJournalHandoffAllocations(t *testing.T) {
	for i, job := range []replicationJob{replicationOutboxBenchmarkJob(300, 4096), outboxNestedJob()} {
		record := newReplicationOutboxJob(job)
		cost := func(candidate bool) float64 {
			return testing.AllocsPerRun(100, func() {
				var e publicCommandBatchEffects
				e.planned.add(job.result, job.tasks)
				if candidate {
					e.journalJob = e.takeJournalJob(&record)
				} else {
					e.journalJob = record.replicationJob()
				}
				if len(e.journalJob.tasks) != 1 || e.journalJob.id != job.id {
					t.Fatal("missing handoff")
				}
			})
		}
		before, after := cost(false), cost(true)
		t.Logf("case %d allocations %.0f to %.0f", i, before, after)
		if after >= before {
			t.Error("expected fewer allocations")
		}
	}
}

func TestReplicationOutboxJSONDecodeAllocations(t *testing.T) {
	full := newReplicationOutboxJob(replicationOutboxBenchmarkJob(300, 4096))
	for _, codec := range []ReplicationOutboxCodec{ReplicationOutboxCodecJSON, ReplicationOutboxCodecBinary} {
		store := &ReplicationOutboxStore{codec: codec}
		cost := func(raw []byte, err error) float64 {
			if err != nil {
				t.Fatal(err)
			}
			return testing.AllocsPerRun(100, func() {
				got, err := unmarshalReplicationOutboxJob(raw)
				if err != nil || got.ID != 300 {
					t.Fatalf("%s decode: %v", codec, err)
				}
			})
		}
		fullCost := cost(store.marshalJob(full))
		t.Logf("%s full job %.0f allocations", codec, fullCost)
		// Baseline for this fixture before specializing JSON references.
		if (codec == ReplicationOutboxCodecJSON && fullCost > 34) ||
			(codec == ReplicationOutboxCodecBinary && fullCost > 25) {
			t.Errorf("%s full job allocation regression", codec)
		}
		for _, seq := range []uint64{1, 128, ^uint64(0)} {
			allocs := cost(store.marshalReference(300, seq))
			t.Logf("%s sequence %d: %.0f allocations", codec, seq, allocs)
			if allocs != 0 {
				t.Errorf("%s reference must decode without allocating", codec)
			}
		}
	}
}

func TestReplicationOutboxJobEncodingAllocations(t *testing.T) {
	record := newReplicationOutboxJob(replicationOutboxBenchmarkJob(300, 4096))
	for _, codec := range []ReplicationOutboxCodec{ReplicationOutboxCodecJSON, ReplicationOutboxCodecBinary} {
		store := &ReplicationOutboxStore{codec: codec}
		cost := func(encode func() ([]byte, error)) float64 {
			return testing.AllocsPerRun(100, func() {
				data, err := encode()
				if err != nil || len(data) == 0 {
					t.Fatalf("%s encode: %v", codec, err)
				}
			})
		}
		full := cost(func() ([]byte, error) { return store.marshalJob(record) })
		before := cost(func() ([]byte, error) {
			if codec == ReplicationOutboxCodecJSON {
				return json.Marshal(record)
			}
			return marshalReplicationOutboxJobBinary(record)
		})
		ref := cost(func() ([]byte, error) { return store.marshalReference(300, 2) })
		oldRef := cost(func() ([]byte, error) {
			if codec == ReplicationOutboxCodecJSON {
				return store.marshalJob(replicationOutboxJob{ID: 300, JournalSequence: 2})
			}
			return marshalReplicationOutboxReferenceBinary(300, 2), nil
		})
		t.Logf("%s allocations: full %.0f to %.0f, reference %.0f to %.0f", codec, before, full, oldRef, ref)
		if full > before || ref > oldRef || ref != 1 {
			t.Errorf("%s allocation budget: full %.0f to %.0f, reference %.0f to %.0f", codec, before, full, oldRef, ref)
		}
	}
}

func TestReplicationOutboxDeadLetterWriterGrowth(t *testing.T) {
	fixture := outboxDeadLetterFixture()
	for _, n := range []int{1, 3, 8, 9, 128} {
		letters := make([]ReplicationDeadLetter, n)
		for i := range letters {
			letters[i] = fixture[i%len(fixture)]
		}
		cost := func(encode func([]ReplicationDeadLetter) ([]byte, error)) (float64, uint64, int) {
			var data []byte
			run := func() {
				var err error
				data, err = encode(letters)
				if err != nil {
					t.Fatal(err)
				}
			}
			allocs := testing.AllocsPerRun(25, run)
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			for range 25 {
				run()
			}
			runtime.ReadMemStats(&after)
			return allocs, (after.TotalAlloc - before.TotalAlloc) / 25, cap(data)
		}
		a, b, c := cost(originalDeadLetterBinary)
		x, y, z := cost(marshalReplicationOutboxDeadLettersBinary)
		t.Logf("%d letters: allocations %.0f → %.0f, bytes %d → %d, capacity %d → %d", n, a, x, b, y, c, z)
		if a-x < float64(n) || z > c {
			t.Errorf("%d letters: expected one allocation saved per record with no capacity growth", n)
		}
	}
}

func TestRestoreDeadLetterAllocations(t *testing.T) {
	for _, n := range []int{1, 3, 30} {
		store := &ReplicationOutboxStore{}
		store.snapshot.DeadSeq = uint64(n)
		for i := range n {
			letter := outboxDeadLetterFixture()[0]
			letter.ID = uint64(i + 1)
			store.snapshot.DeadLetters = append(store.snapshot.DeadLetters, letter)
		}
		r := &HTTPReplicator{outbox: store}
		cost := testing.AllocsPerRun(100, func() {
			r.restoreAsyncOutbox()
			if r.deadSeq != uint64(n) || len(r.deadLetters) != n {
				t.Fatal("incomplete restore")
			}
		})
		// One slice plus a timestamp, target slice and circuit deadline per letter.
		if cost > float64(1+3*n) {
			t.Errorf("%d letters: %.0f allocations, want at most %d", n, cost, 1+3*n)
		}
	}
}

func TestRecordDeadLetterAllocations(t *testing.T) {
	for _, failures := range []int{0, 1, 16, 32} {
		r := &HTTPReplicator{queue: make(chan replicationJob), deadLimit: 1}
		result := ReplicationResult{Targets: make([]ReplicationTargetResult, 32)}
		for i := range result.Targets {
			result.Targets[i] = ReplicationTargetResult{OK: i < 32-failures, Error: "timeout"}
		}
		// Fill the bounded history before measuring steady-state replacement.
		r.recordDeadLetter(result, 3)
		allocs := testing.AllocsPerRun(100, func() {
			_, letters, changed := r.recordDeadLetter(result, 3)
			if changed != (failures > 0) || (changed && len(letters[0].Targets) != failures) {
				t.Fatal("unexpected failure count")
			}
		})
		limit := 5.0
		if failures == 0 {
			limit = 0
		}
		if allocs > limit {
			t.Errorf("%d failures: %.0f allocations, want at most %.0f", failures, allocs, limit)
		}
	}
}

func marshalClonedDeadLetters(codec ReplicationOutboxCodec, seq uint64, input []ReplicationDeadLetter) ([]byte, []byte, error) {
	letters := cloneReplicationDeadLetters(input)
	if codec == ReplicationOutboxCodecJSON {
		data, err := json.Marshal(letters)
		return []byte(strconv.FormatUint(seq, 10)), data, err
	}
	data, err := marshalReplicationOutboxDeadLettersBinary(letters)
	return marshalReplicationOutboxDeadSeqBinary(seq), data, err
}

func TestReplicationOutboxDeadLetterAllocations(t *testing.T) {
	for _, codec := range []ReplicationOutboxCodec{ReplicationOutboxCodecJSON, ReplicationOutboxCodecBinary} {
		t.Run(string(codec), func(t *testing.T) {
			store, err := OpenLevelDBReplicationOutboxWithOptions(t.TempDir(), ReplicationOutboxOptions{Codec: codec})
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			input := outboxDeadLetterFixture()
			if err := store.setDeadLetters(3, input); err != nil {
				t.Fatal(err)
			}
			// Match the original deep-copy path on the same input and database.
			writeControl := testing.AllocsPerRun(50, func() {
				if _, _, err := marshalClonedDeadLetters(codec, 3, input); err != nil {
					t.Fatal(err)
				}
			})
			write := testing.AllocsPerRun(50, func() {
				if _, _, err := store.marshalDeadLetters(3, input); err != nil {
					t.Fatal(err)
				}
			})
			readControl := testing.AllocsPerRun(50, func() {
				raw, err := store.db.Get(replicationOutboxLevelDBDeadSeqKey, nil)
				if err != nil {
					t.Fatal(err)
				}
				if seq, err := unmarshalReplicationOutboxDeadSeq(raw); err != nil || seq != 3 {
					t.Fatal("bad sequence")
				}
				raw, err = store.db.Get(replicationOutboxLevelDBDeadLettersKey, nil)
				if err != nil {
					t.Fatal(err)
				}
				letters, err := unmarshalReplicationOutboxDeadLetters(raw)
				if err != nil || len(cloneReplicationDeadLetters(letters)) != len(input) {
					t.Fatal("bad control read")
				}
			})
			read := testing.AllocsPerRun(50, func() {
				if seq, letters := store.deadLetters(); seq != 3 || len(letters) != len(input) {
					t.Fatal("bad read")
				}
			})
			if writeControl-write < 6 || readControl-read < 6 {
				t.Errorf("want six allocations saved each way, encode %.0f vs %.0f control, read %.0f vs %.0f control", write, writeControl, read, readControl)
			}
		})
	}
}

func TestReplicationOutboxJournalSuffixAllocations(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatJSON, CommandJournalFormatBinary} {
		t.Run(string(format), func(t *testing.T) {
			journal := newOutboxRecoveryJournal(t, format)
			cost := func(a, b uint64) float64 {
				return testing.AllocsPerRun(20, func() {
					jobs := []replicationJob{{id: 10, journalSeq: a}, {id: 11, journalSeq: b}}
					got := resolveJournalReplicationJobs(journal, jobs)
					if got[0].result.Queue == nil || got[1].result.Queue == nil {
						t.Fatal("incomplete resolution")
					}
				})
			}
			first, last := cost(1, 1), cost(4, 4)
			if first*2 > last {
				t.Errorf("duplicate references: first %.0f, last %.0f allocations, want at least 50%% saved", first, last)
			}
			early, late := cost(2, 1), cost(4, 3)
			if early*4 > late*3 {
				t.Errorf("unordered references: early %.0f, late %.0f allocations, want at least 25%% saved", early, late)
			}
		})
	}
}

func TestReplicationOutboxJournalResolutionAllocations(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatJSON, CommandJournalFormatBinary} {
		t.Run(string(format), func(t *testing.T) {
			journal := newOutboxRecoveryJournal(t, format)
			var jobs [4]replicationJob
			cloned := testing.AllocsPerRun(20, func() {
				count := 0
				err := journal.visitOutboxJobsAfter(0, func(record replicationOutboxJob) error {
					jobs[count] = record.replicationJob()
					count++
					return nil
				})
				if err != nil || count != len(jobs) {
					t.Fatalf("control scanned %d jobs: %v", count, err)
				}
			})
			resolved := testing.AllocsPerRun(20, func() {
				for i := range jobs {
					jobs[i] = replicationJob{id: uint64(i + 1), journalSeq: uint64(i + 1)}
				}
				resolveJournalReplicationJobs(journal, jobs[:])
				for i := range jobs {
					if jobs[i].result.Queue == nil {
						t.Fatalf("missing result %d", i)
					}
				}
			})
			if cloned-resolved < 8*float64(len(jobs)) {
				t.Errorf("allocations per journal scan: cloned %.0f, resolved %.0f, want at least 8 saved per job", cloned, resolved)
			}
		})
	}
}

func TestReplicationOutboxResolveIndexCost(t *testing.T) {
	// A closed journal stops after reference discovery, excluding decoding and I/O.
	journal := &CommandJournal{closed: true}
	for _, shape := range []string{"unique", "duplicates", "mixed"} {
		t.Run(shape, func(t *testing.T) {
			jobs := make([]replicationJob, 256)
			for i := range jobs {
				jobs[i].journalSeq = uint64(i + 1)
				switch shape {
				case "duplicates":
					jobs[i].journalSeq = 1
				case "mixed":
					if i%2 == 0 {
						jobs[i].journalSeq = 0
					}
				}
			}
			const runs = 50
			resolveJournalReplicationJobs(journal, jobs)
			// MemStats is process-wide. Require two clean batches so a single
			// background allocation spike cannot determine the result.
			passed := 0
			for range 3 {
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				for range runs {
					resolveJournalReplicationJobs(journal, jobs)
				}
				runtime.ReadMemStats(&after)
				allocs := after.Mallocs - before.Mallocs
				size := after.TotalAlloc - before.TotalAlloc
				if allocs <= runs && size <= 64*runs {
					passed++
				}
				t.Logf("reference discovery: %d allocations, %d bytes in %d calls", allocs, size, runs)
			}
			if passed < 2 {
				t.Error("reference discovery exceeded one allocation or 64 bytes per call")
			}
		})
	}
}

func TestReplicationOutboxReconcileAllocations(t *testing.T) {
	store := &ReplicationOutboxStore{codec: ReplicationOutboxCodecBinary}
	allocs := testing.AllocsPerRun(100, func() {
		data, err := store.marshalReference(300, 2)
		if err != nil || len(data) == 0 {
			t.Fatalf("encode reference: %v", err)
		}
	})
	if allocs > 1 {
		t.Errorf("binary reconciliation used %.0f allocations, want at most one", allocs)
	}
}

func TestCommandJournalDirectOutboxAllocations(t *testing.T) {
	for _, size := range []int{32, 4096, 65536} {
		record := newReplicationOutboxJob(replicationOutboxBenchmarkJob(300, size))
		entry := commandJournalEntry{Sequence: 300, Outbox: &record}
		raw, err := marshalCommandJournalEntryBinaryBufferedForTest(nil, entry)
		if err != nil {
			t.Fatal(err)
		}
		dst := make([]byte, 0, len(raw))
		for _, buf := range [][]byte{nil, dst} {
			cost := func(encode func([]byte, commandJournalEntry) ([]byte, error)) float64 {
				return testing.AllocsPerRun(50, func() {
					got, err := encode(buf, entry)
					if err != nil || len(got) != len(raw) {
						t.Fatal("incorrect journal frame")
					}
				})
			}
			before := cost(marshalCommandJournalEntryBinaryBufferedForTest)
			after := cost(func(data []byte, e commandJournalEntry) ([]byte, error) {
				if data == nil {
					return marshalCommandJournalEntryBinary(e)
				}
				return appendCommandJournalEntryBinary(data, e)
			})
			if after >= before {
				t.Errorf("size %d reused %t: allocations %.0f to %.0f", size, buf != nil, before, after)
			}
		}
	}
}

func TestReplicationOutboxWriterGrowth(t *testing.T) {
	for _, tc := range []struct{ tasks, size int }{{1, 0}, {1, 32}, {1, 4096}, {8, 4096}, {4, 65536}} {
		record := newReplicationOutboxJob(replicationOutboxBenchmarkJob(300, tc.size))
		for len(record.Tasks) < tc.tasks {
			record.Tasks = append(record.Tasks, record.Tasks[0])
		}
		cost := func(encode func(replicationOutboxJob) ([]byte, error)) (float64, int) {
			var data []byte
			allocs := testing.AllocsPerRun(25, func() {
				var err error
				data, err = encode(record)
				if err != nil {
					t.Fatal(err)
				}
			})
			return allocs, cap(data)
		}
		before, oldCap := cost(legacyOutboxWriter)
		after, newCap := cost(marshalReplicationOutboxJobBinary)
		if after > 3 || after >= before || newCap > oldCap {
			t.Errorf("%dx%d allocations %.0f to %.0f, capacity %d to %d", tc.tasks, tc.size, before, after, oldCap, newCap)
		}
	}
}

func TestReplicationOutboxDecodeReferenceAllocations(t *testing.T) {
	for _, seq := range []uint64{1, 128, ^uint64(0)} {
		raw := marshalReplicationOutboxReferenceBinary(300, seq)
		cost := testing.AllocsPerRun(1000, func() {
			got, err := unmarshalReplicationOutboxJob(raw)
			if err != nil || got.ID != 300 || got.JournalSequence != seq {
				t.Fatal("wrong reference")
			}
		})
		if cost != 0 {
			t.Errorf("sequence %d: got %g allocations per decode, want zero", seq, cost)
		}
	}
}

func TestReplicationOutboxLevelDBPageAllocations(t *testing.T) {
	store, err := OpenLevelDBReplicationOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for id := uint64(1); id <= 64; id++ {
		if err := store.db.Put(replicationOutboxLevelDBJobKey(id), marshalReplicationOutboxReferenceBinary(id, id), nil); err != nil {
			t.Fatal(err)
		}
	}
	// The original eager allocation on the same valid, contiguous records.
	eager := func(after uint64, limit int) []replicationJob {
		iter := store.db.NewIterator(util.BytesPrefix(replicationOutboxLevelDBJobPrefix), nil)
		defer iter.Release()
		jobs := make([]replicationJob, 0, limit)
		for valid := iter.Seek(replicationOutboxLevelDBJobKey(after + 1)); valid && len(jobs) < limit; valid = iter.Next() {
			record, err := unmarshalReplicationOutboxJob(iter.Value())
			if err != nil {
				t.Fatal(err)
			}
			jobs = append(jobs, record.decodedReplicationJob())
		}
		return jobs
	}
	for _, tc := range []struct {
		after uint64
		limit int
	}{{0, 1}, {0, 64}, {61, 1024}, {64, 1024}} {
		var page []replicationJob
		before := testing.AllocsPerRun(50, func() { page = eager(tc.after, tc.limit) })
		count := len(page)
		after := testing.AllocsPerRun(50, func() { page, _, _ = store.jobPage(tc.after, tc.limit) })
		if len(page) != count || after > before {
			t.Errorf("after %d limit %d allocations %.0f to %.0f, count %d to %d", tc.after, tc.limit, before, after, count, len(page))
		}
	}
}

func TestReplicationOutboxRecoveryAllocations(t *testing.T) {
	const count = 8
	for _, codec := range []ReplicationOutboxCodec{ReplicationOutboxCodecBinary, ReplicationOutboxCodecJSON} {
		t.Run(string(codec), func(t *testing.T) {
			store, err := OpenLevelDBReplicationOutboxWithOptions(t.TempDir(), ReplicationOutboxOptions{Codec: codec})
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			for id := uint64(1); id <= count; id++ {
				if err := store.putJob(outboxRecoveryJob(id)); err != nil {
					t.Fatal(err)
				}
			}
			// Keep the snapshot conversion as a same-data, deep-copy control.
			cloned := testing.AllocsPerRun(20, func() {
				iter := store.db.NewIterator(util.BytesPrefix(replicationOutboxLevelDBJobPrefix), nil)
				defer iter.Release()
				var jobs []replicationJob
				for iter.Next() {
					record, err := unmarshalReplicationOutboxJob(iter.Value())
					if err != nil {
						t.Fatal(err)
					}
					jobs = append(jobs, record.replicationJob())
				}
				if len(jobs) != count || iter.Error() != nil {
					t.Fatal("incomplete control scan")
				}
			})
			recovered := testing.AllocsPerRun(20, func() {
				if len(store.jobs()) != count {
					t.Fatal("incomplete recovery")
				}
			})
			if cloned-recovered < 8*count {
				t.Errorf("allocations per scan: cloned %.0f, recovery %.0f, want at least 8 saved per job", cloned, recovered)
			}
		})
	}
}

// Race builds randomly drop pooled JSON buffers, obscuring payload copy costs.
func TestReplicationOutboxReferenceAllocations(t *testing.T) {
	job := replicationOutboxBenchmarkJob(17, 4096)
	job.journalSeq = 23
	job.result.StartedAt = &job.enqueuedAt
	job.result.FinishedAt = &job.enqueuedAt
	for _, codec := range []ReplicationOutboxCodec{ReplicationOutboxCodecBinary, ReplicationOutboxCodecJSON} {
		// Stop after encoding so LevelDB background activity cannot skew the comparison.
		store := &ReplicationOutboxStore{levelDB: true, journal: &CommandJournal{}, codec: codec}
		allocs := func(input replicationJob) float64 {
			return testing.AllocsPerRun(100, func() {
				if err := store.putJob(input); err != errReplicationOutboxClosed {
					t.Fatalf("unexpected write result: %v", err)
				}
			})
		}
		control := allocs(replicationJob{id: job.id, journalSeq: job.journalSeq})
		full := allocs(job)
		t.Logf("%s allocations per reference: full %.0f, IDs %.0f", codec, full, control)
		if full > control {
			t.Errorf("%s: discarded payload costs %.0f extra allocations", codec, full-control)
		}
		limit := 1.0
		if codec == ReplicationOutboxCodecJSON {
			limit = 3
		}
		if full > limit {
			t.Errorf("%s reference needs %.0f allocations, want at most %.0f", codec, full, limit)
		}
	}
}
