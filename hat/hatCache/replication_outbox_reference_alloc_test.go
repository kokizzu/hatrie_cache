//go:build !race

package hatCache

import "testing"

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
