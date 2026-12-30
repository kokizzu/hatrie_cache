package hatCache

import (
	"bytes"
	"testing"
)

func TestReplicationOutboxReferenceBytes(t *testing.T) {
	for _, codec := range []ReplicationOutboxCodec{ReplicationOutboxCodecBinary, ReplicationOutboxCodecJSON} {
		t.Run(string(codec), func(t *testing.T) {
			store, err := OpenLevelDBReplicationOutboxWithOptions(t.TempDir(), ReplicationOutboxOptions{Codec: codec})
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			job := replicationOutboxBenchmarkJob(17, 4096)
			// Binary encoding iterates Pairs in map order. Keep the byte oracle deterministic.
			job.tasks[0].payload.Pairs = Map{replicationMetaSourceNode: "node-a"}
			job.journalSeq = 23
			check := func(want replicationOutboxJob) {
				t.Helper()
				expected, err := store.marshalJob(want)
				if err != nil {
					t.Fatal(err)
				}
				if err := store.putJob(job); err != nil {
					t.Fatal(err)
				}
				got, err := store.db.Get(replicationOutboxLevelDBJobKey(job.id), nil)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got, expected) {
					t.Fatalf("sequence %d, attached %t: stored bytes differ", job.journalSeq, store.journal != nil)
				}
			}
			check(newReplicationOutboxJob(job))
			store.journal = &CommandJournal{}
			check(replicationOutboxJob{ID: job.id, JournalSequence: job.journalSeq})
			job.journalSeq = 0
			check(newReplicationOutboxJob(job))
		})
	}
}
