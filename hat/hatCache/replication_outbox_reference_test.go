package hatCache

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestReplicationOutboxReferenceV2(t *testing.T) {
	store, err := OpenLevelDBReplicationOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	invalid := time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
	job := replicationJob{id: 1, journalSeq: 1, result: ReplicationResult{StartedAt: &invalid}}
	// A taskless job without a journal still validates its result.
	var marshalErr *json.MarshalerError
	if err := store.putJob(job); !errors.As(err, &marshalErr) {
		t.Fatalf("expected timestamp encoding error, got %v", err)
	}
	store.journal = &CommandJournal{}
	for _, pair := range [][2]uint64{{1, 127}, {128, 16384}, {1 << 63, 128}, {^uint64(0), ^uint64(0)}} {
		job.id, job.journalSeq = pair[0], pair[1]
		if err := store.putJob(job); err != nil {
			t.Fatal(err)
		}
		got, err := store.db.Get(replicationOutboxLevelDBJobKey(job.id), nil)
		if err != nil {
			t.Fatal(err)
		}
		want := binary.AppendUvarint([]byte("HCOJ\x02"), job.id)
		want = binary.AppendUvarint(want, job.journalSeq)
		want = append(want, 1)
		if !bytes.Equal(got, want) {
			t.Fatalf("reference %v: got %x, want %x", pair, got, want)
		}
	}
}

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
			check := func(want replicationOutboxJob, syncWrites uint64) {
				t.Helper()
				before := store.levelDBSyncWriteCount()
				expected, err := store.marshalJob(want)
				if err != nil {
					t.Fatal(err)
				}
				if err := store.putJob(job); err != nil {
					t.Fatal(err)
				}
				if got := store.levelDBSyncWriteCount() - before; got != syncWrites {
					t.Fatalf("sync writes = %d, want %d", got, syncWrites)
				}
				got, err := store.db.Get(replicationOutboxLevelDBJobKey(job.id), nil)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got, expected) {
					t.Fatalf("sequence %d, attached %t: stored bytes differ", job.journalSeq, store.journal != nil)
				}
			}
			check(newReplicationOutboxJob(job), 1)
			store.journal = &CommandJournal{}
			check(replicationOutboxJob{ID: job.id, JournalSequence: job.journalSeq}, 0)
			job.journalSeq = 0
			check(newReplicationOutboxJob(job), 1)
		})
	}
}
