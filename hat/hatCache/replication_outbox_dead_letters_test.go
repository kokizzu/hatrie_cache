package hatCache

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestRecordDeadLetterTargets(t *testing.T) {
	r := &HTTPReplicator{queue: make(chan replicationJob), deadLimit: 2}
	succeeded := ReplicationTargetResult{Node: "ok", OK: true}
	if seq, letters, changed := r.recordDeadLetter(ReplicationResult{Targets: []ReplicationTargetResult{succeeded}}, 1); changed || seq != 0 || letters != nil {
		t.Fatal("successful delivery created a dead letter")
	}
	until := time.Unix(1700000000, 0).UTC()
	first := ReplicationTargetResult{Node: "a", Status: 503, CircuitOpenUntil: &until}
	second := ReplicationTargetResult{Node: "b", Error: "timeout"}
	for i, tc := range []struct {
		input  []ReplicationTargetResult
		want   []ReplicationTargetResult
		reason string
	}{
		{[]ReplicationTargetResult{succeeded, first, succeeded, second}, []ReplicationTargetResult{first, second}, "target returned HTTP 503"},
		{[]ReplicationTargetResult{second, first}, []ReplicationTargetResult{second, first}, "timeout"},
		{[]ReplicationTargetResult{succeeded, {Node: "c"}}, []ReplicationTargetResult{{Node: "c"}}, "replication target delivery failed"},
	} {
		seq, letters, changed := r.recordDeadLetter(ReplicationResult{Targets: tc.input}, 3)
		if !changed || seq != uint64(i+1) || len(letters) != min(i+1, 2) || letters[0].ID != seq-uint64(len(letters))+1 {
			t.Fatalf("incorrect sequence or retention at step %d", i)
		}
		last := letters[len(letters)-1]
		if last.ID != seq || last.Attempts != 3 || last.Reason != tc.reason || !reflect.DeepEqual(last.Targets, tc.want) {
			t.Fatalf("incorrect failure details at step %d", i)
		}
		for j := range tc.input {
			tc.input[j].Node = "changed"
		}
		for j := range last.Targets {
			last.Targets[j].Node = "edited"
			if deadline := last.Targets[j].CircuitOpenUntil; deadline != nil {
				*deadline = time.Time{}
			}
		}
		if until.IsZero() || !reflect.DeepEqual(r.deadLetters[len(letters)-1].Targets, tc.want) {
			t.Fatal("caller mutation reached retained targets")
		}
	}
}

func outboxDeadLetterFixture() []ReplicationDeadLetter {
	letters := make([]ReplicationDeadLetter, 3)
	for i := range letters {
		stamp := time.Unix(1700000000, int64(i)).UTC()
		letters[i] = ReplicationDeadLetter{
			ID: uint64(i + 1), Command: "SETSTR", FailedAt: &stamp, Attempts: 2,
			Targets: []ReplicationTargetResult{{Node: "a", CircuitOpenUntil: &stamp}, {Node: "b"}, {Node: "c"}},
		}
	}
	return letters
}

func TestReplicationOutboxDeadLetterOwnership(t *testing.T) {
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
			if err := store.putJob(replicationJob{id: 17}); err != nil {
				t.Fatal(err)
			}
			for _, input := range [][]ReplicationDeadLetter{nil, {}, outboxDeadLetterFixture()} {
				want := cloneReplicationDeadLetters(input)
				if err := store.setDeadLetters(3, input); err != nil {
					t.Fatal(err)
				}
				if store.levelDB {
					var expected []byte
					if kind == "json" {
						expected, err = json.Marshal(want)
					} else {
						expected, err = marshalReplicationOutboxDeadLettersBinary(want)
						if want == nil {
							want = []ReplicationDeadLetter{}
						}
					}
					if err != nil {
						t.Fatal(err)
					}
					raw, err := store.db.Get(replicationOutboxLevelDBDeadLettersKey, nil)
					if err != nil || !bytes.Equal(raw, expected) {
						t.Fatalf("stored bytes differ: %v", err)
					}
				}
				for range 2 {
					if len(input) > 0 {
						*input[0].FailedAt = time.Time{}
						input[0].Targets[0].Node = "changed"
						*input[0].Targets[0].CircuitOpenUntil = time.Time{}
					}
					seq, got := store.deadLetters()
					if seq != 3 || !reflect.DeepEqual(got, want) || cap(got) != len(got) {
						t.Fatal("dead-letter contents, sequence or capacity changed")
					}
					for _, letter := range got {
						if cap(letter.Targets) != len(letter.Targets) {
							t.Fatal("spare target capacity")
						}
					}
					r := &HTTPReplicator{outbox: store}
					if id := r.restoreAsyncOutbox(); id != 17 || r.deadSeq != 3 || !reflect.DeepEqual(r.deadLetters, want) {
						t.Fatal("restore changed job ID, sequence or dead letters")
					}
					if len(r.deadLetters) > 0 {
						r.deadLetters[0].Command = "edited"
						*r.deadLetters[0].FailedAt = time.Time{}
						r.deadLetters[0].Targets[0].Node = "edited"
						*r.deadLetters[0].Targets[0].CircuitOpenUntil = time.Time{}
						if !reflect.DeepEqual(got, want) {
							t.Fatal("restore mutated a prior read")
						}
					}
					input = got
				}
			}
			if store.levelDB {
				for _, bad := range [][]byte{[]byte("["), replicationOutboxBinaryDeadLettersMagic} {
					if err := store.db.Put(replicationOutboxLevelDBDeadLettersKey, bad, nil); err != nil {
						t.Fatal(err)
					}
					if seq, got := store.deadLetters(); seq != 3 || got != nil {
						t.Fatal("malformed data must retain the sequence and return nil")
					}
				}
			}
		})
	}
}
