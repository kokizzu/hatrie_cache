package hatCache

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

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
