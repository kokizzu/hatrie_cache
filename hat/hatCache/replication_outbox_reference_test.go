package hatCache

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func newOutboxReferenceJournal(t *testing.T) *CommandJournal {
	t.Helper()
	journal, err := OpenCommandJournal(filepath.Join(t.TempDir(), "commands.journal"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { journal.Close() })
	for _, id := range []uint64{17, 300} {
		record := newReplicationOutboxJob(replicationOutboxBenchmarkJob(id, 32))
		request := CacheCommandRequest{Command: "SETSTR", Key: record.Result.Key, Value: "value"}
		journal.mu.Lock()
		_, _, err := journal.writeWithOutboxWithoutSyncLocked(request, &record)
		journal.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
	}
	return journal
}

func legacyOutboxWriter(record replicationOutboxJob) ([]byte, error) {
	result, err := json.Marshal(record.Result)
	if err != nil {
		return nil, err
	}
	if record.JournalSequence != 0 && len(record.Tasks) == 0 {
		return marshalReplicationOutboxReferenceBinary(record.ID, record.JournalSequence), nil
	}
	writer := newBinaryFieldWriter(replicationOutboxBinaryJobMagic, len(result)+128)
	writer.writeUvarint(record.ID)
	writer.writeUvarint(record.JournalSequence)
	writer.writeBool(false)
	writer.writeBytes(result)
	writer.writeBool(!record.EnqueuedAt.IsZero())
	if !record.EnqueuedAt.IsZero() {
		writer.writeVarint(record.EnqueuedAt.UnixNano())
	}
	writer.writeUvarint(uint64(len(record.Tasks)))
	for _, task := range record.Tasks {
		writer.writeString(task.Target.ID)
		writer.writeString(task.Target.Address)
		writer.writeString(task.Target.GRPCAddress)
		writer.writeString(task.Target.Role)
		if err := appendReplicationOutboxCommand(&writer, task.Payload); err != nil {
			return nil, err
		}
	}
	return writer.bytes(), nil
}

func TestCommandJournalMixedOutboxWork(t *testing.T) {
	record := replicationOutboxJob{ID: 7, JournalSequence: 5, Tasks: make([]replicationOutboxTask, 64)}
	for i := range record.Tasks {
		record.Tasks[i].Payload = CacheCommandRequest{Command: "PUTMAP", Pairs: Map{"field": "value"}}
	}
	record.Tasks[63].Payload.Pairs["field"] = 123
	raw, err := marshalCommandJournalEntryBinary(commandJournalEntry{Sequence: 5, Request: CacheCommandRequest{Command: "SETSTR", Key: "key", Value: "value"}, Outbox: &record})
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeCommandJournalEntryBinary(raw)
	if err != nil || got.Outbox == nil || len(got.Outbox.Tasks) != 64 {
		t.Fatalf("mixed decode: %v", err)
	}
	for i, task := range got.Outbox.Tasks {
		if i < 63 && task.Payload.Pairs["field"] != "value" {
			t.Fatalf("wrong compact task %d", i)
		}
	}
	value, err := json.Marshal(got.Outbox.Tasks[63].Payload.Pairs["field"])
	if err != nil || string(value) != "123" {
		t.Fatal("lost numeric value")
	}
}

func TestCommandJournalMixedOutboxParity(t *testing.T) {
	for _, dynamic := range []CacheCommandRequest{
		{Values: Slice{true, "value"}},
		{Batch: []CacheCommandRequest{{Command: "GET", Key: "nested"}}},
		{Pairs: Map{"count": 17}, BinaryValue: []byte("binary")},
		{Pairs: Map{"invalid": make(chan int)}},
	} {
		for index := range 3 {
			record := replicationOutboxJob{ID: 1, Tasks: make([]replicationOutboxTask, 3)}
			for i := range record.Tasks {
				record.Tasks[i].Payload = CacheCommandRequest{Command: "PUTMAP", Pairs: Map{"key": "value"}}
			}
			record.Tasks[index].Payload = dynamic
			want, wantErr := legacyOutboxWriter(record)
			got, err := marshalReplicationOutboxJobBinary(record)
			if !bytes.Equal(got, want) || (err == nil) != (wantErr == nil) || err != nil && err.Error() != wantErr.Error() {
				t.Fatalf("task %d standalone mismatch: %v vs %v", index, err, wantErr)
			}
			entry := commandJournalEntry{Sequence: 7, Outbox: &record}
			want, wantErr = marshalCommandJournalEntryBinaryBufferedForTest(nil, entry)
			got, err = marshalCommandJournalEntryBinary(entry)
			if !bytes.Equal(got, want) || (err == nil) != (wantErr == nil) || err != nil && err.Error() != wantErr.Error() {
				t.Fatalf("task %d journal mismatch: %v vs %v", index, err, wantErr)
			}
		}
	}
}

func TestCommandJournalDirectOutboxParity(t *testing.T) {
	for _, pairs := range []Map{nil, {"one": "value"}, {"json": 7}, {"bad": make(chan int)}} {
		record := newReplicationOutboxJob(replicationOutboxBenchmarkJob(42, 4096))
		record.Tasks[0].Payload.Pairs = pairs
		for _, outbox := range []*replicationOutboxJob{nil, {ID: 5, JournalSequence: 9}, &record} {
			entry := commandJournalEntry{Sequence: 300, Request: CacheCommandRequest{Command: "SETSTR", Key: "k"},
				IdempotencyFingerprint: []byte("fingerprint"), Outbox: outbox}
			want, wantErr := marshalCommandJournalEntryBinaryBufferedForTest(nil, entry)
			got, err := marshalCommandJournalEntryBinary(entry)
			if !bytes.Equal(got, want) || (err == nil) != (wantErr == nil) || err != nil && err.Error() != wantErr.Error() {
				t.Fatalf("framed length %d vs %d, errors %v vs %v", len(got), len(want), err, wantErr)
			}
			if err != nil {
				continue
			}
			payload, err := marshalCommandJournalEntryBinaryPayload(entry)
			if err != nil || !bytes.Equal(payload, want[len(want)-len(payload):]) {
				t.Fatal("wrong payload")
			}
			for _, spare := range []int{0, len(want) - 1, len(want)} {
				dst := make([]byte, 3, 3+spare)
				copy(dst, "pre")
				appended, err := appendCommandJournalEntryBinary(dst, entry)
				if err != nil || string(appended[:3]) != "pre" || !bytes.Equal(appended[3:], want) ||
					spare == len(want) && &appended[0] != &dst[0] {
					t.Fatalf("append with %d spare bytes: %v", spare, err)
				}
			}
		}
	}
}

func TestCommandJournalDirectOutboxBatch(t *testing.T) {
	record := newReplicationOutboxJob(replicationOutboxBenchmarkJob(5, 4096))
	record.Tasks[0].Payload.Pairs = nil
	entry := commandJournalEntry{Sequence: 1, Outbox: &record}
	frame, err := marshalCommandJournalEntryBinaryBufferedForTest(nil, entry)
	if err != nil {
		t.Fatal(err)
	}
	var data []byte
	growths := 0
	for range 32 {
		oldCap := cap(data)
		data, err = appendCommandJournalEntryBinary(data, entry)
		if err != nil {
			t.Fatal(err)
		}
		if cap(data) != oldCap {
			growths++
		}
	}
	if growths >= 32 || !bytes.Equal(data, bytes.Repeat(frame, 32)) {
		t.Fatalf("batch growths %d, bytes %d", growths, len(data))
	}
}

func TestCommandJournalDirectOutboxOverlap(t *testing.T) {
	record := newReplicationOutboxJob(replicationOutboxBenchmarkJob(5, 4096))
	record.Tasks[0].Payload.Pairs = nil
	entry := commandJournalEntry{Sequence: 1, Outbox: &record}
	want, err := marshalCommandJournalEntryBinaryBufferedForTest(nil, entry)
	if err != nil {
		t.Fatal(err)
	}
	dst := make([]byte, len(want))
	copy(dst, record.Tasks[0].Payload.BinaryValue)
	record.Tasks[0].Payload.BinaryValue = dst[:4096]
	got, err := appendCommandJournalEntryBinary(dst[:0], entry)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatal("append overwrote an aliased outbox payload before encoding")
	}
}

func TestReplicationOutboxWriterSize(t *testing.T) {
	record := newReplicationOutboxJob(replicationOutboxBenchmarkJob(300, 4096))
	if size, _ := outboxJobBinarySize(&record, int(^uint(0)>>1)); size != 0 {
		t.Fatal("size overflow accepted")
	}
	for _, n := range []int{1, 4, 8} {
		for len(record.Tasks) < n {
			record.Tasks = append(record.Tasks, record.Tasks[0])
		}
		raw, err := marshalReplicationOutboxJobBinary(record)
		if err != nil || cap(raw) != len(raw) {
			t.Fatalf("tasks %d: length %d capacity %d error %v", n, len(raw), cap(raw), err)
		}
		decoded, err := unmarshalReplicationOutboxJob(raw)
		if err != nil || len(decoded.Tasks) != n {
			t.Fatalf("decode %d: %v", n, err)
		}
		for i := range decoded.Tasks {
			if !reflect.DeepEqual(decoded.Tasks[i].Payload, record.Tasks[i].Payload) {
				t.Fatalf("task %d changed", i)
			}
		}
	}
}

func TestReplicationOutboxWriterParity(t *testing.T) {
	priority := int64(-1 << 63)
	for _, size := range []int{0, 127, 128, 4096, 16384} {
		record := newReplicationOutboxJob(replicationOutboxBenchmarkJob(300, size))
		record.JournalSequence = ^uint64(0)
		p := &record.Tasks[0].Payload
		p.Priority, p.TTLSeconds, p.UnixSeconds = &priority, &priority, &priority
		for _, pairs := range []Map{nil, {"one": "value"}, {"json": 123}, {"bad": make(chan int)}} {
			p.Pairs = pairs
			want, wantErr := legacyOutboxWriter(record)
			got, err := marshalReplicationOutboxJobBinary(record)
			if !bytes.Equal(got, want) || (err == nil) != (wantErr == nil) || err != nil && err.Error() != wantErr.Error() {
				t.Fatalf("size %d errors %v and %v, bytes %d and %d", size, wantErr, err, len(want), len(got))
			}
		}
	}
}

func TestReplicationOutboxDecodeFormats(t *testing.T) {
	for _, id := range []uint64{0, 127, 128, ^uint64(0)} {
		raw := marshalReplicationOutboxReferenceBinary(id, ^uint64(0))
		got, err := unmarshalReplicationOutboxJob(raw)
		clear(raw)
		if err != nil || !reflect.DeepEqual(got, replicationOutboxJob{ID: id, JournalSequence: ^uint64(0)}) {
			t.Fatalf("compact ID %d: %+v, %v", id, got, err)
		}
	}
	for _, version := range []int{0, 1, 2} {
		var raw []byte
		want := uint64(8)
		if version == 0 {
			raw = []byte(`{"id":7,"journal_sequence":8,"result":{"key":"owned"}}`)
		} else {
			magic := replicationOutboxBinaryJobMagic
			if version == 1 {
				magic = replicationOutboxBinaryJobMagicV1
				want = 0
			}
			writer := newBinaryFieldWriter(magic, 64)
			writer.writeUvarint(7)
			if version == 2 {
				writer.writeUvarint(want)
				writer.writeBool(false)
			}
			writer.writeBytes([]byte(`{"key":"owned"}`))
			writer.writeBool(false)
			writer.writeUvarint(0)
			raw = writer.bytes()
		}
		got, err := unmarshalReplicationOutboxJob(raw)
		clear(raw)
		if err != nil || got.ID != 7 || got.JournalSequence != want || got.Result.Key != "owned" || (got.Tasks == nil) != (version == 0) {
			t.Fatalf("format %d: %+v, %v", version, got, err)
		}
	}
	valid := marshalReplicationOutboxReferenceBinary(1, 2)
	invalid := bytes.Clone(valid)
	invalid[len(invalid)-1] = 2
	for _, tc := range []struct {
		raw  []byte
		want string
	}{
		{valid[:len(valid)-1], "unexpected EOF"},
		{invalid, "hatriecache: invalid binary boolean"},
		{marshalReplicationOutboxReferenceBinary(1, 0), "hatriecache: invalid replication outbox journal reference"},
		{append(valid, 0), "hatriecache: invalid replication outbox journal reference"},
	} {
		got, err := unmarshalReplicationOutboxJob(tc.raw)
		if err == nil || err.Error() != tc.want || !reflect.DeepEqual(got, replicationOutboxJob{}) {
			t.Fatalf("malformed reference: %+v, %v", got, err)
		}
	}
}

func TestReplicationOutboxResolveReferences(t *testing.T) {
	journal := newOutboxReferenceJournal(t)
	first, second := replicationOutboxBenchmarkJob(17, 32), replicationOutboxBenchmarkJob(300, 32)
	// Sequence 3 has no outbox. It must not block a later matching reference.
	record := newReplicationOutboxJob(second)
	for _, outbox := range []*replicationOutboxJob{nil, &record} {
		journal.mu.Lock()
		_, _, err := journal.writeWithOutboxWithoutSyncLocked(CacheCommandRequest{Command: "SETSTR", Key: "gap", Value: "v"}, outbox)
		journal.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name string
		seqs []uint64
	}{
		{"unique", []uint64{1, 2}},
		{"gap", []uint64{2, 3, 3, 4}},
		{"mixed", []uint64{0, 1, 0, 1, 2, 2, 9}},
		{"unordered", []uint64{2, 1, 2, 0, 9, 1}},
		{"missing", []uint64{3, 3, ^uint64(0)}},
		{"full", []uint64{0, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var jobs, want []replicationJob
			for i, seq := range tc.seqs {
				job := replicationJob{id: uint64(100 + i), journalSeq: seq}
				if seq == 0 && i != 0 {
					job = replicationOutboxBenchmarkJob(job.id, 64)
					job.journalSeq = 1 // Already populated, even if the sequence matches.
				}
				jobs = append(jobs, job)
				expected := job
				switch seq {
				case 1:
					expected = first
				case 2, 4:
					expected = second
				}
				expected.id, expected.journalSeq = job.id, job.journalSeq
				want = append(want, expected)
			}
			got := resolveJournalReplicationJobs(journal, jobs)
			if !reflect.DeepEqual(got, want) || &got[0] != &jobs[0] {
				t.Fatal("resolution changed order, identity, or payload")
			}
		})
	}
}

func outboxNestedJob() replicationJob {
	job := replicationOutboxBenchmarkJob(300, 4096)
	stamp := job.enqueuedAt
	job.result.StartedAt = &stamp
	job.result.Targets = []ReplicationTargetResult{{Node: "a", CircuitOpenUntil: &stamp}}
	job.result.CircuitBreakers = []ReplicationCircuitBreakerTarget{{Node: "a", OpenedAt: &stamp}}
	job.result.DeadLetters = outboxDeadLetterFixture()
	job.result.Queue = &ReplicationQueueStats{
		OldestQueuedTargets: []string{"a"},
		DroppedByTarget:     map[string]uint64{"a": 2},
	}
	return job
}

func TestReplicationOutboxStoredResultOwnership(t *testing.T) {
	for _, kind := range []string{"json", "binary", "snapshot"} {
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
			job := outboxNestedJob()
			// Compact commands iterate the map directly. Fix its order for byte parity.
			job.tasks[0].payload.Pairs = Map{"field": "value"}
			want := newReplicationOutboxJob(job)
			if err := store.putJob(job); err != nil {
				t.Fatal(err)
			}
			job.result.Queue.DroppedByTarget["a"]++
			job.result.Queue.OldestQueuedTargets[0] = "changed"
			job.result.Targets[0].Node = "changed"
			job.result.CircuitBreakers[0].Node = "changed"
			job.result.DeadLetters[0].Targets[0].Node = "changed"
			*job.result.StartedAt = time.Time{}
			if kind == "snapshot" {
				if !reflect.DeepEqual(store.snapshot.Jobs[0], want) {
					t.Fatal("snapshot retained caller result")
				}
				return
			}
			before, err := store.marshalJob(want)
			if err != nil {
				t.Fatal(err)
			}
			bad := outboxNestedJob()
			*bad.result.StartedAt = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
			_, wantErr := store.marshalJob(newReplicationOutboxJob(bad))
			if err := store.putJob(bad); err == nil || !reflect.DeepEqual(err, wantErr) {
				t.Fatalf("invalid result error %v, want %v", err, wantErr)
			}
			got, err := store.db.Get(replicationOutboxLevelDBJobKey(job.id), nil)
			if err != nil || !bytes.Equal(got, before) {
				t.Fatalf("stored bytes changed: %v", err)
			}
		})
	}
}

func TestReplicationOutboxJournalHandoff(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		for _, mode := range []string{"single", "batch", "spare", "rollback"} {
			t.Run(string(format)+"/"+mode, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "commands.journal")
				j, err := OpenCommandJournalWithOptions(path, CommandJournalOptions{Format: format, GroupCommitMaxBatch: 1})
				if err != nil {
					t.Fatal(err)
				}
				defer j.Close()
				job := outboxNestedJob()
				job.tasks[0].payload.Pairs = Map{"field": "value"}
				job.tasks[0].payloadBytes = 99
				r := &HTTPReplicator{queue: make(chan replicationJob, 1)}
				req := CacheCommandRequest{Command: "SETSTR", Key: "k", Value: "v"}
				e := publicCommandBatchEffects{journal: j, replicator: r, batch: mode == "batch",
					journalRequests: []CacheCommandRequest{req}, journalIdempotency: []int{-1}}
				if mode == "spare" {
					e.planned.tasks = make([]replicationTask, 0, 8)
				}
				e.planned.add(job.result, job.tasks)
				if mode == "rollback" {
					e.journalRequests = append(e.journalRequests, req)
					e.journalIdempotency = append(e.journalIdempotency, -1)
					*job.result.StartedAt = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
				}
				j.mu.Lock()
				err = e.appendDeferredJournalLocked()
				j.mu.Unlock()
				raw, readErr := os.ReadFile(path)
				if readErr != nil {
					t.Fatal(readErr)
				}
				if mode == "rollback" {
					if err == nil || len(raw) != 0 || e.journalJob.journalSeq != 0 || len(e.planned.tasks) != 1 {
						t.Fatalf("failed append left bytes or consumed plan: %v", err)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				if e.batch {
					job.result = ReplicationResult{Command: "BATCH", Entries: 1}
					if len(e.planned.tasks) != 1 || e.planned.tasks[0].payloadBytes != 99 {
						t.Fatal("quorum plan changed")
					}
				}
				job.id, job.journalSeq, job.enqueuedAt = 1, 1, e.journalJob.enqueuedAt
				record := newReplicationOutboxJob(job)
				want, err := marshalCommandJournalEntry(commandJournalEntry{Version: commandJournalVersion, Sequence: 1, Request: req, Outbox: &record}, format)
				if err != nil || !bytes.Equal(raw, want) {
					t.Fatalf("journal bytes changed: %v", err)
				}
				e.planned.last.Targets[0].Node = "changed"
				e.planned.last.Queue.DroppedByTarget["a"]++
				job.tasks[0].target.ID = "changed"
				if !reflect.DeepEqual(e.journalJob, record.replicationJob()) || cap(e.journalJob.tasks) != 1 {
					t.Fatal("handoff changed or aliased the plan")
				}
				seen := 0
				err = j.visitOutboxJobsAfter(0, func(replayed replicationOutboxJob) error {
					seen++
					if replayed.ID != 1 || replayed.JournalSequence != 1 || !reflect.DeepEqual(replayed.Result, record.Result) {
						t.Fatal("replayed different result")
					}
					return nil
				})
				if err != nil || seen != 1 {
					t.Fatalf("replayed %d records: %v", seen, err)
				}
				r.enqueueReplicationJob(e.journalJob)
				select {
				case queued := <-r.queue:
					if queued.journalSeq != 1 || !reflect.DeepEqual(queued.tasks, e.journalJob.tasks) {
						t.Fatal("queue delivery changed")
					}
				default:
					t.Fatal("missing queued job")
				}
			})
		}
	}
}

func TestReplicationOutboxJSONDecodeParity(t *testing.T) {
	check := func(data []byte) {
		t.Helper()
		var want replicationOutboxJob
		err := json.Unmarshal(data, &want)
		if err != nil {
			want = replicationOutboxJob{}
		}
		got, gotErr := unmarshalReplicationOutboxJob(data)
		if !reflect.DeepEqual(got, want) || !reflect.DeepEqual(gotErr, err) {
			t.Fatalf("decode mismatch for %q: %+v, %v vs %+v, %v", data, got, gotErr, want, err)
		}
	}
	for _, id := range []uint64{0, 1, 300, 1 << 63, ^uint64(0)} {
		for _, seq := range []uint64{0, 1, 128, ^uint64(0)} {
			data, err := json.Marshal(replicationOutboxJob{ID: id, JournalSequence: seq})
			if err != nil {
				t.Fatal(err)
			}
			check(data)
		}
	}
	data, err := json.Marshal(replicationOutboxJob{ID: 300, JournalSequence: 128})
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", "00", "01", "-1", "+1", "1.0", "1e2", "null", " 1", "18446744073709551616", "999999999999999999999"} {
		for _, field := range []string{"300", "128"} {
			check(bytes.Replace(data, []byte(field), []byte(bad), 1))
		}
	}
	for i := range data {
		check(data[:i])
		mutated := bytes.Clone(data)
		mutated[i] ^= 1
		check(mutated)
	}
	check(append(bytes.Clone(data), ' '))
	check(append(bytes.Clone(data), 'x'))
	check([]byte(`{"journal_sequence":2,"id":1}`))
	check([]byte(`{"id":3,"id":7,"journal_sequence":2,"tasks":[]}`))
	check(bytes.Replace(data, []byte(`"health":""`), []byte(`"health":"ok"`), 1))
}

func TestReplicationOutboxJobEncodingParity(t *testing.T) {
	for _, codec := range []ReplicationOutboxCodec{ReplicationOutboxCodecJSON, ReplicationOutboxCodecBinary} {
		store := &ReplicationOutboxStore{codec: codec}
		control := marshalReplicationOutboxJobBinary
		if codec == ReplicationOutboxCodecJSON {
			control = func(r replicationOutboxJob) ([]byte, error) { return json.Marshal(r) }
		}
		for _, id := range []uint64{0, 1, 9, 10, 300, 1 << 63, ^uint64(0)} {
			for _, seq := range []uint64{0, 1, 10, 127, 128, ^uint64(0)} {
				want, err := control(replicationOutboxJob{ID: id, JournalSequence: seq})
				if err != nil {
					t.Fatal(err)
				}
				for range 2 {
					got, err := store.marshalReference(id, seq)
					if err != nil || !bytes.Equal(got, want) || cap(got) > cap(want) {
						t.Fatalf("%s reference %d/%d: bytes or capacity changed adversely, %v", codec, id, seq, err)
					}
					clear(got)
				}
			}
		}
		record := newReplicationOutboxJob(replicationOutboxBenchmarkJob(300, 4096))
		for _, value := range []any{"<escaped>&", make(chan int)} {
			record.Tasks[0].Payload.Pairs = Map{"field": value}
			want, wantErr := control(record)
			got, err := store.marshalJob(record)
			if !bytes.Equal(got, want) || (err == nil) != (wantErr == nil) ||
				(err != nil && (got != nil || err.Error() != wantErr.Error())) {
				t.Fatalf("%s full record mismatch: %v vs %v", codec, err, wantErr)
			}
		}
	}
}

func TestReplicationOutboxAttachJournal(t *testing.T) {
	journal := newOutboxReferenceJournal(t)
	for _, codec := range []ReplicationOutboxCodec{ReplicationOutboxCodecBinary, ReplicationOutboxCodecJSON} {
		t.Run(string(codec), func(t *testing.T) {
			store, err := OpenLevelDBReplicationOutboxWithOptions(t.TempDir(), ReplicationOutboxOptions{Codec: codec})
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			if err := store.putJob(replicationOutboxBenchmarkJob(17, 64)); err != nil {
				t.Fatal(err)
			}
			read := func(id uint64) []byte {
				t.Helper()
				data, err := store.db.Get(replicationOutboxLevelDBJobKey(id), nil)
				if err != nil {
					t.Fatal(err)
				}
				return data
			}
			existing := read(17)
			zero, err := store.marshalReference(300, 0)
			if err != nil {
				t.Fatal(err)
			}
			full, err := store.marshalJob(replicationOutboxJob{ID: 300})
			if err != nil || !bytes.Equal(zero, full) {
				t.Fatalf("zero sequence must retain full encoding: %v", err)
			}
			want, err := store.marshalJob(replicationOutboxJob{ID: 300, JournalSequence: 2})
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if err := store.AttachJournal(journal); err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(read(17), existing) || !bytes.Equal(read(300), want) {
					t.Fatal("reconciliation replaced an existing job or wrote different reference bytes")
				}
			}
		})
	}
}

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
