package hatCache

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"time"

	"hatrie_cache/hat/hatReplication"

	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/opt"
	"github.com/syndtr/goleveldb/leveldb/util"
)

type ReplicationOutboxStore struct {
	mu                sync.Mutex
	path              string
	snapshot          replicationOutboxSnapshot
	db                *leveldb.DB
	levelDB           bool
	snapshotOrdered   bool
	codec             ReplicationOutboxCodec
	batchWindow       time.Duration
	writeLeader       bool
	writePending      []*replicationOutboxWriteRequest
	writeCond         *sync.Cond
	closing           bool
	levelDBSyncWrites uint64
	journal           *CommandJournal
}

type ReplicationOutboxCodec = hatReplication.OutboxCodec

const (
	ReplicationOutboxCodecBinary = hatReplication.OutboxCodecBinary
	ReplicationOutboxCodecJSON   = hatReplication.OutboxCodecJSON
)

const DefaultReplicationOutboxBatchWindow = time.Millisecond

type ReplicationOutboxOptions struct {
	Codec       ReplicationOutboxCodec
	BatchWindow time.Duration
}

type replicationOutboxWriteRequest struct {
	puts    []replicationOutboxKeyValue
	deletes [][]byte
	done    chan error
}

type replicationOutboxKeyValue struct {
	key   []byte
	value []byte
}

var errReplicationOutboxClosed = errors.New("hatriecache: replication outbox is closed")

var (
	replicationOutboxLevelDBJobPrefix      = []byte("job:")
	replicationOutboxLevelDBDeadSeqKey     = []byte("meta:dead-seq")
	replicationOutboxLevelDBDeadLettersKey = []byte("meta:dead-letters")
	replicationOutboxLevelDBJournalAckKey  = []byte("meta:journal-ack")
)

type replicationOutboxSnapshot struct {
	Jobs        []replicationOutboxJob  `json:"jobs,omitempty"`
	DeadSeq     uint64                  `json:"dead_seq,omitempty"`
	DeadLetters []ReplicationDeadLetter `json:"dead_letters,omitempty"`
}

type replicationOutboxJob struct {
	ID              uint64                  `json:"id"`
	JournalSequence uint64                  `json:"journal_sequence,omitempty"`
	Result          ReplicationResult       `json:"result"`
	Tasks           []replicationOutboxTask `json:"tasks"`
	EnqueuedAt      time.Time               `json:"enqueued_at"`
}

type replicationOutboxTask struct {
	Target      TopologyNode        `json:"target"`
	Payload     CacheCommandRequest `json:"payload"`
	BinaryValue []byte              `json:"binary_value,omitempty"`
}

func OpenReplicationOutbox(path string) (*ReplicationOutboxStore, error) {
	if path == "" {
		return nil, errors.New("hatriecache: replication outbox path is required")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	store := &ReplicationOutboxStore{path: path}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return store, nil
	}
	if err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return store, nil
	}
	if err := json.Unmarshal(data, &store.snapshot); err != nil {
		return nil, err
	}
	return store, nil
}

func OpenLevelDBReplicationOutbox(path string) (*ReplicationOutboxStore, error) {
	return OpenLevelDBReplicationOutboxWithOptions(path, ReplicationOutboxOptions{
		Codec:       ReplicationOutboxCodecBinary,
		BatchWindow: DefaultReplicationOutboxBatchWindow,
	})
}

func OpenLevelDBReplicationOutboxWithOptions(path string, options ReplicationOutboxOptions) (*ReplicationOutboxStore, error) {
	if path == "" {
		return nil, errors.New("hatriecache: replication outbox path is required")
	}
	codec, err := ParseReplicationOutboxCodec(string(options.Codec))
	if err != nil {
		return nil, err
	}
	if options.BatchWindow < 0 {
		return nil, errors.New("hatriecache: replication outbox batch window cannot be negative")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	db, err := leveldb.OpenFile(path, &opt.Options{
		Compression: opt.SnappyCompression,
		Filter:      newPersistentStoreLevelDBFilter(),
	})
	if err != nil {
		return nil, err
	}
	store := &ReplicationOutboxStore{
		path:        path,
		db:          db,
		levelDB:     true,
		codec:       codec,
		batchWindow: options.BatchWindow,
	}
	store.writeCond = sync.NewCond(&store.mu)
	return store, nil
}

func ParseReplicationOutboxCodec(value string) (ReplicationOutboxCodec, error) {
	return hatReplication.ParseOutboxCodec(value)
}

// AttachJournal enables compact outbox references backed by exact replication
// envelopes in command journal records. Existing full outbox jobs remain valid.
func (store *ReplicationOutboxStore) AttachJournal(journal *CommandJournal) error {
	if store == nil || journal == nil {
		return nil
	}
	store.mu.Lock()
	if !store.levelDB || store.db == nil || store.closing {
		store.mu.Unlock()
		return nil
	}
	store.journal = journal
	acknowledged := uint64(0)
	if data, err := store.db.Get(replicationOutboxLevelDBJournalAckKey, nil); err == nil {
		acknowledged, _ = unmarshalReplicationOutboxDeadSeq(data)
	}
	store.mu.Unlock()

	journal.setOutboxAcknowledgedThrough(acknowledged)
	const reconcileBatchSize = 512
	batch := new(leveldb.Batch)
	pending := 0
	flush := func() error {
		if pending == 0 {
			return nil
		}
		store.mu.Lock()
		defer store.mu.Unlock()
		if store.db == nil || store.closing {
			return errReplicationOutboxClosed
		}
		if err := store.db.Write(batch, nil); err != nil {
			return err
		}
		batch.Reset()
		pending = 0
		return nil
	}
	err := journal.visitOutboxJobsAfter(acknowledged, func(record replicationOutboxJob) error {
		key := replicationOutboxLevelDBJobKey(record.ID)
		store.mu.Lock()
		exists, err := store.db.Has(key, nil)
		store.mu.Unlock()
		if err != nil || exists {
			return err
		}
		data, err := store.marshalReference(record.ID, record.JournalSequence)
		if err != nil {
			return err
		}
		batch.Put(key, data)
		pending++
		if pending == reconcileBatchSize {
			return flush()
		}
		return nil
	})
	if err != nil {
		return err
	}
	return flush()
}

func (store *ReplicationOutboxStore) Close() error {
	if store == nil {
		return nil
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if !store.levelDB || store.db == nil {
		return nil
	}
	store.closing = true
	for store.writeLeader {
		store.writeCond.Wait()
	}
	db := store.db
	store.db = nil
	return db.Close()
}

func (store *ReplicationOutboxStore) jobs() []replicationJob {
	if store == nil {
		return nil
	}
	store.mu.Lock()
	var jobs []replicationJob
	if store.levelDB {
		jobs = store.levelDBJobsLocked()
	} else {
		jobs = make([]replicationJob, 0, len(store.snapshot.Jobs))
		for _, record := range store.snapshot.Jobs {
			jobs = append(jobs, record.replicationJob())
		}
	}
	journal := store.journal
	store.mu.Unlock()
	return resolveJournalReplicationJobs(journal, jobs)
}

func (store *ReplicationOutboxStore) maxJobID() uint64 {
	if store == nil {
		return 0
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.levelDB {
		return store.levelDBMaxJobIDLocked()
	}
	// Verify order during restore's existing maximum scan. Older files
	// and concurrent reservations can have IDs in insertion order only.
	store.snapshotOrdered = true
	var maxID uint64
	for i := range store.snapshot.Jobs {
		id := store.snapshot.Jobs[i].ID
		if id < maxID {
			store.snapshotOrdered = false
		} else {
			maxID = id
		}
	}
	return maxID
}

func (store *ReplicationOutboxStore) jobPage(afterID uint64, limit int) ([]replicationJob, uint64, bool) {
	if store == nil || limit <= 0 {
		return nil, afterID, false
	}
	store.mu.Lock()
	if store.levelDB {
		jobs, cursor, hasMore := store.levelDBJobPageLocked(afterID, limit)
		journal := store.journal
		store.mu.Unlock()
		return resolveJournalReplicationJobs(journal, jobs), cursor, hasMore
	}
	records := store.snapshot.Jobs
	if store.snapshotOrdered && len(records) > 0 && records[0].ID <= afterID {
		start := sort.Search(len(records), func(i int) bool {
			return records[i].ID > afterID
		})
		records = records[start:]
	}
	jobs := make([]replicationJob, 0, min(limit, len(records)))
	cursor := afterID
	hasMore := false
	for i := range records {
		record := &records[i]
		if record.ID <= afterID {
			continue
		}
		if len(jobs) == limit {
			hasMore = true
			break
		}
		jobs = append(jobs, record.replicationJob())
		cursor = record.ID
	}
	journal := store.journal
	store.mu.Unlock()
	return resolveJournalReplicationJobs(journal, jobs), cursor, hasMore
}

func (store *ReplicationOutboxStore) deadLetters() (uint64, []ReplicationDeadLetter) {
	if store == nil {
		return 0, nil
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.levelDB {
		return store.levelDBDeadLettersLocked()
	}
	return store.snapshot.DeadSeq, cloneReplicationDeadLetters(store.snapshot.DeadLetters)
}

// snapshotJobIndexLocked preserves first-match semantics for duplicate IDs.
// Ordered snapshots normally append at the tail and complete at the head.
func (store *ReplicationOutboxStore) snapshotJobIndexLocked(id uint64) int {
	jobs := store.snapshot.Jobs
	if !store.snapshotOrdered {
		for i := range jobs {
			if jobs[i].ID == id {
				return i
			}
		}
		return -1
	}
	if len(jobs) == 0 {
		return -1
	}
	if jobs[0].ID == id {
		return 0
	}
	if id > jobs[len(jobs)-1].ID {
		return -1
	}
	i := sort.Search(len(jobs), func(i int) bool {
		return jobs[i].ID >= id
	})
	if i < len(jobs) && jobs[i].ID == id {
		return i
	}
	return -1
}

func (store *ReplicationOutboxStore) putJob(job replicationJob) error {
	if store == nil || job.id == 0 {
		return nil
	}
	if store.levelDB && job.journalSeq != 0 && store.journal != nil {
		data, err := store.marshalReference(job.id, job.journalSeq)
		if err != nil {
			return err
		}
		return store.writeLevelDBReference(replicationOutboxLevelDBJobKey(job.id), data)
	}
	if store.levelDB {
		// Only the encoded bytes enter the write queue.
		record := outboxJobForEncoding(job)
		data, err := store.marshalJob(record)
		if err != nil {
			return err
		}
		if record.JournalSequence != 0 && len(record.Tasks) == 0 {
			return store.writeLevelDBReference(replicationOutboxLevelDBJobKey(job.id), data)
		}
		return store.writeLevelDB(replicationOutboxWriteRequest{
			puts: []replicationOutboxKeyValue{{key: replicationOutboxLevelDBJobKey(job.id), value: data}},
		})
	}
	record := newReplicationOutboxJob(job)
	store.mu.Lock()
	defer store.mu.Unlock()
	if idx := store.snapshotJobIndexLocked(job.id); idx >= 0 {
		store.snapshot.Jobs[idx] = record
		return store.saveLocked()
	}
	// Replacement and deletion preserve order. Only an append can break it.
	if n := len(store.snapshot.Jobs); n == 0 {
		store.snapshotOrdered = true
	} else if record.ID < store.snapshot.Jobs[n-1].ID {
		store.snapshotOrdered = false
	}
	store.snapshot.Jobs = append(store.snapshot.Jobs, record)
	return store.saveLocked()
}

func (store *ReplicationOutboxStore) deleteJob(id uint64) error {
	return store.completeJob(id, 0, nil, false)
}

func (store *ReplicationOutboxStore) completeJob(id uint64, deadSeq uint64, deadLetters []ReplicationDeadLetter, updateDeadLetters bool) error {
	return store.completeJournalJob(id, 0, deadSeq, deadLetters, updateDeadLetters)
}

func (store *ReplicationOutboxStore) completeJournalJob(id uint64, journalSequence uint64, deadSeq uint64, deadLetters []ReplicationDeadLetter, updateDeadLetters bool) error {
	if store == nil || id == 0 {
		return nil
	}
	if store.levelDB {
		request := replicationOutboxWriteRequest{deletes: [][]byte{replicationOutboxLevelDBJobKey(id)}}
		if journalSequence != 0 {
			request.puts = append(request.puts, replicationOutboxKeyValue{
				key:   replicationOutboxLevelDBJournalAckKey,
				value: marshalReplicationOutboxDeadSeqBinary(journalSequence),
			})
		}
		if updateDeadLetters {
			deadSeqData, deadLettersData, err := store.marshalDeadLetters(deadSeq, deadLetters)
			if err != nil {
				return err
			}
			request.puts = append(request.puts,
				replicationOutboxKeyValue{key: replicationOutboxLevelDBDeadSeqKey, value: deadSeqData},
				replicationOutboxKeyValue{key: replicationOutboxLevelDBDeadLettersKey, value: deadLettersData},
			)
		}
		err := store.writeLevelDB(request)
		if err == nil && journalSequence != 0 && store.journal != nil {
			store.journal.acknowledgeOutboxThrough(journalSequence)
		}
		return err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	changed := updateDeadLetters
	if idx := store.snapshotJobIndexLocked(id); idx >= 0 {
		copy(store.snapshot.Jobs[idx:], store.snapshot.Jobs[idx+1:])
		store.snapshot.Jobs[len(store.snapshot.Jobs)-1] = replicationOutboxJob{}
		store.snapshot.Jobs = store.snapshot.Jobs[:len(store.snapshot.Jobs)-1]
		changed = true
	}
	if updateDeadLetters {
		store.snapshot.DeadSeq = deadSeq
		store.snapshot.DeadLetters = cloneReplicationDeadLetters(deadLetters)
	}
	if !changed {
		return nil
	}
	return store.saveLocked()
}

func (store *ReplicationOutboxStore) setDeadLetters(deadSeq uint64, deadLetters []ReplicationDeadLetter) error {
	if store == nil {
		return nil
	}
	if store.levelDB {
		deadSeqData, deadLettersData, err := store.marshalDeadLetters(deadSeq, deadLetters)
		if err != nil {
			return err
		}
		return store.writeLevelDB(replicationOutboxWriteRequest{
			puts: []replicationOutboxKeyValue{
				{key: replicationOutboxLevelDBDeadSeqKey, value: deadSeqData},
				{key: replicationOutboxLevelDBDeadLettersKey, value: deadLettersData},
			},
		})
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	store.snapshot.DeadSeq = deadSeq
	store.snapshot.DeadLetters = cloneReplicationDeadLetters(deadLetters)
	return store.saveLocked()
}

const (
	outboxReferenceID       = `{"id":`
	outboxReferenceSequence = `,"journal_sequence":`
)

// Only the two IDs vary in journal references. Derive the remaining fields
// from the normal codec and fall back if the schema no longer starts this way.
var outboxReferenceJSONTail = sync.OnceValue(func() []byte {
	data, err := json.Marshal(replicationOutboxJob{JournalSequence: 1})
	tail, ok := bytes.CutPrefix(data, []byte(outboxReferenceID+"0"+outboxReferenceSequence+"1"))
	if err != nil || !ok {
		return nil
	}
	return tail
})

func (store *ReplicationOutboxStore) marshalReference(id, sequence uint64) ([]byte, error) {
	// These records contain only IDs, so there is no result to validate.
	if sequence != 0 && store.codec == ReplicationOutboxCodecBinary {
		return marshalReplicationOutboxReferenceBinary(id, sequence), nil
	}
	if sequence != 0 && store.codec == ReplicationOutboxCodecJSON {
		if tail := outboxReferenceJSONTail(); tail != nil {
			size := len(outboxReferenceID) + commandFastUint64Digits(id) +
				len(outboxReferenceSequence) + commandFastUint64Digits(sequence) + len(tail)
			data := make([]byte, 0, size)
			data = append(data, outboxReferenceID...)
			data = strconv.AppendUint(data, id, 10)
			data = append(data, outboxReferenceSequence...)
			data = strconv.AppendUint(data, sequence, 10)
			return append(data, tail...), nil
		}
	}
	return store.marshalJob(replicationOutboxJob{ID: id, JournalSequence: sequence})
}

func (store *ReplicationOutboxStore) marshalJob(record replicationOutboxJob) ([]byte, error) {
	if store != nil && store.codec == ReplicationOutboxCodecJSON {
		return json.Marshal(record)
	}
	return marshalReplicationOutboxJobBinary(record)
}

func (store *ReplicationOutboxStore) marshalDeadLetters(deadSeq uint64, deadLetters []ReplicationDeadLetter) ([]byte, []byte, error) {
	// Only encoded bytes enter the write queue. Neither encoder retains the input.
	if store != nil && store.codec == ReplicationOutboxCodecJSON {
		data, err := json.Marshal(deadLetters)
		return []byte(strconv.FormatUint(deadSeq, 10)), data, err
	}
	data, err := marshalReplicationOutboxDeadLettersBinary(deadLetters)
	return marshalReplicationOutboxDeadSeqBinary(deadSeq), data, err
}

func (store *ReplicationOutboxStore) writeLevelDB(request replicationOutboxWriteRequest) error {
	if store == nil {
		return nil
	}
	if store.batchWindow == 0 {
		store.mu.Lock()
		defer store.mu.Unlock()
		if !store.levelDB || store.db == nil || store.closing {
			return errReplicationOutboxClosed
		}
		batch := new(leveldb.Batch)
		appendReplicationOutboxWriteRequest(batch, &request)
		err := store.db.Write(batch, &opt.WriteOptions{Sync: true})
		store.levelDBSyncWrites++
		return err
	}
	request.done = make(chan error, 1)
	store.mu.Lock()
	if !store.levelDB || store.db == nil || store.closing {
		store.mu.Unlock()
		return errReplicationOutboxClosed
	}
	store.writePending = append(store.writePending, &request)
	leader := !store.writeLeader
	if leader {
		store.writeLeader = true
	}
	store.mu.Unlock()

	if leader {
		store.flushLevelDBWrites()
	}
	return <-request.done
}

// References bypass the pending queue. Batch.Put copies both slices before returning.
func (store *ReplicationOutboxStore) writeLevelDBReference(key, value []byte) error {
	if store == nil {
		return nil
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if !store.levelDB || store.db == nil || store.closing {
		return errReplicationOutboxClosed
	}
	batch := new(leveldb.Batch)
	batch.Put(key, value)
	return store.db.Write(batch, nil)
}

func (store *ReplicationOutboxStore) flushLevelDBWrites() {
	if store == nil {
		return
	}
	if store.batchWindow > 0 {
		time.Sleep(store.batchWindow)
	}
	store.mu.Lock()
	requests := store.writePending
	store.writePending = nil
	batch := new(leveldb.Batch)
	for _, request := range requests {
		appendReplicationOutboxWriteRequest(batch, request)
	}
	err := errReplicationOutboxClosed
	if store.db != nil {
		err = store.db.Write(batch, &opt.WriteOptions{Sync: true})
		store.levelDBSyncWrites++
	}
	for _, request := range requests {
		request.done <- err
		close(request.done)
	}
	store.writeLeader = false
	if store.writeCond != nil {
		store.writeCond.Broadcast()
	}
	store.mu.Unlock()
}

func appendReplicationOutboxWriteRequest(batch *leveldb.Batch, request *replicationOutboxWriteRequest) {
	if batch == nil || request == nil {
		return
	}
	for _, put := range request.puts {
		batch.Put(put.key, put.value)
	}
	for _, key := range request.deletes {
		batch.Delete(key)
	}
}

func (store *ReplicationOutboxStore) levelDBSyncWriteCount() uint64 {
	if store == nil {
		return 0
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.levelDBSyncWrites
}

func (store *ReplicationOutboxStore) saveLocked() error {
	if store == nil {
		return nil
	}
	data, err := json.Marshal(store.snapshot)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	dir := filepath.Dir(store.path)
	tmp, err := os.CreateTemp(dir, ".replication-outbox-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	removeTmp := true
	defer func() {
		if removeTmp {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, store.path); err != nil {
		return err
	}
	removeTmp = false
	return syncDir(dir)
}

func syncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func (store *ReplicationOutboxStore) levelDBJobsLocked() []replicationJob {
	if store == nil || store.db == nil {
		return nil
	}
	iter := store.db.NewIterator(util.BytesPrefix(replicationOutboxLevelDBJobPrefix), nil)
	defer iter.Release()
	var jobs []replicationJob
	for iter.Next() {
		record, err := unmarshalReplicationOutboxJob(iter.Value())
		if err != nil {
			continue
		}
		jobs = append(jobs, record.decodedReplicationJob())
	}
	return jobs
}

func (store *ReplicationOutboxStore) levelDBMaxJobIDLocked() uint64 {
	if store == nil || store.db == nil {
		return 0
	}
	iter := store.db.NewIterator(util.BytesPrefix(replicationOutboxLevelDBJobPrefix), nil)
	defer iter.Release()
	if !iter.Last() {
		return 0
	}
	id, _ := replicationOutboxLevelDBJobID(iter.Key())
	return id
}

func (store *ReplicationOutboxStore) levelDBJobPageLocked(afterID uint64, limit int) ([]replicationJob, uint64, bool) {
	if store == nil || store.db == nil || limit <= 0 || afterID == ^uint64(0) {
		return nil, afterID, false
	}
	iter := store.db.NewIterator(util.BytesPrefix(replicationOutboxLevelDBJobPrefix), nil)
	defer iter.Release()
	valid := iter.Seek(replicationOutboxLevelDBJobKey(afterID + 1))
	// Queue capacity can greatly exceed the remaining backlog. Stage a
	// short tail locally and allocate the full page only if it overflows.
	var tail [4]replicationJob
	var jobs []replicationJob
	count := 0
	cursor := afterID
	for valid {
		id, ok := replicationOutboxLevelDBJobID(iter.Key())
		if ok {
			cursor = id
			record, err := unmarshalReplicationOutboxJob(iter.Value())
			if err == nil {
				if limit > len(tail) && count < len(tail) {
					tail[count] = record.decodedReplicationJob()
				} else {
					if jobs == nil {
						jobs = make([]replicationJob, count, limit)
						copy(jobs, tail[:count])
					}
					jobs = append(jobs, record.decodedReplicationJob())
				}
				count++
			}
		}
		valid = iter.Next()
		if count == limit {
			break
		}
	}
	if jobs == nil {
		jobs = make([]replicationJob, count)
		copy(jobs, tail[:count])
	}
	return jobs, cursor, valid
}

func (store *ReplicationOutboxStore) levelDBDeadLettersLocked() (uint64, []ReplicationDeadLetter) {
	if store == nil || store.db == nil {
		return 0, nil
	}
	var deadSeq uint64
	if data, err := store.db.Get(replicationOutboxLevelDBDeadSeqKey, nil); err == nil {
		deadSeq, _ = unmarshalReplicationOutboxDeadSeq(data)
	}
	var deadLetters []ReplicationDeadLetter
	if data, err := store.db.Get(replicationOutboxLevelDBDeadLettersKey, nil); err == nil {
		deadLetters, _ = unmarshalReplicationOutboxDeadLetters(data)
	}
	return deadSeq, decodedOutboxDeadLetters(deadLetters)
}

func replicationOutboxLevelDBJobKey(id uint64) []byte {
	key := make([]byte, len(replicationOutboxLevelDBJobPrefix)+8)
	copy(key, replicationOutboxLevelDBJobPrefix)
	binary.BigEndian.PutUint64(key[len(replicationOutboxLevelDBJobPrefix):], id)
	return key
}

func replicationOutboxLevelDBJobID(key []byte) (uint64, bool) {
	if len(key) != len(replicationOutboxLevelDBJobPrefix)+8 || !bytes.HasPrefix(key, replicationOutboxLevelDBJobPrefix) {
		return 0, false
	}
	return binary.BigEndian.Uint64(key[len(replicationOutboxLevelDBJobPrefix):]), true
}

func newReplicationOutboxJob(job replicationJob) replicationOutboxJob {
	record := outboxJobForEncoding(job)
	record.Result = cloneReplicationResult(job.result)
	return record
}

// outboxJobForEncoding borrows the result for synchronous encoding only.
// Retained records must use newReplicationOutboxJob.
func outboxJobForEncoding(job replicationJob) replicationOutboxJob {
	tasks := make([]replicationOutboxTask, 0, len(job.tasks))
	for _, task := range job.tasks {
		tasks = append(tasks, replicationOutboxTask{
			Target:      task.target,
			Payload:     task.payload,
			BinaryValue: task.payload.BinaryValue,
		})
	}
	return replicationOutboxJob{
		ID:              job.id,
		JournalSequence: job.journalSeq,
		Result:          job.result,
		Tasks:           tasks,
		EnqueuedAt:      job.enqueuedAt,
	}
}

func (record replicationOutboxJob) replicationJob() replicationJob {
	record.Result = cloneReplicationResult(record.Result)
	return record.jobWithOwnedResult()
}

// decodedReplicationJob consumes a fresh LevelDB or journal record whose
// result has private storage. Match the snapshot clone's slice
// capacities and empty queue normalization without recopying maps or timestamps.
func (record *replicationOutboxJob) decodedReplicationJob() replicationJob {
	result := &record.Result
	result.Targets = exactOutboxSlice(result.Targets)
	result.CircuitBreakers = exactOutboxSlice(result.CircuitBreakers)
	result.DeadLetters = decodedOutboxDeadLetters(result.DeadLetters)
	if q := result.Queue; q != nil {
		q.OldestQueuedTargets = append([]string(nil), q.OldestQueuedTargets...)
	}
	return record.jobWithOwnedResult()
}

// Only use on freshly decoded records. Snapshot reads still need a deep copy.
func decodedOutboxDeadLetters(letters []ReplicationDeadLetter) []ReplicationDeadLetter {
	letters = exactOutboxSlice(letters)
	for i := range letters {
		letters[i].Targets = exactOutboxSlice(letters[i].Targets)
	}
	return letters
}

func exactOutboxSlice[T any](values []T) []T {
	if len(values) == cap(values) {
		return values
	}
	out := make([]T, len(values))
	copy(out, values)
	return out
}

func (record *replicationOutboxJob) jobWithOwnedResult() replicationJob {
	tasks := make([]replicationTask, 0, len(record.Tasks))
	for _, task := range record.Tasks {
		tasks = append(tasks, replicationTask{
			target:  task.Target,
			payload: task.Payload,
		})
		tasks[len(tasks)-1].payload.BinaryValue = task.BinaryValue
	}
	return replicationJob{
		id:         record.ID,
		journalSeq: record.JournalSequence,
		result:     record.Result,
		tasks:      tasks,
		enqueuedAt: record.EnqueuedAt,
	}
}
