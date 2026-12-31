package hatCache

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"math/bits"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"hatrie_cache/hat/hatJournal"
)

const (
	commandJournalVersion                  = 1
	commandJournalBinaryDynamicVersion     = 2
	commandJournalBinaryOutboxVersion      = 3
	commandJournalBinaryPayloadVersion     = 4
	commandJournalBinaryIdempotencyVersion = 4
)

const maxCommandJournalBinaryRecordBytes = 1 << 30
const maxCommandJournalJSONRecordBytes = 1 << 30
const defaultCommandJournalRecordBatchChunkBytes = 128 << 10
const maxCommandJournalReusablePayloadBufferBytes = 1 << 20

const (
	DefaultCommandJournalTailLimit   = 1000
	MaxCommandJournalTailLimit       = 10000
	DefaultCommandJournalPullBatches = 100
	MaxCommandJournalPullBatches     = 1000
)

var ErrCommandJournalClosed = errors.New("hatriecache: command journal is closed")
var ErrCommandJournalCompacted = errors.New("hatriecache: command journal entries are compacted")
var ErrCommandJournalSequenceExhausted = errors.New("hatriecache: command journal sequence is exhausted")

// ErrNilCommandJournal reports a nil journal passed to a command journal API.
var ErrNilCommandJournal = errors.New("hatriecache: command journal is nil")
var errCommandJournalBinaryRecordTooLarge = errors.New("hatriecache: command journal binary record is too large")
var errCommandJournalJSONRecordTooLarge = errors.New("hatriecache: command journal JSON record is too large")

type CommandJournalRecord = hatJournal.Record

// CommandJournalFormat is retained for compatibility. New integrations can
// import hat/hatJournal directly.
type CommandJournalFormat = hatJournal.Format

const (
	CommandJournalFormatJSON    = hatJournal.FormatJSON
	CommandJournalFormatBinary  = hatJournal.FormatBinary
	DefaultCommandJournalFormat = hatJournal.DefaultFormat
)

// CommandJournalSegmentCompression is retained for compatibility. New
// integrations can use hat/hatJournal.SegmentCompression directly.
type CommandJournalSegmentCompression = hatJournal.SegmentCompression

const (
	CommandJournalSegmentCompressionNone    = hatJournal.SegmentCompressionNone
	CommandJournalSegmentCompressionZstd    = hatJournal.SegmentCompressionZstd
	DefaultCommandJournalSegmentCompression = hatJournal.DefaultSegmentCompression
)

// ParseCommandJournalSegmentCompression is retained for compatibility. New
// integrations can use hatJournal.ParseSegmentCompression directly.
func ParseCommandJournalSegmentCompression(value string) (CommandJournalSegmentCompression, error) {
	return hatJournal.ParseSegmentCompression(value)
}

// ParseCommandJournalFormat is retained for compatibility. New integrations
// can use hatJournal.ParseFormat directly.
func ParseCommandJournalFormat(value string) (CommandJournalFormat, error) {
	return hatJournal.ParseFormat(value)
}

const (
	DefaultJournalGroupCommitWindow          = hatJournal.DefaultGroupCommitWindow
	DefaultJournalGroupCommitMaxBatch        = hatJournal.DefaultGroupCommitMaxBatch
	MaxJournalGroupCommitBatch               = hatJournal.MaxGroupCommitBatch
	DefaultCommandJournalSegmentMaxBytes     = hatJournal.DefaultSegmentMaxBytes
	DefaultCommandJournalRetainedSegments    = hatJournal.DefaultRetainedSegments
	MaxCommandJournalRetainedSegments        = hatJournal.MaxRetainedSegments
	DefaultCommandJournalRetainedBytes       = hatJournal.DefaultRetainedBytes
	MaxCommandJournalRetainedBytes           = hatJournal.MaxRetainedBytes
	DefaultCommandJournalIdempotencyCapacity = hatJournal.DefaultIdempotencyCapacity
	MaxCommandJournalIdempotencyCapacity     = hatJournal.MaxIdempotencyCapacity
)

// CommandJournalOptions is retained for compatibility. New integrations can
// import hat/hatJournal directly.
type CommandJournalOptions = hatJournal.Options

// InspectCommandJournal validates a journal without modifying it. It combines
// portable framing and sequence inspection with cache-specific command
// validation, so a successful report is safe to use as a restore preflight.
func InspectCommandJournal(path string, options CommandJournalOptions) (hatJournal.Inspection, error) {
	normalized, err := hatJournal.ValidateOptions(options)
	if err != nil {
		return hatJournal.Inspection{}, err
	}
	inspection, err := hatJournal.Inspect(path, hatJournal.InspectOptions{
		Segmented:  normalized.SegmentMaxBytes > 0,
		Encryption: normalized.Encryption,
	})
	if err != nil {
		return hatJournal.Inspection{}, err
	}
	if _, err := scanCommandJournalSetWithEncryption(path, normalized.SegmentMaxBytes > 0, normalized.Encryption, nil); err != nil {
		return hatJournal.Inspection{}, err
	}
	return inspection, nil
}

type compactCommandJournalSetCommand uint8

const (
	compactCommandJournalSetInvalid compactCommandJournalSetCommand = iota
	compactCommandJournalSetString
	compactCommandJournalSetStringAlias
	compactCommandJournalSetCounter
)

type compactCommandJournalRecord struct {
	Sequence uint64
	Key      string
	Value    string
	Command  compactCommandJournalSetCommand
}

func (record compactCommandJournalRecord) request() CacheCommandRequest {
	command := "SETINT"
	switch record.Command {
	case compactCommandJournalSetString:
		command = "SET"
	case compactCommandJournalSetStringAlias:
		command = "SETSTR"
	}
	return CacheCommandRequest{Command: command, Key: record.Key, Value: record.Value}
}

type CommandJournalTail struct {
	LastSequence     uint64                 `json:"last_sequence"`
	CompactedThrough uint64                 `json:"compacted_through,omitempty"`
	Limit            int                    `json:"limit,omitempty"`
	HasMore          bool                   `json:"has_more,omitempty"`
	NextCursor       string                 `json:"next_cursor,omitempty"`
	Entries          []CommandJournalRecord `json:"entries"`
	wireFormat       CommandJournalWireFormat
	compactEntries   []compactCommandJournalRecord
}

type CommandJournalPullResult struct {
	Source                    string `json:"source"`
	AfterSequence             uint64 `json:"after_sequence"`
	LastSequence              uint64 `json:"last_sequence"`
	CompactedThrough          uint64 `json:"compacted_through,omitempty"`
	Applied                   int    `json:"applied"`
	AppliedThrough            uint64 `json:"applied_through"`
	Batches                   int    `json:"batches,omitempty"`
	HasMore                   bool   `json:"has_more,omitempty"`
	FullSyncFallback          bool   `json:"full_sync_fallback,omitempty"`
	IncrementalRecovery       bool   `json:"incremental_recovery,omitempty"`
	RecoveryCheckpointAdopted bool   `json:"recovery_checkpoint_adopted,omitempty"`
	RecoveryDownloadedBytes   int64  `json:"recovery_downloaded_bytes,omitempty"`
	RecoveryReusedBytes       int64  `json:"recovery_reused_bytes,omitempty"`
	WireFormat                string `json:"wire_format,omitempty"`
}

// CommandJournalProjectionWatermark reports one projection's durable progress.
// Journal records at or before Sequence may be compacted; later records remain
// retained until the projection advances or is explicitly removed.
type CommandJournalProjectionWatermark struct {
	Name     string `json:"name"`
	Sequence uint64 `json:"sequence"`
	Lag      uint64 `json:"lag"`
}

type commandJournalEntry struct {
	Version                int                   `json:"version"`
	Sequence               uint64                `json:"sequence"`
	Checkpoint             bool                  `json:"checkpoint,omitempty"`
	Request                CacheCommandRequest   `json:"request,omitempty"`
	IdempotencyFingerprint []byte                `json:"idempotency_fingerprint,omitempty"`
	Outbox                 *replicationOutboxJob `json:"outbox,omitempty"`
}

type commandJournalJob struct {
	trie           *HatTrie
	request        CacheCommandRequest
	journalRequest CacheCommandRequest
	idempotency    commandIdempotencyCheck
	operation      *snapshotOperation
	submission     *CommandJournalSubmission
	onComplete     func(CacheCommandResponse)
	prepared       bool
	result         chan CacheCommandResponse
	waiter         *journalWaiter
}

// Synchronous callers always wait for exactly one worker completion.
// Allocate their response with the job without enlarging asynchronous
// jobs by a full response or sharing storage across requests.
type synchronousJournalJob struct {
	commandJournalJob
	completion journalWaiter
}

type journalWaiter struct {
	done     sync.WaitGroup
	response CacheCommandResponse
}

type CommandJournal struct {
	mu                    sync.Mutex
	snapshotMu            sync.Mutex
	submitMu              sync.RWMutex
	replayProgressMu      sync.RWMutex
	closeOnce             sync.Once
	path                  string
	format                CommandJournalFormat
	encryption            hatJournal.EncryptionOptions
	encryptor             *hatJournal.RecordEncryptor
	file                  *os.File
	closed                bool
	accepting             bool
	nextSequence          uint64
	sequenceExhausted     bool
	groupCommitWindow     time.Duration
	groupCommitMaxBatch   int
	adaptiveGroupCommit   bool
	groupCommitEntryHint  uint16
	segmentMaxBytes       int64
	segmentCompression    CommandJournalSegmentCompression
	retainedSegments      int
	retainedBytes         int64
	compactedThrough      uint64
	activeSegmentStart    uint64
	groupCommitJobs       chan *commandJournalJob
	groupCommitDone       chan struct{}
	groupCommitBuffer     []byte
	groupCommitSizes      []uint32
	groupCommitEntries    []commandJournalIdempotentGroupEntry
	closeDone             chan struct{}
	subscriptionWakeMu    sync.Mutex
	subscriptionWake      chan struct{}
	subscriptionCount     uint64
	subscriptions         map[*CommandJournalSubscription]struct{}
	closeErr              error
	syncHook              func() error
	writeHook             func([]byte) (int, error)
	recordBatchChunkBytes int
	outboxRetainFrom      uint64
	projectionWatermarks  map[string]uint64
	idempotency           commandIdempotencyState
	replayProgress        *commandJournalReplayProgressState
}

type commandJournalAppendState struct {
	offset            int64
	nextSequence      uint64
	sequenceExhausted bool
}

func OpenCommandJournal(path string) (*CommandJournal, error) {
	return OpenCommandJournalWithOptions(path, CommandJournalOptions{
		Format:              DefaultCommandJournalFormat,
		GroupCommitWindow:   DefaultJournalGroupCommitWindow,
		GroupCommitMaxBatch: DefaultJournalGroupCommitMaxBatch,
	})
}

func OpenCommandJournalWithFormat(path string, format CommandJournalFormat) (*CommandJournal, error) {
	return OpenCommandJournalWithOptions(path, CommandJournalOptions{
		Format:              format,
		GroupCommitWindow:   DefaultJournalGroupCommitWindow,
		GroupCommitMaxBatch: DefaultJournalGroupCommitMaxBatch,
	})
}

func OpenCommandJournalWithOptions(path string, options CommandJournalOptions) (*CommandJournal, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("hatriecache: journal path is required")
	}
	normalized, err := hatJournal.ValidateOptions(options)
	if err != nil {
		return nil, err
	}
	options = normalized
	format := options.Format
	var encryptor *hatJournal.RecordEncryptor
	if options.Encryption.Enabled() {
		encryptor, err = hatJournal.NewRecordEncryptor(options.Encryption)
		if err != nil {
			return nil, err
		}
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	var maxSequence uint64
	var earliestOutboxSequence uint64
	var compactedThrough uint64
	idempotency := newCommandIdempotencyState(options.IdempotencyCapacity)
	validBytes, err := scanCommandJournalSetWithEncryption(path, options.SegmentMaxBytes > 0, options.Encryption, func(entry commandJournalEntry) error {
		if entry.Sequence > maxSequence {
			maxSequence = entry.Sequence
		}
		if entry.Checkpoint && entry.Sequence > compactedThrough {
			compactedThrough = entry.Sequence
		}
		if entry.Outbox != nil && (earliestOutboxSequence == 0 || entry.Sequence < earliestOutboxSequence) {
			earliestOutboxSequence = entry.Sequence
		}
		if !entry.Checkpoint && idempotency.enabled() && strings.TrimSpace(entry.Request.IdempotencyKey) != "" {
			check, checkErr := newCommandIdempotencyCheck(entry.Request)
			if checkErr != nil {
				return checkErr
			}
			if len(entry.IdempotencyFingerprint) == commandIdempotencyFingerprintSize {
				copy(check.fingerprint[:], entry.IdempotencyFingerprint)
			} else {
				return fmt.Errorf("hatriecache: idempotency journal entry %d has an invalid fingerprint", entry.Sequence)
			}
			idempotency.remember(check, recoveredCommandIdempotencyResponse(), entry.Sequence)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if info, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		// The append handle below will create the first journal file.
	} else if err != nil {
		return nil, err
	} else if validBytes < info.Size() {
		if err := os.Truncate(path, validBytes); err != nil {
			return nil, err
		}
	}
	if options.SegmentMaxBytes > 0 && validBytes == 0 && maxSequence > 0 {
		if err := writeCommandJournalCheckpointWithFormatAndEncryption(path, maxSequence, format, encryptor); err != nil {
			return nil, err
		}
		compactedThrough = maxSequence
	}
	file, err := openCommandJournalAppendFile(path)
	if err != nil {
		return nil, err
	}
	journal := &CommandJournal{
		path:                  path,
		format:                format,
		encryption:            options.Encryption,
		encryptor:             encryptor,
		file:                  file,
		accepting:             true,
		groupCommitWindow:     options.GroupCommitWindow,
		groupCommitMaxBatch:   options.GroupCommitMaxBatch,
		adaptiveGroupCommit:   options.AdaptiveGroupCommit,
		segmentMaxBytes:       options.SegmentMaxBytes,
		segmentCompression:    options.SegmentCompression,
		retainedSegments:      options.RetainedSegments,
		retainedBytes:         options.RetainedBytes,
		compactedThrough:      compactedThrough,
		recordBatchChunkBytes: defaultCommandJournalRecordBatchChunkBytes,
		outboxRetainFrom:      earliestOutboxSequence,
		subscriptionWake:      make(chan struct{}),
		closeDone:             make(chan struct{}),
		idempotency:           idempotency,
	}
	journal.advanceSequenceLocked(maxSequence)
	if journal.nextSequence == 0 && !journal.sequenceExhausted {
		journal.nextSequence = 1
	}
	journal.activeSegmentStart, err = commandJournalActiveSegmentStartWithEncryption(path, journal.lastSequenceLocked(), journal.encryption)
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if journal.segmented() {
		if err := journal.pruneSegmentsLocked(); err != nil {
			_ = file.Close()
			return nil, err
		}
	}
	if journal.groupCommitEnabled() {
		journal.groupCommitJobs = make(chan *commandJournalJob, journal.groupCommitMaxBatch)
		journal.groupCommitDone = make(chan struct{})
		go journal.runGroupCommit()
	}
	return journal, nil
}

func (journal *CommandJournal) Close() error {
	if journal == nil {
		return nil
	}
	journal.closeOnce.Do(func() {
		journal.snapshotMu.Lock()
		defer journal.snapshotMu.Unlock()

		journal.submitMu.Lock()
		journal.accepting = false
		if journal.groupCommitJobs != nil {
			close(journal.groupCommitJobs)
		}
		journal.submitMu.Unlock()
		if journal.groupCommitDone != nil {
			<-journal.groupCommitDone
		}

		journal.mu.Lock()
		journal.closed = true
		journal.closeErr = journal.closeAppendFileLocked()
		journal.mu.Unlock()
		close(journal.closeDone)
	})
	<-journal.closeDone
	return journal.closeErr
}

func (journal *CommandJournal) groupCommitEnabled() bool {
	return journal.groupCommitMaxBatch > 1
}

func adaptiveGroupCommitWindow(window time.Duration, maxBatch, queued int) time.Duration {
	if window <= 0 || maxBatch <= 1 || queued <= 0 {
		return window
	}
	if queued >= maxBatch/2 {
		return 0
	}
	return window / 4
}

func (journal *CommandJournal) ExecuteCommand(trie *HatTrie, request CacheCommandRequest) CacheCommandResponse {
	if journal == nil {
		return commandError(ErrNilCommandJournal.Error())
	}
	if trie == nil {
		return commandError(ErrNilHatTrie.Error())
	}
	if !commandShouldJournal(request) {
		return trie.ExecuteCommand(request)
	}
	journalRequest := journal.normalizeJournalRequest(request, trie.currentTime())
	if journal.groupCommitEnabled() {
		check, err := journal.idempotencyCheck(request)
		if err != nil {
			return commandError(err.Error())
		}
		job := &synchronousJournalJob{}
		job.commandJournalJob = commandJournalJob{
			trie:           trie,
			request:        request,
			journalRequest: journalRequest,
			idempotency:    check,
		}
		return journal.submitGroupCommit(job)
	}

	journal.mu.Lock()
	defer journal.mu.Unlock()

	check, err := journal.idempotencyCheck(request)
	if err != nil {
		return commandError(err.Error())
	}
	if response, duplicate, err := journal.idempotency.lookup(check); err != nil {
		return commandError(err.Error())
	} else if duplicate {
		return response
	}
	appendState, err := journal.appendLockedWithIdempotency(journalRequest, commandIdempotencyFingerprintData(check))
	if err != nil {
		return commandError(err.Error())
	}
	response := trie.ExecuteCommand(request)
	if !response.OK {
		if err := journal.rollbackAppendLocked(appendState); err != nil {
			return commandError(response.Message + "; failed to remove rejected journal entry: " + err.Error())
		}
	} else {
		journal.idempotency.remember(check, response, journal.lastSequenceLocked())
		journal.notifyCommandJournalSubscriptions(CommandJournalRecord{
			Sequence: journal.lastSequenceLocked(),
			Request:  journalRequest,
		})
	}
	return response
}

func (journal *CommandJournal) idempotencyCheck(request CacheCommandRequest) (commandIdempotencyCheck, error) {
	if journal == nil || !journal.idempotency.enabled() {
		return commandIdempotencyCheck{}, nil
	}
	return newCommandIdempotencyCheck(request)
}

func (journal *CommandJournal) submitGroupCommit(job *synchronousJournalJob) CacheCommandResponse {
	journal.submitMu.RLock()
	if !journal.accepting {
		journal.submitMu.RUnlock()
		return commandError(ErrCommandJournalClosed.Error())
	}
	job.waiter = &job.completion
	job.completion.done.Add(1)
	journal.groupCommitJobs <- &job.commandJournalJob
	journal.submitMu.RUnlock()
	job.completion.done.Wait()
	return job.completion.response
}

// The worker is the only receiver, so a full queued group guarantees
// immediate reuse. Keep at most 256 pointers while waiting for work.
// Synchronous processing has finished with all borrowed alias slices.
func recycleCommandJournalBatch(batch []*commandJournalJob, queue <-chan *commandJournalJob) []*commandJournalJob {
	if cap(batch) > 256 && len(queue) < cap(batch) {
		return nil
	}
	clear(batch)
	return batch[:0]
}

// A nil batch holds its first job separately until a second job arrives.
func (journal *CommandJournal) appendGroupJob(batch []*commandJournalJob, first, job *commandJournalJob) []*commandJournalJob {
	if batch == nil {
		batch = make([]*commandJournalJob, 1, journal.groupCommitMaxBatch)
		batch[0] = first
	}
	return append(batch, job)
}

func (journal *CommandJournal) processCollectedGroup(batch []*commandJournalJob, first *commandJournalJob) {
	if batch == nil {
		journal.processGroupCommit([]*commandJournalJob{first})
		return
	}
	journal.processGroupCommit(batch)
}

func (journal *CommandJournal) runGroupCommit() {
	defer close(journal.groupCommitDone)
	var batch []*commandJournalJob
	var timer *time.Timer
nextGroup:
	for {
		first, ok := <-journal.groupCommitJobs
		if !ok {
			return
		}
		// Small batches can be reused across idle periods. Defer larger
		// allocations until collection actually needs multiple slots.
		if batch == nil && journal.groupCommitMaxBatch <= 256 {
			batch = make([]*commandJournalJob, 0, journal.groupCommitMaxBatch)
		}
		if batch != nil {
			batch = append(batch, first)
		}
		window := journal.groupCommitWindow
		if journal.adaptiveGroupCommit {
			window = adaptiveGroupCommitWindow(window, journal.groupCommitMaxBatch, len(journal.groupCommitJobs))
		}
		if window == 0 {
			runtime.Gosched()
			channelClosed := false
		drain:
			for len(batch) < journal.groupCommitMaxBatch {
				select {
				case job, open := <-journal.groupCommitJobs:
					if !open {
						channelClosed = true
						break drain
					}
					// With no collection window, an empty buffered queue
					// ends this pair. Never recycle its two-slot slice.
					if batch == nil && len(journal.groupCommitJobs) == 0 {
						journal.processGroupCommit([]*commandJournalJob{first, job})
						continue nextGroup
					}
					batch = journal.appendGroupJob(batch, first, job)
				default:
					break drain
				}
			}
			journal.processCollectedGroup(batch, first)
			if channelClosed {
				return
			}
			batch = recycleCommandJournalBatch(batch, journal.groupCommitJobs)
			continue
		}
		if timer == nil {
			timer = time.NewTimer(window)
		} else {
			timer.Reset(window)
		}
		expired := false
		channelClosed := false
	collect:
		for len(batch) < journal.groupCommitMaxBatch {
			select {
			case job, open := <-journal.groupCommitJobs:
				if !open {
					channelClosed = true
					break collect
				}
				batch = journal.appendGroupJob(batch, first, job)
			case <-timer.C:
				expired = true
				break collect
			}
		}
		// The worker is the only receiver. Drain a racing expiration
		// before reuse even when asynchronous timer channels are enabled.
		if !expired && !timer.Stop() {
			<-timer.C
		}
		journal.processCollectedGroup(batch, first)
		if channelClosed {
			return
		}
		batch = recycleCommandJournalBatch(batch, journal.groupCommitJobs)
	}
}

// Keep rollback sizes for a default group on the caller's stack.
// Every size is written before the batch can be applied.
type journalRecordSizes [DefaultJournalGroupCommitMaxBatch]uint32

func (sizes *journalRecordSizes) forBatch(n int) []uint32 {
	if n <= len(sizes) {
		return sizes[:n]
	}
	return make([]uint32, n)
}

// Keep stack-backed slices out of the journal. Only the separate heap
// slice can survive a group, and every size is overwritten before use.
func (sizes *journalRecordSizes) forGroup(n int, large *[]uint32) []uint32 {
	if n <= len(sizes) {
		return sizes[:n]
	}
	if cap(*large) < n {
		*large = make([]uint32, n)
	}
	return (*large)[:n]
}

// Only rejected batches need a truncation offset. Each retry starts at
// the remaining suffix, so accepted sizes are summed at most once.
func (journal *CommandJournal) rollbackRejectedBatchLocked(base commandJournalAppendState, accepted []uint32) error {
	offset := base.offset
	for _, size := range accepted {
		offset += int64(size)
	}
	return journal.rollbackAppendLocked(commandJournalAppendState{
		offset:       offset,
		nextSequence: base.nextSequence + uint64(len(accepted)),
	})
}

// Only the worker drains groupCommitJobs. Keep a completed synchronous
// write buffer for queued work, never for an idle worker or a large record.
func (journal *CommandJournal) retainGroupBuffersLocked(encoded []byte, large []uint32) {
	queued := len(journal.groupCommitJobs)
	if queued == 0 {
		return
	}
	// Keep larger rollback storage only when a full group is ready.
	// Every record size is overwritten before the next rollback.
	if cap(large) <= 1024 || (queued >= journal.groupCommitMaxBatch && cap(large) <= journal.groupCommitMaxBatch) {
		journal.groupCommitSizes = large[:0]
	}
	if cap(encoded) <= defaultCommandJournalRecordBatchChunkBytes {
		journal.groupCommitBuffer = encoded[:0]
	}
}

func (journal *CommandJournal) processGroupCommit(batch []*commandJournalJob) {
	journal.mu.Lock()
	defer journal.mu.Unlock()
	encoded := journal.groupCommitBuffer
	journal.groupCommitBuffer = nil
	large := journal.groupCommitSizes
	journal.groupCommitSizes = nil
	if journal.idempotency.enabled() {
		for i, job := range batch {
			if job.idempotency.enabled {
				// Only this suffix can contribute keys to the pending map.
				journal.processIdempotentGroupCommitLocked(batch, len(batch)-i, encoded, large)
				return
			}
		}
	}

	journal.groupCommitEntries = nil
	journal.groupCommitEntryHint = 0
	journal.processDistinctGroupLocked(batch, encoded, large, false, 0)
}

// Distinct jobs already occupy one batch slot per record. Keyed jobs
// reach this path only after committed and duplicate checks.
func (journal *CommandJournal) processDistinctGroupLocked(batch []*commandJournalJob, encoded []byte, large []uint32, keyed bool, entryCapacity int) {
	// Retries only shrink the batch and overwrite every size they use.
	var sizes journalRecordSizes
	var recordSizes []uint32
	pending := batch
	for len(pending) > 0 {
		chunkBytes := journal.recordBatchChunkLimit()
		batchState, err := journal.currentAppendStateLocked()
		if err != nil {
			failCommandJournalJobs(pending, err)
			return
		}
		if recordSizes == nil {
			recordSizes = sizes.forGroup(len(pending), &large)
		}
		// A retry only shrinks the suffix, so skip its sizing scan unless
		// the previous chunk outgrew the limit.
		encoded = encoded[:0]
		if len(pending) == len(batch) || cap(encoded) > chunkBytes {
			var size int
			if keyed {
				size = commandJournalKeyedBatchCapacity(len(pending), chunkBytes)
			} else {
				size = commandJournalRequestBatchInitialCapacity(pending, chunkBytes)
			}
			if cap(encoded) < size || cap(encoded) > chunkBytes {
				encoded = make([]byte, 0, size)
			}
		}
		for idx, job := range pending {
			sequence, nextErr := journal.nextAppendSequenceLocked()
			if nextErr != nil {
				err = journal.rollbackPreparedBatchLocked(batchState, nextErr)
				failCommandJournalJobs(pending, err)
				return
			}
			entry := commandJournalEntry{
				Version:  commandJournalVersion,
				Sequence: sequence,
				Request:  job.journalRequest,
			}
			if keyed {
				entry.IdempotencyFingerprint = job.idempotency.batchFingerprint()
			}
			if commandJournalRecordBatchShouldFlush(encoded, entry.Request, chunkBytes) {
				if err := journal.writeCommandJournalRecordBatchChunkLocked(encoded); err != nil {
					err = journal.rollbackPreparedBatchLocked(batchState, err)
					failCommandJournalJobs(pending, err)
					return
				}
				encoded = encoded[:0]
			}
			start := len(encoded)
			encoded, err = appendCommandJournalRecordWithEncryption(encoded, entry, journal.format, journal.encryptor)
			if err != nil {
				err = journal.rollbackPreparedBatchLocked(batchState, err)
				failCommandJournalJobs(pending, err)
				return
			}
			recordSizes[idx] = uint32(len(encoded) - start)
			journal.markAppendedLocked(sequence)
			if len(encoded) >= chunkBytes {
				if err := journal.writeCommandJournalRecordBatchChunkLocked(encoded); err != nil {
					err = journal.rollbackPreparedBatchLocked(batchState, err)
					failCommandJournalJobs(pending, err)
					return
				}
				encoded = encoded[:0]
			}
		}
		if err := journal.writeCommandJournalRecordBatchChunkLocked(encoded); err != nil {
			err = journal.rollbackPreparedBatchLocked(batchState, err)
			failCommandJournalJobs(pending, err)
			return
		}
		if err := journal.syncLocked(); err != nil {
			err = journal.rollbackPreparedBatchLocked(batchState, err)
			failCommandJournalJobs(pending, err)
			return
		}
		for idx, job := range pending {
			if job.submission != nil {
				job.submission.setSequence(batchState.nextSequence + uint64(idx))
			}
		}

		rejected := -1
		for idx, job := range pending {
			response := job.execute()
			if response.OK {
				if keyed {
					journal.idempotency.remember(job.idempotency, response, batchState.nextSequence+uint64(idx))
				}
				journal.notifyCommandJournalSubscriptions(CommandJournalRecord{
					Sequence: batchState.nextSequence + uint64(idx),
					Request:  job.journalRequest,
				})
				job.complete(response)
				continue
			}
			rollbackErr := journal.rollbackRejectedBatchLocked(batchState, recordSizes[:idx])
			clearCommandJournalJobSequences(pending[idx:])
			if rollbackErr != nil {
				response.Message += "; failed to remove rejected journal entries: " + rollbackErr.Error()
				if keyed {
					response = commandError(response.Message)
				}
			}
			job.complete(response)
			rejected = idx
			if rollbackErr != nil {
				if keyed {
					for _, later := range pending[idx+1:] {
						later.complete(commandError(rollbackErr.Error()))
					}
				} else {
					failCommandJournalJobs(pending[idx+1:], rollbackErr)
				}
				return
			}
			break
		}
		if rejected < 0 {
			journal.retainGroupBuffersLocked(encoded, large)
			// Preserve only the capacity that a queued distinct group
			// would have left for the next group needing alias storage.
			if keyed && entryCapacity <= 256 && len(journal.groupCommitJobs) > 0 {
				journal.groupCommitEntryHint = uint16(entryCapacity)
			}
			return
		}
		pending = pending[rejected+1:]
	}
}

// Batch checks remain stable until encoding finishes. Only use this view
// for synchronous appends that copy the bytes into the output buffer.
func (check *commandIdempotencyCheck) batchFingerprint() []byte {
	if !check.enabled {
		return nil
	}
	return check.fingerprint[:]
}

type commandJournalIdempotentGroupEntry struct {
	// The job owns its idempotency check until completion.
	job     *commandJournalJob
	aliases []*commandJournalJob
}

func (journal *CommandJournal) completeCommittedJobLocked(job *commandJournalJob) bool {
	response, duplicate, err := journal.idempotency.lookup(job.idempotency)
	if err != nil {
		job.complete(commandError(err.Error()))
		return true
	}
	if duplicate {
		job.complete(response)
	}
	return duplicate
}

// Size storage only. The caller still processes every alias and conflict.
func journalGroupReservations(batch []*commandJournalJob, maxKeys int) (reserve int, keySpan []*commandJournalJob, headEnd, tailStart int) {
	reserve = len(batch)
	tailStart = len(batch)
	keySpan = batch[len(batch)-min(maxKeys, len(batch)):]
	if len(batch) > 8 && batch[0].idempotency.enabled {
		key := batch[0].idempotency.key
		run := 1
		for run < len(batch) && batch[run].idempotency.enabled && batch[run].idempotency.key == key {
			run++
		}
		if run > 8 {
			headEnd = run
			reserve -= run - 1
			keySpan = batch[run-1:]
		}
	}
	// Only inspect the remaining span so a single run cannot be counted twice.
	if n := len(keySpan); n > 8 && keySpan[n-1].idempotency.enabled {
		key := keySpan[n-1].idempotency.key
		start := n - 1
		for start > 0 && keySpan[start-1].idempotency.enabled && keySpan[start-1].idempotency.key == key {
			start--
		}
		if n-start > 8 {
			tailStart = len(batch) - (n - start)
			reserve -= n - start - 1
			keySpan = keySpan[:start+1]
		}
	}
	return reserve, keySpan, headEnd, tailStart
}

// journalKeyPeriod verifies distinct keyed positions and identical repeats.
// The optional suffix consists of plain jobs followed by one new key.
// Each suffix job needs its own entry but contributes no aliases.
func journalKeyPeriod(batch []*commandJournalJob) (width, suffix int) {
	if len(batch) <= 8 || !batch[0].idempotency.enabled {
		return 0, 0
	}
	width = 1
	for width <= 8 && batch[width].idempotency.key != batch[0].idempotency.key {
		if !batch[width].idempotency.enabled {
			return 0, 0
		}
		width++
	}
	if width == 1 || width > 8 {
		return 0, 0
	}
	for i := 2; i < width; i++ {
		for _, prior := range batch[1:i] {
			if prior.idempotency.key == batch[i].idempotency.key {
				return 0, 0
			}
		}
	}
	for i := width; i < len(batch); i++ {
		if batch[i].idempotency == batch[i-width].idempotency {
			continue
		}
		last := len(batch) - 1
		if i != last && (i <= 8 || batch[i].idempotency.enabled) {
			return 0, 0
		}
		if !batch[last].idempotency.enabled {
			return 0, 0
		}
		for _, prior := range batch[:width] {
			if prior.idempotency.key == batch[last].idempotency.key {
				return 0, 0
			}
		}
		for _, gap := range batch[i:last] {
			if gap.idempotency.enabled {
				return 0, 0
			}
		}
		return width, len(batch) - i
	}
	return width, 0
}

func countJournalAliasesExactly(batch []*commandJournalJob, i, n, tailStart int) bool {
	if i >= tailStart || (n >= 8 && n >= len(batch)/8) {
		return true
	}
	// A second alias among the first nine jobs can trigger at most
	// three extra scans. Require a late match to skip short bursts.
	if n == 1 && i < 9 && len(batch)-i > 3 {
		for _, last := range batch[len(batch)-3:] {
			if last.idempotency == batch[i].idempotency {
				return true
			}
		}
	}
	return false
}

// Each compressed edge run retains one representative of its key.
// A verified cycle has at most one additional key in its suffix.
func journalPendingKeyBound(span []*commandJournalJob, period, suffix int) int {
	if period != 0 {
		return period + min(suffix, 1)
	}
	if len(span) <= 8 {
		return len(span)
	}
	keys := 0
	for i, job := range span {
		if job.idempotency.enabled {
			keys++
			if keys == 9 {
				// Every unexamined job might introduce a different key.
				return keys + (len(span) - i - 1)
			}
		}
	}
	return keys
}

// Slots store one-based positions. Cap the separate table at 4,096
// uint16 slots while keeping at least two slots per possible key.
func useJournalPendingSlots(jobs, maxInserts int) bool {
	return jobs <= 65535 && maxInserts > 8 && maxInserts <= 2048
}

// At most half of this power-of-two table can be occupied. Zero means
// vacant, and a stored position is one past the actual entry index.
// Compare the full key so collisions never merge independent jobs.
type journalPendingSlots []uint16

func (slots journalPendingSlots) findOrInsert(entries []commandJournalIdempotentGroupEntry, prefix []*commandJournalJob, key string, hash uint64) (int, bool) {
	for pos := int(hash) & (len(slots) - 1); ; pos = (pos + 1) & (len(slots) - 1) {
		index := int(slots[pos]) - 1
		if index < 0 {
			next := len(entries)
			if entries == nil {
				next = len(prefix)
			}
			slots[pos] = uint16(next + 1)
			return next, false
		}
		var prior *commandJournalJob
		if entries == nil {
			prior = prefix[index]
		} else {
			prior = entries[index].job
		}
		if prior.idempotency.key == key {
			return index, true
		}
	}
}

// Until the first skipped or duplicate job, entry indices coincide
// with the original batch. Existing index slots therefore stay valid.
func journalEntriesFromPrefix(batch []*commandJournalJob, n, capacity int) []commandJournalIdempotentGroupEntry {
	entries := make([]commandJournalIdempotentGroupEntry, n, capacity)
	for i := range entries {
		entries[i].job = batch[i]
	}
	return entries
}

func (journal *CommandJournal) processIdempotentGroupCommitLocked(batch []*commandJournalJob, maxKeys int, encoded []byte, large []uint32) {
	entries := journal.groupCommitEntries
	journal.groupCommitEntries = nil
	previous := int(journal.groupCommitEntryHint)
	journal.groupCommitEntryHint = 0
	// Resolve the committed prefix before reserving space for pending jobs.
	for len(batch) > 0 && journal.completeCommittedJobLocked(batch[0]) {
		batch = batch[1:]
	}
	if len(batch) == 0 {
		return
	}
	reserve, keySpan, headEnd, tailStart := journalGroupReservations(batch, maxKeys)
	// Exclude trailing plain jobs from both the map hint and the cycle.
	// Track only the slots trimmed here: keySpan may already omit runs.
	keyEnd := len(batch)
	for len(keySpan) > 8 && !keySpan[len(keySpan)-1].idempotency.enabled {
		keySpan = keySpan[:len(keySpan)-1]
		keyEnd--
	}
	period, suffix := journalKeyPeriod(batch[:keyEnd])
	// A queued group may leave up to eight cleared, owned
	// lists in its entries. Detach them before rebuilding the batch.
	var reusable [8][]*commandJournalJob
	var owned uint8 // Only exact reservations, never contiguous batch views.
	for i := range entries {
		reusable[i] = entries[i].aliases
	}
	clear(entries)
	entries = entries[:0]
	if period != 0 {
		// Each plain job needs an entry but no pending key.
		reserve = period + suffix + (len(batch) - keyEnd)
	}
	// Preserve reusable capacity for a different group already queued.
	if reserve < len(batch) && len(batch) <= 256 && len(journal.groupCommitJobs) > 0 {
		reserve = len(batch)
	}
	// A final group cannot reuse spare capacity after the queue drains.
	entryCapacity := reserve
	if previous > reserve && len(journal.groupCommitJobs) > 0 {
		entryCapacity = previous
	}
	maxInserts := journalPendingKeyBound(keySpan, period, suffix)
	if reserve > 256 && period == 0 {
		// The edge runs are already counted. Compact only the interior,
		// keeping reserve unchanged for the buffer retention decision.
		end := min(keyEnd, tailStart)
		for p := headEnd; p+1 < end; {
			a, b := &batch[p].idempotency, &batch[p+1].idempotency
			if !a.enabled || !b.enabled || a.key != b.key {
				break
			}
			entryCapacity--
			p += 2
			for p < end && batch[p].idempotency.enabled && batch[p].idempotency.key == a.key {
				entryCapacity--
				p++
			}
		}
		// Plain trailing jobs need entries but cannot belong to a keyed run.
		plainTail := len(batch) - keyEnd
		maxInserts = min(maxInserts, entryCapacity-plainTail)
	}
	// A nil slice means the original batch still represents every entry.
	if cap(entries) < reserve && (entries != nil || reserve != len(batch) || period != 0) {
		entries = make([]commandJournalIdempotentGroupEntry, 0, entryCapacity)
	}
	var local [512]uint16
	var slots journalPendingSlots
	var seed maphash.Seed
	var pendingByKey map[string]int
	if useJournalPendingSlots(len(batch), maxInserts) {
		if maxInserts <= len(local)/2 {
			slots = local[:]
		} else {
			slots = make(journalPendingSlots, 2<<bits.Len(uint(maxInserts-1)))
		}
	}
	if slots != nil {
		seed = maphash.MakeSeed()
	} else {
		pendingByKey = make(map[string]int, maxInserts)
	}
	for i, job := range batch {
		// The prefix scan already checked the first pending job.
		if i != 0 && journal.completeCommittedJobLocked(job) {
			if entries == nil {
				entries = journalEntriesFromPrefix(batch, i, entryCapacity)
			}
			continue
		}
		if job.idempotency.enabled {
			key := job.idempotency.key
			var index int
			var ok bool
			if pendingByKey == nil {
				index, ok = slots.findOrInsert(entries, batch[:i], key, maphash.String(seed, key))
			} else {
				index, ok = pendingByKey[key]
				if !ok {
					if entries == nil {
						pendingByKey[key] = i
					} else {
						pendingByKey[key] = len(entries)
					}
				}
			}
			if ok {
				if entries == nil {
					entries = journalEntriesFromPrefix(batch, i, entryCapacity)
				}
				entry := &entries[index]
				if entry.job.idempotency.fingerprint != job.idempotency.fingerprint {
					job.complete(commandError("hatriecache: idempotency key was reused with a different command"))
				} else if n := len(entry.aliases); n == 0 || &entry.aliases[n-1] == &batch[i-1] {
					// Extend only a contiguous view of this batch. Cap it so
					// an append after a gap cannot overwrite another job.
					entry.aliases = batch[i-n : i+1 : i+1]
				} else if period != 0 && n == 1 {
					// The first alias borrowed one slot. All later matches
					// occur exactly one period apart.
					total := 2 + (keyEnd-suffix-1-i)/period
					aliases := reusable[index]
					if cap(aliases) != total {
						aliases = make([]*commandJournalJob, 0, total)
					}
					entry.aliases = append(aliases, entry.aliases[0], job)
					owned |= 1 << index
				} else if n == cap(entry.aliases) && countJournalAliasesExactly(batch, i, n, tailStart) {
					// Reserve once for this key, excluding conflicting fingerprints.
					total := n + 1
					for _, later := range batch[i+1:] {
						if later.idempotency == job.idempotency {
							total++
						}
					}
					var aliases []*commandJournalJob
					if index < len(reusable) {
						aliases = reusable[index]
						owned |= 1 << index
					}
					if cap(aliases) == total {
						aliases = aliases[:n+1]
					} else {
						aliases = make([]*commandJournalJob, n+1, total)
					}
					copy(aliases, entry.aliases)
					aliases[n] = job
					entry.aliases = aliases
				} else if n < 256 && n == cap(entry.aliases) && n&(n-1) != 0 {
					// Resume normal power-of-two growth after an uneven run.
					// Doubling the borrowed length can overallocate on gaps.
					aliases := make([]*commandJournalJob, n+1, 1<<bits.Len(uint(n)))
					copy(aliases, entry.aliases)
					aliases[n] = job
					entry.aliases = aliases
				} else {
					entry.aliases = append(entry.aliases, job)
				}
				continue
			}
		}
		if entries != nil {
			entries = append(entries, commandJournalIdempotentGroupEntry{job: job})
		}
	}
	if entries == nil {
		journal.processDistinctGroupLocked(batch, encoded, large, true, entryCapacity)
		return
	}
	// Retries advance entries. Keep the original span to release every job and alias.
	allEntries := entries
	var sizes journalRecordSizes
	var recordSizes []uint32
	for len(entries) > 0 {
		chunkBytes := journal.recordBatchChunkLimit()
		batchState, err := journal.currentAppendStateLocked()
		if err != nil {
			failCommandJournalIdempotentGroupEntries(entries, err)
			return
		}
		if recordSizes == nil {
			recordSizes = sizes.forGroup(len(entries), &large)
		}
		size := commandJournalKeyedBatchCapacity(len(entries), chunkBytes)
		if cap(encoded) < size || cap(encoded) > chunkBytes {
			encoded = make([]byte, 0, size)
		} else {
			encoded = encoded[:0]
		}
		for index := range entries {
			entry := &entries[index]
			sequence, nextErr := journal.nextAppendSequenceLocked()
			if nextErr != nil {
				err = journal.rollbackPreparedBatchLocked(batchState, nextErr)
				failCommandJournalIdempotentGroupEntries(entries, err)
				return
			}
			journalEntry := commandJournalEntry{
				Version:                commandJournalVersion,
				Sequence:               sequence,
				Request:                entry.job.journalRequest,
				IdempotencyFingerprint: entry.job.idempotency.batchFingerprint(),
			}
			if commandJournalRecordBatchShouldFlush(encoded, journalEntry.Request, chunkBytes) {
				if err := journal.writeCommandJournalRecordBatchChunkLocked(encoded); err != nil {
					err = journal.rollbackPreparedBatchLocked(batchState, err)
					failCommandJournalIdempotentGroupEntries(entries, err)
					return
				}
				encoded = encoded[:0]
			}
			start := len(encoded)
			encoded, err = appendCommandJournalRecordWithEncryption(encoded, journalEntry, journal.format, journal.encryptor)
			if err != nil {
				err = journal.rollbackPreparedBatchLocked(batchState, err)
				failCommandJournalIdempotentGroupEntries(entries, err)
				return
			}
			recordSizes[index] = uint32(len(encoded) - start)
			journal.markAppendedLocked(sequence)
			if len(encoded) >= chunkBytes {
				if err := journal.writeCommandJournalRecordBatchChunkLocked(encoded); err != nil {
					err = journal.rollbackPreparedBatchLocked(batchState, err)
					failCommandJournalIdempotentGroupEntries(entries, err)
					return
				}
				encoded = encoded[:0]
			}
		}
		if err := journal.writeCommandJournalRecordBatchChunkLocked(encoded); err != nil {
			err = journal.rollbackPreparedBatchLocked(batchState, err)
			failCommandJournalIdempotentGroupEntries(entries, err)
			return
		}
		if err := journal.syncLocked(); err != nil {
			err = journal.rollbackPreparedBatchLocked(batchState, err)
			failCommandJournalIdempotentGroupEntries(entries, err)
			return
		}
		// A synced group has consecutive records. A retry captures its
		// own starting sequence after rolling back the rejected suffix.
		setCommandJournalIdempotentGroupSequences(entries, batchState.nextSequence)

		rejected := -1
		for index := range entries {
			entry := &entries[index]
			response := entry.job.execute()
			if response.OK {
				sequence := batchState.nextSequence + uint64(index)
				journal.idempotency.remember(entry.job.idempotency, response, sequence)
				journal.notifyCommandJournalSubscriptions(CommandJournalRecord{
					Sequence: sequence,
					Request:  entry.job.journalRequest,
				})
				completeCommandJournalIdempotentGroupEntry(entry, response)
				continue
			}
			rollbackErr := journal.rollbackRejectedBatchLocked(batchState, recordSizes[:index])
			clearCommandJournalIdempotentGroupSequences(entries[index:])
			if rollbackErr != nil {
				response = commandError(response.Message + "; failed to remove rejected journal entries: " + rollbackErr.Error())
			}
			completeCommandJournalIdempotentGroupEntry(entry, response)
			rejected = index
			if rollbackErr != nil {
				completeCommandJournalIdempotentGroupEntries(entries[index+1:], commandError(rollbackErr.Error()))
				return
			}
			break
		}
		if rejected < 0 {
			journal.retainGroupBuffersLocked(encoded, large)
			// A compacted large batch must not seed the next small group.
			if reserve <= 256 && cap(allEntries) <= 256 && len(journal.groupCommitJobs) > 0 {
				if (owned != 0 || period != 0) && len(batch) <= 256 {
					keep := min(len(allEntries), len(reusable))
					clear(allEntries[keep:])
					for i := range allEntries[:keep] {
						aliases := allEntries[i].aliases
						allEntries[i] = commandJournalIdempotentGroupEntry{}
						if owned&(1<<i) != 0 {
							clear(aliases)
							allEntries[i].aliases = aliases[:0]
						}
					}
					journal.groupCommitEntries = allEntries[:keep]
				} else {
					clear(allEntries)
					journal.groupCommitEntries = allEntries[:0]
				}
			}
			return
		}
		entries = entries[rejected+1:]
	}
}

func commandJournalKeyedBatchCapacity(count, chunkBytes int) int {
	capacity := count * 96
	if chunkBytes > 0 && capacity > chunkBytes {
		capacity = chunkBytes
	}
	return capacity
}

func completeCommandJournalIdempotentGroupEntry(entry *commandJournalIdempotentGroupEntry, response CacheCommandResponse) {
	entry.job.complete(response)
	for _, alias := range entry.aliases {
		alias.complete(cloneCacheCommandResponse(response))
	}
}

func completeCommandJournalIdempotentGroupEntries(entries []commandJournalIdempotentGroupEntry, response CacheCommandResponse) {
	for index := range entries {
		completeCommandJournalIdempotentGroupEntry(&entries[index], response)
	}
}

func failCommandJournalIdempotentGroupEntries(entries []commandJournalIdempotentGroupEntry, err error) {
	for index := range entries {
		entry := &entries[index]
		entry.job.fail(err)
		for _, alias := range entry.aliases {
			alias.fail(err)
		}
	}
}

func setCommandJournalIdempotentGroupSequences(entries []commandJournalIdempotentGroupEntry, first uint64) {
	for index := range entries {
		entry := &entries[index]
		sequence := first + uint64(index)
		if entry.job.submission != nil {
			entry.job.submission.setSequence(sequence)
		}
		for _, alias := range entry.aliases {
			if alias.submission != nil {
				alias.submission.setSequence(sequence)
			}
		}
	}
}

func clearCommandJournalIdempotentGroupSequences(entries []commandJournalIdempotentGroupEntry) {
	for index := range entries {
		entry := &entries[index]
		if entry.job.submission != nil {
			entry.job.submission.clearSequence()
		}
		for _, alias := range entry.aliases {
			if alias.submission != nil {
				alias.submission.clearSequence()
			}
		}
	}
}

func (job *commandJournalJob) execute() CacheCommandResponse {
	if job.prepared {
		return executePreparedInternalReplicationCommand(job.trie, job.request, job.operation)
	}
	return job.trie.ExecuteCommand(job.request)
}

func completeCommandJournalJobs(jobs []*commandJournalJob, response CacheCommandResponse) {
	for _, job := range jobs {
		job.complete(response)
	}
}

func failCommandJournalJobs(jobs []*commandJournalJob, err error) {
	for _, job := range jobs {
		job.fail(err)
	}
}

func clearCommandJournalJobSequences(jobs []*commandJournalJob) {
	for _, job := range jobs {
		if job != nil && job.submission != nil {
			job.submission.clearSequence()
		}
	}
}

func (journal *CommandJournal) executeJournalRecordsBatch(trie *HatTrie, records []CommandJournalRecord) (int, CacheCommandResponse) {
	return journal.executeJournalRecordsBatchWithScalarBatch(trie, records, true)
}

func (journal *CommandJournal) executeJournalRecordsBatchWithScalarBatch(trie *HatTrie, records []CommandJournalRecord, scalarBatch bool) (int, CacheCommandResponse) {
	if journal == nil {
		return 0, commandError(ErrNilCommandJournal.Error())
	}
	if trie == nil {
		return 0, commandError(ErrNilHatTrie.Error())
	}
	if len(records) == 0 {
		return 0, CacheCommandResponse{OK: true}
	}
	batchable := true
	for _, record := range records {
		if !commandShouldJournal(record.Request) {
			batchable = false
			break
		}
	}
	if !batchable {
		for idx, record := range records {
			response := journal.ExecuteCommand(trie, record.Request)
			if !response.OK {
				return idx, response
			}
		}
		return len(records), CacheCommandResponse{OK: true}
	}

	journal.mu.Lock()
	defer journal.mu.Unlock()
	batchState, err := journal.currentAppendStateLocked()
	if err != nil {
		return 0, commandError(err.Error())
	}
	var sizes journalRecordSizes
	recordSizes := sizes.forBatch(len(records))
	var idempotencyChecks journalBatchChecks
	chunkBytes := journal.recordBatchChunkLimit()
	encoded := make([]byte, 0, commandJournalRecordBatchInitialCapacity(records, chunkBytes))
	now := trie.currentTime()
	for idx, record := range records {
		sequence, err := journal.nextAppendSequenceLocked()
		if err != nil {
			return 0, commandError(journal.rollbackPreparedBatchLocked(batchState, err).Error())
		}
		entry := commandJournalEntry{
			Version:  commandJournalVersion,
			Sequence: sequence,
			Request:  journal.normalizeJournalRequest(record.Request, now),
		}
		if journal.idempotency.enabled() {
			check, err := newCommandIdempotencyCheck(entry.Request)
			if err != nil {
				return 0, commandError(journal.rollbackPreparedBatchLocked(batchState, err).Error())
			}
			entry.IdempotencyFingerprint = idempotencyChecks.add(idx, len(records), check)
		}
		if commandJournalRecordBatchShouldFlush(encoded, entry.Request, chunkBytes) {
			if err := journal.writeCommandJournalRecordBatchChunkLocked(encoded); err != nil {
				return 0, commandError(journal.rollbackPreparedBatchLocked(batchState, err).Error())
			}
			encoded = encoded[:0]
		}
		start := len(encoded)
		encoded, err = appendCommandJournalRecordWithEncryption(encoded, entry, journal.format, journal.encryptor)
		if err != nil {
			return 0, commandError(journal.rollbackPreparedBatchLocked(batchState, err).Error())
		}
		recordBytes := len(encoded) - start
		if uint64(recordBytes) > uint64(^uint32(0)) {
			return 0, commandError(journal.rollbackPreparedBatchLocked(batchState, errCommandJournalBinaryRecordTooLarge).Error())
		}
		recordSizes[idx] = uint32(recordBytes)
		journal.markAppendedLocked(sequence)
		if len(encoded) >= chunkBytes {
			if err := journal.writeCommandJournalRecordBatchChunkLocked(encoded); err != nil {
				return 0, commandError(journal.rollbackPreparedBatchLocked(batchState, err).Error())
			}
			encoded = encoded[:0]
		}
	}
	if err := journal.writeCommandJournalRecordBatchChunkLocked(encoded); err != nil {
		return 0, commandError(journal.rollbackPreparedBatchLocked(batchState, err).Error())
	}
	if err := journal.syncLocked(); err != nil {
		return 0, commandError(journal.rollbackPreparedBatchLocked(batchState, err).Error())
	}
	useScalarBatch := scalarBatch && trie.localPartitionSet() == nil
	for idx := 0; idx < len(records); {
		if useScalarBatch {
			if end, ok := journalScalarCommandBatchRun(records, idx); ok {
				batchStart := idx
				applied, response, used := trie.executeJournalScalarBatch(records[idx:end])
				if used {
					idx += applied
					journal.rememberJournalIdempotencyRange(idempotencyChecks, batchState.nextSequence, batchStart, idx)
					if response.OK {
						continue
					}
					if rollbackErr := journal.rollbackRejectedBatchLocked(batchState, recordSizes[:idx]); rollbackErr != nil {
						response.Message += "; failed to remove rejected journal entries: " + rollbackErr.Error()
					}
					return idx, response
				}
			}
		}
		response := trie.ExecuteCommand(records[idx].Request)
		if response.OK {
			journal.rememberJournalIdempotencyRange(idempotencyChecks, batchState.nextSequence, idx, idx+1, response)
			idx++
			continue
		}
		if rollbackErr := journal.rollbackRejectedBatchLocked(batchState, recordSizes[:idx]); rollbackErr != nil {
			response.Message += "; failed to remove rejected journal entries: " + rollbackErr.Error()
		}
		return idx, response
	}
	journal.notifyCommandJournalSubscriptions()
	return len(records), CacheCommandResponse{OK: true}
}

// Skip the unkeyed prefix without changing the original record indexes.
type journalBatchChecks struct {
	first  int
	checks []commandIdempotencyCheck
}

func (batch *journalBatchChecks) add(index, total int, check commandIdempotencyCheck) []byte {
	if !check.enabled {
		return nil
	}
	if batch.checks == nil {
		batch.first = index
		batch.checks = make([]commandIdempotencyCheck, total-index)
	}
	slot := &batch.checks[index-batch.first]
	*slot = check
	return slot.batchFingerprint()
}

// The locked append assigns consecutive sequences, including unkeyed
// records. Use the same base and index as prefix rollback.
func (journal *CommandJournal) rememberJournalIdempotencyRange(batch journalBatchChecks, firstSequence uint64, start int, end int, response ...CacheCommandResponse) {
	if len(batch.checks) == 0 || journal == nil || !journal.idempotency.enabled() {
		return
	}
	recordedResponse := CacheCommandResponse{OK: true}
	if len(response) > 0 {
		recordedResponse = response[0]
	}
	end = min(end, batch.first+len(batch.checks))
	for index := max(start, batch.first); index < end; index++ {
		journal.idempotency.remember(batch.checks[index-batch.first], recordedResponse, firstSequence+uint64(index))
	}
}

func (journal *CommandJournal) executeCompactJournalRecordsBatch(trie *HatTrie, records []compactCommandJournalRecord) (int, CacheCommandResponse) {
	if journal == nil {
		return 0, commandError(ErrNilCommandJournal.Error())
	}
	if trie == nil {
		return 0, commandError(ErrNilHatTrie.Error())
	}
	if len(records) == 0 {
		return 0, CacheCommandResponse{OK: true}
	}

	journal.mu.Lock()
	defer journal.mu.Unlock()
	batchState, err := journal.currentAppendStateLocked()
	if err != nil {
		return 0, commandError(err.Error())
	}
	var sizes journalRecordSizes
	recordSizes := sizes.forBatch(len(records))
	chunkBytes := journal.recordBatchChunkLimit()
	encoded := make([]byte, 0, compactCommandJournalRecordBatchInitialCapacity(records, chunkBytes))
	for idx, record := range records {
		sequence, err := journal.nextAppendSequenceLocked()
		if err != nil {
			return 0, commandError(journal.rollbackPreparedBatchLocked(batchState, err).Error())
		}
		request := record.request()
		entry := commandJournalEntry{Version: commandJournalVersion, Sequence: sequence, Request: request}
		if commandJournalRecordBatchShouldFlush(encoded, request, chunkBytes) {
			if err := journal.writeCommandJournalRecordBatchChunkLocked(encoded); err != nil {
				return 0, commandError(journal.rollbackPreparedBatchLocked(batchState, err).Error())
			}
			encoded = encoded[:0]
		}
		start := len(encoded)
		encoded, err = appendCommandJournalRecordWithEncryption(encoded, entry, journal.format, journal.encryptor)
		if err != nil {
			return 0, commandError(journal.rollbackPreparedBatchLocked(batchState, err).Error())
		}
		recordBytes := len(encoded) - start
		if uint64(recordBytes) > uint64(^uint32(0)) {
			return 0, commandError(journal.rollbackPreparedBatchLocked(batchState, errCommandJournalBinaryRecordTooLarge).Error())
		}
		recordSizes[idx] = uint32(recordBytes)
		journal.markAppendedLocked(sequence)
		if len(encoded) >= chunkBytes {
			if err := journal.writeCommandJournalRecordBatchChunkLocked(encoded); err != nil {
				return 0, commandError(journal.rollbackPreparedBatchLocked(batchState, err).Error())
			}
			encoded = encoded[:0]
		}
	}
	if err := journal.writeCommandJournalRecordBatchChunkLocked(encoded); err != nil {
		return 0, commandError(journal.rollbackPreparedBatchLocked(batchState, err).Error())
	}
	if err := journal.syncLocked(); err != nil {
		return 0, commandError(journal.rollbackPreparedBatchLocked(batchState, err).Error())
	}

	applied, response := trie.executeCompactJournalSetBatch(records)
	if response.OK {
		journal.notifyCommandJournalSubscriptions()
		return applied, response
	}
	if rollbackErr := journal.rollbackRejectedBatchLocked(batchState, recordSizes[:applied]); rollbackErr != nil {
		response.Message += "; failed to remove rejected journal entries: " + rollbackErr.Error()
	}
	return applied, response
}

func compactCommandJournalRecordBatchInitialCapacity(records []compactCommandJournalRecord, chunkBytes int) int {
	total := 0
	for _, record := range records {
		total = addCommandJournalRequestBatchInitialCapacity(total, record.request(), chunkBytes)
		if total == chunkBytes {
			return chunkBytes
		}
	}
	return total
}

func (journal *CommandJournal) writeCommandJournalRecordBatchChunkLocked(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	write := journal.file.Write
	if journal.writeHook != nil {
		write = journal.writeHook
	}
	n, err := write(data)
	if err != nil {
		return err
	}
	if n != len(data) {
		return io.ErrShortWrite
	}
	return nil
}

func appendCommandJournalRecord(data []byte, entry commandJournalEntry, format CommandJournalFormat) ([]byte, error) {
	return appendCommandJournalRecordWithEncryption(data, entry, format, nil)
}

func appendCommandJournalRecordWithEncryption(data []byte, entry commandJournalEntry, format CommandJournalFormat, encryptor *hatJournal.RecordEncryptor) ([]byte, error) {
	if encryptor != nil {
		record, err := marshalCommandJournalEntry(entry, format)
		if err != nil {
			return nil, err
		}
		return encryptor.AppendRecord(data, record)
	}
	switch format {
	case CommandJournalFormatBinary:
		return appendCommandJournalEntryBinary(data, entry)
	case CommandJournalFormatJSON:
		record, err := marshalCommandJournalEntryJSON(entry)
		if err != nil {
			return nil, err
		}
		return append(data, record...), nil
	default:
		return nil, fmt.Errorf("hatriecache: unsupported command journal format %q", format)
	}
}

func commandJournalRecordBatchInitialCapacity(records []CommandJournalRecord, chunkBytes int) int {
	total := 0
	for _, record := range records {
		total = addCommandJournalRequestBatchInitialCapacity(total, record.Request, chunkBytes)
		if total == chunkBytes {
			return chunkBytes
		}
	}
	return total
}

func commandJournalRequestBatchInitialCapacity(jobs []*commandJournalJob, chunkBytes int) int {
	total := 0
	for _, job := range jobs {
		total = addCommandJournalRequestBatchInitialCapacity(total, job.journalRequest, chunkBytes)
		if total == chunkBytes {
			return chunkBytes
		}
	}
	return total
}

func addCommandJournalRequestBatchInitialCapacity(total int, request CacheCommandRequest, chunkBytes int) int {
	estimate := commandJournalRecordSizeEstimate(request)
	if estimate >= chunkBytes-total {
		return chunkBytes
	}
	return total + estimate
}

func commandJournalRecordBatchShouldFlush(data []byte, request CacheCommandRequest, chunkBytes int) bool {
	return len(data) > 0 && commandJournalRecordSizeEstimate(request) >= chunkBytes-len(data)
}

func (journal *CommandJournal) recordBatchChunkLimit() int {
	if journal.recordBatchChunkBytes > 0 {
		return journal.recordBatchChunkBytes
	}
	return defaultCommandJournalRecordBatchChunkBytes
}

func commandJournalRecordSizeEstimate(request CacheCommandRequest) int {
	return 32 + len(request.Command) + len(request.Key) + len(request.Value) + len(request.Subkey)
}

func (journal *CommandJournal) rollbackPreparedBatchLocked(state commandJournalAppendState, cause error) error {
	if err := journal.rollbackAppendLocked(state); err != nil {
		return errors.Join(cause, err)
	}
	return cause
}

func (journal *CommandJournal) executePreparedInternalReplicationCommand(trie *HatTrie, request CacheCommandRequest, operation *snapshotOperation) CacheCommandResponse {
	if journal == nil {
		return commandError(ErrNilCommandJournal.Error())
	}
	if trie == nil {
		return commandError(ErrNilHatTrie.Error())
	}
	command := normalizedCommand(request.Command)
	if command != "INTERNALSET" && command != "INTERNALDEL" {
		return commandError("prepared internal replication command must be INTERNALSET or INTERNALDEL")
	}
	if command == "INTERNALSET" && operation == nil {
		return commandError("prepared internal set operation is required")
	}
	journalRequest := journal.normalizeJournalRequest(request, trie.currentTime())
	if journal.groupCommitEnabled() {
		check, err := journal.idempotencyCheck(request)
		if err != nil {
			return commandError(err.Error())
		}
		job := &synchronousJournalJob{}
		job.commandJournalJob = commandJournalJob{
			trie:           trie,
			request:        request,
			journalRequest: journalRequest,
			idempotency:    check,
			operation:      operation,
			prepared:       true,
		}
		return journal.submitGroupCommit(job)
	}

	journal.mu.Lock()
	defer journal.mu.Unlock()

	check, err := journal.idempotencyCheck(request)
	if err != nil {
		return commandError(err.Error())
	}
	if response, duplicate, err := journal.idempotency.lookup(check); err != nil {
		return commandError(err.Error())
	} else if duplicate {
		return response
	}
	appendState, err := journal.appendLockedWithIdempotency(journalRequest, commandIdempotencyFingerprintData(check))
	if err != nil {
		return commandError(err.Error())
	}
	response := executePreparedInternalReplicationCommand(trie, request, operation)
	if !response.OK {
		if err := journal.rollbackAppendLocked(appendState); err != nil {
			return commandError(response.Message + "; failed to remove rejected journal entry: " + err.Error())
		}
	} else {
		journal.idempotency.remember(check, response, journal.lastSequenceLocked())
		journal.notifyCommandJournalSubscriptions(CommandJournalRecord{
			Sequence: journal.lastSequenceLocked(),
			Request:  journalRequest,
		})
	}
	return response
}

func (journal *CommandJournal) Replay(trie *HatTrie, afterSequence uint64) (uint64, error) {
	return journal.replayThrough(trie, afterSequence, 0)
}

// ReplayThrough replays journal entries after afterSequence through
// targetSequence. A target of zero replays through the current journal tail.
func (journal *CommandJournal) ReplayThrough(trie *HatTrie, afterSequence uint64, targetSequence uint64) (uint64, error) {
	return journal.replayThrough(trie, afterSequence, targetSequence)
}

// ReplayWithProgress replays journal entries and records an opt-in progress
// snapshot that can be polled with ReplayProgress from another goroutine.
// Existing Replay and ReplayThrough calls do not enable progress tracking.
func (journal *CommandJournal) ReplayWithProgress(trie *HatTrie, afterSequence uint64, targetSequence uint64) (uint64, error) {
	return journal.replayThroughWithProgress(trie, afterSequence, targetSequence, true)
}

// ReplayProgress returns the most recent ReplayWithProgress state. It is safe
// to call while replay is active; a zero value means no progress replay ran.
func (journal *CommandJournal) ReplayProgress() CommandJournalReplayProgress {
	if journal == nil {
		return CommandJournalReplayProgress{}
	}
	journal.replayProgressMu.RLock()
	state := journal.replayProgress
	journal.replayProgressMu.RUnlock()
	if state == nil {
		return CommandJournalReplayProgress{}
	}
	return state.snapshot()
}

func (journal *CommandJournal) replayThrough(trie *HatTrie, afterSequence uint64, targetSequence uint64) (uint64, error) {
	return journal.replayThroughWithProgress(trie, afterSequence, targetSequence, false)
}

func (journal *CommandJournal) replayThroughWithProgress(trie *HatTrie, afterSequence uint64, targetSequence uint64, trackProgress bool) (result uint64, err error) {
	if journal == nil {
		return 0, ErrNilCommandJournal
	}
	if trie == nil {
		return 0, ErrNilHatTrie
	}
	journal.mu.Lock()
	defer journal.mu.Unlock()

	if journal.closed {
		return 0, ErrCommandJournalClosed
	}
	var progress *commandJournalReplayProgressState
	if trackProgress {
		progress = newCommandJournalReplayProgress(afterSequence)
		journal.replayProgressMu.Lock()
		journal.replayProgress = progress
		journal.replayProgressMu.Unlock()
		defer func() { progress.finish(err) }()
	}
	var maxSequence uint64
	var compactedThrough uint64
	var totalEntries uint64
	if progress != nil {
		if _, err := scanCommandJournalSetWithEncryption(journal.path, journal.segmented(), journal.encryption, func(entry commandJournalEntry) error {
			if entry.Sequence > maxSequence {
				maxSequence = entry.Sequence
			}
			if entry.Checkpoint && entry.Sequence > compactedThrough {
				compactedThrough = entry.Sequence
			}
			if !entry.Checkpoint && entry.Sequence > afterSequence && (targetSequence == 0 || entry.Sequence <= targetSequence) {
				totalEntries++
			}
			return nil
		}); err != nil {
			return 0, err
		}
	} else {
		maxSequence = journal.lastSequenceLocked()
		compactedThrough = journal.compactedThrough
	}
	if progress != nil {
		progress.setTotal(totalEntries)
	}
	if afterSequence < compactedThrough {
		return 0, fmt.Errorf("%w: requested sequence %d is before compacted sequence %d", ErrCommandJournalCompacted, afterSequence, compactedThrough)
	}
	if targetSequence != 0 && targetSequence > maxSequence {
		return 0, fmt.Errorf("hatriecache: requested journal sequence %d exceeds latest sequence %d", targetSequence, maxSequence)
	}
	if targetSequence == 0 {
		targetSequence = maxSequence
	}
	if targetSequence < afterSequence {
		return 0, fmt.Errorf("hatriecache: requested journal sequence %d precedes snapshot sequence %d", targetSequence, afterSequence)
	}
	if _, err := scanCommandJournalSetWithEncryption(journal.path, journal.segmented(), journal.encryption, func(entry commandJournalEntry) error {
		if entry.Checkpoint {
			return nil
		}
		if entry.Sequence <= afterSequence || entry.Sequence > targetSequence {
			return nil
		}
		if progress != nil {
			progress.markCurrent(entry.Sequence)
		}
		if journal.idempotency.enabled() && strings.TrimSpace(entry.Request.IdempotencyKey) != "" {
			response := trie.ExecuteCommand(entry.Request)
			if !response.OK {
				return fmt.Errorf("hatriecache: replay command journal entry %d failed: %s", entry.Sequence, response.Message)
			}
			check, err := newCommandIdempotencyCheck(entry.Request)
			if err != nil {
				return fmt.Errorf("hatriecache: replay command journal entry %d idempotency check failed: %s", entry.Sequence, err)
			}
			journal.idempotency.remember(check, response, entry.Sequence)
		} else if err := executeCommandForReplay(trie, entry.Request); err != nil {
			return fmt.Errorf("hatriecache: replay command journal entry %d failed: %s", entry.Sequence, err)
		}
		if progress != nil {
			progress.markApplied(entry.Sequence)
		}
		return nil
	}); err != nil {
		return 0, err
	}
	journal.advanceSequenceLocked(maxSequence)
	return targetSequence, nil
}

func (journal *CommandJournal) Tail(afterSequence uint64, limit int) (CommandJournalTail, error) {
	if journal == nil {
		return CommandJournalTail{}, ErrNilCommandJournal
	}
	journal.mu.Lock()
	defer journal.mu.Unlock()

	if journal.closed {
		return CommandJournalTail{}, ErrCommandJournalClosed
	}
	if limit < 0 {
		return CommandJournalTail{}, errors.New("hatriecache: journal tail limit must be non-negative")
	}
	if limit > MaxCommandJournalTailLimit {
		return CommandJournalTail{}, fmt.Errorf("hatriecache: journal tail limit must be <= %d", MaxCommandJournalTailLimit)
	}
	tail, err := readCommandJournalTailSetWithEncryption(journal.path, journal.segmented(), afterSequence, limit, journal.encryption)
	if err != nil {
		return CommandJournalTail{}, err
	}
	if afterSequence < tail.CompactedThrough {
		tail.Entries = []CommandJournalRecord{}
		tail.HasMore = false
		return tail, fmt.Errorf("%w: requested sequence %d is before compacted sequence %d", ErrCommandJournalCompacted, afterSequence, tail.CompactedThrough)
	}
	return tail, nil
}

// SetProjectionWatermark records durable projection progress. Sequences may
// only advance and cannot exceed the journal's current tail, which prevents a
// projection from causing unprocessed records to be compacted.
func (journal *CommandJournal) SetProjectionWatermark(name string, sequence uint64) error {
	if journal == nil {
		return ErrNilCommandJournal
	}
	name = strings.TrimSpace(name)
	if name == "" {
		return errors.New("hatriecache: projection watermark name is required")
	}
	journal.mu.Lock()
	defer journal.mu.Unlock()
	if journal.closed {
		return ErrCommandJournalClosed
	}
	if sequence > journal.lastSequenceLocked() {
		return fmt.Errorf("hatriecache: projection watermark %q sequence %d exceeds journal tail %d", name, sequence, journal.lastSequenceLocked())
	}
	if prior, exists := journal.projectionWatermarks[name]; exists && sequence < prior {
		return fmt.Errorf("hatriecache: projection watermark %q cannot move backward from %d to %d", name, prior, sequence)
	}
	if journal.projectionWatermarks == nil {
		journal.projectionWatermarks = make(map[string]uint64)
	}
	journal.projectionWatermarks[name] = sequence
	return nil
}

// RemoveProjectionWatermark stops protecting journal history for name. It is
// intentionally explicit because a removed projection may require a rebuild.
func (journal *CommandJournal) RemoveProjectionWatermark(name string) bool {
	if journal == nil {
		return false
	}
	name = strings.TrimSpace(name)
	if name == "" {
		return false
	}
	journal.mu.Lock()
	defer journal.mu.Unlock()
	if journal.closed || journal.projectionWatermarks == nil {
		return false
	}
	if _, exists := journal.projectionWatermarks[name]; !exists {
		return false
	}
	delete(journal.projectionWatermarks, name)
	return true
}

// ProjectionWatermarks returns a sorted immutable status snapshot. Lag is the
// number of journal sequences after the projection's durable checkpoint.
func (journal *CommandJournal) ProjectionWatermarks() []CommandJournalProjectionWatermark {
	if journal == nil {
		return nil
	}
	journal.mu.Lock()
	defer journal.mu.Unlock()
	watermarks := make([]CommandJournalProjectionWatermark, 0, len(journal.projectionWatermarks))
	lastSequence := journal.lastSequenceLocked()
	for name, sequence := range journal.projectionWatermarks {
		lag := uint64(0)
		if lastSequence > sequence {
			lag = lastSequence - sequence
		}
		watermarks = append(watermarks, CommandJournalProjectionWatermark{Name: name, Sequence: sequence, Lag: lag})
	}
	sort.Slice(watermarks, func(left, right int) bool { return watermarks[left].Name < watermarks[right].Name })
	return watermarks
}

func (journal *CommandJournal) projectionRetentionThroughLocked() (uint64, bool) {
	var through uint64
	found := false
	for _, sequence := range journal.projectionWatermarks {
		if !found || sequence < through {
			through = sequence
			found = true
		}
	}
	return through, found
}

func (journal *CommandJournal) SaveSnapshot(trie *HatTrie, path string) error {
	return journal.SaveSnapshotWithFormat(trie, path, DefaultSnapshotFormat)
}

func (journal *CommandJournal) SaveSnapshotWithFormat(trie *HatTrie, path string, format SnapshotFormat) error {
	if journal == nil {
		return ErrNilCommandJournal
	}
	if trie == nil {
		return ErrNilHatTrie
	}
	format, err := ParseSnapshotFormat(string(format))
	if err != nil {
		return err
	}
	journal.snapshotMu.Lock()
	defer journal.snapshotMu.Unlock()
	journal.mu.Lock()
	if journal.closed {
		journal.mu.Unlock()
		return ErrCommandJournalClosed
	}
	journal.mu.Unlock()

	capture, sequence, err := trie.captureSnapshotStreamForStoreAtBarrier(nil, nil, journal.snapshotCaptureBarrier())
	if err != nil {
		return err
	}
	if err := writeFileAtomicStream(path, func(writer io.Writer) error {
		return writeStreamSnapshot(writer, sequence, format, capture)
	}); err != nil {
		return err
	}

	journal.mu.Lock()
	defer journal.mu.Unlock()
	if journal.closed {
		return ErrCommandJournalClosed
	}
	return journal.compactLocked(sequence)
}

// WriteSnapshotWithFormat writes a point-in-time snapshot without compacting the journal.
func (journal *CommandJournal) WriteSnapshotWithFormat(trie *HatTrie, writer io.Writer, format SnapshotFormat) (SnapshotMetadata, error) {
	if journal == nil {
		return SnapshotMetadata{}, ErrNilCommandJournal
	}
	if trie == nil {
		return SnapshotMetadata{}, ErrNilHatTrie
	}
	if writer == nil {
		return SnapshotMetadata{}, errors.New("hatriecache: snapshot writer is nil")
	}
	format, err := ParseSnapshotFormat(string(format))
	if err != nil {
		return SnapshotMetadata{}, err
	}
	journal.snapshotMu.Lock()
	defer journal.snapshotMu.Unlock()
	journal.mu.Lock()
	if journal.closed {
		journal.mu.Unlock()
		return SnapshotMetadata{}, ErrCommandJournalClosed
	}
	journal.mu.Unlock()

	capture, sequence, err := trie.captureSnapshotStreamForStoreAtBarrier(nil, nil, journal.snapshotCaptureBarrier())
	if err != nil {
		return SnapshotMetadata{}, err
	}
	if err := writeStreamSnapshot(writer, sequence, format, capture); err != nil {
		return SnapshotMetadata{}, err
	}
	return SnapshotMetadata{JournalSequence: sequence}, nil
}

func (journal *CommandJournal) snapshotCaptureBarrier() snapshotCaptureBarrier {
	return func() (uint64, func(), error) {
		journal.mu.Lock()
		if journal.closed {
			journal.mu.Unlock()
			return 0, nil, ErrCommandJournalClosed
		}
		return journal.lastSequenceLocked(), journal.mu.Unlock, nil
	}
}

// ReplaceWithSnapshot replaces in-memory data, then resets the local journal
// sequence to the snapshot's source checkpoint.
func (journal *CommandJournal) ReplaceWithSnapshot(trie *HatTrie, path string) (SnapshotMetadata, error) {
	if journal == nil {
		return SnapshotMetadata{}, ErrNilCommandJournal
	}
	if trie == nil {
		return SnapshotMetadata{}, ErrNilHatTrie
	}
	journal.snapshotMu.Lock()
	defer journal.snapshotMu.Unlock()

	journal.mu.Lock()
	defer journal.mu.Unlock()
	if journal.closed {
		return SnapshotMetadata{}, ErrCommandJournalClosed
	}
	metadata, err := trie.LoadSnapshotWithMetadata(path)
	if err != nil {
		return SnapshotMetadata{}, err
	}
	if err := journal.resetToCheckpointLocked(metadata.JournalSequence); err != nil {
		return SnapshotMetadata{}, err
	}
	return metadata, nil
}

// ReplaceWithPersistentStore replaces the complete in-memory keyspace from an
// eagerly loaded store, then resets the local journal to the source checkpoint.
// The caller may close and remove the source store after this method returns.
func (journal *CommandJournal) ReplaceWithPersistentStore(trie *HatTrie, store PersistentStore, sequence uint64) (int, error) {
	if journal == nil {
		return 0, ErrNilCommandJournal
	}
	if trie == nil {
		return 0, ErrNilHatTrie
	}
	if store == nil {
		return 0, errors.New("hatriecache: persistent recovery store is nil")
	}
	journal.snapshotMu.Lock()
	defer journal.snapshotMu.Unlock()

	journal.mu.Lock()
	defer journal.mu.Unlock()
	if journal.closed {
		return 0, ErrCommandJournalClosed
	}
	loaded, err := store.Load(trie)
	if err != nil {
		return 0, err
	}
	if err := journal.resetToCheckpointLocked(sequence); err != nil {
		return 0, err
	}
	return loaded, nil
}

func (journal *CommandJournal) Sequence() uint64 {
	if journal == nil {
		return 0
	}
	journal.mu.Lock()
	defer journal.mu.Unlock()

	return journal.lastSequenceLocked()
}

// WithPersistenceBarrier runs persist while journal appends and applications
// are paused. The callback receives the latest fully applied sequence, allowing
// persistent data and its replay watermark to be committed atomically.
func (journal *CommandJournal) WithPersistenceBarrier(persist func(uint64) error) error {
	if journal == nil {
		return ErrNilCommandJournal
	}
	if persist == nil {
		return errors.New("hatriecache: persistence barrier callback is nil")
	}
	journal.mu.Lock()
	defer journal.mu.Unlock()
	if journal.closed {
		return ErrCommandJournalClosed
	}
	return persist(journal.lastSequenceLocked())
}

// WithReadFence runs read while journaled mutations are paused and returns the
// sequence after the read succeeds. A caller can pass that sequence as
// CommandJournalSubscribeOptions.AfterSequence without leaving a gap between
// a point read and the following subscription. The callback must not call
// journal methods that acquire journal.mu or mutate the trie through a
// different, non-journaled path.
func (journal *CommandJournal) WithReadFence(read func() error) (uint64, error) {
	if journal == nil {
		return 0, ErrNilCommandJournal
	}
	if read == nil {
		return 0, errors.New("hatriecache: read fence callback is nil")
	}
	journal.mu.Lock()
	defer journal.mu.Unlock()
	if journal.closed {
		return 0, ErrCommandJournalClosed
	}
	if err := read(); err != nil {
		return 0, err
	}
	return journal.lastSequenceLocked(), nil
}

func (journal *CommandJournal) appendLocked(request CacheCommandRequest) (commandJournalAppendState, error) {
	return journal.appendLockedWithIdempotency(request, nil)
}

func (journal *CommandJournal) appendLockedWithIdempotency(request CacheCommandRequest, fingerprint []byte) (commandJournalAppendState, error) {
	appendState, err := journal.appendWithoutSyncLockedWithIdempotency(request, fingerprint)
	if err != nil {
		return commandJournalAppendState{}, journal.rollbackFailedAppendLocked(appendState, err)
	}
	if err := journal.syncLocked(); err != nil {
		return commandJournalAppendState{}, journal.rollbackFailedAppendLocked(appendState, err)
	}
	return appendState, nil
}

func (journal *CommandJournal) currentAppendStateLocked() (commandJournalAppendState, error) {
	if err := journal.ensureAppendFileLocked(); err != nil {
		return commandJournalAppendState{}, err
	}
	if err := journal.rotateSegmentIfFullLocked(); err != nil {
		return commandJournalAppendState{}, err
	}
	info, err := journal.file.Stat()
	if err != nil {
		return commandJournalAppendState{}, err
	}
	return commandJournalAppendState{
		offset:            info.Size(),
		nextSequence:      journal.nextSequence,
		sequenceExhausted: journal.sequenceExhausted,
	}, nil
}

func (journal *CommandJournal) appendWithoutSyncLocked(request CacheCommandRequest) (commandJournalAppendState, error) {
	return journal.appendWithoutSyncLockedWithIdempotency(request, nil)
}

func (journal *CommandJournal) appendWithoutSyncLockedWithIdempotency(request CacheCommandRequest, fingerprint []byte) (commandJournalAppendState, error) {
	appendState, err := journal.currentAppendStateLocked()
	if err != nil {
		return commandJournalAppendState{}, err
	}
	_, err = journal.writeWithoutSyncLockedWithIdempotency(request, fingerprint)
	return appendState, err
}

func (journal *CommandJournal) writeWithoutSyncLocked(request CacheCommandRequest) (int, error) {
	return journal.writeWithoutSyncLockedWithIdempotency(request, nil)
}

func (journal *CommandJournal) writeWithoutSyncLockedWithIdempotency(request CacheCommandRequest, fingerprint []byte) (int, error) {
	n, _, err := journal.writeWithOutboxWithoutSyncLockedAndIdempotency(request, nil, fingerprint)
	return n, err
}

func (journal *CommandJournal) writeWithOutboxWithoutSyncLocked(request CacheCommandRequest, outbox *replicationOutboxJob) (int, uint64, error) {
	return journal.writeWithOutboxWithoutSyncLockedAndIdempotency(request, outbox, nil)
}

func (journal *CommandJournal) writeWithOutboxWithoutSyncLockedAndIdempotency(request CacheCommandRequest, outbox *replicationOutboxJob, fingerprint []byte) (int, uint64, error) {
	sequence, err := journal.nextAppendSequenceLocked()
	if err != nil {
		return 0, 0, err
	}
	if outbox != nil {
		if outbox.ID == 0 {
			outbox.ID = sequence
		}
		outbox.JournalSequence = sequence
	}
	// Both encoders consume the fingerprint synchronously. Only the
	// independently encoded bytes reach the record writer.
	entry := commandJournalEntry{
		Version:                commandJournalVersion,
		Sequence:               sequence,
		Request:                request,
		IdempotencyFingerprint: fingerprint,
		Outbox:                 outbox,
	}
	data, err := marshalCommandJournalEntry(entry, journal.format)
	if err != nil {
		return 0, 0, err
	}

	n, err := journal.encryptor.WriteRecord(journal.file, data)
	if err != nil {
		return n, 0, err
	}
	if n != len(data) {
		return n, 0, io.ErrShortWrite
	}
	journal.markAppendedLocked(sequence)
	if outbox != nil && (journal.outboxRetainFrom == 0 || sequence < journal.outboxRetainFrom) {
		journal.outboxRetainFrom = sequence
	}
	return n, sequence, nil
}

func (journal *CommandJournal) acknowledgeOutboxThrough(sequence uint64) {
	if journal == nil || sequence == ^uint64(0) {
		return
	}
	journal.mu.Lock()
	defer journal.mu.Unlock()
	if journal.outboxRetainFrom == 0 || journal.outboxRetainFrom <= sequence {
		journal.outboxRetainFrom = sequence + 1
	}
}

func (journal *CommandJournal) setOutboxAcknowledgedThrough(sequence uint64) {
	if journal == nil {
		return
	}
	journal.mu.Lock()
	defer journal.mu.Unlock()
	if sequence == ^uint64(0) {
		journal.outboxRetainFrom = sequence
		return
	}
	journal.outboxRetainFrom = sequence + 1
}

func (journal *CommandJournal) visitOutboxJobsAfter(afterSequence uint64, visit func(replicationOutboxJob) error) error {
	if journal == nil {
		return ErrNilCommandJournal
	}
	journal.mu.Lock()
	defer journal.mu.Unlock()
	if journal.closed {
		return ErrCommandJournalClosed
	}
	_, err := scanCommandJournalSetWithEncryption(journal.path, journal.segmented(), journal.encryption, func(entry commandJournalEntry) error {
		if entry.Sequence <= afterSequence || entry.Outbox == nil {
			return nil
		}
		return visit(*entry.Outbox)
	})
	return err
}

func nextJournalReference(jobs []replicationJob, i int) int {
	for i < len(jobs) && (jobs[i].journalSeq == 0 || len(jobs[i].tasks) != 0) {
		i++
	}
	return i
}

func resolveJournalReplicationJobs(journal *CommandJournal, jobs []replicationJob) []replicationJob {
	if journal == nil || len(jobs) == 0 {
		return jobs
	}
	cursor := nextJournalReference(jobs, 0)
	if cursor == len(jobs) {
		return jobs
	}
	// The journal validates increasing sequences before each visit. Only
	// out-of-order references need an index to match that stream.
	var wanted map[uint64][]int
	previous := jobs[cursor].journalSeq
	for i := nextJournalReference(jobs, cursor+1); i < len(jobs); i = nextJournalReference(jobs, i+1) {
		if jobs[i].journalSeq < previous {
			wanted = make(map[uint64][]int)
			for j := cursor; j < len(jobs); j = nextJournalReference(jobs, j+1) {
				seq := jobs[j].journalSeq
				wanted[seq] = append(wanted[seq], j)
			}
			break
		}
		previous = jobs[i].journalSeq
	}
	journal.mu.Lock()
	defer journal.mu.Unlock()
	if journal.closed {
		return jobs
	}
	// This lookup keeps partial results on scan errors. Once no references
	// remain, stop the visitor without decoding unrelated later records.
	_, _ = scanCommandJournalSetWithEncryption(journal.path, journal.segmented(), journal.encryption, func(entry commandJournalEntry) error {
		if entry.Outbox == nil {
			return nil
		}
		if wanted == nil {
			for cursor < len(jobs) && jobs[cursor].journalSeq < entry.Sequence {
				cursor = nextJournalReference(jobs, cursor+1)
			}
			if cursor == len(jobs) {
				return io.EOF
			}
			if jobs[cursor].journalSeq != entry.Sequence {
				return nil
			}
			resolved := entry.Outbox.decodedReplicationJob()
			for cursor < len(jobs) && jobs[cursor].journalSeq == entry.Sequence {
				resolved.id = jobs[cursor].id
				resolved.journalSeq = entry.Sequence
				jobs[cursor] = resolved
				cursor = nextJournalReference(jobs, cursor+1)
			}
			if cursor == len(jobs) {
				return io.EOF
			}
		} else if indexes := wanted[entry.Sequence]; len(indexes) != 0 {
			resolved := entry.Outbox.decodedReplicationJob()
			for _, index := range indexes {
				resolved.id = jobs[index].id
				resolved.journalSeq = entry.Sequence
				jobs[index] = resolved
			}
			delete(wanted, entry.Sequence)
			if len(wanted) == 0 {
				return io.EOF
			}
		}
		return nil
	})
	return jobs
}

func (journal *CommandJournal) syncLocked() error {
	if journal.syncHook != nil {
		return journal.syncHook()
	}
	if journal.file == nil {
		return ErrCommandJournalClosed
	}
	return journal.file.Sync()
}

func (journal *CommandJournal) rollbackFailedAppendLocked(state commandJournalAppendState, cause error) error {
	if err := journal.rollbackAppendLocked(state); err != nil {
		return errors.Join(cause, err)
	}
	return cause
}

func (journal *CommandJournal) rollbackAppendLocked(state commandJournalAppendState) error {
	if err := journal.rollbackAppendWithoutSyncLocked(state); err != nil {
		return err
	}
	return journal.syncLocked()
}

func (journal *CommandJournal) rollbackAppendWithoutSyncLocked(state commandJournalAppendState) error {
	if journal.file == nil {
		return ErrCommandJournalClosed
	}
	if err := journal.file.Truncate(state.offset); err != nil {
		return err
	}
	if _, err := journal.file.Seek(state.offset, io.SeekStart); err != nil {
		return err
	}
	journal.nextSequence = state.nextSequence
	journal.sequenceExhausted = state.sequenceExhausted
	return nil
}

func (journal *CommandJournal) compactLocked(throughSequence uint64) error {
	if journal.segmented() {
		return journal.rotateSegmentLocked(true)
	}
	if journal.outboxRetainFrom > 0 && throughSequence >= journal.outboxRetainFrom {
		throughSequence = journal.outboxRetainFrom - 1
	}
	if projectionThrough, protected := journal.projectionRetentionThroughLocked(); protected && throughSequence > projectionThrough {
		throughSequence = projectionThrough
	}
	if err := journal.closeAppendFileLocked(); err != nil {
		return err
	}

	if err := writeCommandJournalCompactedWithFormatAndEncryption(journal.path, throughSequence, journal.format, journal.encryptor, journal.encryption); err != nil {
		if reopenErr := journal.ensureAppendFileLocked(); reopenErr != nil {
			return errors.Join(err, reopenErr)
		}
		return err
	}
	if err := journal.ensureAppendFileLocked(); err != nil {
		return err
	}
	journal.compactedThrough = throughSequence
	return nil
}

func (journal *CommandJournal) resetToCheckpointLocked(sequence uint64) error {
	if err := journal.closeAppendFileLocked(); err != nil {
		return err
	}
	if journal.segmented() {
		if err := os.RemoveAll(commandJournalSegmentDir(journal.path)); err != nil {
			return err
		}
	}
	if err := writeCommandJournalCheckpointWithFormatAndEncryption(journal.path, sequence, journal.format, journal.encryptor); err != nil {
		if reopenErr := journal.ensureAppendFileLocked(); reopenErr != nil {
			return errors.Join(err, reopenErr)
		}
		return err
	}
	if sequence == ^uint64(0) {
		journal.nextSequence = sequence
		journal.sequenceExhausted = true
	} else {
		journal.nextSequence = sequence + 1
		journal.sequenceExhausted = false
	}
	journal.compactedThrough = sequence
	journal.activeSegmentStart = journal.nextSequence
	return journal.ensureAppendFileLocked()
}

func writeCommandJournalCheckpointWithFormat(path string, sequence uint64, format CommandJournalFormat) error {
	return writeCommandJournalCheckpointWithFormatAndEncryption(path, sequence, format, nil)
}

func writeCommandJournalCheckpointWithFormatAndEncryption(path string, sequence uint64, format CommandJournalFormat, encryptor *hatJournal.RecordEncryptor) error {
	return writeFileAtomicStream(path, func(writer io.Writer) error {
		if sequence == 0 {
			return nil
		}
		return writeCommandJournalEntryWithEncryption(writer, commandJournalEntry{
			Version:    commandJournalVersion,
			Sequence:   sequence,
			Checkpoint: true,
		}, format, encryptor)
	})
}

// InstallCommandJournalCheckpoint resets an offline journal file and removes
// any retained segment sidecars before the journal is opened.
func InstallCommandJournalCheckpoint(path string, format CommandJournalFormat, sequence uint64) error {
	return installCommandJournalCheckpoint(path, format, sequence, nil)
}

// InstallCommandJournalCheckpointWithOptions resets an offline journal file
// using the requested format and optional journal encryption.
func InstallCommandJournalCheckpointWithOptions(path string, options CommandJournalOptions, sequence uint64) error {
	normalized, err := hatJournal.ValidateOptions(options)
	if err != nil {
		return err
	}
	var encryptor *hatJournal.RecordEncryptor
	if normalized.Encryption.Enabled() {
		encryptor, err = hatJournal.NewRecordEncryptor(normalized.Encryption)
		if err != nil {
			return err
		}
	}
	return installCommandJournalCheckpoint(path, normalized.Format, sequence, encryptor)
}

func installCommandJournalCheckpoint(path string, format CommandJournalFormat, sequence uint64, encryptor *hatJournal.RecordEncryptor) error {
	path = strings.TrimSpace(path)
	if path == "" {
		return errors.New("hatriecache: command journal path is required")
	}
	format, err := ParseCommandJournalFormat(string(format))
	if err != nil {
		return err
	}
	if err := os.RemoveAll(commandJournalSegmentDir(path)); err != nil {
		return err
	}
	return writeCommandJournalCheckpointWithFormatAndEncryption(path, sequence, format, encryptor)
}

func writeCommandJournalCompacted(path string, throughSequence uint64) error {
	return writeCommandJournalCompactedWithFormat(path, throughSequence, DefaultCommandJournalFormat)
}

func writeCommandJournalCompactedWithFormat(path string, throughSequence uint64, format CommandJournalFormat) error {
	return writeCommandJournalCompactedWithFormatAndEncryption(path, throughSequence, format, nil, hatJournal.EncryptionOptions{})
}

func writeCommandJournalCompactedWithFormatAndEncryption(path string, throughSequence uint64, format CommandJournalFormat, encryptor *hatJournal.RecordEncryptor, encryption hatJournal.EncryptionOptions) error {
	return writeFileAtomicStream(path, func(writer io.Writer) error {
		if throughSequence > 0 {
			if err := writeCommandJournalEntryWithEncryption(writer, commandJournalEntry{
				Version:    commandJournalVersion,
				Sequence:   throughSequence,
				Checkpoint: true,
			}, format, encryptor); err != nil {
				return err
			}
		}
		_, err := scanCommandJournalEntriesWithEncryption(path, encryption, func(entry commandJournalEntry) error {
			if entry.Checkpoint || entry.Sequence <= throughSequence {
				return nil
			}
			return writeCommandJournalEntryWithEncryption(writer, entry, format, encryptor)
		})
		return err
	})
}

func writeCommandJournalEntry(writer io.Writer, entry commandJournalEntry, format CommandJournalFormat) error {
	return writeCommandJournalEntryWithEncryption(writer, entry, format, nil)
}

func writeCommandJournalEntryWithEncryption(writer io.Writer, entry commandJournalEntry, format CommandJournalFormat, encryptor *hatJournal.RecordEncryptor) error {
	payload, err := marshalCommandJournalEntry(entry, format)
	if err != nil {
		return err
	}
	_, err = encryptor.WriteRecord(writer, payload)
	return err
}

func (journal *CommandJournal) ensureAppendFileLocked() error {
	if journal.closed {
		return ErrCommandJournalClosed
	}
	if journal.file != nil {
		return nil
	}
	file, err := openCommandJournalAppendFile(journal.path)
	if err != nil {
		return err
	}
	journal.file = file
	if journal.segmented() {
		info, err := file.Stat()
		if err != nil {
			_ = file.Close()
			journal.file = nil
			return err
		}
		if info.Size() == 0 {
			sequence := journal.lastSequenceLocked()
			if sequence > 0 {
				if err := journal.writeCheckpointWithoutSyncLocked(sequence); err != nil {
					_ = file.Close()
					journal.file = nil
					return err
				}
			}
			journal.activeSegmentStart = journal.nextSequence
		}
	}
	return nil
}

func (journal *CommandJournal) closeAppendFileLocked() error {
	if journal.file == nil {
		return nil
	}
	file := journal.file
	journal.file = nil
	return file.Close()
}

func openCommandJournalAppendFile(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
}

func (journal *CommandJournal) lastSequenceLocked() uint64 {
	if journal.sequenceExhausted {
		return ^uint64(0)
	}
	if journal.nextSequence == 0 {
		return 0
	}
	return journal.nextSequence - 1
}

func (journal *CommandJournal) advanceSequenceLocked(maxSequence uint64) {
	if maxSequence == 0 || journal.sequenceExhausted || maxSequence <= journal.lastSequenceLocked() {
		return
	}
	if maxSequence == ^uint64(0) {
		journal.nextSequence = ^uint64(0)
		journal.sequenceExhausted = true
		return
	}
	journal.nextSequence = maxSequence + 1
}

func (journal *CommandJournal) nextAppendSequenceLocked() (uint64, error) {
	if journal.sequenceExhausted || journal.nextSequence == 0 {
		return 0, ErrCommandJournalSequenceExhausted
	}
	return journal.nextSequence, nil
}

func (journal *CommandJournal) markAppendedLocked(sequence uint64) {
	if sequence == ^uint64(0) {
		journal.sequenceExhausted = true
		return
	}
	journal.nextSequence = sequence + 1
}

func scanCommandJournalEntries(path string, visit func(commandJournalEntry) error) (int64, error) {
	return scanCommandJournalEntriesWithEncryption(path, hatJournal.EncryptionOptions{}, visit)
}

func scanCommandJournalEntriesWithEncryption(path string, encryption hatJournal.EncryptionOptions, visit func(commandJournalEntry) error) (int64, error) {
	file, reader, compression, err := hatJournal.OpenReaderWithEncryption(path, encryption)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer file.Close()

	var validBytes int64
	validPhysicalBytes := int64(-1)
	var previousSequence uint64
	var hasPreviousSequence bool
	var readBuffer commandJournalReadBuffer
	for {
		entry, bytesRead, complete, err := readCommandJournalEntryBuffered(reader, &readBuffer)
		if err != nil {
			return 0, err
		}
		if !complete {
			if compression != CommandJournalSegmentCompressionNone && bytesRead == 0 {
				info, err := os.Stat(path)
				if err != nil {
					return 0, err
				}
				return info.Size(), nil
			}
			if physical, ok := file.(interface{ PhysicalBytes() int64 }); ok {
				physicalBytes := physical.PhysicalBytes()
				if physicalBytes >= 0 && validPhysicalBytes < 0 {
					validPhysicalBytes = physicalBytes
				}
				if validPhysicalBytes >= 0 {
					return validPhysicalBytes, nil
				}
			}
			return validBytes, nil
		}
		if err := validateCommandJournalEntrySequence(previousSequence, hasPreviousSequence, entry); err != nil {
			return 0, err
		}
		if visit != nil {
			if err := visit(entry); err != nil {
				return validBytes, err
			}
		}
		if physical, ok := file.(interface{ PhysicalBytes() int64 }); ok {
			physicalBytes := physical.PhysicalBytes()
			if physicalBytes >= 0 {
				validPhysicalBytes = physicalBytes
				validBytes = validPhysicalBytes
			} else {
				validBytes += int64(bytesRead)
			}
		} else {
			validBytes += int64(bytesRead)
		}
		previousSequence = entry.Sequence
		hasPreviousSequence = true
	}
}

type commandJournalReadBuffer struct {
	payload []byte
}

func readCommandJournalEntry(reader *bufio.Reader) (commandJournalEntry, int, bool, error) {
	return readCommandJournalEntryBuffered(reader, nil)
}

func readCommandJournalEntryBuffered(reader *bufio.Reader, buffer *commandJournalReadBuffer) (commandJournalEntry, int, bool, error) {
	header, err := reader.Peek(len(commandJournalBinaryMagic))
	if err != nil {
		if errors.Is(err, io.EOF) {
			return readCommandJournalJSONEntry(reader)
		}
		return commandJournalEntry{}, 0, false, err
	}
	if bytes.Equal(header, commandJournalBinaryMagic) {
		return readCommandJournalBinaryEntry(reader, buffer)
	}
	return readCommandJournalJSONEntry(reader)
}

func readCommandJournalJSONEntry(reader *bufio.Reader) (commandJournalEntry, int, bool, error) {
	record, bytesRead, complete, err := readCommandJournalJSONRecord(reader)
	if err != nil || !complete {
		return commandJournalEntry{}, bytesRead, complete, err
	}
	entry, err := decodeCommandJournalEntryJSON(record)
	if err != nil {
		return commandJournalEntry{}, 0, false, err
	}
	return entry, bytesRead, true, nil
}

func readCommandJournalJSONRecord(reader *bufio.Reader) ([]byte, int, bool, error) {
	return readCommandJournalJSONRecordLimited(reader, maxCommandJournalJSONRecordBytes)
}

func readCommandJournalJSONRecordLimited(reader *bufio.Reader, limit int) ([]byte, int, bool, error) {
	if limit <= 0 {
		return nil, 0, false, errCommandJournalJSONRecordTooLarge
	}
	var record []byte
	bytesRead := 0
	for {
		fragment, err := reader.ReadSlice('\n')
		bytesRead += len(fragment)
		if bytesRead > limit {
			return nil, bytesRead, false, errCommandJournalJSONRecordTooLarge
		}
		if err == nil {
			if record == nil {
				return fragment, bytesRead, true, nil
			}
			record = append(record, fragment...)
			return record, bytesRead, true, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			record = append(record, fragment...)
			continue
		}
		if errors.Is(err, io.EOF) {
			return nil, 0, false, nil
		}
		return nil, 0, false, err
	}
}

func readCommandJournalBinaryEntry(reader *bufio.Reader, buffer *commandJournalReadBuffer) (commandJournalEntry, int, bool, error) {
	bytesRead, err := reader.Discard(len(commandJournalBinaryMagic))
	if err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return commandJournalEntry{}, 0, false, nil
		}
		return commandJournalEntry{}, 0, false, err
	}
	size, sizeBytes, complete, err := readCommandJournalRecordSize(reader)
	if err != nil || !complete {
		return commandJournalEntry{}, 0, complete, err
	}
	bytesRead += len(sizeBytes)
	if err := validateCommandJournalBinaryRecordSize(size); err != nil {
		return commandJournalEntry{}, 0, false, err
	}
	payload := commandJournalPayloadBuffer(buffer, int(size))
	if _, err := io.ReadFull(reader, payload); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return commandJournalEntry{}, 0, false, nil
		}
		return commandJournalEntry{}, 0, false, err
	}
	bytesRead += len(payload)
	entry, err := decodeCommandJournalEntryBinaryPayload(payload)
	if err != nil {
		return commandJournalEntry{}, 0, false, err
	}
	return entry, bytesRead, true, nil
}

func commandJournalPayloadBuffer(buffer *commandJournalReadBuffer, size int) []byte {
	if buffer == nil || size > maxCommandJournalReusablePayloadBufferBytes {
		return make([]byte, size)
	}
	if size > cap(buffer.payload) || cap(buffer.payload) > maxCommandJournalReusablePayloadBufferBytes {
		buffer.payload = make([]byte, size)
	} else {
		buffer.payload = buffer.payload[:size]
	}
	return buffer.payload
}

func validateCommandJournalBinaryRecordSize(size uint64) error {
	if size > maxCommandJournalBinaryRecordBytes || size > uint64(int(^uint(0)>>1)) {
		return errCommandJournalBinaryRecordTooLarge
	}
	return nil
}

func readCommandJournalRecordSize(reader *bufio.Reader) (uint64, []byte, bool, error) {
	var raw []byte
	for shift := uint(0); shift < 64; shift += 7 {
		value, err := reader.ReadByte()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return 0, nil, false, nil
			}
			return 0, nil, false, err
		}
		raw = append(raw, value)
		if value < 0x80 {
			size, n := binary.Uvarint(raw)
			if n <= 0 {
				return 0, nil, false, errors.New("hatriecache: invalid binary command journal record size")
			}
			return size, raw, true, nil
		}
	}
	return 0, nil, false, errors.New("hatriecache: invalid binary command journal record size")
}

func readCommandJournalTail(path string, afterSequence uint64, limit int) (CommandJournalTail, error) {
	tail := CommandJournalTail{Entries: []CommandJournalRecord{}}
	if limit > 0 {
		tail.Limit = limit
		tail.Entries = make([]CommandJournalRecord, 0, limit)
	}

	if _, err := scanCommandJournalEntries(path, func(entry commandJournalEntry) error {
		if entry.Sequence > tail.LastSequence {
			tail.LastSequence = entry.Sequence
		}
		if entry.Checkpoint && entry.Sequence > tail.CompactedThrough {
			tail.CompactedThrough = entry.Sequence
		}
		if entry.Checkpoint || entry.Sequence <= afterSequence {
			return nil
		}
		if limit > 0 && len(tail.Entries) >= limit {
			tail.HasMore = true
			return nil
		}
		tail.Entries = append(tail.Entries, CommandJournalRecord{
			Sequence: entry.Sequence,
			Request:  entry.Request,
		})
		return nil
	}); err != nil {
		return CommandJournalTail{}, err
	}
	return tail, nil
}

func validateCommandJournalEntryRequest(entry commandJournalEntry) error {
	if entry.Checkpoint {
		if commandJournalRequestEmpty(entry.Request) && strings.TrimSpace(entry.Request.IdempotencyKey) == "" && entry.Outbox == nil {
			return nil
		}
		return errors.New("hatriecache: command journal checkpoint cannot include a request or outbox job")
	}
	if !commandShouldJournal(entry.Request) {
		return errors.New("hatriecache: command journal entry request is not journalable")
	}
	if entry.Outbox != nil && (entry.Outbox.ID == 0 || entry.Outbox.JournalSequence != entry.Sequence || len(entry.Outbox.Tasks) == 0) {
		return errors.New("hatriecache: command journal outbox job must contain exact tasks for its sequence")
	}
	return nil
}

func commandJournalRequestEmpty(request CacheCommandRequest) bool {
	return strings.TrimSpace(request.Command) == "" &&
		strings.TrimSpace(request.Key) == "" &&
		request.Value == "" &&
		len(request.Values) == 0 &&
		request.Subkey == "" &&
		len(request.Pairs) == 0 &&
		request.Priority == nil &&
		request.TTLSeconds == nil &&
		request.UnixSeconds == nil
}

func validateCommandJournalEntrySequence(previous uint64, hasPrevious bool, entry commandJournalEntry) error {
	if !hasPrevious {
		if entry.Checkpoint || entry.Sequence == 1 {
			return nil
		}
		return fmt.Errorf("hatriecache: command journal starts at sequence %d without checkpoint", entry.Sequence)
	}
	if previous == ^uint64(0) {
		return fmt.Errorf("hatriecache: command journal sequence %d follows exhausted sequence", entry.Sequence)
	}
	expected := previous + 1
	if entry.Sequence != expected {
		return fmt.Errorf("hatriecache: command journal sequence %d does not continue after %d", entry.Sequence, previous)
	}
	return nil
}

func commandShouldJournal(request CacheCommandRequest) bool {
	command := strings.ToUpper(strings.TrimSpace(request.Command))
	if command == "" {
		return false
	}
	if command == "BATCH" {
		return commandBatchShouldJournal(request)
	}
	key := strings.TrimSpace(request.Key)
	if key == "" {
		return false
	}

	switch command {
	case "SET", "SETSTR":
		response, ok := validateOptionalCommandExpiration(request.TTLSeconds, request.UnixSeconds)
		return !ok || response.OK
	case "SETX", "SETSTRX":
		_, ok := requirePositiveTTL(request.TTLSeconds)
		return ok
	case "SETINT":
		if _, ok := parseCommandInt32(request.Value); !ok {
			return false
		}
		response, ok := validateOptionalCommandExpiration(request.TTLSeconds, request.UnixSeconds)
		return !ok || response.OK
	case "SETINTX":
		if _, ok := parseCommandInt32(request.Value); !ok {
			return false
		}
		_, ok := requirePositiveTTL(request.TTLSeconds)
		return ok
	case "INC":
		_, ok := parseCommandIncrement(request.Value)
		return ok
	case "DEL":
		return true
	case "INTERNALSET":
		_, err := commandSnapshotOperation(key, request.Value)
		return err == nil
	case "INTERNALDEL":
		return true
	case "EXPIRE":
		_, ok := requirePositiveTTL(request.TTLSeconds)
		return ok
	case "EXPIREAT":
		_, ok := commandExpireAt(request)
		return ok
	case "PUTMAP":
		_, ok := commandMapFields(request)
		return ok
	case "TAKEMAP":
		return strings.TrimSpace(request.Subkey) != ""
	case "PUSHSLICE":
		_, ok := commandSliceValues(request)
		return ok
	case "POPSLICE", "SHIFTSLICE":
		return true
	case "ADDSET", "REMSET":
		_, ok := commandSliceValues(request)
		return ok
	case "PUSHPQ", "PUSHPRIORITY":
		if _, ok := commandPriority(request); !ok {
			return false
		}
		_, ok := commandSliceValues(request)
		return ok
	case "POPPQ", "POPPRIORITY":
		return true
	case "CREATEBF", "RESERVEBF", "BFRESERVE":
		_, _, err := commandBloomFilterConfig(request)
		return err == nil
	case "ADDBF", "BFADD":
		_, ok := commandSliceValues(request)
		return ok
	case "CREATECF", "RESERVECF", "CFRESERVE":
		_, _, err := commandCuckooFilterConfig(request)
		return err == nil
	case "ADDCF", "CFADD", "DELCF", "REMCF", "CFDEL":
		_, ok := commandSliceValues(request)
		return ok
	case "CREATEXF", "RESERVEXF", "XFRESERVE", "CREATEXOR":
		_, err := commandXorFilterExpectedItems(request)
		return err == nil
	case "ADDXF", "XFADD":
		_, ok := commandSliceValues(request)
		return ok
	case "BUILDXF", "XFBUILD":
		return true
	case "CREATERB", "CREATEROARING", "RBRESERVE":
		return true
	case "ADDRB", "RBADD", "REMRB", "DELRB", "RBREM", "RBDEL":
		_, err := roaringBitmapValuesFromCommand(request)
		return err == nil
	case "CREATESB", "CREATESPARSEBITSET", "SBRESERVE":
		return true
	case "ADDSB", "SBADD", "REMSB", "DELSB", "SBREM", "SBDEL":
		_, err := sparseBitsetValuesFromCommand(request)
		return err == nil
	case "CREATERT", "CREATERADIX", "RTCREATE":
		return true
	case "PUTRT", "RTPUT":
		_, ok := commandRadixTreeFields(request)
		return ok
	case "DELRT", "REMRT", "RTDEL", "RTREM":
		return strings.TrimSpace(request.Subkey) != ""
	case "CREATECMS", "RESERVECMS", "CMSRESERVE":
		_, _, err := commandCountMinSketchConfig(request)
		return err == nil
	case "INCRCMS", "ADDCMS", "CMSADD":
		if _, ok := commandSliceValues(request); !ok {
			return false
		}
		_, err := commandCountMinSketchIncrement(request)
		return err == nil
	case "CREATEHLL", "RESERVEHLL", "HLLRESERVE":
		_, err := commandHyperLogLogPrecision(request)
		return err == nil
	case "ADDHLL", "HLLADD":
		_, ok := commandSliceValues(request)
		return ok
	case "CREATETOPK", "RESERVETOPK", "TOPKRESERVE":
		_, err := commandTopKCapacity(request)
		return err == nil
	case "ADDTOPK", "TOPKADD":
		if _, ok := commandSliceValues(request); !ok {
			return false
		}
		_, err := commandTopKCount(request)
		return err == nil
	case "CREATERS", "CREATESAMPLE", "RESERVERS", "RSRESERVE":
		_, err := commandReservoirSampleCapacity(request)
		return err == nil
	case "ADDRS", "RSADD":
		_, ok := commandSliceValues(request)
		return ok
	case "CREATEQ", "CREATEQS", "CREATEQUANTILE", "RESERVEQ", "QSRESERVE":
		_, err := commandQuantileSketchEpsilon(request)
		return err == nil
	case "ADDQ", "ADDQS", "QADD", "QSADD":
		_, err := quantileSketchValuesFromCommand(request)
		return err == nil
	case "CREATEFW", "CREATEFENWICK", "RESERVEFW", "FWRESERVE":
		_, err := commandFenwickTreeSize(request)
		return err == nil
	case "ADDFW", "FWADD":
		_, _, err := commandFenwickTreeUpdate(request)
		return err == nil
	default:
		return false
	}
}

func commandBatchShouldJournal(request CacheCommandRequest) bool {
	for _, payload := range request.Batch {
		if commandShouldJournal(payload) {
			return true
		}
	}
	return false
}

func normalizeJournalRequest(request CacheCommandRequest, now time.Time) CacheCommandRequest {
	command := strings.ToUpper(strings.TrimSpace(request.Command))
	out := request
	out.IdempotencyKey = strings.TrimSpace(request.IdempotencyKey)
	switch command {
	case "SET", "SETSTR":
		out.Command = command
		normalizeRelativeTTL(&out, now)
	case "SETX", "SETSTRX":
		out.Command = "SETSTR"
		normalizeRelativeTTL(&out, now)
	case "SETINT":
		out.Command = command
		normalizeRelativeTTL(&out, now)
	case "SETINTX":
		out.Command = "SETINT"
		normalizeRelativeTTL(&out, now)
	case "EXPIRE":
		out.Command = "EXPIREAT"
		normalizeRelativeTTL(&out, now)
	default:
		out.Command = command
	}
	return out
}

func (journal *CommandJournal) normalizeJournalRequest(request CacheCommandRequest, now time.Time) CacheCommandRequest {
	out := normalizeJournalRequest(request, now)
	if journal == nil || !journal.idempotency.enabled() {
		clearJournalIdempotencyKeys(&out)
	}
	return out
}

func clearJournalIdempotencyKeys(request *CacheCommandRequest) {
	request.IdempotencyKey = ""
	for index := range request.Batch {
		clearJournalIdempotencyKeys(&request.Batch[index])
	}
}

func normalizeRelativeTTL(request *CacheCommandRequest, now time.Time) {
	if request.TTLSeconds == nil {
		return
	}
	expiresAt := now.Add(time.Duration(*request.TTLSeconds) * time.Second).Unix()
	request.TTLSeconds = nil
	request.UnixSeconds = &expiresAt
}
