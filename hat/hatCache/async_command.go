package hatCache

import (
	"context"
	"errors"
	"sync"
)

var (
	// ErrCommandJournalAsyncUnsupported reports that asynchronous submission is
	// unavailable because the journal was opened without a group-commit worker.
	ErrCommandJournalAsyncUnsupported = errors.New("hatriecache: async command submission requires group commit")
	// ErrCommandJournalAsyncWriteOnly reports that the request is not a journaled
	// write and therefore cannot be submitted to the async write queue.
	ErrCommandJournalAsyncWriteOnly = errors.New("hatriecache: async command submission requires a journaled write")
	// ErrCommandJournalAsyncQueueFull reports bounded queue backpressure.
	ErrCommandJournalAsyncQueueFull = errors.New("hatriecache: async command submission queue is full")
	// ErrNilCommandJournalSubmission reports a nil submission handle.
	ErrNilCommandJournalSubmission = errors.New("hatriecache: command journal submission is nil")
)

// AsyncCommandSubmissionStatus describes whether a submitted command has
// reached its durable-and-applied completion point.
type AsyncCommandSubmissionStatus uint8

const (
	AsyncCommandSubmissionUnknown AsyncCommandSubmissionStatus = iota
	AsyncCommandSubmissionPending
	AsyncCommandSubmissionCompleted
	AsyncCommandSubmissionRejected
	AsyncCommandSubmissionFailed
)

// AsyncCommandSubmissionCommitted is the durable success state. It aliases
// AsyncCommandSubmissionCompleted so callers compiled against the original
// two-state API keep the same numeric value and behavior.
const AsyncCommandSubmissionCommitted = AsyncCommandSubmissionCompleted

func (status AsyncCommandSubmissionStatus) String() string {
	switch status {
	case AsyncCommandSubmissionPending:
		return "pending"
	case AsyncCommandSubmissionCompleted:
		return "completed"
	case AsyncCommandSubmissionRejected:
		return "rejected"
	case AsyncCommandSubmissionFailed:
		return "failed"
	default:
		return "unknown"
	}
}

// CommandJournalSubmission is a repeatable future for one asynchronously
// submitted journaled command. Completion means the command was fsynced and
// then applied to the in-memory trie; command rejection is returned in the
// response, while ctx cancellation is returned as a Go error.
type CommandJournalSubmission struct {
	done chan struct{}

	mu        sync.Mutex
	completed bool
	sequence  uint64
	status    AsyncCommandSubmissionStatus
	response  CacheCommandResponse
	err       error
}

func newCommandJournalSubmission() *CommandJournalSubmission {
	return &CommandJournalSubmission{
		done:   make(chan struct{}),
		status: AsyncCommandSubmissionPending,
	}
}

// Done returns a channel closed at the durable-and-applied completion point.
func (submission *CommandJournalSubmission) Done() <-chan struct{} {
	if submission == nil {
		return nil
	}
	return submission.done
}

// Status returns the current completion state without waiting.
func (submission *CommandJournalSubmission) Status() AsyncCommandSubmissionStatus {
	if submission == nil {
		return AsyncCommandSubmissionUnknown
	}
	submission.mu.Lock()
	status := submission.status
	submission.mu.Unlock()
	return status
}

// Sequence returns the durable journal sequence assigned to the submission.
// It is zero while the submission is queued and remains zero if the command
// is rejected before a durable record can be retained.
func (submission *CommandJournalSubmission) Sequence() uint64 {
	if submission == nil {
		return 0
	}
	submission.mu.Lock()
	sequence := submission.sequence
	submission.mu.Unlock()
	return sequence
}

// Error returns an infrastructure error that prevented durable completion.
// A rejected command has a nil Error and exposes its command-level failure in
// the response returned by Wait.
func (submission *CommandJournalSubmission) Error() error {
	if submission == nil {
		return ErrNilCommandJournalSubmission
	}
	submission.mu.Lock()
	err := submission.err
	submission.mu.Unlock()
	return err
}

// Wait waits for durable-and-applied completion. A nil context is treated as
// context.Background for convenience; callers can use a deadline to bound the
// wait without cancelling the queued command itself.
func (submission *CommandJournalSubmission) Wait(ctx context.Context) (CacheCommandResponse, error) {
	if submission == nil {
		return CacheCommandResponse{}, ErrNilCommandJournalSubmission
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-submission.done:
		submission.mu.Lock()
		response := cloneCacheCommandResponse(submission.response)
		submission.mu.Unlock()
		return response, nil
	case <-ctx.Done():
		return CacheCommandResponse{}, ctx.Err()
	}
}

func (submission *CommandJournalSubmission) complete(response CacheCommandResponse) {
	status := AsyncCommandSubmissionCommitted
	if !response.OK {
		status = AsyncCommandSubmissionRejected
	}
	submission.completeState(status, response, nil)
}

func (submission *CommandJournalSubmission) fail(err error) {
	if err == nil {
		err = errors.New("hatriecache: asynchronous command failed")
	}
	submission.completeState(AsyncCommandSubmissionFailed, commandError(err.Error()), err)
}

func (submission *CommandJournalSubmission) setSequence(sequence uint64) {
	if submission == nil {
		return
	}
	submission.mu.Lock()
	if !submission.completed {
		submission.sequence = sequence
	}
	submission.mu.Unlock()
}

func (submission *CommandJournalSubmission) clearSequence() {
	if submission == nil {
		return
	}
	submission.mu.Lock()
	if !submission.completed {
		submission.sequence = 0
	}
	submission.mu.Unlock()
}

func (submission *CommandJournalSubmission) completeState(status AsyncCommandSubmissionStatus, response CacheCommandResponse, err error) {
	submission.mu.Lock()
	if submission.completed {
		submission.mu.Unlock()
		return
	}
	submission.response = cloneCacheCommandResponse(response)
	submission.status = status
	submission.err = err
	submission.completed = true
	close(submission.done)
	submission.mu.Unlock()
}

// SubmitAsyncCommand admits one journaled write without waiting for the
// journal's group-commit worker. The returned submission becomes complete only
// after journal sync and in-memory application. Admission is bounded by the
// configured GroupCommitMaxBatch channel capacity and returns immediately when
// that queue is full.
func (journal *CommandJournal) SubmitAsyncCommand(trie *HatTrie, request CacheCommandRequest) (*CommandJournalSubmission, error) {
	return journal.submitAsyncCommand(trie, request, nil)
}

func (journal *CommandJournal) submitAsyncCommand(trie *HatTrie, request CacheCommandRequest, onComplete func(CacheCommandResponse)) (*CommandJournalSubmission, error) {
	return journal.submitAsyncCommandWithCheck(trie, request, commandIdempotencyCheck{}, onComplete)
}

// Dynamic values can change representation during cloning or run custom
// JSON marshalers. Preserve the journal's separate check for those requests.
func asyncHasDynamicValues(request *CacheCommandRequest) bool {
	if len(request.Values) != 0 || len(request.Pairs) != 0 {
		return true
	}
	for i := range request.Batch {
		if asyncHasDynamicValues(&request.Batch[i]) {
			return true
		}
	}
	return false
}

func (journal *CommandJournal) submitAsyncCommandWithCheck(trie *HatTrie, request CacheCommandRequest, check commandIdempotencyCheck, onComplete func(CacheCommandResponse)) (*CommandJournalSubmission, error) {
	if journal == nil {
		return nil, ErrNilCommandJournal
	}
	if trie == nil {
		return nil, ErrNilHatTrie
	}
	originalCommand := request.Command
	request.Command = normalizedCommand(originalCommand)
	if !commandShouldJournal(request) {
		return nil, ErrCommandJournalAsyncWriteOnly
	}
	if !journal.groupCommitEnabled() {
		return nil, ErrCommandJournalAsyncUnsupported
	}

	request = cloneAsyncCommandRequest(request)
	journalRequest := journal.normalizeJournalRequest(request, trie.currentTime())
	// HTTP admission computed check on this same request before cloning.
	// The relative TTL belongs to request, not the normalized journal record.
	if !check.enabled || originalCommand != request.Command || asyncHasDynamicValues(&request) {
		var err error
		check, err = journal.idempotencyCheck(request)
		if err != nil {
			return nil, err
		}
	}
	submission := newCommandJournalSubmission()
	job := &commandJournalJob{
		trie:           trie,
		request:        request,
		journalRequest: journalRequest,
		idempotency:    check,
		submission:     submission,
		onComplete:     onComplete,
	}

	journal.submitMu.RLock()
	defer journal.submitMu.RUnlock()
	if !journal.accepting {
		return nil, ErrCommandJournalClosed
	}
	select {
	case journal.groupCommitJobs <- job:
		return submission, nil
	default:
		return nil, ErrCommandJournalAsyncQueueFull
	}
}

func (job *commandJournalJob) complete(response CacheCommandResponse) {
	if job.onComplete != nil {
		job.onComplete(response)
	}
	if job.submission != nil {
		job.submission.complete(response)
		return
	}
	job.finishSync(response)
}

func (job *commandJournalJob) fail(err error) {
	if err == nil {
		err = errors.New("hatriecache: asynchronous command failed")
	}
	response := commandError(err.Error())
	if job.onComplete != nil {
		job.onComplete(response)
	}
	if job.submission != nil {
		job.submission.fail(err)
		return
	}
	job.finishSync(response)
}

func (job *commandJournalJob) finishSync(response CacheCommandResponse) {
	if w := job.waiter; w != nil {
		w.response = response
		w.done.Done()
		return
	}
	job.result <- response
}

// Keep dense sibling TTLs in small, pointer-free blocks. Each child owns
// a distinct slot and retaining one TTL keeps at most 64 bytes alive.
func cloneBatchTTLBlock(batch []CacheCommandRequest) *[8]int64 {
	if len(batch) < 8 {
		return nil
	}
	for i := range 8 {
		if batch[i].TTLSeconds == nil {
			return nil
		}
	}
	return new([8]int64)
}

func cloneAsyncCommandRequest(request CacheCommandRequest) CacheCommandRequest {
	out := request
	out.Values = cloneAsyncCommandValues(request.Values)
	if request.Batch != nil {
		out.Batch = make([]CacheCommandRequest, len(request.Batch))
		var ttls *[8]int64
		for index, nested := range request.Batch {
			slot := index % len(ttls)
			if slot == 0 {
				ttls = cloneBatchTTLBlock(request.Batch[index:])
			}
			if ttls != nil {
				ttls[slot] = *nested.TTLSeconds
				nested.TTLSeconds = nil
			}
			out.Batch[index] = cloneAsyncCommandRequest(nested)
			if ttls != nil {
				out.Batch[index].TTLSeconds = &ttls[slot]
			}
		}
	}
	if request.Pairs != nil {
		out.Pairs = make(map[string]any, len(request.Pairs))
		for key, value := range request.Pairs {
			out.Pairs[key] = cloneAsyncCommandValue(value)
		}
	}
	if request.Priority != nil {
		priority := *request.Priority
		out.Priority = &priority
	}
	if request.TTLSeconds != nil {
		ttlSeconds := *request.TTLSeconds
		out.TTLSeconds = &ttlSeconds
	}
	if request.UnixSeconds != nil {
		unixSeconds := *request.UnixSeconds
		out.UnixSeconds = &unixSeconds
	}
	out.BinaryValue = append([]byte(nil), request.BinaryValue...)
	return out
}

func cloneAsyncCommandValues(values []any) []any {
	if values == nil {
		return nil
	}
	out := make([]any, len(values))
	for index, value := range values {
		out[index] = cloneAsyncCommandValue(value)
	}
	return out
}

func cloneAsyncCommandValue(value any) any {
	switch value := value.(type) {
	case []byte:
		return append([]byte(nil), value...)
	case []any:
		return cloneAsyncCommandValues(value)
	case map[string]any:
		out := make(map[string]any, len(value))
		for key, nested := range value {
			out[key] = cloneAsyncCommandValue(nested)
		}
		return out
	default:
		return value
	}
}
