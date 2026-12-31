package hatCache

import (
	"crypto/sha256"
	stdjson "encoding/json"
	"fmt"
	"hash"
	"io"
	"strings"
	"sync"
)

// MaxCommandJournalIdempotencyKeyBytes bounds the memory and hashing cost of a
// caller-supplied idempotency key.
const MaxCommandJournalIdempotencyKeyBytes = 256
const commandIdempotencyFingerprintSize = sha256.Size

type commandIdempotencyCheck struct {
	enabled     bool
	key         string
	fingerprint [sha256.Size]byte
}

type commandIdempotencyRecord struct {
	fingerprint [sha256.Size]byte
	response    CacheCommandResponse
	sequence    uint64
}

type commandIdempotencyPending struct {
	check    commandIdempotencyCheck
	response CacheCommandResponse
	sequence uint64
}

type commandIdempotencyState struct {
	capacity   int
	entries    map[string]commandIdempotencyRecord
	order      []string
	orderIndex int
}

type commandIdempotencyFingerprintRequest struct {
	Command        string                                 `json:"command"`
	Atomic         bool                                   `json:"atomic,omitempty"`
	Key            string                                 `json:"key,omitempty"`
	Value          string                                 `json:"value,omitempty"`
	Values         []any                                  `json:"values,omitempty"`
	Batch          []commandIdempotencyFingerprintRequest `json:"batch,omitempty"`
	Subkey         string                                 `json:"subkey,omitempty"`
	Pairs          map[string]any                         `json:"pairs,omitempty"`
	Priority       *int64                                 `json:"priority,omitempty"`
	TTLSeconds     *int64                                 `json:"ttl_seconds,omitempty"`
	UnixSeconds    *int64                                 `json:"unix_seconds,omitempty"`
	IdempotencyKey string                                 `json:"idempotency_key,omitempty"`
	BinaryValue    []byte                                 `json:"binary_value,omitempty"`
}

func newCommandIdempotencyState(capacity int) commandIdempotencyState {
	state := commandIdempotencyState{capacity: capacity}
	if capacity > 0 {
		state.entries = make(map[string]commandIdempotencyRecord, capacity)
	}
	return state
}

func (state *commandIdempotencyState) enabled() bool {
	return state != nil && state.capacity > 0
}

func newCommandIdempotencyCheck(request CacheCommandRequest) (commandIdempotencyCheck, error) {
	key := strings.TrimSpace(request.IdempotencyKey)
	if key == "" {
		return commandIdempotencyCheck{}, nil
	}
	if err := validateCommandIdempotencyKey(key); err != nil {
		return commandIdempotencyCheck{}, err
	}
	sum, err := commandFingerprintSum(request)
	if err != nil {
		return commandIdempotencyCheck{}, fmt.Errorf("hatriecache: cannot fingerprint idempotent command: %w", err)
	}
	return commandIdempotencyCheck{
		enabled:     true,
		key:         key,
		fingerprint: sum,
	}, nil
}

// Encode emits compact JSON followed by a newline. Hash exactly the
// Marshal bytes while the encoder owns them, without retaining its buffer.
type fingerprintWriter struct {
	sum          [sha256.Size]byte
	partial      hash.Hash
	payload      commandIdempotencyFingerprintRequest
	batchScratch fingerprintBatchScratch
}

const (
	maxFingerprintBatchScratchBuffers = 128
	maxFingerprintBatchScratchItems   = 2048
)

type fingerprintBatchScratch struct {
	buffers [][]commandIdempotencyFingerprintRequest
	next    int
	items   int
}

func (scratch *fingerprintBatchScratch) take(n int) []commandIdempotencyFingerprintRequest {
	if n < 8 || n > 64 {
		return make([]commandIdempotencyFingerprintRequest, n)
	}
	index := scratch.next
	scratch.next++
	if index < len(scratch.buffers) {
		buffer := scratch.buffers[index]
		if cap(buffer) >= n {
			return buffer[:n]
		}
		if scratch.items-cap(buffer)+n > maxFingerprintBatchScratchItems {
			return make([]commandIdempotencyFingerprintRequest, n)
		}
		buffer = make([]commandIdempotencyFingerprintRequest, n)
		scratch.items += cap(buffer) - cap(scratch.buffers[index])
		scratch.buffers[index] = buffer
		return buffer
	}
	if len(scratch.buffers) >= maxFingerprintBatchScratchBuffers || scratch.items+n > maxFingerprintBatchScratchItems {
		return make([]commandIdempotencyFingerprintRequest, n)
	}
	buffer := make([]commandIdempotencyFingerprintRequest, n)
	scratch.buffers = append(scratch.buffers, buffer)
	scratch.items += cap(buffer)
	return buffer
}

func (scratch *fingerprintBatchScratch) clear() {
	for _, buffer := range scratch.buffers {
		clear(buffer)
	}
	scratch.next = 0
}

func (w *fingerprintWriter) Write(p []byte) (int, error) {
	n := len(p)
	if n == 0 {
		return 0, nil
	}
	final := p[n-1] == '\n'
	if final {
		p = p[:n-1]
		if w.partial == nil {
			w.sum = sha256.Sum256(p)
			return n, nil
		}
	}
	// Also handle an encoder that splits one compact value across writes.
	if w.partial == nil {
		w.partial = sha256.New()
	}
	w.partial.Write(p)
	if final {
		w.partial.Sum(w.sum[:0])
	}
	return n, nil
}

var fingerprintWriters = sync.Pool{New: func() any { return new(fingerprintWriter) }}

func commandFingerprintSum(request CacheCommandRequest) ([sha256.Size]byte, error) {
	w := fingerprintWriters.Get().(*fingerprintWriter)
	err := encodeCommandFingerprint(w, request)
	sum := w.sum
	w.sum = [sha256.Size]byte{}
	w.partial = nil
	w.payload = commandIdempotencyFingerprintRequest{}
	fingerprintWriters.Put(w)
	return sum, err
}

// Limit the size of each reusable outer array.
var fingerprintBatches sync.Pool

func encodeCommandFingerprint(w io.Writer, request CacheCommandRequest) error {
	if pooled, ok := w.(*fingerprintWriter); ok {
		return pooled.encode(request)
	}
	n := len(request.Batch)
	if n < 8 || n > 64 {
		return stdjson.NewEncoder(w).Encode(commandIdempotencyFingerprintRequestFrom(request, true))
	}
	scratch, _ := fingerprintBatches.Get().(*[]commandIdempotencyFingerprintRequest)
	var batch []commandIdempotencyFingerprintRequest
	if scratch != nil {
		batch = *scratch
	}
	payload := fingerprintRequestWithBatch(request, true, batch, nil)
	err := stdjson.NewEncoder(w).Encode(payload)
	if err == nil {
		clear(payload.Batch)
		if scratch == nil {
			scratch = new([]commandIdempotencyFingerprintRequest)
		}
		*scratch = payload.Batch[:0]
		fingerprintBatches.Put(scratch)
	}
	return err
}

func (w *fingerprintWriter) encode(request CacheCommandRequest) error {
	defer func() {
		w.batchScratch.clear()
		w.payload = commandIdempotencyFingerprintRequest{}
	}()
	w.payload = fingerprintRequestWithBatch(request, true, nil, &w.batchScratch)
	return stdjson.NewEncoder(w).Encode(&w.payload)
}

func validateCommandIdempotencyKey(key string) error {
	if len([]byte(strings.TrimSpace(key))) > MaxCommandJournalIdempotencyKeyBytes {
		return fmt.Errorf("hatriecache: idempotency key must be <= %d bytes", MaxCommandJournalIdempotencyKeyBytes)
	}
	return nil
}

func commandIdempotencyFingerprintRequestFrom(request CacheCommandRequest, omitKey bool) commandIdempotencyFingerprintRequest {
	return fingerprintRequestWithBatch(request, omitKey, nil, nil)
}

func fingerprintRequestWithBatch(request CacheCommandRequest, omitKey bool, batch []commandIdempotencyFingerprintRequest, scratch *fingerprintBatchScratch) commandIdempotencyFingerprintRequest {
	payload := commandIdempotencyFingerprintRequest{
		Command:     strings.ToUpper(strings.TrimSpace(request.Command)),
		Atomic:      request.Atomic,
		Key:         strings.TrimSpace(request.Key),
		Value:       request.Value,
		Subkey:      request.Subkey,
		Pairs:       request.Pairs,
		Priority:    request.Priority,
		TTLSeconds:  request.TTLSeconds,
		UnixSeconds: request.UnixSeconds,
		BinaryValue: request.BinaryValue,
	}
	if !omitKey {
		payload.IdempotencyKey = strings.TrimSpace(request.IdempotencyKey)
	}
	if request.Values != nil {
		payload.Values = append([]any(nil), request.Values...)
	}
	if request.Batch != nil {
		if scratch != nil {
			batch = scratch.take(len(request.Batch))
		} else if cap(batch) < len(request.Batch) || batch == nil {
			batch = make([]commandIdempotencyFingerprintRequest, len(request.Batch))
		}
		payload.Batch = batch[:len(request.Batch)]
		for index, nested := range request.Batch {
			payload.Batch[index] = fingerprintRequestWithBatch(nested, false, nil, scratch)
		}
	}
	return payload
}

func commandIdempotencyFingerprintData(check commandIdempotencyCheck) []byte {
	if !check.enabled {
		return nil
	}
	return append([]byte(nil), check.fingerprint[:]...)
}

func (state *commandIdempotencyState) lookup(check commandIdempotencyCheck) (CacheCommandResponse, bool, error) {
	if state == nil || !state.enabled() || !check.enabled {
		return CacheCommandResponse{}, false, nil
	}
	record, ok := state.entries[check.key]
	if !ok {
		return CacheCommandResponse{}, false, nil
	}
	if record.fingerprint != check.fingerprint {
		return CacheCommandResponse{}, false, fmt.Errorf("hatriecache: idempotency key was reused with a different command")
	}
	return cloneCacheCommandResponse(record.response), true, nil
}

func (state *commandIdempotencyState) remember(check commandIdempotencyCheck, response CacheCommandResponse, sequence uint64) {
	if state == nil || !state.enabled() || !check.enabled {
		return
	}
	if record, ok := state.entries[check.key]; ok {
		record.fingerprint = check.fingerprint
		record.response = cloneCacheCommandResponse(response)
		record.sequence = sequence
		state.entries[check.key] = record
		return
	}
	for state.orderIndex < len(state.order) {
		oldest := state.order[state.orderIndex]
		state.orderIndex++
		if _, ok := state.entries[oldest]; !ok {
			continue
		}
		if len(state.entries) >= state.capacity {
			delete(state.entries, oldest)
		}
		break
	}
	state.entries[check.key] = commandIdempotencyRecord{
		fingerprint: check.fingerprint,
		response:    cloneCacheCommandResponse(response),
		sequence:    sequence,
	}
	state.order = append(state.order, check.key)
	if state.orderIndex > 1024 && state.orderIndex*2 >= len(state.order) {
		state.order = append([]string(nil), state.order[state.orderIndex:]...)
		state.orderIndex = 0
	}
}

func lookupPendingCommandIdempotency(pending []commandIdempotencyPending, check commandIdempotencyCheck) (CacheCommandResponse, bool, error) {
	if !check.enabled {
		return CacheCommandResponse{}, false, nil
	}
	for _, record := range pending {
		if !record.check.enabled || record.check.key != check.key {
			continue
		}
		if record.check.fingerprint != check.fingerprint {
			return CacheCommandResponse{}, false, fmt.Errorf("hatriecache: idempotency key was reused with a different command")
		}
		return cloneCacheCommandResponse(record.response), true, nil
	}
	return CacheCommandResponse{}, false, nil
}

func cloneCacheCommandResponse(response CacheCommandResponse) CacheCommandResponse {
	if len(response.Responses) == 0 {
		return response
	}
	nestedResponses := response.Responses
	response.Responses = make([]CacheCommandResponse, len(nestedResponses))
	for index, nested := range nestedResponses {
		response.Responses[index] = cloneCacheCommandResponse(nested)
	}
	return response
}

func recoveredCommandIdempotencyResponse() CacheCommandResponse {
	return CacheCommandResponse{OK: true, Message: "idempotency key already applied"}
}
