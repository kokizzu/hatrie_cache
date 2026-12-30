package hatCache

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"
)

var (
	replicationOutboxBinaryJobMagicV1       = []byte{'H', 'C', 'O', 'J', 1}
	replicationOutboxBinaryJobMagic         = []byte{'H', 'C', 'O', 'J', 2}
	replicationOutboxBinaryDeadLettersMagic = []byte{'H', 'C', 'O', 'D', 1}
	replicationOutboxBinaryDeadSeqMagic     = []byte{'H', 'C', 'O', 'S', 1}
)

func marshalReplicationOutboxReferenceBinary(id, sequence uint64) []byte {
	writer := newBinaryFieldWriter(replicationOutboxBinaryJobMagic, len(replicationOutboxBinaryJobMagic)+2*binaryFieldMaxVarintLen64+1)
	writer.writeUvarint(id)
	writer.writeUvarint(sequence)
	writer.writeBool(true)
	return writer.bytes()
}

// A zero size means the encoder must grow its buffer. Tasks before the
// first fallback are still known to use the compact command format.
func outboxJobBinarySize(record *replicationOutboxJob, resultLen int) (bytesNeeded, compactPrefix int) {
	if len(record.Tasks) == 0 && record.JournalSequence != 0 {
		return 0, 0 // Dedicated reference encoder.
	}
	size := uint64(len(replicationOutboxBinaryJobMagic) + binaryUvarintSize(record.ID) +
		binaryUvarintSize(record.JournalSequence) + 2 + binaryUvarintSize(uint64(len(record.Tasks))))
	if !record.EnqueuedAt.IsZero() {
		size += uint64(binaryVarintSize(record.EnqueuedAt.UnixNano()))
	}
	field := func(n int) bool {
		size += uint64(binaryUvarintSize(uint64(n)))
		if size > math.MaxInt || uint64(n) > math.MaxInt-size {
			return false
		}
		size += uint64(n)
		return true
	}
	if !field(resultLen) {
		return 0, 0
	}
	for i := range record.Tasks {
		target, p := &record.Tasks[i].Target, &record.Tasks[i].Payload
		if len(p.Values) != 0 || len(p.Batch) != 0 {
			return 0, i
		}
		size += uint64(1 + commandJournalOptionalInt64BinarySize(p.Priority) +
			commandJournalOptionalInt64BinarySize(p.TTLSeconds) + commandJournalOptionalInt64BinarySize(p.UnixSeconds) +
			binaryUvarintSize(uint64(len(p.Pairs))))
		for _, s := range [...]string{target.ID, target.Address, target.GRPCAddress, target.Role, p.Command, p.Key, p.Value, p.Subkey} {
			if !field(len(s)) {
				return 0, i
			}
		}
		if !field(len(p.BinaryValue)) {
			return 0, i
		}
		for k, v := range p.Pairs {
			value, ok := v.(string)
			if !ok || !field(len(k)) || !field(len(value)) {
				return 0, i
			}
		}
	}
	return int(size), len(record.Tasks)
}

func marshalReplicationOutboxJobBinary(record replicationOutboxJob) ([]byte, error) {
	result, err := json.Marshal(record.Result)
	if err != nil {
		return nil, err
	}
	size, prefix := outboxJobBinarySize(&record, len(result))
	return marshalOutboxWithResult(&record, result, size, prefix)
}

func marshalOutboxWithResult(record *replicationOutboxJob, result []byte, size, prefix int) ([]byte, error) {
	if record.JournalSequence != 0 && len(record.Tasks) == 0 {
		return marshalReplicationOutboxReferenceBinary(record.ID, record.JournalSequence), nil
	}
	if size == 0 {
		size = len(result)
		if size <= math.MaxInt-128 {
			size += 128
		}
	}
	writer := newBinaryFieldWriter(replicationOutboxBinaryJobMagic, size)
	if err := writeOutboxJobBody(&writer, record, result, prefix); err != nil {
		return nil, err
	}
	return writer.bytes(), nil
}

func writeOutboxJobBody(writer *binaryFieldWriter, record *replicationOutboxJob, result []byte, compactPrefix int) error {
	writer.writeUvarint(record.ID)
	writer.writeUvarint(record.JournalSequence)
	writer.writeBool(false)
	writer.writeBytes(result)
	writer.writeBool(!record.EnqueuedAt.IsZero())
	if !record.EnqueuedAt.IsZero() {
		writer.writeVarint(record.EnqueuedAt.UnixNano())
	}
	writer.writeUvarint(uint64(len(record.Tasks)))
	for i, task := range record.Tasks {
		writer.writeString(task.Target.ID)
		writer.writeString(task.Target.Address)
		writer.writeString(task.Target.GRPCAddress)
		writer.writeString(task.Target.Role)
		if i < compactPrefix {
			writeCompactOutboxCommand(writer, task.Payload)
		} else if err := appendReplicationOutboxCommand(writer, task.Payload); err != nil {
			return err
		}
	}
	return nil
}

// Keep the outbox's standard JSON codec even when the journal uses another codec.
func prepareJournalOutbox(record *replicationOutboxJob) (data []byte, size int, direct bool, err error) {
	result, err := json.Marshal(record.Result)
	if err != nil {
		return nil, 0, false, err
	}
	n, prefix := outboxJobBinarySize(record, len(result))
	if len(record.Tasks) != 0 && n != 0 {
		return result, n, true, nil
	}
	data, err = marshalOutboxWithResult(record, result, n, prefix)
	return data, len(data), false, err
}

// Recognize only the exact JSON layout emitted by marshalReference.
// Leave legacy records, alternate spellings and errors to encoding/json.
func outboxJSONReferenceIDs(data []byte) (uint64, uint64, bool) {
	fields, ok := bytes.CutPrefix(data, []byte(outboxReferenceID))
	if !ok {
		return 0, 0, false
	}
	tail := outboxReferenceJSONTail()
	const maxDigits = 20 // uint64 in decimal
	if tail == nil || len(fields) > len(tail)+len(outboxReferenceSequence)+2*maxDigits {
		return 0, 0, false
	}
	fields, ok = bytes.CutSuffix(fields, tail)
	if !ok {
		return 0, 0, false
	}
	left, right, ok := bytes.Cut(fields, []byte(outboxReferenceSequence))
	if !ok || len(left) == 0 || len(right) == 0 || (len(left) > 1 && left[0] == '0') || right[0] == '0' {
		return 0, 0, false
	}
	id, ok := commandFastUint64Field(string(left))
	if !ok {
		return 0, 0, false
	}
	seq, ok := commandFastUint64Field(string(right))
	return id, seq, ok
}

func unmarshalReplicationOutboxJob(data []byte) (replicationOutboxJob, error) {
	version := byte(0)
	switch {
	case bytes.HasPrefix(data, replicationOutboxBinaryJobMagic):
		version = 2
	case bytes.HasPrefix(data, replicationOutboxBinaryJobMagicV1):
		version = 1
	default:
		if id, seq, ok := outboxJSONReferenceIDs(data); ok {
			return replicationOutboxJob{ID: id, JournalSequence: seq}, nil
		}
		var record replicationOutboxJob
		if err := json.Unmarshal(data, &record); err != nil {
			return replicationOutboxJob{}, err
		}
		return record, nil
	}
	reader := newBinaryFieldReader(data[len(replicationOutboxBinaryJobMagic):])
	id, err := reader.readUvarint()
	if err != nil {
		return replicationOutboxJob{}, err
	}
	var sequence uint64
	if version >= 2 {
		if sequence, err = reader.readUvarint(); err != nil {
			return replicationOutboxJob{}, err
		}
		compactReference, err := reader.readBool()
		if err != nil {
			return replicationOutboxJob{}, err
		}
		if compactReference {
			if sequence == 0 || !reader.done() {
				return replicationOutboxJob{}, errors.New("hatriecache: invalid replication outbox journal reference")
			}
			return replicationOutboxJob{ID: id, JournalSequence: sequence}, nil
		}
	}
	resultData, err := reader.readBytes()
	if err != nil {
		return replicationOutboxJob{}, err
	}
	// Only full jobs need the addressable record passed to the JSON decoder.
	record := replicationOutboxJob{ID: id, JournalSequence: sequence}
	if err := json.Unmarshal(resultData, &record.Result); err != nil {
		return replicationOutboxJob{}, err
	}
	hasEnqueuedAt, err := reader.readBool()
	if err != nil {
		return replicationOutboxJob{}, err
	}
	if hasEnqueuedAt {
		nanos, err := reader.readVarint()
		if err != nil {
			return replicationOutboxJob{}, err
		}
		record.EnqueuedAt = time.Unix(0, nanos).UTC()
	}
	taskCount, err := reader.readUvarint()
	if err != nil {
		return replicationOutboxJob{}, err
	}
	if taskCount > uint64(math.MaxInt) || taskCount > uint64(len(data)) {
		return replicationOutboxJob{}, errors.New("hatriecache: invalid replication outbox task count")
	}
	record.Tasks = make([]replicationOutboxTask, int(taskCount))
	for index := range record.Tasks {
		target := &record.Tasks[index].Target
		if target.ID, err = reader.readString(); err != nil {
			return replicationOutboxJob{}, err
		}
		if target.Address, err = reader.readString(); err != nil {
			return replicationOutboxJob{}, err
		}
		if target.GRPCAddress, err = reader.readString(); err != nil {
			return replicationOutboxJob{}, err
		}
		if target.Role, err = reader.readString(); err != nil {
			return replicationOutboxJob{}, err
		}
		payload, err := readReplicationOutboxCommand(&reader)
		if err != nil {
			return replicationOutboxJob{}, err
		}
		record.Tasks[index].Payload = payload
		record.Tasks[index].BinaryValue = record.Tasks[index].Payload.BinaryValue
	}
	if !reader.done() {
		return replicationOutboxJob{}, errors.New("hatriecache: trailing replication outbox job data")
	}
	return record, nil
}

func appendReplicationOutboxCommand(writer *binaryFieldWriter, request CacheCommandRequest) error {
	if len(request.Values) > 0 || len(request.Batch) > 0 || !replicationOutboxPairsAreStrings(request.Pairs) {
		writer.writeUvarint(1)
		data, err := json.Marshal(request)
		if err != nil {
			return err
		}
		writer.writeBytes(data)
		writer.writeBytes(request.BinaryValue)
		return nil
	}
	writeCompactOutboxCommand(writer, request)
	return nil
}

func writeCompactOutboxCommand(writer *binaryFieldWriter, request CacheCommandRequest) {
	writer.writeUvarint(0)
	writer.writeString(request.Command)
	writer.writeString(request.Key)
	writer.writeString(request.Value)
	writer.writeString(request.Subkey)
	writeReplicationOutboxOptionalInt64(writer, request.Priority)
	writeReplicationOutboxOptionalInt64(writer, request.TTLSeconds)
	writeReplicationOutboxOptionalInt64(writer, request.UnixSeconds)
	writer.writeBytes(request.BinaryValue)
	writer.writeUvarint(uint64(len(request.Pairs)))
	for key, rawValue := range request.Pairs {
		value := rawValue.(string)
		writer.writeString(key)
		writer.writeString(value)
	}
}

func readReplicationOutboxCommand(reader *binaryFieldReader) (CacheCommandRequest, error) {
	mode, err := reader.readUvarint()
	if err != nil {
		return CacheCommandRequest{}, err
	}
	if mode == 1 {
		data, err := reader.readBytes()
		if err != nil {
			return CacheCommandRequest{}, err
		}
		var request CacheCommandRequest
		if err := json.Unmarshal(data, &request); err != nil {
			return CacheCommandRequest{}, err
		}
		binaryValue, err := reader.readBytes()
		if err != nil {
			return CacheCommandRequest{}, err
		}
		request.BinaryValue = append([]byte(nil), binaryValue...)
		return request, nil
	}
	if mode != 0 {
		return CacheCommandRequest{}, errors.New("hatriecache: invalid replication outbox command mode")
	}
	request := CacheCommandRequest{}
	if request.Command, err = reader.readString(); err != nil {
		return CacheCommandRequest{}, err
	}
	if request.Key, err = reader.readString(); err != nil {
		return CacheCommandRequest{}, err
	}
	if request.Value, err = reader.readString(); err != nil {
		return CacheCommandRequest{}, err
	}
	if request.Subkey, err = reader.readString(); err != nil {
		return CacheCommandRequest{}, err
	}
	if request.Priority, err = readReplicationOutboxOptionalInt64(reader); err != nil {
		return CacheCommandRequest{}, err
	}
	if request.TTLSeconds, err = readReplicationOutboxOptionalInt64(reader); err != nil {
		return CacheCommandRequest{}, err
	}
	if request.UnixSeconds, err = readReplicationOutboxOptionalInt64(reader); err != nil {
		return CacheCommandRequest{}, err
	}
	binaryValue, err := reader.readBytes()
	if err != nil {
		return CacheCommandRequest{}, err
	}
	request.BinaryValue = append([]byte(nil), binaryValue...)
	pairCount, err := reader.readUvarint()
	if err != nil || pairCount > uint64(math.MaxInt) || pairCount > uint64(len(reader.data)-reader.off) {
		return CacheCommandRequest{}, errors.New("hatriecache: invalid replication outbox command pair count")
	}
	if pairCount > 0 {
		request.Pairs = make(Map, int(pairCount))
	}
	for index := uint64(0); index < pairCount; index++ {
		key, err := reader.readString()
		if err != nil {
			return CacheCommandRequest{}, err
		}
		value, err := reader.readString()
		if err != nil {
			return CacheCommandRequest{}, err
		}
		request.Pairs[key] = value
	}
	return request, nil
}

func replicationOutboxPairsAreStrings(pairs Map) bool {
	for _, value := range pairs {
		if _, ok := value.(string); !ok {
			return false
		}
	}
	return true
}

func writeReplicationOutboxOptionalInt64(writer *binaryFieldWriter, value *int64) {
	writer.writeBool(value != nil)
	if value != nil {
		writer.writeVarint(*value)
	}
}

func readReplicationOutboxOptionalInt64(reader *binaryFieldReader) (*int64, error) {
	present, err := reader.readBool()
	if err != nil || !present {
		return nil, err
	}
	value, err := reader.readVarint()
	if err != nil {
		return nil, err
	}
	return &value, nil
}

func marshalReplicationOutboxDeadLettersBinary(deadLetters []ReplicationDeadLetter) ([]byte, error) {
	writer := newBinaryFieldWriter(replicationOutboxBinaryDeadLettersMagic, len(deadLetters)*128)
	writer.writeUvarint(uint64(len(deadLetters)))
	for i := range deadLetters {
		// Marshal in place to avoid boxing a copy of each record.
		data, err := json.Marshal(&deadLetters[i])
		if err != nil {
			return nil, err
		}
		writer.writeBytes(data)
	}
	return writer.bytes(), nil
}

func unmarshalReplicationOutboxDeadLetters(data []byte) ([]ReplicationDeadLetter, error) {
	if !bytes.HasPrefix(data, replicationOutboxBinaryDeadLettersMagic) {
		var deadLetters []ReplicationDeadLetter
		if err := json.Unmarshal(data, &deadLetters); err != nil {
			return nil, err
		}
		return deadLetters, nil
	}
	reader := newBinaryFieldReader(data[len(replicationOutboxBinaryDeadLettersMagic):])
	count, err := reader.readUvarint()
	if err != nil || count > uint64(math.MaxInt) || count > uint64(len(data)) {
		return nil, errors.New("hatriecache: invalid replication outbox dead-letter count")
	}
	deadLetters := make([]ReplicationDeadLetter, int(count))
	for index := range deadLetters {
		record, err := reader.readBytes()
		if err != nil {
			return nil, err
		}
		if err := json.Unmarshal(record, &deadLetters[index]); err != nil {
			return nil, err
		}
	}
	if !reader.done() {
		return nil, errors.New("hatriecache: trailing replication outbox dead-letter data")
	}
	return deadLetters, nil
}

func marshalReplicationOutboxDeadSeqBinary(sequence uint64) []byte {
	writer := newBinaryFieldWriter(replicationOutboxBinaryDeadSeqMagic, len(replicationOutboxBinaryDeadSeqMagic)+binaryFieldMaxVarintLen64)
	writer.writeUvarint(sequence)
	return writer.bytes()
}

func unmarshalReplicationOutboxDeadSeq(data []byte) (uint64, error) {
	if !bytes.HasPrefix(data, replicationOutboxBinaryDeadSeqMagic) {
		return strconv.ParseUint(string(data), 10, 64)
	}
	reader := newBinaryFieldReader(data[len(replicationOutboxBinaryDeadSeqMagic):])
	sequence, err := reader.readUvarint()
	if err != nil {
		return 0, err
	}
	if !reader.done() {
		return 0, fmt.Errorf("hatriecache: trailing replication outbox dead sequence data")
	}
	return sequence, nil
}
