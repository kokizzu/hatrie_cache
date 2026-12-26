package hatCache

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"testing"
)

func rpd102Body(t testing.TB, count, mismatch int) []byte {
	t.Helper()
	tail := CommandJournalTail{Limit: count, LastSequence: uint64(count)}
	for i := 1; i <= count; i++ {
		cmd := "SETINT"
		if i == mismatch {
			cmd = "SETSTR"
		}
		tail.Entries = append(tail.Entries, CommandJournalRecord{
			Sequence: uint64(i),
			Request:  CacheCommandRequest{Command: cmd, Key: fmt.Sprint(i), Value: "7"},
		})
	}
	data, err := marshalCommandJournalTailBinary(tail)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestRPD102Compact(t *testing.T) {
	check := func(data []byte) {
		t.Helper()
		before := bytes.Clone(data)
		want, ok, err := decodeCommandJournalTailCompactBinaryData(data)
		got, compact, failure := rpd102Decode(data)
		if compact != ok || !reflect.DeepEqual(want, got) || !reflect.DeepEqual(err, failure) || !bytes.Equal(before, data) {
			t.Fatalf("length %d compact %v/%v errors %v/%v or changed records", len(data), compact, ok, failure, err)
		}
	}
	for _, count := range []int{0, 1, 7, 8, 9, 10, 32} {
		for mismatch := 0; mismatch <= count; mismatch++ {
			data := rpd102Body(t, count, mismatch)
			check(data)
			check(append(data, 1))
			full, err := decodeCommandJournalTailBinaryData(data)
			if err != nil {
				t.Fatal(err)
			}
			legacy, err := marshalLegacyCommandJournalTailBinaryForTest(full)
			if err != nil {
				t.Fatal(err)
			}
			check(legacy)
			pull, err := decodeCommandJournalTailBinaryPullResponse(bytes.NewReader(data), int64(len(data)))
			result, compact, failure := rpd102Decode(data)
			if !compact && failure == nil {
				result, failure = decodeCommandJournalTailBinaryData(data)
			}
			if err != nil || failure != nil || !reflect.DeepEqual(result, pull) {
				t.Fatalf("pull mismatch for count %d and mismatch %d", count, mismatch)
			}
			if mismatch == 0 {
				for n := range data {
					check(data[:n])
				}
			}
		}
	}
}

var rpd102Sink CommandJournalTail

func TestRPD102Allocations(t *testing.T) {
	for _, tc := range []struct{ count, mismatch int }{
		{0, 0}, {1, 0}, {8, 0}, {9, 0}, {10000, 0}, {10000, 1},
		{10000, 2}, {10000, 8}, {10000, 9}, {10000, 10}, {10000, 10000},
	} {
		t.Run(fmt.Sprintf("count%dMismatch%d", tc.count, tc.mismatch), func(t *testing.T) {
			data := rpd102Body(t, tc.count, tc.mismatch)
			want, ok, err := decodeCommandJournalTailCompactBinaryData(data)
			got, compact, failure := rpd102Decode(data)
			if err != nil || failure != nil || ok != compact || !reflect.DeepEqual(want, got) {
				t.Fatal("different compact decode")
			}
			base := testing.AllocsPerRun(5, func() { rpd102Sink, _, _ = decodeCommandJournalTailCompactBinaryData(data) })
			probe := testing.AllocsPerRun(5, func() { rpd102Sink, _, _ = rpd102Decode(data) })
			t.Logf("allocs %.0f -> %.0f", base, probe)
			if probe > base || (tc.mismatch >= 2 && tc.mismatch <= 9 && (probe != 0 || base != 1)) {
				t.Errorf("unexpected allocation result %.0f -> %.0f", base, probe)
			}
		})
	}
	rpd102Sink = CommandJournalTail{}
}

func rpd102Decode(data []byte) (CommandJournalTail, bool, error) {
	tail, count, reader, requestVersion, err := commandJournalTailBinaryReader(data)
	if err != nil {
		return CommandJournalTail{}, false, err
	}
	var prefix [8]compactCommandJournalRecord
	var records []compactCommandJournalRecord
	family := compactCommandJournalSetInvalid
	for index := uint64(0); index < count; index++ {
		sequence, err := reader.readUvarint()
		if err != nil {
			return CommandJournalTail{}, false, err
		}
		if sequence == 0 {
			return CommandJournalTail{}, false, errors.New("journal source returned an invalid binary tail sequence")
		}
		command, candidateFamily, key, value, ok, err := readCompactCommandJournalSetRequest(&reader, requestVersion)
		if err != nil {
			return CommandJournalTail{}, false, err
		}
		if !ok || (family != compactCommandJournalSetInvalid && family != candidateFamily) {
			return CommandJournalTail{}, false, nil
		}
		family = candidateFamily
		record := compactCommandJournalRecord{
			Sequence: sequence,
			Key:      key,
			Value:    value,
			Command:  command,
		}
		if index < uint64(len(prefix)) {
			prefix[index] = record
			continue
		}
		if records == nil {
			records = make([]compactCommandJournalRecord, int(count))
			copy(records, prefix[:])
		}
		records[index] = record
	}
	if !reader.done() {
		return CommandJournalTail{}, false, errors.New("journal source returned invalid trailing binary tail data")
	}
	if count > 0 && records == nil {
		records = make([]compactCommandJournalRecord, int(count))
		copy(records, prefix[:count])
	}
	tail.compactEntries = records
	return tail, true, nil
}
