package hatCache

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func writeCommandJournalTestEntries(t *testing.T, path string, entries ...commandJournalEntry) {
	t.Helper()
	data := []byte{}
	for _, entry := range entries {
		payload, err := json.Marshal(entry)
		if err != nil {
			t.Fatalf("Marshal(commandJournalEntry) error = %v", err)
		}
		data = append(data, payload...)
		data = append(data, '\n')
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}
}

func readCommandJournalEntries(path string) ([]commandJournalEntry, error) {
	var entries []commandJournalEntry
	if _, err := scanCommandJournalEntries(path, func(entry commandJournalEntry) error {
		entries = append(entries, entry)
		return nil
	}); err != nil {
		return nil, err
	}
	return entries, nil
}

func TestParseCommandJournalFormat(t *testing.T) {
	tests := []struct {
		value string
		want  CommandJournalFormat
	}{
		{value: "", want: CommandJournalFormatBinary},
		{value: "binary", want: CommandJournalFormatBinary},
		{value: "bin", want: CommandJournalFormatBinary},
		{value: " json ", want: CommandJournalFormatJSON},
	}
	for _, tt := range tests {
		got, err := ParseCommandJournalFormat(tt.value)
		if err != nil {
			t.Fatalf("ParseCommandJournalFormat(%q) error = %v", tt.value, err)
		}
		if got != tt.want {
			t.Fatalf("ParseCommandJournalFormat(%q) = %q, want %q", tt.value, got, tt.want)
		}
	}

	if _, err := ParseCommandJournalFormat("msgpack"); err == nil {
		t.Fatal("ParseCommandJournalFormat(msgpack) error = nil, want error")
	}
}

func TestInspectCommandJournalValidatesCacheCommandSemantics(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	if err := os.WriteFile(path, []byte("{\"version\":1,\"sequence\":1,\"request\":{\"command\":\"GET\"}}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := InspectCommandJournal(path, CommandJournalOptions{
		Format:              CommandJournalFormatJSON,
		GroupCommitMaxBatch: DefaultJournalGroupCommitMaxBatch,
	})
	if err == nil || !strings.Contains(err.Error(), "not journalable") {
		t.Fatalf("InspectCommandJournal() error = %v, want non-journalable command", err)
	}
}

func TestMarshalCommandJournalEntryNormalizesFormatAliases(t *testing.T) {
	entry := commandJournalEntry{
		Version:  commandJournalVersion,
		Sequence: 1,
		Request: CacheCommandRequest{
			Command: "SET",
			Key:     "format:key",
			Value:   "value",
		},
	}
	for _, test := range []struct {
		name      string
		canonical CommandJournalFormat
		alias     CommandJournalFormat
	}{
		{name: "binary alias", canonical: CommandJournalFormatBinary, alias: " BIN "},
		{name: "binary case", canonical: CommandJournalFormatBinary, alias: "BINARY"},
		{name: "json case and space", canonical: CommandJournalFormatJSON, alias: " JSON "},
	} {
		t.Run(test.name, func(t *testing.T) {
			want, err := marshalCommandJournalEntry(entry, test.canonical)
			if err != nil {
				t.Fatalf("marshalCommandJournalEntry(%q) error = %v", test.canonical, err)
			}
			got, err := marshalCommandJournalEntry(entry, test.alias)
			if err != nil {
				t.Fatalf("marshalCommandJournalEntry(%q) error = %v", test.alias, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("marshalCommandJournalEntry(%q) differs from canonical %q", test.alias, test.canonical)
			}
		})
	}
}

func TestOpenCommandJournalRejectsInvalidGroupCommitOptions(t *testing.T) {
	for _, test := range []struct {
		name    string
		options CommandJournalOptions
	}{
		{
			name: "negative window",
			options: CommandJournalOptions{
				GroupCommitWindow:   -time.Nanosecond,
				GroupCommitMaxBatch: DefaultJournalGroupCommitMaxBatch,
			},
		},
		{
			name: "zero batch",
			options: CommandJournalOptions{
				GroupCommitMaxBatch: 0,
			},
		},
		{
			name: "huge batch",
			options: CommandJournalOptions{
				GroupCommitMaxBatch: MaxJournalGroupCommitBatch + 1,
			},
		},
		{
			name: "negative segment bytes",
			options: CommandJournalOptions{
				GroupCommitMaxBatch: DefaultJournalGroupCommitMaxBatch,
				SegmentMaxBytes:     -1,
			},
		},
		{
			name: "negative retained segments",
			options: CommandJournalOptions{
				GroupCommitMaxBatch: DefaultJournalGroupCommitMaxBatch,
				RetainedSegments:    -1,
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), test.options); err == nil {
				t.Fatalf("OpenCommandJournalWithOptions(%#v) error = nil, want validation error", test.options)
			}
		})
	}
}

func TestCommandJournalGroupCommitCoalescesConcurrentDurableWrites(t *testing.T) {
	journal, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{
		Format:              DefaultCommandJournalFormat,
		GroupCommitWindow:   20 * time.Millisecond,
		GroupCommitMaxBatch: 64,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournalWithOptions() error = %v", err)
	}

	var syncs atomic.Int64
	journal.mu.Lock()
	journal.syncHook = func() error {
		syncs.Add(1)
		return journal.file.Sync()
	}
	journal.mu.Unlock()

	ht := newTestTrie(t)
	const commands = 16
	start := make(chan struct{})
	responses := make(chan CacheCommandResponse, commands)
	var workers sync.WaitGroup
	workers.Add(commands)
	for idx := 0; idx < commands; idx++ {
		go func(idx int) {
			defer workers.Done()
			<-start
			responses <- journal.ExecuteCommand(ht, CacheCommandRequest{
				Command: "SETSTR",
				Key:     fmt.Sprintf("key:%d", idx),
				Value:   "value",
			})
		}(idx)
	}
	close(start)
	workers.Wait()
	close(responses)
	for response := range responses {
		if !response.OK {
			t.Fatalf("ExecuteCommand() = %#v, want ok", response)
		}
	}
	if got := syncs.Load(); got != 1 {
		t.Fatalf("journal fsync calls = %d, want one group commit", got)
	}
	if got := ht.Size(); got != commands {
		t.Fatalf("trie size = %d, want %d", got, commands)
	}
	if tail, err := journal.Tail(0, commands); err != nil || len(tail.Entries) != commands {
		t.Fatalf("Tail() = %#v/%v, want %d durable entries", tail, err, commands)
	}
}

func TestCommandJournalGroupCommitSubmissionFailure(t *testing.T) {
	j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{GroupCommitMaxBatch: 64, IdempotencyCapacity: 16})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	trie := newTestTrie(t)
	req := CacheCommandRequest{Command: "INC", Key: "counter", Value: "1", IdempotencyKey: "once"}
	syncs := 0
	j.syncHook = func() error {
		syncs++
		if syncs == 1 {
			return errors.New("submission sync failure")
		}
		return nil
	}
	if got := j.ExecuteCommand(trie, req); got.OK || !strings.Contains(got.Message, "submission sync failure") || j.Sequence() != 0 {
		t.Fatalf("failed sync: %+v", got)
	}
	first := j.ExecuteCommand(trie, req)
	if got := j.ExecuteCommand(trie, req); !first.OK || !reflect.DeepEqual(got, first) || trie.GetCounter("counter") != 1 || j.Sequence() != 1 {
		t.Fatalf("retry or duplicate mismatch: %+v %+v", first, got)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	if got := j.ExecuteCommand(trie, req); got.OK || got.Message != ErrCommandJournalClosed.Error() {
		t.Fatalf("closed submission: %+v", got)
	}
}

func TestCommandJournalGroupCommitAcknowledgesOnlyAfterSync(t *testing.T) {
	journal, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{
		Format:              DefaultCommandJournalFormat,
		GroupCommitWindow:   time.Microsecond,
		GroupCommitMaxBatch: 64,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournalWithOptions() error = %v", err)
	}
	defer journal.Close()

	syncStarted := make(chan struct{})
	releaseSync := make(chan struct{})
	journal.mu.Lock()
	journal.syncHook = func() error {
		close(syncStarted)
		<-releaseSync
		return journal.file.Sync()
	}
	journal.mu.Unlock()

	ht := newTestTrie(t)
	response := make(chan CacheCommandResponse, 1)
	go func() {
		response <- journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "key", Value: "value"})
	}()
	<-syncStarted
	select {
	case got := <-response:
		close(releaseSync)
		t.Fatalf("ExecuteCommand() returned before fsync completed: %#v", got)
	case <-time.After(20 * time.Millisecond):
	}
	if got := ht.GetString("key"); got != "" {
		close(releaseSync)
		t.Fatalf("GetString(key) before fsync = %q, want command not applied", got)
	}
	close(releaseSync)
	if got := <-response; !got.OK {
		t.Fatalf("ExecuteCommand() after fsync = %#v, want ok", got)
	}
	if got := ht.GetString("key"); got != "value" {
		t.Fatalf("GetString(key) after fsync = %q, want value", got)
	}
}

func TestCommandJournalGroupCommitReappendsSuffixAfterRejectedCommand(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournalWithOptions(path, CommandJournalOptions{
		Format:              DefaultCommandJournalFormat,
		GroupCommitMaxBatch: 1,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournalWithOptions() error = %v", err)
	}
	defer journal.Close()

	ht := newTestTrie(t)
	requests := []CacheCommandRequest{
		{Command: "SETSTR", Key: "first", Value: "one"},
		{Command: "SETINT", Key: "rejected", Value: "not-an-integer"},
		{Command: "SETSTR", Key: "last", Value: "three"},
	}
	jobs := make([]*commandJournalJob, len(requests))
	for idx, request := range requests {
		jobs[idx] = &commandJournalJob{
			trie:           ht,
			request:        request,
			journalRequest: normalizeJournalRequest(request, time.Unix(1_000, 0)),
			result:         make(chan CacheCommandResponse, 1),
		}
	}
	journal.processGroupCommit(jobs)

	if response := <-jobs[0].result; !response.OK {
		t.Fatalf("first response = %#v, want ok", response)
	}
	if response := <-jobs[1].result; response.OK {
		t.Fatalf("rejected response = %#v, want error", response)
	}
	if response := <-jobs[2].result; !response.OK {
		t.Fatalf("last response = %#v, want ok", response)
	}
	if got := ht.GetString("first"); got != "one" {
		t.Fatalf("GetString(first) = %q, want one", got)
	}
	if got := ht.GetString("rejected"); got != "" {
		t.Fatalf("GetString(rejected) = %q, want missing", got)
	}
	if got := ht.GetString("last"); got != "three" {
		t.Fatalf("GetString(last) = %q, want three", got)
	}
	tail, err := journal.Tail(0, 10)
	if err != nil {
		t.Fatalf("Tail() error = %v", err)
	}
	if len(tail.Entries) != 2 || tail.Entries[0].Request.Key != "first" || tail.Entries[1].Request.Key != "last" {
		t.Fatalf("Tail().Entries = %#v, want first and re-appended last", tail.Entries)
	}
	if tail.Entries[0].Sequence != 1 || tail.Entries[1].Sequence != 2 {
		t.Fatalf("Tail() sequences = %d/%d, want contiguous 1/2", tail.Entries[0].Sequence, tail.Entries[1].Sequence)
	}

	replayed := newTestTrie(t)
	if _, err := journal.Replay(replayed, 0); err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if replayed.GetString("first") != "one" || replayed.GetString("last") != "three" || replayed.GetString("rejected") != "" {
		t.Fatal("Replay() did not preserve successful group commit commands")
	}
}

func TestCommandJournalGroupCommitSyncFailureDoesNotApply(t *testing.T) {
	journal, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{
		Format:              DefaultCommandJournalFormat,
		GroupCommitMaxBatch: 1,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournalWithOptions() error = %v", err)
	}
	defer journal.Close()

	var syncs int
	journal.syncHook = func() error {
		syncs++
		if syncs == 1 {
			return errors.New("injected fsync failure")
		}
		return journal.file.Sync()
	}
	ht := newTestTrie(t)
	request := CacheCommandRequest{Command: "SETSTR", Key: "key", Value: "value"}
	job := &commandJournalJob{
		trie:           ht,
		request:        request,
		journalRequest: normalizeJournalRequest(request, time.Unix(1_001, 0)),
		result:         make(chan CacheCommandResponse, 1),
	}
	journal.processGroupCommit([]*commandJournalJob{job})

	if response := <-job.result; response.OK || !strings.Contains(response.Message, "injected fsync failure") {
		t.Fatalf("group commit response = %#v, want injected fsync failure", response)
	}
	if got := ht.GetString("key"); got != "" {
		t.Fatalf("GetString(key) = %q, want command unapplied", got)
	}
	if sequence := journal.Sequence(); sequence != 0 {
		t.Fatalf("Sequence() = %d, want rollback to zero", sequence)
	}
	if tail, err := journal.Tail(0, 10); err != nil || len(tail.Entries) != 0 {
		t.Fatalf("Tail() = %#v/%v, want empty journal after fsync failure", tail, err)
	}
}

func TestCommandJournalRecordBatchSyncFailureDoesNotApply(t *testing.T) {
	journal, err := OpenCommandJournal(filepath.Join(t.TempDir(), "commands.journal"))
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	var syncs int
	journal.syncHook = func() error {
		syncs++
		if syncs == 1 {
			return errors.New("injected batch fsync failure")
		}
		return journal.file.Sync()
	}
	trie := newTestTrie(t)
	records := []CommandJournalRecord{
		{Sequence: 1, Request: CacheCommandRequest{Command: "SETSTR", Key: "first", Value: "one"}},
		{Sequence: 2, Request: CacheCommandRequest{Command: "SETINT", Key: "second", Value: "2"}},
	}
	applied, response := journal.executeJournalRecordsBatch(trie, records)
	if applied != 0 || response.OK || !strings.Contains(response.Message, "injected batch fsync failure") {
		t.Fatalf("executeJournalRecordsBatch() = %d/%#v, want sync failure", applied, response)
	}
	if trie.Exists("first") || trie.Exists("second") || journal.Sequence() != 0 {
		t.Fatal("failed record batch changed cache or journal sequence")
	}
	if tail, err := journal.Tail(0, 10); err != nil || len(tail.Entries) != 0 {
		t.Fatalf("Tail() = %#v/%v, want empty journal", tail, err)
	}
}

func TestCommandJournalIdempotencyReplicatedRecordIsRemembered(t *testing.T) {
	journal, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{
		GroupCommitMaxBatch: DefaultJournalGroupCommitMaxBatch,
		IdempotencyCapacity:  8,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()

	trie := newTestTrie(t)
	request := CacheCommandRequest{
		Command:        "INC",
		Key:            "replicated-counter",
		Value:          "1",
		IdempotencyKey: "replicated-request-1",
	}
	applied, response := journal.executeJournalRecordsBatch(trie, []CommandJournalRecord{
		{Sequence: 1, Request: request},
	})
	if applied != 1 || !response.OK {
		t.Fatalf("executeJournalRecordsBatch() = %d/%#v, want one applied record", applied, response)
	}

	duplicate := journal.ExecuteCommand(trie, request)
	if !duplicate.OK {
		t.Fatalf("duplicate ExecuteCommand() = %#v, want success", duplicate)
	}
	if got := trie.GetCounter("replicated-counter"); got != 1 {
		t.Fatalf("GetCounter(replicated-counter) = %d, want one increment", got)
	}
	if got := journal.Sequence(); got != 1 {
		t.Fatalf("Sequence() = %d, want replicated record only", got)
	}
}

func TestCommandJournalSizeBufferRollback(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		for _, mode := range []string{"group", "keyed", "direct", "compact"} {
			t.Run(string(format)+"/"+mode, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "commands.journal")
				j, err := OpenCommandJournalWithOptions(path, CommandJournalOptions{Format: format, GroupCommitMaxBatch: 1, IdempotencyCapacity: 128})
				if err != nil {
					t.Fatal(err)
				}
				defer j.Close()
				trie := newTestTrie(t)
				var expected []string
				var expectedBytes []byte
				for _, tc := range []struct{ n, first, second int }{
					{64, 3, 62}, {65, 3, 63}, {66, 0, 65}, {67, 66, -1}, {68, -1, -1},
					{130, 0, 65}, {131, 0, 65}, {256, 0, 127},
				} {
					n := tc.n
					if n == 256 {
						j.recordBatchChunkBytes = 512
					}
					jobs := make([]*commandJournalJob, n)
					records := make([]CommandJournalRecord, n)
					compact := make([]compactCommandJournalRecord, n)
					group := mode == "group" || mode == "keyed"
					for i := range records {
						key := strconv.Itoa(n) + "-" + strconv.Itoa(i)
						value := strconv.Itoa(i)
						rejected := i == tc.first || i == tc.second
						if rejected {
							value = "invalid"
						}
						req := CacheCommandRequest{Command: "SETINT", Key: key, Value: value}
						if mode == "keyed" {
							req.IdempotencyKey = key
						}
						check, err := newCommandIdempotencyCheck(req)
						if err != nil {
							t.Fatal(err)
						}
						if !rejected && (group || tc.first < 0 || i < tc.first) {
							expected = append(expected, key)
							entry := commandJournalEntry{Version: commandJournalVersion, Sequence: uint64(len(expected)), Request: req,
								IdempotencyFingerprint: commandIdempotencyFingerprintData(check)}
							data, err := marshalCommandJournalEntry(entry, format)
							if err != nil {
								t.Fatal(err)
							}
							expectedBytes = append(expectedBytes, data...)
						}
						jobs[i] = &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, result: make(chan CacheCommandResponse, 1)}
						records[i].Request = req
						compact[i] = compactCommandJournalRecord{Key: key, Value: value, Command: compactCommandJournalSetCounter}
					}
					if group {
						j.processGroupCommit(jobs)
						for i, job := range jobs {
							if resp := <-job.result; resp.OK != (i != tc.first && i != tc.second) {
								t.Fatalf("n=%d job %d: %+v", n, i, resp)
							}
						}
					} else {
						var applied int
						var resp CacheCommandResponse
						if mode == "direct" {
							applied, resp = j.executeJournalRecordsBatch(trie, records)
						} else {
							applied, resp = j.executeCompactJournalRecordsBatch(trie, compact)
						}
						want := tc.first
						if want < 0 {
							want = n
						}
						if resp.OK != (want == n) || applied != want {
							t.Fatalf("n=%d applied %d: %+v", n, applied, resp)
						}
					}
					raw, err := os.ReadFile(path)
					if err != nil || !bytes.Equal(raw, expectedBytes) || j.Sequence() != uint64(len(expected)) {
						t.Fatalf("n=%d retained %d bytes, want %d: %v", n, len(raw), len(expectedBytes), err)
					}
				}
				var got []string
				_, err = scanCommandJournalEntries(path, func(entry commandJournalEntry) error {
					got = append(got, entry.Request.Key)
					if entry.Sequence != uint64(len(got)) {
						t.Fatalf("sequence %d at position %d", entry.Sequence, len(got))
					}
					return nil
				})
				if err != nil || !reflect.DeepEqual(got, expected) || j.Sequence() != uint64(len(expected)) {
					t.Fatalf("rollback changed retained keys or sequence: %v", err)
				}
			})
		}
	}
}

func TestCommandJournalBatchCheckStorageCapacity(t *testing.T) {
	const n = 256
	for _, first := range []int{0, 1, 128, 255, n} {
		var batch journalBatchChecks
		for i := range n {
			check := commandIdempotencyCheck{enabled: i >= first}
			check.fingerprint[0] = byte(i)
			fp := batch.add(i, n, check)
			if i < first {
				if fp != nil || batch.checks != nil {
					t.Fatal("allocated for unkeyed prefix")
				}
			} else if len(fp) != commandIdempotencyFingerprintSize || fp[0] != byte(i) {
				t.Fatal("wrong fingerprint")
			}
		}
		if cap(batch.checks) != n-first || len(batch.checks) != n-first {
			t.Fatalf("first key %d: got %d slots", first, cap(batch.checks))
		}
	}
}

func TestCommandJournalBatchCheckStorageOffsets(t *testing.T) {
	for _, scalar := range []bool{false, true} {
		j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{GroupCommitMaxBatch: 1, IdempotencyCapacity: 128})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()
		trie := newTestTrie(t)
		for _, first := range []int{0, 1, 32, 63} {
			base := j.Sequence()
			records := make([]CommandJournalRecord, 64)
			for i := range records {
				req := CacheCommandRequest{Command: "SETSTR", Key: "k", Value: "value"}
				if i == first || i == 63 {
					req.IdempotencyKey = strconv.FormatUint(base+uint64(i)+1, 10)
				}
				records[i].Request = req
			}
			if n, resp := j.executeJournalRecordsBatchWithScalarBatch(trie, records, scalar); !resp.OK || n != len(records) {
				t.Fatalf("scalar=%t first=%d applied=%d: %v", scalar, first, n, resp.Message)
			}
			for _, i := range []int{first, 63} {
				got := j.idempotency.entries[records[i].Request.IdempotencyKey]
				if got.sequence != base+uint64(i)+1 || !got.response.OK {
					t.Fatalf("scalar=%t first=%d index=%d sequence=%d", scalar, first, i, got.sequence)
				}
			}
		}
	}
}

func TestCommandJournalBatchCheckStorage(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		for _, capacity := range []int{0, 16} {
			t.Run(string(format)+"/"+strconv.Itoa(capacity), func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "commands.journal")
				j, err := OpenCommandJournalWithOptions(path, CommandJournalOptions{Format: format, GroupCommitMaxBatch: 1, IdempotencyCapacity: capacity})
				if err != nil {
					t.Fatal(err)
				}
				defer j.Close()
				trie := newTestTrie(t)
				inc := func(key, value string) CommandJournalRecord {
					return CommandJournalRecord{Request: CacheCommandRequest{Command: "INC", Key: "counter", Value: value, IdempotencyKey: key}}
				}
				apply := func(records []CommandJournalRecord, want int) {
					t.Helper()
					n, resp := j.executeJournalRecordsBatch(trie, records)
					if n != want || resp.OK != (want == len(records)) {
						t.Fatalf("applied %d: %+v", n, resp)
					}
				}
				apply([]CommandJournalRecord{inc("", "1"), inc("", "2")}, 2)
				apply([]CommandJournalRecord{inc("", "3"), inc("kept", "4"), inc("bad", "bad"), inc("suffix", "5")}, 2)
				if j.Sequence() != 4 {
					t.Fatal("wrong rollback position")
				}
				apply([]CommandJournalRecord{inc("retry", "6")}, 1)
				if capacity == 0 {
					if len(j.idempotency.entries) != 0 {
						t.Fatal("disabled journal remembered keys")
					}
				} else if len(j.idempotency.entries) != 2 || j.idempotency.entries["kept"].sequence != 4 || j.idempotency.entries["retry"].sequence != 5 {
					t.Fatal("incorrect remembered prefix or retry sequence")
				}
				seen := 0
				_, err = scanCommandJournalEntries(path, func(entry commandJournalEntry) error {
					seen++
					keyed := capacity > 0 && seen >= 4
					if entry.Sequence != uint64(seen) || (entry.Request.IdempotencyKey != "") != keyed ||
						(len(entry.IdempotencyFingerprint) != 0) != keyed {
						t.Fatalf("unexpected key or sequence at %d", seen)
					}
					return nil
				})
				if err != nil || seen != 5 {
					t.Fatalf("scan count %d: %v", seen, err)
				}
				replayed := newTestTrie(t)
				if seq, err := j.Replay(replayed, 0); err != nil || seq != 5 {
					t.Fatalf("replayed through %d: %v", seq, err)
				}
				for _, db := range []*HatTrie{trie, replayed} {
					if got := db.ExecuteCommand(CacheCommandRequest{Command: "GET", Key: "counter"}); !got.OK || got.Value != "16" {
						t.Fatalf("counter: %+v", got)
					}
				}
			})
		}
	}
}

func TestCommandJournalWorkerInterruptedLifetime(t *testing.T) {
	j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{Format: CommandJournalFormatBinary, GroupCommitMaxBatch: 1, IdempotencyCapacity: 64})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	trie := newTestTrie(t)
	j.groupCommitJobs = make(chan *commandJournalJob, 1)
	j.groupCommitJobs <- &commandJournalJob{}
	var first **commandJournalJob
	for round := range 5 {
		if round == 4 {
			<-j.groupCommitJobs
		}
		// A has interrupted aliases. B has a contiguous borrowed run
		// of the same length. Swap their entry positions halfway.
		pattern := "aabbbbbbaaaa"
		if round == 2 {
			// Too short for exact sizing. Neither list may be kept.
			pattern = "aabbbbaa"
		} else if round >= 3 {
			pattern = "baabbbbbaaaa"
		}
		var jobs []*commandJournalJob
		for _, key := range pattern {
			req := CacheCommandRequest{Command: "INC", Key: "counter", Value: "1", IdempotencyKey: fmt.Sprintf("%d-%c", round, key)}
			check, err := newCommandIdempotencyCheck(req)
			if err != nil {
				t.Fatal(err)
			}
			jobs = append(jobs, &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, result: make(chan CacheCommandResponse, 1)})
		}
		original := append([]*commandJournalJob(nil), jobs...)
		j.processGroupCommit(jobs)
		kept := j.groupCommitEntries
		if round == 4 {
			if kept != nil {
				t.Fatal("retained entries after drain")
			}
		} else if round == 2 {
			if len(kept) != 0 {
				t.Fatal("retained inexact storage")
			}
		} else {
			index := round / 3
			if len(kept) != 2 || kept[1-index].aliases != nil || cap(kept[index].aliases) != 5 {
				t.Fatalf("round %d: wrong list retained", round)
			}
			slots := kept[index].aliases[:5]
			for _, job := range slots {
				if job != nil {
					t.Fatal("retained completed job")
				}
			}
			if round == 0 {
				first = &slots[0]
			} else if round == 1 && first != &slots[0] {
				t.Fatal("interrupted list not reused")
			}
		}
		for i, job := range original {
			if jobs[i] != job || len(job.result) != 1 || !(<-job.result).OK {
				t.Fatalf("round %d job %d: unexpected slot or response", round, i)
			}
		}
		if j.Sequence() != uint64(2*(round+1)) || uint64(trie.GetCounter("counter")) != j.Sequence() {
			t.Fatalf("round %d: unexpected counter or sequence", round)
		}
	}
	j.groupCommitJobs = nil
}

func TestCommandJournalWorkerPeriodicLifetime(t *testing.T) {
	j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{Format: CommandJournalFormatBinary, GroupCommitMaxBatch: 1, IdempotencyCapacity: 64})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	trie := newTestTrie(t)
	j.groupCommitJobs = make(chan *commandJournalJob, 1)
	j.groupCommitJobs <- &commandJournalJob{}
	var first **commandJournalJob
	for round, n := range []int{130, 130, 17, 257, 64, 64, 64, 64, 64} {
		if round == 8 {
			<-j.groupCommitJobs
		}
		fail := round == 5
		j.writeHook = nil
		if fail {
			j.writeHook = func([]byte) (int, error) { return 0, errors.New("injected failure") }
		}
		width := 2
		if round == 2 || round == 3 {
			width = 8
		}
		if round == 6 {
			width = n
		}
		jobs := make([]*commandJournalJob, n)
		for i := range jobs {
			req := CacheCommandRequest{Command: "INC", Key: "counter", Value: "1", IdempotencyKey: fmt.Sprintf("%d-%d", round, i%width)}
			if round == 1 && i%width == 0 {
				req.Value = "invalid"
			}
			check, err := newCommandIdempotencyCheck(req)
			if err != nil {
				t.Fatal(err)
			}
			jobs[i] = &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, result: make(chan CacheCommandResponse, 1)}
		}
		original := append([]*commandJournalJob(nil), jobs...)
		seq := j.Sequence()
		j.processGroupCommit(jobs)
		kept := j.groupCommitEntries
		wantLists := width
		if n > 256 || fail || width == n || round == 8 {
			wantLists = 0
		}
		if len(kept) != wantLists || ((fail || round == 8) && kept != nil) {
			t.Fatalf("round %d: retained %d entries", round, len(kept))
		}
		for i, entry := range kept[:cap(kept)] {
			wantCap := 0
			if i < wantLists && (n-1-i)/width >= 2 {
				wantCap = (n - 1 - i) / width
			}
			if entry.job != nil || len(entry.aliases) != 0 || cap(entry.aliases) != wantCap {
				t.Fatalf("round %d: stale entry or incorrect capacity at %d", round, i)
			}
			for _, job := range entry.aliases[:wantCap] {
				if job != nil {
					t.Fatalf("round %d: retained completed job", round)
				}
			}
		}
		if round == 0 {
			first = &kept[0].aliases[:1][0]
		} else if round == 1 && first != &kept[0].aliases[:1][0] {
			t.Fatal("first alias list was not reused through retry")
		}
		for i, job := range original {
			want := !fail && !(round == 1 && i%width == 0)
			if jobs[i] != job || len(job.result) != 1 || (<-job.result).OK != want {
				t.Fatalf("round %d job %d: unexpected slot or response", round, i)
			}
		}
		added := width
		if fail {
			added = 0
		} else if round == 1 {
			added--
		}
		if j.Sequence() != seq+uint64(added) || uint64(trie.GetCounter("counter")) != j.Sequence() {
			t.Fatalf("round %d: unexpected counter or sequence", round)
		}
	}
	j.groupCommitJobs = nil
}

func TestCommandJournalWorkerMixedSizes(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		path := filepath.Join(t.TempDir(), "commands.journal")
		j, err := OpenCommandJournalWithOptions(path, CommandJournalOptions{Format: format, GroupCommitMaxBatch: 1, IdempotencyCapacity: 512})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()
		trie := newTestTrie(t)
		// Keep a queued job until the final group drains the backlog.
		j.groupCommitJobs = make(chan *commandJournalJob, 1)
		j.groupCommitJobs <- &commandJournalJob{}
		var expected []byte
		var seq uint64
		for round, n := range []int{130, 65, 64, 257, 128, 66, 65, 256, 128, 66, 65, 2048, 2048, 2048, 2048, 2048, 65} {
			keyed := round%2 == 1 || round == 0 || round >= 8
			if round == 11 {
				j.groupCommitMaxBatch = n
				j.groupCommitJobs = make(chan *commandJournalJob, n)
				for range n {
					j.groupCommitJobs <- &commandJournalJob{}
				}
			}
			if round == 12 || round == 14 {
				keyed = false
			}
			if round == 10 || round == 15 {
				<-j.groupCommitJobs
			}
			if round == 16 {
				for len(j.groupCommitJobs) > 0 {
					<-j.groupCommitJobs
				}
			}
			fail := round == 4 || round == 8 || round == 13
			run, invalid := 2, 3
			last := n - 1
			if round == 5 || round == 8 || round == 10 {
				run, invalid = 32, 33
				last = n - 16
			}
			j.writeHook = nil
			if fail {
				j.writeHook = func([]byte) (int, error) { return 0, errors.New("injected write failure") }
			}
			jobs := make([]*commandJournalJob, n)
			for i := range jobs {
				key := fmt.Sprintf("%d-%d", round, i)
				req := CacheCommandRequest{Command: "SETINT", Key: key, Value: strconv.Itoa(i)}
				if keyed {
					req.IdempotencyKey = key
					// A rejected key must be free for a different command next group.
					if round == 1 && i == 2 {
						req.IdempotencyKey = "0-3"
					}
					if i > 0 && i < run {
						req = jobs[0].request
					}
					if i > last {
						req = jobs[last].request
					}
				}
				if i == invalid {
					req.Value = "invalid"
				}
				check, err := newCommandIdempotencyCheck(req)
				if err != nil {
					t.Fatal(err)
				}
				jobs[i] = &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, result: make(chan CacheCommandResponse, 1)}
				if fail || i == invalid || i > last || (keyed && i > 0 && i < run) {
					continue
				}
				seq++
				raw, err := marshalCommandJournalEntry(commandJournalEntry{
					Version: commandJournalVersion, Sequence: seq, Request: req,
					IdempotencyFingerprint: commandIdempotencyFingerprintData(check),
				}, format)
				if err != nil {
					t.Fatal(err)
				}
				expected = append(expected, raw...)
			}
			j.processGroupCommit(jobs)
			keep := keyed && n <= 256 && !fail && len(j.groupCommitJobs) > 0
			entries := j.groupCommitEntries
			if (entries != nil) != keep || len(entries) != 0 || cap(entries) > 256 || (keep && cap(entries) < n) {
				t.Fatalf("round %d: unexpected entry storage len=%d cap=%d", round, len(entries), cap(entries))
			}
			for _, e := range entries[:cap(entries)] {
				if e.job != nil || e.aliases != nil {
					t.Fatalf("round %d: stale journal entry", round)
				}
			}
			if (fail || len(j.groupCommitJobs) == 0) && (j.groupCommitSizes != nil || j.groupCommitBuffer != nil) {
				t.Fatalf("round %d retained buffers after failure or drain", round)
			}
			if round == 15 && cap(j.groupCommitSizes) > 1024 {
				t.Fatal("oversized rollback storage retained with a partial queue")
			}
			for i, job := range jobs {
				if resp := <-job.result; resp.OK != (!fail && i != invalid) {
					t.Fatalf("round %d job %d: %+v", round, i, resp)
				}
			}
			if raw, err := os.ReadFile(path); err != nil || !bytes.Equal(raw, expected) || j.Sequence() != seq {
				t.Fatalf("round %d: journal mismatch: %v", round, err)
			}
		}
	}
}

func TestCommandJournalWorkerRollbackLifetime(t *testing.T) {
	const n = 2048
	j := &CommandJournal{groupCommitMaxBatch: n, groupCommitJobs: make(chan *commandJournalJob, n)}
	for range n - 1 {
		j.groupCommitJobs <- &commandJournalJob{}
	}
	sizes := make([]uint32, 1025)
	j.retainGroupBuffersLocked(nil, sizes)
	if j.groupCommitSizes != nil {
		t.Fatal("partial queue retained large rollback storage")
	}
	j.groupCommitJobs <- &commandJournalJob{}
	j.retainGroupBuffersLocked(nil, sizes)
	if len(j.groupCommitSizes) != 0 || cap(j.groupCommitSizes) != len(sizes) || &j.groupCommitSizes[:1][0] != &sizes[0] {
		t.Fatal("full queue did not reuse large rollback storage")
	}
}

func TestCommandJournalWorkerBufferLifetime(t *testing.T) {
	j := &CommandJournal{groupCommitJobs: make(chan *commandJournalJob, 1)}
	small := make([]byte, 128)
	sizes := make([]uint32, 1024)
	j.retainGroupBuffersLocked(small, sizes)
	if j.groupCommitBuffer != nil || j.groupCommitSizes != nil {
		t.Fatal("idle worker retained its buffer")
	}
	j.groupCommitJobs <- &commandJournalJob{}
	j.retainGroupBuffersLocked(make([]byte, 1, defaultCommandJournalRecordBatchChunkBytes+1), make([]uint32, 1, 1025))
	if j.groupCommitBuffer != nil || j.groupCommitSizes != nil {
		t.Fatal("worker retained an oversized buffer")
	}
	j.retainGroupBuffersLocked(small, sizes)
	var local journalRecordSizes
	if &local.forGroup(64, &j.groupCommitSizes)[0] != &local[0] || &local.forGroup(65, &j.groupCommitSizes)[0] != &sizes[0] {
		t.Fatal("wrong record-size storage at stack boundary")
	}
	if len(j.groupCommitBuffer) != 0 || cap(j.groupCommitBuffer) != cap(small) || &j.groupCommitBuffer[:1][0] != &small[0] {
		t.Fatal("expected empty view for queued group")
	}
}

func TestCommandJournalWorkerEncoding(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		path := filepath.Join(t.TempDir(), "commands.journal")
		j, err := OpenCommandJournalWithOptions(path, CommandJournalOptions{Format: format, GroupCommitMaxBatch: 1, IdempotencyCapacity: 16})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()
		trie := newTestTrie(t)
		j.groupCommitMaxBatch = 2
		j.groupCommitJobs = make(chan *commandJournalJob, 10)
		j.groupCommitDone = make(chan struct{})
		results := make(chan CacheCommandResponse, 10)
		var expected []byte
		var seq uint64
		for i := range 10 {
			req := CacheCommandRequest{Command: "SETSTR", Key: strconv.Itoa(i), Value: "value"}
			if i == 2 {
				req.Command = "SETINT" // Reject and retry job 3.
			}
			if i == 3 || i == 9 {
				req.IdempotencyKey = req.Key
			}
			if i == 6 {
				req.Value = strings.Repeat("z", 160<<10)
			}
			check, err := newCommandIdempotencyCheck(req)
			if err != nil {
				t.Fatal(err)
			}
			j.groupCommitJobs <- &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, result: results}
			if i == 2 || i == 4 || i == 5 {
				continue
			}
			seq++
			data, err := marshalCommandJournalEntry(commandJournalEntry{
				Version: commandJournalVersion, Sequence: seq, Request: req,
				IdempotencyFingerprint: commandIdempotencyFingerprintData(check),
			}, format)
			if err != nil {
				t.Fatal(err)
			}
			expected = append(expected, data...)
		}
		writes := 0
		j.writeHook = func(data []byte) (int, error) {
			writes++
			if writes == 4 {
				n, err := j.file.Write(data[:len(data)/2])
				if err != nil {
					return n, err
				}
				return n, errors.New("injected partial group write")
			}
			return j.file.Write(data)
		}
		close(j.groupCommitJobs)
		j.runGroupCommit()
		j.groupCommitJobs = nil
		if j.groupCommitBuffer != nil {
			t.Fatal("worker retained buffer after draining queue")
		}
		if len(results) != 10 || j.Sequence() != seq {
			t.Fatalf("results=%d sequence=%d", len(results), j.Sequence())
		}
		for i := range 10 {
			if resp := <-results; resp.OK != (i != 2 && i != 4 && i != 5) {
				t.Fatalf("job %d: %+v", i, resp)
			}
		}
		if raw, err := os.ReadFile(path); err != nil || !bytes.Equal(raw, expected) {
			t.Fatalf("%s journal bytes differ: %v", format, err)
		}
	}
}

func TestCommandJournalWorkerWindows(t *testing.T) {
	// synctest requires synchronous timers. WorkerBatches exercises the
	// caller's timer mode on the real clock.
	t.Setenv("GODEBUG", os.Getenv("GODEBUG")+",asynctimerchan=0")
	for _, tc := range []struct {
		size     int
		adaptive bool
	}{{4, false}, {4, true}, {257, false}, {257, true}} {
		size, adaptive := tc.size, tc.adaptive
		synctest.Test(t, func(t *testing.T) {
			j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{GroupCommitMaxBatch: 1})
			if err != nil {
				t.Fatal(err)
			}
			defer j.Close()
			j.groupCommitMaxBatch = size
			j.groupCommitWindow = time.Second
			j.adaptiveGroupCommit = adaptive
			j.groupCommitJobs = make(chan *commandJournalJob, size)
			j.groupCommitDone = make(chan struct{})
			trie := newTestTrie(t)
			req := CacheCommandRequest{Command: "INC", Key: "counter", Value: "1"}
			results := make(chan CacheCommandResponse, size+5)
			enqueue := func(n int) {
				for range n {
					j.groupCommitJobs <- &commandJournalJob{trie: trie, request: req, journalRequest: req, result: results}
				}
			}
			start := time.Now()
			var commits []time.Duration
			j.syncHook = func() error {
				commits = append(commits, time.Since(start))
				// Queue the next group before the worker samples queue depth.
				switch len(commits) {
				case 1:
					enqueue(size)
				case 2:
					enqueue(2)
				case 3:
					enqueue(1)
				}
				return nil
			}
			enqueue(1)
			go j.runGroupCommit()
			for range size + 4 {
				if resp := <-results; !resp.OK {
					t.Fatal(resp.Message)
				}
			}
			enqueue(1)
			synctest.Wait()
			if err := j.Close(); err != nil {
				t.Fatal(err)
			}
			third := 2 * time.Second
			if adaptive {
				third = time.Second + time.Second/4
			}
			want := []time.Duration{time.Second, time.Second, third, third + time.Second, third + time.Second}
			if !reflect.DeepEqual(commits, want) || len(results) != 1 || j.Sequence() != uint64(size+5) {
				t.Fatalf("adaptive=%t commits=%v want=%v pending=%d sequence=%d", adaptive, commits, want, len(results), j.Sequence())
			}
		})
	}
}

func TestCommandJournalWorkerShortGroups(t *testing.T) {
	for _, window := range []time.Duration{0, time.Hour} {
		for _, n := range []int{2, 3, 4, 5, 6, 7, 8, 9, 257} {
			j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{GroupCommitMaxBatch: 1, IdempotencyCapacity: 16})
			if err != nil {
				t.Fatal(err)
			}
			j.groupCommitMaxBatch = 257
			j.groupCommitWindow = window
			j.groupCommitJobs = make(chan *commandJournalJob, 257)
			j.groupCommitDone = make(chan struct{})
			trie := newTestTrie(t)
			submissions := make([]*CommandJournalSubmission, n)
			for i := range submissions {
				req := CacheCommandRequest{Command: "INC", Key: "counter", Value: "1", IdempotencyKey: strconv.Itoa(i % 2)}
				check, err := newCommandIdempotencyCheck(req)
				if err != nil {
					t.Fatal(err)
				}
				submissions[i] = newCommandJournalSubmission()
				j.groupCommitJobs <- &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, submission: submissions[i]}
			}
			close(j.groupCommitJobs)
			j.runGroupCommit()
			j.groupCommitJobs = nil
			if err := j.Close(); err != nil {
				t.Fatal(err)
			}
			if trie.GetCounter("counter") != 2 || j.Sequence() != 2 {
				t.Fatalf("window %v size %d: duplicate or missing command", window, n)
			}
			for i, s := range submissions {
				if s.Status() != AsyncCommandSubmissionCompleted || s.Sequence() != uint64(i%2+1) {
					t.Fatalf("window %v size %d: wrong sequence for job %d", window, n, i)
				}
			}
		}
	}
}

func TestCommandJournalWorkerTwoThenFull(t *testing.T) {
	const limit = 257
	j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{GroupCommitMaxBatch: 1, IdempotencyCapacity: 16})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	j.groupCommitMaxBatch = limit
	j.groupCommitWindow = 0
	j.groupCommitJobs = make(chan *commandJournalJob, limit)
	j.groupCommitDone = make(chan struct{})
	trie := newTestTrie(t)
	results := make(chan CacheCommandResponse, limit+2)
	enqueue := func(key string, n int) {
		req := CacheCommandRequest{Command: "INC", Key: "counter", Value: "1", IdempotencyKey: key}
		check, err := newCommandIdempotencyCheck(req)
		if err != nil {
			t.Fatal(err)
		}
		for range n {
			j.groupCommitJobs <- &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, result: results}
		}
	}
	enqueue("pair", 2)
	syncs := 0
	j.syncHook = func() error {
		syncs++
		if syncs == 1 {
			if len(j.groupCommitJobs) != 0 {
				t.Fatal("pair split across groups")
			}
			enqueue("full", limit)
			close(j.groupCommitJobs)
		}
		return nil
	}
	j.runGroupCommit()
	j.groupCommitJobs = nil
	j.syncHook = nil
	if syncs != 2 || j.Sequence() != 2 || trie.GetCounter("counter") != 2 || len(results) != limit+2 {
		t.Fatal("wrong completion after pair followed by full group")
	}
	for range limit + 2 {
		if resp := <-results; !resp.OK {
			t.Fatal(resp.Message)
		}
	}
}

func TestCommandJournalWorkerQueuedAliases(t *testing.T) {
	const n = 257
	for _, window := range []time.Duration{0, time.Hour} {
		j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{GroupCommitMaxBatch: 1, IdempotencyCapacity: 16})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()
		trie := newTestTrie(t)
		j.groupCommitMaxBatch = n
		j.groupCommitWindow = window
		j.groupCommitJobs = make(chan *commandJournalJob, n)
		j.groupCommitDone = make(chan struct{})
		var submissions []*CommandJournalSubmission
		enqueue := func(group, count int) {
			if len(j.groupCommitJobs) != 0 {
				t.Fatal("previous group was not fully collected")
			}
			req := CacheCommandRequest{Command: "INC", Key: "counter", Value: "1", IdempotencyKey: strconv.Itoa(group)}
			check, err := newCommandIdempotencyCheck(req)
			if err != nil {
				t.Fatal(err)
			}
			for range count {
				s := newCommandJournalSubmission()
				submissions = append(submissions, s)
				j.groupCommitJobs <- &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, submission: s}
			}
		}
		enqueue(0, n)
		// Refill the production-sized queue while the previous aliases are live.
		syncs := 0
		j.syncHook = func() error {
			syncs++
			switch syncs {
			case 1:
				enqueue(1, n)
			case 2:
				enqueue(2, n-1)
				close(j.groupCommitJobs)
			}
			return nil
		}
		j.runGroupCommit()
		j.groupCommitJobs = nil
		j.syncHook = nil
		select {
		case <-j.groupCommitDone:
		default:
			t.Fatal("worker did not signal shutdown")
		}
		if syncs != 3 || trie.GetCounter("counter") != 3 || j.Sequence() != 3 || len(submissions) != 3*n-1 {
			t.Fatalf("window %v: unexpected groups or counter", window)
		}
		for i, s := range submissions {
			if s.Status() != AsyncCommandSubmissionCompleted || s.Sequence() != uint64(i/n+1) {
				t.Fatalf("window %v: stale alias at %d", window, i)
			}
		}
	}
}

func TestCommandJournalWorkerReleasesJobs(t *testing.T) {
	batch := make([]*commandJournalJob, 256)
	for _, n := range []int{256, 1, 64} {
		for i := range n {
			batch[i] = &commandJournalJob{}
		}
		reused := recycleCommandJournalBatch(batch[:n], nil)
		if len(reused) != 0 || cap(reused) != len(batch) || &reused[:1][0] != &batch[0] {
			t.Fatal("expected empty view of the same storage")
		}
		for i, job := range batch {
			if job != nil {
				t.Fatalf("slot %d retained a job after batch of %d", i, n)
			}
		}
	}
	large := make([]*commandJournalJob, 257)
	queue := make(chan *commandJournalJob, len(large))
	for i := range large {
		large[i] = &commandJournalJob{}
		queue <- &commandJournalJob{}
	}
	reused := recycleCommandJournalBatch(large, queue)
	if len(reused) != 0 || cap(reused) != len(large) || &reused[:1][0] != &large[0] {
		t.Fatal("expected reuse while a full group is queued")
	}
	for i, job := range large {
		if job != nil {
			t.Fatalf("large batch retained job %d", i)
		}
	}
	<-queue
	if recycleCommandJournalBatch(large[:1], queue) != nil || recycleCommandJournalBatch(large[:1], nil) != nil {
		t.Fatal("oversized backing array retained without a full group")
	}
}

func TestCommandJournalWorkerBatches(t *testing.T) {
	for _, window := range []time.Duration{0, time.Millisecond} {
		j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{GroupCommitMaxBatch: 8, GroupCommitWindow: window, IdempotencyCapacity: 64})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()
		trie := newTestTrie(t)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		for round, count := range []int{8, 1, 7, 8, 3} {
			var submissions []*CommandJournalSubmission
			for i := 0; i < count; i++ {
				req := CacheCommandRequest{Command: "INC", Key: "counter", Value: "1", IdempotencyKey: strconv.Itoa(round)}
				s, err := j.SubmitAsyncCommand(trie, req)
				if err != nil {
					t.Fatal(err)
				}
				submissions = append(submissions, s)
			}
			if round == 4 {
				if err := j.Close(); err != nil {
					t.Fatal(err)
				}
			}
			for _, s := range submissions {
				if response, err := s.Wait(ctx); err != nil || !response.OK {
					t.Fatalf("round %d: %+v %v", round, response, err)
				}
			}
			if trie.GetCounter("counter") != int32(round+1) || j.Sequence() != uint64(round+1) {
				t.Fatalf("round %d: stale or missing jobs", round)
			}
		}
	}
}

func TestCommandJournalInterleavedAliases(t *testing.T) {
	for _, repeats := range []int{0, 3, 16, 64, 512} {
		t.Run(strconv.Itoa(repeats), func(t *testing.T) {
			testCommandJournalInterleavedAliases(t, repeats)
		})
	}
}

func testCommandJournalInterleavedAliases(t *testing.T, repeats int) {
	for _, failWrite := range []bool{false, true} {
		j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{GroupCommitMaxBatch: 1, IdempotencyCapacity: 16})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()
		if failWrite {
			j.writeHook = func([]byte) (int, error) { return 0, errors.New("injected write failure") }
		}
		trie := newTestTrie(t)
		// Break borrowed runs with a conflict, other keys and an execution failure.
		keys := []string{
			"a", "bad", "b", "a", "a", "a", "a", "a", // index 7 conflicts
			"a", "a", "bad", "bad", "bad", "b", "b", "a", "b", "b", "bad",
		}
		// Grow each alias list, including the rejected one, across short and long gaps.
		for range repeats {
			keys = append(keys, "a", "bad", "b")
		}
		if repeats == 3 {
			keys = nil
			for range 64 {
				keys = append(keys, "bad", "a", "b")
			}
		}
		if repeats == 0 {
			// The last run has one conflicting fingerprint among matching aliases.
			keys = []string{"a", "a", "bad", "b"}
			for range 64 {
				keys = append(keys, "a")
			}
		}
		jobs := make([]*commandJournalJob, len(keys))
		completions := make([]int, len(keys))
		for i, key := range keys {
			req := CacheCommandRequest{Command: "INC", Key: "counter", Value: "1", IdempotencyKey: key}
			if key == "bad" {
				req.Value = "invalid"
			} else if i == 7 {
				req.Value = "2" // Conflict with a.
			}
			check, err := newCommandIdempotencyCheck(req)
			if err != nil {
				t.Fatal(err)
			}
			jobs[i] = &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, submission: newCommandJournalSubmission()}
			jobs[i].onComplete = func(CacheCommandResponse) { completions[i]++ }
		}
		original := append([]*commandJournalJob(nil), jobs...)
		j.processGroupCommit(jobs)
		for i, job := range original {
			if completions[i] != 1 {
				t.Fatalf("job %d completed %d times", i, completions[i])
			}
			if jobs[i] != job {
				t.Fatalf("batch slot %d overwritten", i)
			}
			want, seq := AsyncCommandSubmissionCompleted, uint64(1)
			switch {
			case i == 7:
				want, seq = AsyncCommandSubmissionRejected, 0
			case failWrite:
				want, seq = AsyncCommandSubmissionFailed, 0
			case keys[i] == "bad":
				want, seq = AsyncCommandSubmissionRejected, 0
			case keys[i] == "b":
				seq = 2
			}
			s := job.submission
			if s.Status() != want || s.Sequence() != seq {
				t.Fatalf("write failure %t job %d: got %v/%d, want %v/%d", failWrite, i, s.Status(), s.Sequence(), want, seq)
			}
		}
		want := uint64(2)
		if failWrite {
			want = 0
		}
		if j.Sequence() != want || uint64(trie.GetCounter("counter")) != want {
			t.Fatal("unexpected journal or counter state")
		}
	}
}

func TestCommandJournalPairPrefix(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		path := filepath.Join(t.TempDir(), "commands.journal")
		j, err := OpenCommandJournalWithOptions(path, CommandJournalOptions{Format: format, GroupCommitMaxBatch: 1, IdempotencyCapacity: 2048})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()
		trie := newTestTrie(t)
		queue := make(chan *commandJournalJob, 1)
		j.groupCommitJobs = queue
		var expected []byte
		var seq uint64
		cases := []struct {
			size, pairs int
			plainTail   bool
			widths      []int
		}{
			{257, 128, false, nil}, {257, 0, false, nil}, {257, 96, false, nil}, {257, 1, false, nil},
			{512, 256, false, nil}, {513, 256, false, nil}, {2049, 512, false, nil}, {4096, 2048, false, nil},
			{257, 8, true, nil}, {257, 9, true, nil}, {768, 256, true, nil}, {768, 257, true, nil},
			{4352, 2048, true, nil}, {4352, 2049, true, nil},
			{769, 0, false, []int{3}}, {2048, 0, false, []int{8}},
			{4097, 0, false, []int{3, 5, 8, 2, 4, 6, 7}},
			{576, 0, false, []int{9}}, {577, 0, false, []int{9}},
			{4096, 0, false, []int{16}}, {4097, 0, false, []int{16}},
			{1024, 0, false, []int{3, 13}}, {1024, 0, false, []int{13, 3}},
			{1024, 0, false, []int{16, 1, 15}},
			{4097, 2048, false, nil},
		}
		for round, tc := range cases {
			pairs := tc.pairs
			jobs := make([]*commandJournalJob, tc.size)
			want := make([]uint64, len(jobs))
			start, end, run := 0, 0, 0
			for i := range jobs {
				key := i
				if len(tc.widths) != 0 {
					if i == end {
						start = i
						end += tc.widths[run%len(tc.widths)]
						run++
					}
					key = start
				} else if i < 2*pairs {
					key &^= 1
				}
				req := CacheCommandRequest{Command: "INC", Key: "counter", Value: "1", IdempotencyKey: fmt.Sprintf("%d-%d", round, key)}
				if i == 7 && key != i {
					req.Value = "2"
				}
				if len(tc.widths) == 0 && (i == 2*pairs || (tc.plainTail && i > 2*pairs)) {
					req.IdempotencyKey = ""
				}
				check, err := newCommandIdempotencyCheck(req)
				if err != nil {
					t.Fatal(err)
				}
				jobs[i] = &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, submission: newCommandJournalSubmission()}
				if key != i {
					if i != 7 {
						want[i] = want[key]
					}
					continue
				}
				seq++
				want[i] = seq
				raw, err := marshalCommandJournalEntry(commandJournalEntry{
					Version: commandJournalVersion, Sequence: seq, Request: req,
					IdempotencyFingerprint: commandIdempotencyFingerprintData(check),
				}, format)
				if err != nil {
					t.Fatal(err)
				}
				expected = append(expected, raw...)
			}
			if round == 0 {
				queue <- jobs[0]
			} else if round == len(cases)-1 {
				<-queue
			}
			j.processGroupCommit(jobs)
			for i, job := range jobs {
				status := AsyncCommandSubmissionCompleted
				if want[i] == 0 {
					status = AsyncCommandSubmissionRejected
				}
				if job.submission.Status() != status || job.submission.Sequence() != want[i] {
					t.Fatalf("%s round %d job %d: unexpected completion", format, round, i)
				}
			}
			actual, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(actual, expected) || j.Sequence() != seq || uint64(trie.GetCounter("counter")) != seq || j.groupCommitEntries != nil {
				t.Fatalf("%s round %d: unexpected records, sequence, counter or retained entries: %v", format, round, err)
			}
		}
		j.groupCommitJobs = nil
	}
}

func TestCommandJournalUniqueRetry(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		path := filepath.Join(t.TempDir(), "commands.journal")
		j, err := OpenCommandJournalWithOptions(path, CommandJournalOptions{Format: format, GroupCommitMaxBatch: 1, IdempotencyCapacity: 512})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()
		trie := newTestTrie(t)
		sub := &CommandJournalSubscription{events: make(chan CommandJournalRecord, 512), stop: make(chan struct{})}
		j.registerCommandJournalSubscription(sub)
		defer j.unregisterCommandJournalSubscription(sub)
		var expected []byte
		var seq uint64
		for round, n := range []int{8, 64, 257, 65} {
			jobs := make([]*commandJournalJob, n)
			want := make([]uint64, n)
			for i := range jobs {
				req := CacheCommandRequest{Command: "INC", Key: "counter", Value: "1", IdempotencyKey: fmt.Sprintf("%d-%d", round, i)}
				if i == 1 {
					req.IdempotencyKey = ""
				}
				if i == 3 {
					req.Value = "invalid"
				}
				if round == 3 && i == n-1 {
					req.IdempotencyKey = "3-0"
				}
				check, err := newCommandIdempotencyCheck(req)
				if err != nil {
					t.Fatal(err)
				}
				jobs[i] = &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, submission: newCommandJournalSubmission()}
				if i == 3 {
					continue
				}
				if round == 3 && i == n-1 {
					want[i] = want[0]
					continue
				}
				seq++
				want[i] = seq
				raw, err := marshalCommandJournalEntry(commandJournalEntry{
					Version: commandJournalVersion, Sequence: seq, Request: req,
					IdempotencyFingerprint: commandIdempotencyFingerprintData(check),
				}, format)
				if err != nil {
					t.Fatal(err)
				}
				expected = append(expected, raw...)
			}
			j.processGroupCommit(jobs)
			for i, job := range jobs {
				if job.submission.Sequence() != want[i] {
					t.Fatalf("%s round %d job %d: sequence %d, want %d", format, round, i, job.submission.Sequence(), want[i])
				}
				if i == 3 || (round == 3 && i == n-1) {
					continue
				}
				if len(sub.events) == 0 {
					t.Fatal("missing notification")
				}
				event := <-sub.events
				if event.Sequence != want[i] || event.Request.IdempotencyKey != job.request.IdempotencyKey {
					t.Fatal("unexpected notification")
				}
			}
			actual, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(actual, expected) || j.Sequence() != seq || uint64(trie.GetCounter("counter")) != seq || len(sub.events) != 0 {
				t.Fatalf("%s round %d: records, sequence, counter or notifications changed: %v", format, round, err)
			}
		}
	}
}

func TestCommandJournalGroupSequenceBoundary(t *testing.T) {
	const last = ^uint64(0)
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		path := filepath.Join(t.TempDir(), "commands.journal")
		j, err := OpenCommandJournalWithOptions(path, CommandJournalOptions{Format: format, GroupCommitMaxBatch: 1, IdempotencyCapacity: 16})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()
		j.mu.Lock()
		err = j.resetToCheckpointLocked(last - 3)
		j.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		sub := &CommandJournalSubscription{events: make(chan CommandJournalRecord, 8), stop: make(chan struct{})}
		j.registerCommandJournalSubscription(sub)
		defer j.unregisterCommandJournalSubscription(sub)
		trie := newTestTrie(t)
		run := func(keys string, want ...uint64) {
			t.Helper()
			var jobs []*commandJournalJob
			for _, key := range keys {
				req := CacheCommandRequest{Command: "INC", Key: "counter", Value: "1", IdempotencyKey: string(key)}
				if key == 'x' {
					req.Value = "bad"
				}
				check, err := newCommandIdempotencyCheck(req)
				if err != nil {
					t.Fatal(err)
				}
				jobs = append(jobs, &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, submission: newCommandJournalSubmission()})
			}
			j.processGroupCommit(jobs)
			for i, job := range jobs {
				if got := job.submission.Sequence(); got != want[i] {
					t.Fatalf("%s %s job %d: sequence %d, want %d", format, keys, i, got, want[i])
				}
			}
		}
		// Preparing b reaches the limit. Rejecting x frees a slot for c.
		run("axbabx", last-2, 0, last-1, last-2, last-1, 0)
		run("cc", last, last)
		run("dd", 0, 0)
		if j.Sequence() != last || trie.GetCounter("counter") != 3 || len(sub.events) != 3 {
			t.Fatalf("%s: unexpected sequence, counter or notification count", format)
		}
		for i, key := range []string{"a", "b", "c"} {
			event := <-sub.events
			want := last - 2 + uint64(i)
			if event.Sequence != want || event.Request.IdempotencyKey != key || j.idempotency.entries[key].sequence != want {
				t.Fatalf("%s: wrong notification or cached sequence for %s", format, key)
			}
		}
	}
}

func TestCommandJournalPendingKeyBound(t *testing.T) {
	check := func(batch []*commandJournalJob) {
		t.Helper()
		unique := make(map[string]bool)
		start := len(batch)
		for i, job := range batch {
			if job.idempotency.enabled {
				start = min(start, i)
				unique[job.idempotency.key] = true
			}
		}
		// A cached prefix may already have been removed before sizing.
		for _, maxKeys := range []int{len(batch) - start, len(batch) + 5} {
			_, span, headEnd, tailStart := journalGroupReservations(batch, maxKeys)
			if headEnd > tailStart {
				t.Fatalf("overlapping runs: head ends at %d, tail starts at %d", headEnd, tailStart)
			}
			end := len(batch)
			for len(span) > 8 && !span[len(span)-1].idempotency.enabled {
				span = span[:len(span)-1]
				end--
			}
			period, suffix := journalKeyPeriod(batch[:end])
			if bound := journalPendingKeyBound(span, period, suffix); bound < len(unique) || bound > len(batch) {
				t.Fatalf("jobs=%d span=%d cycle=%d suffix=%d bound=%d distinct=%d", len(batch), len(span), period, suffix, bound, len(unique))
			}
		}
	}
	job := func(key string) *commandJournalJob {
		return &commandJournalJob{idempotency: commandIdempotencyCheck{enabled: key != "", key: key}}
	}
	for _, n := range []int{9, 17, 257, 513, 1025, 2048} {
		for _, width := range []int{1, 2, 7, 8, 9, n} {
			batch := make([]*commandJournalJob, n)
			for i := range batch {
				batch[i] = job(strconv.Itoa(i % width))
			}
			check(batch)
			batch[n-1] = job("final")
			check(batch)
			for i := n/2 + 1; i < n-1; i++ {
				batch[i] = job("")
			}
			check(batch)
			batch[n/2].idempotency.fingerprint[0]++
			check(batch)
			if n > 32 {
				for i := range 10 {
					batch[i], batch[n-1-i] = job("first"), job("last")
				}
				batch[3].idempotency.fingerprint[0]++
				batch[n-4].idempotency.fingerprint[0]++
				check(batch)
				batch[0] = job("")
				check(batch)
			}
		}
	}
}

func TestCommandJournalKeyPeriod(t *testing.T) {
	for width := 2; width <= 9; width++ {
		jobs := make([]*commandJournalJob, 31)
		for i := range jobs {
			jobs[i] = &commandJournalJob{idempotency: commandIdempotencyCheck{enabled: true, key: strconv.Itoa(i % width)}}
		}
		want := width
		if width > 8 {
			want = 0
		}
		if got, extra := journalKeyPeriod(jobs); got != want || extra != 0 {
			t.Fatalf("width %d: got %d", width, got)
		}
		jobs[30].idempotency.fingerprint[0]++
		if got, extra := journalKeyPeriod(jobs); got != 0 || extra != 0 {
			t.Fatal("accepted late conflict")
		}
		jobs[30].idempotency.fingerprint[0]--
		jobs[30].idempotency.key = "new"
		if got, extra := journalKeyPeriod(jobs); got != want || extra != min(want, 1) {
			t.Fatalf("width %d: got period %d and %d extra keys", width, got, extra)
		}
		if width <= 8 {
			gap := append([]*commandJournalJob(nil), jobs...)
			for i := 17; i < 30; i++ {
				gap[i] = &commandJournalJob{}
			}
			if got, suffix := journalKeyPeriod(gap); got != width || suffix != 14 {
				t.Fatalf("width %d: got period %d and suffix %d", width, got, suffix)
			}
			gap[30] = jobs[1]
			if got, _ := journalKeyPeriod(gap); got != 0 {
				t.Fatal("accepted displaced alias after plain jobs")
			}
			gap[30], gap[25] = jobs[30], jobs[2]
			if got, _ := journalKeyPeriod(gap); got != 0 {
				t.Fatal("accepted keyed job inside gap")
			}
		}
		jobs[30].idempotency.enabled = false
		if got, extra := journalKeyPeriod(jobs); got != 0 || extra != 0 {
			t.Fatal("accepted plain final job")
		}
		jobs[30].idempotency = jobs[29].idempotency
		if got, extra := journalKeyPeriod(jobs); got != 0 || extra != 0 {
			t.Fatal("accepted displaced key")
		}
		jobs[30].idempotency = jobs[30%width].idempotency
		jobs[1].idempotency.enabled = false
		if got, extra := journalKeyPeriod(jobs); got != 0 || extra != 0 {
			t.Fatal("accepted unkeyed job")
		}
	}
}

func TestCommandJournalCommittedPrefix(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{Format: format, GroupCommitMaxBatch: 1, IdempotencyCapacity: 1})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()
		trie := newTestTrie(t)
		run := func(want uint64, keys ...string) {
			t.Helper()
			jobs := make([]*commandJournalJob, len(keys))
			for i, key := range keys {
				req := CacheCommandRequest{Command: "INC", Key: "counter", Value: "1", IdempotencyKey: key}
				if key == "conflict" {
					req.IdempotencyKey, req.Value = "a", "2"
				}
				check, err := newCommandIdempotencyCheck(req)
				if err != nil {
					t.Fatal(err)
				}
				jobs[i] = &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, result: make(chan CacheCommandResponse, 1)}
			}
			j.processGroupCommit(jobs)
			for i, job := range jobs {
				resp := <-job.result
				if keys[i] == "conflict" {
					if resp.OK || !strings.Contains(resp.Message, "idempotency key") {
						t.Fatalf("expected key conflict: %+v", resp)
					}
				} else if !resp.OK {
					t.Fatal(resp.Message)
				}
			}
			if j.Sequence() != want || uint64(trie.GetCounter("counter")) != want {
				t.Fatalf("%v: sequence %d, counter %d, want %d", keys, j.Sequence(), trie.GetCounter("counter"), want)
			}
		}
		run(1, "a")
		run(1, "a", "conflict", "a")
		run(3, "conflict", "a", "", "b", "b", "a")
		// The last a above was checked before b evicted it.
		run(4, "b", "a", "a")
		run(4, "a")
		// A cached prefix can leave only plain jobs, or aliases before a long plain tail.
		tail := make([]string, 64)
		run(68, append([]string{"a", "conflict"}, tail...)...)
		run(134, append([]string{"a", "", "b", "b"}, tail...)...)
		run(134, "b")
		// Separate the pending key from its alias and conflict by plain jobs.
		sparse := append([]string{"b", "a"}, tail...)
		run(199, append(sparse, "a", "conflict")...)
		run(199, "a")
		// After the ninth pending key, allow new keys and aliases on both sides of the gap.
		gap := append([]string{"a", "b", "c", "d", "e", "f", "g", "h", "i"}, tail...)
		run(273, append(gap, "j", "k", "b", "k")...)
		run(273, "k")
		repeated := []string{"k"}
		for range 128 {
			repeated = append(repeated, "a")
		}
		repeated[32] = "conflict"
		run(276, append(repeated, "", "z", "a")...)
		run(276, "z")
		run(277, repeated[1:]...)
		run(277, "a")
		run(278, "z")
		run(281, append([]string{"", ""}, repeated[1:]...)...)
		run(281, "a")
		// A cached key can recur inside a partial cycle before eviction.
		var cycle []string
		for range 32 {
			cycle = append(cycle, "b", "a", "c")
		}
		run(283, append(cycle, "b", "a")...)
		run(283, "c")
		run(285, append(cycle, "b", "conflict")...)
		run(285, "a")
		// The committed a leaves three independent alias lists of uneven length.
		cycle = nil
		for range 16 {
			cycle = append(cycle, "b", "c", "a", "d")
		}
		run(288, append(cycle, "b", "c")...)
		run(288, "d")
		// A partial cycle with a committed position and one new final key.
		run(292, append(cycle, "b", "c", "end")...)
		run(292, "end")
		run(296, append(cycle, "b", "c", "conflict")...)
		run(299, append(cycle, "b", "c", "d")...)
		run(303, append(cycle, "b", "c", "")...)
		// A penultimate mismatch invalidates the prefix.
		run(308, append(cycle, "b", "other", "last")...)
		run(308, "last")
	}
}

func TestCommandJournalPeriodicPlainTail(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{Format: format, GroupCommitMaxBatch: 1, IdempotencyCapacity: 16})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()
		trie := newTestTrie(t)
		job := func(key, value string) *commandJournalJob {
			req := CacheCommandRequest{Command: "INC", Key: "counter", Value: value, IdempotencyKey: key}
			check, err := newCommandIdempotencyCheck(req)
			if err != nil {
				t.Fatal(err)
			}
			return &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, result: make(chan CacheCommandResponse, 1)}
		}
		seed := job("b", "1")
		j.processGroupCommit([]*commandJournalJob{seed})
		if resp := <-seed.result; !resp.OK || resp.Value != "1" {
			t.Fatal(resp)
		}
		var jobs []*commandJournalJob
		for _, key := range "abcabcabcabcd" {
			jobs = append(jobs, job(string(key), "1"))
		}
		jobs = append(jobs, job("", "1"), job("", "bad"), job("", "1"))
		for round := range 2 {
			j.processGroupCommit(jobs)
			want := []string{"2", "1", "3", "2", "1", "3", "2", "1", "3", "2", "1", "3", "4", strconv.Itoa(5 + 2*round), "", strconv.Itoa(6 + 2*round)}
			for i, item := range jobs {
				if len(item.result) != 1 {
					t.Fatalf("%s round %d missing result %d", format, round, i)
				}
				resp := <-item.result
				if resp.OK != (i != 14) || resp.Value != want[i] || (i == 14 && !strings.Contains(resp.Message, "32-bit integer")) {
					t.Fatalf("%s round %d job %d: %+v", format, round, i, resp)
				}
			}
			if j.Sequence() != uint64(6+2*round) || uint64(trie.GetCounter("counter")) != j.Sequence() {
				t.Fatal("unexpected counter or sequence")
			}
		}
		// A pending cycle with a cached position, then a rejected plain
		// job and a retry that crosses the gap to the last key.
		for round, last := range []string{"new", "alias", "conflict", "cached"} {
			key := fmt.Sprintf("fresh%d", round)
			start := int(j.Sequence())
			jobs = nil
			for range 6 {
				jobs = append(jobs, job(key, "1"), job("b", "1"))
			}
			jobs = append(jobs, job("", "bad"), job("", "1"))
			end := start + 2
			final := strconv.Itoa(start + 1)
			switch last {
			case "new":
				jobs = append(jobs, job("extra", "1"))
				end++
				final = strconv.Itoa(end)
			case "alias":
				jobs = append(jobs, job(key, "1"))
			case "conflict":
				jobs = append(jobs, job(key, "2"))
				final = ""
			case "cached":
				jobs = append(jobs, job("b", "1"))
				final = "1"
			}
			j.processGroupCommit(jobs)
			for i, item := range jobs {
				want := strconv.Itoa(start + 1)
				switch {
				case i == 14:
					want = final
				case i == 13:
					want = strconv.Itoa(start + 2)
				case i == 12:
					want = ""
				case i%2 == 1:
					want = "1"
				}
				if len(item.result) != 1 {
					t.Fatalf("%s %s missing result %d", format, last, i)
				}
				resp := <-item.result
				if resp.OK != (want != "") || resp.Value != want ||
					(i == 14 && last == "conflict" && !strings.Contains(resp.Message, "idempotency key")) {
					t.Fatalf("%s %s job %d: %+v", format, last, i, resp)
				}
			}
			if j.Sequence() != uint64(end) || int(trie.GetCounter("counter")) != end {
				t.Fatalf("%s %s: unexpected counter or sequence", format, last)
			}
		}
	}
}

func TestCommandJournalLargeSparseLimits(t *testing.T) {
	for _, tc := range []struct {
		jobs, keys int
		slots      bool
	}{
		{2049, 8, false}, {2049, 9, true},
		{4096, 2048, true}, {4096, 2049, false},
		{65535, 256, true}, {65535, 2048, true},
		{65536, 9, false}, {65536, 2048, false},
	} {
		if useJournalPendingSlots(tc.jobs, tc.keys) != tc.slots {
			t.Fatalf("unexpected slot selection for %+v", tc)
		}
	}
	// Force wraparound and verify a lookup at the largest legal position.
	testJournalDenseCollisions(t, 256, 65535-256)
	testJournalDenseCollisions(t, 2048, 65535-2048)
}

func TestCommandJournalLargeSparseRecords(t *testing.T) {
	testJournalSparseRecords(t, 4096, 0, 0, []int{9, 256, 257, 2048, 2049})
	for _, n := range []int{65535, 65536} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			testJournalSparseRecords(t, n, 0, 0, []int{257})
		})
	}
}

func TestCommandJournalDenseCollisions(t *testing.T) {
	for _, n := range []int{256, 512, 1024, 2048} {
		testJournalDenseCollisions(t, n, 0)
	}
	// Exercise the highest positions occupied by sparse groups.
	testJournalDenseCollisions(t, 256, 768)
	testJournalDenseCollisions(t, 256, 1792)
	testJournalDenseCollisions(t, 512, 1536)
	testJournalDenseCollisions(t, 1024, 1024)
}

func testJournalDenseCollisions(t *testing.T, n, offset int) {
	t.Helper()
	slots := make(journalPendingSlots, 2*n)
	last := uint64(len(slots) - 1)
	entries := make([]commandJournalIdempotentGroupEntry, offset, offset+n)
	// Force every probe to start at the last slot, including on lookup.
	for i := range n {
		key := strconv.Itoa(i)
		if index, found := slots.findOrInsert(entries, nil, key, last); found || index != offset+i {
			t.Fatalf("insert %d returned %d, %v", i, index, found)
		}
		job := &commandJournalJob{idempotency: commandIdempotencyCheck{enabled: true, key: key}}
		entries = append(entries, commandJournalIdempotentGroupEntry{job: job})
	}
	for i := range n {
		if index, found := slots.findOrInsert(entries, nil, strconv.Itoa(i), last); !found || index != offset+i {
			t.Fatalf("lookup %d returned %d, %v", i, index, found)
		}
	}
}

func TestCommandJournalDenseSparseBoundary(t *testing.T) {
	for _, n := range []int{1024, 1025, 2047, 2048, 2049} {
		t.Run(strconv.Itoa(n), func(t *testing.T) { testJournalDenseSparseBoundary(t, n, 0, 0) })
	}
}

func TestCommandJournalPlainPrefix(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		path := filepath.Join(t.TempDir(), "commands.journal")
		j, err := OpenCommandJournalWithOptions(path, CommandJournalOptions{Format: format, GroupCommitMaxBatch: 1, IdempotencyCapacity: 4096})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()
		trie := newTestTrie(t)
		var expected []byte
		seen := make(map[string]uint64)
		var seq uint64
		// A cached first job shortens the batch before sizing. A plain
		// first job instead leaves the original key offset intact.
		for round, prefix := range []int{0, 512, 768, 1024} {
			var jobs []*commandJournalJob
			var want []uint64
			add := func(key string) {
				req := CacheCommandRequest{Command: "INC", Key: "counter", Value: "1", IdempotencyKey: key}
				check, err := newCommandIdempotencyCheck(req)
				if err != nil {
					t.Fatal(err)
				}
				jobs = append(jobs, &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, submission: newCommandJournalSubmission()})
				if prev, ok := seen[key]; ok {
					want = append(want, prev)
					return
				}
				seq++
				if key != "" {
					seen[key] = seq
				}
				want = append(want, seq)
				raw, err := marshalCommandJournalEntry(commandJournalEntry{
					Version: commandJournalVersion, Sequence: seq, Request: req,
					IdempotencyFingerprint: commandIdempotencyFingerprintData(check),
				}, format)
				if err != nil {
					t.Fatal(err)
				}
				expected = append(expected, raw...)
			}
			if round == 2 {
				add("0-0")
				want[0] = 0 // A cached response assigns no new journal sequence.
			}
			for range prefix {
				add("")
			}
			for i := range 256 {
				if i == 8 {
					for range 320 {
						add("")
					}
				}
				key := fmt.Sprintf("%d-%d", round, i)
				add(key)
				if i == 0 || i == 255 {
					for range 8 {
						add(key)
					}
				}
			}
			if round%2 == 1 {
				for range 128 {
					add("")
				}
			}
			j.processGroupCommit(jobs)
			for i, job := range jobs {
				if job.submission.Status() != AsyncCommandSubmissionCompleted || job.submission.Sequence() != want[i] {
					t.Fatalf("%s round %d job %d: sequence %d, want %d", format, round, i, job.submission.Sequence(), want[i])
				}
				resp, err := job.submission.Wait(context.Background())
				if err != nil || !resp.OK || resp.Value != strconv.FormatUint(max(1, want[i]), 10) {
					t.Fatalf("%s round %d job %d: unexpected response %+v, %v", format, round, i, resp, err)
				}
			}
			actual, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(actual, expected) || j.Sequence() != seq || uint64(trie.GetCounter("counter")) != seq {
				t.Fatalf("%s round %d: unexpected journal or counter: %v", format, round, err)
			}
		}
	}
}

func TestCommandJournalGapTail(t *testing.T) {
	for _, repeats := range []int{0, 8} {
		t.Run(strconv.Itoa(repeats), func(t *testing.T) { testJournalDenseSparseBoundary(t, 2048, 768, repeats) })
	}
}

func testJournalDenseSparseBoundary(t *testing.T, n, tail, repeats int) {
	testJournalSparseRecords(t, n, tail, repeats, []int{9, 128, 129, 256, 257, 512, 513, 1024, 1025})
}

func testJournalSparseRecords(t *testing.T, n, tail, repeats int, keyCounts []int) {
	end := n - tail
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		for _, keys := range keyCounts {
			if keys+repeats > end {
				continue
			}
			path := filepath.Join(t.TempDir(), "commands.journal")
			j, err := OpenCommandJournalWithOptions(path, CommandJournalOptions{Format: format, GroupCommitMaxBatch: 1, IdempotencyCapacity: 512})
			if err != nil {
				t.Fatal(err)
			}
			defer j.Close()
			trie := newTestTrie(t)
			jobs := make([]*commandJournalJob, n)
			var expected []byte
			for i := range jobs {
				req := CacheCommandRequest{Command: "INC", Key: "counter", Value: "1"}
				if i <= repeats {
					req.IdempotencyKey = "0"
				} else if i < 8+repeats || (i >= end-keys+8 && i < end) {
					req.IdempotencyKey = strconv.Itoa(i)
				}
				if i == end-1 {
					req.IdempotencyKey, req.Value = "0", "2"
				}
				check, err := newCommandIdempotencyCheck(req)
				if err != nil {
					t.Fatal(err)
				}
				if i != end-1 && (i == 0 || i > repeats) {
					seq := max(1, i+1-repeats)
					if i >= end {
						seq--
					}
					raw, err := marshalCommandJournalEntry(commandJournalEntry{
						Version: commandJournalVersion, Sequence: uint64(seq), Request: req,
						IdempotencyFingerprint: commandIdempotencyFingerprintData(check),
					}, format)
					if err != nil {
						t.Fatal(err)
					}
					expected = append(expected, raw...)
				}
				jobs[i] = &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, result: make(chan CacheCommandResponse, 1)}
			}
			j.processGroupCommit(jobs)
			for i, item := range jobs {
				if len(item.result) != 1 {
					t.Fatalf("%s keys %d missing job %d", format, keys, i)
				}
				resp := <-item.result
				want := max(1, i+1-repeats)
				if i >= end {
					want-- // The conflict preceding the plain tail did not execute.
				}
				if i == end-1 {
					if resp.OK || !strings.Contains(resp.Message, "idempotency key") {
						t.Fatalf("expected conflict: %+v", resp)
					}
				} else if !resp.OK || resp.Value != strconv.Itoa(want) {
					t.Fatalf("%s keys %d job %d: %+v", format, keys, i, resp)
				}
			}
			if j.Sequence() != uint64(n-1-repeats) || int(trie.GetCounter("counter")) != n-1-repeats {
				t.Fatal("unexpected counter or sequence")
			}
			actual, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(actual, expected) {
				t.Fatalf("%s keys %d: journal bytes differ: %v", format, keys, err)
			}
		}
	}
}

func TestCommandJournalDensePending(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		for _, n := range []int{16, 255, 256, 257, 320, 511, 512, 513, 1023, 1024, 1025, 2047, 2048, 2049} {
			path := filepath.Join(t.TempDir(), "commands.journal")
			j, err := OpenCommandJournalWithOptions(path, CommandJournalOptions{Format: format, GroupCommitMaxBatch: 1, IdempotencyCapacity: 512})
			if err != nil {
				t.Fatal(err)
			}
			defer j.Close()
			trie := newTestTrie(t)
			jobs := make([]*commandJournalJob, n)
			want := make([]string, n)
			var expected []byte
			count := 0
			for i := range jobs {
				req := CacheCommandRequest{Command: "INC", Key: "counter", Value: "1", IdempotencyKey: strconv.Itoa(i)}
				switch i {
				case 4:
					req.IdempotencyKey = ""
				case 9:
					req.Value = "bad"
				case n - 3:
					req.IdempotencyKey = "0"
					want[i] = want[0]
				case n - 2:
					req.IdempotencyKey, req.Value = "7", "2"
				case n - 1:
					req.IdempotencyKey = strconv.Itoa(n - 4)
					want[i] = want[n-4]
				}
				if i < n-3 && i != 9 {
					count++
					want[i] = strconv.Itoa(count)
				}
				check, err := newCommandIdempotencyCheck(req)
				if err != nil {
					t.Fatal(err)
				}
				if i < n-3 && i != 9 {
					raw, err := marshalCommandJournalEntry(commandJournalEntry{
						Version: commandJournalVersion, Sequence: uint64(count), Request: req,
						IdempotencyFingerprint: commandIdempotencyFingerprintData(check),
					}, format)
					if err != nil {
						t.Fatal(err)
					}
					expected = append(expected, raw...)
				}
				jobs[i] = &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, result: make(chan CacheCommandResponse, 1)}
			}
			j.processGroupCommit(jobs)
			for i, item := range jobs {
				if len(item.result) != 1 {
					t.Fatalf("%s size %d missing job %d", format, n, i)
				}
				resp := <-item.result
				if resp.OK != (want[i] != "") || resp.Value != want[i] ||
					(i == n-2 && !strings.Contains(resp.Message, "idempotency key")) {
					t.Fatalf("%s size %d job %d: %+v", format, n, i, resp)
				}
			}
			if j.Sequence() != uint64(count) || int(trie.GetCounter("counter")) != count {
				t.Fatalf("%s size %d: unexpected counter or sequence", format, n)
			}
			actual, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(actual, expected) {
				t.Fatalf("%s size %d: journal bytes differ after retry: %v", format, n, err)
			}
		}
	}
}

func TestCommandJournalMixedGroupKeys(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		j, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{Format: format, GroupCommitMaxBatch: 1, IdempotencyCapacity: 16})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()
		trie := newTestTrie(t)
		var jobs []*commandJournalJob
		for i := range 64 {
			req := CacheCommandRequest{Command: "INC", Key: "counter", Value: "1"}
			if i >= 60 {
				req.IdempotencyKey = "late"
			}
			if i == 62 {
				req.Value = "2"
			}
			if i == 63 {
				req.IdempotencyKey = "last"
			}
			check, err := newCommandIdempotencyCheck(req)
			if err != nil {
				t.Fatal(err)
			}
			jobs = append(jobs, &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, result: make(chan CacheCommandResponse, 1)})
		}
		for _, batch := range [][]*commandJournalJob{jobs, jobs[60:]} {
			j.processGroupCommit(batch)
			var original CacheCommandResponse
			for _, job := range batch {
				resp := <-job.result
				if job == jobs[62] {
					if resp.OK || !strings.Contains(resp.Message, "idempotency key") {
						t.Fatalf("expected conflict: %+v", resp)
					}
					continue
				}
				if !resp.OK {
					t.Fatal(resp.Message)
				}
				if job == jobs[60] {
					original = resp
				}
				if job == jobs[61] && !reflect.DeepEqual(resp, original) {
					t.Fatal("alias response changed")
				}
			}
			if j.Sequence() != 62 || trie.GetCounter("counter") != 62 {
				t.Fatal("duplicate or conflict changed journal or counter")
			}
		}
	}
}

func TestCommandJournalGroupedFingerprints(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		t.Run(string(format), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "commands.journal")
			j, err := OpenCommandJournalWithOptions(path, CommandJournalOptions{Format: format, GroupCommitMaxBatch: 1, IdempotencyCapacity: 16})
			if err != nil {
				t.Fatal(err)
			}
			defer j.Close()
			trie := newTestTrie(t)
			var jobs []*commandJournalJob
			for i, key := range []string{"first", "first", "reject", "", "last"} {
				req := CacheCommandRequest{Command: "INC", Key: "counter", Value: "1", IdempotencyKey: key}
				if i == 2 {
					req.Value = "bad"
				}
				check, err := newCommandIdempotencyCheck(req)
				if err != nil {
					t.Fatal(err)
				}
				jobs = append(jobs, &commandJournalJob{trie: trie, request: req, journalRequest: req, idempotency: check, result: make(chan CacheCommandResponse, 1)})
			}
			// A completed job must no longer own any live fingerprint data.
			for _, job := range jobs {
				job.onComplete = func(CacheCommandResponse) {
					job.idempotency = commandIdempotencyCheck{}
				}
			}
			j.mu.Lock()
			j.processIdempotentGroupCommitLocked(jobs, len(jobs), nil, nil)
			j.mu.Unlock()
			for i, job := range jobs {
				response := <-job.result
				if response.OK != (i != 2) {
					t.Fatalf("job %d: %+v", i, response)
				}
			}
			records := []CommandJournalRecord{{Request: jobs[3].request}, {Request: jobs[4].request}}
			records[1].Request.IdempotencyKey = "batch"
			if n, resp := j.executeJournalRecordsBatch(trie, records); n != 2 || !resp.OK {
				t.Fatalf("batch applied %d: %+v", n, resp)
			}
			requests := []CacheCommandRequest{jobs[0].request, jobs[3].request, jobs[4].request, records[0].Request, records[1].Request}
			var want []byte
			for i, req := range requests {
				check, err := newCommandIdempotencyCheck(req)
				if err != nil {
					t.Fatal(err)
				}
				entry := commandJournalEntry{Version: commandJournalVersion, Sequence: uint64(i + 1), Request: req,
					IdempotencyFingerprint: commandIdempotencyFingerprintData(check)}
				raw, err := marshalCommandJournalEntry(entry, format)
				if err != nil {
					t.Fatal(err)
				}
				want = append(want, raw...)
			}
			got, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("group bytes changed: %v", err)
			}
			seen := 0
			_, err = scanCommandJournalEntries(path, func(entry commandJournalEntry) error {
				check, err := newCommandIdempotencyCheck(entry.Request)
				if err != nil || !bytes.Equal(entry.IdempotencyFingerprint, commandIdempotencyFingerprintData(check)) {
					t.Fatalf("wrong fingerprint at %d", entry.Sequence)
				}
				seen++
				return nil
			})
			if err != nil || seen != len(requests) {
				t.Fatalf("replayed %d: %v", seen, err)
			}
		})
	}
}

func TestCommandJournalFingerprintAppend(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		t.Run(string(format), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "commands.journal")
			j, err := OpenCommandJournalWithOptions(path, CommandJournalOptions{Format: format, GroupCommitMaxBatch: 1})
			if err != nil {
				t.Fatal(err)
			}
			defer j.Close()
			j.mu.Lock()
			defer j.mu.Unlock()
			req := CacheCommandRequest{Command: "INC", Key: "counter", Value: "1"}
			var want []byte
			var fingerprints [][]byte
			for i, fp := range [][]byte{nil, {}, bytes.Repeat([]byte{0xab}, commandIdempotencyFingerprintSize)} {
				if len(fp) > 0 {
					req.IdempotencyKey = "retry"
				}
				saved := append([]byte(nil), fp...)
				fingerprints = append(fingerprints, saved)
				entry := commandJournalEntry{Version: commandJournalVersion, Sequence: uint64(i + 1), Request: req, IdempotencyFingerprint: saved}
				encoded, err := marshalCommandJournalEntry(entry, format)
				if err != nil {
					t.Fatal(err)
				}
				want = append(want, encoded...)
				state, err := j.appendWithoutSyncLockedWithIdempotency(req, fp)
				if err != nil {
					t.Fatal(err)
				}
				if len(fp) != 0 {
					if err := j.rollbackAppendWithoutSyncLocked(state); err != nil {
						t.Fatal(err)
					}
					if _, err := j.appendWithoutSyncLockedWithIdempotency(req, fp); err != nil {
						t.Fatal(err)
					}
				}
				if !bytes.Equal(fp, saved) {
					t.Fatal("append changed caller bytes")
				}
				clear(fp)
			}
			raw, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(raw, want) {
				t.Fatalf("journal bytes changed: %v", err)
			}
			seen := 0
			_, err = scanCommandJournalEntries(path, func(entry commandJournalEntry) error {
				if seen >= len(fingerprints) || entry.Sequence != uint64(seen+1) ||
					!bytes.Equal(entry.IdempotencyFingerprint, fingerprints[seen]) {
					t.Fatalf("unexpected replay at entry %d", seen)
				}
				seen++
				return nil
			})
			if err != nil || seen != len(fingerprints) {
				t.Fatalf("replayed %d entries: %v", seen, err)
			}
		})
	}
}

func TestCommandJournalIdempotencyOutboxPathIsRemembered(t *testing.T) {
	journal, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{
		GroupCommitMaxBatch: DefaultJournalGroupCommitMaxBatch,
		IdempotencyCapacity:  8,
	})
	if err != nil {
		t.Fatal(err)
	}
	outbox, err := OpenLevelDBReplicationOutboxWithOptions(filepath.Join(t.TempDir(), "outbox"), ReplicationOutboxOptions{
		Codec:       ReplicationOutboxCodecBinary,
		BatchWindow: 0,
	})
	if err != nil {
		journal.Close()
		t.Fatal(err)
	}
	replicator := NewHTTPReplicator(HTTPReplicatorOptions{
		Context:       context.Background(),
		AsyncQueueSize: 1,
		AsyncOutbox:   outbox,
		Journal:       journal,
	})
	defer func() {
		replicator.Close()
		outbox.Close()
		journal.Close()
	}()

	trie := newTestTrie(t)
	request := CacheCommandRequest{
		Command:        "INC",
		Key:            "outbox-counter",
		Value:          "1",
		IdempotencyKey: "outbox-request-1",
	}
	options := commandExecutionOptions{Journal: journal, Replicator: replicator}
	response, stopped := executeCacheCommand(context.Background(), trie, request, options)
	if stopped || !response.OK {
		t.Fatalf("executeCacheCommand() = %#v/%t, want success", response, stopped)
	}
	duplicate, stopped := executeCacheCommand(context.Background(), trie, request, options)
	if stopped || !duplicate.OK {
		t.Fatalf("duplicate executeCacheCommand() = %#v/%t, want success", duplicate, stopped)
	}
	if got := trie.GetCounter("outbox-counter"); got != 1 {
		t.Fatalf("GetCounter(outbox-counter) = %d, want one increment", got)
	}
	if got := journal.Sequence(); got != 1 {
		t.Fatalf("Sequence() = %d, want one journal record", got)
	}
}

func TestCommandJournalRecordBatchRejectsAndTruncatesSuffix(t *testing.T) {
	journal, err := OpenCommandJournal(filepath.Join(t.TempDir(), "commands.journal"))
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	trie := newTestTrie(t)
	records := []CommandJournalRecord{
		{Sequence: 1, Request: CacheCommandRequest{Command: "SETINT", Key: "conflict", Value: "2147483647"}},
		{Sequence: 2, Request: CacheCommandRequest{Command: "INC", Key: "conflict", Value: "1"}},
		{Sequence: 3, Request: CacheCommandRequest{Command: "SETSTR", Key: "suffix", Value: "three"}},
	}
	applied, response := journal.executeJournalRecordsBatch(trie, records)
	if applied != 1 || response.OK {
		t.Fatalf("executeJournalRecordsBatch() = %d/%#v, want one applied then rejection", applied, response)
	}
	if got := trie.GetCounter("conflict"); got != 2147483647 {
		t.Fatalf("GetCounter(conflict) = %d, want max int32", got)
	}
	if trie.Exists("suffix") {
		t.Fatal("suffix command was applied after rejection")
	}
	tail, err := journal.Tail(0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(tail.Entries) != 1 || tail.Entries[0].Request.Key != "conflict" || tail.Entries[0].Sequence != 1 {
		t.Fatalf("Tail().Entries = %#v, want only successful prefix", tail.Entries)
	}
	replayed := newTestTrie(t)
	if _, err := journal.Replay(replayed, 0); err != nil {
		t.Fatal(err)
	}
	if replayed.GetCounter("conflict") != 2147483647 || replayed.Exists("suffix") {
		t.Fatal("replay did not preserve the successful prefix")
	}
}

func TestCommandJournalRecordBatchUsesSingleLockScalarRun(t *testing.T) {
	journal, err := OpenCommandJournal(filepath.Join(t.TempDir(), "commands.journal"))
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	trie := newTestTrie(t)
	records := make([]CommandJournalRecord, minNativeCommandBatchSize)
	for idx := range records {
		records[idx] = CommandJournalRecord{
			Sequence: uint64(idx + 1),
			Request: CacheCommandRequest{
				Command: "SETINT",
				Key:     "native:" + strconv.Itoa(idx),
				Value:   strconv.Itoa(idx),
			},
		}
	}

	before := trie.journalScalarBatchCalls
	applied, response := journal.executeJournalRecordsBatch(trie, records)
	if !response.OK || applied != len(records) {
		t.Fatalf("executeJournalRecordsBatch() = %d/%#v", applied, response)
	}
	if got := trie.journalScalarBatchCalls - before; got != 1 {
		t.Fatalf("single-lock journal batch calls = %d, want 1", got)
	}
	if got := trie.Stats().Writes; got != uint64(len(records)) {
		t.Fatalf("Stats().Writes = %d, want %d", got, len(records))
	}
	for idx, record := range records {
		if got := trie.GetCounter(record.Request.Key); got != int32(idx) {
			t.Fatalf("GetCounter(%q) = %d, want %d", record.Request.Key, got, idx)
		}
	}
	replayed := newTestTrie(t)
	if _, err := journal.Replay(replayed, 0); err != nil {
		t.Fatal(err)
	}
	for idx, record := range records {
		if got := replayed.GetCounter(record.Request.Key); got != int32(idx) {
			t.Fatalf("replayed GetCounter(%q) = %d, want %d", record.Request.Key, got, idx)
		}
	}
}

func TestExecuteJournalScalarBatchPreservesKeyStats(t *testing.T) {
	trie := newTestTrie(t)
	if err := trie.ConfigureKeyStats(KeyStatsModeFull, 0); err != nil {
		t.Fatal(err)
	}
	records := make([]CommandJournalRecord, minNativeCommandBatchSize)
	for idx := range records {
		records[idx] = CommandJournalRecord{
			Sequence: uint64(idx + 1),
			Request:  CacheCommandRequest{Command: "SETINT", Key: "tracked", Value: strconv.Itoa(idx)},
		}
	}
	applied, response, used := trie.executeJournalScalarBatch(records)
	if !used || !response.OK || applied != len(records) {
		t.Fatalf("executeJournalScalarBatch() = %d/%#v/%t", applied, response, used)
	}
	stats, ok := trie.StatsForKey("tracked")
	if !ok || stats.Writes != uint64(len(records)) {
		t.Fatalf("StatsForKey(tracked) = %#v/%t, want %d writes", stats, ok, len(records))
	}
	if got := trie.Stats().Writes; got != uint64(len(records)) {
		t.Fatalf("Stats().Writes = %d, want %d", got, len(records))
	}
}

func TestCommandJournalRecordBatchKeepsFailureSensitiveRunsSerial(t *testing.T) {
	journal, err := OpenCommandJournal(filepath.Join(t.TempDir(), "commands.journal"))
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	trie := newTestTrie(t)
	records := make([]CommandJournalRecord, minNativeCommandBatchSize)
	for idx := range records {
		records[idx] = CommandJournalRecord{
			Sequence: uint64(idx + 1),
			Request: CacheCommandRequest{
				Command: "INC",
				Key:     "counter",
				Value:   "1",
			},
		}
	}
	records[0].Request = CacheCommandRequest{Command: "SETINT", Key: "counter", Value: "2147483647"}

	before := trie.nativeCommandBatchCalls
	applied, response := journal.executeJournalRecordsBatch(trie, records)
	if response.OK || applied != 1 || !strings.Contains(response.Message, "counter overflow") {
		t.Fatalf("executeJournalRecordsBatch() = %d/%#v, want overflow after one record", applied, response)
	}
	if got := trie.nativeCommandBatchCalls - before; got != 0 {
		t.Fatalf("native C batch calls = %d, want serial fallback", got)
	}
	if got := trie.GetCounter("counter"); got != maxCommandInt32 {
		t.Fatalf("GetCounter(counter) = %d, want %d", got, maxCommandInt32)
	}
	tail, err := journal.Tail(0, len(records))
	if err != nil {
		t.Fatal(err)
	}
	if len(tail.Entries) != 1 || tail.Entries[0].Request.Command != "SETINT" {
		t.Fatalf("Tail().Entries = %#v, want only successful SETINT", tail.Entries)
	}
}

func TestExecuteJournalScalarBatchStopsAtInvalidValue(t *testing.T) {
	trie := newTestTrie(t)
	records := make([]CommandJournalRecord, minNativeCommandBatchSize)
	for idx := range records {
		records[idx] = CommandJournalRecord{
			Sequence: uint64(idx + 1),
			Request: CacheCommandRequest{
				Command: "SETINT",
				Key:     "partial:" + strconv.Itoa(idx),
				Value:   strconv.Itoa(idx),
			},
		}
	}
	const rejected = 10
	records[rejected].Request.Value = "invalid"

	applied, response, used := trie.executeJournalScalarBatch(records)
	if !used || response.OK || applied != rejected || !strings.Contains(response.Message, "32-bit integer") {
		t.Fatalf("executeJournalScalarBatch() = %d/%#v/%t, want invalid value at %d", applied, response, used, rejected)
	}
	if trie.journalScalarBatchCalls != 1 {
		t.Fatalf("single-lock journal batch calls = %d, want 1", trie.journalScalarBatchCalls)
	}
	for idx, record := range records {
		if got := trie.Exists(record.Request.Key); got != (idx < rejected) {
			t.Fatalf("Exists(%q) = %t, want %t", record.Request.Key, got, idx < rejected)
		}
	}
	if got := trie.Stats().Writes; got != rejected {
		t.Fatalf("Stats().Writes = %d, want %d", got, rejected)
	}
}

func TestCommandJournalRecordBatchSpansBoundedWriteChunks(t *testing.T) {
	journal, err := OpenCommandJournal(filepath.Join(t.TempDir(), "commands.journal"))
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	trie := newTestTrie(t)
	first := strings.Repeat("a", 600<<10)
	second := strings.Repeat("b", 600<<10)
	records := []CommandJournalRecord{
		{Sequence: 1, Request: CacheCommandRequest{Command: "SETSTR", Key: "first", Value: first}},
		{Sequence: 2, Request: CacheCommandRequest{Command: "SETSTR", Key: "second", Value: second}},
	}
	applied, response := journal.executeJournalRecordsBatch(trie, records)
	if !response.OK || applied != len(records) {
		t.Fatalf("executeJournalRecordsBatch() = %d/%#v", applied, response)
	}
	if trie.GetString("first") != first || trie.GetString("second") != second {
		t.Fatal("chunked record batch did not apply complete values")
	}
	replayed := newTestTrie(t)
	if _, err := journal.Replay(replayed, 0); err != nil {
		t.Fatal(err)
	}
	if replayed.GetString("first") != first || replayed.GetString("second") != second {
		t.Fatal("chunked record batch did not replay complete values")
	}
}

func TestCompactCommandJournalRecordBatchBoundsOrdinaryWriteChunks(t *testing.T) {
	journal, err := OpenCommandJournal(filepath.Join(t.TempDir(), "commands.journal"))
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()

	const recordCount = 10_000
	records := make([]compactCommandJournalRecord, recordCount)
	for idx := range records {
		records[idx] = compactCommandJournalRecord{
			Sequence: uint64(idx + 1),
			Key:      "bounded:" + strconv.Itoa(idx),
			Value:    "42",
			Command:  compactCommandJournalSetCounter,
		}
	}
	var writeSizes []int
	journal.writeHook = func(data []byte) (int, error) {
		writeSizes = append(writeSizes, len(data))
		return journal.file.Write(data)
	}
	var syncs int
	journal.syncHook = func() error {
		syncs++
		return journal.file.Sync()
	}

	trie := newTestTrie(t)
	applied, response := journal.executeCompactJournalRecordsBatch(trie, records)
	if !response.OK || applied != len(records) {
		t.Fatalf("executeCompactJournalRecordsBatch() = %d/%#v", applied, response)
	}
	if len(writeSizes) < 2 {
		t.Fatalf("journal writes = %d, want multiple bounded chunks", len(writeSizes))
	}
	for idx, size := range writeSizes {
		if size > defaultCommandJournalRecordBatchChunkBytes {
			t.Fatalf("journal write %d size = %d, want <= %d", idx, size, defaultCommandJournalRecordBatchChunkBytes)
		}
	}
	if syncs != 1 {
		t.Fatalf("journal syncs = %d, want 1", syncs)
	}
	if got := trie.GetCounter(records[len(records)-1].Key); got != 42 {
		t.Fatalf("last live counter = %d, want 42", got)
	}

	replayed := newTestTrie(t)
	if _, err := journal.Replay(replayed, 0); err != nil {
		t.Fatal(err)
	}
	if got := replayed.GetCounter(records[len(records)-1].Key); got != 42 {
		t.Fatalf("last replayed counter = %d, want 42", got)
	}
}

func TestCompactCommandJournalRecordBatchLaterChunkFailureRollsBack(t *testing.T) {
	journal, err := OpenCommandJournal(filepath.Join(t.TempDir(), "commands.journal"))
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()

	const recordCount = 10_000
	records := make([]compactCommandJournalRecord, recordCount)
	for idx := range records {
		records[idx] = compactCommandJournalRecord{
			Sequence: uint64(idx + 1),
			Key:      "rollback:" + strconv.Itoa(idx),
			Value:    "42",
			Command:  compactCommandJournalSetCounter,
		}
	}
	writes := 0
	journal.writeHook = func(data []byte) (int, error) {
		writes++
		if writes == 2 {
			return 0, errors.New("injected later chunk failure")
		}
		return journal.file.Write(data)
	}

	trie := newTestTrie(t)
	applied, response := journal.executeCompactJournalRecordsBatch(trie, records)
	if applied != 0 || response.OK || !strings.Contains(response.Message, "injected later chunk failure") {
		t.Fatalf("executeCompactJournalRecordsBatch() = %d/%#v, want later chunk failure", applied, response)
	}
	if writes != 2 {
		t.Fatalf("journal writes = %d, want 2", writes)
	}
	if journal.Sequence() != 0 || trie.Exists(records[0].Key) {
		t.Fatal("failed compact batch changed journal sequence or cache")
	}
	if info, err := journal.file.Stat(); err != nil || info.Size() != 0 {
		t.Fatalf("journal size after rollback = %v/%v, want 0", info, err)
	}
}

func TestCommandJournalRecordBatchFormatsReplay(t *testing.T) {
	for _, format := range []CommandJournalFormat{CommandJournalFormatBinary, CommandJournalFormatJSON} {
		t.Run(string(format), func(t *testing.T) {
			journal, err := OpenCommandJournalWithOptions(filepath.Join(t.TempDir(), "commands.journal"), CommandJournalOptions{
				Format:              format,
				GroupCommitMaxBatch: 1,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer journal.Close()
			trie := newTestTrie(t)
			records := []CommandJournalRecord{
				{Sequence: 1, Request: CacheCommandRequest{Command: "SETSTR", Key: "first", Value: "one"}},
				{Sequence: 2, Request: CacheCommandRequest{Command: "SETINT", Key: "second", Value: "2"}},
			}
			applied, response := journal.executeJournalRecordsBatch(trie, records)
			if !response.OK || applied != len(records) {
				t.Fatalf("executeJournalRecordsBatch() = %d/%#v", applied, response)
			}
			replayed := newTestTrie(t)
			if _, err := journal.Replay(replayed, 0); err != nil {
				t.Fatal(err)
			}
			if replayed.GetString("first") != "one" || replayed.GetCounter("second") != 2 {
				t.Fatal("record batch did not replay exact state")
			}
		})
	}
}

func TestCommandJournalDefaultWritesBinaryAndReadsLegacyJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	writeCommandJournalTestEntries(t, path, commandJournalEntry{
		Version:  commandJournalVersion,
		Sequence: 1,
		Request:  CacheCommandRequest{Command: "SETSTR", Key: "legacy", Value: "json"},
	})

	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}
	defer journal.Close()

	ht := newTestTrie(t)
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "fresh", Value: "binary"}); !got.OK {
		t.Fatalf("journaled SETSTR response = %#v, want ok", got)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile() error = %v", err)
	}
	if !bytes.HasPrefix(raw, []byte("{")) {
		t.Fatalf("journal prefix = %q, want legacy JSON first record", raw[:1])
	}
	if !bytes.Contains(raw, commandJournalBinaryMagic) {
		t.Fatalf("journal does not contain binary record magic")
	}

	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries() error = %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("journal entries = %d, want 2", len(entries))
	}
	if entries[1].Sequence != 2 || entries[1].Request.Key != "fresh" {
		t.Fatalf("second journal entry = %#v, want fresh sequence 2", entries[1])
	}
}

func TestCommandJournalJSONFormatWritesPreviousLayout(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournalWithFormat(path, CommandJournalFormatJSON)
	if err != nil {
		t.Fatalf("OpenCommandJournalWithFormat(json) error = %v", err)
	}
	defer journal.Close()

	ht := newTestTrie(t)
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "name", Value: "ivi"}); !got.OK {
		t.Fatalf("journaled SETSTR response = %#v, want ok", got)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile() error = %v", err)
	}
	if !bytes.HasPrefix(raw, []byte("{")) || !bytes.HasSuffix(raw, []byte("\n")) {
		t.Fatalf("journal raw record = %q, want JSON line", raw)
	}
	if !bytes.Contains(raw, []byte(`"version":1`)) {
		t.Fatalf("journal raw record = %q, want previous JSON version 1 layout", raw)
	}
	if commandJournalRecordIsBinary(raw) {
		t.Fatal("JSON journal record detected as binary")
	}

	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries() error = %v", err)
	}
	if len(entries) != 1 || entries[0].Request.Key != "name" {
		t.Fatalf("journal entries = %#v, want name entry", entries)
	}
}

func TestCommandJournalJSONFormatRejectsOversizedRecordBeforeWrite(t *testing.T) {
	_, err := marshalCommandJournalEntryJSONLimited(commandJournalEntry{
		Version:  commandJournalVersion,
		Sequence: 1,
		Request: CacheCommandRequest{
			Command: "SETSTR",
			Key:     "large",
			Value:   strings.Repeat("x", 64),
		},
	}, 32)
	if !errors.Is(err, errCommandJournalJSONRecordTooLarge) {
		t.Fatalf("marshalCommandJournalEntryJSONLimited(oversized) error = %v, want record too large", err)
	}
}

func TestCommandJournalBinaryPreservesDynamicValues(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}
	defer journal.Close()

	request := CacheCommandRequest{
		Command: "PUTMAP",
		Key:     "profile",
		Pairs: Map{
			"nested": Map{
				"age":  json.Number("32"),
				"tags": Slice{"alpha", "beta"},
			},
		},
	}
	ht := newTestTrie(t)
	if got := journal.ExecuteCommand(ht, request); !got.OK {
		t.Fatalf("journaled PUTMAP response = %#v, want ok", got)
	}

	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries() error = %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("journal entries = %d, want 1", len(entries))
	}
	want := Map{"age": json.Number("32"), "tags": Slice{"alpha", "beta"}}
	if got := entries[0].Request.Pairs["nested"]; !reflect.DeepEqual(got, want) {
		t.Fatalf("decoded nested value = %#v, want %#v", got, want)
	}
}

func TestCommandJournalBinaryUsesCompactDynamicPayloadWhenSmaller(t *testing.T) {
	entry := commandJournalEntry{
		Version:  commandJournalVersion,
		Sequence: 1,
		Request: CacheCommandRequest{
			Command: "PUTMAP",
			Key:     "profile",
			Pairs: Map{
				"notes": Slice{
					strings.Repeat("line\nquoted\"value", 8),
					strings.Repeat("tab\tvalue\\path", 8),
				},
			},
		},
	}
	jsonValues, jsonPairs, err := marshalCommandJournalRequestDynamicFields(entry.Request)
	if err != nil {
		t.Fatalf("marshalCommandJournalRequestDynamicFields() error = %v", err)
	}
	values, pairs, err := marshalCommandJournalRequestBinaryDynamicFields(entry.Request)
	if err != nil {
		t.Fatalf("marshalCommandJournalRequestBinaryDynamicFields() error = %v", err)
	}
	if len(values) != len(jsonValues) {
		t.Fatalf("binary values len = %d, want unchanged empty JSON values len %d", len(values), len(jsonValues))
	}
	if !snapshotValueDataIsBinary(pairs) {
		t.Fatalf("pairs payload header = % x, want compact binary value payload", pairs[:shortHeaderLen(pairs)])
	}
	if len(pairs) >= len(jsonPairs) {
		t.Fatalf("compact pairs payload len = %d, want smaller than JSON len %d", len(pairs), len(jsonPairs))
	}

	raw, err := marshalCommandJournalEntry(entry, CommandJournalFormatBinary)
	if err != nil {
		t.Fatalf("marshalCommandJournalEntry(binary) error = %v", err)
	}
	decoded, err := decodeCommandJournalEntry(raw)
	if err != nil {
		t.Fatalf("decodeCommandJournalEntry(binary compact dynamic) error = %v", err)
	}
	if !reflect.DeepEqual(decoded, entry) {
		t.Fatalf("decoded compact dynamic entry = %#v, want %#v", decoded, entry)
	}
}

func TestCommandJournalBinaryReadsLegacyJSONDynamicPayload(t *testing.T) {
	entry := commandJournalEntry{
		Version:  commandJournalVersion,
		Sequence: 1,
		Request: CacheCommandRequest{
			Command: "PUTMAP",
			Key:     "profile",
			Pairs: Map{
				"nested": Map{"age": json.Number("32"), "tags": Slice{"alpha", "beta"}},
			},
		},
	}
	values, pairs, err := marshalCommandJournalRequestDynamicFields(entry.Request)
	if err != nil {
		t.Fatalf("marshalCommandJournalRequestDynamicFields() error = %v", err)
	}
	capacity, err := commandJournalEntryBinaryPayloadCapacity(entry, len(values), len(pairs))
	if err != nil {
		t.Fatalf("commandJournalEntryBinaryPayloadCapacity() error = %v", err)
	}
	payload := newBinaryFieldWriter(nil, capacity)
	payload.writeUvarint(commandJournalVersion)
	payload.writeUvarint(entry.Sequence)
	payload.writeBool(entry.Checkpoint)
	if err := writeCommandJournalRequestBinaryFields(&payload, entry.Request, values, pairs); err != nil {
		t.Fatalf("writeCommandJournalRequestBinaryFields() error = %v", err)
	}
	record := newBinaryFieldWriter(commandJournalBinaryMagic, commandJournalBinaryRecordCapacity(len(payload.bytes())))
	record.writeBytes(payload.bytes())

	decoded, err := decodeCommandJournalEntry(record.bytes())
	if err != nil {
		t.Fatalf("decodeCommandJournalEntry(legacy binary dynamic JSON) error = %v", err)
	}
	if !reflect.DeepEqual(decoded, entry) {
		t.Fatalf("decoded legacy binary dynamic entry = %#v, want %#v", decoded, entry)
	}
}

func TestCommandJournalBinaryPreallocatesLargeRecord(t *testing.T) {
	priority := int64(42)
	ttl := int64(60)
	unix := time.Unix(5000, 0).Unix()
	entry := commandJournalEntry{
		Version:  commandJournalVersion,
		Sequence: 9,
		Request: CacheCommandRequest{
			Command:     "INTERNALSET",
			Key:         "session:large",
			Value:       `{"type":"string","string":"` + strings.Repeat("active-user-", 4096) + `"}`,
			Subkey:      "metadata",
			Priority:    &priority,
			TTLSeconds:  &ttl,
			UnixSeconds: &unix,
			Values:      Slice{"alpha", json.Number("7"), Map{"nested": "value"}},
			Pairs:       Map{"name": "ivi", "role": "admin"},
		},
	}

	payload, err := marshalCommandJournalEntryBinaryPayload(entry)
	if err != nil {
		t.Fatalf("marshalCommandJournalEntryBinaryPayload() error = %v", err)
	}
	if cap(payload) != len(payload) {
		t.Fatalf("binary journal payload cap = %d, want exact len %d", cap(payload), len(payload))
	}
	record, err := marshalCommandJournalEntryBinary(entry)
	if err != nil {
		t.Fatalf("marshalCommandJournalEntryBinary() error = %v", err)
	}
	if cap(record) != len(record) {
		t.Fatalf("binary journal record cap = %d, want exact len %d", cap(record), len(record))
	}
	decoded, err := decodeCommandJournalEntry(record)
	if err != nil {
		t.Fatalf("decodeCommandJournalEntry(preallocated binary) error = %v", err)
	}
	if !reflect.DeepEqual(decoded, entry) {
		t.Fatalf("decoded preallocated entry = %#v, want %#v", decoded, entry)
	}
	if _, err := commandJournalEntryBinaryPayloadCapacity(entry, maxCommandJournalBinaryRecordBytes, 0); !errors.Is(err, errCommandJournalBinaryRecordTooLarge) {
		t.Fatalf("commandJournalEntryBinaryPayloadCapacity(oversized) error = %v, want record too large", err)
	}
}

func TestCommandJournalBinaryAppendMatchesStandaloneRecord(t *testing.T) {
	priority := int64(7)
	entry := commandJournalEntry{
		Version:  commandJournalVersion,
		Sequence: 11,
		Request: CacheCommandRequest{
			Command:  "PUTMAP",
			Key:      "profile",
			Subkey:   "name",
			Value:    "ivi",
			Priority: &priority,
			Values:   Slice{"alpha", json.Number("9")},
			Pairs:    Map{"city": "Singapore"},
		},
	}
	want, err := marshalCommandJournalEntryBinary(entry)
	if err != nil {
		t.Fatal(err)
	}
	prefix := []byte("existing-prefix")
	got, err := appendCommandJournalEntryBinary(append([]byte(nil), prefix...), entry)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got[:len(prefix)], prefix) || !bytes.Equal(got[len(prefix):], want) {
		t.Fatal("appended binary journal record differs from standalone encoding")
	}
}

func TestCommandJournalBinaryStructuredFieldsMatchBufferedEncoding(t *testing.T) {
	entry := benchmarkCommandJournalStructuredEntry()
	got, err := marshalCommandJournalEntryBinary(entry)
	if err != nil {
		t.Fatalf("marshalCommandJournalEntryBinary() error = %v", err)
	}
	want, err := marshalCommandJournalEntryBinaryBufferedForTest(nil, entry)
	if err != nil {
		t.Fatalf("marshalCommandJournalEntryBinaryBufferedForTest() error = %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("structured journal record differs from buffered encoding:\n got % x\nwant % x", got, want)
	}

	prefix := []byte("journal-segment-prefix")
	destination := make([]byte, len(prefix), len(prefix)+len(want))
	copy(destination, prefix)
	got, err = appendCommandJournalEntryBinary(destination, entry)
	if err != nil {
		t.Fatalf("appendCommandJournalEntryBinary() error = %v", err)
	}
	if &got[0] != &destination[0] {
		t.Fatal("appendCommandJournalEntryBinary() allocated despite exact destination capacity")
	}
	want, err = marshalCommandJournalEntryBinaryBufferedForTest(append([]byte(nil), prefix...), entry)
	if err != nil {
		t.Fatalf("marshalCommandJournalEntryBinaryBufferedForTest(prefix) error = %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("appended structured journal record differs from buffered encoding")
	}
}

func marshalCommandJournalEntryBinaryBufferedForTest(data []byte, entry commandJournalEntry) ([]byte, error) {
	fields, err := prepareCommandJournalBinaryEntryFields(entry)
	if err != nil {
		return nil, err
	}
	payloadBytes, err := commandJournalEntryBinaryPayloadCapacity(entry, len(fields.values), len(fields.pairs), len(fields.outbox))
	if err != nil {
		return nil, err
	}
	if data == nil {
		data = make([]byte, 0, commandJournalBinaryRecordCapacity(payloadBytes))
	}
	return appendPreparedCommandJournalEntryBinary(data, entry, fields, payloadBytes)
}

func TestCommandJournalBinaryEntryReaderDecodesPayloadAndCountsBytes(t *testing.T) {
	want := commandJournalEntry{
		Version:  commandJournalVersion,
		Sequence: 7,
		Request: CacheCommandRequest{
			Command: "PUTMAP",
			Key:     "profile",
			Pairs:   Map{"name": "ivi"},
		},
	}
	raw, err := marshalCommandJournalEntry(want, CommandJournalFormatBinary)
	if err != nil {
		t.Fatalf("marshalCommandJournalEntry(binary) error = %v", err)
	}

	got, bytesRead, complete, err := readCommandJournalEntry(bufio.NewReader(bytes.NewReader(raw)))
	if err != nil || !complete {
		t.Fatalf("readCommandJournalEntry(binary) = %#v/%d/%v/%v, want complete entry", got, bytesRead, complete, err)
	}
	if bytesRead != len(raw) {
		t.Fatalf("binary journal bytesRead = %d, want %d", bytesRead, len(raw))
	}
	if got.Version != want.Version || got.Sequence != want.Sequence || !reflect.DeepEqual(got.Request, want.Request) {
		t.Fatalf("binary journal entry = %#v, want %#v", got, want)
	}
}

func TestCommandJournalBinaryEntryReaderPreservesEntriesWhenReusingPayloadBuffer(t *testing.T) {
	first := commandJournalEntry{
		Version:  commandJournalVersion,
		Sequence: 1,
		Request:  CacheCommandRequest{Command: "SETSTR", Key: "first", Value: strings.Repeat("x", 128)},
	}
	firstRaw, err := marshalCommandJournalEntry(first, CommandJournalFormatBinary)
	if err != nil {
		t.Fatalf("marshalCommandJournalEntry(first) error = %v", err)
	}
	second := commandJournalEntry{
		Version:  commandJournalVersion,
		Sequence: 2,
		Request:  CacheCommandRequest{Command: "SETSTR", Key: "second", Value: "y"},
	}
	secondRaw, err := marshalCommandJournalEntry(second, CommandJournalFormatBinary)
	if err != nil {
		t.Fatalf("marshalCommandJournalEntry(second) error = %v", err)
	}

	var buffer commandJournalReadBuffer
	reader := bufio.NewReader(bytes.NewReader(append(firstRaw, secondRaw...)))
	gotFirst, firstBytes, firstComplete, err := readCommandJournalEntryBuffered(reader, &buffer)
	if err != nil || !firstComplete {
		t.Fatalf("read first binary entry = %#v/%d/%v/%v, want complete entry", gotFirst, firstBytes, firstComplete, err)
	}
	gotSecond, secondBytes, secondComplete, err := readCommandJournalEntryBuffered(reader, &buffer)
	if err != nil || !secondComplete {
		t.Fatalf("read second binary entry = %#v/%d/%v/%v, want complete entry", gotSecond, secondBytes, secondComplete, err)
	}
	if firstBytes != len(firstRaw) || secondBytes != len(secondRaw) {
		t.Fatalf("binary journal bytes = %d/%d, want %d/%d", firstBytes, secondBytes, len(firstRaw), len(secondRaw))
	}
	if !reflect.DeepEqual(gotFirst, first) || !reflect.DeepEqual(gotSecond, second) {
		t.Fatalf("binary journal entries = %#v/%#v, want %#v/%#v", gotFirst, gotSecond, first, second)
	}
}

func TestCommandJournalPayloadBufferDoesNotRetainOversizedPayload(t *testing.T) {
	var buffer commandJournalReadBuffer
	small := commandJournalPayloadBuffer(&buffer, 32)
	if cap(buffer.payload) != cap(small) || cap(buffer.payload) == 0 {
		t.Fatalf("small payload buffer cap = %d/%d, want retained reusable buffer", cap(buffer.payload), cap(small))
	}
	large := commandJournalPayloadBuffer(&buffer, maxCommandJournalReusablePayloadBufferBytes+1)
	if len(large) != maxCommandJournalReusablePayloadBufferBytes+1 {
		t.Fatalf("large payload len = %d, want %d", len(large), maxCommandJournalReusablePayloadBufferBytes+1)
	}
	if cap(buffer.payload) != cap(small) {
		t.Fatalf("retained payload buffer cap = %d after oversized read, want small cap %d", cap(buffer.payload), cap(small))
	}

	buffer.payload = make([]byte, 8, maxCommandJournalReusablePayloadBufferBytes+1)
	shrunk := commandJournalPayloadBuffer(&buffer, 16)
	if len(shrunk) != 16 {
		t.Fatalf("shrunk payload len = %d, want 16", len(shrunk))
	}
	if cap(buffer.payload) > maxCommandJournalReusablePayloadBufferBytes {
		t.Fatalf("payload buffer retained oversized cap = %d", cap(buffer.payload))
	}
}

func TestCommandJournalIgnoresPartialBinaryTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}
	ht := newTestTrie(t)
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "name", Value: "ivi"}); !got.OK {
		t.Fatalf("journaled SETSTR response = %#v, want ok", got)
	}
	if err := journal.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(before) error = %v", err)
	}
	partial, err := marshalCommandJournalEntry(commandJournalEntry{
		Version:  commandJournalVersion,
		Sequence: 2,
		Request:  CacheCommandRequest{Command: "SETSTR", Key: "partial", Value: strings.Repeat("x", 32)},
	}, CommandJournalFormatBinary)
	if err != nil {
		t.Fatalf("marshalCommandJournalEntry(binary) error = %v", err)
	}
	if err := os.WriteFile(path, append(before, partial[:len(partial)-2]...), 0o600); err != nil {
		t.Fatalf("WriteFile(partial) error = %v", err)
	}

	replayJournal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal(partial) error = %v", err)
	}
	defer replayJournal.Close()
	if got := replayJournal.Sequence(); got != 1 {
		t.Fatalf("Sequence() after partial tail = %d, want 1", got)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(after) error = %v", err)
	}
	if !bytes.Equal(after, before) {
		t.Fatalf("journal after partial tail truncate length = %d, want %d", len(after), len(before))
	}
}

func TestCommandJournalRejectsOversizedBinaryRecordBeforeAllocation(t *testing.T) {
	writer := newBinaryFieldWriter(commandJournalBinaryMagic, len(commandJournalBinaryMagic)+binaryFieldMaxVarintLen64)
	writer.writeUvarint(maxCommandJournalBinaryRecordBytes + 1)

	_, _, _, err := readCommandJournalEntry(bufio.NewReader(bytes.NewReader(writer.bytes())))
	if !errors.Is(err, errCommandJournalBinaryRecordTooLarge) {
		t.Fatalf("readCommandJournalEntry(oversized binary) error = %v, want record too large", err)
	}
}

func TestCommandJournalRejectsOversizedJSONRecordBeforeAllocation(t *testing.T) {
	reader := bufio.NewReaderSize(strings.NewReader(strings.Repeat("x", 33)+"\n"), 8)
	_, bytesRead, complete, err := readCommandJournalJSONRecordLimited(reader, 32)
	if !errors.Is(err, errCommandJournalJSONRecordTooLarge) {
		t.Fatalf("readCommandJournalJSONRecordLimited(oversized) error = %v, want record too large", err)
	}
	if complete {
		t.Fatal("readCommandJournalJSONRecordLimited(oversized) complete = true, want false")
	}
	if bytesRead <= 32 {
		t.Fatalf("readCommandJournalJSONRecordLimited(oversized) bytesRead = %d, want over limit", bytesRead)
	}
}

func TestCommandJournalJSONRecordReaderIgnoresPartialTail(t *testing.T) {
	reader := bufio.NewReaderSize(strings.NewReader(`{"version":1`), 4)
	record, bytesRead, complete, err := readCommandJournalJSONRecordLimited(reader, 32)
	if err != nil || complete || bytesRead != 0 || record != nil {
		t.Fatalf("readCommandJournalJSONRecordLimited(partial) = %q/%d/%v/%v, want incomplete nil record", record, bytesRead, complete, err)
	}
}

func TestCommandJournalReplaysMutatingCommands(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}

	ht := newTestTrie(t)
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "name", Value: "ivi"}); !got.OK {
		t.Fatalf("journaled SETSTR response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "INC", Key: "views"}); !got.OK {
		t.Fatalf("journaled INC response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "GET", Key: "name"}); !got.OK || got.Value != "ivi" {
		t.Fatalf("journaled GET response = %#v, want ivi", got)
	}

	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries() error = %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("journal entries = %d, want 2", len(entries))
	}

	replayed := newTestTrie(t)
	replayJournal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal(replay) error = %v", err)
	}
	if _, err := replayJournal.Replay(replayed, 0); err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if got := replayed.GetString("name"); got != "ivi" {
		t.Fatalf("replayed name = %q, want ivi", got)
	}
	if got := replayed.GetCounter("views"); got != 1 {
		t.Fatalf("replayed views = %d, want 1", got)
	}
}

func TestCommandJournalReplayScansLargeHistory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	entries := []commandJournalEntry{
		{
			Version:  commandJournalVersion,
			Sequence: 1,
			Request:  CacheCommandRequest{Command: "SETSTR", Key: "large", Value: strings.Repeat("x", 70*1024)},
		},
	}
	for sequence := uint64(2); sequence <= 96; sequence++ {
		entries = append(entries, commandJournalEntry{
			Version:  commandJournalVersion,
			Sequence: sequence,
			Request:  CacheCommandRequest{Command: "INC", Key: "count"},
		})
	}
	entries = append(entries, commandJournalEntry{
		Version:  commandJournalVersion,
		Sequence: 97,
		Request:  CacheCommandRequest{Command: "SETSTR", Key: "last", Value: "ok"},
	})
	writeCommandJournalTestEntries(t, path, entries...)

	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}
	if got := journal.Sequence(); got != uint64(len(entries)) {
		t.Fatalf("Sequence() after open = %d, want %d", got, len(entries))
	}

	replayed := newTestTrie(t)
	maxSequence, err := journal.Replay(replayed, 0)
	if err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if maxSequence != uint64(len(entries)) {
		t.Fatalf("Replay() max sequence = %d, want %d", maxSequence, len(entries))
	}
	if got := replayed.GetString("large"); got != entries[0].Request.Value {
		t.Fatalf("replayed large value length = %d, want %d", len(got), len(entries[0].Request.Value))
	}
	if got := replayed.GetCounter("count"); got != 95 {
		t.Fatalf("replayed count = %d, want 95", got)
	}
	if got := replayed.GetString("last"); got != "ok" {
		t.Fatalf("replayed last = %q, want ok", got)
	}
}

func TestCommandJournalReplayRejectsFailedEntry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	writeCommandJournalTestEntries(t, path,
		commandJournalEntry{
			Version:  commandJournalVersion,
			Sequence: 1,
			Request:  CacheCommandRequest{Command: "SETINT", Key: "max", Value: "2147483647"},
		},
		commandJournalEntry{
			Version:  commandJournalVersion,
			Sequence: 2,
			Request:  CacheCommandRequest{Command: "INC", Key: "max", Value: "1"},
		},
		commandJournalEntry{
			Version:  commandJournalVersion,
			Sequence: 3,
			Request:  CacheCommandRequest{Command: "SETSTR", Key: "after", Value: "bad"},
		},
	)
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}
	replayed := newTestTrie(t)

	maxSequence, err := journal.Replay(replayed, 0)
	if err == nil {
		t.Fatal("Replay(failed entry) error = nil, want replay error")
	}
	if !strings.Contains(err.Error(), "entry 2 failed: counter overflow") {
		t.Fatalf("Replay(failed entry) error = %v, want sequence-specific counter overflow", err)
	}
	if maxSequence != 0 {
		t.Fatalf("Replay(failed entry) max sequence = %d, want 0", maxSequence)
	}
	if got := replayed.GetCounter("max"); got != maxCommandInt32 {
		t.Fatalf("counter before failed replay entry = %d, want max int32", got)
	}
	if got := replayed.GetString("after"); got != "" {
		t.Fatalf("entry after failed replay applied value = %q, want empty", got)
	}
}

func TestCommandJournalRejectsNonContiguousSequences(t *testing.T) {
	t.Run("gap", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "commands.journal")
		writeCommandJournalTestEntries(t, path,
			commandJournalEntry{
				Version:  commandJournalVersion,
				Sequence: 1,
				Request:  CacheCommandRequest{Command: "SETSTR", Key: "one", Value: "1"},
			},
			commandJournalEntry{
				Version:  commandJournalVersion,
				Sequence: 3,
				Request:  CacheCommandRequest{Command: "SETSTR", Key: "three", Value: "3"},
			},
		)
		if _, err := OpenCommandJournal(path); err == nil || !strings.Contains(err.Error(), "does not continue after 1") {
			t.Fatalf("OpenCommandJournal(gap) error = %v, want sequence gap error", err)
		}
		if _, err := readCommandJournalTail(path, 0, 0); err == nil || !strings.Contains(err.Error(), "does not continue after 1") {
			t.Fatalf("readCommandJournalTail(gap) error = %v, want sequence gap error", err)
		}
	})

	t.Run("missing prefix", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "commands.journal")
		writeCommandJournalTestEntries(t, path, commandJournalEntry{
			Version:  commandJournalVersion,
			Sequence: 2,
			Request:  CacheCommandRequest{Command: "SETSTR", Key: "two", Value: "2"},
		})
		if _, err := OpenCommandJournal(path); err == nil || !strings.Contains(err.Error(), "starts at sequence 2 without checkpoint") {
			t.Fatalf("OpenCommandJournal(missing prefix) error = %v, want missing prefix error", err)
		}
		if _, err := readCommandJournalTail(path, 0, 0); err == nil || !strings.Contains(err.Error(), "starts at sequence 2 without checkpoint") {
			t.Fatalf("readCommandJournalTail(missing prefix) error = %v, want missing prefix error", err)
		}
	})
}

func TestCommandJournalRejectsMalformedEntryRequests(t *testing.T) {
	t.Run("checkpoint with request", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "commands.journal")
		writeCommandJournalTestEntries(t, path, commandJournalEntry{
			Version:    commandJournalVersion,
			Sequence:   1,
			Checkpoint: true,
			Request:    CacheCommandRequest{Command: "SETSTR", Key: "name", Value: "ivi"},
		})
		if _, err := OpenCommandJournal(path); err == nil || !strings.Contains(err.Error(), "checkpoint cannot include a request") {
			t.Fatalf("OpenCommandJournal(checkpoint request) error = %v, want checkpoint request error", err)
		}
		if _, err := readCommandJournalTail(path, 0, 0); err == nil || !strings.Contains(err.Error(), "checkpoint cannot include a request") {
			t.Fatalf("readCommandJournalTail(checkpoint request) error = %v, want checkpoint request error", err)
		}
	})

	t.Run("empty command", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "commands.journal")
		writeCommandJournalTestEntries(t, path, commandJournalEntry{
			Version:  commandJournalVersion,
			Sequence: 1,
		})
		if _, err := OpenCommandJournal(path); err == nil || !strings.Contains(err.Error(), "request is not journalable") {
			t.Fatalf("OpenCommandJournal(empty request) error = %v, want non-journalable request error", err)
		}
		if _, err := readCommandJournalTail(path, 0, 0); err == nil || !strings.Contains(err.Error(), "request is not journalable") {
			t.Fatalf("readCommandJournalTail(empty request) error = %v, want non-journalable request error", err)
		}
	})

	t.Run("read-only command", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "commands.journal")
		writeCommandJournalTestEntries(t, path, commandJournalEntry{
			Version:  commandJournalVersion,
			Sequence: 1,
			Request:  CacheCommandRequest{Command: "GET", Key: "name"},
		})
		if _, err := OpenCommandJournal(path); err == nil || !strings.Contains(err.Error(), "request is not journalable") {
			t.Fatalf("OpenCommandJournal(read-only request) error = %v, want non-journalable request error", err)
		}
		if _, err := readCommandJournalTail(path, 0, 0); err == nil || !strings.Contains(err.Error(), "request is not journalable") {
			t.Fatalf("readCommandJournalTail(read-only request) error = %v, want non-journalable request error", err)
		}
	})
}

func TestCommandJournalTailReturnsEntriesAfterSequence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}

	ht := newTestTrie(t)
	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "name", Value: "ivi"})
	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "GET", Key: "name"})
	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "INC", Key: "views", Value: "2"})

	tail, err := journal.Tail(1, 0)
	if err != nil {
		t.Fatalf("Tail() error = %v", err)
	}
	if tail.LastSequence != 2 || tail.CompactedThrough != 0 || len(tail.Entries) != 1 {
		t.Fatalf("tail = %#v, want one entry after sequence 1 with last sequence 2", tail)
	}
	entry := tail.Entries[0]
	if entry.Sequence != 2 || entry.Request.Command != "INC" || entry.Request.Key != "views" {
		t.Fatalf("tail entry = %#v, want sequence 2 INC views", entry)
	}
}

func TestCommandJournalTailLimitReportsMoreEntries(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}

	ht := newTestTrie(t)
	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "one", Value: "1"})
	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "two", Value: "2"})
	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "three", Value: "3"})

	tail, err := journal.Tail(0, 2)
	if err != nil {
		t.Fatalf("Tail(limit) error = %v", err)
	}
	if tail.LastSequence != 3 || tail.Limit != 2 || !tail.HasMore || len(tail.Entries) != 2 {
		t.Fatalf("limited tail = %#v, want first two entries and has_more", tail)
	}
	if tail.Entries[0].Sequence != 1 || tail.Entries[1].Sequence != 2 {
		t.Fatalf("limited tail entries = %#v, want sequences 1 and 2", tail.Entries)
	}

	next, err := journal.Tail(tail.Entries[1].Sequence, 2)
	if err != nil {
		t.Fatalf("Tail(next) error = %v", err)
	}
	if next.HasMore || len(next.Entries) != 1 || next.Entries[0].Sequence != 3 {
		t.Fatalf("next tail = %#v, want final sequence only", next)
	}
}

func TestCommandJournalTailScansLargeHistory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	largeValue := strings.Repeat("x", 70*1024)
	writeCommandJournalTestEntries(t, path,
		commandJournalEntry{
			Version:  commandJournalVersion,
			Sequence: 1,
			Request:  CacheCommandRequest{Command: "SETSTR", Key: "large", Value: largeValue},
		},
		commandJournalEntry{
			Version:  commandJournalVersion,
			Sequence: 2,
			Request:  CacheCommandRequest{Command: "INC", Key: "count"},
		},
		commandJournalEntry{
			Version:  commandJournalVersion,
			Sequence: 3,
			Request:  CacheCommandRequest{Command: "SETSTR", Key: "three", Value: "3"},
		},
		commandJournalEntry{
			Version:  commandJournalVersion,
			Sequence: 4,
			Request:  CacheCommandRequest{Command: "SETSTR", Key: "four", Value: "4"},
		},
		commandJournalEntry{
			Version:  commandJournalVersion,
			Sequence: 5,
			Request:  CacheCommandRequest{Command: "SETSTR", Key: "five", Value: "5"},
		},
	)
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("OpenFile() error = %v", err)
	}
	if _, err := file.WriteString(`{"version":1`); err != nil {
		file.Close()
		t.Fatalf("WriteString(partial tail) error = %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	tail, err := readCommandJournalTail(path, 1, 2)
	if err != nil {
		t.Fatalf("readCommandJournalTail() error = %v", err)
	}
	if tail.LastSequence != 5 || tail.Limit != 2 || !tail.HasMore || len(tail.Entries) != 2 {
		t.Fatalf("large tail = %#v, want limited tail through sequence 5", tail)
	}
	if tail.Entries[0].Sequence != 2 || tail.Entries[0].Request.Key != "count" {
		t.Fatalf("first large tail entry = %#v, want sequence 2 count", tail.Entries[0])
	}
	if tail.Entries[1].Sequence != 3 || tail.Entries[1].Request.Key != "three" {
		t.Fatalf("second large tail entry = %#v, want sequence 3 three", tail.Entries[1])
	}
}

func TestCommandJournalReplaysSetAndInternalReplicationCommands(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}

	ht := newTestTrie(t)
	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "ADDSET", Key: "tags", Values: Slice{"go", "cache"}})
	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "REMSET", Key: "tags", Value: "go"})
	payload := `{"key":"replicated","type":"string","string":"value"}`
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "INTERNALSET", Key: "replicated", Value: payload}); !got.OK {
		t.Fatalf("journaled INTERNALSET response = %#v, want ok", got)
	}

	replayed := newTestTrie(t)
	replayJournal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal(replay) error = %v", err)
	}
	if _, err := replayJournal.Replay(replayed, 0); err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if got := replayed.GetSet("tags"); !reflect.DeepEqual(got, Set{"cache"}) {
		t.Fatalf("replayed tags = %#v, want cache", got)
	}
	if got := replayed.GetString("replicated"); got != "value" {
		t.Fatalf("replayed replicated = %q, want value", got)
	}
}

func TestCommandJournalReplaysPriorityQueueMutations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}

	priority := int64(1)
	ht := newTestTrie(t)
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "PUSHPQ", Key: "jobs", Value: "urgent", Priority: &priority}); !got.OK {
		t.Fatalf("journaled PUSHPQ response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "POPPQ", Key: "jobs"}); !got.OK {
		t.Fatalf("journaled POPPQ response = %#v, want ok", got)
	}

	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries() error = %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("journal entries = %d, want 2", len(entries))
	}

	replayed := newTestTrie(t)
	replayJournal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal(replay) error = %v", err)
	}
	if _, err := replayJournal.Replay(replayed, 0); err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if got := replayed.GetPriorityQueue("jobs"); len(got) != 0 {
		t.Fatalf("replayed queue = %#v, want empty queue after push/pop", got)
	}
}

func TestCommandJournalReplaysBloomFilterMutations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}

	ht := newTestTrie(t)
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "CREATEBF", Key: "seen", Value: "1000", Subkey: "0.001"}); !got.OK {
		t.Fatalf("journaled CREATEBF response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "ADDBF", Key: "seen", Values: Slice{"alpha", "beta"}}); !got.OK {
		t.Fatalf("journaled ADDBF response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "HASBF", Key: "seen", Value: "alpha"}); !got.OK || got.Value != "1" {
		t.Fatalf("journaled HASBF response = %#v, want local read hit", got)
	}

	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries() error = %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("journal entries = %d, want CREATEBF and ADDBF only", len(entries))
	}

	replayed := newTestTrie(t)
	replayJournal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal(replay) error = %v", err)
	}
	if _, err := replayJournal.Replay(replayed, 0); err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if !replayed.HasBloomFilter("seen", "alpha") || !replayed.HasBloomFilter("seen", "beta") {
		t.Fatal("replayed Bloom filter does not contain journaled values")
	}
	if info, ok := replayed.BloomFilterInfo("seen"); !ok || info.Insertions != 2 {
		t.Fatalf("replayed BloomFilterInfo = %#v/%v, want 2 insertions", info, ok)
	}
}

func TestCommandJournalReplaysCuckooFilterMutations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}

	ht := newTestTrie(t)
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "CREATECF", Key: "seen", Value: "128", Subkey: "0.001"}); !got.OK {
		t.Fatalf("journaled CREATECF response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "ADDCF", Key: "seen", Values: Slice{"alpha", "beta"}}); !got.OK {
		t.Fatalf("journaled ADDCF response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "DELCF", Key: "seen", Value: "alpha"}); !got.OK {
		t.Fatalf("journaled DELCF response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "HASCF", Key: "seen", Value: "beta"}); !got.OK || got.Value != "1" {
		t.Fatalf("journaled HASCF response = %#v, want local read hit", got)
	}

	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries() error = %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("journal entries = %d, want CREATECF, ADDCF, and DELCF only", len(entries))
	}

	replayed := newTestTrie(t)
	replayJournal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal(replay) error = %v", err)
	}
	if _, err := replayJournal.Replay(replayed, 0); err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if replayed.HasCuckooFilter("seen", "alpha") {
		t.Fatal("replayed Cuckoo filter contains deleted value alpha")
	}
	if !replayed.HasCuckooFilter("seen", "beta") {
		t.Fatal("replayed Cuckoo filter does not contain journaled value beta")
	}
}

func TestCommandJournalReplaysXorFilterMutations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}

	ht := newTestTrie(t)
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "CREATEXF", Key: "seen", Value: "8"}); !got.OK {
		t.Fatalf("journaled CREATEXF response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "ADDXF", Key: "seen", Values: Slice{"alpha", "beta"}}); !got.OK {
		t.Fatalf("journaled ADDXF response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "BUILDXF", Key: "seen"}); !got.OK {
		t.Fatalf("journaled BUILDXF response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "HASXF", Key: "seen", Value: "beta"}); !got.OK || got.Value != "1" {
		t.Fatalf("journaled HASXF response = %#v, want local read hit", got)
	}

	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries() error = %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("journal entries = %d, want CREATEXF, ADDXF, and BUILDXF only", len(entries))
	}

	replayed := newTestTrie(t)
	replayJournal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal(replay) error = %v", err)
	}
	if _, err := replayJournal.Replay(replayed, 0); err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if hit, queryable := replayed.HasXorFilter("seen", "alpha"); !queryable || !hit {
		t.Fatalf("replayed XOR filter alpha = %v/%v, want hit", hit, queryable)
	}
	if info, ok := replayed.XorFilterInfo("seen"); !ok || !info.Built || info.Items != 2 {
		t.Fatalf("replayed XorFilterInfo = %#v/%v, want built two-item filter", info, ok)
	}
}

func TestCommandJournalReplaysRoaringBitmapMutations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}

	ht := newTestTrie(t)
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "CREATERB", Key: "ids"}); !got.OK {
		t.Fatalf("journaled CREATERB response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "ADDRB", Key: "ids", Values: Slice{json.Number("1"), json.Number("65543")}}); !got.OK {
		t.Fatalf("journaled ADDRB response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "REMRB", Key: "ids", Value: "1"}); !got.OK {
		t.Fatalf("journaled REMRB response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "HASRB", Key: "ids", Value: "65543"}); !got.OK || got.Value != "1" {
		t.Fatalf("journaled HASRB response = %#v, want local read hit", got)
	}

	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries() error = %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("journal entries = %d, want CREATERB, ADDRB, and REMRB only", len(entries))
	}

	replayed := newTestTrie(t)
	replayJournal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal(replay) error = %v", err)
	}
	if _, err := replayJournal.Replay(replayed, 0); err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if replayed.HasRoaringBitmap("ids", 1) {
		t.Fatal("replayed Roaring bitmap contains removed value 1")
	}
	if !replayed.HasRoaringBitmap("ids", 65543) {
		t.Fatal("replayed Roaring bitmap does not contain journaled value 65543")
	}
}

func TestCommandJournalReplaysRadixTreeMutations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}

	ht := newTestTrie(t)
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "CREATERT", Key: "index"}); !got.OK {
		t.Fatalf("journaled CREATERT response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{
		Command: "PUTRT",
		Key:     "index",
		Pairs:   Map{"user:100": "active", "user:101": json.Number("42")},
	}); !got.OK {
		t.Fatalf("journaled PUTRT response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "DELRT", Key: "index", Subkey: "user:100"}); !got.OK {
		t.Fatalf("journaled DELRT response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "HASRT", Key: "index", Subkey: "user:101"}); !got.OK || got.Value != "1" {
		t.Fatalf("journaled HASRT response = %#v, want local read hit", got)
	}

	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries() error = %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("journal entries = %d, want CREATERT, PUTRT, and DELRT only", len(entries))
	}

	replayed := newTestTrie(t)
	replayJournal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal(replay) error = %v", err)
	}
	if _, err := replayJournal.Replay(replayed, 0); err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if replayed.HasRadixTree("index", "user:100") {
		t.Fatal("replayed radix tree contains removed value user:100")
	}
	if value, ok := replayed.GetRadixTree("index", "user:101"); !ok || value != json.Number("42") {
		t.Fatalf("replayed radix tree user:101 = %#v/%v, want json.Number 42", value, ok)
	}
}

func TestCommandJournalReplaysCountMinSketchMutations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}

	ht := newTestTrie(t)
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "CREATECMS", Key: "freq", Value: "128", Subkey: "4"}); !got.OK {
		t.Fatalf("journaled CREATECMS response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "INCRCMS", Key: "freq", Value: "alpha", Subkey: "2"}); !got.OK {
		t.Fatalf("journaled INCRCMS response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "ESTCMS", Key: "freq", Value: "alpha"}); !got.OK || got.Value != "2" {
		t.Fatalf("journaled ESTCMS response = %#v, want local estimate", got)
	}

	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries() error = %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("journal entries = %d, want CREATECMS and INCRCMS only", len(entries))
	}

	replayed := newTestTrie(t)
	replayJournal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal(replay) error = %v", err)
	}
	if _, err := replayJournal.Replay(replayed, 0); err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if got, ok := replayed.EstimateCountMinSketch("freq", "alpha"); !ok || got != 2 {
		t.Fatalf("replayed Count-Min Sketch estimate = %d/%v, want 2", got, ok)
	}
	if info, ok := replayed.CountMinSketchInfo("freq"); !ok || info.TotalCount != 2 {
		t.Fatalf("replayed CountMinSketchInfo = %#v/%v, want total 2", info, ok)
	}
}

func TestCommandJournalReplaysHyperLogLogMutations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}

	ht := newTestTrie(t)
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "CREATEHLL", Key: "card", Value: "10"}); !got.OK {
		t.Fatalf("journaled CREATEHLL response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "ADDHLL", Key: "card", Values: Slice{"alpha", "beta"}}); !got.OK {
		t.Fatalf("journaled ADDHLL response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "COUNTHLL", Key: "card"}); !got.OK || got.Value == "0" {
		t.Fatalf("journaled COUNTHLL response = %#v, want local estimate", got)
	}

	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries() error = %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("journal entries = %d, want CREATEHLL and ADDHLL only", len(entries))
	}

	replayed := newTestTrie(t)
	replayJournal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal(replay) error = %v", err)
	}
	if _, err := replayJournal.Replay(replayed, 0); err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if got, ok := replayed.CountHyperLogLog("card"); !ok || got < 2 {
		t.Fatalf("replayed HyperLogLog estimate = %d/%v, want at least 2", got, ok)
	}
	if info, ok := replayed.HyperLogLogInfo("card"); !ok || info.Observations != 2 {
		t.Fatalf("replayed HyperLogLogInfo = %#v/%v, want 2 observations", info, ok)
	}
}

func TestCommandJournalReplaysTopKMutations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}

	ht := newTestTrie(t)
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "CREATETOPK", Key: "top", Value: "3"}); !got.OK {
		t.Fatalf("journaled CREATETOPK response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "ADDTOPK", Key: "top", Value: "alpha", Subkey: "5"}); !got.OK {
		t.Fatalf("journaled ADDTOPK response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "GETTOPK", Key: "top"}); !got.OK || got.Value == "" {
		t.Fatalf("journaled GETTOPK response = %#v, want local items", got)
	}

	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries() error = %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("journal entries = %d, want CREATETOPK and ADDTOPK only", len(entries))
	}

	replayed := newTestTrie(t)
	replayJournal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal(replay) error = %v", err)
	}
	if _, err := replayJournal.Replay(replayed, 0); err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if got := replayed.EstimateTopK("top", "alpha"); !got.Tracked || got.Count != 5 {
		t.Fatalf("replayed Top-K estimate = %#v, want alpha count 5", got)
	}
	if info, ok := replayed.TopKInfo("top"); !ok || info.Total != 5 || info.Tracked != 1 {
		t.Fatalf("replayed TopKInfo = %#v/%v, want total 5", info, ok)
	}
}

func TestCommandJournalReplaysReservoirSampleMutations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}

	ht := newTestTrie(t)
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "CREATERS", Key: "sample", Value: "3"}); !got.OK {
		t.Fatalf("journaled CREATERS response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "ADDRS", Key: "sample", Values: Slice{"alpha", "beta", "gamma", "delta"}}); !got.OK {
		t.Fatalf("journaled ADDRS response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "GETRS", Key: "sample"}); !got.OK || got.Value == "" {
		t.Fatalf("journaled GETRS response = %#v, want local sample", got)
	}

	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries() error = %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("journal entries = %d, want CREATERS and ADDRS only", len(entries))
	}

	replayed := newTestTrie(t)
	replayJournal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal(replay) error = %v", err)
	}
	if _, err := replayJournal.Replay(replayed, 0); err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if got := replayed.GetReservoirSample("sample"); len(got) != 3 {
		t.Fatalf("replayed reservoir sample len = %d, want capacity 3: %#v", len(got), got)
	}
	if info, ok := replayed.ReservoirSampleInfo("sample"); !ok || info.Seen != 4 || info.Tracked != 3 || info.Capacity != 3 {
		t.Fatalf("replayed ReservoirSampleInfo = %#v/%v, want seen 4 tracked 3", info, ok)
	}
}

func TestCommandJournalReplaysQuantileSketchMutations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}

	ht := newTestTrie(t)
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "CREATEQ", Key: "latency", Value: "0.01"}); !got.OK {
		t.Fatalf("journaled CREATEQ response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "ADDQ", Key: "latency", Values: Slice{json.Number("10"), json.Number("20"), json.Number("30")}}); !got.OK {
		t.Fatalf("journaled ADDQ response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "ESTQ", Key: "latency", Value: "0.5"}); !got.OK || got.Value == "" {
		t.Fatalf("journaled ESTQ response = %#v, want local estimate", got)
	}

	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries() error = %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("journal entries = %d, want CREATEQ and ADDQ only", len(entries))
	}

	replayed := newTestTrie(t)
	replayJournal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal(replay) error = %v", err)
	}
	if _, err := replayJournal.Replay(replayed, 0); err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if got, ok := replayed.EstimateQuantileSketch("latency", 0.5); !ok || got.Count != 3 || got.Value < 10 || got.Value > 30 {
		t.Fatalf("replayed quantile estimate = %#v/%v, want restored sketch", got, ok)
	}
	if info, ok := replayed.QuantileSketchInfo("latency"); !ok || info.Count != 3 || info.SummarySize == 0 {
		t.Fatalf("replayed QuantileSketchInfo = %#v/%v, want count 3", info, ok)
	}
}

func TestCommandJournalReplaysFenwickTreeMutations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}

	ht := newTestTrie(t)
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "CREATEFW", Key: "scores", Value: "8"}); !got.OK {
		t.Fatalf("journaled CREATEFW response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "ADDFW", Key: "scores", Value: "2", Subkey: "5"}); !got.OK {
		t.Fatalf("journaled ADDFW response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SUMFW", Key: "scores", Value: "2"}); !got.OK || got.Value != "5" {
		t.Fatalf("journaled SUMFW response = %#v, want local prefix sum", got)
	}

	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries() error = %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("journal entries = %d, want CREATEFW and ADDFW only", len(entries))
	}

	replayed := newTestTrie(t)
	replayJournal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal(replay) error = %v", err)
	}
	if _, err := replayJournal.Replay(replayed, 0); err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if got, ok := replayed.PrefixSumFenwickTree("scores", 2); !ok || got != 5 {
		t.Fatalf("replayed Fenwick prefix sum = %d/%v, want 5", got, ok)
	}
	if info, ok := replayed.FenwickTreeInfo("scores"); !ok || info.Size != 8 || info.Updates != 1 || info.Total != 5 {
		t.Fatalf("replayed FenwickTreeInfo = %#v/%v, want one update", info, ok)
	}
}

func TestCommandJournalReplaysRelativeTTLsAsAbsoluteExpirations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}

	now := time.Unix(2000, 0)
	ttlSeconds := int64(10)
	ht := newTestTrie(t)
	ht.now = func() time.Time { return now }
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "temp", Value: "value", TTLSeconds: &ttlSeconds}); !got.OK {
		t.Fatalf("journaled SETSTR ttl response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "refresh", Value: "value"}); !got.OK {
		t.Fatalf("journaled SETSTR refresh response = %#v, want ok", got)
	}
	if got := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "EXPIRE", Key: "refresh", TTLSeconds: &ttlSeconds}); !got.OK {
		t.Fatalf("journaled EXPIRE response = %#v, want ok", got)
	}

	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries() error = %v", err)
	}
	if got, want := len(entries), 3; got != want {
		t.Fatalf("journal entries = %d, want %d", got, want)
	}
	for _, idx := range []int{0, 2} {
		if entries[idx].Request.TTLSeconds != nil {
			t.Fatalf("entry %d retained relative ttl: %#v", idx, entries[idx].Request)
		}
		if entries[idx].Request.UnixSeconds == nil || *entries[idx].Request.UnixSeconds != now.Add(10*time.Second).Unix() {
			t.Fatalf("entry %d unix expiration = %#v, want %d", idx, entries[idx].Request.UnixSeconds, now.Add(10*time.Second).Unix())
		}
	}
	if entries[0].Request.Command != "SETSTR" {
		t.Fatalf("first journal command = %q, want SETSTR", entries[0].Request.Command)
	}
	if entries[2].Request.Command != "EXPIREAT" {
		t.Fatalf("expire journal command = %q, want EXPIREAT", entries[2].Request.Command)
	}

	replayedNow := now.Add(9 * time.Second)
	replayed := newTestTrie(t)
	replayed.now = func() time.Time { return replayedNow }
	replayJournal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal(replay) error = %v", err)
	}
	if _, err := replayJournal.Replay(replayed, 0); err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if got := replayed.TTL("temp"); got != time.Second {
		t.Fatalf("replayed temp TTL = %s, want 1s", got)
	}
	if got := replayed.TTL("refresh"); got != time.Second {
		t.Fatalf("replayed refresh TTL = %s, want 1s", got)
	}

	replayedNow = now.Add(11 * time.Second)
	if got := replayed.GetString("temp"); got != "" {
		t.Fatalf("replayed temp after original expiry = %q, want expired", got)
	}
	if got := replayed.GetString("refresh"); got != "" {
		t.Fatalf("replayed refresh after original expiry = %q, want expired", got)
	}
}

func TestCommandJournalSkipsInvalidAndReadOnlyCommands(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}
	ht := newTestTrie(t)

	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "GET", Key: "missing"})
	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETINT", Key: "counter", Value: "bad"})
	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "PUSHSLICE", Key: "slice"})
	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "ADDSET", Key: "set"})
	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "INTERNALSET", Key: "replicated", Value: `{"key":"other","type":"string","string":"value"}`})

	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries() error = %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("journal entries = %d, want 0", len(entries))
	}
}

func TestCommandJournalRemovesRejectedRuntimeCommand(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}
	ht := newTestTrie(t)

	ht.UpsertCounter("first_max", maxCommandInt32)
	if response := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "INC", Key: "first_max", Value: "1"}); response.OK {
		t.Fatalf("ExecuteCommand(first INC overflow) = %#v, want rejection", response)
	}
	if journal.Sequence() != 0 {
		t.Fatalf("Sequence() after rejected first command = %d, want 0", journal.Sequence())
	}
	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries(first rejection) error = %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("entries after rejected first command = %#v, want none", entries)
	}
	if got := ht.GetCounter("first_max"); got != maxCommandInt32 {
		t.Fatalf("first counter after overflow = %d, want max int32", got)
	}

	if response := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETINT", Key: "max", Value: "2147483647"}); !response.OK {
		t.Fatalf("ExecuteCommand(SETINT max) = %#v, want ok", response)
	}
	if response := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "INC", Key: "max", Value: "1"}); response.OK {
		t.Fatalf("ExecuteCommand(INC overflow) = %#v, want rejection", response)
	}
	if got := ht.GetCounter("max"); got != maxCommandInt32 {
		t.Fatalf("counter after overflow = %d, want max int32", got)
	}
	if journal.Sequence() != 1 {
		t.Fatalf("Sequence() after overflow rollback = %d, want 1", journal.Sequence())
	}
	entries, err = readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries(overflow rollback) error = %v", err)
	}
	if len(entries) != 1 || entries[0].Sequence != 1 || entries[0].Request.Command != "SETINT" {
		t.Fatalf("entries after overflow rollback = %#v, want only SETINT sequence 1", entries)
	}

	if response := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "name", Value: "ivi"}); !response.OK {
		t.Fatalf("ExecuteCommand(after rollback) = %#v, want ok", response)
	}
	entries, err = readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries(after valid command) error = %v", err)
	}
	if len(entries) != 2 || entries[1].Sequence != 2 || entries[1].Request.Command != "SETSTR" {
		t.Fatalf("entries after valid command = %#v, want SETSTR sequence 2", entries)
	}
}

func TestCommandJournalRollbackFailedAppendRemovesPartialBytes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}
	ht := newTestTrie(t)

	if response := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "first", Value: "ok"}); !response.OK {
		t.Fatalf("ExecuteCommand(first) = %#v, want ok", response)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(before) error = %v", err)
	}
	info, err := journal.file.Stat()
	if err != nil {
		t.Fatalf("journal Stat() error = %v", err)
	}
	state := commandJournalAppendState{
		offset:            info.Size(),
		nextSequence:      journal.nextSequence,
		sequenceExhausted: journal.sequenceExhausted,
	}

	if _, err := journal.file.WriteString(`{"version":1,"sequence":2,`); err != nil {
		t.Fatalf("WriteString(partial) error = %v", err)
	}
	journal.nextSequence = 99
	errBoom := errors.New("boom")
	if err := journal.rollbackFailedAppendLocked(state, errBoom); !errors.Is(err, errBoom) {
		t.Fatalf("rollbackFailedAppendLocked() error = %v, want boom", err)
	}
	if journal.nextSequence != state.nextSequence || journal.sequenceExhausted != state.sequenceExhausted {
		t.Fatalf("journal sequence after rollback = %d/%v, want %d/%v", journal.nextSequence, journal.sequenceExhausted, state.nextSequence, state.sequenceExhausted)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(after rollback) error = %v", err)
	}
	if string(after) != string(before) {
		t.Fatalf("journal after rollback = %q, want original %q", after, before)
	}

	if response := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "second", Value: "ok"}); !response.OK {
		t.Fatalf("ExecuteCommand(second) = %#v, want ok", response)
	}
	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries() error = %v", err)
	}
	if len(entries) != 2 || entries[0].Sequence != 1 || entries[1].Sequence != 2 || entries[1].Request.Key != "second" {
		t.Fatalf("entries after rollback and append = %#v, want contiguous first/second commands", entries)
	}
}

func TestCommandJournalSnapshotCheckpointPreventsDoubleReplay(t *testing.T) {
	dir := t.TempDir()
	journalPath := filepath.Join(dir, "commands.journal")
	snapshotPath := filepath.Join(dir, "snapshot.json")
	journal, err := OpenCommandJournal(journalPath)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}
	ht := newTestTrie(t)

	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETINT", Key: "views", Value: "1"})
	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "INC", Key: "views", Value: "2"})
	if got := ht.GetCounter("views"); got != 3 {
		t.Fatalf("views before snapshot = %d, want 3", got)
	}
	if err := journal.SaveSnapshot(ht, snapshotPath); err != nil {
		t.Fatalf("SaveSnapshot() error = %v", err)
	}
	if entries, err := readCommandJournalEntries(journalPath); err != nil || len(entries) != 1 || !entries[0].Checkpoint || entries[0].Sequence != 2 {
		t.Fatalf("entries after compact = %#v/%v, want checkpoint sequence 2", entries, err)
	}

	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "INC", Key: "views", Value: "3"})

	loaded := newTestTrie(t)
	metadata, err := loaded.LoadSnapshotWithMetadata(snapshotPath)
	if err != nil {
		t.Fatalf("LoadSnapshotWithMetadata() error = %v", err)
	}
	if metadata.JournalSequence != 2 {
		t.Fatalf("snapshot journal sequence = %d, want 2", metadata.JournalSequence)
	}
	if got := loaded.GetCounter("views"); got != 3 {
		t.Fatalf("loaded snapshot views = %d, want 3", got)
	}

	replayJournal, err := OpenCommandJournal(journalPath)
	if err != nil {
		t.Fatalf("OpenCommandJournal(replay) error = %v", err)
	}
	if _, err := replayJournal.Replay(loaded, metadata.JournalSequence); err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if got := loaded.GetCounter("views"); got != 6 {
		t.Fatalf("loaded views after replay = %d, want 6", got)
	}
}

func TestInstallCommandJournalCheckpointRemovesSegmentsAndSetsSequence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	segmentDir := commandJournalSegmentDir(path)
	if err := os.MkdirAll(segmentDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(segmentDir, "stale.segment"), []byte("stale"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := InstallCommandJournalCheckpoint(path, CommandJournalFormatBinary, 7); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(segmentDir); !os.IsNotExist(err) {
		t.Fatalf("segment directory stat = %v, want not exist", err)
	}
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	if journal.Sequence() != 7 {
		t.Fatalf("journal sequence = %d, want 7", journal.Sequence())
	}
}

func TestCommandJournalSnapshotAllowsWritesBetweenPagesAndCapturesFinalSequence(t *testing.T) {
	dir := t.TempDir()
	journalPath := filepath.Join(dir, "commands.journal")
	snapshotPath := filepath.Join(dir, "snapshot.hc")
	journal, err := OpenCommandJournal(journalPath)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}
	defer journal.Close()
	ht := newTestTrie(t)
	for idx := 0; idx < snapshotCaptureScanPageEntries*2; idx++ {
		ht.UpsertString(fmt.Sprintf("key:%05d", idx), "before")
	}

	firstPage := make(chan struct{})
	release := make(chan struct{})
	ht.snapshotCapturePageHook = func(page int) {
		if page == 1 {
			close(firstPage)
			<-release
		}
	}
	saved := make(chan error, 1)
	go func() {
		saved <- journal.SaveSnapshot(ht, snapshotPath)
	}()
	<-firstPage

	written := make(chan CacheCommandResponse, 1)
	go func() {
		written <- journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "key:00000", Value: "after"})
	}()
	select {
	case response := <-written:
		if !response.OK {
			t.Fatalf("ExecuteCommand() = %#v, want success", response)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("journaled writer could not complete between snapshot pages")
	}
	close(release)
	if err := <-saved; err != nil {
		t.Fatalf("SaveSnapshot() error = %v", err)
	}

	loaded := newTestTrie(t)
	metadata, err := loaded.LoadSnapshotWithMetadata(snapshotPath)
	if err != nil {
		t.Fatalf("LoadSnapshotWithMetadata() error = %v", err)
	}
	if metadata.JournalSequence != 1 {
		t.Fatalf("snapshot journal sequence = %d, want concurrent write sequence 1", metadata.JournalSequence)
	}
	if got := loaded.GetString("key:00000"); got != "after" {
		t.Fatalf("snapshot concurrent value = %q, want after", got)
	}
}

func TestPartitionedCommandJournalSnapshotCapturesFinalSequence(t *testing.T) {
	dir := t.TempDir()
	journal, err := OpenCommandJournal(filepath.Join(dir, "commands.journal"))
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	trie := newTestTrie(t)
	if err := trie.ConfigureLocalPartitions(8); err != nil {
		t.Fatal(err)
	}
	for index := 0; index < snapshotCaptureScanPageEntries*2; index++ {
		trie.UpsertString(fmt.Sprintf("partition-journal:%05d", index), "before")
	}

	firstPage := make(chan struct{})
	release := make(chan struct{})
	trie.snapshotCapturePageHook = func(page int) {
		if page == 1 {
			close(firstPage)
			<-release
		}
	}
	snapshotPath := filepath.Join(dir, "snapshot.hc")
	saved := make(chan error, 1)
	go func() { saved <- journal.SaveSnapshot(trie, snapshotPath) }()
	<-firstPage
	response := journal.ExecuteCommand(trie, CacheCommandRequest{
		Command: "SETSTR",
		Key:     "partition-journal:00000",
		Value:   "after",
	})
	if !response.OK {
		t.Fatalf("ExecuteCommand() = %#v", response)
	}
	close(release)
	if err := <-saved; err != nil {
		t.Fatal(err)
	}

	restored := newTestTrie(t)
	metadata, err := restored.LoadSnapshotWithMetadata(snapshotPath)
	if err != nil {
		t.Fatal(err)
	}
	if metadata.JournalSequence != 1 {
		t.Fatalf("partition snapshot journal sequence = %d, want 1", metadata.JournalSequence)
	}
	if got := restored.GetString("partition-journal:00000"); got != "after" {
		t.Fatalf("partition snapshot value = %q, want after", got)
	}
}

func TestCommandJournalStreamsAndReplacesFromExactSnapshot(t *testing.T) {
	sourceTrie := newTestTrie(t)
	sourceJournal, err := OpenCommandJournal(filepath.Join(t.TempDir(), "source.journal"))
	if err != nil {
		t.Fatalf("OpenCommandJournal(source) error = %v", err)
	}
	defer sourceJournal.Close()
	for _, request := range []CacheCommandRequest{
		{Command: "SETSTR", Key: "kept", Value: "source"},
		{Command: "SETSTR", Key: "second", Value: "value"},
	} {
		if response := sourceJournal.ExecuteCommand(sourceTrie, request); !response.OK {
			t.Fatalf("source command response = %#v, want ok", response)
		}
	}

	var snapshot bytes.Buffer
	metadata, err := sourceJournal.WriteSnapshotWithFormat(sourceTrie, &snapshot, SnapshotFormatGzipBinary)
	if err != nil {
		t.Fatalf("WriteSnapshotWithFormat() error = %v", err)
	}
	if metadata.JournalSequence != 2 {
		t.Fatalf("snapshot sequence = %d, want 2", metadata.JournalSequence)
	}
	if tail, err := sourceJournal.Tail(0, 10); err != nil || len(tail.Entries) != 2 {
		t.Fatalf("source tail after stream = %#v/%v, want two uncompacted entries", tail, err)
	}

	snapshotPath := filepath.Join(t.TempDir(), "source.hc")
	if err := os.WriteFile(snapshotPath, snapshot.Bytes(), 0o600); err != nil {
		t.Fatalf("WriteFile(snapshot) error = %v", err)
	}
	targetTrie := newTestTrie(t)
	targetTrie.UpsertString("stale", "remove")
	targetJournal, err := OpenCommandJournal(filepath.Join(t.TempDir(), "target.journal"))
	if err != nil {
		t.Fatalf("OpenCommandJournal(target) error = %v", err)
	}
	defer targetJournal.Close()

	restored, err := targetJournal.ReplaceWithSnapshot(targetTrie, snapshotPath)
	if err != nil {
		t.Fatalf("ReplaceWithSnapshot() error = %v", err)
	}
	if restored.JournalSequence != 2 || targetTrie.GetString("kept") != "source" || targetTrie.Exists("stale") {
		t.Fatalf("restored sequence/kept/stale = %d/%q/%v, want 2/source/false", restored.JournalSequence, targetTrie.GetString("kept"), targetTrie.Exists("stale"))
	}
	tail, err := targetJournal.Tail(0, 10)
	if !errors.Is(err, ErrCommandJournalCompacted) || tail.CompactedThrough != 2 {
		t.Fatalf("target tail after replacement = %#v/%v, want checkpoint 2", tail, err)
	}
}

func TestCommandJournalSnapshotOutputDoesNotBlockLaterCommands(t *testing.T) {
	trie := newTestTrie(t)
	journal, err := OpenCommandJournal(filepath.Join(t.TempDir(), "commands.journal"))
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}
	defer journal.Close()
	if response := journal.ExecuteCommand(trie, CacheCommandRequest{Command: "SETSTR", Key: "key", Value: "before"}); !response.OK {
		t.Fatalf("initial command response = %#v, want ok", response)
	}

	writer := &blockingSnapshotWriter{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	type snapshotResult struct {
		metadata SnapshotMetadata
		err      error
	}
	written := make(chan snapshotResult, 1)
	go func() {
		metadata, err := journal.WriteSnapshotWithFormat(trie, writer, SnapshotFormatBinary)
		written <- snapshotResult{metadata: metadata, err: err}
	}()
	<-writer.entered

	commandDone := make(chan CacheCommandResponse, 1)
	go func() {
		commandDone <- journal.ExecuteCommand(trie, CacheCommandRequest{Command: "SETSTR", Key: "key", Value: "after"})
	}()
	commandCompletedDuringOutput := false
	var response CacheCommandResponse
	select {
	case response = <-commandDone:
		commandCompletedDuringOutput = true
	case <-time.After(500 * time.Millisecond):
	}
	close(writer.release)
	result := <-written
	if result.err != nil {
		t.Fatalf("WriteSnapshotWithFormat() error = %v", result.err)
	}
	if !commandCompletedDuringOutput {
		response = <-commandDone
		t.Fatal("snapshot output held the journal lock while the writer was blocked")
	}
	if !response.OK {
		t.Fatalf("later command response = %#v, want ok", response)
	}
	if result.metadata.JournalSequence != 1 {
		t.Fatalf("snapshot sequence = %d, want 1", result.metadata.JournalSequence)
	}

	snapshotPath := filepath.Join(t.TempDir(), "captured.hc")
	if err := os.WriteFile(snapshotPath, writer.buffer.Bytes(), 0o600); err != nil {
		t.Fatalf("WriteFile(snapshot) error = %v", err)
	}
	restored := newTestTrie(t)
	metadata, err := restored.LoadSnapshotWithMetadata(snapshotPath)
	if err != nil {
		t.Fatalf("LoadSnapshotWithMetadata() error = %v", err)
	}
	if metadata.JournalSequence != 1 || restored.GetString("key") != "before" {
		t.Fatalf("restored sequence/value = %d/%q, want 1/before", metadata.JournalSequence, restored.GetString("key"))
	}
	tail, err := journal.Tail(1, 10)
	if err != nil {
		t.Fatalf("Tail(after snapshot) error = %v", err)
	}
	if len(tail.Entries) != 1 || tail.Entries[0].Sequence != 2 {
		t.Fatalf("tail after snapshot = %#v, want sequence 2", tail)
	}
}

func TestCommandJournalCompactionStreamsLargeHistory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	largeValue := strings.Repeat("x", 70*1024)
	writeCommandJournalTestEntries(t, path,
		commandJournalEntry{
			Version:  commandJournalVersion,
			Sequence: 1,
			Request:  CacheCommandRequest{Command: "SETSTR", Key: "old-large", Value: largeValue},
		},
		commandJournalEntry{
			Version:  commandJournalVersion,
			Sequence: 2,
			Request:  CacheCommandRequest{Command: "INC", Key: "views"},
		},
		commandJournalEntry{
			Version:  commandJournalVersion,
			Sequence: 3,
			Request:  CacheCommandRequest{Command: "INC", Key: "views"},
		},
		commandJournalEntry{
			Version:  commandJournalVersion,
			Sequence: 4,
			Request:  CacheCommandRequest{Command: "SETSTR", Key: "kept-large", Value: largeValue},
		},
		commandJournalEntry{
			Version:  commandJournalVersion,
			Sequence: 5,
			Request:  CacheCommandRequest{Command: "SETSTR", Key: "kept-small", Value: "ok"},
		},
	)

	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}
	journal.mu.Lock()
	err = journal.compactLocked(3)
	journal.mu.Unlock()
	if err != nil {
		t.Fatalf("compactLocked() error = %v", err)
	}

	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries() error = %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("entries after compact = %#v, want checkpoint plus two retained entries", entries)
	}
	if !entries[0].Checkpoint || entries[0].Sequence != 3 {
		t.Fatalf("compaction checkpoint = %#v, want sequence 3 checkpoint", entries[0])
	}
	if entries[1].Sequence != 4 || entries[1].Request.Key != "kept-large" || entries[1].Request.Value != largeValue {
		t.Fatalf("first retained entry = %#v, want sequence 4 kept-large", entries[1])
	}
	if entries[2].Sequence != 5 || entries[2].Request.Key != "kept-small" {
		t.Fatalf("second retained entry = %#v, want sequence 5 kept-small", entries[2])
	}

	ht := newTestTrie(t)
	if response := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "after", Value: "append"}); !response.OK {
		t.Fatalf("ExecuteCommand(after compact) = %#v, want ok", response)
	}
	entries, err = readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries(after append) error = %v", err)
	}
	if last := entries[len(entries)-1]; last.Sequence != 6 || last.Request.Key != "after" {
		t.Fatalf("entry after compact append = %#v, want sequence 6 after", last)
	}
}

func TestSegmentedCommandJournalRetainsCatchUpAcrossSnapshotCompaction(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "commands.journal")
	snapshotPath := filepath.Join(dir, "snapshot.hc")
	options := CommandJournalOptions{
		Format:              DefaultCommandJournalFormat,
		GroupCommitMaxBatch: 1,
		SegmentMaxBytes:     256,
		RetainedSegments:    8,
	}
	journal, err := OpenCommandJournalWithOptions(path, options)
	if err != nil {
		t.Fatalf("OpenCommandJournalWithOptions() error = %v", err)
	}
	ht := newTestTrie(t)
	for idx := 1; idx <= 6; idx++ {
		response := journal.ExecuteCommand(ht, CacheCommandRequest{
			Command: "SETSTR",
			Key:     fmt.Sprintf("key:%02d", idx),
			Value:   strings.Repeat(fmt.Sprintf("v%d", idx), 64),
		})
		if !response.OK {
			t.Fatalf("ExecuteCommand(%d) = %#v, want ok", idx, response)
		}
	}
	if err := journal.SaveSnapshot(ht, snapshotPath); err != nil {
		t.Fatalf("SaveSnapshot() error = %v", err)
	}
	if response := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "after", Value: "snapshot"}); !response.OK {
		t.Fatalf("ExecuteCommand(after snapshot) = %#v, want ok", response)
	}

	tail, err := journal.Tail(0, 0)
	if err != nil {
		t.Fatalf("Tail(0) error = %v", err)
	}
	if tail.CompactedThrough != 0 || tail.LastSequence != 7 || len(tail.Entries) != 7 {
		t.Fatalf("Tail(0) = %#v, want all seven retained entries", tail)
	}
	segments, err := filepath.Glob(path + ".segments/*.journal")
	if err != nil {
		t.Fatalf("Glob(segments) error = %v", err)
	}
	if len(segments) < 2 {
		t.Fatalf("segment files = %d, want at least 2", len(segments))
	}
	if err := journal.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	reopened, err := OpenCommandJournalWithOptions(path, options)
	if err != nil {
		t.Fatalf("OpenCommandJournalWithOptions(reopen) error = %v", err)
	}
	defer reopened.Close()
	replayed := newTestTrie(t)
	sequence, err := reopened.Replay(replayed, 0)
	if err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if sequence != 7 || replayed.GetString("after") != "snapshot" || replayed.GetString("key:01") == "" {
		t.Fatalf("Replay() sequence/values = %d/%q/%q, want retained history", sequence, replayed.GetString("after"), replayed.GetString("key:01"))
	}
}

func TestSegmentedCommandJournalPrunesOldestWholeSegments(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	options := CommandJournalOptions{
		Format:              DefaultCommandJournalFormat,
		GroupCommitMaxBatch: 1,
		SegmentMaxBytes:     1,
		RetainedSegments:    2,
	}
	journal, err := OpenCommandJournalWithOptions(path, options)
	if err != nil {
		t.Fatalf("OpenCommandJournalWithOptions() error = %v", err)
	}
	ht := newTestTrie(t)
	for idx := 1; idx <= 4; idx++ {
		if response := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: fmt.Sprintf("key:%d", idx), Value: "value"}); !response.OK {
			t.Fatalf("ExecuteCommand(%d) = %#v, want ok", idx, response)
		}
	}
	tail, err := journal.Tail(0, 0)
	if !errors.Is(err, ErrCommandJournalCompacted) {
		t.Fatalf("Tail(0) error = %v, want ErrCommandJournalCompacted", err)
	}
	if tail.CompactedThrough != 1 {
		t.Fatalf("Tail(0) compacted through = %d, want 1", tail.CompactedThrough)
	}
	tail, err = journal.Tail(1, 0)
	if err != nil {
		t.Fatalf("Tail(1) error = %v", err)
	}
	if tail.LastSequence != 4 || len(tail.Entries) != 3 || tail.Entries[0].Sequence != 2 {
		t.Fatalf("Tail(1) = %#v, want retained sequences 2..4", tail)
	}
	segments, err := filepath.Glob(path + ".segments/*.journal")
	if err != nil {
		t.Fatalf("Glob(segments) error = %v", err)
	}
	if len(segments) != 2 {
		t.Fatalf("retained segment files = %d, want 2", len(segments))
	}
	if err := journal.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	reopened, err := OpenCommandJournalWithOptions(path, options)
	if err != nil {
		t.Fatalf("OpenCommandJournalWithOptions(reopen) error = %v", err)
	}
	defer reopened.Close()
	replayed := newTestTrie(t)
	sequence, err := reopened.Replay(replayed, 1)
	if err != nil {
		t.Fatalf("Replay(after retained boundary) error = %v", err)
	}
	if sequence != 4 || replayed.GetString("key:2") != "value" || replayed.GetString("key:1") != "" {
		t.Fatalf("Replay() sequence/values = %d/%q/%q, want sequences 2..4", sequence, replayed.GetString("key:2"), replayed.GetString("key:1"))
	}
}

func TestSegmentedCommandJournalPinsUnacknowledgedOutboxRecords(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournalWithOptions(path, CommandJournalOptions{
		Format:              CommandJournalFormatBinary,
		GroupCommitMaxBatch: 1,
		SegmentMaxBytes:     256,
		RetainedSegments:    1,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournalWithOptions() error = %v", err)
	}
	defer journal.Close()

	for index := 0; index < 6; index++ {
		request := CacheCommandRequest{
			Command: "SETSTR",
			Key:     fmt.Sprintf("pin:%d", index),
			Value:   strings.Repeat("value", 64),
		}
		job := newReplicationOutboxJob(replicationJob{
			id: uint64(index + 1),
			result: ReplicationResult{
				Command: "SETSTR",
				Key:     request.Key,
			},
			tasks: []replicationTask{{
				target:  TopologyNode{ID: "node-b", Address: "http://node-b.example"},
				payload: CacheCommandRequest{Command: "INTERNALDEL", Key: request.Key},
			}},
			enqueuedAt: time.Now().UTC(),
		})
		journal.mu.Lock()
		_, writeErr := journal.currentAppendStateLocked()
		if writeErr == nil {
			_, _, writeErr = journal.writeWithOutboxWithoutSyncLocked(normalizeJournalRequest(request, time.Now()), &job)
		}
		if writeErr == nil {
			writeErr = journal.syncLocked()
		}
		journal.mu.Unlock()
		if writeErr != nil {
			t.Fatalf("append journal outbox record %d: %v", index, writeErr)
		}
	}
	if err := journal.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	journal, err = OpenCommandJournalWithOptions(path, CommandJournalOptions{
		Format:              CommandJournalFormatBinary,
		GroupCommitMaxBatch: 1,
		SegmentMaxBytes:     256,
		RetainedSegments:    1,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournalWithOptions(reopen) error = %v", err)
	}
	defer journal.Close()
	segments, err := listCommandJournalSegments(path)
	if err != nil {
		t.Fatalf("listCommandJournalSegments() error = %v", err)
	}
	if len(segments) <= 1 {
		t.Fatalf("pinned journal segments = %d, want more than retention limit while jobs are unacknowledged", len(segments))
	}

	journal.acknowledgeOutboxThrough(journal.Sequence())
	journal.mu.Lock()
	err = journal.pruneSegmentsLocked()
	journal.mu.Unlock()
	if err != nil {
		t.Fatalf("pruneSegmentsLocked() error = %v", err)
	}
	segments, err = listCommandJournalSegments(path)
	if err != nil {
		t.Fatalf("listCommandJournalSegments(after ack) error = %v", err)
	}
	if len(segments) > 1 {
		t.Fatalf("journal segments after ack = %d, want retained limit 1", len(segments))
	}
}

func TestSegmentedCommandJournalRecoversPartialActiveTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	options := CommandJournalOptions{
		Format:              DefaultCommandJournalFormat,
		GroupCommitMaxBatch: 1,
		SegmentMaxBytes:     1,
		RetainedSegments:    8,
	}
	journal, err := OpenCommandJournalWithOptions(path, options)
	if err != nil {
		t.Fatalf("OpenCommandJournalWithOptions() error = %v", err)
	}
	ht := newTestTrie(t)
	for idx := 1; idx <= 2; idx++ {
		if response := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: fmt.Sprintf("key:%d", idx), Value: "value"}); !response.OK {
			t.Fatalf("ExecuteCommand(%d) = %#v, want ok", idx, response)
		}
	}
	if err := journal.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("OpenFile(active) error = %v", err)
	}
	if _, err := file.WriteString("hcji"); err != nil {
		file.Close()
		t.Fatalf("WriteString(partial active record) error = %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("Close(partial active) error = %v", err)
	}

	reopened, err := OpenCommandJournalWithOptions(path, options)
	if err != nil {
		t.Fatalf("OpenCommandJournalWithOptions(recover) error = %v", err)
	}
	defer reopened.Close()
	if response := reopened.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "key:3", Value: "value"}); !response.OK {
		t.Fatalf("ExecuteCommand(after recovery) = %#v, want ok", response)
	}
	tail, err := reopened.Tail(0, 0)
	if err != nil {
		t.Fatalf("Tail(0) error = %v", err)
	}
	if tail.LastSequence != 3 || len(tail.Entries) != 3 {
		t.Fatalf("Tail(0) = %#v, want recovered sequences 1..3", tail)
	}
}

// Both tail and replay must validate archives outside the selected range.
func TestCommandJournalReplayValidatesExcludedSegments(t *testing.T) {
	for _, tc := range []struct {
		name    string
		archive int
		after   uint64
	}{
		{"before cursor", 0, 2},
		{"after full page", 2, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "commands.journal")
			options := CommandJournalOptions{
				Format: DefaultCommandJournalFormat, GroupCommitMaxBatch: 1,
				SegmentMaxBytes: 1, RetainedSegments: 8,
			}
			writer, err := OpenCommandJournalWithOptions(path, options)
			if err != nil {
				t.Fatal(err)
			}
			ht := newTestTrie(t)
			for i := 1; i <= 4; i++ {
				if r := writer.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: fmt.Sprintf("k%d", i), Value: "v"}); !r.OK {
					writer.Close()
					t.Fatalf("write %d: %#v", i, r)
				}
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			// Recovery rebuilds the retained boundary across all segments.
			journal, err := OpenCommandJournalWithOptions(path, options)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := journal.Close(); err != nil {
					t.Error(err)
				}
			})
			page, err := journal.Tail(tc.after, 1)
			if err != nil || len(page.Entries) != 1 || page.Entries[0].Sequence != tc.after+1 || !page.HasMore || page.LastSequence != 4 {
				t.Fatalf("healthy page = %#v, %v", page, err)
			}
			target := tc.after + 1
			key := fmt.Sprintf("k%d", target)
			healthy := newTestTrie(t)
			if seq, err := journal.ReplayThrough(healthy, tc.after, target); err != nil || seq != target || healthy.GetString(key) != "v" {
				t.Fatalf("healthy replay = %d, %v, value %q", seq, err, healthy.GetString(key))
			}
			segments, err := listCommandJournalSegments(path)
			if err != nil || len(segments) != 3 {
				t.Fatalf("archives = %v, %v", segments, err)
			}
			file, err := os.OpenFile(segments[tc.archive].path, os.O_APPEND|os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			_, writeErr := file.WriteString("hcji")
			if err := errors.Join(writeErr, file.Close()); err != nil {
				t.Fatal(err)
			}
			got, err := journal.Tail(tc.after, 1)
			if err == nil || !strings.Contains(err.Error(), "archived journal segment") || !strings.Contains(err.Error(), "is truncated") || !reflect.DeepEqual(got, CommandJournalTail{}) {
				t.Fatalf("damaged page = %#v, %v", got, err)
			}
			for _, progress := range []bool{false, true} {
				replay := journal.ReplayThrough
				want := ""
				if progress {
					// The progress pre-scan detects either error before applying.
					replay = journal.ReplayWithProgress
				} else if tc.archive == 2 {
					// Ordinary replay applies the valid prefix before a later error.
					want = "v"
				}
				dst := newTestTrie(t)
				seq, replayErr := replay(dst, tc.after, target)
				if replayErr == nil || replayErr.Error() != err.Error() || seq != 0 || dst.GetString(key) != want {
					t.Fatalf("progress=%v replay = %d, %v, value %q, want 0, %v, %q", progress, seq, replayErr, dst.GetString(key), err, want)
				}
			}
		})
	}
}

func TestSegmentedCommandJournalRejectsPartialArchivedSegment(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	options := CommandJournalOptions{
		Format:              DefaultCommandJournalFormat,
		GroupCommitMaxBatch: 1,
		SegmentMaxBytes:     1,
		RetainedSegments:    8,
	}
	journal, err := OpenCommandJournalWithOptions(path, options)
	if err != nil {
		t.Fatalf("OpenCommandJournalWithOptions() error = %v", err)
	}
	ht := newTestTrie(t)
	for idx := 1; idx <= 2; idx++ {
		if response := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: fmt.Sprintf("key:%d", idx), Value: "value"}); !response.OK {
			t.Fatalf("ExecuteCommand(%d) = %#v, want ok", idx, response)
		}
	}
	if err := journal.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	segments, err := filepath.Glob(path + ".segments/*.journal")
	if err != nil || len(segments) == 0 {
		t.Fatalf("Glob(segments) = %v/%v, want archived segment", segments, err)
	}
	file, err := os.OpenFile(segments[0], os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("OpenFile(segment) error = %v", err)
	}
	if _, err := file.WriteString("hcji"); err != nil {
		file.Close()
		t.Fatalf("WriteString(partial segment record) error = %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("Close(partial segment) error = %v", err)
	}

	if _, err := OpenCommandJournalWithOptions(path, options); err == nil || !strings.Contains(err.Error(), "archived journal segment") {
		t.Fatalf("OpenCommandJournalWithOptions(partial segment) error = %v, want archived segment error", err)
	}
}

func TestSegmentedCommandJournalRejectsMisnamedSegmentBounds(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	options := CommandJournalOptions{
		Format:              DefaultCommandJournalFormat,
		GroupCommitMaxBatch: 1,
		SegmentMaxBytes:     1,
		RetainedSegments:    8,
	}
	journal, err := OpenCommandJournalWithOptions(path, options)
	if err != nil {
		t.Fatalf("OpenCommandJournalWithOptions() error = %v", err)
	}
	ht := newTestTrie(t)
	for idx := 1; idx <= 2; idx++ {
		if response := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: fmt.Sprintf("key:%d", idx), Value: "value"}); !response.OK {
			t.Fatalf("ExecuteCommand(%d) = %#v, want ok", idx, response)
		}
	}
	if err := journal.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	segments, err := filepath.Glob(path + ".segments/*.journal")
	if err != nil || len(segments) != 1 {
		t.Fatalf("Glob(segments) = %v/%v, want one archived segment", segments, err)
	}
	misnamed := commandJournalSegmentPath(path, 1, 2)
	if err := os.Rename(segments[0], misnamed); err != nil {
		t.Fatalf("Rename(segment) error = %v", err)
	}
	if _, err := OpenCommandJournalWithOptions(path, options); err == nil || !strings.Contains(err.Error(), "bounds do not match") {
		t.Fatalf("OpenCommandJournalWithOptions(misnamed segment) error = %v, want bounds error", err)
	}
}

func TestCommandJournalReplayReportsCompactedBoundary(t *testing.T) {
	dir := t.TempDir()
	journalPath := filepath.Join(dir, "commands.journal")
	snapshotPath := filepath.Join(dir, "snapshot.json")
	journal, err := OpenCommandJournal(journalPath)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}
	ht := newTestTrie(t)
	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETINT", Key: "views", Value: "1"})
	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "INC", Key: "views", Value: "2"})
	if err := journal.SaveSnapshot(ht, snapshotPath); err != nil {
		t.Fatalf("SaveSnapshot() error = %v", err)
	}
	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "INC", Key: "views", Value: "3"})

	replayJournal, err := OpenCommandJournal(journalPath)
	if err != nil {
		t.Fatalf("OpenCommandJournal(replay) error = %v", err)
	}
	replayed := newTestTrie(t)
	maxSequence, err := replayJournal.Replay(replayed, 0)
	if !errors.Is(err, ErrCommandJournalCompacted) {
		t.Fatalf("Replay(before compacted boundary) error = %v, want ErrCommandJournalCompacted", err)
	}
	if maxSequence != 0 {
		t.Fatalf("Replay(before compacted boundary) max sequence = %d, want 0", maxSequence)
	}
	if got := replayed.GetCounter("views"); got != 0 {
		t.Fatalf("replayed views before compacted boundary = %d, want empty trie", got)
	}
}

func TestCommandJournalTailReportsCompactedBoundary(t *testing.T) {
	dir := t.TempDir()
	journalPath := filepath.Join(dir, "commands.journal")
	snapshotPath := filepath.Join(dir, "snapshot.json")
	journal, err := OpenCommandJournal(journalPath)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}
	ht := newTestTrie(t)
	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETINT", Key: "views", Value: "1"})
	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "INC", Key: "views", Value: "2"})
	if err := journal.SaveSnapshot(ht, snapshotPath); err != nil {
		t.Fatalf("SaveSnapshot() error = %v", err)
	}
	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "INC", Key: "views", Value: "3"})

	if _, err := journal.Tail(0, 0); !errors.Is(err, ErrCommandJournalCompacted) {
		t.Fatalf("Tail(0) error = %v, want ErrCommandJournalCompacted", err)
	}
	tail, err := journal.Tail(2, 0)
	if err != nil {
		t.Fatalf("Tail(2) error = %v", err)
	}
	if tail.LastSequence != 3 || tail.CompactedThrough != 2 || len(tail.Entries) != 1 {
		t.Fatalf("tail after compaction = %#v, want sequence 3 after compacted 2", tail)
	}
	if entry := tail.Entries[0]; entry.Sequence != 3 || entry.Request.Command != "INC" {
		t.Fatalf("tail entry after compaction = %#v, want sequence 3 INC", entry)
	}
}

func TestCommandJournalCloseIsIdempotentAndRejectsWork(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}
	if err := journal.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if err := journal.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}

	ht := newTestTrie(t)
	response := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "name", Value: "ivi"})
	if response.OK || response.Message != ErrCommandJournalClosed.Error() {
		t.Fatalf("ExecuteCommand after close = %#v, want closed error", response)
	}
	if ht.Exists("name") {
		t.Fatal("ExecuteCommand after close mutated trie")
	}
	if _, err := journal.Replay(ht, 0); !errors.Is(err, ErrCommandJournalClosed) {
		t.Fatalf("Replay after close error = %v, want ErrCommandJournalClosed", err)
	}
	if _, err := journal.Tail(0, 0); !errors.Is(err, ErrCommandJournalClosed) {
		t.Fatalf("Tail after close error = %v, want ErrCommandJournalClosed", err)
	}
	if err := journal.SaveSnapshot(ht, filepath.Join(t.TempDir(), "snapshot.json")); !errors.Is(err, ErrCommandJournalClosed) {
		t.Fatalf("SaveSnapshot after close error = %v, want ErrCommandJournalClosed", err)
	}
}

func TestCommandJournalRejectsNilReceiverAndTrie(t *testing.T) {
	ht := newTestTrie(t)
	var nilJournal *CommandJournal
	response := nilJournal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "name", Value: "ivi"})
	if response.OK || response.Message != ErrNilCommandJournal.Error() {
		t.Fatalf("ExecuteCommand(nil journal) = %#v, want nil journal error", response)
	}
	if ht.Exists("name") {
		t.Fatal("ExecuteCommand(nil journal) mutated trie")
	}
	if got := nilJournal.Sequence(); got != 0 {
		t.Fatalf("Sequence(nil journal) = %d, want 0", got)
	}
	if _, err := nilJournal.Replay(ht, 0); !errors.Is(err, ErrNilCommandJournal) {
		t.Fatalf("Replay(nil journal) error = %v, want ErrNilCommandJournal", err)
	}
	if _, err := nilJournal.Tail(0, 0); !errors.Is(err, ErrNilCommandJournal) {
		t.Fatalf("Tail(nil journal) error = %v, want ErrNilCommandJournal", err)
	}
	nilSnapshotPath := filepath.Join(t.TempDir(), "nil-journal-snapshot.json")
	if err := nilJournal.SaveSnapshot(ht, nilSnapshotPath); !errors.Is(err, ErrNilCommandJournal) {
		t.Fatalf("SaveSnapshot(nil journal) error = %v, want ErrNilCommandJournal", err)
	}
	if _, err := os.Stat(nilSnapshotPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("SaveSnapshot(nil journal) created path/stat error = %v, want not exist", err)
	}

	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}
	defer journal.Close()

	response = journal.ExecuteCommand(nil, CacheCommandRequest{Command: "SETSTR", Key: "name", Value: "ivi"})
	if response.OK || response.Message != ErrNilHatTrie.Error() {
		t.Fatalf("ExecuteCommand(nil trie) = %#v, want nil trie error", response)
	}
	if _, err := journal.Replay(nil, 0); !errors.Is(err, ErrNilHatTrie) {
		t.Fatalf("Replay(nil trie) error = %v, want ErrNilHatTrie", err)
	}
	nilTrieSnapshotPath := filepath.Join(t.TempDir(), "nil-trie-snapshot.json")
	if err := journal.SaveSnapshot(nil, nilTrieSnapshotPath); !errors.Is(err, ErrNilHatTrie) {
		t.Fatalf("SaveSnapshot(nil trie) error = %v, want ErrNilHatTrie", err)
	}
	if _, err := os.Stat(nilTrieSnapshotPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("SaveSnapshot(nil trie) created path/stat error = %v, want not exist", err)
	}
}

func TestCommandJournalRejectsAppendAfterSequenceExhaustionWithoutMutation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	writeCommandJournalTestEntries(t, path, commandJournalEntry{
		Version:    commandJournalVersion,
		Sequence:   ^uint64(0) - 1,
		Checkpoint: true,
	})
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}
	ht := newTestTrie(t)

	if response := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "last", Value: "ok"}); !response.OK {
		t.Fatalf("ExecuteCommand(final sequence) = %#v, want ok", response)
	}
	if got := journal.Sequence(); got != ^uint64(0) {
		t.Fatalf("Sequence() after final append = %d, want max uint64", got)
	}
	if got := ht.GetString("last"); got != "ok" {
		t.Fatalf("final journaled command stored %q, want ok", got)
	}
	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries() error = %v", err)
	}
	if len(entries) != 2 || entries[0].Sequence != ^uint64(0)-1 || !entries[0].Checkpoint || entries[1].Sequence != ^uint64(0) {
		t.Fatalf("entries after final append = %#v, want checkpoint and max sequence entry", entries)
	}

	response := journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "overflow", Value: "bad"})
	if response.OK || response.Message != ErrCommandJournalSequenceExhausted.Error() {
		t.Fatalf("ExecuteCommand(exhausted) = %#v, want sequence exhausted error", response)
	}
	if ht.Exists("overflow") {
		t.Fatal("ExecuteCommand(exhausted) mutated trie")
	}
	entries, err = readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries(after exhausted) error = %v", err)
	}
	if len(entries) != 2 || entries[0].Sequence != ^uint64(0)-1 || !entries[0].Checkpoint || entries[1].Sequence != ^uint64(0) {
		t.Fatalf("entries after exhausted append = %#v, want checkpoint and original max sequence entry only", entries)
	}
}

func TestOpenCommandJournalAtMaxSequenceReplaysButRejectsAppend(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	writeCommandJournalTestEntries(t, path,
		commandJournalEntry{
			Version:    commandJournalVersion,
			Sequence:   ^uint64(0) - 1,
			Checkpoint: true,
		},
		commandJournalEntry{
			Version:  commandJournalVersion,
			Sequence: ^uint64(0),
			Request:  CacheCommandRequest{Command: "SETSTR", Key: "last", Value: "ok"},
		},
	)

	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal(max sequence) error = %v", err)
	}
	if got := journal.Sequence(); got != ^uint64(0) {
		t.Fatalf("Sequence() after open = %d, want max uint64", got)
	}
	tail, err := journal.Tail(^uint64(0)-1, 0)
	if err != nil {
		t.Fatalf("Tail(max-1) error = %v", err)
	}
	if tail.LastSequence != ^uint64(0) || len(tail.Entries) != 1 || tail.Entries[0].Sequence != ^uint64(0) {
		t.Fatalf("Tail(max-1) = %#v, want max sequence entry", tail)
	}

	replayed := newTestTrie(t)
	if maxSequence, err := journal.Replay(replayed, ^uint64(0)-1); err != nil || maxSequence != ^uint64(0) {
		t.Fatalf("Replay(max sequence) = %d/%v, want max/nil", maxSequence, err)
	}
	if got := replayed.GetString("last"); got != "ok" {
		t.Fatalf("replayed last = %q, want ok", got)
	}
	response := journal.ExecuteCommand(replayed, CacheCommandRequest{Command: "SETSTR", Key: "overflow", Value: "bad"})
	if response.OK || response.Message != ErrCommandJournalSequenceExhausted.Error() {
		t.Fatalf("ExecuteCommand(after max open) = %#v, want sequence exhausted error", response)
	}
	if replayed.Exists("overflow") {
		t.Fatal("ExecuteCommand(after max open) mutated trie")
	}
	entries, err := readCommandJournalEntries(path)
	if err != nil {
		t.Fatalf("readCommandJournalEntries() error = %v", err)
	}
	if len(entries) != 2 || entries[0].Sequence != ^uint64(0)-1 || !entries[0].Checkpoint || entries[1].Sequence != ^uint64(0) {
		t.Fatalf("entries after rejected append = %#v, want checkpoint and original max sequence entry only", entries)
	}
}

func TestCommandJournalIgnoresPartialTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	journal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal() error = %v", err)
	}
	ht := newTestTrie(t)
	_ = journal.ExecuteCommand(ht, CacheCommandRequest{Command: "SETSTR", Key: "name", Value: "ivi"})

	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("OpenFile() error = %v", err)
	}
	if _, err := file.WriteString(`{"version":1`); err != nil {
		file.Close()
		t.Fatalf("WriteString() error = %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	replayed := newTestTrie(t)
	replayJournal, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal(replay) error = %v", err)
	}
	if _, err := replayJournal.Replay(replayed, 0); err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if got := replayed.GetString("name"); got != "ivi" {
		t.Fatalf("replayed name = %q, want ivi", got)
	}

	_ = replayJournal.ExecuteCommand(replayed, CacheCommandRequest{Command: "SETSTR", Key: "city", Value: "Singapore"})
	replayedAgain := newTestTrie(t)
	replayJournalAgain, err := OpenCommandJournal(path)
	if err != nil {
		t.Fatalf("OpenCommandJournal(replay again) error = %v", err)
	}
	if _, err := replayJournalAgain.Replay(replayedAgain, 0); err != nil {
		t.Fatalf("Replay(again) error = %v", err)
	}
	if got := replayedAgain.GetString("city"); got != "Singapore" {
		t.Fatalf("replayed city after partial tail append = %q, want Singapore", got)
	}
}

func TestOpenCommandJournalRejectsUnsupportedVersion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.journal")
	if err := os.WriteFile(path, []byte(`{"version":99,"sequence":1,"request":{"command":"SETSTR","key":"name","value":"ivi"}}`+"\n"), 0o600); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}
	if _, err := OpenCommandJournal(path); err == nil {
		t.Fatal("OpenCommandJournal(unsupported version) error = nil, want error")
	}
}

func BenchmarkCommandJournalCompaction100KLegacy(b *testing.B) {
	benchmarkCommandJournalCompaction100K(b, false)
}

func BenchmarkCommandJournalCompaction100KSegmented(b *testing.B) {
	benchmarkCommandJournalCompaction100K(b, true)
}

func benchmarkCommandJournalCompaction100K(b *testing.B, segmented bool) {
	const entries = 100000
	b.ReportAllocs()
	for iteration := 0; iteration < b.N; iteration++ {
		b.StopTimer()
		path := filepath.Join(b.TempDir(), fmt.Sprintf("commands-%d.journal", iteration))
		file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			b.Fatal(err)
		}
		writer := bufio.NewWriterSize(file, 1<<20)
		for idx := 1; idx <= entries; idx++ {
			if err := writeCommandJournalEntry(writer, commandJournalEntry{
				Version:  commandJournalVersion,
				Sequence: uint64(idx),
				Request:  CacheCommandRequest{Command: "SETSTR", Key: fmt.Sprintf("key:%06d", idx), Value: "value"},
			}, DefaultCommandJournalFormat); err != nil {
				b.Fatal(err)
			}
		}
		if err := writer.Flush(); err != nil {
			b.Fatal(err)
		}
		if err := file.Close(); err != nil {
			b.Fatal(err)
		}
		var journal *CommandJournal
		if segmented {
			journal, err = OpenCommandJournalWithOptions(path, CommandJournalOptions{
				Format:              DefaultCommandJournalFormat,
				GroupCommitMaxBatch: DefaultJournalGroupCommitMaxBatch,
				SegmentMaxBytes:     DefaultCommandJournalSegmentMaxBytes,
				RetainedSegments:    DefaultCommandJournalRetainedSegments,
			})
		} else {
			journal, err = OpenCommandJournal(path)
		}
		if err != nil {
			b.Fatal(err)
		}

		b.StartTimer()
		journal.mu.Lock()
		err = journal.compactLocked(entries)
		journal.mu.Unlock()
		b.StopTimer()
		if err != nil {
			b.Fatal(err)
		}
		if err := journal.Close(); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(entries, "entries/op")
}
