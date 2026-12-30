package hatPipeline

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"reflect"
	"slices"
	"testing"
	"time"
)

func TestMU01ConnectorRestoreHistoryOwnership(t *testing.T) {
	ctx := context.Background()
	const id = "orders"
	impl := map[string]Connector{id: benchmarkLifecycleConnector{}}
	for _, count := range []int{0, 1, 2, 7, 15, 31, 32, 35} {
		source, err := NewConnectorRegistry(ConnectorRegistryOptions{HistoryLimit: 32})
		if err != nil {
			t.Fatal(err)
		}
		if err := source.Register(id, impl[id]); err != nil {
			t.Fatal(err)
		}
		step := func(r *ConnectorRegistry, i int) {
			t.Helper()
			op := r.Start
			if i%2 == 1 {
				op = r.Pause
			} else if i > 0 {
				op = r.Resume
			}
			if err := op(ctx, id); err != nil {
				t.Fatal(err)
			}
		}
		for i := 0; i < count; i++ {
			step(source, i)
		}
		wire, err := source.MarshalSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		dst, err := NewConnectorRegistry(ConnectorRegistryOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if err := dst.RestoreSnapshot(wire, impl); err != nil {
			t.Fatal(err)
		}
		clear(wire)
		want := source.Events(id)
		if !reflect.DeepEqual(dst.Events(id), want) {
			t.Fatalf("count=%d: restore changed history", count)
		}
		if got, old := cap(dst.connectors[id].events), cap(append([]ConnectorEvent(nil), want...)); got != old {
			t.Errorf("count=%d: capacity=%d, previous=%d", count, got, old)
		}
		for i := count; i < count+34; i++ {
			step(dst, i)
		}
		got := dst.Events(id)
		if len(got) != 32 {
			t.Fatalf("count=%d: retained %d events", count, len(got))
		}
		for i, event := range got {
			if event.Sequence != uint64(count+3+i) {
				t.Fatalf("count=%d event=%d sequence=%d", count, i, event.Sequence)
			}
		}
	}
}

func TestMU01ConnectorSnapshotEventIDs(t *testing.T) {
	r := newMU01BenchmarkRegistry(t)
	defer r.Close(context.Background())
	wire, err := r.MarshalSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Clone(wire)
	state, err := UnmarshalConnectorRegistrySnapshot(payload)
	if err != nil {
		t.Fatal(err)
	}
	clear(payload)
	if !reflect.DeepEqual(state, r.SnapshotState()) {
		t.Fatal("decoded snapshot differs after clearing input")
	}
	if encoded, err := marshalConnectorRegistrySnapshot(state); err != nil || !bytes.Equal(encoded, wire) {
		t.Fatalf("snapshot did not round trip, err=%v", err)
	}

	// The first connector has a start and a pause. Corrupt only the
	// second event, retaining a valid checksum in each case.
	id := []byte(state.Connectors[0].Status.ID)
	body := wire[:len(wire)-connectorSnapshotChecksumSize]
	at := bytes.LastIndex(body, id)
	if bytes.Count(body, id) != 3 || at < 1 || int(body[at-1]) != len(id) {
		t.Fatal("unexpected event ID fixture")
	}
	for _, fault := range []string{"mismatch", "truncated", "oversize"} {
		bad := bytes.Clone(body)
		switch fault {
		case "mismatch":
			bad[at+len(id)-1] ^= 1
		case "truncated":
			bad = bad[:at+len(id)-1]
		case "oversize":
			bad = binary.AppendUvarint(bad[:at-1], maxConnectorSnapshotIDBytes+1)
		}
		bad = binary.LittleEndian.AppendUint32(bad, crc32.Checksum(bad, connectorSnapshotCRCTable))
		got, err := UnmarshalConnectorRegistrySnapshot(bad)
		if err != ErrConnectorSnapshotInvalid || got.Connectors != nil || got.HistoryLimit != 0 {
			t.Fatalf("%s: got partial result or wrong error %v", fault, err)
		}
	}

	allocs := testing.AllocsPerRun(100, func() {
		got, err := UnmarshalConnectorRegistrySnapshot(wire)
		if err != nil || len(got.Connectors) != 64 || totalConnectorSnapshotEvents(got) != 96 {
			t.Fatalf("decode failed or lost events: %v", err)
		}
	})
	t.Logf("64 connectors, 96 events: %g allocations", allocs)
	// One connector slice, one ID and one history slice per connector.
	if allocs > 129 {
		t.Errorf("decode allocations=%g, want at most 129", allocs)
	}
}

func TestMU01ConnectorSnapshotCanonicalBytes(t *testing.T) {
	at := time.Unix(0, 42).UTC()
	a := ConnectorSnapshot{
		Status: ConnectorStatus{ID: "A", State: ConnectorRunning, Generation: 1, UpdatedAt: at},
		Events: []ConnectorEvent{{ID: "A", Sequence: 1, To: ConnectorRunning, At: at}},
	}
	b := ConnectorSnapshot{Status: ConnectorStatus{ID: "b", UpdatedAt: at}}
	for _, rows := range [][]ConnectorSnapshot{{a, b}, {b, a}} {
		before := slices.Clone(rows)
		payload, err := marshalConnectorRegistrySnapshot(ConnectorRegistrySnapshot{Connectors: rows})
		if err != nil || !reflect.DeepEqual(rows, before) {
			t.Fatalf("rows=%v err=%v", rows, err)
		}
		// Frozen on 87caa0a0a, including the trailing checksum.
		if got := fmt.Sprintf("%x", payload); got != "48435331012002014101015400010101410001540001620000540000c9b82a03" {
			t.Errorf("encoded %s", got)
		}
	}
	for _, rows := range [][]ConnectorSnapshot{{a, a}, {b, a, b}, {a, {}}} {
		payload, err := marshalConnectorRegistrySnapshot(ConnectorRegistrySnapshot{Connectors: rows})
		if payload != nil || err != ErrConnectorSnapshotInvalid {
			t.Fatalf("invalid rows=%v payload=%x err=%v", rows, payload, err)
		}
	}
}

func TestMU01ConnectorRestoreValidationCost(t *testing.T) {
	var state ConnectorRegistrySnapshot
	impl := make(map[string]Connector)
	for i := 0; i < 64; i++ {
		id := fmt.Sprintf("row-%02d", i)
		state.Connectors = append(state.Connectors, ConnectorSnapshot{Status: ConnectorStatus{ID: id}})
		impl[id] = benchmarkLifecycleConnector{}
	}
	wire, err := marshalConnectorRegistrySnapshot(state)
	if err != nil {
		t.Fatal(err)
	}
	body := wire[:len(wire)-connectorSnapshotChecksumSize]
	first := bytes.Index(body, []byte("row-00"))
	last := bytes.Index(body, []byte("row-63"))
	if first < 0 || last < 0 {
		t.Fatal("missing fixture IDs")
	}
	var orderedConstructor, orderedRestore float64
	for _, swap := range []bool{false, true} {
		if swap {
			state.Connectors[0], state.Connectors[63] = state.Connectors[63], state.Connectors[0]
			copy(body[first:], "row-63")
			copy(body[last:], "row-00")
			binary.LittleEndian.PutUint32(wire[len(body):], crc32.Checksum(body, connectorSnapshotCRCTable))
		}
		constructor := testing.AllocsPerRun(50, func() {
			if _, err := NewConnectorRegistryFromSnapshot(state, impl); err != nil {
				t.Fatal(err)
			}
		})
		restore := testing.AllocsPerRun(50, func() {
			var dst ConnectorRegistry
			if err := dst.RestoreSnapshot(wire, impl); err != nil {
				t.Fatal(err)
			}
		})
		t.Logf("swap=%v constructor=%g restore=%g", swap, constructor, restore)
		if !swap {
			orderedConstructor, orderedRestore = constructor, restore
		} else if constructor > orderedConstructor+3 || restore > orderedRestore+3 {
			t.Error("unordered restore should pay for just one ID validation map")
		}
	}
	// A nonadjacent duplicate after an inversion precedes connector mismatch.
	state.Connectors[63] = state.Connectors[0]
	copy(body[last:], "row-63")
	binary.LittleEndian.PutUint32(wire[len(body):], crc32.Checksum(body, connectorSnapshotCRCTable))
	if r, err := NewConnectorRegistryFromSnapshot(state, nil); r != nil || err != ErrConnectorSnapshotInvalid {
		t.Fatalf("constructor accepted duplicate or returned wrong error: %v", err)
	}
	var dst ConnectorRegistry
	if err := dst.RestoreSnapshot(wire, nil); err != ErrConnectorSnapshotInvalid || len(dst.Snapshot()) != 0 {
		t.Fatalf("invalid restore changed state or returned wrong error: %v", err)
	}
}

func TestMU01ConnectorSnapshotIDValidation(t *testing.T) {
	// Start with a valid checkpoint and change only equal-width IDs.
	var state ConnectorRegistrySnapshot
	impl := make(map[string]Connector)
	for _, id := range []string{"id-A", "id-B", "id-C", "id-D"} {
		state.Connectors = append(state.Connectors, ConnectorSnapshot{Status: ConnectorStatus{ID: id}})
		impl[id] = benchmarkLifecycleConnector{}
	}
	wire, err := marshalConnectorRegistrySnapshot(state)
	if err != nil {
		t.Fatal(err)
	}
	for _, ids := range []string{"ABCD", "ABDC", "DCBA", "ABBC", "ABCA", "ACBA", "ADBC", "DBCB"} {
		payload := bytes.Clone(wire)
		body := payload[:len(payload)-connectorSnapshotChecksumSize]
		want := state
		want.Connectors = slices.Clone(state.Connectors)
		var wantErr error
		for i, id := range ids {
			at := bytes.Index(wire, []byte(state.Connectors[i].Status.ID))
			if at < 0 {
				t.Fatal("missing fixture ID")
			}
			body[at+3] = byte(id)
			want.Connectors[i].Status.ID = "id-" + string(id)
			if bytes.IndexByte([]byte(ids[:i]), byte(id)) >= 0 {
				wantErr = ErrConnectorSnapshotInvalid
			}
		}
		binary.LittleEndian.PutUint32(payload[len(body):], crc32.Checksum(body, connectorSnapshotCRCTable))
		got, err := UnmarshalConnectorRegistrySnapshot(payload)
		if err != wantErr {
			t.Fatalf("decode %s: got %v want %v", ids, err, wantErr)
		}
		r, err := NewConnectorRegistryFromSnapshot(want, impl)
		if err != wantErr || (r == nil) != (wantErr != nil) {
			t.Fatalf("restore %s: got %v want %v", ids, err, wantErr)
		}
		if wantErr == nil {
			if len(got.Connectors) != len(ids) || len(r.Snapshot()) != len(ids) {
				t.Fatal("missing connectors")
			}
			for i, row := range got.Connectors {
				if row.Status.ID != want.Connectors[i].Status.ID {
					t.Fatalf("decode reordered %s", ids)
				}
			}
			r.Close(context.Background())
		}
	}
}

func TestMU01ConnectorMarshalHistoryCost(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		max  float64
	}{
		{"empty", 3}, {"sparse", 4}, {"mixed", 22}, {"wrapped", 36}, {"long", 67},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var r *ConnectorRegistry
			if tc.name == "mixed" {
				r = newMU01BenchmarkRegistry(t)
			} else {
				limit := 3
				if tc.name == "long" {
					limit = 8
				}
				other, err := NewConnectorRegistry(ConnectorRegistryOptions{HistoryLimit: limit})
				if err != nil {
					t.Fatal(err)
				}
				r = other
				for i := 0; i < 64; i++ {
					id := fmt.Sprintf("connector-%03d", i)
					if err := r.Register(id, benchmarkLifecycleConnector{}); err != nil {
						t.Fatal(err)
					}
					if tc.name == "empty" || (tc.name == "sparse" && i != 0) {
						continue
					}
					if err := r.Start(ctx, id); err != nil {
						t.Fatal(err)
					}
					if tc.name != "sparse" {
						for j := 0; j < 5; j++ {
							if err := r.Pause(ctx, id); err != nil {
								t.Fatal(err)
							}
							if err := r.Resume(ctx, id); err != nil {
								t.Fatal(err)
							}
						}
					}
				}
			}
			defer r.Close(ctx)
			state := r.SnapshotState()
			want, err := marshalConnectorRegistrySnapshot(state)
			if err != nil {
				t.Fatal(err)
			}
			n := testing.AllocsPerRun(100, func() {
				got, err := r.MarshalSnapshot()
				if err != nil || !bytes.Equal(got, want) {
					t.Fatalf("snapshot mismatch: %v", err)
				}
			})
			if !reflect.DeepEqual(state, r.SnapshotState()) {
				t.Fatal("marshal changed registry or detached snapshot")
			}
			t.Logf("public marshal allocations=%g", n)
			if n > tc.max {
				t.Errorf("want at most %g allocations", tc.max)
			}
		})
	}
}

func TestMU01ConnectorSnapshotMarshalAllocations(t *testing.T) {
	r := newMU01BenchmarkRegistry(t)
	defer r.Close(context.Background())
	state := r.SnapshotState()
	want, err := r.MarshalSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	for _, shuffled := range []bool{false, true} {
		if shuffled {
			slices.Reverse(state.Connectors)
		}
		before := r.SnapshotState()
		if shuffled {
			slices.Reverse(before.Connectors)
		}
		n := testing.AllocsPerRun(100, func() {
			got, err := marshalConnectorRegistrySnapshot(state)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("wire mismatch, err=%v", err)
			}
		})
		if !reflect.DeepEqual(state, before) {
			t.Fatal("encoder mutated caller state")
		}
		t.Logf("shuffled=%v allocations=%g", shuffled, n)
		if (!shuffled && n > 1) || (shuffled && n > 8) {
			t.Errorf("shuffled=%v allocations=%g", shuffled, n)
		}
		allocs := testing.AllocsPerRun(100, func() {
			if err := validateConnectorRegistrySnapshot(state); err != nil {
				t.Fatal(err)
			}
		})
		t.Logf("shuffled=%v validation allocations=%g", shuffled, allocs)
		if (!shuffled && allocs != 0) || allocs > 3 {
			t.Errorf("shuffled=%v validation allocations=%g", shuffled, allocs)
		}
	}
}

func TestMU01ConnectorRegistrySnapshotRoundTrip(t *testing.T) {
	sourceConnector := &lifecycleTestConnector{}
	source, err := NewConnectorRegistry(ConnectorRegistryOptions{HistoryLimit: 3})
	if err != nil {
		t.Fatalf("NewConnectorRegistry() error = %v", err)
	}
	if err := source.Register("orders", sourceConnector); err != nil {
		t.Fatalf("Register() error = %v", err)
	}
	ctx := context.Background()
	for _, operation := range []func(context.Context, string) error{
		source.Start,
		source.Pause,
		source.Resume,
		source.Pause,
		source.Resume,
	} {
		if err := operation(ctx, "orders"); err != nil {
			t.Fatalf("lifecycle operation error = %v", err)
		}
	}

	wantStatus, ok := source.Status("orders")
	if !ok {
		t.Fatal("source status is missing")
	}
	wantEvents := source.Events("orders")
	payload, err := source.MarshalSnapshot()
	if err != nil {
		t.Fatalf("MarshalSnapshot() error = %v", err)
	}
	if len(payload) == 0 {
		t.Fatal("MarshalSnapshot() returned empty payload")
	}
	secondPayload, err := source.MarshalSnapshot()
	if err != nil {
		t.Fatalf("second MarshalSnapshot() error = %v", err)
	}
	if !bytes.Equal(payload, secondPayload) {
		t.Fatal("MarshalSnapshot() is not deterministic")
	}
	jsonPayload, err := json.Marshal(source.SnapshotState())
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}
	t.Logf("snapshot wire bytes: binary=%d json=%d", len(payload), len(jsonPayload))

	snapshot, err := UnmarshalConnectorRegistrySnapshot(payload)
	if err != nil {
		t.Fatalf("UnmarshalConnectorRegistrySnapshot() error = %v", err)
	}
	if snapshot.HistoryLimit != 3 || len(snapshot.Connectors) != 1 {
		t.Fatalf("decoded snapshot = %#v", snapshot)
	}

	restoredConnector := &lifecycleTestConnector{}
	restored, err := NewConnectorRegistryFromSnapshot(snapshot, map[string]Connector{
		"orders": restoredConnector,
	})
	if err != nil {
		t.Fatalf("NewConnectorRegistryFromSnapshot() error = %v", err)
	}
	gotStatus, ok := restored.Status("orders")
	if !ok {
		t.Fatal("restored status is missing")
	}
	if !reflect.DeepEqual(gotStatus, wantStatus) {
		t.Fatalf("restored status = %#v, want %#v", gotStatus, wantStatus)
	}
	if gotEvents := restored.Events("orders"); !reflect.DeepEqual(gotEvents, wantEvents) {
		t.Fatalf("restored events = %#v, want %#v", gotEvents, wantEvents)
	}
	if calls := restoredConnector.callNames(); len(calls) != 0 {
		t.Fatalf("restore invoked connector callbacks: %v", calls)
	}

	snapshot.Connectors[0].Events[0].Error = "mutated"
	if restored.Events("orders")[0].Error == "mutated" {
		t.Fatal("restored events share decoded snapshot storage")
	}
	if err := restored.Pause(context.Background(), "orders"); err != nil {
		t.Fatalf("Pause(after restore) error = %v", err)
	}
	if err := restored.Resume(context.Background(), "orders"); err != nil {
		t.Fatalf("Resume(after restore) error = %v", err)
	}
	if events := restored.Events("orders"); len(events) != 3 || events[2].To != ConnectorRunning {
		t.Fatalf("post-restore event ring = %#v", events)
	}
}

func TestMU01ConnectorRegistrySnapshotRejectsInvalidInputWithoutMutation(t *testing.T) {
	source, err := NewConnectorRegistry(ConnectorRegistryOptions{})
	if err != nil {
		t.Fatalf("NewConnectorRegistry() error = %v", err)
	}
	if err := source.Register("orders", &lifecycleTestConnector{}); err != nil {
		t.Fatalf("Register() error = %v", err)
	}
	if err := source.Start(context.Background(), "orders"); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	payload, err := source.MarshalSnapshot()
	if err != nil {
		t.Fatalf("MarshalSnapshot() error = %v", err)
	}

	truncated := payload[:len(payload)-1]
	if _, err := UnmarshalConnectorRegistrySnapshot(truncated); !errors.Is(err, ErrConnectorSnapshotInvalid) {
		t.Fatalf("truncated snapshot error = %v, want %v", err, ErrConnectorSnapshotInvalid)
	}
	corrupted := append([]byte(nil), payload...)
	corrupted[len(corrupted)/2] ^= 1
	if _, err := UnmarshalConnectorRegistrySnapshot(corrupted); !errors.Is(err, ErrConnectorSnapshotInvalid) {
		t.Fatalf("corrupted snapshot error = %v, want %v", err, ErrConnectorSnapshotInvalid)
	}

	clean, err := NewConnectorRegistry(ConnectorRegistryOptions{})
	if err != nil {
		t.Fatalf("NewConnectorRegistry(clean) error = %v", err)
	}
	if err := clean.RestoreSnapshot(payload, nil); !errors.Is(err, ErrConnectorSnapshotConnectorMismatch) {
		t.Fatalf("missing connector error = %v, want %v", err, ErrConnectorSnapshotConnectorMismatch)
	}
	if statuses := clean.Snapshot(); len(statuses) != 0 {
		t.Fatalf("clean registry changed after rejected restore: %#v", statuses)
	}

	occupied, err := NewConnectorRegistry(ConnectorRegistryOptions{})
	if err != nil {
		t.Fatalf("NewConnectorRegistry(occupied) error = %v", err)
	}
	if err := occupied.Register("existing", &lifecycleTestConnector{}); err != nil {
		t.Fatalf("Register(existing) error = %v", err)
	}
	if err := occupied.RestoreSnapshot(payload, map[string]Connector{
		"orders": &lifecycleTestConnector{},
	}); !errors.Is(err, ErrConnectorSnapshotNotEmpty) {
		t.Fatalf("occupied restore error = %v, want %v", err, ErrConnectorSnapshotNotEmpty)
	}
	if statuses := occupied.Snapshot(); len(statuses) != 1 || statuses[0].ID != "existing" {
		t.Fatalf("occupied registry changed after rejected restore: %#v", statuses)
	}

	invalid := ConnectorRegistrySnapshot{
		HistoryLimit: 1,
		Connectors: []ConnectorSnapshot{
			{Status: ConnectorStatus{ID: "duplicate", State: ConnectorCreated}},
			{Status: ConnectorStatus{ID: "duplicate", State: ConnectorCreated}},
		},
	}
	if _, err := NewConnectorRegistryFromSnapshot(invalid, map[string]Connector{
		"duplicate": &lifecycleTestConnector{},
	}); !errors.Is(err, ErrConnectorSnapshotInvalid) {
		t.Fatalf("duplicate snapshot error = %v, want %v", err, ErrConnectorSnapshotInvalid)
	}
}
