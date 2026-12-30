package hatDataStructure

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
)

func TestHyperLogLogAggregateStateMalformedParity(t *testing.T) {
	encode := func(kind string, version uint64, payload []byte) []byte {
		t.Helper()
		wire, err := MarshalAggregateStateEnvelope(kind, version, payload)
		if err != nil {
			t.Fatal(err)
		}
		return wire
	}
	check := func(name string, wire []byte, want error) {
		t.Helper()
		before := bytes.Clone(wire)
		got, err := NewHyperLogLogFromAggregateState(wire)
		// Precision validation creates a fresh error. Other failures use sentinels.
		match := errors.Is(err, want)
		if strings.HasPrefix(name, "precision-") {
			match = err != nil && err.Error() == want.Error()
		}
		if !match {
			t.Fatalf("%s returned %v, want %v", name, err, want)
		}
		if !reflect.DeepEqual(got, HyperLogLog{}) || !bytes.Equal(wire, before) {
			t.Fatalf("%s returned partial state or mutated input", name)
		}
		t.Logf("hll-error %s %T %q", name, err, err.Error())
	}
	const kind = AggregateStateKindHyperLogLog
	valid := append([]byte{4, 1, 1}, make([]byte, 15)...)
	wire := encode(kind, 1, valid)
	for i := range wire {
		check("cut-"+strconv.Itoa(i), wire[:i], ErrAggregateStateEnvelopeWire)
	}
	check("trailing", append(bytes.Clone(wire), 0), ErrAggregateStateEnvelopeWire)
	wire[len(wire)-1] ^= 1
	check("crc", wire, ErrAggregateStateEnvelopeWire)
	check("kind", encode("other", 1, valid), ErrAggregateStateKindMismatch)
	check("version", encode(kind, 2, valid), ErrAggregateStateVersionUnsupported)
	for _, p := range []byte{3, 21, 255} {
		check("precision-"+strconv.Itoa(int(p)), encode(kind, 1, []byte{p, 0}), ValidateHyperLogLogPrecision(p))
	}
	for _, tc := range []struct {
		name    string
		payload []byte
	}{
		{"missing-precision", nil},
		{"missing-count", []byte{4}},
		{"truncated-count", []byte{4, 128}},
		{"overflow-count", append([]byte{4}, bytes.Repeat([]byte{255}, 11)...)},
		{"uninitialized-count", []byte{0, 1}},
		{"uninitialized-register", []byte{0, 0, 0}},
		{"missing-registers", []byte{4, 1}},
		{"short", valid[:len(valid)-1]},
		{"long", append(bytes.Clone(valid), 0)},
		{"rank", append([]byte{4, 1, hyperLogLogMaxRank(4) + 1}, make([]byte, 15)...)},
		{"too-many", append([]byte{4, 1, 1, 1}, make([]byte, 14)...)},
		{"all-zero", append([]byte{4, 1}, make([]byte, 16)...)},
		{"zero-count", append([]byte{4, 0}, valid[2:]...)},
	} {
		check(tc.name, encode(kind, 1, tc.payload), ErrHyperLogLogStateInvalid)
	}
}

func TestHyperLogLogAggregateStateSharedInput(t *testing.T) {
	source, _ := (hllSnapshotCase{precision: 14, state: "populated"}).fixture(t)
	wire, err := source.MarshalAggregateState()
	if err != nil {
		t.Fatal(err)
	}
	original := bytes.Clone(wire)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 32; j++ {
				got, err := NewHyperLogLogFromAggregateState(wire)
				if err != nil || !reflect.DeepEqual(got, source) {
					t.Errorf("shared decode mismatch: %v", err)
					return
				}
				clear(got.registers)
			}
		}()
	}
	wg.Wait()
	if !bytes.Equal(wire, original) {
		t.Fatal("shared input changed")
	}
}

// HLLAggregateBenchmarkState shares the original compact/JSON fixture across test packages.
func HLLAggregateBenchmarkState(t testing.TB) HyperLogLog {
	t.Helper()
	hll, err := NewHyperLogLog(14)
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < 20000; index++ {
		hll.AddJSONString("aggregate-key-" + strconv.Itoa(index))
	}
	return hll
}

func hllDecodeCases() []hllSnapshotCase {
	return append(hllSnapshotCases(), hllSnapshotCase{name: "p14/keys20000", precision: 14, state: "keys20000"})
}

func hllDecodeInput(t testing.TB, tc hllSnapshotCase) (HyperLogLog, []byte, []byte) {
	t.Helper()
	var source HyperLogLog
	if tc.state == "keys20000" {
		source = HLLAggregateBenchmarkState(t)
	} else {
		source, _ = tc.fixture(t)
	}
	canonical, err := source.MarshalAggregateState()
	if err != nil {
		t.Fatal(err)
	}
	original := canonical
	if tc.state == "allocated-zero" {
		// The writer omits these registers, but the reader accepts them.
		payload := append([]byte{tc.precision, 0}, source.registers...)
		original, err = MarshalAggregateStateEnvelope(AggregateStateKindHyperLogLog, hyperLogLogAggregateStateVersion, payload)
		if err != nil {
			t.Fatal(err)
		}
	}
	if source.observations == 0 {
		source = HyperLogLog{precision: tc.precision}
	}
	return source, original, canonical
}

func BenchmarkHyperLogLogPayloadDecode(b *testing.B) {
	for _, tc := range hllDecodeCases() {
		b.Run(tc.name, func(b *testing.B) {
			want, wire, _ := hllDecodeInput(b, tc)
			b.ReportAllocs()
			for b.Loop() {
				got, err := NewHyperLogLogFromAggregateState(wire)
				if err != nil || got.observations != want.observations {
					b.Fatalf("observations %d, error %v", got.observations, err)
				}
			}
		})
	}
}

func TestHyperLogLogAggregateStateOwnership(t *testing.T) {
	for _, tc := range hllDecodeCases() {
		t.Run(tc.name, func(t *testing.T) {
			want, original, canonical := hllDecodeInput(t, tc)
			t.Logf("hll-payload-input %s %d %d %x", tc.name, want.observations, len(original), sha256.Sum256(original))
			wire := bytes.Clone(original)
			decode := func() HyperLogLog {
				hll, err := NewHyperLogLogFromAggregateState(wire)
				if err != nil {
					t.Fatal(err)
				}
				return hll
			}
			first, second := decode(), decode()
			if !reflect.DeepEqual(first, want) || !reflect.DeepEqual(second, want) {
				t.Fatal("unexpected registers, metadata or summary")
			}
			if tc.state != "keys20000" && os.Getenv("HATRIE_HLL_DECODE_HEAP") == "1" {
				var results [10]HyperLogLog
				checkSnapshotHeapBatch(t, "hll-decode", tc.name, decode, want, results[:])
			}
			clear(first.registers)
			if !bytes.Equal(wire, original) {
				t.Fatal("decoded registers alias the input")
			}
			clear(wire)
			encoded, err := second.MarshalAggregateState()
			if err != nil || !bytes.Equal(encoded, canonical) || !reflect.DeepEqual(second, want) {
				t.Fatal("independent result or canonical encoding changed")
			}
		})
	}
}
