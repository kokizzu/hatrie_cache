package hatDataStructure

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"strconv"
	"sync"
	"testing"
)

func TestTDigestAggregateStateMalformedParity(t *testing.T) {
	d, err := NewTDigestFromSnapshot(TDigestSnapshot{
		Compression: 100,
		Count:       2,
		Centroids:   []TDigestCentroid{{Mean: 1, Count: 1}, {Mean: 2, Count: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	before, err := d.MarshalAggregateState()
	if err != nil {
		t.Fatal(err)
	}
	env, err := UnmarshalAggregateStateEnvelope(before)
	if err != nil || len(env.Payload) != tdigestAggregateStateHeader+2*tdigestAggregateStateCentroid {
		t.Fatalf("expected two centroids: %v", err)
	}
	check := func(name string, wire []byte, want error) {
		t.Helper()
		original := bytes.Clone(wire)
		got, err := NewTDigestFromAggregateState(wire)
		if !errors.Is(err, want) || got.centroids != nil || got.count != 0 || got.compression != 0 {
			t.Fatalf("%s returned %+v, %v", name, got, err)
		}
		if mergeErr := d.MergeAggregateState(wire); !errors.Is(mergeErr, want) || mergeErr.Error() != err.Error() {
			t.Fatalf("%s merge returned %v, decode returned %v", name, mergeErr, err)
		}
		after, marshalErr := d.MarshalAggregateState()
		if marshalErr != nil || !bytes.Equal(before, after) || !bytes.Equal(original, wire) {
			t.Fatalf("%s changed receiver or input", name)
		}
		t.Logf("tdigest-error %s %q", name, err.Error())
	}
	for i := range before {
		check("cut-"+strconv.Itoa(i), before[:i], ErrAggregateStateEnvelopeWire)
	}
	corrupt := bytes.Clone(before)
	corrupt[len(corrupt)-1] ^= 1
	check("crc", corrupt, ErrAggregateStateEnvelopeWire)
	check("trailing", append(bytes.Clone(before), 0), ErrAggregateStateEnvelopeWire)
	for _, tc := range []struct {
		name string
		want error
		edit func(*AggregateStateEnvelope)
	}{
		{"kind", ErrAggregateStateKindMismatch, func(e *AggregateStateEnvelope) { e.Kind = "other" }},
		{"version", ErrAggregateStateVersionUnsupported, func(e *AggregateStateEnvelope) { e.Version++ }},
		{"short", ErrAggregateStateEnvelopeWire, func(e *AggregateStateEnvelope) { e.Payload = e.Payload[:15] }},
		{"partial", ErrAggregateStateEnvelopeWire, func(e *AggregateStateEnvelope) { e.Payload = e.Payload[:47] }},
		{"length", ErrAggregateStateEnvelopeWire, func(e *AggregateStateEnvelope) { binary.LittleEndian.PutUint32(e.Payload[12:], math.MaxUint32) }},
		{"compression", ErrAggregateStateEnvelopeInvalid, func(e *AggregateStateEnvelope) { clear(e.Payload[:4]) }},
		{"empty", ErrAggregateStateEnvelopeInvalid, func(e *AggregateStateEnvelope) { clear(e.Payload[4:12]) }},
		{"total", ErrAggregateStateEnvelopeInvalid, func(e *AggregateStateEnvelope) { e.Payload[4]++ }},
		{"zero", ErrAggregateStateEnvelopeInvalid, func(e *AggregateStateEnvelope) { clear(e.Payload[24:32]) }},
		{"order", ErrAggregateStateEnvelopeInvalid, func(e *AggregateStateEnvelope) { clear(e.Payload[32:40]) }},
		{"overflow", ErrAggregateStateEnvelopeInvalid, func(e *AggregateStateEnvelope) { binary.LittleEndian.PutUint64(e.Payload[24:], math.MaxUint64) }},
		{"infinity", ErrAggregateStateEnvelopeInvalid, func(e *AggregateStateEnvelope) {
			binary.LittleEndian.PutUint64(e.Payload[32:], math.Float64bits(math.Inf(1)))
		}},
	} {
		bad := env
		bad.Payload = bytes.Clone(env.Payload)
		tc.edit(&bad)
		wire, err := bad.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		check(tc.name, wire, tc.want)
	}
}

func TestTDigestAggregateStateSharedInput(t *testing.T) {
	d, err := NewTDigest(100)
	if err != nil {
		t.Fatal(err)
	}
	d.Add(1, 2, 3)
	wire, err := d.MarshalAggregateState()
	if err != nil {
		t.Fatal(err)
	}
	original := bytes.Clone(wire)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 64; j++ {
				got, err := NewTDigestFromAggregateState(wire)
				if err != nil || len(got.centroids) == 0 {
					t.Errorf("shared decode failed: %v", err)
					return
				}
				encoded, err := got.MarshalAggregateState()
				if err != nil || !bytes.Equal(original, encoded) {
					t.Errorf("shared round trip failed: %v", err)
					return
				}
				got.centroids[0].Count = 0
			}
		}()
	}
	wg.Wait()
	if !bytes.Equal(original, wire) {
		t.Fatal("shared input changed")
	}
}

func TestAggregateStateEnvelopeDetachedPayload(t *testing.T) {
	for _, n := range []int{0, 1, 127, 128, 16384} {
		payload := bytes.Repeat([]byte{42}, n)
		wire, err := MarshalAggregateStateEnvelope("future.aggregate", 7, payload)
		if err != nil {
			t.Fatal(err)
		}
		original := bytes.Clone(wire)
		first, err := UnmarshalAggregateStateEnvelope(wire)
		if err != nil {
			t.Fatal(err)
		}
		second, err := UnmarshalAggregateStateEnvelope(wire)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 && first.Payload != nil {
			t.Fatal("empty payload must remain nil")
		}
		clear(first.Payload)
		if !bytes.Equal(wire, original) {
			t.Fatalf("decoded payload aliases %d-byte input payload", n)
		}
		clear(wire)
		if !bytes.Equal(second.Payload, payload) {
			t.Fatalf("second payload changed for length %d", n)
		}
	}
}

func tdigestDecodeWire(t testing.TB, n int) []byte {
	t.Helper()
	digest, err := NewTDigest(100)
	if err != nil {
		t.Fatal(err)
	}
	values := make([]float64, n)
	for i := range values {
		values[i] = float64((i*37)%10000) + float64(i%11)/11
	}
	if n > 0 {
		digest.AddValidBatch(values)
	}
	wire, err := digest.MarshalAggregateState()
	if err != nil {
		t.Fatal(err)
	}
	return wire
}

func BenchmarkTDigestPayloadDecode(b *testing.B) {
	for _, n := range []int{0, 1, 4096, 16384} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			wire := tdigestDecodeWire(b, n)
			b.ReportAllocs()
			for b.Loop() {
				d, err := NewTDigestFromAggregateState(wire)
				if err != nil || d.count != uint64(n) {
					b.Fatalf("decode count %d, error %v", d.count, err)
				}
			}
		})
	}
}

func TestTDigestAggregateStateDecodeOwnership(t *testing.T) {
	for _, n := range []int{0, 1, 4096, 16384} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			wire := tdigestDecodeWire(t, n)
			original := bytes.Clone(wire)
			decode := func() TDigest {
				d, err := NewTDigestFromAggregateState(wire)
				if err != nil {
					t.Fatal(err)
				}
				return d
			}
			first, second := decode(), decode()
			t.Logf("tdigest-input %d %d %d %x", n, len(first.centroids), len(wire), sha256.Sum256(wire))
			if first.centroids == nil || cap(first.centroids) != len(first.centroids) || first.count != uint64(n) {
				t.Fatal("unexpected decoded shape")
			}
			snapshot := first.Snapshot()
			restored, err := NewTDigestFromSnapshot(snapshot)
			if err != nil {
				t.Fatal(err)
			}
			if os.Getenv("HATRIE_TDIGEST_DECODE_HEAP") == "1" {
				checkSnapshotHeap(t, "tdigest-decode", strconv.Itoa(n), decode, restored)
			}
			if len(snapshot.Centroids) > 0 {
				snapshot.Centroids[0].Mean = math.NaN()
				first.centroids[0].Count = 0
			}
			if !bytes.Equal(wire, original) {
				t.Fatal("decoder or digest mutation changed the input")
			}
			clear(wire)
			for _, d := range []TDigest{restored, second} {
				got, err := d.MarshalAggregateState()
				if err != nil || !bytes.Equal(got, original) {
					t.Fatalf("round trip or independent ownership failed: %v", err)
				}
			}
		})
	}
}

func TestTDigestAggregateStateInvalidCentroid(t *testing.T) {
	digest, err := NewTDigest(100)
	if err != nil {
		t.Fatal(err)
	}
	digest.Add(42)
	before, err := digest.MarshalAggregateState()
	if err != nil {
		t.Fatal(err)
	}
	envelope, err := UnmarshalAggregateStateEnvelope(before)
	if err != nil {
		t.Fatal(err)
	}
	// Recompute the envelope checksum so semantic validation is reached.
	binary.LittleEndian.PutUint64(envelope.Payload[tdigestAggregateStateHeader:], math.Float64bits(math.NaN()))
	invalid, err := envelope.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	got, err := NewTDigestFromAggregateState(invalid)
	if !errors.Is(err, ErrAggregateStateEnvelopeInvalid) || got.centroids != nil || got.count != 0 || got.compression != 0 {
		t.Fatalf("invalid digest returned %+v, %v", got, err)
	}
	if err := digest.MergeAggregateState(invalid); !errors.Is(err, ErrAggregateStateEnvelopeInvalid) {
		t.Fatalf("invalid merge returned %v", err)
	}
	after, err := digest.MarshalAggregateState()
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("failed merge changed the receiver")
	}
}
