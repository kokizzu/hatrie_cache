package hatDataStructure

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"strconv"
	"testing"
)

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

func TestTDigestAggregateStateDecodeOwnership(t *testing.T) {
	for _, n := range []int{0, 1, 4096, 16384} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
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
			original := bytes.Clone(wire)
			decode := func() TDigest {
				d, err := NewTDigestFromAggregateState(wire)
				if err != nil {
					t.Fatal(err)
				}
				return d
			}
			first, second := decode(), decode()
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
