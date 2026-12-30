package hatDataStructure

import (
	"bytes"
	"os"
	"reflect"
	"testing"
)

func TestHyperLogLogAggregateStateOwnership(t *testing.T) {
	for _, tc := range hllSnapshotCases() {
		t.Run(tc.name, func(t *testing.T) {
			source, _ := tc.fixture(t)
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
			want := source
			if tc.state != "populated" {
				want = HyperLogLog{precision: tc.precision}
			}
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
			if os.Getenv("HATRIE_HLL_DECODE_HEAP") == "1" {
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
