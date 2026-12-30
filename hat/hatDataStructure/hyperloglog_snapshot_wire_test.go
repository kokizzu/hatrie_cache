package hatDataStructure

import (
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
)

func TestHyperLogLogSnapshotBenchmarkInputs(t *testing.T) {
	cases := hllSnapshotCases()
	if len(cases) != 51 {
		t.Fatalf("got %d cases, want 51", len(cases))
	}
	for i, tc := range cases {
		name := fmt.Sprintf("p%d/%s", 4+i/3, []string{"lazy", "allocated-zero", "populated"}[i%3])
		if tc.name != name {
			t.Fatalf("case %d got %s, want %s", i, tc.name, name)
		}
		hll, want := tc.fixture(t)
		raw := slices.Clone(hll.registers)
		var got HyperLogLogSnapshot
		for j := range 7 {
			got = hll.Snapshot()
			if got != want || !slices.Equal(raw, hll.registers) {
				t.Fatalf("%s snapshot %d changed input or output", name, j)
			}
		}
		t.Logf("hll-input %s 7 %d %d %x %x", name, got.Precision, got.Observations,
			sha256.Sum256(raw), sha256.Sum256([]byte(got.Registers)))
	}
}

type hllSnapshotCase struct {
	name      string
	precision uint8
	state     string
}

func hllSnapshotCases() []hllSnapshotCase {
	var cases []hllSnapshotCase
	for p := MinHyperLogLogPrecision; p <= MaxHyperLogLogPrecision; p++ {
		for _, state := range []string{"lazy", "allocated-zero", "populated"} {
			cases = append(cases, hllSnapshotCase{fmt.Sprintf("p%d/%s", p, state), p, state})
		}
	}
	return cases
}

func (tc hllSnapshotCase) fixture(t testing.TB) (HyperLogLog, HyperLogLogSnapshot) {
	t.Helper()
	p, state := tc.precision, tc.state
	hll, err := NewHyperLogLog(p)
	if err != nil {
		t.Fatal(err)
	}
	if state != "lazy" {
		hll.registers = make([]byte, 1<<p)
	}
	if state == "populated" {
		for i := range hll.registers {
			hll.registers[i] = byte(i % (int(hyperLogLogMaxRank(p)) + 1))
		}
		hll.registers[len(hll.registers)-1] = hyperLogLogMaxRank(p)
		hll.observations = ^uint64(0)
		hll.rebuildSummary()
	}
	raw := hll.registers
	var encoded strings.Builder
	stream := base64.NewEncoder(base64.StdEncoding, &encoded)
	if _, err := stream.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	want := HyperLogLogSnapshot{Precision: p, Observations: hll.observations, Registers: encoded.String()}
	return hll, want
}

func BenchmarkHyperLogLogSnapshot(b *testing.B) {
	for _, tc := range hllSnapshotCases() {
		b.Run(tc.name, func(b *testing.B) {
			hll, want := tc.fixture(b)
			if hll.Snapshot() != want {
				b.Fatal("warmup mismatch")
			}
			b.ReportAllocs()
			var got HyperLogLogSnapshot
			for b.Loop() {
				got = hll.Snapshot()
			}
			if got != want {
				b.Fatal("snapshot mismatch")
			}
		})
	}
}

func TestHyperLogLogSnapshotWire(t *testing.T) {
	if got := (HyperLogLog{}).Snapshot(); got != (HyperLogLogSnapshot{}) {
		t.Fatal("zero value changed")
	}
	for _, tc := range hllSnapshotCases() {
		t.Run(tc.name, func(t *testing.T) {
			hll, want := tc.fixture(t)
			raw := slices.Clone(hll.registers)
			got := hll.Snapshot()
			if got != want || !slices.Equal(raw, hll.registers) || (hll.registers == nil) != (tc.state == "lazy") {
				t.Fatal("snapshot bytes, metadata or source registers changed")
			}
			if os.Getenv("HATRIE_HLL_SNAPSHOT_HEAP") == "1" {
				var results [10]HyperLogLogSnapshot
				checkSnapshotHeapBatch(t, "hll", tc.name, hll.Snapshot, want, results[:])
			}
			if len(hll.registers) > 0 {
				hll.registers[0] ^= 1
			}
			if got != want {
				t.Fatal("snapshot aliases source registers")
			}
			restored, err := NewHyperLogLogFromSnapshot(got)
			if err != nil {
				t.Fatal(err)
			}
			// Restore normalizes explicitly allocated zero registers to lazy storage.
			if tc.state == "allocated-zero" {
				raw = nil
			}
			if restored.precision != tc.precision || restored.observations != want.Observations || !slices.Equal(restored.registers, raw) {
				t.Fatal("restored state differs")
			}
		})
	}
}
