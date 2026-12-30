package hatDataStructure

import (
	"encoding/base64"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
)

func TestHyperLogLogSnapshotWire(t *testing.T) {
	if got := (HyperLogLog{}).Snapshot(); got != (HyperLogLogSnapshot{}) {
		t.Fatal("zero value changed")
	}
	for p := MinHyperLogLogPrecision; p <= MaxHyperLogLogPrecision; p++ {
		for _, state := range []string{"lazy", "allocated-zero", "populated"} {
			t.Run(fmt.Sprintf("p%d/%s", p, state), func(t *testing.T) {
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
				raw := slices.Clone(hll.registers)
				var encoded strings.Builder
				stream := base64.NewEncoder(base64.StdEncoding, &encoded)
				if _, err := stream.Write(raw); err != nil {
					t.Fatal(err)
				}
				if err := stream.Close(); err != nil {
					t.Fatal(err)
				}
				want := HyperLogLogSnapshot{Precision: p, Observations: hll.observations, Registers: encoded.String()}
				got := hll.Snapshot()
				if got != want || !slices.Equal(raw, hll.registers) || (hll.registers == nil) != (state == "lazy") {
					t.Fatal("snapshot bytes, metadata or source registers changed")
				}
				if os.Getenv("HATRIE_HLL_SNAPSHOT_HEAP") == "1" {
					var results [10]HyperLogLogSnapshot
					checkSnapshotHeapBatch(t, "hll", fmt.Sprintf("p%d/%s", p, state), hll.Snapshot, want, results[:])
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
				if state == "allocated-zero" {
					raw = nil
				}
				if restored.precision != p || restored.observations != want.Observations || !slices.Equal(restored.registers, raw) {
					t.Fatal("restored state differs")
				}
			})
		}
	}
}
