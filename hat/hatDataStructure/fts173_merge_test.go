package hatDataStructure

import (
	"slices"
	"testing"
)

func TestFTS173Ranks(t *testing.T) {
	for p := MinHyperLogLogPrecision; p <= MaxHyperLogLogPrecision; p++ {
		h, _ := NewHyperLogLog(p)
		h.registers = make([]byte, 1<<p)
		maxRank := hyperLogLogMaxRank(p)
		for i := range h.registers {
			if i%3 != 0 {
				h.registers[i] = maxRank
				h.observations++
			}
		}
		if !h.validMergeState() {
			t.Fatalf("precision %d rejected maximum ranks", p)
		}
		h.observations--
		if h.validMergeState() {
			t.Fatalf("precision %d accepted insufficient observations", p)
		}
		h.observations++
		h.registers[len(h.registers)-1] = maxRank + 1
		if h.validMergeState() {
			t.Fatalf("precision %d accepted invalid tail", p)
		}
	}
	h, _ := NewHyperLogLog(4)
	h.registers = make([]byte, 16)
	h.observations = 1
	for i := range h.registers {
		for rank := range 256 {
			h.registers[i] = byte(rank)
			if h.validMergeState() != (rank > 0 && rank <= 61) {
				t.Fatalf("offset %d rank %d", i, rank)
			}
		}
		h.registers[i] = 0
	}
}

func fts173Inputs(name string) (HyperLogLog, HyperLogLog) {
	p := uint8(14)
	switch name {
	case "tiny":
		p = 4
	case "large":
		p = 18
	}
	dst, _ := NewHyperLogLog(p)
	src, _ := NewHyperLogLog(p)
	if name == "empty" {
		return dst, src
	}
	src.registers = make([]byte, 1<<p)
	for i := range src.registers {
		if name != "sparse" || i%127 == 0 {
			src.registers[i] = byte(i%17 + 1)
			src.observations++
		}
	}
	src.rebuildSummary()
	if name != "adopt" {
		dst = src
		dst.registers = slices.Clone(src.registers)
	}
	switch name {
	case "first":
		src.registers[0] = 255
	case "last":
		src.registers[len(src.registers)-1] = 255
	}
	return dst, src
}

var fts173Cells = []string{"dense", "sparse", "large", "tiny", "adopt", "empty", "first", "last"}

func TestFTS173Merge(t *testing.T) {
	for _, name := range fts173Cells {
		t.Run(name, func(t *testing.T) {
			dst, src := fts173Inputs(name)
			before, source := dst.Snapshot(), src.Snapshot()
			want := source
			want.Observations += dst.observations
			var wantErr error
			if name == "first" || name == "last" {
				want, wantErr = before, ErrHyperLogLogStateInvalid
			}
			err := dst.Merge(src)
			if err != wantErr || dst.Snapshot() != want || src.Snapshot() != source {
				t.Fatalf("merge state mismatch, error %v", err)
			}
		})
	}
}

func BenchmarkFTS173Merge(b *testing.B) {
	for _, name := range fts173Cells {
		b.Run(name, func(b *testing.B) {
			dst, src := fts173Inputs(name)
			var wantErr error
			if name == "first" || name == "last" {
				wantErr = ErrHyperLogLogStateInvalid
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				target := dst
				if err := target.Merge(src); err != wantErr {
					b.Fatal(err)
				}
				benchmarkHyperLogLogMergeSink = target.observations
			}
		})
	}
}
