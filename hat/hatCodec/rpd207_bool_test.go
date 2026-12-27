package hatCodec

import (
	"bytes"
	"encoding/binary"
	"slices"
	"testing"
)

func checkBoolPacking(t *testing.T, values []bool) {
	t.Helper()
	before := slices.Clone(values)
	want := binary.AppendUvarint([]byte("HCB1\x01"), uint64(len(values)))
	for i, value := range values {
		if i%8 == 0 {
			want = append(want, 0)
		}
		if value {
			want[len(want)-1] |= 1 << (i % 8)
		}
	}
	got := EncodeBoolBitmap(values)
	if !bytes.Equal(got, want) || cap(got) != 15+(len(values)+7)/8 || !slices.Equal(values, before) {
		t.Fatalf("frame, capacity or input mismatch at length %d", len(values))
	}
	decoded, err := DecodeBoolBitmap(got, nil)
	if err != nil || !slices.Equal(decoded, before) {
		t.Fatalf("round trip at length %d: %v", len(values), err)
	}
}

func TestBoolBitmapGroupEdges(t *testing.T) {
	checkBoolPacking(t, nil)
	for mask := range 256 {
		var values [23]bool
		for i := range values {
			values[i] = mask&(1<<(i%8)) != 0
			if i >= 8 && i < 16 {
				values[i] = !values[i]
			}
		}
		for n := 0; n <= len(values); n++ {
			checkBoolPacking(t, values[:n])
		}
	}
	for _, n := range []int{127, 128, 129, 16383, 16384, 16385} {
		values := make([]bool, n)
		values[n-1] = true
		checkBoolPacking(t, values)
	}
}

func boolPackingCases() []struct {
	name   string
	values []bool
} {
	dense := make([]bool, 4096)
	mixed := make([]bool, 4103)
	for i := range dense {
		dense[i] = true
	}
	state := uint32(123)
	for i := range mixed {
		state = 1664525*state + 1013904223
		mixed[i] = state>>31 != 0
	}
	return []struct {
		name   string
		values []bool
	}{
		{"fifth", benchmarkBoolBitmapValues()},
		{"mixed", mixed},
		{"dense", dense},
		{"zero", make([]bool, 4096)},
		{"byte", mixed[:8]},
		{"tail", mixed[:7]},
		{"empty", nil},
	}
}

func TestBoolBitmapGroups(t *testing.T) {
	for _, tc := range boolPackingCases() {
		t.Run(tc.name, func(t *testing.T) {
			checkBoolPacking(t, tc.values)
			n := testing.AllocsPerRun(5, func() {
				boolBitmapBenchmarkSink = EncodeBoolBitmap(tc.values)
			})
			t.Logf("bool %s allocs=%v", tc.name, n)
		})
	}
}

func BenchmarkRPD207Bool(b *testing.B) {
	for _, tc := range boolPackingCases() {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				boolBitmapBenchmarkSink = EncodeBoolBitmap(tc.values)
			}
		})
	}
}
