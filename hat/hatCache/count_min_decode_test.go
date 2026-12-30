package hatCache

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"runtime/debug"
	"strconv"
	"testing"

	"hatrie_cache/hat/hatDataStructure"
)

func TestCountMinSketchSnapshotRowParity(t *testing.T) {
	outcome := func(data []byte, width uint64, depth uint8, total uint64) (result string) {
		defer func() {
			if p := recover(); p != nil {
				result = fmt.Sprintf("panic %T %v", p, p)
			}
		}()
		err := validateCountMinSketchCounterTotals(data, width, depth, total)
		return fmt.Sprintf("%T %v", err, err)
	}
	h := sha256.New()
	cases := 0
	for _, width := range []uint64{1, 2, 3, 4, 5, 191, 192, 193, 2048, 8193} {
		for _, depth := range []uint8{1, 4, 64} {
			data := make([]byte, width*uint64(depth)*4)
			var total uint64
			for i := 0; i < len(data); i += 4 {
				column := uint64(i/4) % width
				value := uint32(column*37 + 1)
				binary.LittleEndian.PutUint32(data[i:], value)
				if uint64(i/4) < width {
					total += uint64(value)
				}
			}
			before := bytes.Clone(data)
			for _, count := range []uint64{0, total - 1, total, total + 1, 1 << 32} {
				got := outcome(data, width, depth, count)
				if (got == "<nil> <nil>") != (count == total || count == 1<<32) {
					t.Fatalf("shape %dx%d total %d: %s", width, depth, count, got)
				}
				fmt.Fprintln(h, got)
				cases++
			}
			// Preserve private short-slice behavior, including spare capacity.
			for cut := 1; cut <= 8 && cut <= len(data); cut++ {
				n := len(data) - cut
				for _, raw := range [][]byte{data[:n:n], data[:n]} {
					fmt.Fprintln(h, outcome(raw, width, depth, total))
					cases++
				}
			}
			if !bytes.Equal(data, before) {
				t.Fatal("validation modified counters")
			}
			for i := 0; i < len(data); i += 4 {
				binary.LittleEndian.PutUint32(data[i:], maxCountMinSketchCounter)
			}
			if got := outcome(data, width, depth, width*uint64(maxCountMinSketchCounter)); got != "<nil> <nil>" {
				t.Fatal(got)
			}
			cases++
		}
	}
	t.Logf("cms-row-parity %d %x", cases, h.Sum(nil))
}

func TestCountMinSketchAggregateStateDecode(t *testing.T) {
	for _, tc := range []struct {
		name  string
		width uint64
		depth uint8
	}{
		{"empty", 2048, 4}, {"zero-small", 1, 1}, {"zero", 2048, 4},
		{"zero-wide", 8193, 4}, {"last", 2048, 4}, {"keys20000", 2048, 4},
		{"saturated", 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source, err := NewCountMinSketch(tc.width, tc.depth)
			if err != nil {
				t.Fatal(err)
			}
			switch tc.name {
			case "empty":
			case "keys20000":
				for i := 0; i < 20000; i++ {
					source.Add("aggregate-key-"+strconv.Itoa(i), 1)
				}
			case "saturated":
				source.total = 1 << 32
				source.counters = []uint32{^uint32(0)}
			default:
				source.counters = make([]uint32, tc.width*uint64(tc.depth))
				if tc.name == "last" {
					source.total = 1
					for i := int(tc.width) - 1; i < len(source.counters); i += int(tc.width) {
						source.counters[i] = 1
					}
				}
			}
			original, err := source.MarshalAggregateState()
			if err != nil {
				t.Fatal(err)
			}
			want := source
			if want.total == 0 {
				want.counters = nil
			}
			wire := bytes.Clone(original)
			decode := func() CountMinSketch {
				got, err := NewCountMinSketchFromAggregateState(wire)
				if err != nil {
					t.Fatal(err)
				}
				return got
			}
			first, second := decode(), decode()
			if !reflect.DeepEqual(first, want) {
				t.Fatal("unexpected counter state")
			}
			if os.Getenv("HATRIE_CMS_DECODE_HEAP") == "1" {
				checkCountMinDecodeHeap(t, tc.name, decode, want)
			}
			clear(first.counters)
			if !bytes.Equal(wire, original) {
				t.Fatal("decoder changed wire")
			}
			clear(wire)
			if !reflect.DeepEqual(second, want) {
				t.Fatal("decoded counters share input or another result")
			}
		})
	}
}

func TestCountMinSketchAggregateStateZeroValidation(t *testing.T) {
	for _, raw := range [][]byte{
		{0}, {0, 0, 0, 0}, make([]byte, 12),
		{1, 0, 0, 0, 0, 0, 0, 0}, {0, 0, 0, 0, 0, 0, 0, 1},
	} {
		payload := append([]byte{2, 1, 0}, raw...)
		wire, err := hatDataStructure.MarshalAggregateStateEnvelope(hatDataStructure.AggregateStateKindCountMinSketch, 1, payload)
		if err != nil {
			t.Fatal(err)
		}
		got, err := NewCountMinSketchFromAggregateState(wire)
		if !errors.Is(err, ErrCountMinSketchStateInvalid) || !reflect.DeepEqual(got, CountMinSketch{}) {
			t.Fatalf("invalid counters %x returned %+v, %v", raw, got, err)
		}
	}
}

func checkCountMinDecodeHeap(t *testing.T, name string, decode func() CountMinSketch, want CountMinSketch) {
	if runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("heap comparison requires one P")
	}
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	var results [10]CountMinSketch
	var before, after runtime.MemStats
	var allocs, size uint64
	for sample := range 6 {
		runtime.GC()
		if !reflect.DeepEqual(decode(), want) {
			t.Fatal("warmup changed result")
		}
		runtime.ReadMemStats(&before)
		for i := range results {
			results[i] = decode()
		}
		runtime.ReadMemStats(&after)
		a, s := after.Mallocs-before.Mallocs, after.TotalAlloc-before.TotalAlloc
		if before.NumGC != after.NumGC || sample > 0 && (a != allocs || s != size) {
			t.Fatalf("sample %d: %d allocations, %d bytes, previous %d/%d, GC delta %d",
				sample, a, s, allocs, size, after.NumGC-before.NumGC)
		}
		allocs, size = a, s
		for _, got := range results {
			if !reflect.DeepEqual(got, want) {
				t.Fatal("measured decode changed result")
			}
		}
	}
	t.Logf("cms-decode-heap %s %d %d", name, allocs, size)
}
