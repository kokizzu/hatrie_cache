package hatSql

import (
	"bytes"
	"encoding/json"
	"math/bits"
	"os"
	"strconv"
	"testing"
)

func TestSQLBitmapJSONParity(t *testing.T) {
	for _, name := range bitmapJSONCases {
		t.Run(name, func(t *testing.T) {
			bitmap := bitmapJSONFixture(name)
			want, err := json.Marshal(bitmap.Values())
			if err != nil {
				t.Fatal(err)
			}
			first, err := bitmap.MarshalJSON()
			if err != nil || !bytes.Equal(first, want) {
				t.Fatalf("direct encoding differs for %d members: %v", bitmap.Count(), err)
			}
			first[0] = '!'
			second, err := bitmap.MarshalJSON()
			if err != nil || !bytes.Equal(second, want) || first[0] != '!' {
				t.Fatal("result buffers must be independent")
			}
			got, err := json.Marshal(Row{"bitmap": bitmap})
			if err != nil || string(got) != `{"bitmap":`+string(want)+"}" {
				t.Fatalf("row encoding differs: %v", err)
			}
			candidate := bitmapJSONVisitor(bitmap)
			if !bytes.Equal(candidate, want) || cap(candidate) != len(want) {
				t.Fatal("visitor output differs")
			}
			candidate[0] = '!'
			if !bytes.Equal(bitmapJSONVisitor(bitmap), want) || candidate[0] != '!' {
				t.Fatal("visitor output aliases a previous buffer")
			}
			got, err = json.Marshal(Row{"bitmap": bitmapJSONVisitor(bitmap)})
			if err != nil || string(got) != `{"bitmap":`+string(want)+"}" {
				t.Fatalf("visitor row encoding differs: %v", err)
			}
		})
	}
}

var bitmapJSONCases = []string{"empty", "single", "boundaries", "sparse", "dense", "mixed"}

func bitmapJSONFixture(name string) SQLBitmap {
	var bitmap SQLBitmap
	switch name {
	case "empty":
	case "single":
		bitmap.Add(0)
	case "boundaries":
		bitmap.Add(4294967295, 65536, 65535, 64, 63, 0, 0, 9, 10, 99, 100, 1000000000)
	case "sparse":
		for i := uint32(0); i < 256; i++ {
			bitmap.Add(i * 16777217)
		}
	case "dense", "mixed":
		for i := uint32(0); i < 8192; i++ {
			bitmap.Add(i)
		}
		if name == "mixed" {
			bitmap.Add(65536, 65537, 4294967295)
			for i := uint32(0); i < 8192; i++ {
				bitmap.Add(0x80000000 + 7*i)
			}
		}
	default:
		panic(name)
	}
	return bitmap
}

var bitmapJSONResult []byte

// Test-only candidate. Count digits before writing to avoid retaining
// the maximum width for every member of a partially filled container.
func bitmapJSONVisitor(bitmap SQLBitmap) json.RawMessage {
	if bitmap.Count() == 0 {
		return json.RawMessage("[]")
	}
	size := uint64(1)
	width, next := uint64(2), uint64(10) // first digit and separator
	add := func(value uint64) {
		for value >= next {
			next *= 10
			width++
		}
		size += width
	}
	bitmap.bitmap.VisitContainers(func(key uint16, n uint32, values []uint16, words []uint64) bool {
		prefix := uint64(key) << 16
		if prefix+65535 < next {
			size += uint64(n) * width
			return true
		}
		for _, low := range values {
			add(prefix | uint64(low))
		}
		for i, word := range words {
			for word != 0 {
				add(prefix | uint64(i*64+bits.TrailingZeros64(word)))
				word &= word - 1
			}
		}
		return true
	})
	if size > uint64(^uint(0)>>1) {
		size = 1
	}
	out := make([]byte, 1, int(size))
	out[0] = '['
	bitmap.bitmap.VisitContainers(func(key uint16, _ uint32, values []uint16, words []uint64) bool {
		prefix := uint64(key) << 16
		for _, low := range values {
			out = strconv.AppendUint(out, prefix|uint64(low), 10)
			out = append(out, ',')
		}
		for i, word := range words {
			for word != 0 {
				low := i*64 + bits.TrailingZeros64(word)
				out = strconv.AppendUint(out, prefix|uint64(low), 10)
				out = append(out, ',')
				word &= word - 1
			}
		}
		return true
	})
	out[len(out)-1] = ']'
	return out
}

func TestSQLBitmapJSONAllocations(t *testing.T) {
	if os.Getenv("HATRIE_BITMAP_JSON_ALLOC") != "1" {
		t.Skip("allocation screen only")
	}
	for _, name := range bitmapJSONCases {
		bitmap := bitmapJSONFixture(name)
		primary := func() {
			var err error
			bitmapJSONResult, err = bitmap.MarshalJSON()
			if err != nil {
				t.Fatal(err)
			}
		}
		visitor := func() { bitmapJSONResult = bitmapJSONVisitor(bitmap) }
		measure := func(f func()) float64 { return testing.AllocsPerRun(100, f) }
		var baseline float64
		for i := 0; i < 3; i++ {
			a, b := measure(primary), measure(primary)
			if a != b || i > 0 && a != baseline {
				t.Fatalf("%s unstable controls %v/%v", name, a, b)
			}
			baseline = a
		}
		for i := 0; i < 3; i++ {
			var a, b float64
			if i == 1 {
				b, a = measure(visitor), measure(primary)
			} else {
				a, b = measure(primary), measure(visitor)
			}
			if a != baseline || b > a || bitmap.Count() > 0 && b >= a {
				t.Errorf("%s pair %d allocations %v/%v", name, i+1, a, b)
			}
			if i == 0 {
				primary()
				t.Logf("%s allocations %.0f/%.0f length %d capacities %d/%d", name, a, b,
					len(bitmapJSONResult), cap(bitmapJSONResult), cap(bitmapJSONVisitor(bitmap)))
			}
		}
	}
}

func BenchmarkSQLBitmapJSON(b *testing.B) {
	for _, name := range bitmapJSONCases {
		b.Run(name+"/primary", func(b *testing.B) {
			bitmap := bitmapJSONFixture(name)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var err error
				bitmapJSONResult, err = bitmap.MarshalJSON()
				if err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(name+"/visitor", func(b *testing.B) {
			bitmap := bitmapJSONFixture(name)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				bitmapJSONResult = bitmapJSONVisitor(bitmap)
			}
		})
	}
}
