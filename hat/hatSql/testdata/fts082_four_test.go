package hatSql

import "testing"

func TestFTS082Packed(t *testing.T) {
	for i := uint16(0); i < 1024; i++ {
		want := columnarStringBloomProbe{i, 1023 - i, i}
		if word := fts082Pack(want); word == 0 || fts082Unpack(word) != want {
			t.Fatalf("round trip failed at %d", i)
		}
	}
	if fts082Pack(columnarStringBloomProbe{}) == 0 {
		t.Fatal("zero triple must differ from an unused slot")
	}
	var full ColumnarStringNGramBloomSegment
	for i := range full.Bits {
		full.Bits[i] = ^uint64(0)
	}
	for _, literal := range []string{"", "ab", "abc", "needle", "abcdefg", "猫éfoo\xffbar", "abcdefghabcdefgh"} {
		var probes fts082Probes
		check := func(segment ColumnarStringNGramBloomSegment) {
			if probes.mayContain(&segment, literal) != segment.MayContainSubstring(literal) {
				t.Fatalf("probe mismatch for %q", literal)
			}
		}
		check(ColumnarStringNGramBloomSegment{})
		check(full)
		for bit := 0; bit < 1024; bit++ {
			segment := full
			segment.Bits[bit>>6] &^= uint64(1) << (bit & 63)
			check(segment)
		}
	}
}
