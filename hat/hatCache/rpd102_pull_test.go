package hatCache

import (
	"bytes"
	"reflect"
	"testing"
)

var rpd102Cases = []struct {
	name            string
	count, mismatch int
}{
	{"empty", 0, 0}, {"one", 1, 0}, {"eight", 8, 0}, {"nine", 9, 0},
	{"uniform", 10000, 0}, {"first", 10000, 1}, {"second", 10000, 2},
	{"eighth", 10000, 8}, {"ninth", 10000, 9}, {"tenth", 10000, 10},
	{"last", 10000, 10000},
}

// The overlay changes only the pull caller. Keep the original compact decoder
// as the oracle, including its decision to restart with the full decoder.
func checkRPD102Pull(t *testing.T, data []byte, invalid bool) {
	t.Helper()
	before := bytes.Clone(data)
	want, ok, err := decodeCommandJournalTailCompactBinaryData(data)
	if err == nil && !ok {
		want, err = decodeCommandJournalTailBinaryData(data)
	}
	if (err != nil) != invalid {
		t.Fatalf("invalid=%v, oracle error %v", invalid, err)
	}
	for _, length := range []int64{int64(len(data)), -1} {
		got, failure := decodeCommandJournalTailBinaryPullResponse(bytes.NewReader(data), length)
		if !reflect.DeepEqual(got, want) || !reflect.DeepEqual(failure, err) || !bytes.Equal(data, before) {
			t.Fatalf("length %d/%d, errors %v/%v, compact %v", length, len(data), failure, err, ok)
		}
	}
}

func TestRPD102Pull(t *testing.T) {
	for _, tc := range rpd102Cases {
		t.Run(tc.name, func(t *testing.T) {
			checkRPD102Pull(t, rpd102Body(t, tc.count, tc.mismatch), false)
		})
	}
}

func TestRPD102Fields(t *testing.T) {
	v := int64(7)
	for _, req := range []CacheCommandRequest{
		{Priority: &v}, {TTLSeconds: &v}, {UnixSeconds: &v}, {Subkey: "sub"},
		{IdempotencyKey: "retry"}, {Values: []any{"v", int64(3)}}, {Pairs: Map{"k": "v"}},
	} {
		req.Command, req.Key, req.Value = "SETINT", "option", "3"
		for _, pos := range []int{1, 7, 8, 9} {
			tail, err := decodeCommandJournalTailBinaryData(rpd102Body(t, 10, 0))
			if err != nil {
				t.Fatal(err)
			}
			tail.Entries[pos].Request = req
			data, err := marshalCommandJournalTailBinary(tail)
			if err != nil {
				t.Fatal(err)
			}
			checkRPD102Pull(t, data, false)
			checkRPD102Pull(t, data[:len(data)-1], true)
			if req.IdempotencyKey == "" {
				legacy, err := marshalLegacyCommandJournalTailBinaryForTest(tail)
				if err != nil {
					t.Fatal(err)
				}
				checkRPD102Pull(t, legacy, false)
			}
		}
	}
}

func TestRPD102Malformed(t *testing.T) {
	for _, mismatch := range []int{0, 2, 9, 10} {
		data := rpd102Body(t, 10, mismatch)
		for n := range data {
			checkRPD102Pull(t, data[:n], true)
		}
		checkRPD102Pull(t, append(data, 1), true)
		_, _, reader, version, err := commandJournalTailBinaryReader(data)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 10; i++ {
			bad := bytes.Clone(data)
			bad[len(data)-len(reader.data)+reader.off] = 0
			checkRPD102Pull(t, bad, true)
			if _, err := reader.readUvarint(); err != nil {
				t.Fatal(err)
			}
			if _, _, _, _, _, err := readCompactCommandJournalSetRequest(&reader, version); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func BenchmarkRPD102Pull(b *testing.B) {
	for _, tc := range rpd102Cases {
		data := rpd102Body(b, tc.count, tc.mismatch)
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				var err error
				rpd102Sink, err = decodeCommandJournalTailBinaryPullResponse(bytes.NewReader(data), int64(len(data)))
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
	rpd102Sink = CommandJournalTail{}
}
