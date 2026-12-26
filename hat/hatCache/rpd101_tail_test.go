package hatCache

import (
	"bytes"
	"strings"
	"testing"
)

func rpd101Tail(name string) CommandJournalTail {
	n, width := 256, 256
	switch name {
	case "empty":
		n = 0
	case "one":
		n, width = 1, 3072
	case "compact":
		n, width = 10000, 4
	case "varint127":
		width = 127
	case "varint128":
		width = 128
	case "large":
		width = 3072
	case "overLimit":
		width = 4096
	}
	tail := CommandJournalTail{Limit: n, LastSequence: uint64(n + 9), CompactedThrough: 9, HasMore: true}
	value := strings.Repeat("v", width)
	for i := 0; i < n; i++ {
		req := CacheCommandRequest{Command: "SETSTR", Key: "k\x00y", Value: value}
		if (name == "late" && i == 0) || (name == "early" && i != 0) {
			req.Value = "s"
		}
		if i == n-1 {
			switch name {
			case "dynamic":
				req.Values = Slice{"text", int64(42)}
				req.Pairs = Map{"a": "b"}
			case "optional":
				ttl := int64(300)
				req.TTLSeconds = &ttl
				req.IdempotencyKey = "retry"
			}
		}
		tail.Entries = append(tail.Entries, CommandJournalRecord{Sequence: uint64(i + 10), Request: req})
	}
	return tail
}

var rpd101Cases = []string{"empty", "one", "compact", "varint127", "varint128", "large",
	"overLimit", "early", "late", "dynamic", "optional"}

func TestRPD101Tail(t *testing.T) {
	for _, name := range rpd101Cases {
		t.Run(name, func(t *testing.T) {
			tail := rpd101Tail(name)
			want, err := marshalCommandJournalTailBinaryBufferedForTest(tail)
			if err != nil {
				t.Fatal(err)
			}
			got, err := marshalCommandJournalTailBinary(tail)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("binary mismatch or error %v", err)
			}
			allocs := testing.AllocsPerRun(5, func() {
				got, err = marshalCommandJournalTailBinary(tail)
				if err != nil || !bytes.Equal(got, want) {
					t.Fatal("encoding changed during measurement")
				}
			})
			t.Logf("%s wire=%d allocs=%.0f", name, len(got), allocs)
		})
	}
}

func TestRPD101Sequence(t *testing.T) {
	tail := rpd101Tail("large")
	tail.Entries[1].Sequence = 0
	if data, err := marshalCommandJournalTailBinary(tail); data != nil || err == nil || err.Error() != "hatriecache: invalid command journal tail sequence" {
		t.Fatalf("sequence error = %v, data length = %d", err, len(data))
	}
}
