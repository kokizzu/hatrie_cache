package hatCache

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Pruning uses physical sizes and sequence bounds without opening records.
// The active file is outside the archive budget.
func TestRPD160RetentionBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name       string
		count      int
		budget     int64
		outbox     uint64
		projection map[string]uint64
		dropped    int
		emptyLast  bool
	}{
		{"exact", 4, 26, 0, nil, 0, false},
		{"oneOver", 4, 25, 0, nil, 1, false},
		{"exactPrefix", 4, 19, 0, nil, 1, false},
		{"crossPrefix", 4, 18, 0, nil, 2, false},
		{"countWins", 2, 25, 0, nil, 2, false},
		{"bytesWin", 3, 14, 0, nil, 3, false},
		{"keepNewest", 4, 1, 0, nil, 3, false},
		{"outboxInclusive", 1, 1, 20, nil, 1, false},
		{"outboxAfter", 1, 1, 21, nil, 2, false},
		{"projectionInclusive", 1, 1, 0, map[string]uint64{"a": 30, "b": 20}, 2, false},
		{"projectionInside", 1, 1, 0, map[string]uint64{"a": 19}, 1, false},
		{"earliestPin", 1, 1, 21, map[string]uint64{"a": 0}, 0, false},
		{"emptyTail", 4, 20, 0, nil, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "active")
			if err := os.Mkdir(commandJournalSegmentDir(path), 0700); err != nil {
				t.Fatal(err)
			}
			active := bytes.Repeat([]byte("x"), 128)
			if err := os.WriteFile(path, active, 0600); err != nil {
				t.Fatal(err)
			}
			var contents [4][]byte
			for i, size := range []int{7, 4, 9, 6} {
				if tc.emptyLast && i == 3 {
					size = 0
				}
				file := commandJournalSegmentPath(path, uint64(10*i+1), uint64(10*i+10))
				contents[i] = bytes.Repeat([]byte{byte(i + 1)}, size)
				if err := os.WriteFile(file, contents[i], 0600); err != nil {
					t.Fatal(err)
				}
				// Deliberately reverse age and sequence order.
				stamp := time.Unix(1000-int64(i), 0)
				if err := os.Chtimes(file, stamp, stamp); err != nil {
					t.Fatal(err)
				}
			}
			journal := &CommandJournal{
				path: path, segmentMaxBytes: 128, retainedSegments: tc.count, retainedBytes: tc.budget,
				outboxRetainFrom: tc.outbox, projectionWatermarks: tc.projection,
			}
			if err := journal.pruneSegmentsLocked(); err != nil {
				t.Fatal(err)
			}
			segments, err := listCommandJournalSegments(path)
			if err != nil || len(segments) != len(contents)-tc.dropped {
				t.Fatalf("remaining segments %v, error %v", segments, err)
			}
			for i, segment := range segments {
				index := tc.dropped + i
				data, err := os.ReadFile(segment.path)
				if err != nil || segment.start != uint64(index*10+1) || segment.end != uint64(index*10+10) || !bytes.Equal(data, contents[index]) {
					t.Fatalf("unexpected retained segment %v, error %v", segment, err)
				}
			}
			if data, err := os.ReadFile(path); err != nil || !bytes.Equal(data, active) {
				t.Fatalf("active journal changed, error %v", err)
			}
		})
	}
}
