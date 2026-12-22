package hatSql

import (
	"sort"
	"strconv"
	"testing"
)

// sqlAsofJoinBoundaryCursor is a test-only prototype. It is deliberately not
// wired into executeSQLAsofJoin until matched measurements justify the map
// state and fallback cost.
type sqlAsofJoinBoundaryCursor struct {
	leftTime    interface{}
	boundary    int
	initialized bool
	operator    string
}

func (cursor *sqlAsofJoinBoundaryCursor) Index(candidates []sqlAsofJoinCandidate, leftTime interface{}, operator string) (int, bool) {
	if operator != "<=" && operator != "<" && operator != ">=" && operator != ">" {
		return 0, false
	}
	if cursor.initialized && cursor.operator == operator && sqlCompare(leftTime, cursor.leftTime) >= 0 {
		for cursor.boundary < len(candidates) && !sqlAsofJoinBoundaryReached(candidates[cursor.boundary].time, leftTime, operator) {
			cursor.boundary++
		}
	} else {
		cursor.boundary = sort.Search(len(candidates), func(index int) bool {
			return sqlAsofJoinBoundaryReached(candidates[index].time, leftTime, operator)
		})
	}
	cursor.leftTime = leftTime
	cursor.initialized = true
	cursor.operator = operator

	if operator == "<=" || operator == "<" {
		if cursor.boundary == 0 {
			return 0, false
		}
		return cursor.boundary - 1, true
	}
	if cursor.boundary == len(candidates) {
		return 0, false
	}
	return cursor.boundary, true
}

func sqlAsofJoinBoundaryReached(candidateTime, leftTime interface{}, operator string) bool {
	comparison := sqlCompare(candidateTime, leftTime)
	switch operator {
	case "<=", ">":
		return comparison > 0
	case "<", ">=":
		return comparison >= 0
	default:
		return true
	}
}

func BenchmarkSQLAsofJoinOptimized(b *testing.B) {
	left, right := sqlAsofJoinBenchmarkInput()
	buckets := sqlAsofJoinBenchmarkBuckets(right)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		checksum := int64(0)
		for _, row := range left {
			index, ok := sqlAsofJoinCandidateIndex(buckets[row.key], row.at, "<=")
			if ok {
				checksum += buckets[row.key][index].time.(int64)
			}
		}
		sqlAsofJoinBenchmarkSink = checksum
	}
}

func BenchmarkSQLAsofJoinCursorInterleaved(b *testing.B) {
	left, right := sqlAsofJoinBenchmarkInput()
	benchmarkSQLAsofJoinCursor(b, left, sqlAsofJoinBenchmarkBuckets(right))
}

func BenchmarkSQLAsofJoinBinarySearchMonotonic(b *testing.B) {
	left, right := sqlAsofJoinMonotonicBenchmarkInput()
	buckets := sqlAsofJoinBenchmarkBuckets(right)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		checksum := int64(0)
		for _, row := range left {
			index, ok := sqlAsofJoinCandidateIndex(buckets[row.key], row.at, "<=")
			if ok {
				checksum += buckets[row.key][index].time.(int64)
			}
		}
		sqlAsofJoinBenchmarkSink = checksum
	}
}

func BenchmarkSQLAsofJoinCursorMonotonic(b *testing.B) {
	left, right := sqlAsofJoinMonotonicBenchmarkInput()
	benchmarkSQLAsofJoinCursor(b, left, sqlAsofJoinBenchmarkBuckets(right))
}

func benchmarkSQLAsofJoinCursor(b *testing.B, left []sqlAsofJoinBenchmarkRow, buckets map[string][]sqlAsofJoinCandidate) {
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		cursors := make(map[string]sqlAsofJoinBoundaryCursor, len(buckets))
		checksum := int64(0)
		for _, row := range left {
			cursor := cursors[row.key]
			index, ok := cursor.Index(buckets[row.key], row.at, "<=")
			cursors[row.key] = cursor
			if ok {
				checksum += buckets[row.key][index].time.(int64)
			}
		}
		sqlAsofJoinBenchmarkSink = checksum
	}
}

func sqlAsofJoinBenchmarkBuckets(right []sqlAsofJoinBenchmarkRow) map[string][]sqlAsofJoinCandidate {
	buckets := make(map[string][]sqlAsofJoinCandidate, 128)
	for _, row := range right {
		buckets[row.key] = append(buckets[row.key], sqlAsofJoinCandidate{time: row.at})
	}
	for key, bucket := range buckets {
		sort.SliceStable(bucket, func(left, right int) bool {
			return sqlCompare(bucket[left].time, bucket[right].time) < 0
		})
		buckets[key] = bucket
	}
	return buckets
}

func sqlAsofJoinMonotonicBenchmarkInput() ([]sqlAsofJoinBenchmarkRow, []sqlAsofJoinBenchmarkRow) {
	_, right := sqlAsofJoinBenchmarkInput()
	const (
		keyCount       = 128
		leftRowsPerKey = 16
	)
	left := make([]sqlAsofJoinBenchmarkRow, keyCount*leftRowsPerKey)
	for keyIndex := range keyCount {
		key := "key-" + strconv.Itoa(keyIndex)
		for rowIndex := range leftRowsPerKey {
			left[keyIndex*leftRowsPerKey+rowIndex] = sqlAsofJoinBenchmarkRow{
				key: key,
				at:  int64(8 + rowIndex*4),
			}
		}
	}
	return left, right
}
