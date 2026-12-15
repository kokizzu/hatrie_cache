package hatSql

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"testing"
	"time"
)

const (
	ch028SmallSourceWrapAAPairCount         = 12
	ch028SmallSourceWrapAAArmDuration       = 2 * time.Second
	ch028SmallSourceWrapAASubwindowCount    = 5
	ch028SmallSourceWrapAASubwindowDuration = 400 * time.Millisecond
	ch028SmallSourceWrapAAMaxSpread         = 0.05
)

var ch028SmallSourceWrapAARowCounts = []int{8, 64, 1024, 4096}
var ch028SmallSourceWrapAAWorkerCounts = []int{0, 2}

type ch028SmallSourceWrapAAOutput struct {
	wrapped []sqlExecRow
	query   SQLQueryResult
}

type ch028SmallSourceWrapAAWorkload struct {
	name      string
	batchSize int
	run       func() (ch028SmallSourceWrapAAOutput, error)
	verify    func(ch028SmallSourceWrapAAOutput) (uint64, error)
}

type ch028SmallSourceWrapAASample struct {
	nsPerOp        float64
	subwindowNS    []float64
	bytesPerOp     float64
	allocsPerOp    float64
	rawBytesPerOp  float64
	rawAllocsPerOp float64
	checksum       uint64
}

type ch028SmallSourceWrapAACell struct {
	Name         string      `json:"name"`
	ANS          []float64   `json:"a_ns"`
	BNS          []float64   `json:"b_ns"`
	ASubwindowNS [][]float64 `json:"a_subwindow_ns"`
	BSubwindowNS [][]float64 `json:"b_subwindow_ns"`
	ABytes       []float64   `json:"a_bytes"`
	BBytes       []float64   `json:"b_bytes"`
	AAllocs      []float64   `json:"a_allocs"`
	BAllocs      []float64   `json:"b_allocs"`
	Checksums    []uint64    `json:"checksums"`
	ASpread      float64     `json:"a_spread"`
	BSpread      float64     `json:"b_spread"`
	PairedSpread float64     `json:"paired_spread"`
}

type ch028SmallSourceWrapAAResult struct {
	Round             int                          `json:"round"`
	PairCount         int                          `json:"pair_count"`
	ArmDuration       string                       `json:"arm_duration"`
	SubwindowCount    int                          `json:"subwindow_count"`
	SubwindowDuration string                       `json:"subwindow_duration"`
	Cells             []ch028SmallSourceWrapAACell `json:"cells"`
}

type ch028SmallSourceWrapAAFailureRecord struct {
	Round             int                          `json:"round"`
	PairCount         int                          `json:"pair_count"`
	ArmDuration       string                       `json:"arm_duration"`
	SubwindowCount    int                          `json:"subwindow_count"`
	SubwindowDuration string                       `json:"subwindow_duration"`
	Failure           string                       `json:"failure"`
	Cells             []ch028SmallSourceWrapAACell `json:"cells"`
}

func TestCH028SmallSourceWrapAAResultJSONRoundTrip(t *testing.T) {
	want := ch028SmallSourceWrapAAResult{
		Round:             1,
		PairCount:         ch028SmallSourceWrapAAPairCount,
		ArmDuration:       ch028SmallSourceWrapAAArmDuration.String(),
		SubwindowCount:    ch028SmallSourceWrapAASubwindowCount,
		SubwindowDuration: ch028SmallSourceWrapAASubwindowDuration.String(),
		Cells: []ch028SmallSourceWrapAACell{{
			Name:         "wrap_rows_8_workers_0",
			ANS:          []float64{100},
			BNS:          []float64{101},
			ASubwindowNS: [][]float64{{90, 100, 100, 110, 120}},
			BSubwindowNS: [][]float64{{91, 101, 101, 111, 121}},
			ABytes:       []float64{96},
			BBytes:       []float64{96},
			AAllocs:      []float64{1},
			BAllocs:      []float64{1},
			Checksums:    []uint64{123},
			ASpread:      0.01,
			BSpread:      0.02,
			PairedSpread: 0.005,
		}},
	}
	encoded, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("marshal A/A result: %v", err)
	}
	var got ch028SmallSourceWrapAAResult
	if err := json.Unmarshal(encoded, &got); err != nil {
		t.Fatalf("unmarshal A/A result: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("A/A result round-trip = %#v, want %#v", got, want)
	}
}

func TestCH028SmallSourceWrapAAFailureRecordPreservesPartialCell(t *testing.T) {
	result := ch028SmallSourceWrapAAResult{
		Round:             1,
		PairCount:         ch028SmallSourceWrapAAPairCount,
		ArmDuration:       ch028SmallSourceWrapAAArmDuration.String(),
		SubwindowCount:    ch028SmallSourceWrapAASubwindowCount,
		SubwindowDuration: ch028SmallSourceWrapAASubwindowDuration.String(),
	}
	cell := ch028SmallSourceWrapAACell{
		Name:         "wrap_rows_8_workers_0",
		ANS:          []float64{100, 130, 110, 125, 105, 140},
		BNS:          []float64{101, 102, 103, 104, 105, 106},
		ASubwindowNS: [][]float64{{100, 101, 100, 99, 100}, {130, 131, 130, 129, 130}, {110, 111, 110, 109, 110}, {125, 126, 125, 124, 125}, {105, 106, 105, 104, 105}, {140, 141, 140, 139, 140}},
		BSubwindowNS: [][]float64{{101, 102, 101, 100, 101}, {102, 103, 102, 101, 102}, {103, 104, 103, 102, 103}, {104, 105, 104, 103, 104}, {105, 106, 105, 104, 105}, {106, 107, 106, 105, 106}},
		ABytes:       []float64{1200, 1200, 1200, 1200, 1200, 1200},
		BBytes:       []float64{1200, 1200, 1200, 1200, 1200, 1200},
		AAllocs:      []float64{2, 2, 2, 2, 2, 2},
		BAllocs:      []float64{2, 2, 2, 2, 2, 2},
		Checksums:    []uint64{123, 123, 123, 123, 123, 123},
	}
	encoded, err := ch028SmallSourceWrapAAEncodeFailure(result, cell, "A sample spread 0.4000 exceeds 5%")
	if err != nil {
		t.Fatalf("encode failed A/A diagnostic: %v", err)
	}
	var got struct {
		Round             int                          `json:"round"`
		PairCount         int                          `json:"pair_count"`
		ArmDuration       string                       `json:"arm_duration"`
		SubwindowCount    int                          `json:"subwindow_count"`
		SubwindowDuration string                       `json:"subwindow_duration"`
		Failure           string                       `json:"failure"`
		Cells             []ch028SmallSourceWrapAACell `json:"cells"`
	}
	if err := json.Unmarshal(encoded, &got); err != nil {
		t.Fatalf("decode failed A/A diagnostic: %v", err)
	}
	if got.Round != result.Round || got.PairCount != result.PairCount || got.ArmDuration != result.ArmDuration || got.SubwindowCount != result.SubwindowCount || got.SubwindowDuration != result.SubwindowDuration {
		t.Fatalf("failure diagnostic metadata = %#v", got)
	}
	if got.Failure != "A sample spread 0.4000 exceeds 5%" {
		t.Fatalf("failure diagnostic reason = %q", got.Failure)
	}
	if len(got.Cells) != 1 || !reflect.DeepEqual(got.Cells[0], cell) {
		t.Fatalf("failure diagnostic cells = %#v, want partial cell %#v", got.Cells, cell)
	}
}

func TestCH028SmallSourceWrapAAPairedSpreadGateRetainsRawArmSpreads(t *testing.T) {
	stable := ch028SmallSourceWrapAACell{
		Name: "wrap_rows_8_workers_0",
		ANS:  []float64{100, 140, 105, 130, 110, 135, 102, 138, 108, 125, 115, 132},
		BNS:  []float64{100, 140, 105, 130, 110, 135, 102, 138, 108, 125, 115, 132},
	}
	if err := ch028SmallSourceWrapAAGatePairedSpread(&stable); err != nil {
		t.Fatalf("common-mode arm variation should pass paired gate: %v", err)
	}
	if stable.ASpread <= ch028SmallSourceWrapAAMaxSpread || stable.BSpread <= ch028SmallSourceWrapAAMaxSpread {
		t.Fatalf("raw arm spreads were not retained: A=%v B=%v", stable.ASpread, stable.BSpread)
	}
	if stable.PairedSpread > ch028SmallSourceWrapAAMaxSpread {
		t.Fatalf("paired spread = %v, want <= %v", stable.PairedSpread, ch028SmallSourceWrapAAMaxSpread)
	}

	unstable := ch028SmallSourceWrapAACell{
		Name: "wrap_rows_8_workers_0",
		ANS:  []float64{100, 100, 100, 100, 100, 100, 100, 100, 100, 100, 100, 100},
		BNS:  []float64{100, 100, 100, 100, 100, 100, 100, 100, 100, 100, 100, 110},
	}
	if err := ch028SmallSourceWrapAAGatePairedSpread(&unstable); err == nil {
		t.Fatal("paired spread above 5% passed the stability gate")
	}
	if unstable.PairedSpread <= ch028SmallSourceWrapAAMaxSpread {
		t.Fatalf("failed paired spread was not retained: %v", unstable.PairedSpread)
	}
}

func TestCH028SmallSourceWrapAAResourcePerOpTruncatesToBenchmarkUnits(t *testing.T) {
	tests := []struct {
		name       string
		total      uint64
		operations uint64
		want       int64
	}{
		{name: "fractional bytes per op", total: 12001, operations: 10, want: 1200},
		{name: "fractional allocs per op", total: 21, operations: 10, want: 2},
		{name: "integer boundary crossing", total: 12010, operations: 10, want: 1201},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := ch028SmallSourceWrapAAResourcePerOp(test.total, test.operations)
			if got != test.want {
				t.Fatalf("resource per op = %d, want %d", got, test.want)
			}
		})
	}
}

func TestCH028SmallSourceWrapAASubwindowMedian(t *testing.T) {
	got, err := ch028SmallSourceWrapAAMedian([]float64{140, 100, 120, 110, 130})
	if err != nil {
		t.Fatalf("median of five timing blocks: %v", err)
	}
	if got != 120 {
		t.Fatalf("five-block median = %v, want 120", got)
	}
	if _, err := ch028SmallSourceWrapAAMedian([]float64{100, 110, 120, 130}); err == nil {
		t.Fatal("median accepted a non-five-block arm")
	}
}

func TestCH028SmallSourceWrapAASetup(t *testing.T) {
	if os.Getenv("HATRIE_CH028_SMALL_SOURCE_WRAP_AA_SETUP") != "1" {
		t.Skip("run only through the focused CH-028 A/A setup target")
	}
	for _, workload := range ch028SmallSourceWrapAAWorkloads() {
		output, err := workload.run()
		if err != nil {
			t.Fatalf("%s setup: %v", workload.name, err)
		}
		if _, err := workload.verify(output); err != nil {
			t.Fatalf("%s setup parity: %v", workload.name, err)
		}
	}
	t.Logf("setup=passed wrapper_rows=%v workers=%v query_cases=2", ch028SmallSourceWrapAARowCounts, ch028SmallSourceWrapAAWorkerCounts)
}

func TestCH028SmallSourceWrapUnchangedSourceAA(t *testing.T) {
	if os.Getenv("HATRIE_CH028_SMALL_SOURCE_WRAP_AA") != "1" {
		t.Skip("run only through the fresh-gated CH-028 A/A target")
	}
	round, err := strconv.Atoi(os.Getenv("HATRIE_CH028_SMALL_SOURCE_WRAP_AA_ROUND"))
	if err != nil || round < 1 || round > 2 {
		t.Fatalf("invalid A/A round %q", os.Getenv("HATRIE_CH028_SMALL_SOURCE_WRAP_AA_ROUND"))
	}
	result := ch028SmallSourceWrapAAResult{
		Round:             round,
		PairCount:         ch028SmallSourceWrapAAPairCount,
		ArmDuration:       ch028SmallSourceWrapAAArmDuration.String(),
		SubwindowCount:    ch028SmallSourceWrapAASubwindowCount,
		SubwindowDuration: ch028SmallSourceWrapAASubwindowDuration.String(),
		Cells:             make([]ch028SmallSourceWrapAACell, 0, len(ch028SmallSourceWrapAARowCounts)*len(ch028SmallSourceWrapAAWorkerCounts)+2),
	}
	for _, workload := range ch028SmallSourceWrapAAWorkloads() {
		t.Logf("cell=%s round=%d starting", workload.name, round)
		cell, err := ch028SmallSourceWrapAARunCell(workload)
		if err != nil {
			encoded, encodeErr := ch028SmallSourceWrapAAEncodeFailure(result, cell, err.Error())
			if encodeErr == nil {
				t.Logf("CH028_AA_FAILURE_JSON=%s", encoded)
			} else {
				t.Logf("CH028_AA_FAILURE_JSON_ERROR=%v", encodeErr)
			}
			t.Fatalf("cell %s: %v", workload.name, err)
		}
		result.Cells = append(result.Cells, cell)
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatalf("encode A/A result: %v", err)
	}
	t.Logf("CH028_AA_RESULT_JSON=%s", encoded)
}

func ch028SmallSourceWrapAAWorkloads() []ch028SmallSourceWrapAAWorkload {
	workloads := make([]ch028SmallSourceWrapAAWorkload, 0, len(ch028SmallSourceWrapAARowCounts)*len(ch028SmallSourceWrapAAWorkerCounts)+2)
	for _, rowCount := range ch028SmallSourceWrapAARowCounts {
		for _, workers := range ch028SmallSourceWrapAAWorkerCounts {
			workerCount := workers
			source := sqlSource{alias: "values"}
			rows := ch028EnvelopeRows(rowCount)
			batchSize := 4096 / rowCount
			if batchSize > 256 {
				batchSize = 256
			}
			if batchSize < 1 {
				batchSize = 1
			}
			workload := ch028SmallSourceWrapAAWorkload{
				name:      fmt.Sprintf("wrap_rows_%d_workers_%d", rowCount, workerCount),
				batchSize: batchSize,
				run: func() (ch028SmallSourceWrapAAOutput, error) {
					return ch028SmallSourceWrapAAOutput{wrapped: wrapSQLSourceWorkers(source, rows, workerCount)}, nil
				},
				verify: func(output ch028SmallSourceWrapAAOutput) (uint64, error) {
					if len(output.wrapped) != len(rows) {
						return 0, fmt.Errorf("wrapped rows=%d, want %d", len(output.wrapped), len(rows))
					}
					checksum := uint64(14695981039346656037)
					for index, wrapped := range output.wrapped {
						if wrapped.singleAlias != source.alias || wrapped.singleOrdinal != index {
							return 0, fmt.Errorf("row %d alias/ordinal=%q/%d", index, wrapped.singleAlias, wrapped.singleOrdinal)
						}
						id, ok := wrapped.singleRow["id"].(int64)
						if !ok || id != int64(index) {
							return 0, fmt.Errorf("row %d id=%v, want %d", index, wrapped.singleRow["id"], index)
						}
						checksum = ch028SmallSourceWrapAAHashString(checksum, wrapped.singleAlias)
						checksum = ch028SmallSourceWrapAAHashUint64(checksum, uint64(wrapped.singleOrdinal))
						checksum = ch028SmallSourceWrapAAHashUint64(checksum, uint64(id))
					}
					return checksum, nil
				},
			}
			workloads = append(workloads, workload)
		}
	}
	for _, queryCase := range []struct {
		name  string
		query string
	}{
		{
			name:  "default-eight",
			query: "FROM VALUES (1), (2), (3), (4), (5), (6), (7), (8) AS values(id) SELECT id",
		},
		{
			name:  "max-threads-eight",
			query: "FROM VALUES (1), (2), (3), (4), (5), (6), (7), (8) AS values(id) SELECT id SETTINGS max_threads = 2",
		},
	} {
		query := queryCase.query
		workloads = append(workloads, ch028SmallSourceWrapAAWorkload{
			name:      queryCase.name,
			batchSize: 64,
			run: func() (ch028SmallSourceWrapAAOutput, error) {
				result, err := ExecuteSQLQueryContext(context.Background(), query, nil, SQLQueryOptions{})
				return ch028SmallSourceWrapAAOutput{query: result}, err
			},
			verify: ch028SmallSourceWrapAAVerifyQuery,
		})
	}
	return workloads
}

func ch028SmallSourceWrapAAVerifyQuery(output ch028SmallSourceWrapAAOutput) (uint64, error) {
	if len(output.query.Rows) != 8 {
		return 0, fmt.Errorf("query rows=%d, want 8", len(output.query.Rows))
	}
	checksum := uint64(14695981039346656037)
	for index, row := range output.query.Rows {
		id, ok := row["id"].(int64)
		if !ok || id != int64(index+1) || len(row) != 1 {
			return 0, fmt.Errorf("query row %d=%#v, want id=%d", index, row, index+1)
		}
		checksum = ch028SmallSourceWrapAAHashUint64(checksum, uint64(id))
	}
	return checksum, nil
}

func ch028SmallSourceWrapAARunCell(workload ch028SmallSourceWrapAAWorkload) (ch028SmallSourceWrapAACell, error) {
	var expectedChecksum uint64
	for warmup := 0; warmup < 16; warmup++ {
		output, err := workload.run()
		if err != nil {
			return ch028SmallSourceWrapAACell{}, fmt.Errorf("warmup %d: %w", warmup+1, err)
		}
		checksum, err := workload.verify(output)
		if err != nil {
			return ch028SmallSourceWrapAACell{}, fmt.Errorf("warmup %d parity: %w", warmup+1, err)
		}
		if warmup == 0 {
			expectedChecksum = checksum
		} else if checksum != expectedChecksum {
			return ch028SmallSourceWrapAACell{}, fmt.Errorf("warmup %d checksum differs: got=%016x want=%016x", warmup+1, checksum, expectedChecksum)
		}
	}
	cell := ch028SmallSourceWrapAACell{
		Name:         workload.name,
		ANS:          make([]float64, ch028SmallSourceWrapAAPairCount),
		BNS:          make([]float64, ch028SmallSourceWrapAAPairCount),
		ASubwindowNS: make([][]float64, ch028SmallSourceWrapAAPairCount),
		BSubwindowNS: make([][]float64, ch028SmallSourceWrapAAPairCount),
		ABytes:       make([]float64, ch028SmallSourceWrapAAPairCount),
		BBytes:       make([]float64, ch028SmallSourceWrapAAPairCount),
		AAllocs:      make([]float64, ch028SmallSourceWrapAAPairCount),
		BAllocs:      make([]float64, ch028SmallSourceWrapAAPairCount),
		Checksums:    make([]uint64, ch028SmallSourceWrapAAPairCount),
	}
	for pair := 0; pair < ch028SmallSourceWrapAAPairCount; pair++ {
		var a, b ch028SmallSourceWrapAASample
		var err error
		if pair%2 == 0 {
			a, err = ch028SmallSourceWrapAAMeasure(workload)
			if err == nil {
				b, err = ch028SmallSourceWrapAAMeasure(workload)
			}
		} else {
			b, err = ch028SmallSourceWrapAAMeasure(workload)
			if err == nil {
				a, err = ch028SmallSourceWrapAAMeasure(workload)
			}
		}
		cell.ANS[pair], cell.BNS[pair] = a.nsPerOp, b.nsPerOp
		cell.ASubwindowNS[pair] = append([]float64(nil), a.subwindowNS...)
		cell.BSubwindowNS[pair] = append([]float64(nil), b.subwindowNS...)
		cell.ABytes[pair], cell.BBytes[pair] = a.bytesPerOp, b.bytesPerOp
		cell.AAllocs[pair], cell.BAllocs[pair] = a.allocsPerOp, b.allocsPerOp
		cell.Checksums[pair] = a.checksum
		if err != nil {
			return cell, fmt.Errorf("pair %d: %w", pair+1, err)
		}
		if a.checksum != b.checksum {
			return cell, fmt.Errorf("pair %d checksum differs: A=%016x B=%016x", pair+1, a.checksum, b.checksum)
		}
		if a.checksum != expectedChecksum {
			return cell, fmt.Errorf("pair %d checksum differs from expected output: got=%016x want=%016x", pair+1, a.checksum, expectedChecksum)
		}
		if a.bytesPerOp != b.bytesPerOp || a.allocsPerOp != b.allocsPerOp {
			return cell, fmt.Errorf("pair %d resources differ at integer B/op units: A=%.0f/%.0f B=%.0f/%.0f; raw A=%.9f/%.9f B=%.9f/%.9f", pair+1, a.bytesPerOp, a.allocsPerOp, b.bytesPerOp, b.allocsPerOp, a.rawBytesPerOp, a.rawAllocsPerOp, b.rawBytesPerOp, b.rawAllocsPerOp)
		}
		if pair > 0 && (cell.ABytes[pair] != cell.ABytes[0] || cell.BBytes[pair] != cell.BBytes[0] || cell.AAllocs[pair] != cell.AAllocs[0] || cell.BAllocs[pair] != cell.BAllocs[0]) {
			return cell, fmt.Errorf("pair %d resource samples are unstable: bytes/op A=%v B=%v allocs/op A=%v B=%v", pair+1, cell.ABytes, cell.BBytes, cell.AAllocs, cell.BAllocs)
		}
	}
	if err := ch028SmallSourceWrapAAGatePairedSpread(&cell); err != nil {
		return cell, err
	}
	return cell, nil
}

func ch028SmallSourceWrapAAGatePairedSpread(cell *ch028SmallSourceWrapAACell) error {
	if len(cell.ANS) != ch028SmallSourceWrapAAPairCount || len(cell.BNS) != ch028SmallSourceWrapAAPairCount {
		return fmt.Errorf("timing samples must contain %d pairs", ch028SmallSourceWrapAAPairCount)
	}
	paired := make([]float64, ch028SmallSourceWrapAAPairCount)
	for pair := range paired {
		paired[pair] = cell.ANS[pair] / cell.BNS[pair]
	}
	cell.ASpread = ch028SmallSourceWrapAASpread(cell.ANS)
	cell.BSpread = ch028SmallSourceWrapAASpread(cell.BNS)
	cell.PairedSpread = ch028SmallSourceWrapAASpread(paired)
	if cell.PairedSpread > ch028SmallSourceWrapAAMaxSpread {
		return fmt.Errorf(
			"paired sample spread %.4f exceeds 5%%; close this schedule (A spread %.4f, B spread %.4f)",
			cell.PairedSpread,
			cell.ASpread,
			cell.BSpread,
		)
	}
	return nil
}

func ch028SmallSourceWrapAAEncodeFailure(result ch028SmallSourceWrapAAResult, cell ch028SmallSourceWrapAACell, failure string) ([]byte, error) {
	cells := make([]ch028SmallSourceWrapAACell, 0, len(result.Cells)+1)
	cells = append(cells, result.Cells...)
	cells = append(cells, cell)
	return json.Marshal(ch028SmallSourceWrapAAFailureRecord{
		Round:             result.Round,
		PairCount:         result.PairCount,
		ArmDuration:       result.ArmDuration,
		SubwindowCount:    result.SubwindowCount,
		SubwindowDuration: result.SubwindowDuration,
		Failure:           failure,
		Cells:             cells,
	})
}

func ch028SmallSourceWrapAAMeasure(workload ch028SmallSourceWrapAAWorkload) (ch028SmallSourceWrapAASample, error) {
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	operations := 0
	blockNS := make([]float64, 0, ch028SmallSourceWrapAASubwindowCount)
	var last ch028SmallSourceWrapAAOutput
	for len(blockNS) < ch028SmallSourceWrapAASubwindowCount {
		blockStarted := time.Now()
		blockOperations := 0
		for {
			for batch := 0; batch < workload.batchSize; batch++ {
				output, err := workload.run()
				if err != nil {
					return ch028SmallSourceWrapAASample{subwindowNS: blockNS}, err
				}
				last = output
				operations++
				blockOperations++
			}
			blockElapsed := time.Since(blockStarted)
			if blockElapsed >= ch028SmallSourceWrapAASubwindowDuration {
				if blockOperations == 0 {
					return ch028SmallSourceWrapAASample{subwindowNS: blockNS}, fmt.Errorf("subwindow %d completed no operations", len(blockNS)+1)
				}
				blockNS = append(blockNS, float64(blockElapsed.Nanoseconds())/float64(blockOperations))
				break
			}
		}
	}
	runtime.ReadMemStats(&after)
	if operations == 0 {
		return ch028SmallSourceWrapAASample{subwindowNS: blockNS}, fmt.Errorf("arm completed no operations")
	}
	nsPerOp, err := ch028SmallSourceWrapAAMedian(blockNS)
	if err != nil {
		return ch028SmallSourceWrapAASample{subwindowNS: blockNS}, err
	}
	allocatedBytes := after.TotalAlloc - before.TotalAlloc
	allocationCount := after.Mallocs - before.Mallocs
	checksum, err := workload.verify(last)
	if err != nil {
		return ch028SmallSourceWrapAASample{subwindowNS: blockNS}, err
	}
	return ch028SmallSourceWrapAASample{
		nsPerOp:        nsPerOp,
		subwindowNS:    blockNS,
		bytesPerOp:     float64(ch028SmallSourceWrapAAResourcePerOp(allocatedBytes, uint64(operations))),
		allocsPerOp:    float64(ch028SmallSourceWrapAAResourcePerOp(allocationCount, uint64(operations))),
		rawBytesPerOp:  float64(allocatedBytes) / float64(operations),
		rawAllocsPerOp: float64(allocationCount) / float64(operations),
		checksum:       checksum,
	}, nil
}

func ch028SmallSourceWrapAAMedian(values []float64) (float64, error) {
	if len(values) != ch028SmallSourceWrapAASubwindowCount {
		return 0, fmt.Errorf("timing arm must contain %d subwindow samples", ch028SmallSourceWrapAASubwindowCount)
	}
	sorted := append([]float64(nil), values...)
	for _, value := range sorted {
		if value <= 0 || math.IsNaN(value) || math.IsInf(value, 0) {
			return 0, fmt.Errorf("subwindow timing must be finite and positive")
		}
	}
	sort.Float64s(sorted)
	return sorted[len(sorted)/2], nil
}

// Match Go benchmark output by truncating byte and allocation quotients to integer units.
func ch028SmallSourceWrapAAResourcePerOp(total, operations uint64) int64 {
	return int64(total / operations)
}

func ch028SmallSourceWrapAASpread(values []float64) float64 {
	if len(values) == 0 {
		return math.Inf(1)
	}
	minimum, maximum := values[0], values[0]
	for _, value := range values[1:] {
		if value < minimum {
			minimum = value
		}
		if value > maximum {
			maximum = value
		}
	}
	if minimum <= 0 || math.IsNaN(minimum) || math.IsNaN(maximum) || math.IsInf(maximum, 0) {
		return math.Inf(1)
	}
	return maximum/minimum - 1
}

func ch028SmallSourceWrapAAHashString(hash uint64, value string) uint64 {
	for index := 0; index < len(value); index++ {
		hash ^= uint64(value[index])
		hash *= 1099511628211
	}
	return hash
}

func ch028SmallSourceWrapAAHashUint64(hash, value uint64) uint64 {
	for shift := uint(0); shift < 64; shift += 8 {
		hash ^= value >> shift & 0xff
		hash *= 1099511628211
	}
	return hash
}
