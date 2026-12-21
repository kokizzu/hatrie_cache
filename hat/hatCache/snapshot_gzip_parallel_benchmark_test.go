package hatCache

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

const (
	snapshotGzipCandidateChunkSize = 64 << 10
	snapshotGzipCandidateWorkers   = 4
)

type snapshotGzipBenchmarkCounter struct {
	bytes int64
}

func (counter *snapshotGzipBenchmarkCounter) Write(data []byte) (int, error) {
	counter.bytes += int64(len(data))
	return len(data), nil
}

// BenchmarkSnapshotGzipParallelCandidate compares the production serial
// writer with the test-only multi-member candidate on the same snapshot data.
// Compression-only sub-benchmarks isolate gzip work. End-to-end sub-benchmarks
// include candidate binary-buffer allocation and serialization.
func BenchmarkSnapshotGzipParallelCandidate(b *testing.B) {
	eligible, sample := snapshotGzipBenchmarkHostGate()
	if !eligible {
		b.Fatalf("host_gate=skip sample=%s; no benchmark arm started", sample)
	}
	for _, entries := range []int{benchmarkSnapshotEntries, benchmarkSnapshotEntries * 16} {
		b.Run(fmt.Sprintf("entries=%d", entries), func(b *testing.B) {
			trie := snapshotGzipBenchmarkTrie(b, entries)
			defer trie.Destroy()

			var binarySnapshot bytes.Buffer
			if err := trie.writeSnapshot(&binarySnapshot, 42, SnapshotFormatBinary); err != nil {
				b.Fatalf("write binary benchmark snapshot: %v", err)
			}
			payload := binarySnapshot.Bytes()

			b.Run("compression-only/serial", func(b *testing.B) {
				counter := &snapshotGzipBenchmarkCounter{}
				if err := writeSnapshotGzipSerialCandidate(counter, payload); err != nil {
					b.Fatalf("serial gzip size check: %v", err)
				}
				compressedBytes := counter.bytes
				b.ReportAllocs()
				b.SetBytes(int64(len(payload)))
				b.ReportMetric(float64(compressedBytes), "compressed_B/op")
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					counter.bytes = 0
					if err := writeSnapshotGzipSerialCandidate(counter, payload); err != nil {
						b.Fatal(err)
					}
				}
			})

			b.Run("compression-only/parallel-64KiBx4", func(b *testing.B) {
				counter := &snapshotGzipBenchmarkCounter{}
				if err := writeSnapshotGzipParallelCandidate(counter, payload, gzip.BestCompression, snapshotGzipCandidateChunkSize, snapshotGzipCandidateWorkers); err != nil {
					b.Fatalf("parallel gzip size check: %v", err)
				}
				compressedBytes := counter.bytes
				b.ReportAllocs()
				b.SetBytes(int64(len(payload)))
				b.ReportMetric(float64(compressedBytes), "compressed_B/op")
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					counter.bytes = 0
					if err := writeSnapshotGzipParallelCandidate(counter, payload, gzip.BestCompression, snapshotGzipCandidateChunkSize, snapshotGzipCandidateWorkers); err != nil {
						b.Fatal(err)
					}
				}
			})

			b.Run("snapshot-end-to-end/serial", func(b *testing.B) {
				counter := &snapshotGzipBenchmarkCounter{}
				if err := trie.writeSnapshot(counter, 42, SnapshotFormatGzipBestBinary); err != nil {
					b.Fatalf("serial snapshot size check: %v", err)
				}
				compressedBytes := counter.bytes
				b.ReportAllocs()
				b.SetBytes(int64(len(payload)))
				b.ReportMetric(float64(compressedBytes), "compressed_B/op")
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					counter.bytes = 0
					if err := trie.writeSnapshot(counter, 42, SnapshotFormatGzipBestBinary); err != nil {
						b.Fatal(err)
					}
				}
			})

			b.Run("snapshot-end-to-end/parallel-64KiBx4", func(b *testing.B) {
				counter := &snapshotGzipBenchmarkCounter{}
				if err := writeSnapshotGzipParallelCandidateFromTrie(counter, trie); err != nil {
					b.Fatalf("parallel snapshot size check: %v", err)
				}
				compressedBytes := counter.bytes
				b.ReportAllocs()
				b.SetBytes(int64(len(payload)))
				b.ReportMetric(float64(compressedBytes), "compressed_B/op")
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					counter.bytes = 0
					if err := writeSnapshotGzipParallelCandidateFromTrie(counter, trie); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

func snapshotGzipBenchmarkHostGate() (bool, string) {
	loadAverage, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return false, fmt.Sprintf("error=loadavg_unavailable cpus=%d", runtime.NumCPU())
	}
	return snapshotGzipBenchmarkHostGateFromSample(string(loadAverage), runtime.NumCPU())
}

func snapshotGzipBenchmarkHostGateFromSample(loadAverage string, cpus int) (bool, string) {
	fields := strings.Fields(loadAverage)
	if len(fields) < 4 {
		return false, fmt.Sprintf("error=invalid_loadavg cpus=%d", cpus)
	}
	runnableFields := strings.Split(fields[3], "/")
	if len(runnableFields) < 1 {
		return false, fmt.Sprintf("error=invalid_runnable_count loads=%s/%s/%s cpus=%d", fields[0], fields[1], fields[2], cpus)
	}
	runnable, err := strconv.Atoi(runnableFields[0])
	load1, load1Err := strconv.ParseFloat(fields[0], 64)
	load5, load5Err := strconv.ParseFloat(fields[1], 64)
	load15, load15Err := strconv.ParseFloat(fields[2], 64)
	sample := fmt.Sprintf("loads=%s/%s/%s runnable=%s cpus=%d limit=strict-8/8", fields[0], fields[1], fields[2], runnableFields[0], cpus)
	if err != nil || load1Err != nil || load5Err != nil || load15Err != nil {
		return false, "error=invalid_host_sample " + sample
	}
	return load1 < 8 && load5 < 8 && load15 < 8 && runnable <= 8 && cpus == 32, sample
}

func snapshotGzipBenchmarkTrie(tb testing.TB, entries int) *HatTrie {
	tb.Helper()
	trie := CreateHatTrie()
	payload := strings.Repeat("payload-", 64)
	for index := 0; index < entries; index++ {
		trie.UpsertString(fmt.Sprintf("session:%08d", index), payload)
	}
	return trie
}

func writeSnapshotGzipSerialCandidate(writer io.Writer, payload []byte) error {
	gzipWriter := acquireSnapshotBestGzipWriter(writer)
	_, err := gzipWriter.Write(payload)
	closeErr := gzipWriter.Close()
	releaseSnapshotBestGzipWriter(gzipWriter)
	if err != nil {
		return err
	}
	return closeErr
}

func writeSnapshotGzipParallelCandidateFromTrie(writer io.Writer, trie *HatTrie) error {
	var binarySnapshot bytes.Buffer
	if err := trie.writeSnapshot(&binarySnapshot, 42, SnapshotFormatBinary); err != nil {
		return err
	}
	return writeSnapshotGzipParallelCandidate(writer, binarySnapshot.Bytes(), gzip.BestCompression, snapshotGzipCandidateChunkSize, snapshotGzipCandidateWorkers)
}
