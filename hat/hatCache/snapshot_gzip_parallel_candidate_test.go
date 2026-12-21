package hatCache

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"sync"
)

type snapshotGzipCandidateChunkResult struct {
	index      int
	compressed []byte
	err        error
}

// writeSnapshotGzipParallelCandidate is a bounded, test-only candidate that
// writes ordered standard gzip members so the normal reader can verify parity.
func writeSnapshotGzipParallelCandidate(writer io.Writer, payload []byte, level, chunkSize, workerCount int) error {
	if writer == nil {
		return errors.New("snapshot gzip candidate writer is nil")
	}
	if chunkSize <= 0 {
		return fmt.Errorf("snapshot gzip candidate chunk size must be positive: %d", chunkSize)
	}
	if workerCount <= 0 {
		return fmt.Errorf("snapshot gzip candidate worker count must be positive: %d", workerCount)
	}

	chunkCount := 1
	if len(payload) > 0 {
		chunkCount = 1 + (len(payload)-1)/chunkSize
	}
	if workerCount > chunkCount {
		workerCount = chunkCount
	}

	jobs := make(chan int, workerCount)
	results := make(chan snapshotGzipCandidateChunkResult, workerCount)
	stop := make(chan struct{})
	var stopOnce sync.Once
	cancel := func() { stopOnce.Do(func() { close(stop) }) }

	var workerGroup sync.WaitGroup
	workerGroup.Add(workerCount)
	for worker := 0; worker < workerCount; worker++ {
		go func() {
			defer workerGroup.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				select {
				case <-stop:
					return
				case index, ok := <-jobs:
					if !ok {
						return
					}
					start := index * chunkSize
					end := start + chunkSize
					if end < start || end > len(payload) {
						end = len(payload)
					}
					compressed, err := compressSnapshotGzipCandidateMember(payload[start:end], level)
					result := snapshotGzipCandidateChunkResult{index: index, compressed: compressed, err: err}
					select {
					case results <- result:
					case <-stop:
						return
					}
				}
			}
		}()
	}
	defer func() {
		cancel()
		close(jobs)
		workerGroup.Wait()
	}()

	nextScheduled := 0
	for nextScheduled < workerCount {
		jobs <- nextScheduled
		nextScheduled++
	}
	pending := make(map[int][]byte, workerCount)
	nextChunk := 0
	for nextChunk < chunkCount {
		result := <-results
		if result.err != nil {
			return result.err
		}
		pending[result.index] = result.compressed
		for {
			compressed, ready := pending[nextChunk]
			if !ready {
				break
			}
			delete(pending, nextChunk)
			written, err := writer.Write(compressed)
			if err != nil {
				return err
			}
			if written != len(compressed) {
				return io.ErrShortWrite
			}
			nextChunk++
			if nextScheduled < chunkCount {
				jobs <- nextScheduled
				nextScheduled++
			}
		}
	}
	return nil
}

func compressSnapshotGzipCandidateMember(payload []byte, level int) ([]byte, error) {
	var compressed bytes.Buffer
	writer, err := gzip.NewWriterLevel(&compressed, level)
	if err != nil {
		return nil, err
	}
	if _, err := writer.Write(payload); err != nil {
		_ = writer.Close()
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return compressed.Bytes(), nil
}
