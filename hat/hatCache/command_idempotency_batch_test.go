package hatCache

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"reflect"
	"strconv"
	"testing"
)

func TestCommandFingerprintWriterClearsPayload(t *testing.T) {
	check := func(req CacheCommandRequest, wantErr bool) {
		t.Helper()
		var w fingerprintWriter
		if err := encodeCommandFingerprint(&w, req); (err != nil) != wantErr {
			t.Fatalf("encode error %v, wantErr %t", err, wantErr)
		}
		if !reflect.DeepEqual(w.payload, commandIdempotencyFingerprintRequest{}) {
			t.Fatal("fingerprint writer retained request references")
		}
	}
	check(CacheCommandRequest{Command: "BATCH", Batch: []CacheCommandRequest{{
		Command: "SET", Key: "key", Values: []any{map[string]any{"nested": []byte("value")}},
	}}}, false)
	bad := CacheCommandRequest{Command: "BATCH", Batch: make([]CacheCommandRequest, 8)}
	bad.Batch[7].Values = []any{make(chan int)}
	check(bad, true)
}

func TestCommandIdempotencyBatchSplitWrites(t *testing.T) {
	data := []byte("{\"value\":\"end\\n\"}\n")
	want := sha256.Sum256(data[:len(data)-1])
	for i := 0; i <= len(data); i++ {
		var w fingerprintWriter
		for _, p := range [][]byte{data[:i], data[i:]} {
			if n, err := w.Write(p); err != nil || n != len(p) {
				t.Fatalf("write at %d: %d %v", i, n, err)
			}
		}
		if w.sum != want {
			t.Fatalf("split at %d changed fingerprint", i)
		}
	}
}

func TestCommandIdempotencyBatchEncodingBoundaries(t *testing.T) {
	for _, n := range []int{0, 1, 55, 56, 63, 64, 65, 512, 4096, 65536} {
		req := CacheCommandRequest{
			Command: " SET ", Key: " k ", IdempotencyKey: " receipt ",
			Value:       string(bytes.Repeat([]byte("x"), n)) + "\n\r\t<&>\u2028\u2029\xff",
			BinaryValue: []byte{0, 255, 10},
			Values:      []any{json.RawMessage(" [1,\n2] "), "end\n"},
		}
		want, err := json.Marshal(commandIdempotencyFingerprintRequestFrom(req, true))
		if err != nil {
			t.Fatal(err)
		}
		check, err := newCommandIdempotencyCheck(req)
		if err != nil || check.fingerprint != sha256.Sum256(want) {
			t.Fatalf("encoding mismatch at size %d: %v", n, err)
		}
	}
}

func TestCommandIdempotencyBatchPayload(t *testing.T) {
	for _, n := range []int{0, 1, 7, 8, 16, 64, 65, 9, 32, 8} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			t.Parallel()
			for i := range 12 {
				ttl := int64(i + 1)
				req := CacheCommandRequest{Command: " batch ", Atomic: true, IdempotencyKey: " outer ", Batch: make([]CacheCommandRequest, n)}
				for k := range req.Batch {
					req.Batch[k] = CacheCommandRequest{Command: " set ", Key: " k ", Value: strconv.Itoa(k), TTLSeconds: &ttl, IdempotencyKey: " child "}
				}
				if n > 0 && i%2 == 0 {
					req.Batch[0] = CacheCommandRequest{Command: "BATCH", Batch: []CacheCommandRequest{{
						Command: "PUTMAP", Key: "m", Pairs: map[string]any{"z": false, "a": "<&>"}, Values: []any{nil, []byte{1, 2}},
					}}}
				}
				want, err := json.Marshal(commandIdempotencyFingerprintRequestFrom(req, true))
				if err != nil {
					t.Fatal(err)
				}
				var data bytes.Buffer
				err = encodeCommandFingerprint(&data, req)
				if err != nil || !bytes.Equal(data.Bytes(), append(want, '\n')) {
					t.Fatalf("JSON mismatch at %d: %v", i, err)
				}
				check, err := newCommandIdempotencyCheck(req)
				if err != nil || !check.enabled || check.key != "outer" || check.fingerprint != sha256.Sum256(want) {
					t.Fatalf("fingerprint mismatch at %d: %v", i, err)
				}
				if n > 0 {
					req.Batch[n-1].Values = []any{make(chan int)}
					if _, err := newCommandIdempotencyCheck(req); err == nil || err.Error() != "hatriecache: cannot fingerprint idempotent command: json: unsupported type: chan int" {
						t.Fatalf("marshal error: %v", err)
					}
				}
			}
		})
	}
}

func nestedFingerprintBatch(fanouts ...int) CacheCommandRequest {
	var build func(int, string) CacheCommandRequest
	build = func(level int, key string) CacheCommandRequest {
		if level == len(fanouts) {
			return CacheCommandRequest{Command: "SET", Key: key, Value: key + "/value"}
		}
		req := CacheCommandRequest{Command: "BATCH", Key: key, Batch: make([]CacheCommandRequest, fanouts[level])}
		for i := range req.Batch {
			req.Batch[i] = build(level+1, key+"/"+strconv.Itoa(i))
		}
		return req
	}
	req := build(0, "root")
	req.Atomic = true
	req.IdempotencyKey = "nested-fingerprint"
	return req
}

func TestCommandIdempotencyNestedBatchFingerprintParity(t *testing.T) {
	for _, fanouts := range [][]int{{8, 8}, {8, 64}, {8, 8, 8}, {65, 8}, {8, 65}} {
		req := nestedFingerprintBatch(fanouts...)
		want, err := json.Marshal(commandIdempotencyFingerprintRequestFrom(req, true))
		if err != nil {
			t.Fatalf("fanouts %v reference marshal: %v", fanouts, err)
		}

		var data bytes.Buffer
		if err := encodeCommandFingerprint(&data, req); err != nil {
			t.Fatalf("fanouts %v encode: %v", fanouts, err)
		}
		if !bytes.Equal(data.Bytes(), append(want, '\n')) {
			t.Fatalf("fanouts %v JSON mismatch", fanouts)
		}
		check, err := newCommandIdempotencyCheck(req)
		if err != nil || !check.enabled || check.key != "nested-fingerprint" || check.fingerprint != sha256.Sum256(want) {
			t.Fatalf("fanouts %v fingerprint mismatch: %v", fanouts, err)
		}
	}

	bad := nestedFingerprintBatch(8, 8, 8)
	bad.Batch[3].Batch[4].Batch[5].Values = []any{make(chan int)}
	_, wantErr := json.Marshal(commandIdempotencyFingerprintRequestFrom(bad, true))
	if wantErr == nil {
		t.Fatal("reference marshal unexpectedly succeeded")
	}
	if _, err := newCommandIdempotencyCheck(bad); err == nil || err.Error() != "hatriecache: cannot fingerprint idempotent command: "+wantErr.Error() {
		t.Fatalf("nested marshal error = %v, want %v", err, wantErr)
	}
	if _, err := newCommandIdempotencyCheck(nestedFingerprintBatch(8, 8)); err != nil {
		t.Fatalf("valid fingerprint after nested error: %v", err)
	}
}

func TestCommandIdempotencyNestedBatchScratchClearsAndBounds(t *testing.T) {
	checkCleared := func(w *fingerprintWriter) {
		t.Helper()
		if !reflect.DeepEqual(w.payload, commandIdempotencyFingerprintRequest{}) {
			t.Fatal("fingerprint writer retained request payload")
		}
		if len(w.batchScratch.buffers) > maxFingerprintBatchScratchBuffers || w.batchScratch.items > maxFingerprintBatchScratchItems {
			t.Fatalf("batch scratch exceeded bound: buffers=%d items=%d", len(w.batchScratch.buffers), w.batchScratch.items)
		}
		items := 0
		for i, buffer := range w.batchScratch.buffers {
			if cap(buffer) > 64 {
				t.Fatalf("batch scratch buffer %d retained capacity %d", i, cap(buffer))
			}
			items += cap(buffer)
			for j, request := range buffer {
				if !reflect.DeepEqual(request, commandIdempotencyFingerprintRequest{}) {
					t.Fatalf("batch scratch retained request at %d/%d", i, j)
				}
			}
		}
		if items != w.batchScratch.items || w.batchScratch.next != 0 {
			t.Fatalf("batch scratch accounting = items %d/%d, next %d", w.batchScratch.items, items, w.batchScratch.next)
		}
	}

	var w fingerprintWriter
	if err := w.encode(nestedFingerprintBatch(8, 8, 8, 8)); err != nil {
		t.Fatalf("large nested batch: %v", err)
	}
	checkCleared(&w)

	bad := nestedFingerprintBatch(8, 8, 8)
	bad.Batch[3].Batch[4].Batch[5].Values = []any{make(chan int)}
	if err := w.encode(bad); err == nil {
		t.Fatal("nested unsupported value unexpectedly encoded")
	}
	checkCleared(&w)
}
