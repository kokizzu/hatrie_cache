package hatCache

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"strconv"
	"testing"
)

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
				data, err := marshalCommandFingerprint(req)
				if err != nil || !bytes.Equal(data, want) {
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
