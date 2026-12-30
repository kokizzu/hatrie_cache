package hatCache

import (
	"bytes"
	"encoding/base64"
	"testing"
)

func TestRPD216SparseReplication(t *testing.T) {
	for _, n := range []int{1, 2, 16, 256} {
		checkSparseReplication(t, n)
	}
}

func checkSparseReplication(t *testing.T, n int) {
	t.Helper()
	ht := CreateHatTrie()
	defer ht.Destroy()
	const key = "sparse"
	ht.UpsertSparseBitset(key)
	for i := range n {
		if ht.AddSparseBitset(key, uint64(i)<<16|7) != 1 {
			t.Fatalf("failed to add container %d", i)
		}
	}
	ht.mu.Lock()
	entry, err := ht.snapshotEntryWithoutStatsLocked(Entry{Key: key, Value: ht.peekCachedLocked(key)})
	ht.mu.Unlock()
	if err != nil || entry.SparseBitset == nil || len(entry.SparseBitset.Containers) != n {
		t.Fatalf("expected %d containers, err=%v", n, err)
	}
	prefix := []byte("prefix")
	want, err := appendReplicationValueBinaryBufferedForTest(bytes.Clone(prefix), entry)
	if err != nil {
		t.Fatal(err)
	}
	// A late corrupt payload must leave even the unused destination capacity alone
	// on the validated path. The canonical writer has a different scratch contract.
	buf := bytes.Repeat([]byte{0xad}, len(want)+64)
	copy(buf, prefix)
	dst := buf[:len(prefix)]
	last := &entry.SparseBitset.Containers[n-1]
	original := last.Values
	last.Values = "BwA=!!!!"
	before := bytes.Clone(buf)
	got, err := appendReplicationValueBinary(dst, entry)
	_, wantErr := base64.StdEncoding.DecodeString(last.Values)
	if err != wantErr || err == nil || len(got) != len(dst) || &got[0] != &dst[0] || !bytes.Equal(before, buf) {
		t.Fatalf("containers=%d invalid destination or error %v, want %v", n, err, wantErr)
	}
	last.Values = original
	check := func(out []byte, err error) {
		if err != nil || !bytes.Equal(out, want) || &out[0] != &dst[0] {
			t.Fatalf("containers=%d output or reuse mismatch, err=%v", n, err)
		}
	}
	live := func() {
		out, found, err := ht.appendCommandDumpEntryBinaryWithoutStats(dst, key)
		if !found {
			t.Fatal("missing live key")
		}
		check(out, err)
	}
	canonical := func() { check(appendCanonicalReplicationValueBinary(dst, entry)) }
	prepared := func() { check(appendReplicationValueBinary(dst, entry)) }
	live()
	canonical()
	prepared()
	last.Values = original + "\r\n"
	canonical()
	prepared()
	last.Values = original
	a := testing.AllocsPerRun(100, live)
	b := testing.AllocsPerRun(100, canonical)
	c := testing.AllocsPerRun(100, prepared)
	last.Values = original + "\r\n"
	d := testing.AllocsPerRun(100, canonical)
	t.Logf("RPD216 containers=%d live=%g canonical=%g prepared=%g newline=%g", n, a, b, c, d)
}
