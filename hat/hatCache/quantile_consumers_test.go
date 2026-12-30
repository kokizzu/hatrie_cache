package hatCache

import (
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
)

func TestQuantileSizeConsumers(t *testing.T) {
	for _, tc := range []struct {
		name    string
		epsilon float64
		count   int
		size    int64
		preview string
	}{
		{"empty", DefaultQuantileSketchEpsilon, 0, 39, "0 samples, 0 summary points"},
		{"one", DefaultQuantileSketchEpsilon, 1, 69, "1 samples, 1 summary points"},
		{"compressed", DefaultQuantileSketchEpsilon, 4096, 4390, "4096 samples, 129 summary points"},
		{"wide", minQuantileSketchEpsilon, 4096, 134101, "4096 samples, 4096 summary points"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, err := OpenLevelDBStore(filepath.Join(t.TempDir(), "cache.leveldb"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := store.Close(); err != nil {
					t.Error(err)
				}
			})
			ht := newTestTrie(t)
			const key = "latency"
			if err := ht.UpsertQuantileSketch(key, tc.epsilon); err != nil {
				t.Fatal(err)
			}
			if tc.count > 0 {
				values := make([]float64, tc.count)
				for i := range values {
					values[i] = float64(i * 997 % 4096)
				}
				if tc.count == 1 {
					values[0] = 42
				}
				if _, err := ht.AddQuantileSketchChecked(key, values[0], values[1:]...); err != nil {
					t.Fatal(err)
				}
			}
			dump := func() string {
				t.Helper()
				value, ok, err := ht.commandDumpEntry(key)
				if err != nil || !ok || value == "" {
					t.Fatalf("dump ok=%v err=%v", ok, err)
				}
				return value
			}
			before := dump()
			handler := NewMonitoringHandler(ht, MonitoringOptions{}).Handler()
			preview := func() string {
				t.Helper()
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/entries?prefix=latency", nil))
				var page MonitoringEntriesResponse
				want := MonitoringEntry{Key: key, Type: "quantile_sketch", SizeBytes: tc.size, ValuePreview: tc.preview}
				if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &page) != nil ||
					len(page.Entries) != 1 || page.Entries[0] != want {
					t.Fatalf("unexpected preview %d %s", rec.Code, rec.Body.String())
				}
				return rec.Body.String()
			}
			body := preview()
			at, err := store.SpillCold(ht, LevelDBSpillOptions{MaxHotBytes: tc.size})
			if err != nil || at.KeysSpilled != 0 || at.HotBytesBefore != tc.size || at.HotBytesAfter != tc.size || dump() != before {
				t.Fatalf("at cap: %+v, %v", at, err)
			}
			below, err := store.SpillCold(ht, LevelDBSpillOptions{MaxHotBytes: tc.size - 1})
			if err != nil || below.KeysSpilled != 1 || below.HotBytesBefore != tc.size ||
				below.BytesSpilled != tc.size || below.HotBytesAfter != 0 {
				t.Fatalf("below cap: %+v, %v", below, err)
			}
			info, ok, err := ht.QuantileSketchInfoChecked(key)
			if err != nil || !ok || info.EncodedBytes != tc.size || preview() != body || dump() != before {
				t.Fatalf("hydrated state differs: %+v, %v", info, err)
			}
			t.Logf("quantile-consumer %s %d %x %x", tc.name, below.BytesSpilled,
				sha256.Sum256([]byte(body)), sha256.Sum256([]byte(before)))
		})
	}
}
