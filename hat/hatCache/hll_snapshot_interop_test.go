package hatCache

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func checkSnapshotInterop(t *testing.T, family string, source *HatTrie, verify func(*testing.T, *HatTrie)) {
	// The paired fixture keeps each build's files for the opposite reader.
	save, load := os.Getenv("HATRIE_"+family+"_SAVE_DIR"), os.Getenv("HATRIE_"+family+"_LOAD_DIR")
	if save != "" && load != "" {
		t.Fatal("select one snapshot directory")
	}
	if save != "" {
		if err := os.Mkdir(save, 0700); err != nil {
			t.Fatal(err)
		}
	} else if load == "" {
		save = t.TempDir()
	}

	for _, format := range []SnapshotFormat{
		SnapshotFormatBinary, SnapshotFormatGzipBinary, SnapshotFormatGzipBestBinary,
		SnapshotFormatJSON, SnapshotFormatGzipJSON, SnapshotFormatGzipBestJSON,
	} {
		t.Run(string(format), func(t *testing.T) {
			path := filepath.Join(load, string(format))
			if save != "" {
				path = filepath.Join(save, string(format))
				if err := source.SaveSnapshotWithFormat(path, format); err != nil {
					t.Fatal(err)
				}
			}
			restored := newTestTrie(t)
			if err := restored.LoadSnapshot(path); err != nil {
				t.Fatal(err)
			}
			verify(t, restored)
		})
	}
}

func TestHyperLogLogSnapshotInterop(t *testing.T) {
	source := newTestTrie(t)
	type expected struct {
		info HyperLogLogInfo
		raw  []byte
	}
	want := make(map[string]expected)
	registers := func(ht *HatTrie, key string) []byte {
		value := ht.Get(key)
		if !value.IsHyperLogLog() {
			t.Fatalf("%s missing or wrong type", key)
		}
		ht.mu.RLock()
		defer ht.mu.RUnlock()
		return bytes.Clone(ht.hyperLogLogs.array[value.Index].hll.RawRegisters())
	}
	for p := minHyperLogLogPrecision; p <= maxHyperLogLogPrecision; p++ {
		for _, state := range []string{"lazy", "populated"} {
			key := fmt.Sprintf("hll-%d-%s", p, state)
			if err := source.UpsertHyperLogLog(key, p); err != nil {
				t.Fatal(err)
			}
			if state == "populated" {
				source.AddHyperLogLog(key, "alpha", "beta", "alpha", "gamma")
			}
			info, ok := source.HyperLogLogInfo(key)
			if !ok || info.Precision != p || (state == "populated" && info.Observations != 4) {
				t.Fatalf("invalid source %s", key)
			}
			want[key] = expected{info, registers(source, key)}
		}
	}
	checkSnapshotInterop(t, "HLL", source, func(t *testing.T, restored *HatTrie) {
		for key, expected := range want {
			info, ok := restored.HyperLogLogInfo(key)
			if !ok || info != expected.info || !bytes.Equal(registers(restored, key), expected.raw) {
				t.Fatalf("%s metadata or registers differ", key)
			}
		}
	})
}
