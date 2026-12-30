package hatCache

import (
	"os"
	"reflect"
	"runtime"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

type restoreClocks struct {
	start time.Time
	begin int64
	cpu   int64
	wall  int64
}

func restoreProcessTime() int64 {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_PROCESS_CPUTIME_ID, &ts); err != nil {
		panic(err)
	}
	return ts.Nano()
}

func (c *restoreClocks) StartTimer() {
	c.start = time.Now()
	c.begin = restoreProcessTime()
}

func (c *restoreClocks) StopTimer() {
	c.cpu += restoreProcessTime() - c.begin
	c.wall += time.Since(c.start).Nanoseconds()
}

func TestRestoreProcessClocks(t *testing.T) {
	if os.Getenv("HATRIE_RESTORE_CLOCKS") != "1" {
		t.Skip("use make check-restore-process-controls")
	}
	if runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("require one P")
	}
	for _, path := range []string{"storage", "replication"} {
		for _, entry := range denseDecodeEntries() {
			encode := marshalLevelDBEntryBinary
			reference := referenceDenseStringDecode
			actual := unmarshalLevelDBEntryBinary
			if path == "replication" {
				encode = marshalReplicationValueBinary
				reference = func(data []byte) (snapshotEntry, error) { return referenceReplicationDecode(entry.Key, data) }
				actual = func(data []byte) (snapshotEntry, error) { return unmarshalReplicationValueBinary(entry.Key, data) }
			}
			raw, err := encode(entry)
			if err != nil {
				t.Fatal(err)
			}
			want, err := reference(raw)
			if err != nil {
				t.Fatal(err)
			}
			got, err := actual(raw)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatal("warmup mismatch", path, entry.Key)
			}
			n := 4096
			switch entry.Type {
			case "string", "bytes", "counter":
				n = 65536
			}
			var clock restoreClocks
			clock.StartTimer()
			for range n {
				got, err = actual(raw)
				if err != nil {
					t.Fatal(err)
				}
			}
			clock.StopTimer()
			if !reflect.DeepEqual(got, want) {
				t.Fatal("decode mismatch", path, entry.Key)
			}
			t.Logf("clock %s/%s %d %d %d", path, entry.Key, n, clock.cpu, clock.wall)
		}
	}
	for _, suite := range []string{"strings", "mixed"} {
		mixed := suite == "mixed"
		restoreStaleStoreCases(func(name string, backend StorageBackend, parts, stale int) {
			t.Run(suite+"/"+name, func(t *testing.T) {
				store, keys := restoreStaleStoreFixture(t, backend, mixed)
				restoreStaleStoreOnce(t, store, keys, parts, stale, mixed, nil)
				var clock restoreClocks
				for range 8 {
					restoreStaleStoreOnce(t, store, keys, parts, stale, mixed, &clock)
				}
				t.Logf("clock %s/%s 8 %d %d", suite, name, clock.cpu, clock.wall)
			})
		})
	}
}
