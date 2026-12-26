package hatCache

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestRPD101HTTP(t *testing.T) {
	trie := newTestTrie(t)
	journal, err := OpenCommandJournal(filepath.Join(t.TempDir(), "tail.journal"))
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	for i, width := range []int{3072, 63, 64, 127, 128, 4096} {
		req := CacheCommandRequest{Command: "SETSTR", Key: fmt.Sprintf("k%d", i), Value: strings.Repeat("v", width)}
		if response := journal.ExecuteCommand(trie, req); !response.OK {
			t.Fatal(response.Message)
		}
	}
	handler := NewMonitoringHandler(trie, MonitoringOptions{Journal: journal}).Handler()
	for _, tc := range []struct {
		after uint64
		limit int
	}{{0, 6}, {0, 1}, {1, 1}, {2, 1}, {1, 4}, {3, 2}, {5, 1}, {6, 1}} {
		path := fmt.Sprintf("/api/journal?after_sequence=%d&limit=%d", tc.after, tc.limit)
		t.Run(path, func(t *testing.T) {
			tail, err := journal.Tail(tc.after, tc.limit)
			if err != nil {
				t.Fatal(err)
			}
			want, err := marshalCommandJournalTailBinaryBufferedForTest(tail)
			if err != nil {
				t.Fatal(err)
			}
			request := httptest.NewRequest(http.MethodGet, path, nil)
			request.Header.Set("Accept", commandJournalTailBinaryContentType)
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, request)
			if w.Code != http.StatusOK || w.Header().Get("Content-Type") != commandJournalTailBinaryContentType ||
				w.Header().Get("Vary") != "Accept" || w.Header().Get("Content-Length") != strconv.Itoa(len(want)) ||
				!bytes.Equal(w.Body.Bytes(), want) {
				t.Fatalf("unexpected response status %d or binary envelope (%d bytes, want %d)", w.Code, w.Body.Len(), len(want))
			}
			got, err := decodeCommandJournalTailBinaryResponse(w.Body, int64(len(want)))
			if err != nil || got.HasMore != tail.HasMore || got.LastSequence != tail.LastSequence ||
				len(got.Entries) != len(tail.Entries) || got.Limit != tail.Limit {
				t.Fatalf("unexpected decoded page or error %v", err)
			}
		})
	}
}

var rpd101Response []byte

func BenchmarkRPD101Tail(b *testing.B) {
	for _, name := range rpd101Cases {
		b.Run(name, func(b *testing.B) {
			tail := rpd101Tail(name)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var err error
				rpd101Response, err = marshalCommandJournalTailBinary(tail)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
