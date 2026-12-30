package hatCache

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"testing"
)

type entriesFailWriter struct {
	rec      *httptest.ResponseRecorder
	accept   int
	attempt  []byte
	writes   int
	statuses []int
}

func (w *entriesFailWriter) Header() http.Header { return w.rec.Header() }

func (w *entriesFailWriter) WriteHeader(code int) {
	w.statuses = append(w.statuses, code)
	w.rec.WriteHeader(code)
}

func (w *entriesFailWriter) Write(p []byte) (int, error) {
	w.writes++
	w.attempt = bytes.Clone(p)
	n, _ := w.rec.Write(p[:min(w.accept, len(p))])
	return n, io.ErrClosedPipe
}

func TestMonitoringEntriesRouteWire(t *testing.T) {
	ht := newTestTrie(t)
	ht.UpsertString("", "empty")
	ht.UpsertString("escape:<&>\n\u2028", "\xff\"\\日本語")
	for i := range 257 {
		ht.UpsertString(fmt.Sprintf("page:%03d", i), "hello")
	}
	handler := NewMonitoringHandler(ht, MonitoringOptions{}).Handler()
	for _, tc := range []struct {
		name, query  string
		status, rows int
	}{
		{"empty", "prefix=missing", 200, 0},
		{"emptyNext", "limit=1", 200, 1},
		{"emptyAfter", "limit=1&after_key=", 200, 1},
		{"escaped", "prefix=escape:", 200, 1},
		{"full", "prefix=page:&limit=256", 200, 256},
		{"last", "prefix=page:&limit=256&after_key=page:255", 200, 1},
		{"badLimit", "limit=bad", 400, 0},
		{"badCursor", "prefix=page:&after_key=other", 400, 0},
		{"canceled", "", 408, 0},
		{"method", "", 405, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/entries?"+tc.query, nil)
			switch tc.name {
			case "method":
				req.Method = http.MethodPost
			case "canceled":
				ctx, cancel := context.WithCancel(req.Context())
				cancel()
				req = req.WithContext(ctx)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			resp := rec.Result()
			defer resp.Body.Close()
			body := rec.Body.Bytes()
			if resp.StatusCode != tc.status || len(body) == 0 || body[len(body)-1] != '\n' {
				t.Fatalf("status=%d bytes=%d", resp.StatusCode, len(body))
			}
			if tc.status != http.StatusMethodNotAllowed {
				if resp.Header.Get("Content-Type") != "application/json" || !json.Valid(body) {
					t.Fatal("expected JSON response")
				}
			}
			if tc.status == http.StatusOK {
				var page struct {
					Entries []MonitoringEntry `json:"entries"`
					After   *string           `json:"after_key"`
					Next    *string           `json:"next_after_key"`
				}
				if err := json.Unmarshal(body, &page); err != nil || page.Entries == nil || len(page.Entries) != tc.rows {
					t.Fatalf("rows=%d error=%v", len(page.Entries), err)
				}
				if tc.name == "emptyAfter" && (page.After == nil || *page.After != "") ||
					tc.name == "emptyNext" && (page.Next == nil || *page.Next != "") ||
					tc.name == "full" && (page.Next == nil || *page.Next != "page:255") {
					t.Fatal("wrong cursor")
				}
				// Both builds must attempt the same complete response once,
				// even if the connection fails just before the newline.
				for _, accept := range []int{0, len(body) / 2, len(body) - 1} {
					w := &entriesFailWriter{rec: httptest.NewRecorder(), accept: accept}
					handler.ServeHTTP(w, httptest.NewRequest(req.Method, req.URL.String(), nil))
					got := w.rec.Result()
					got.Body.Close()
					if len(w.statuses) != 1 || w.statuses[0] != tc.status || got.StatusCode != tc.status ||
						!reflect.DeepEqual(got.Header, resp.Header) || w.writes != 1 ||
						!bytes.Equal(w.attempt, body) || !bytes.Equal(w.rec.Body.Bytes(), body[:accept]) {
						t.Fatalf("accept=%d statuses=%v writes=%d attempted=%d accepted=%d",
							accept, w.statuses, w.writes, len(w.attempt), w.rec.Body.Len())
					}
				}
			}
			if os.Getenv("HATRIE_ENTRIES_CAPTURE") == "1" {
				// JSON sorts header keys and preserves the raw body as base64.
				wire, err := json.Marshal([]any{tc.name, resp.StatusCode, resp.Header, body})
				if err != nil {
					t.Fatal(err)
				}
				t.Logf("entries-wire=%s", wire)
			}
		})
	}
}
