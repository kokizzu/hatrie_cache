package hatTopology

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"strings"
	"testing"
)

// configWatchReadCursorSeek is a test-only lower-bound candidate. It keeps the
// production log unchanged until independent timing controls qualify it.
func configWatchReadCursorSeek(ctx context.Context, log *ConfigWatchLog, request ConfigWatchRequest) ([]ConfigWatchEvent, uint64, error) {
	if log == nil {
		return nil, request.AfterVersion, ErrConfigWatchNil
	}
	prefix, err := log.normalizePrefix(request.Prefix)
	if err != nil {
		return nil, request.AfterVersion, err
	}
	principal, err := log.authorize(ctx, request.Principal, ConfigWatchRead, prefix)
	if err != nil {
		return nil, request.AfterVersion, err
	}
	_ = principal
	limit, err := log.readLimit(request.Limit)
	if err != nil {
		return nil, request.AfterVersion, err
	}
	log.mu.Lock()
	defer log.mu.Unlock()
	if log.historySize == 0 || request.AfterVersion >= log.current {
		return nil, request.AfterVersion, nil
	}
	earliest := log.history[log.historyStart].Version
	if log.historyDropped && earliest > 0 && request.AfterVersion < earliest-1 {
		return nil, request.AfterVersion, &ConfigWatchGapError{
			AfterVersion:    request.AfterVersion,
			EarliestVersion: earliest,
			CurrentVersion:  log.current,
		}
	}
	start := sort.Search(log.historySize, func(offset int) bool {
		index := (log.historyStart + offset) % log.historyLimit
		return log.history[index].Version > request.AfterVersion
	})
	events := make([]ConfigWatchEvent, 0, min(limit, log.historySize))
	if prefix == "" {
		for offset := start; offset < log.historySize && len(events) < limit; offset++ {
			index := (log.historyStart + offset) % log.historyLimit
			events = append(events, cloneConfigWatchEvent(log.history[index]))
		}
		next := request.AfterVersion
		if len(events) > 0 {
			next = events[len(events)-1].Version
		}
		return events, next, nil
	}
	for offset := start; offset < log.historySize && len(events) < limit; offset++ {
		index := (log.historyStart + offset) % log.historyLimit
		event := log.history[index]
		request.AfterVersion = event.Version
		if !strings.HasPrefix(event.Key, prefix) {
			continue
		}
		events = append(events, cloneConfigWatchEvent(event))
	}
	next := request.AfterVersion
	if len(events) > 0 {
		next = events[len(events)-1].Version
	}
	return events, next, nil
}

func assertConfigWatchCursorSeekParity(t *testing.T, log *ConfigWatchLog, ctx context.Context, request ConfigWatchRequest) ([]ConfigWatchEvent, uint64, error) {
	t.Helper()
	wantEvents, wantCursor, wantErr := log.Read(ctx, request)
	gotEvents, gotCursor, gotErr := configWatchReadCursorSeek(ctx, log, request)
	if !reflect.DeepEqual(gotEvents, wantEvents) {
		t.Errorf("candidate events = %#v, live Read() events = %#v", gotEvents, wantEvents)
	}
	if gotCursor != wantCursor {
		t.Errorf("candidate cursor = %d, live Read() cursor = %d", gotCursor, wantCursor)
	}
	if !reflect.DeepEqual(gotErr, wantErr) {
		t.Errorf("candidate error = %#v, live Read() error = %#v", gotErr, wantErr)
	}
	return gotEvents, gotCursor, gotErr
}

func newConfigWatchCursorSeekLog(t *testing.T, historyLimit int, authorizer ConfigWatchAuthorizer) *ConfigWatchLog {
	t.Helper()
	log, err := NewConfigWatchLog(ConfigWatchOptions{HistoryLimit: historyLimit, Authorizer: authorizer})
	if err != nil {
		t.Fatalf("NewConfigWatchLog() error = %v", err)
	}
	return log
}

func publishConfigWatchCursorSeekEvents(t *testing.T, log *ConfigWatchLog, events ...ConfigWatchEvent) {
	t.Helper()
	for _, event := range events {
		if err := log.Publish(context.Background(), "ops", event); err != nil {
			t.Fatalf("Publish(%d) error = %v", event.Version, err)
		}
	}
}

func TestConfigWatchCursorSeekParityWrappedHistory(t *testing.T) {
	log := newConfigWatchCursorSeekLog(t, 3, func(context.Context, ConfigWatchAuthorization) error { return nil })
	publishConfigWatchCursorSeekEvents(t, log,
		ConfigWatchEvent{Version: 2, Source: "node-a", Key: "feature/old"},
		ConfigWatchEvent{Version: 5, Source: "node-a", Key: "feature/a"},
		ConfigWatchEvent{Version: 13, Source: "node-a", Key: "other/a"},
		ConfigWatchEvent{Version: 21, Source: "node-a", Key: "feature/b"},
	)
	if log.historyStart == 0 || log.historySize != 3 {
		t.Fatalf("fixture ring start=%d size=%d, want wrapped ring of size 3", log.historyStart, log.historySize)
	}

	tests := []struct {
		name    string
		request ConfigWatchRequest
	}{
		{name: "whole-after-earliest-minus-one", request: ConfigWatchRequest{Principal: "ops", AfterVersion: 4, Limit: 1}},
		{name: "whole-version-gap", request: ConfigWatchRequest{Principal: "ops", AfterVersion: 12, Limit: 2}},
		{name: "whole-middle-cursor", request: ConfigWatchRequest{Principal: "ops", AfterVersion: 5, Limit: 1}},
		{name: "empty-prefix-normalizes-to-whole", request: ConfigWatchRequest{Principal: "ops", Prefix: "  ", AfterVersion: 12, Limit: 2}},
		{name: "prefix-skips-nonmatch-before-match", request: ConfigWatchRequest{Principal: "ops", Prefix: "feature/", AfterVersion: 5, Limit: 1}},
		{name: "prefix-limit-stops-at-last-match", request: ConfigWatchRequest{Principal: "ops", Prefix: "feature/", AfterVersion: 4, Limit: 1}},
		{name: "nonmatching-prefix-advances-cursor", request: ConfigWatchRequest{Principal: "ops", Prefix: "missing/", AfterVersion: 5, Limit: 2}},
		{name: "history-gap", request: ConfigWatchRequest{Principal: "ops", AfterVersion: 3, Limit: 2}},
		{name: "current-version-no-op", request: ConfigWatchRequest{Principal: "ops", AfterVersion: 21, Limit: 2}},
		{name: "invalid-limit", request: ConfigWatchRequest{Principal: "ops", AfterVersion: 5, Limit: MaxConfigWatchReadLimit + 1}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assertConfigWatchCursorSeekParity(t, log, context.Background(), test.request)
		})
	}
}

func TestConfigWatchCursorSeekParityEmptyHistory(t *testing.T) {
	log := newConfigWatchCursorSeekLog(t, 4, func(context.Context, ConfigWatchAuthorization) error { return nil })
	for _, request := range []ConfigWatchRequest{
		{Principal: "ops"},
		{Principal: "ops", Prefix: "feature/", AfterVersion: 12, Limit: 2},
	} {
		assertConfigWatchCursorSeekParity(t, log, context.Background(), request)
	}
}

func TestConfigWatchCursorSeekParityAuthorizationAndContextErrors(t *testing.T) {
	denied := errors.New("cursor seek access denied")
	log := newConfigWatchCursorSeekLog(t, 2, func(_ context.Context, authorization ConfigWatchAuthorization) error {
		if authorization.Principal == "denied" {
			return denied
		}
		return nil
	})
	assertConfigWatchCursorSeekParity(t, log, context.Background(), ConfigWatchRequest{Principal: "denied", Prefix: "feature/"})
	assertConfigWatchCursorSeekParity(t, log, nil, ConfigWatchRequest{Principal: "ops"})
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	assertConfigWatchCursorSeekParity(t, log, canceled, ConfigWatchRequest{Principal: "ops"})
	assertConfigWatchCursorSeekParity(t, nil, context.Background(), ConfigWatchRequest{Principal: "ops", AfterVersion: 99})
}

func TestConfigWatchCursorSeekParityClonesReturnedValues(t *testing.T) {
	log := newConfigWatchCursorSeekLog(t, 2, func(context.Context, ConfigWatchAuthorization) error { return nil })
	publishConfigWatchCursorSeekEvents(t, log, ConfigWatchEvent{
		Version: 1,
		Source:  "node-a",
		Key:     "feature/value",
		Value:   []byte("abc"),
	})
	events, _, err := assertConfigWatchCursorSeekParity(t, log, context.Background(), ConfigWatchRequest{Principal: "ops", Limit: 1})
	if err != nil || len(events) != 1 {
		t.Fatalf("parity read events=%#v err=%v, want one event", events, err)
	}
	events[0].Value[0] = 'x'
	if got := string(log.history[log.historyStart].Value); got != "abc" {
		t.Fatalf("mutating candidate result changed retained value to %q, want abc", got)
	}
	readEvents, _, err := log.Read(context.Background(), ConfigWatchRequest{Principal: "ops", Limit: 1})
	if err != nil || len(readEvents) != 1 || string(readEvents[0].Value) != "abc" {
		t.Fatalf("live Read() after candidate result mutation = %#v err=%v, want abc", readEvents, err)
	}
}
