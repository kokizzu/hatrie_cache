# MZ-046 Frontier-Aware Cancellation

`hatPipeline.NewFrontierCancellation` creates an opt-in context that is
canceled when a named `FrontierRegistry` lower frontier reaches a requested
target. This lets a long-running query or pipeline stop after a freshness or
result frontier is satisfied without polling from the caller.

```go
guard, err := hatPipeline.NewFrontierCancellation(ctx, registry, "orders", 120)
if err != nil {
	return err
}
defer guard.Close()

err = runQuery(guard.Context())
if errors.Is(guard.Cause(), hatPipeline.ErrFrontierTargetReached) {
	// The requested freshness frontier was reached.
}
```

The constructor validates the registry and frontier ID synchronously. A
target already covered by the current frontier uses an immediate fast path
without starting a watcher. `Close` is idempotent; parent cancellation,
frontier removal, and registry closure are propagated through the returned
context. The helper is process-local and does not add persistence,
replication, or default query behavior.

## Measurements

The later matched current-primary run recorded in CP1743 compares the active
helper with manual `WaitUntil`, including `context.WithCancelCause` on both
sides. The original sample set and its corrected raw median are retained in
[BENCHMARK.md](BENCHMARK.md#mz-046-frontier-aware-cancellation).

| Path | Median time | Memory | Allocations | Relative CPU |
| --- | ---: | ---: | ---: | ---: |
| Manual `WaitUntil` + cause-aware context | 802.6 ns/op | 680 B/op | 12 | 1.00x |
| `FrontierCancellation` | 856.3 ns/op | 672 B/op | 9 | 1.07x |
| Already-reached fast path | 198.3 ns/op | 160 B/op | 3 | n/a |

The active path is 6.7% slower, while using 8 fewer bytes and 3 fewer
allocations. The already-reached path has no matched manual control. The helper
has no non-test in-repository caller, so these results do not qualify it as an
existing-path optimization. It remains opt-in and uses one goroutine per active
guard; callers should always call `Close` when the operation finishes before
the frontier does. The original branch SHA was rolled back for adding an
uncalled API without measured end-to-end work saved; do not retry it unchanged.
