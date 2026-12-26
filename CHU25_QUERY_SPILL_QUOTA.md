# CH-U25 Query Spill Quota

## SQL query execution

To cap live spill bytes across operators in one SQL query, configure
`hatSql.SQLQueryOptions.MaxQuerySpillBytes` together with the usual
operator settings. For example, for a sort with a caller-provided
temporary directory, use the following options.

```go
options := hatSql.SQLQueryOptions{
    SpillDirectory:     directory,
    MaxSortBytes:       1 << 20,
    MaxSpillBytes:      8 << 20,
    MaxQuerySpillBytes: 12 << 20,
}
```

Here a sort has an 8 MiB spill ceiling. All cooperating spill writers
in the query share 12 MiB. Zero disables the query-wide cap and keeps
the operator limits. A negative query cap fails option validation.

`sqlSpillBudgetWriter.Write` checks the operator budget first. If the
query quota rejects the write, the operator gets its reservation back.
A short write refunds unwritten bytes to both budgets. The query ledger
keeps the written bytes charged to the file until removal succeeds or
the file is already absent. A writer never waits for another operator
to release capacity. For example, if three bytes were written against a
seven-byte query limit, another writer can still write four bytes.

Run `make test-chu25-query-spill-quota` for the SQL checks. The
[SQL benchmark](BENCHMARK.md#chu25-query-wide-spill-quota) measures
external sorting with and without this ledger. Its timing difference
was within storage noise.

## Standalone reservations

Use this separate API when application code owns the reservation and
needs to queue for capacity. SQL maintains its own per-query ledger.

`hat/hatSpill` provides an importable, opt-in byte budget for temporary query
spill files and other bounded scratch storage.

```go
budget := hatSpill.NewBudget(512 << 20)
lease, err := budget.Reserve(ctx, chunkBytes)
if err != nil {
	return err
}
defer lease.Release()
```

Reservations are FIFO, reject requests larger than a finite limit, remove
canceled waiters, and never exceed the configured byte count. `TryReserve`
supports non-blocking execution. `Close` rejects new work and unblocks queued
waiters. Copies of a `Reservation` share an idempotent release token.

A limit of zero means unlimited accounting and is useful as a compatibility
default. The caller still owns temporary-file deletion and must release every
active reservation; this package does not claim durable recovery after a
process crash. `Snapshot` exposes bounded usage and queue diagnostics.

The quota path is intentionally opt in. The measured uncontended reservation
cost is about 19.74 ns/op, 4 B/op, and one allocation on the benchmark host;
the raw atomic counter baseline is about 3.57 ns/op with no allocation. A
snapshot costs about 22.03 ns/op with no allocation.
See the [standalone benchmark](BENCHMARK.md#ch-u25-query-spill-quota)
and run `make test-chu25` for the reservation checks.
