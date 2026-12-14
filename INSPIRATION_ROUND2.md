# Product Inspiration Round 2

This is a second, concrete backlog of capabilities inspired by ClickHouse,
Materialize, and Tarantool. The first broad inventory is in
[INSPIRATION.md](INSPIRATION.md); its current audit marks the previously
identified items adopted or deliberately deferred. The items below are
additional capabilities that were not represented as a named, verified
capability in the current code audit.

`[ ]` means pending. An item becomes `[x]` only after a focused test is written
first, the implementation is measured, broader verification passes, and the
change is published. A measured regression or unacceptable tradeoff becomes
`[-]` with the raw result recorded in [BENCHMARK.md](BENCHMARK.md). Automatic
sharding remains out of scope by default; regional partitioning and explicit
operator control remain the preferred deployment model.

## Research Sources

- [ClickHouse feature journey](https://clickhouse.com/clickhouse/feature-journey)
- [ClickHouse query cache and concurrency guidance](https://clickhouse.com/resources/engineering/high-concurrency-sizing-user-analytics)
- [ClickHouse lightweight updates](https://clickhouse.com/blog/updates-in-clickhouse-2-sql-style-updates)
- [Materialize SUBSCRIBE](https://materialize.com/docs/sql/subscribe/)
- [Materialize durable subscriptions](https://materialize.com/docs/transform-data/patterns/durable-subscriptions/)
- [Materialize optimization and indexes](https://materialize.com/docs/transform-data/optimization/)
- [Materialize concepts](https://materialize.com/docs/fundamentals/concepts/)
- [Tarantool platform documentation](https://www.tarantool.io/en/doc/latest/singlepage/)
- [Tarantool synchronous replication](https://www.tarantool.io/en/doc/latest/book/replication/repl_sync/)
- [Tarantool automated leader election](https://www.tarantool.io/en/doc/latest/book/replication/repl_leader_elect/)
- [Tarantool indexes](https://www.tarantool.io/en/doc/latest/book/box/box_space/index/)

## ClickHouse: 50 Additional Ideas

- [-] C201 Adaptive asynchronous-insert flush timeout based on arrival rate. Rejected after the end-to-end 64-concurrent-command benchmark measured `432-478 us/op`, `67,0xx B/op`, and `334 allocs/op` versus the existing static worker at `158-164 us/op`, `66,5xx B/op`, and `331 allocs/op`; the adaptive path was about 2.8-3.0x slower. See [BENCHMARK.md](BENCHMARK.md#c201-rejected-adaptive-asynchronous-batch-flush).
- [x] C202 Per-shard asynchronous-insert buffer affinity to reduce cross-shard coordination. Implemented as explicit `hatPipeline.PartitionedAsyncBatcher`; see [C202_PARTITIONED_ASYNC_BATCHER.md](C202_PARTITIONED_ASYNC_BATCHER.md) and [BENCHMARK.md](BENCHMARK.md#c202-partition-affine-asynchronous-batching).
- [x] C203 Explicit `wait_for_async_insert` durability modes with visible acknowledgment semantics. Implemented for opt-in HTTP async commands; omitted/`0` preserves `202` admission and `1` waits for durable-and-applied completion. See [CHU03_ASYNC_INSERT_ACK_MODES.md](CHU03_ASYNC_INSERT_ACK_MODES.md).
- [x] C204 Idempotency-token propagation across asynchronous inserts and dependent materialized views. Implemented through incremental projections and refreshed materialized-view status; see [C204_PROJECTION_IDEMPOTENCY.md](C204_PROJECTION_IDEMPOTENCY.md) and [BENCHMARK.md](BENCHMARK.md#c204-projection-idempotency-metadata).
- [x] C205 Query-cache controls scoped to individual subqueries; see [C205_SUBQUERY_RESULT_CACHE.md](C205_SUBQUERY_RESULT_CACHE.md) and [BENCHMARK.md](BENCHMARK.md#c205-subquery-result-cache).
- [x] C206 Query-cache eligibility checks that reject nondeterministic expressions; verified in [C206_QUERY_CACHE_ELIGIBILITY.md](C206_QUERY_CACHE_ELIGIBILITY.md).
- [x] C207 Query-condition cache with data-generation invalidation for repeated filters; verified in [C207_QUERY_CONDITION_CACHE.md](C207_QUERY_CONDITION_CACHE.md).
- [x] C208 Query-cache hit, miss, bypass, and eviction metrics via `ResultCache`; see [C208_RESULT_CACHE_METRICS.md](C208_RESULT_CACHE_METRICS.md).
- [x] C209 Automatic basic column statistics for row count, null count, min, and max via `TypedTable.Stats()`; see [C209_TYPED_TABLE_STATS.md](C209_TYPED_TABLE_STATS.md).
- [x] C210 Compact histograms for cardinality and selectivity estimates via `TypedTable.Histogram()`; see [C210_TYPED_TABLE_HISTOGRAM.md](C210_TYPED_TABLE_HISTOGRAM.md).
- [x] C211 Statistics-driven join-order selection with deterministic fallback via `SourceCardinalityResolver`; see [C211_STATISTICS_JOIN_ORDER.md](C211_STATISTICS_JOIN_ORDER.md).
- [x] C212 Precomputed typed join probe keys for hot hash-table paths; numeric and boolean probes avoid canonical-string allocation, while strings retain the native map path; architecture-specific software prefetch remains intentionally deferred. See [C212_PRECOMPUTED_JOIN_HASH.md](C212_PRECOMPUTED_JOIN_HASH.md).
- [x] C213 Cached compiled SQL plan handles with bounded entry and estimated-byte memory; opt-in through `SQLQueryOptions.CompiledCache`. Machine-code JIT remains intentionally out of scope. See [C213_COMPILED_PLAN_CACHE.md](C213_COMPILED_PLAN_CACHE.md).
- [x] C214 Resource-bounded WebAssembly UDF execution; see [C214_BOUNDED_WASM_UDF.md](C214_BOUNDED_WASM_UDF.md).
- [x] C215 External dictionary reloads with TTL and last-known-good retention; see [SQL_EXTERNAL_DICTIONARIES.md](SQL_EXTERNAL_DICTIONARIES.md).
- [x] C216 Dictionary layout selection based on key cardinality and lookup shape; see [C216_COLUMNAR_DICTIONARY_SHAPES.md](C216_COLUMNAR_DICTIONARY_SHAPES.md).
- [x] C217 Time-series `WITH FILL` gap generation over ordered results; see [WITH_FILL.md](WITH_FILL.md).
- [x] C218 Interpolation policies for filled time-series values; see [C218_WITH_FILL_INTERPOLATION.md](C218_WITH_FILL_INTERPOLATION.md).
- [x] C219 Per-group `LIMIT BY` execution with bounded memory; see [SQL_LIMIT_BY.md](SQL_LIMIT_BY.md) and [BENCHMARK.md#sql-limit-by](BENCHMARK.md#sql-limit-by).
- [x] C220 Post-window `QUALIFY` filtering over projected window rows; selected window aliases are evaluated before `DISTINCT`, `ORDER BY`, and `LIMIT`; see [C220_QUALIFY.md](C220_QUALIFY.md).
- [x] C221 `WITH TIES` limit semantics for deterministic boundary results; see [LIMIT_WITH_TIES.md](LIMIT_WITH_TIES.md) and [BENCHMARK.md#limit-with-ties](BENCHMARK.md#limit-with-ties).
- [x] C222 Approximate top-K aggregation with mergeable bounded state; importable `hatCache.TopK.Merge`, HAG1 aggregate-state round trips, and `HatTrie.MergeTopK` provide bounded partition-state union without changing existing command defaults. SQL planner integration remains open.
- [x] C223 Mergeable approximate distinct and quantile aggregate states; importable HLL, Count-Min, and TDigest states support validated partition merges and compact transfer. SQL aggregate `State`/`Merge` syntax remains open.
- [x] C223a Mergeable HyperLogLog partial state; `HyperLogLog.Merge` combines same-precision partition states with per-register maxima, supports zero-value receiver adoption, and rejects invalid or mismatched states without mutation. SQL `State`/`Merge` syntax remains open under C223.
- [x] C223d Compact mergeable TDigest aggregate state; fixed-width centroid payloads use HAG1 framing, validate compression/count/order/finite values, and support atomic merge-from-wire without changing existing defaults. An existing large-input centroid-bound mismatch remains a separate compaction task.
- [x] C223b Mergeable Count-Min Sketch partial state; exported `CountMinSketch` snapshots merge same-shape counter matrices with saturating addition, and `HatTrie.MergeCountMinSketch` imports an owned state without changing existing command defaults. SQL `State`/`Merge` syntax remains open under C223.
- [x] C223c Versioned partial aggregate envelopes; importable HLL and Count-Min state APIs now use bounded, checksummed HAG1 frames with compact raw-register/counter payloads, explicit kind/version metadata, and strict decoder validation. SQL `State`/`Merge` integration remains open under C223.
- [x] C224 `argMax` and `argMin` aggregate states with deterministic tie handling; see [SQL_ARG_EXTREME.md](SQL_ARG_EXTREME.md) and [BENCHMARK.md#sql-argmax-and-argmin](BENCHMARK.md#sql-argmax-and-argmin).
- [x] C225 Incremental window-frame state for repeated ordered windows; see [INCREMENTAL_FRAME_WINDOW.md](INCREMENTAL_FRAME_WINDOW.md) and [BENCHMARK.md#m065d-incremental-frame-windows](BENCHMARK.md#m065d-incremental-frame-windows).
- [x] C226 Grace-hash join spilling with bounded disk runs is covered by the partitioned spill hash-join path; see [C229_JOIN_OVERFLOW_POLICY.md](C229_JOIN_OVERFLOW_POLICY.md) and [BENCHMARK.md#c229-join-overflow-policy](BENCHMARK.md#c229-join-overflow-policy).
- [x] C227 External aggregation spilling with merge-time memory limits; `SQLQueryOptions.MaxGroupMergeBytes` bounds the decoded spill-reader frontier, stays off by default, and cleans temporary files on rejection. See [C227_GROUP_MERGE_BUDGET.md](C227_GROUP_MERGE_BUDGET.md) and [BENCHMARK.md#c227-external-group-merge-memory-budget](BENCHMARK.md#c227-external-group-merge-memory-budget).
- [x] C228 External sort spilling with stable run ordering; see [CHU02_EXTERNAL_ORDER_SPILL.md](CHU02_EXTERNAL_ORDER_SPILL.md) and [BENCHMARK.md#ch-u02-external-order-by-spill](BENCHMARK.md#ch-u02-external-order-by-spill).
- [x] C229 Explicit join overflow policy for auto, reject, and bounded spill; truncation remains intentionally unsupported to preserve SQL correctness. See [C229_JOIN_OVERFLOW_POLICY.md](C229_JOIN_OVERFLOW_POLICY.md) and [BENCHMARK.md#c229-join-overflow-policy](BENCHMARK.md#c229-join-overflow-policy).
- [x] C230 Memory-overcommit wait queues before query cancellation; see
  [C230_MEMORY_OVERCOMMIT.md](C230_MEMORY_OVERCOMMIT.md) and the measurements in
  [BENCHMARK.md](BENCHMARK.md#c230-memory-overcommit-admission).
- [x] C231 Workload groups with per-class concurrency and memory budgets; see [C231_MEMORY_ADMISSION.md](C231_MEMORY_ADMISSION.md) and [BENCHMARK.md](BENCHMARK.md#c231-workload-memory-admission).
- [x] C232 Query-complexity limits for rows, joins, and intermediate results.
- [x] C233 Per-query CPU-time budgets with cooperative cancellation; see [C233_CPU_TIME_BUDGET.md](C233_CPU_TIME_BUDGET.md) and [BENCHMARK.md](BENCHMARK.md#c233-cpu-time-budget).
- [x] C234 Query profiler records for stage elapsed time, bytes, and optional query-boundary allocations; see [C234_QUERY_PROFILER.md](C234_QUERY_PROFILER.md) and [BENCHMARK.md](BENCHMARK.md#c234-automatic-query-profiler).
- [x] C235 Read/write task profiler aggregation by table part and column. See [C235_TASK_PROFILER.md](C235_TASK_PROFILER.md).
- [x] C236 Explain output for data-skipping-index decisions and rejected marks is implemented for selected JSON-path skip indexes; see [CHU49_SKIP_INDEX_EXPLAIN.md](CHU49_SKIP_INDEX_EXPLAIN.md) and [BENCHMARK.md#ch-u49-skip-index-explain-diagnostics](BENCHMARK.md#ch-u49-skip-index-explain-diagnostics).
- [x] C237 Explain output for projection selection and estimated I/O cost; see [C237_PROJECTION_EXPLAIN.md](C237_PROJECTION_EXPLAIN.md) and [BENCHMARK.md](BENCHMARK.md#c237-projection-selection-explain).
- [x] C238 Mutation queue progress with rows remaining and elapsed estimates is implemented as derived, read-time fields on `hatSql.MutationSnapshot`; the opt-in controller hot path and defaults remain unchanged. See [C238_MUTATION_PROGRESS.md](C238_MUTATION_PROGRESS.md).
- [x] C239 Part-merge backlog, amplification, and age metrics. See [C239_COMPACTION_METRICS.md](C239_COMPACTION_METRICS.md).
- [x] C240 Read-only backup database attachment for querying backup parts in place. See [C240_READ_ONLY_BACKUP_ATTACHMENT.md](C240_READ_ONLY_BACKUP_ATTACHMENT.md).
- [x] C241 Incremental backup chunk deduplication across snapshots; see [C241_INCREMENTAL_CHUNK_DEDUP.md](C241_INCREMENTAL_CHUNK_DEDUP.md) and the paired measurements in [BENCHMARK.md](BENCHMARK.md#c241-incremental-backup-chunk-deduplication).
- [x] C242 Parallel restore of independent parts with bounded concurrency. See [C242_PARALLEL_RESTORE.md](C242_PARALLEL_RESTORE.md) and [BENCHMARK.md](BENCHMARK.md#c242-bounded-parallel-restore).
- [x] C243 Remote-part read-through caching with immutable checksum keys is implemented by `hatStorage.RemotePartCache`. See [C243_REMOTE_PART_CACHE.md](C243_REMOTE_PART_CACHE.md), [REMOTE_PART_CACHE.md](REMOTE_PART_CACHE.md), and [BENCHMARK.md](BENCHMARK.md#c243-remote-part-read-through-cache).
- [x] C244 Local cache reuse validated by part and column checksums is implemented by the opt-in `hatMerkle.PartManifest`. See [C244_LOCAL_CACHE_REUSE.md](C244_LOCAL_CACHE_REUSE.md) and [BENCHMARK.md](BENCHMARK.md#c244-local-cache-reuse-validation).
- [x] C245 Vertical TTL deletion that reads only the deletion mask and key columns is implemented as an opt-in `hatDataStructure.PersistentDeleteBitmap` operation with a reusable zero-allocation buffer form. See [C245_VERTICAL_TTL_DELETE.md](C245_VERTICAL_TTL_DELETE.md) and [BENCHMARK.md](BENCHMARK.md#c245-vertical-ttl-deletion).
- [x] C246 TTL-driven recompression policies separate from row deletion are implemented as an opt-in `hatDataStructure.TTLRecompressionPolicy` and `TupleCompressor.RecompressIfDue`. See [C246_TTL_RECOMPRESSION.md](C246_TTL_RECOMPRESSION.md) and [BENCHMARK.md](BENCHMARK.md#c246-ttl-driven-recompression).
- [x] C247 Adaptive `uint64` delta and Gorilla `float64` compression with raw fallback are implemented as opt-in `hatDataStructure` codecs; ALP-style floating-point compression remains open. See [C247_UINT64_DELTA_CODEC.md](C247_UINT64_DELTA_CODEC.md).
- [x] C248 Variant/JSON subcolumn projection that reads only referenced paths is adopted through the existing typed scalar and opt-in dynamic JSON subcolumns. See [C248_VARIANT_JSON_SUBCOLUMNS.md](C248_VARIANT_JSON_SUBCOLUMNS.md) and [BENCHMARK.md](BENCHMARK.md#c248-variantjson-subcolumn-projection).
- [x] C249 Kafka-style offset inspection without committing consumer position is implemented as a bounded read-only `hatReplication.SpaceChangefeed.Inspect` API. See [C249_OFFSET_INSPECTION.md](C249_OFFSET_INSPECTION.md) and [BENCHMARK.md](BENCHMARK.md#c249-kafka-style-offset-inspection).
- [x] C250 Retry-safe insert identities shared across asynchronous ingestion stages are already implemented as the opt-in bounded `hatPipeline.AsyncInsertDeduplicator`, with optional durable CRC-protected storage. See [C250_ASYNC_INSERT_IDENTITIES.md](C250_ASYNC_INSERT_IDENTITIES.md) and [BENCHMARK.md](BENCHMARK.md#c250-retry-safe-async-insert-identities).

## Materialize: 50 Additional Ideas

- [x] M201 Changefeed progress messages that certify a timestamp frontier. `hatReplication.ChangefeedFrontier` publishes allocation-free monotonic sequence progress with idempotent equal advances and regression rejection; see [CHANGEFEED_PROGRESS.md](CHANGEFEED_PROGRESS.md).
- [x] M202 Durable subscription resume from a persisted `AS OF` frontier. `hatReplication.ChangefeedCheckpoint` provides a strict source-bound binary checkpoint that advances only from valid monotonic progress; see [CHANGEFEED_CHECKPOINT.md](CHANGEFEED_CHECKPOINT.md).
- [x] M203 Snapshot-free subscription mode for consumers that already have state; see [M203_SNAPSHOT_FREE_SUBSCRIPTIONS.md](M203_SNAPSHOT_FREE_SUBSCRIPTIONS.md).
- [x] M204 Bounded subscriptions with an exclusive `UP TO` sequence; see [M204_BOUNDED_SUBSCRIPTIONS.md](M204_BOUNDED_SUBSCRIPTIONS.md).
- [x] M205 Deterministic within-timestamp ordering for changefeed batches. Opt-in `QuerySubscriptionDefinition.DeterministicOrder` sorts differential initial, update, progress-safe, and reset batch phases by canonical row key without changing default behavior; see [M205_DETERMINISTIC_SUBSCRIPTION_ORDER.md](M205_DETERMINISTIC_SUBSCRIPTION_ORDER.md).
- [x] M206 Upsert envelopes that expose a stable key and current row image. `hatSql.UpsertEnvelope` validates a stable key, current row image, and explicit tombstone; JSON decoding is strict and row maps remain borrowed. See [M206_UPSERT_ENVELOPES.md](M206_UPSERT_ENVELOPES.md) and [BENCHMARK.md#M206-upsert-envelopes](BENCHMARK.md#M206-upsert-envelopes).
- [x] M207 Debezium envelopes with before/after images and operation type. `hatSql.DebeziumChangefeed` requires declared unique key columns, emits snapshot/create/update/delete payloads, preserves subscription frontier metadata, and rejects ambiguous multiplicity; the optimized adapter measured about 16x lower latency, 18x lower allocated bytes, and 10x fewer allocations than its full-state-copy baseline; see [M207_DEBEZIUM_CHANGEFEED.md](M207_DEBEZIUM_CHANGEFEED.md).
- [x] M208 Differential multiplicity folding for insert/delete update streams; see [DIFFERENTIAL_ROWS.md](DIFFERENTIAL_ROWS.md) and [M213_DIFFERENTIAL_CONSOLIDATION.md](M213_DIFFERENTIAL_CONSOLIDATION.md).
- [x] M209 Monotone logical timestamp frontiers for read and stream APIs; see [CHANGEFEED_PROGRESS.md](CHANGEFEED_PROGRESS.md) and [SUBSCRIPTION_FRONTIERS.md](SUBSCRIPTION_FRONTIERS.md).
- [x] M210 Historical `AS OF` reads against retained logical state; see [SQL_AS_OF.md](SQL_AS_OF.md) and [BENCHMARK.md#mz-008-sql-as-of-historical-reads](BENCHMARK.md#mz-008-sql-as-of-historical-reads).
- [x] M211 Explicit rejection of reads before `since` or at/after `upper` frontiers; see [SQL_AS_OF.md](SQL_AS_OF.md).
- [x] M212 logical compaction with a monotone frontier; see `M212_LOGICAL_COMPACTION.md`.
- [x] M213 Consolidation of equal updates before forwarding to downstream consumers; see [M213_DIFFERENTIAL_CONSOLIDATION.md](M213_DIFFERENTIAL_CONSOLIDATION.md).
- [x] M214 Arrangement metadata reuse across compatible query plans; see [M214_ARRANGEMENT_REUSE.md](M214_ARRANGEMENT_REUSE.md) and [BENCHMARK.md#m214-cross-plan-arrangement-metadata-reuse](BENCHMARK.md#m214-cross-plan-arrangement-metadata-reuse).
- [x] M215 Delta-join maintenance for high-churn join inputs; see [M215_DELTA_JOIN.md](M215_DELTA_JOIN.md) and [BENCHMARK.md#m215-high-churn-delta-join-maintenance](BENCHMARK.md#m215-high-churn-delta-join-maintenance).
- [x] M216 Incremental top-K arrangements with bounded replacement state. Already adopted as `hatSql.IncrementalTopK` with signed weighted updates, bounded selection state, rank-change deltas, randomized correctness coverage, and a rebuild comparison; see [MZ037_INCREMENTAL_TOP_K.md](MZ037_INCREMENTAL_TOP_K.md) and [BENCHMARK.md](BENCHMARK.md#mz037-incremental-top-k-rank-maintenance).
- [x] M217 Indexes that store complete maintained view results for point lookups; see [M217_POINT_LOOKUP_INDEX.md](M217_POINT_LOOKUP_INDEX.md) and [BENCHMARK.md#m217-complete-row-point-lookup](BENCHMARK.md#m217-complete-row-point-lookup).
- [x] M218 Planner selection of point lookup versus arrangement scan; see [M218_POINT_LOOKUP_PLANNER.md](M218_POINT_LOOKUP_PLANNER.md) and [BENCHMARK.md#m218-point-lookup-planner-selection](BENCHMARK.md#m218-point-lookup-planner-selection).
- [x] M219 Background index creation with observable build frontier; see [M219_BACKGROUND_INDEX_BUILD.md](M219_BACKGROUND_INDEX_BUILD.md) and [BENCHMARK.md#m219-background-index-creation](BENCHMARK.md#m219-background-index-creation).
- [x] M220 Safe index removal after dependent readers drain; see [M220_SAFE_INDEX_RETIREMENT.md](M220_SAFE_INDEX_RETIREMENT.md) and [BENCHMARK.md#m220-safe-index-retirement](BENCHMARK.md#m220-safe-index-retirement).
- [x] M221 Isolated compute clusters with independent resource budgets; already covered by the opt-in `hatSql.SQLClusterAdmission` named-cluster ledgers and verified by `TestSQLClusterAdmissionIsolatesNamedClusterBudgets`. See [INSPIRATION_CROSSWALK.md](INSPIRATION_CROSSWALK.md) and the M-U23 benchmark in [BENCHMARK.md](BENCHMARK.md#m-u23-cluster-query-admission).
- [ ] M222 Replicated compute workers for highly available maintained indexes — screened and deferred from the performance pass: the old branch adds a new HA API and its branch-reported two-replica refresh is 1.97x slower with 2.00x bytes and allocations; do not retry unchanged. See [BENCHMARK.md](BENCHMARK.md#m222-replicated-compute-workers-screen) and [INSPIRATION_CROSSWALK.md](INSPIRATION_CROSSWALK.md).
- [ ] M223 Hydration state machines that distinguish cold, hydrating, and ready views — screened and deferred from the performance pass: the branch adds a serialized `hydration_state` field to existing status, while its 0.96x median CPU result overlaps the control and adds 16 B/op plus one allocation. Do not retry unchanged. See [BENCHMARK.md](BENCHMARK.md#m223-materialized-view-hydration-screen).
- [ ] M224 Hydration progress and estimated remaining work metrics — screened and deferred: it depends on M223's deferred state machine, adds another JSON status field, and its 0.85x/0.86x/0.68x branch result changes resolver row ownership and skips the legacy copy, so it is not a matched behavior-preserving comparison. Do not retry unchanged. See [BENCHMARK.md](BENCHMARK.md#m224-materialized-hydration-progress-screen).
- [x] M225 Persisted shard leases that prevent duplicate state ownership — already implemented as the opt-in `hatStorage.PersistentShardLease` capability (canonical M034) with durable fencing-token state and focused tests. Its only non-test internal use is the node-epoch wrapper; no direct data-plane caller was found, so it is not a current-path performance optimization. The existing acquire/release benchmark measures 1,590,246 ns/op, 4,615 B/op, and 45 allocs/op; the rejected codec-only branch result is not a matched durable-lease comparison. See [M225 screen](BENCHMARK.md#m225-persisted-shard-leases) and [crosswalk](INSPIRATION_CROSSWALK.md).
- [ ] M226 Durable consensus metadata for state shard and frontier ownership — screened and deferred from the performance pass. Current primary evaluates ownership votes in memory but has no durable ownership store or caller; the proposed HPO1 store adds a new persistence API and shows no matched current-path speedup. Earlier `Restore` variants can roll fencing/frontier state backward; do not retry those variants unchanged. See [M226 benchmark and failure history](BENCHMARK.md#defer-m226-durable-ownership-new-api-001) and [crosswalk](INSPIRATION_CROSSWALK.md).
- [ ] M227 Source snapshot offsets coupled atomically to the first live frontier — screened and deferred from the performance pass. The latest branch adds public `FirstLiveFrontier` metadata/results and changes checkpoint recovery semantics; existing snapshot rows and offsets are already committed atomically. Branch measurements show no consistent speedup and add 3.2%/3.5% bytes to multi-source capture/recovery. Do not retry the earlier rollback-prone `Restore` version unchanged. See [M227 benchmark and failure history](BENCHMARK.md#defer-m227-first-live-frontier-api-001) and [crosswalk](INSPIRATION_CROSSWALK.md).
- [ ] M228 Exactly-once source restart from a committed source offset — screened and deferred from the performance pass. Primary already has an opt-in Kafka checkpoint/restart path; the proposed command-journal API is new and its branch full-apply result is 1.04x CPU, 11.17x bytes, and 9.75x allocations versus the historical legacy control. The benchmark uses an in-memory checkpoint-store double and is not a current-primary comparison. Do not retry the older stale-`Restore` implementation unchanged. See [M228 screen and failure history](BENCHMARK.md#defer-m228-exactly-once-source-restart-new-api-contract-001) and [crosswalk](INSPIRATION_CROSSWALK.md).
- [ ] M229 Source schema evolution with additive field compatibility checks — screened and deferred from the performance pass. Generic rolling/source schema checks exist, while primary `SpaceChangefeed` keeps exact-version behavior. The candidate adds a typed evolution API and lets a later incompatible field reach an active typed subscriber (`x:int64` accepted as missing, then `x:string` added). Do not retry exact SHA `a326cb63a4cebe5a311f65ae458af24ea9a5ea02` unchanged. Its typed-vs-legacy publish numbers are branch-only, not a matched current-primary gain; an earlier per-event check was about 17% slower and removed. See [M229 screen and failure history](BENCHMARK.md#defer-m229-changefeed-schema-evolution-subscriber-check-001) and [crosswalk](INSPIRATION_CROSSWALK.md).
- [ ] M230 Source backpressure based on downstream frontier lag — screened and deferred. Primary `SpaceChangefeed` remains nonblocking and closes overfull subscribers; the generic `hatPipeline.FrontierBackpressure` gate is not connected to it. Exact SHA `d10337583cf226dbf24261438a079dbbf3feed50` adds a new publish contract and depends on deferred M229. Its accepted `MaxLag: 0` rejects the first event for a fresh subscriber, leaving no event to acknowledge; do not retry unchanged. Branch cache timings are not a controlled current-primary comparison. The separate M230 push helper `447ac8ab9521da18f85a3ed678c181dc025dccf6` runs `git push origin HEAD`; do not execute it. See [M230 screen and failure history](BENCHMARK.md#defer-m230-space-changefeed-frontier-backpressure-zero-lag-001) and [crosswalk](INSPIRATION_CROSSWALK.md).
- [ ] M231 Exactly-once upsert sinks with durable output identities — screened and deferred from the performance pass. Primary already has a sink-owned atomic output/watermark transaction API and durable SQL commit idempotency; M231 adds a distinct per-record upsert identity contract with no current caller. Its branch benchmark compares that work to a no-op `Write` call, not equivalent sink behavior. Do not retry the earlier stale-restore/payload-blind SHA `8fccf57337caaebf1646bc3ff8c9f589db823d84`; the later `fa657bf367d8e99c9afea0af36e2cd0c3fc46335` removes that restore path but still adds a new API. See [M231 screen and failure history](BENCHMARK.md#defer-m231-upsert-sink-output-identity-new-api-001) and [crosswalk](INSPIRATION_CROSSWALK.md).
- [ ] M232 Sink progress checkpoints coupled to emitted frontier messages — already screened and deferred from the performance pass. Current primary has numeric sink-progress tracking and differential progress frames, but no exact-message checkpoint coordinator or current caller. Saved candidate SHA `cc6def11e1b205a6af8192b7d4b969944c3907ca` has a non-equivalent 58.78 vs. 134.4 ns/op comparison, allows stale `Restore` to roll frontier state backward, and does not enforce its advertised 65,536-entry limit in `Emit`. Do not retry unchanged; distinguish it from the separate M232 ranged-journal-replay rejection. See [M232 screen and failure history](BENCHMARK.md#defer-m232-frontier-message-checkpoint-new-api-unbounded-emit-restore-001) and [crosswalk](INSPIRATION_CROSSWALK.md).
- [ ] M233 Sink retry and deduplication for disconnected output connections — screened and deferred from the performance pass. Current primary has `SQLSinkExactlyOnceLedger.CommitContext`, but no non-test ledger caller or retry-executor path. The newer exact SHA `4a8bf02158f4a786dbf17fd7e3b4bb351aec9bc3` adds opt-in retry behavior; its branch samples are near parity for one attempt and dedup, but 1.16x slower with +16 B/op and +1 allocation for two-attempt retry. Correct replay still requires the destination to atomically deduplicate the supplied key. Do not retry unchanged. The older exact SHA `0d46f50a806c04fd6eb6d9dfdd6bb8ebe2fecc35` is a separate unbounded-stale-heap outbox and depends on deferred M231. See [M233 screen and failure history](BENCHMARK.md#defer-m233-retry-executor-and-outbox-new-api-no-current-gain-001) and [crosswalk](INSPIRATION_CROSSWALK.md).
- [ ] M234 Sink backpressure and bounded pending-output memory — screened and deferred: primary's frontier registry does not own payload queues, and no current Go caller uses the proposed queue. Exact SHA `6e6defa356a29e68a837479dc62eea775b00f74f` adds a new public FIFO contract; its branch microbenchmark is 10.3% slower for enqueue/ack and raises cumulative bytes by 58.7% when retaining 256 items, without measuring a primary sink path. Do not retry unchanged; keep older, M233-dependent SHA `9d0940aaf633365071323f59ab28c5682ec16d2a` separate. See [M234 benchmark screen](BENCHMARK.md#m234-bounded-pending-output-queue-no-current-path-gain).
- [ ] M235 Dependency graph invalidation for affected indexes and views only — screened at `ParameterizedViews.Invalidate`: it scans every definition and rescans the cache for each affected view. Test-only reverse-index parity passes, but the unchanged-source A/A and candidate gates remain open. The fresh 2026-12-14 14:59 host sample (`25.16/23.43/20.37`, 20 runnable on 32 CPUs) failed the registered 8/8 gate before runner invocation; no current-path timing or production change exists. Retry only after a fresh eligible sample. See [M235 preregistration and failure history](BENCHMARK.md#m235-parameterized-view-dependency-invalidation-preregistered-2026-12-11).
- [ ] M236 On-demand refresh of only invalidated maintained objects.
- [ ] M237 Lazy hydration triggered by the first reader with cancellation support.
- [x] M238 Explain output for filter pushdown and arrangement reuse; structured pruning telemetry and bounded arrangement metadata are already available through `ExplainStep.Pruning` and `ExplainStep.Arrangements`. See [CH022_EXPLAIN_PRUNING.md](CH022_EXPLAIN_PRUNING.md), [MU012_ARRANGEMENT_EXPLAIN.md](MU012_ARRANGEMENT_EXPLAIN.md), and [BENCHMARK.md#mu-012-arrangement-explain](BENCHMARK.md#mu-012-arrangement-explain).
- [x] M239 Explain output for logical timestamp and frontier requirements; opt-in `SQLPlanSnapshot` records query-start time, required source frontier, exact `AS OF` frontier, and detached explain steps. See [MZ050_PLAN_SNAPSHOTS.md](MZ050_PLAN_SNAPSHOTS.md) and [BENCHMARK.md#mz-050-sql-plan-snapshots](BENCHMARK.md#mz-050-sql-plan-snapshots).
- [x] M240 Raw dataflow explain output for operator and exchange topology; `ExplainDataflowGraph` provides versioned detached operator nodes with nested/pipeline edges, `EXPLAIN PIPELINE` adds stage/worker placement, and the compiled dataflow IR exposes stable input topology. Distributed exchange execution remains caller-owned. See [MZ042_DATAFLOW_GRAPH.md](MZ042_DATAFLOW_GRAPH.md) and [BENCHMARK.md#explain-dataflow-graph](BENCHMARK.md#explain-dataflow-graph).
- [x] M241 Optimizer trace showing rule applications and rejected alternatives; opt-in `SQLOptimizerTraceOptions` records bounded rule transitions, final hints, rejected alternatives, and explain notices on materialized results. See [M241_OPTIMIZER_TRACE.md](M241_OPTIMIZER_TRACE.md) and [BENCHMARK.md#m241-optimizer-trace](BENCHMARK.md#m241-optimizer-trace).
- [x] M242 Per-operator update, batch, and frontier metrics. `SQLDataflowMetricsCatalog.ObserveOperator` exposes bounded cumulative update/batch counters and an exact logical frontier snapshot with zero-allocation steady-state updates. See [M242_OPERATOR_METRICS.md](M242_OPERATOR_METRICS.md) and [BENCHMARK.md#m242-per-operator-metrics](BENCHMARK.md#m242-per-operator-metrics).
- [x] M243 Arrangement memory metrics split by key, value, and trace history; `TypedTableAggregateArrangementStats` preserves `EstimatedBytes` and adds bounded `KeyBytes`, `ValueBytes`, `TraceBytes`, and `RetainedBytes`; see [M243_ARRANGEMENT_MEMORY.md](M243_ARRANGEMENT_MEMORY.md).
- [x] M244 Compaction debt metrics measured against the current logical frontier. `TypedTableAggregateArrangements.CompactionStats` and its arrangement-lease equivalent expose a saturated sequence-distance debt without changing compaction or the existing stats allocation shape. See [M244_COMPACTION_DEBT_METRICS.md](M244_COMPACTION_DEBT_METRICS.md) and [BENCHMARK.md#m244-compaction-debt-metrics](BENCHMARK.md#m244-compaction-debt-metrics).
- [x] M245 Timestamp throughput and input-to-output latency metrics. `SQLDataflowMetricsCatalog.ObserveProgress` exposes bounded input/output frontiers, timestamp throughput, saturated lag, and wall-clock input-to-output latency. See [M245_DATAFLOW_PROGRESS_METRICS.md](M245_DATAFLOW_PROGRESS_METRICS.md) and [BENCHMARK.md#m245-dataflow-progress-metrics](BENCHMARK.md#m245-dataflow-progress-metrics).
- [x] M246 Per-object history-retention policies with bounded storage accounting.
- [x] M247 Resume errors identify expired historical frontiers through the opt-in `QuerySubscriptionCheckpointValidator`; see [M247_RESUME_EXPIRED_FRONTIER.md](M247_RESUME_EXPIRED_FRONTIER.md).
- [ ] M248 Reusable maintained-result cache for identical read expressions.
- [x] M249 Consistency fencing between a point read and a subsequent subscription; see [M249_READ_FENCE.md](M249_READ_FENCE.md).
- [x] M250 Temporal join alignment that waits for both input frontiers. Implemented as opt-in `DifferentialTemporalJoinAligned`; see [M250_TEMPORAL_JOIN_ALIGNMENT.md](M250_TEMPORAL_JOIN_ALIGNMENT.md) and [BENCHMARK.md](BENCHMARK.md#m250-temporal-join-frontier-alignment).

## Tarantool: 50 Additional Ideas

- [x] T201 Per-space synchronous replication quorum for critical records only. `hatReplication.SpaceWriteQuorum` selects copied, bounded `JournalWriteQuorum` policies by logical space; it is default-off, and `ForSpace` enables zero-allocation hot-path reuse. See [T201_SPACE_WRITE_QUORUM.md](T201_SPACE_WRITE_QUORUM.md) and [BENCHMARK.md#t201-per-space-synchronous-write-quorum](BENCHMARK.md#t201-per-space-synchronous-write-quorum).
- [x] T202 Automatic leader election for a replica set. Already adopted through `hatTopology.ElectionStore`, `hatTopology.ElectShardLeader`, and the opt-in `hatReplication.AutomaticFailoverCoordinator`; see [LEADER_ELECTION.md](LEADER_ELECTION.md), [TU12_AUTOMATIC_FAILOVER.md](TU12_AUTOMATIC_FAILOVER.md), and [BENCHMARK.md](BENCHMARK.md#tu12-automatic-failover).
- [x] T203 Strict leader fencing against stale writers after failover. `hatTopology.LeaderLeaseStore.WithFence` atomically validates the current holder/token and runs the protected write under the existing lease authority mutex; stale callbacks are rejected before execution. See [T203_LEADER_WRITE_FENCING.md](T203_LEADER_WRITE_FENCING.md) and [BENCHMARK.md#t203-strict-leader-write-fencing](BENCHMARK.md#t203-strict-leader-write-fencing).
- [x] T204 Supervised failover with explicit operator override and recovery state. `hatReplication.SupervisedFailoverCoordinator` wraps the existing failover evaluator with constant-time token approval, exact proposal fencing, explicit `recovering`/`recovered` states, and token-gated abort reasons; it is default-off and promotion/data recovery remain caller-owned. See [T204_SUPERVISED_FAILOVER.md](T204_SUPERVISED_FAILOVER.md) and [BENCHMARK.md#t204-supervised-failover](BENCHMARK.md#t204-supervised-failover).
- [x] T205 LSN-based replication lag and apply-throughput metrics. Opt-in bounded `hatReplication.ReplicaLSNMetrics` tracks per-space source/applied LSNs, saturated lag, and timestamp-derived source/apply throughput without inspecting or changing the replication transport; see [T205_REPLICATION_LAG_METRICS.md](T205_REPLICATION_LAG_METRICS.md) and [BENCHMARK.md#t205-replication-lag-and-apply-throughput](BENCHMARK.md#t205-replication-lag-and-apply-throughput).
- [x] T206 Deterministic replica bootstrap and join workflow. TU09 now supports deterministic CRC-protected binary checkpoints plus atomic `Save`/`Load` restart recovery for the snapshot/WAL lifecycle; snapshot transfer, replay, and topology publication remain caller-owned. See [T206_REPLICA_BOOTSTRAP_JOIN.md](T206_REPLICA_BOOTSTRAP_JOIN.md) and [BENCHMARK.md#t206-deterministic-replica-bootstrap-checkpoints](BENCHMARK.md#t206-deterministic-replica-bootstrap-checkpoints).
- [x] T207 Replica eviction, rejoin, and stale-state recovery protocol. `hatTopology.MembershipJournal` now records explicit fenced `evict` and `rejoin` operations with atomic persistence, idempotent operation IDs, and replay visibility; snapshot/WAL recovery and traffic activation remain caller-owned. See [T207_REPLICA_EVICTION_REJOIN.md](T207_REPLICA_EVICTION_REJOIN.md) and [BENCHMARK.md#t207-replica-eviction-and-rejoin](BENCHMARK.md#t207-replica-eviction-and-rejoin).
- [ ] T208 Anonymous replicas that do not participate in quorum decisions.
- [ ] T209 Relay/applier backpressure when a replica falls behind.
- [ ] T210 Master-master conflict hooks with source and sequence context.
- [ ] T211 Configurable WAL synchronization modes with durability reporting.
- [ ] T212 WAL retention and rotation policies tied to replica acknowledgments.
- [ ] T213 Scheduled snapshots with checkpoint manifests and atomic publication.
- [ ] T214 Streaming snapshots for replicas without a shared filesystem.
- [ ] T215 Per-space memtx versus on-disk storage policy.
- [ ] T216 Vinyl-style run compaction scheduling and space accounting.
- [ ] T217 In-memory columnar storage for analytical spaces.
- [ ] T218 Multi-part TREE indexes with ordered prefix and range scans.
- [ ] T219 HASH indexes for constant-time exact lookups.
- [ ] T220 RTREE indexes for spatial bounding-box searches.
- [ ] T221 BITSET indexes for low-cardinality membership predicates.
- [ ] T222 Multikey indexes over array-valued fields.
- [ ] T223 Functional indexes over derived field expressions.
- [ ] T224 Partial indexes restricted by a validated predicate.
- [ ] T225 Covering indexes that return projected fields without row fetches.
- [ ] T226 Explicit index hints with planner diagnostics.
- [ ] T227 Per-field nullability, type, and constraint validation.
- [ ] T228 Tuple-format schema versions with compatible readers.
- [ ] T229 Before-replace triggers for validation and conflict policy.
- [ ] T230 On-replace changefeed hooks with old and new tuple images.
- [ ] T231 After-replace audit hooks with transaction identity.
- [ ] T232 Atomic transaction scopes with nested rollback boundaries.
- [ ] T233 MVCC transactions that permit cooperative yields.
- [x] T234 Early conflict detection for competing transactional writes; see
  [T234_EARLY_TRANSACTION_CONFLICT.md](T234_EARLY_TRANSACTION_CONFLICT.md) and
  [BENCHMARK.md](BENCHMARK.md#t234-early-transaction-conflict-detection).
- [ ] T235 Cooperative fiber workers for nonblocking application tasks.
- [ ] T236 Low-overhead mailbox channels between independent workers.
- [ ] T237 Connection pools with health checks and reconnect backoff.
- [x] T238 Batched binary protocol requests with ordered responses. `hatPeer.CompactPeerSession.CallBatch` sends up to 256 bounded commands in one compact frame, preserves item order, and returns item-level errors without discarding later results; uncompressed sessions encode directly into the reusable write buffer. See [T238_COMPACT_BATCH.md](T238_COMPACT_BATCH.md) and [BENCHMARK.md](BENCHMARK.md#t238-ordered-compact-binary-request-batches).
- [x] T239 Prepared request templates that reuse encoded field metadata. `hatPeer.CompactRequestTemplate` copies command metadata once and supports caller-buffer reuse without changing the wire format; the paired benchmark measured `23-25 ns/op`, `0 B/op`, and `0 allocs/op` versus direct marshal at `36-38 ns/op`, `32 B/op`, and `1 alloc/op`; see [T239_COMPACT_REQUEST_TEMPLATE.md](T239_COMPACT_REQUEST_TEMPLATE.md).
- [x] T240 Request cancellation and deadline propagation through the protocol. `CompactPeerSessionOptions.EnableRequestCancellation` sends a best-effort reserved request that cancels the matching remote handler context; the default remains off. See [T240_COMPACT_REQUEST_CANCELLATION.md](T240_COMPACT_REQUEST_CANCELLATION.md).
- [ ] T241 Role-based authentication and per-space authorization.
- [ ] T242 Append-only audit logging for administrative and data operations.
- [x] T243 Mutual TLS authentication with certificate rotation; see [T243_MTLS_CERTIFICATE_ROTATION.md](T243_MTLS_CERTIFICATE_ROTATION.md).
- [x] T244 Queue task delay and deadline scheduling. Already adopted by the zero-allocation `hatDataStructure.DelayQueue`, `VisibilityQueue.EnqueueAfter`, and `PriorityVisibilityQueue.EnqueueAt/EnqueueAfter`; see [DELAY_QUEUE.md](DELAY_QUEUE.md) and [PRIORITY_VISIBILITY_QUEUE.md](PRIORITY_VISIBILITY_QUEUE.md).
- [x] T245 Queue visibility timeouts for worker crash recovery; see
  [T245_QUEUE_VISIBILITY.md](T245_QUEUE_VISIBILITY.md) and the measurements in
  [BENCHMARK.md](BENCHMARK.md#t245-priority-queue-visibility-leases).
- [x] T246 Priority queues with starvation bounds; see
  [T246_PRIORITY_QUEUE_STARVATION.md](T246_PRIORITY_QUEUE_STARVATION.md) and the
  measurements in [BENCHMARK.md](BENCHMARK.md#t246-priority-queue-starvation-bounds).
- [x] T247 Queue task deduplication by client-supplied identity; see
  [DEDUPLICATING_QUEUE.md](DEDUPLICATING_QUEUE.md) and
  [BENCHMARK.md](BENCHMARK.md#t247-deduplicating-queue).
- [x] T248 Retry counters and dead-letter routing for failed tasks. See
  [T248_DEAD_LETTER_QUEUE.md](T248_DEAD_LETTER_QUEUE.md).
- [x] T249 Queue capacity, age, retry, and consumer-lag metrics. See [`QUEUE_STATS.md`](QUEUE_STATS.md).
- [x] T250 Gap-safe sequence allocation with durable current value. `hatDataStructure.DurableSequence` persists the candidate before advancing its in-memory current value, retries the same value after persistence failure, and rejects overflow; see [T250_GAP_SAFE_SEQUENCE.md](T250_GAP_SAFE_SEQUENCE.md).
## C204 Status

C204 is adopted. Idempotency keys now propagate from async journal entries
through incremental projections into refreshed materialized-view status. See
[C204_PROJECTION_IDEMPOTENCY.md](C204_PROJECTION_IDEMPOTENCY.md) and the
paired measurements in [BENCHMARK.md](BENCHMARK.md#c204-projection-idempotency-metadata).
