# Optimization adoption by mechanism

Run `make verify-catalog-adoption` to see coverage and the next unmapped
IDs in each source. This index uses all audited IDs, including Engine
CH-014b, the four Round 2 variants and the supplementary FTS inventory.
An unmapped ID may already have a review in INSPIRATION_CROSSWALK.md.
Reuse that evidence before starting a new experiment.

Each row names one mechanism. A source may cover several mechanisms.
List every applicable source ID on the same row for a shared mechanism.
Use the checkpoint in GOAL_PROGRESS.md and its detailed source review in
INSPIRATION_CROSSWALK.md to verify the disposition. Never infer identity
from a numeric suffix or count a related API as an additional speedup.

* **represented** means the implementation already exists on primary.
* **held** requires new evidence or different controls before evaluation.
* **excluded** lacks a compatible path or requires a behavior change.
* **unresolved** records an incomplete identity or adoption review.
* **eligible** requires a distinct, measured current path with an open
  behavior-preserving candidate and no applicable failed-attempt closure.

Global eligibility stays unknown while IDs are missing or unresolved.
The audit verifies references and counts. Reviewers must still establish
that each mapping covers the source's full scope and remains current.

| Mechanism | Source IDs | State | Evidence | Disposition |
| --- | --- | --- | --- | --- |
| final-read | CH-004 | represented | CP4183 | Explicit FINAL exists. Native pushdown lacks a production resolver. |
| generated-defaults | CH-010 | represented | CP4183 | GeneratedMode is opt-in. No application or SQL DDL caller found. |
| projection-ddl | CH-011 | represented | CP4183 | Session-local projection management exists. Snapshot hits exclude build cost. |
| predicate-cache | CH-013 C207 FTS-030 | represented | CP4183 | One versioned SQLQueryConditionCache. No application constructor caller. |
| decompressed-block-cache | CH-014 CH-07 | represented | CP4183 | Default-off repeated projection cache. No configured production caller. |
| mutation-dependency-queue | CH-014b CH-14 | represented | CP4183 | Ready heap already landed. No production constructor caller. |
| fill-gaps | CH-043 C217 | represented | CP4226 | Ordered SQL gap generation. Preserve the sparse clone rejection. |
| fill-interpolation | CH-043 C218 | represented | CP4226 | Optional fill values add work beyond gap generation. |
| historical-sql-read | MZ-008 M210 | represented | CP4226 | AsOfFrontier uses retained state. The comparison excludes snapshot construction. |
| spillable-arrangement | MZ-029 MZ-01 | represented | CP4226 | Count local segment reopen once. Preserve the slower disk-resident alternative. |
| collection-consensus | MZ-01 | excluded | CP4226 | Replicated blob ownership would add a durability contract. |
| ownership-log | TT-002 | excluded | CP4226 | Existing vote collection does not publish a durable topology log. |
| raft-membership | TT-005 | represented | CP4226 | Joint quorum supports learner and voter changes. No external application caller found. |
| composite-range | TT-020 T218 | represented | CP4226 | OrderedIndex.Range owns the inclusive scan. TR-25 is a separate planner. |
| visibility-lease | TT-048 T245 | represented | CP4226 | PriorityVisibilityQueue already leases work. AckToken controls failed. |
| priority-fairness | TT-048 T246 | represented | CP4226 | Optional ordering changes delivery and costs 1.37× on ready items. |
| named-settings | CH-050 CH-01 | represented | CP4227 | Shared settings registry with no active caller and additional lookup cost. |
| request-quorum | CH-018 CH-11 | represented | CP4227 | Request-level enforcement exists. Keep the error-precedence attempt closed. |
| storage-key-pin | TR-16 | represented | CP4227 | Pins change eviction eligibility. TT-018 manages separate page residency. |
| online-index-build | TR-21 TR-21a | represented | CP4227 | MaterializedSource.BuildSecondaryIndex already covers the online build. |
| covering-equality | TT-019 TR-24 T225 | represented | CP4227 | Shared covering index. Earlier wrapper deferrals stand. |
| bitmap-membership | TT-022 TR-26 T221 | represented | CP4227 | Shared typed BitmapIndex. Both unchanged control failures stand. |
| schema-preview | TT-044 | represented | CP3661 | No application caller. The older preview sample predates schema clone growth. |
| tuple-compression | TT-045 | represented | CP3661 | Reusable codec scratch already landed. No storage or peer consumer. |
| ttl-recompression | TT-045 C246 | represented | CP3661 | RecompressIfDue applies TTL policy separately from basic compression. |
| structure-memory-accounting | TT-046 | represented | CP3661 | Monitoring uses the detailed report. The old helper reuse regressed 28%. |
| deadline-expiration | TT-047 | represented | CP3661 | Indexed heap updates cost more. Keep the slower global registry closed. |
| pessimistic-locks | TT-049 | represented | CP3661 | SQLRowLockManager supplies optional per-key leases. |
| lock-cycle-detection | TT-049 TR-37 | represented | CP4227 | Optional wait-for graph adds cost to row locking. |
| journal-key-rotation | T-U35 TR-08 | represented | CP4227 | One optional journal format and checkpoint installation path. |
| pebble-counters | TR-15 | represented | CP4227 | Existing counters are separate from operation telemetry. |
| versioned-tuples | TT-026 TR-20 | represented | CP4227 | Existing tuple envelope. Keep the T228 compatibility reader closed. |
| sql-keyset-tokens | TR-28 | represented | CP4227 | SQLKeysetTokenCodec signs SQL cursors. T-U42 has a distinct generic codec. |
| fiber-local-cells | TR-39 T-U32 | represented | CP4227 | Generation-safe cells exist without an application caller. |
| fiber-local-pool | TR-39 | held | CP4227 | No measured pool caller or matched baseline. |
| multiplexed-commands | TT-032 TR-41 | represented | CP4227 | Opt-in stream workers cost more on missing-key reads. |
| sql-patch-mask | CH-12 | represented | CP4234 | Existing mask feeds compaction. Preserve the failed sibling-load gate. |
| sql-patch-snapshot | CH-005 | represented | CP4234 | Compact snapshots cost more on cold marshal and restore. |
| persistent-delete-bitmap | CH-U06 | represented | CP4234 | Standalone adaptive codec retains legacy dense decoding. |
| vertical-ttl | C245 | represented | CP4234 | Caller-owned mask receives vertical deletes. The remote cache benchmark is unrelated. |
| disk-reservation-refill | RPD-058 | held | CP4247 | Require measured contention and exact sibling capacity. |
| disk-overage-reclaim | RPD-059 | held | CP4244 | No periodic reclaim owner with safe disposable victims. |
| competitive-conjunction | FTS-079 | held | CP4244 | No ranked application caller or proved score bounds for ties. |
| lazy-frequency-decode | FTS-080 | excluded | CP4244 | In-memory frequencies have no compressed stream to decode. |
| live-query-spill | CH-U25 | represented | CP4247 | SQL charges exact live bytes and refunds partial writes. |
| standalone-spill-reservation | CH-U25 | represented | CP4247 | Separate FIFO budget has no production caller. |
| async-insert-buffer | RPD-001 CH-016 CH-09 | represented | CP3244 | AsyncInsertBuffer batches journal writes. Keep bounded visibility and durability semantics. |
| partition-batching | RPD-001 C202 | represented | CP3244 | PartitionedAsyncBatcher has explicit caller-selected affinity. |
| adaptive-insert-timeout | C201 | held | CP4230 | Adaptive flush cost 2.8–3.0× the static worker. Do not repeat unchanged. |
| remote-prefetch-window | RPD-002 RPD-024 CH-U30 CH-16 | represented | CP3116 | One explicit bounded Prefetch path. Raising defaults changes loader traffic. |
| cache-wide-prefetch-limit | RPD-002 RPD-024 TT-015 | represented | CP3114 | MaxPrefetchConcurrency separately limits workers across simultaneous calls. |
| parallel-backup-objects | RPD-002 | held | CP3116 | Parallel files could change error order and leave extra objects before manifest publication. |
| upload-window | RPD-002 RPD-023 | excluded | CP3116 | Unordered completion changes persisted resume state and failure effects. |
| multipart-resume | RPD-023 RPD-034 CH-U31 | represented | CP3244 | Sequential whole-input upload persists progress per part. |
| replication-ack-window | RPD-003 | represented | CP3117 | Live gRPC replication already pipelines sequenced flights with ordered application. |
| remote-segment-rewrite | RPD-004 RPD-013 | held | CP3128 | Both require the same absent remote rewriter. Generic compaction never merges object payloads. |
| sorted-arrangement-range | RPD-005 MZ-038 | represented | CP3119 | Binary search and stable cursor cover ordered in-memory reads. |
| remote-record-colocation | RPD-005 | held | CP3119 | No existing remote layout owner to colocate records for reads. |
| fenced-part-publication | RPD-006 CH-U33 | represented | CP3120 | Publication checks quorum and generation before calling the store. |
| manifest-reachability-gc | RPD-006 CH-U32 | represented | CP3120 | Only caller-listed unreachable objects past retention are retired. |
| atomic-remote-rewrite | RPD-006 | held | CP3120 | Separate publication and garbage collection lack an integrated cutover owner. |
| part-reference-registry | RPD-007 CH-020 | represented | CP3121 | Generation-fenced references share metadata without replica transport. |
| archived-metadata | RPD-007 RPD-008 | held | CP3122 | No hot and archived manifest split with lazy metadata paging. |
| whole-part-cache | RPD-008 RPD-015 CH-U30 CH-08 C243 | represented | CP3123 | Immutable checksum-keyed parts load on demand and support pinning. |
| explicit-tier-read | RPD-008 RPD-009 CH-021 | represented | CP3578 | StorageTierReader dispatches explicit local or remote reads without automatic cutover. |
| age-tier-movement | RPD-009 CH-U29 CH-15 | represented | CP3124 | Age selects placement. The move executor delegates copying and publication. |
| layout-routing-boundary | RPD-009 | held | CP3124 | No published boundary between ingest and rewritten data. |
| ranged-object-read | RPD-010 RPD-015 | held | CP3130 | Chunk caching requires range-aware loading and validation. Current keys identify whole parts. |
| cache-admission-frequency | CH-015 | represented | CP3306 | MinAccesses suppresses one-hit retention. Cold admission was slower. |
| cache-budget | RPD-011 RPD-018 CH-U30 CH-08 | represented | CP3133 | Per-instance byte and entry ceilings share space across keys and protect pinned entries. |
| proactive-cache-trim | RPD-011 | held | CP3126 | No high-occupancy caller. Preserve both unstable control closures. |
| partition-upload-fairness | RPD-012 | held | CP3127 | No active partition-aware archive queue or fairness measurements. |
| compaction-concurrency | RPD-014 | represented | CP3129 | MaxConcurrent bounds callbacks rather than starting an object reconciler. |
| compaction-admission | RPD-014 RPD-031 | represented | CP3236 | Pending byte and job limits apply before dispatch. |
| wire-buffer-reuse | RPD-016 | represented | CP3131 | Variable-capacity pool drops oversized buffers. |
| wire-size-classes | RPD-016 | held | CP3131 | Need a measured size distribution and retained-heap benefit. |
| synchronous-buffer-borrow | RPD-017 | represented | CP3132 | Borrowed views expire with serialization. Public conversions still copy. |
| partition-task-claims | RPD-019 | represented | CP3134 | Local workers already claim independent partitions dynamically. |
| adaptive-partition-workers | RPD-019 | held | CP3134 | No measured skew justifying adaptive concurrency. |
| counter-write-stripes | RPD-020 | represented | CP3135 | Existing optional stripes reduce shared counter contention. |
| reactor-per-core | RPD-020 | excluded | CP3135 | Replacing shared Go ownership with reactor messaging changes the execution model. |
| direct-io | RPD-021 | excluded | CP3244 | Portable storage has no equivalent default direct I/O contract. |
| acknowledge-before-durability | RPD-022 | excluded | CP3244 | Earlier acknowledgement changes recovery guarantees. |
| memory-bandwidth | RPD-025 | held | CP3115 | Require a named bandwidth-bound workload and profile. |
| deterministic-simulation | RPD-026 | held | CP3113 | Seeded virtual clocks are a testing technique without a measured runtime path. |
| local-allocation-cache | RPD-027 | held | CP3113 | No measured allocator contention beyond the existing Go runtime. |
| blocking-work-isolation | RPD-028 | held | CP3113 | No identified maintenance task blocking foreground progress. |
| remote-load-coalescing | RPD-029 CH-U30 | represented | CP3236 | Concurrent readers share one active load per validated key, including failures. |
| replica-region-preference | RPD-030 | represented | CP3236 | Consistency filters run before preferred-region ranking and fallback. |
| temporary-compaction-memory | RPD-031 | represented | CP3236 | MemoryCompactionOptions limits replacement storage during rebuild. |
| compaction-key-map | RPD-031 | held | CP3236 | Pending job and temporary byte limits do not identify a shard key map to optimize. |
| compaction-backlog-priority | RPD-032 | held | CP3291 | No representative caller with competing eligible partitions. |
| executable-pgo | RPD-033 | held | CP4163 | Need a representative executable profile and matched build comparison. |
| streaming-multipart-output | RPD-034 | held | CP4150 | Whole-input multipart interface lacks a streaming source with equivalent replay. |
| batch-wire-compression | RPD-035 | represented | CP4151 | Public request compression already handles serialized command batches. Compact peer negotiation is separate. |
| broker-recompression | RPD-035 | excluded | CP4163 | Changing the codec before storage could change message size rejection. |
| cloud-throughput-quota | RPD-036 | held | CP4154 | No matching node-wide cloud operation owner across shards. |
| compaction-io-deadline | RPD-037 CH-U28 | represented | CP4154 | Compaction throttle waits until the calculated deadline or cancellation. |
| manifest-fragmentation | RPD-038 | held | CP4156 | Require a large manifest workload and unchanged encoding and checksums. |
| staggered-wakeups | RPD-039 | held | CP4156 | Deferral could change FIFO interleavings and the Broadcast count. |
| segment-tail-time-lookup | RPD-040 | excluded | CP4161 | No Kafka timestamp offset lookup over indexed log segments. |
| recent-log-relocation | RPD-041 | excluded | CP4161 | No distributed partition rejoin transfer contract. |
| parquet-metadata-lifetime | RPD-042 | held | CP4161 | No retained-metadata profile or matching writer hook. |
| parquet-page-index | RPD-043 | represented | CP4167 | Dependency already writes page indexes. Avoid duplicate generation. |
| idle-gc-health | RPD-044 | held | CP4174 | No L0 monitor to gate on activity. |
| broker-health-coalescing | RPD-045 | held | CP4174 | No per-shard probes to coalesce into a broker request. |
| ineligible-upload-spin | RPD-046 | held | CP4176 | No matching upload scheduler spin loop. |
| live-journal-notification | RPD-047 MZ-010 | represented | CP4177 | Subscribers receive append notifications. Preserve tested overflow errors. |
| tier-reconcile-cadence | RPD-048 | held | CP4178 | No tier-specific periodic object reconciler. |
| reader-handle-cache | RPD-049 | held | CP4185 | No measured reusable reader handle pool. Cached bytes are separate. |
| log-error-spin | RPD-050 | excluded | CP4186 | No matching partition state machine waiting for a Raft signal. |
| remote-key-compaction | RPD-051 | excluded | CP4187 | Latest-key retention and tombstone expiry would change history. |
| leaderless-object-writes | RPD-052 | excluded | CP4187 | Cross-zone direct acceptance changes write ownership. |
| replicated-offset-metastore | RPD-053 | excluded | CP4187 | Requires new replicated offset metadata and storage semantics. |
| reactor-deficit-scheduling | RPD-054 | held | CP4197 | Local cooperative scheduler has no comparable reactor workload. |
| speculative-chunk-prefetch | RPD-055 | held | CP4220 | Loader calls and bandwidth would change. Keep the zero-latency regression closed. |
| incremental-fetch-sessions | RPD-056 | excluded | CP4230 | Kafka session state and eviction are absent from journal subscriptions. |
| sparse-offset-linger | RPD-057 | held | CP4230 | Interarrival gaps differ from queue pressure. Preserve the C201 regression. |
| queue-pressure-commit | RPD-057 TR-07 | represented | CP4230 | Adaptive group commit preserves the configured window for an idle queue. |
