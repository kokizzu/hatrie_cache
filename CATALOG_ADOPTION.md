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

## Current audit snapshot — 2027-01-02 19:39 SGT

`make -s verify-catalog-adoption` reconciled 1,112 unique IDs across
Product 153/153, Engine 155/155, Backlog 163/163, Round 2 154/154,
Redpanda 217/217, and supplementary FTS 270/270. It found zero unmapped
IDs, 1,392 source-to-mechanism edges, and 1,116 distinct mechanisms:
591 represented, 279 excluded, 246 held, zero unresolved, and zero
eligible. CP5262 adds excluded FTS-270 for OpenSearch PR #23150: Hatrie has no comparable bulk-indexing path or shared JSON recycler, and its Go JSON libraries already pool encoder and decoder state. CP5253 adds excluded FTS-269 for Tantivy PR #3325's block-oriented
stored-document fetch. Hatrie has no persistent document-store caller, and the
upstream patch removes public per-document async APIs. FTS-217 posting-range
reads and FTS-221 empty-store offsets are distinct. No local attempt or matched
Hatrie timing exists. CP5242 adds held FTS-268 for Tantivy PR #3359's shared
`REGEXP_EXTRACT` match work. The public SQL row evaluator has a matching
path, but direct transfer changes the unavailable-capture result and the
existing FTS-133/216 owners are distinct. Require exact parity and stable
same-path controls before any candidate. CP5241 adds held FTS-267 for
OpenSearch PR #24157's version-aware
negative-result cache. Hatrie's nearest point-lookup path retries source
refreshes for absent keys and retains only found values; versioned APIs exist
but have no non-test in-repository caller or repeated-miss profile. Its full
SQL external-dictionary snapshot already makes misses map-only. CP5231 adds
excluded FTS-266 for Tantivy PR #3372's fuzzy-prefix
automaton correctness fix. CP5236 adds excluded MZ-051 for Materialize
#41877's base-input-only UNION arity traversal; Hatrie's branch checks protect
SQL column and error behavior. CP5238 adds excluded MZ-052 for Materialize
#41884's key-prefix feedback decode: Hatrie has no matching current path, its
materialized upsert takes a complete map, typed-table upsert takes the key
separately, and RowBinary returns complete rows. CP5239 adds excluded MZ-053
for Materialize #41885's compute-worker command-history reconciliation;
Hatrie's deep request clones preserve caller ownership and no matching worker
reconciliation exists. CP5240 adds held MZ-054 for Materialize #41874's
projection-only optimizer return: Hatrie's broader rewrite also folds
expressions and prunes derived columns, while any direct-field-only guard has
no measured benefit yet. No code or behavior changed; global eligibility
remains zero. See CP5231 and CP5236–CP5242 in `GOAL_PROGRESS.md`.

| Mechanism | Source IDs | State | Evidence | Disposition |
| --- | --- | --- | --- | --- |
| final-read | CH-004 | represented | CP4183 | Explicit FINAL exists. Native pushdown lacks a production resolver. |
| generated-defaults | CH-010 | represented | CP4183 | GeneratedMode is opt-in. No application or SQL DDL caller found. |
| projection-ddl | CH-011 | represented | CP4183 | Session-local projection management exists. Snapshot hits exclude build cost. |
| predicate-cache | CH-013 C207 FTS-030 | represented | CP4821 | One versioned SQLQueryConditionCache, already deduplicated under CH-013/C207/FTS-030. Lucene #17173's per-segment maxDoc admission and 20%-per-query partition cap have no matching segment owner; no Hatrie behavior or admission policy changed. Preserve CP4291 reader-isolation and race fixes. |
| decompressed-block-cache | CH-014 CH-07 | represented | CP4183 | Default-off repeated projection cache. No configured production caller. |
| mutation-dependency-queue | CH-006 CH-014b CH-14 | represented | CP4251 | Ready heap already landed. No production constructor caller. |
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
| request-quorum | CH-018 CH-11 TR-02 | represented | CP4227 | Request-level enforcement exists. Keep the error-precedence attempt closed. |
| storage-key-pin | TR-16 RPD-123 | represented | CP4227 | Pins change eviction eligibility. TT-018 manages separate page residency. |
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
| remote-prefetch-window | RPD-002 RPD-024 RPD-067 CH-U30 CH-16 | represented | CP4853 | One explicit bounded Prefetch path; #31615's eight-way manifest downloads map to this existing read owner. Raising defaults changes loader traffic. |
| cache-wide-prefetch-limit | RPD-002 RPD-024 TT-015 | represented | CP3114 | MaxPrefetchConcurrency separately limits workers across simultaneous calls. |
| parallel-backup-objects | RPD-002 | held | CP4853 | #31615's parallel partition-writer finish/uploads repeat the held backup residual; Hatrie has no non-test upload caller or remote-latency baseline, and fanout could change error order or leave extra objects before manifest publication. |
| upload-window | RPD-002 RPD-023 | excluded | CP3116 | Unordered completion changes persisted resume state and failure effects. |
| multipart-resume | RPD-023 RPD-034 CH-U31 | represented | CP3244 | Sequential whole-input upload persists progress per part. |
| replication-ack-window | RPD-003 RPD-092 TR-05 | represented | CP4273 | Live gRPC replication already pipelines sequenced flights with ordered application. |
| remote-segment-rewrite | RPD-004 RPD-013 | held | CP3128 | Both require the same absent remote rewriter. Generic compaction never merges object payloads. |
| sorted-arrangement-range | RPD-005 MZ-038 | represented | CP3119 | Binary search and stable cursor cover ordered in-memory reads. |
| remote-record-colocation | RPD-005 | held | CP3119 | No existing remote layout owner to colocate records for reads. |
| fenced-part-publication | RPD-006 CH-U33 | represented | CP3120 | Publication checks quorum and generation before calling the store. |
| manifest-reachability-gc | RPD-006 CH-U32 | represented | CP3120 | Only caller-listed unreachable objects past retention are retired. |
| atomic-remote-rewrite | RPD-006 | held | CP3120 | Separate publication and garbage collection lack an integrated cutover owner. |
| part-reference-registry | RPD-007 CH-020 | represented | CP3121 | Generation-fenced references share metadata without replica transport. |
| archived-metadata | RPD-007 RPD-008 | held | CP3122 | No hot and archived manifest split with lazy metadata paging. |
| whole-part-cache | RPD-008 RPD-015 CH-U30 CH-08 C243 RPD-124 | represented | CP3123 | Immutable checksum-keyed parts load on demand and support pinning. |
| explicit-tier-read | RPD-008 RPD-009 CH-021 | represented | CP3578 | StorageTierReader dispatches explicit local or remote reads without automatic cutover. |
| age-tier-movement | RPD-009 CH-U29 CH-15 TR-12 | represented | CP3124 | Age selects placement. The move executor delegates copying and publication. |
| layout-routing-boundary | RPD-009 | held | CP3124 | No published boundary between ingest and rewritten data. |
| ranged-object-read | RPD-010 RPD-015 | held | CP3130 | Chunk caching requires range-aware loading and validation. Current keys identify whole parts. |
| cache-admission-frequency | CH-015 | represented | CP3306 | MinAccesses suppresses one-hit retention. Cold admission was slower. |
| cache-budget | RPD-011 RPD-018 CH-U30 CH-08 | represented | CP3133 | Per-instance byte and entry ceilings share space across keys and protect pinned entries. |
| proactive-cache-trim | RPD-011 RPD-086 | held | CP4272 | No high-occupancy caller. Preserve both unstable control closures. |
| partition-upload-fairness | RPD-012 | held | CP3127 | No active partition-aware archive queue or fairness measurements. |
| compaction-concurrency | RPD-014 | represented | CP3129 | MaxConcurrent bounds callbacks rather than starting an object reconciler. |
| compaction-admission | RPD-014 RPD-031 TT-014 | represented | CP3236 | Pending byte and job limits apply before dispatch. |
| wire-buffer-reuse | RPD-016 | represented | CP3131 | Variable-capacity pool drops oversized buffers. |
| wire-size-classes | RPD-016 | held | CP4656 | Small writes kept one near-limit MiB live across forced collections. Idle and oversized controls released it. Require a representative traffic mix and matched benefit. |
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
| replica-region-preference | RPD-030 FTS-025 | represented | CP3236 | Consistency filters run before preferred-region ranking and fallback. |
| temporary-compaction-memory | RPD-031 | represented | CP3236 | MemoryCompactionOptions limits replacement storage during rebuild. |
| compaction-key-map | RPD-031 | held | CP3236 | Pending job and temporary byte limits do not identify a shard key map to optimize. |
| compaction-backlog-priority | RPD-032 | held | CP3291 | No representative caller with competing eligible partitions. |
| executable-pgo | RPD-033 | held | CP4163 | Need a representative executable profile and matched build comparison. |
| streaming-multipart-output | RPD-034 | held | CP4150 | Whole-input multipart interface lacks a streaming source with equivalent replay. |
| batch-wire-compression | RPD-035 | represented | CP4151 | Public request compression already handles serialized command batches. Compact peer negotiation is separate. |
| broker-recompression | RPD-035 | excluded | CP4163 | Changing the codec before storage could change message size rejection. |
| cloud-throughput-quota | RPD-036 | held | CP4154 | No matching node-wide cloud operation owner across shards. |
| compaction-io-deadline | RPD-037 CH-U28 TT-014 | represented | CP4154 | Compaction throttle waits until the calculated deadline or cancellation. |
| manifest-fragmentation | RPD-038 | held | CP4156 | Require a large manifest workload and unchanged encoding and checksums. |
| staggered-wakeups | RPD-039 | held | CP4156 | Deferral could change FIFO interleavings and the Broadcast count. |
| segment-tail-time-lookup | RPD-040 | excluded | CP4161 | No Kafka timestamp offset lookup over indexed log segments. |
| recent-log-relocation | RPD-041 | excluded | CP4161 | No distributed partition rejoin transfer contract. |
| parquet-metadata-lifetime | RPD-042 | held | CP4161 | No retained-metadata profile or matching writer hook. |
| parquet-page-index | RPD-043 | represented | CP4167 | Dependency already writes page indexes. Avoid duplicate generation. |
| parquet-delta-encoding | RPD-209 | excluded | CP4777 | Typed numeric leaves would change WriteParquet's all-string output schema. No encoding-specific timing. |
| iceberg-file-pruning-metadata | RPD-210 | held | CP4780 | No selective Iceberg/Parquet reader or matched file-skip workload. |
| idle-gc-health | RPD-044 | held | CP4174 | No L0 monitor to gate on activity. |
| broker-health-coalescing | RPD-045 | held | CP4174 | No per-shard probes to coalesce into a broker request. |
| ineligible-upload-spin | RPD-046 | held | CP4176 | No matching upload scheduler spin loop. |
| live-journal-notification | RPD-047 RPD-068 MZ-010 | represented | CP4177 | Subscribers receive append notifications. Preserve tested overflow errors. |
| tier-reconcile-cadence | RPD-048 | held | CP4178 | No tier-specific periodic object reconciler. |
| reader-handle-cache | RPD-049 RPD-084 RPD-085 | held | CP4272 | No measured reusable reader handle pool. Cached bytes are separate. |
| log-error-spin | RPD-050 | excluded | CP4186 | No matching partition state machine waiting for a Raft signal. |
| remote-key-compaction | RPD-051 | excluded | CP4187 | Latest-key retention and tombstone expiry would change history. |
| leaderless-object-writes | RPD-052 | excluded | CP4187 | Cross-zone direct acceptance changes write ownership. |
| replicated-offset-metastore | RPD-053 | excluded | CP4187 | Requires new replicated offset metadata and storage semantics. |
| reactor-deficit-scheduling | RPD-054 | held | CP4197 | Local cooperative scheduler has no comparable reactor workload. |
| speculative-chunk-prefetch | RPD-055 | held | CP4220 | Loader calls and bandwidth would change. Keep the zero-latency regression closed. |
| incremental-fetch-sessions | RPD-056 | excluded | CP4230 | Kafka session state and eviction are absent from journal subscriptions. |
| sparse-offset-linger | RPD-057 RPD-098 | held | CP4273 | Interarrival gaps differ from queue pressure. Preserve the C201 regression. |
| queue-pressure-commit | RPD-057 RPD-098 TR-07 | represented | CP4273 | Adaptive group commit preserves the configured window for an idle queue. |
| ranked-postings | CH-U48 FTS-001 FTS-019 FTS-097 FTS-098 FTS-100 | represented | CP4267 | CP3237 ranking already shares corpus statistics and bounded query weights without explanation trees. |
| block-max-pruning | FTS-001 | held | CP4820 | Tantivy issue #3389 reports a segment/global BM25 average mismatch that can skip the exhaustive top hit; it gives no comparative performance result. Hatrie has one flat ranked index, one global average, and a test-only WAND bound independent of document length, so no corresponding segment-local mechanism exists. The 12-case parity/lifecycle test passed. Keep the issue under FTS-001 with no new ID. Prior CHU48 unchanged-source A/A schedules failed stability before candidate timing; leave closed and do not retry unchanged. |
| minimum-posting-seed | FTS-002 FTS-058 CH-25 | represented | CP3237 | MatchAllInto starts with the smallest bitmap. No scorer object is built. |
| intersection-cardinality | FTS-003 FTS-110 CH-38 | held | CP4277 | SQL count fusion passed public and race checks. Timing and bytes remain open. No token search speed claim. CP4545 rejects unchecked counts on value copies. Require guarded builds. CP4665 tests container shape first and retains CP4664 copied-operand checks. |
| range-docset-seek | FTS-004 | excluded | CP4807 | Tantivy #3386/#3387 add range APIs and scorer reuse; #3388 seeks across disjoint gaps but also changes multi-term score order. Its large synthetic speedup applies to 64 sparse ranges; the unrestricted four-term path regresses. Hatrie has no DocId-range API or caller. FTS-001/005 WAND A/A closures remain closed and separate. |
| roaring-lower-bound | FTS-005 TR-58 | represented | CP3237 | Sparse membership uses the existing lower bound. |
| intersection-seek-scratch | FTS-005 | held | CP3237 | Keep the failed eight-pair schedule closed. Revised scratch needs stable controls. |
| saturated-postings | FTS-006 | held | CP3238 | Need a repeated full-cardinality workload and exact live membership. |
| excluded-term-union | FTS-007 | excluded | CP3238 | MatchAll and MatchAny accept only positive terms. |
| positional-intersection | FTS-008 FTS-019 TT-024 CH-26 | represented | CP3238 | Intersect short postings before checking phrase and proximity positions. |
| literal-regex-preparation | FTS-009 | represented | CP3238 | SQL prepares literal regexes. Phrase regexes would add query semantics. |
| automaton-warmup | FTS-010 | excluded | CP3238 | No dictionary automaton warmup path. |
| multipath-existence | FTS-011 | held | CP4250 | Preserve mixed predicates. The v5 resource mismatch and v6 runnable gate closed both schedules. |
| lucene-postings-simd-decode | FTS-212 | excluded | CP4781 | No compressed Hatrie FTS postings stream or measured decode path. |
| ranked-score-vectorization | FTS-213 | held | CP4782 | CH-U48 has no batch score input or score-only profile; exact float64 score bits constrain arithmetic changes. |
| lucene-postings-batch-iteration | FTS-214 | held | CP4783 | Dense set-bit iteration exists, but there is no matching document/frequency batch buffer or dense single-term timing. |
| cancellable-point-bulk-visit | FTS-215 | excluded | CP4785 | No BKD point tree or wrapped point visitor exists; numeric min/max segment pruning is a different path. |
| packed-field-unpacking | FTS-012 | held | CP3239 | CP4830: Tantivy #3336 has no comparative timings and optimizes fast-field range access. Hatrie's RPD-205 codec decodes whole numeric blocks and has a separate pending timing gate; no matching FTS range owner or caller exists. |
| arm-vector-filter | FTS-013 | held | CP3239 | Require an ARM workload and portable fallback parity. |
| sparse-column-rank | FTS-014 | held | CP4795 | Open Tantivy PR #3396 suggests a private full-validity-byte shortcut in Hatrie's live `ColumnarPackedColumn.Value`; exact parity and stable target/non-full-byte controls are still required. SQL6 packed COUNT's closed A/A schedule is a different method and must not be retried unchanged. |
| multivalue-range | FTS-015 | excluded | CP3239 | The array resolver handles equality. Range semantics would extend the API. |
| lazy-automaton-stream | FTS-016 | excluded | CP4818 | Merged PR #3291's FST/lazy-value/zero-copy/decompressor methods and draft PR #3368's dictionary-block iteration/cache are internal SSTable-reader work; Hatrie delegates that layer to Pebble. Its sorted prefix sidecar is a separate owner. No direct Hatrie block-decoder caller or matched performance workload exists. |
| segment-writer-copy | FTS-017 | excluded | CP4812 | CP3240 initially excluded caller-owned snapshots without a comparable segment flush path. Tantivy #3283 reuses stored positional deltas during segment merges. Hatrie TT-024 stores absolute positions in memory and writes one whole-index HTI1 snapshot; no positional-segment merge writer or caller exists. |
| facet-ordinal-counts | FTS-018 | excluded | CP3240 | No terms facet collector for direct counts or low-cardinality lanes. |
| facet-bucket-selection | FTS-018 | excluded | CP3240 | No facet bucket IDs or segment-local selection operator. |
| token-membership | FTS-019 CH-25 | represented | CP3240 | TokenPostingsIndex stores row membership independently of scoring and positions. |
| adjacent-term-pairs | FTS-019 FTS-020 CH-U13 | represented | CP3240 | Adjacent pairs plus row tokens support exact contiguous phrases. |
| phrase-direct-emit | FTS-020 | held | CP4250 | The two-token shortcut passed parity but did not clear controls. |
| sorted-prefix-search | FTS-021 FTS-026 TT-024 | represented | CP3241 | Explicit CONTAINS_PREFIX searches sorted token keys. |
| streaming-prefix-scan | FTS-026 | held | CP4472 | Race parity passed. Unindexed scans saved allocations in 64 comparisons and tied in eight. Require stable timing. |
| source-reordering | FTS-022 | excluded | CP4784 | Tantivy restored field sorting, but Hatrie has no mapping-aware FTS segment path and physical clustering can change observable source order. |
| combined-search-fields | FTS-023 | excluded | CP3241 | Combining fields changes phrase boundaries and positions. |
| shard-pruning | FTS-024 CH-035 | represented | CP3241 | The distributed adapter must prove a shard cannot match. |
| sticky-search-routing | FTS-025 | held | CP3241 | Region preference does not bind repeated searches to a cache. No measured caller. |
| implicit-prefix-infix | FTS-026 | excluded | CP3242 | Changing default membership would change results. |
| identifier-tokenization | FTS-027 | excluded | CP3242 | New separators change token IDs and positions. |
| explicit-text-fields | FTS-028 TT-024 | represented | CP3242 | BuildTextIndex already selects one field. |
| bulk-text-build | FTS-029 TT-024 | represented | CP3242 | The one-pass build exists. Preserve incremental update visibility. |
| set-term-deduplication | FTS-031 CH-25 | represented | CP3294 | Set-style terms are already deduplicated. Preserve ranked query frequency. |
| sql-direct-value-membership | FTS-031 | held | CP4417 | Separate scan retained seven allocation wins and one tie from CP4413 with smaller combined frames. CP4417 closed separate scan controls after host and byte mismatches. Require different controls before timing. |
| terms-histogram-fusion | FTS-032 | excluded | CP3349 | No search collector composes term facets and histograms. |
| nested-bucket-pruning | FTS-033 | excluded | CP3349 | No nested bucket ordering or per-segment facet thresholds. |
| aggregation-merge | FTS-034 | held | CP3349 | Worker-local SQL states merge already. Require a merge-specific profile. |
| term-ordinal-cardinality | FTS-035 | excluded | CP3349 | No per-segment nested cardinality collector. Preserve sketch semantics. |
| metric-accumulator-lanes | FTS-036 | held | CP4164 | No measured lane owner. Keep closed SQL ordinal 6 approaches separate. |
| paged-term-map | FTS-037 | excluded | CP3349 | No nested high-cardinality term map. |
| nested-memory-accounting | FTS-038 | excluded | CP3349 | SQL group limits do not traverse nested facet buckets. |
| computed-text-aggregation-memory-accounting | FTS-251 | excluded | CP4850 | Tantivy #3205 charges computed-source term dictionary allocations to aggregation limits. Hatrie has caller-supplied reservations and narrower persistent-table/spill budgets, but no per-source dynamic aggregation dictionary owner. The PR reports no comparative performance benchmark; direct transfer changes resource-limit/error behavior. |
| blockwise-u64-column-encoding | FTS-252 | excluded | CP4851 | Tantivy #3331 batches stats, codec fitting, bitpacking and columnar merges; Hatrie's optional `PackNumericColumns` only converts homogeneous SQL values to transient fixed-width bytes and a validity bitmap. No matching fast-field codec writer or merge owner exists. Upstream codec gains are 2.4–5.4x, while end-to-end index builds are mostly within noise; there is no matched Hatrie timing or exact local attempt. |
| whole-column-aggregate-metadata | FTS-253 | represented | CP4852 | Existing `executeSQLColumnarNumericAggregate` reconstructs unfiltered `COUNT(*)`, `MIN`, and `MAX` from complete `ColumnarNumericSegments`; unsupported, filtered, incomplete, NaN, and infinite metadata retain the row-scan fallback. Eleven focused parity tests passed. The existing five-sample MIN/MAX benchmark's 360.2x median ratio is descriptive because arm spreads were 14.8% and 12.5%, above the 5% stability gate; COUNT was not benchmarked. No source-specific Hatrie implementation attempt or behavior change exists. |
| lazy-postings-enum-buffers | FTS-254 | excluded | CP4854 | Lucene #17024 removes unconditional per-`BlockPostingsEnum` allocation of the dense block bitset and shares the all-ones frequency array when frequencies are unused. Hatrie's mutable in-memory Roaring postings have no matching block enum or frequency buffer; the only non-test in-repository call constructs an index from `NewTokenPostingsIndexWithPhrases`, with no higher-level application call site found. FTS-039 and FTS-214 are adjacent but different. Lucene's JMH and luceneutil results are not Hatrie evidence; no exact local attempt or matched timing exists. |
| cold-roaring-restore-materialization | FTS-255 | held | CP4855 | Meilisearch #6807 keeps serialized query-cache values unmaterialized until needed. Hatrie's distinct adjacent owner is snapshot/LevelDB restore through `applySnapshotEntryLocked` and `newRoaringBitmapDataFromSnapshot`; SQLQueryConditionCache is a separate row-position cache. Hold a restore-time adaptation until usage/cost evidence and a design preserving eager corruption rejection and exact mutable bitmap behavior are available. No exact local attempt or matched timing exists; the linked upstream report was inaccessible. |
| sortedset-ordinal-streaming-write | FTS-229 FTS-256 | excluded | CP4858 | CP4811 and CP4858 describe the same adapter. Lucene #17219 defers multi-valued `SortedSetDocValues` ordinal reads until the consumer asks for them, avoiding an intermediate buffer and merge-time global-ordinal mapping. Hatrie has no persisted multi-valued sorted-set writer; `MergeColumnarParts` is a row-materializing test-only utility, while `TypedTable.EncodeRepeatedStrings` builds an in-memory layout. FTS-252 and FTS-244 are different codec and query-read stages. No exact local attempt or matched Hatrie timing exists. |
| no-op-word-fst-rebuild | FTS-257 | excluded | CP4859 | Meilisearch #6770 skips rebuilding its persistent word FST when the vocabulary delta is empty, while separately updating prefix document IDs for changed documents. Hatrie has no persisted word FST rebuild path; `TokenPostingsIndex.Upsert` changes one in-memory row and returns when its normalized terms and optional derived state are unchanged. FTS-019 and FTS-021 are adjacent owners. No higher-level caller, exact local attempt, or matched timing exists. |
| terms-bucket-key-tiebreak | FTS-258 | excluded | CP4860 | Tantivy #3292 breaks equal-count/equal-metric bucket ties by ascending key before pruning so shard merge order cannot change terms-aggregation results. Hatrie has flat SQL GROUP BY and row-set token postings, but no terms-facet or nested bucket collector. This tie-break changes observable result ordering. FTS-018/033 are adjacent; FTS-066/222 cover composite aggregation. The PR adds correctness tests but no comparative benchmark. No exact local attempt or matched timing exists. |
| two-partition-keyset-merge | FTS-259 | held | CP4903 | CP4899 reduced allocations. CP4900 short warmup closed. CP4901 saved 3,264–4,992 bytes per two-partition page. Both race builds passed with 316 identical concurrent resumes. CPU runner passed synthetic checks. Await FTS-205 and matched controls. |
| density-aware-union | FTS-039 | held | CP4792 | PR #3224 closed and folded into open PR #3304, which adds adaptive buffering and posting-block bitset fill. Open PR #3228 separately uses whole-segment bitsets for wider sparse-to-moderate term unions in Count and unscored bulk collection; its upstream 53-term sparse Count improves 250 to 92 microseconds while peak allocation rises 276 to 544 KB, with broader slower cases and x86/segment validation pending. Its review summary still flags Count short-circuit and consumed-bitset correctness. These upstream results are not Hatrie evidence. Hatrie has no scorer or segment Count path; local unchanged-source controls failed before candidate timing. No non-test caller or matched local workload exists. |
| range-complement | FTS-040 | held | CP4150 | Initial NOT BETWEEN complement admitted NaN. Preserve NULL and ordering checks. |
| lazy-query-graph | FTS-041 | excluded | CP4150 | Current query terms are flat. Graph traversal would require new semantics. |
| score-cutoff | FTS-042 | excluded | CP4150 | Dropping low scorers changes exact top-K membership. |
| keyset-pages | FTS-043 | represented | CP4151 | Direct and partitioned SQL keyset pages already exist. Snapshot binding is optional. |
| disk-search-compression | FTS-044 | held | CP4151 | No measured disk-backed search consumer of the persisted HTI1 frame. |
| grouped-hash-probing | FTS-045 FTS-196 | held | CP4401 | Require a high-cardinality probe profile distinct from dictionary grouping. |
| batched-core-deletion | FTS-046 | represented | CP4152 | INTERNALBATCH supports deletes. No equivalent text index batch mutation contract. |
| search-lock-contention | FTS-047 | held | CP4152 | Neither a transferable method nor a measured lock bottleneck was identified. |
| sparse-docvalues-overlay | FTS-048 | excluded | CP4153 | No segment-backed numeric or binary DocValues store. |
| ascii-lowercase | FTS-049 | represented | CP4153 | TextTokenPositions uses the standard library ASCII path. |
| constant-score-elision | FTS-050 | held | CP4154 | Unranked membership already bypasses scoring. No redundant scorer wrapper found. |
| hunspell-load | FTS-051 | excluded | CP4154 | Dimension dictionaries do not load analyzer lexicons. |
| posting-rank | FTS-052 | held | CP4154 | No consumer asks for the count below a document ID. |
| calculated-field-jit | FTS-053 | excluded | CP4808 | Tantivy #3227 is a JIT value-source path; Hatrie has no matching per-segment compiled value source, and C213 keeps machine-code JIT out of scope. Its optional-column batching is adjacent to FTS-014, not a new ID. |
| bucket-skip-index | FTS-054 | held | CP4157 | Need a grouped time-bucket workload and safe aggregate skip bounds. |
| map-entry-index | FTS-055 | held | CP4158 | Require a hot exact key and value predicate with measured maintenance cost. |
| sql-composite-pair-concat | FTS-055 | excluded | CP4595 | Direct concatenation of two existing SQL JSON key parts grew refresh and lookup stack sums by 32 B. Removed the trial and kept encoding parity tests. |
| sql-composite-refresh-scratch | RPD-150 FTS-055 | held | CP4597 | Reuse the field slice across one rebuild. Saved 479952 B on three fields and 2559744 B on sixteen with unchanged retention and frame sums. Mixed rows also saved 479952 B. Await schedule 002. |
| sql-composite-encoded-parts | RPD-150 FTS-055 | excluded | CP4599 | Inline 001 grew the ready frame. Builder 002 grew the posting allocation path by 104 B. Timing closed despite heap savings. |
| plain-string-blocks | FTS-056 | held | CP4786 | Tantivy draft writer/merge support has no matching segmented Hatrie fast-field owner or measured caller. |
| generated-ranking-ties | FTS-057 | excluded | CP5219 | Tantivy #3408 adds RLE interleaved DenseUuid sorting and merge remapping, stacked on generated-ID work. Current-head CI run #52950654528 fails stable compilation and `test-all` with E0308 in `term_weight.rs:129`; other test jobs were cancelled. No comparative benchmark is reported. Hatrie has no segment-backed generated-ID owner, and generated tie values would change its row-ID tie order. No exact local attempt or timing; keep excluded without adding an ID. |
| required-clause-construction | FTS-058 | excluded | CP4166 | No Boolean scorer builder to reorder before allocation. |
| cross-block-posting-seek | FTS-059 | excluded | CP4168 | No matching linear block walk. Within-container lookup belongs to TR-58. |
| boxed-scorer-buffer | FTS-060 | excluded | CP4169 | No boxed AND scorer retaining term storage. |
| term-block-prefix | FTS-061 | excluded | CP5218 | Open, non-draft Tantivy PR #3406 implements SSTable v4 shared term-key prefixes with v2/v3 read compatibility, but Hatrie delegates SSTable encoding to Pebble and has no owned term-block codec or caller. The PR reports no comparative benchmark; no exact Hatrie attempt, failure, or timing exists. Keep excluded until a local owner and matched parity/size/read evidence exist. |
| posting-metadata-packing | FTS-061 | excluded | CP5218 | Open, non-draft Tantivy PR #3406 encodes `TermInfo` columns as per-block min plus bitwidth. Hatrie has no serialized term dictionary or per-term `TermInfo`; the prior whole-column dictionary failures are adjacent, not trials of this format. No exact Hatrie attempt, failure, or matched timing exists. Keep excluded until an owned caller and matched metadata/parity evidence exist. |
| separator-capacity | FTS-062 | excluded | CP4171 | No shortening SSTable builder retaining separator buffers. |
| random-string-decode | FTS-063 | held | CP5213 | Quickwit's plain codec is a concrete non-dictionary fast-field design, but Hatrie has no segmented string fast-field owner or caller. The docs say it cannot directly aggregate, range-query, or sort; no matched Hatrie benchmark exists. CH-051/C216 dictionary results are adjacent, not plain-codec measurements. |
| sort-key-lookup | FTS-064 | held | CP4173 | Require a matching string sort path and equivalent collation and NULL behavior. |
| nested-dictionary-aggregation | FTS-065 | excluded | CP4175 | Flat dictionary groups lack the nested collector targeted by the proposal. |
| composite-aggregation | FTS-066 FTS-222 | excluded | CP4800 | Tantivy #3394's per-bucket duplicate correction overlaps FTS-066; Hatrie has no composite collector or cursor consumer, and the correction changes doc_count. |
| sorted-distinct-u32-type | FTS-222 | excluded | CP4800 | Tantivy's exported wrappers change callback signatures; Hatrie has no equivalent type or measured performance improvement, and Into APIs append to caller-owned prefixes. |
| numeric-u128-linear-run-fastfield | FTS-223 | excluded | CP4801 | No persistent u128 fast-field owner: Hatrie's packed numeric columns are int64/float64, and SQLDecimal128 is a RowBinary/arithmetic type. |
| first-class-u128-column-api | FTS-224 | excluded | CP4802 | Adds new public numeric type, term, query, and aggregation behavior; Hatrie has no generic unsigned U128 column owner. |
| unique-id-fastfield-term-lookup | FTS-245 | excluded | CP4840 | Tantivy #3400 reads generated UniqueId TermQuery/TermSetQuery values from `.fast` and avoids `.term`/`.idx` storage. Full source library tests and all-feature check pass, but no comparative benchmark is reported. Hatrie has SQL UUID strings, not generated unique-ID semantics or a direct fast-field term lookup owner. FTS-057 and FTS-223/224 are adjacent. New field/uniqueness/query behavior is outside scope; no local timing. |
| packed-fastfield-range-id-scan | FTS-246 | excluded | CP4841 | Tantivy #3303 adds a full-range short-circuit and chunked high-level numeric fast-field range-to-ID scan. Hatrie stores fixed-width 64-bit numeric columns, with segment min/max metadata and exact row predicates; no compressed fast-field range-ID owner exists. FTS-012 is low-level range decoding, FTS-211 is segment pruning, and RPD-204/205 are codec write/full-block decode. No exact local attempt or matched timing; direct transfer needs a new query/index path. |
| parent-bucket-term-result-sizing | FTS-247 | excluded | CP4846 | OpenSearch #23768 sizes per-parent terms result structures by the owning bucket's collected child count when `min_doc_count` is positive, while retaining global-ordinal sizing when zero-count buckets must be emitted. The source reproduction reports equal response hashes and 4,800 MB of outside-TLAB allocations before versus zero after for 1,000 parents with 50 terms each. Hatrie's current columnar group paths grow states only as matched keys appear and have no nested parent-bucket terms array. MZ-026's code-keyed flat grouping is a separate mechanism. No exact local attempt or matched timing exists. |
| avx512-filter-vec-backend | FTS-248 | held | CP4847 | Tantivy #3403's AVX-512F/POPCNT `filter_vec_in_place` compacts matching u32 range row IDs; Hatrie's closest C015 owner is AVX2 int64 equality/inequality into a selection mask. The host Ryzen 9 5950X lacks AVX-512, and no in-repo production caller or exact local attempt exists. Hold for parity and matched timing on capable hardware. |
| nested-rewrite-permit-sharing | FTS-249 | excluded | CP4848 | OpenSearch #24147 shares a counted local search permit with nested rewrite callbacks only for the same workload group and throttle principal. Hatrie has no query-rewrite callback or task-parent context; the nearest C231 controller is opt-in and has no nested rewrite/task-parent caller. The upstream change fixes a 429 by changing admission behavior and reports no comparative timing. No exact Hatrie attempt or matched timing exists. |
| live-doc-rank-remap | FTS-250 | held | CP4849 | Lucene #17215 uses live-doc word-prefix ranks plus popcount to map merge document IDs and reports lower merge CPU/DocMap heap upstream. Hatrie's existing CompactMemory remaps reusable backing slots, but its known-live same-owner A/A failed stability in five of six cells. Reopen only with materially different stable controls or a controlled runtime, then exact parity. No local rank-remap timing exists. |
| same-position-ngram-token-filter | FTS-225 | excluded | CP4803 | Hatrie has no n-gram token stream with multiple token texts at one position; set-style term dedup and byte-trigram LIKE pruning are different owners. |
| bitpacked-range-bound-normalization | FTS-226 | excluded | CP4804 | Tantivy fixes upper-bound saturation below a bitpacked column minimum; Hatrie has no min-relative bitpacked fast-field transform. FTS-211 covers adjacent direct min/max segment skipping. |
| boolean-intersection-scorer-retention | FTS-227 | excluded | CP4809 | Tantivy avoids retaining an oversized scorer vector during Boolean intersection construction. Hatrie has no boxed scorer objects or retained empty-intersection buffer; its query-local Roaring posting descriptors are a different allocation. |
| roaring-run-container | FTS-228 | held | CP4810 | Lucene's per-block RunDocIdSet may fit Hatrie's internal RoaringBitmap owner, but public snapshot/visitor views expose array and bitset payloads only. Hold for exact Add/Remove/clone/restore/view parity and stable clustered, fragmented, and random controls; no local candidate timing exists. |
| unordered-segment-top-k | FTS-067 | held | CP4185 | No segment merger. Preserve score bits and equal-score tie order. |
| competitive-top-n | FTS-068 | represented | CP4186 | The current columnar SQL path already uses the evolving threshold. |
| bulk-aggregation-collection | FTS-069 | held | CP4187 | Block traversal exists on the screened path. No matching dispatch cost shown. |
| sql-tdigest | FTS-070 CH-40 | represented | CP4187 | APPROX_TDIGEST_PERCENTILE uses the existing bounded digest. |
| tdigest-state-merge | FTS-070 CH-U43 | represented | CP4187 | SQL exposes state creation and merge with compression checks. |
| gk-quantiles | CH-40 | excluded | CP4250 | A separate GK implementation would add new estimator semantics. |
| digest-replacement | FTS-070 | excluded | CP4187 | Switching digest algorithms can change estimates and serialized state. |
| approximate-sparse-retrieval | FTS-071 | excluded | CP4187 | Approximate neural search requires a new result contract. |
| wildcard-substring | FTS-072 | represented | CP4197 | SQL LIKE already uses literal substring search and prepared pattern parts. |
| empty-dictionary-offsets | FTS-073 | held | CP4215 | Test-only packed equality requires stable controls including malformed and NULL cases. |
| split-search-scheduling | FTS-074 | held | CP4197 | No distributed split scheduler or merge-priority workload. |
| segment-slice-borrow | FTS-075 | held | CP4198 | Cache copies isolate loader ownership. Require proven exclusive transfer. |
| live-term-count | FTS-076 | held | CP4220 | No count-only caller. Enumeration and rank are distinct. |
| selective-bigrams | FTS-077 | held | CP4230 | Need exact all-rare fallback and unchanged phrase metadata. |
| reverse-wildcard-index | FTS-078 | held | CP4230 | No reverse dictionary with matching collation, escape and update semantics. |
| prewhere-stream | CH-001 CH-U19 | represented | CP4252 | Single-source streaming supports PREWHERE. Specialized plans can combine predicates. |
| ordered-mark-pruning | CH-002 FTS-211 | represented | CP4779 | Typed columnar min/max sidecars skip disjoint range segments; FTS-211 maps to this existing path. |
| physical-part-pruning | CH-002 | represented | CP4251 | Validated parts permit a single-part fast path. Preserve multi-part fallback. |
| partition-predicate-forwarding | CH-003 | represented | CP4251 | Optional CACHE and KEYS resolver retains WHERE evaluation. CP3300 found no concrete backend. |
| composite-mark-index | CH-U18 | represented | CP4251 | Caller-owned packed bounds support explicit NULL order and unsorted fallback. |
| sparse-mark-cache | CH-06 | represented | CP4251 | Typed-table range metadata has an opt-in cache independent of physical pruning. |
| skip-index-explain | CH-U49 C236 | represented | CP4251 | Direct JSON-path equality probes expose selected and rejected marks only. |
| typed-row-expiry | CH-007 | represented | CP4251 | Indexed purge supports processing and event time with optional scheduled maintenance. |
| typed-cell-expiry | CH-008 | represented | CP4251 | Cell masking covers reads and statistics. Physical purge emits updates. |
| expired-row-rollup | CH-009 | represented | CP4251 | Explicit scheduler registration aggregates expired rows without historical replay. |
| result-settings-fingerprint | CH-02 | represented | CP4251 | Explicit settings fingerprint participates in result-cache identity. |
| result-cache-counters | C208 | represented | CP4251 | Hit, miss, bypass and eviction counters observe cache outcomes. |
| namespace-admission-profile | CH-03 | represented | CP4251 | NamespaceQueryGovernor supports profile limits and dry runs. |
| query-log-rotation | CH-04 M-U25 | represented | CP4253 | Optional size and age limits bound SQLQueryLog archives. |
| typed-storage-events | CH-05 | represented | CP4251 | Bounded in-memory event ring records part and merge activity. |
| async-journal-dedup | CH-U01 CH-017 | represented | CP4251 | Durable keyed retries cost more. Keep persisted fingerprint compatibility. |
| sql-mutation-dedup | CH-10 CH-U34 | represented | CP4252 | ExecuteSQLMutationIdempotent journals SQL retries separately. |
| pipeline-insert-identity | C250 | represented | CP4251 | Optional durable AsyncInsertDeduplicator has no in-repository production constructor caller. |
| async-http-wait | C203 | represented | CP4251 | Admission and durable completion remain distinct HTTP acknowledgment modes. |
| projection-idempotency | C204 | represented | CP4251 | Projection and refreshed view metadata carry retry identity. |
| external-order-runs | CH-U02 C228 | represented | CP4251 | Stable sorted runs serve direct external streams. |
| external-distinct-runs | CH-U04 | represented | CP4251 | External distinct retains exact equality and NULL semantics across runs. |
| group-merge-budget | C227 | represented | CP4251 | MaxGroupMergeBytes bounds decoded group merge inputs. |
| external-window-stream | CH-U05 | represented | CP4251 | Direct external streams support bounded window state. |
| qualify-stage | C220 | represented | CP4251 | Post-window filtering precedes DISTINCT, sorting and limits. |
| incremental-frame-window | C225 | represented | CP4251 | Repeated ordered frames reuse incremental state. |
| limit-with-ties | C221 CH-U45 | represented | CP4252 | Boundary ties extend SQL limits deterministically. |
| journal-mutation-status | CH-U07 | represented | CP4251 | Journal sequences support restart-safe status. Live failure handles are process-local. |
| mutation-progress | C238 | represented | CP4251 | Queue estimates derive remaining rows and elapsed progress at read time. |
| projection-advice | CH-012 CH-17 CH-U10 | represented | CP4251 | Opt-in observations inform cost ranking. CP3335 found extra allocations and no production caller. |
| projection-explain | C237 | represented | CP4251 | Explain reports selection and estimated IO independently of recommendations. |
| aggregate-frame | CH-U03 C223c | represented | CP4251 | Bounded checksummed HAG1 frames carry versioned state. |
| aggregate-registry | CH-U03 | represented | CP4251 | Typed dispatch validates exact kind and version with extra cost over direct framing. |
| hll-register-merge | C223 C223a FTS-172 | represented | CP4251 | Matching precision allows per-register maxima. |
| count-min-merge | C223 C223b | represented | CP4251 | Matching shapes allow saturating counter merges. |
| count-min-base64-writer | RPD-215 | held | CP4909 | CP4905 normal timer controls closed. CP4908 rejected the 192-counter builder (+1,888 B writer frame) and CP4909 rejected direct three-counter output (+56 B). Require a distinct design without frame growth. |
| bitmap-storage-fragment-decode | RPD-216 | represented | CP4912 | LevelDB decodes independently padded Roaring and sparse containers directly into record space with checked length and fallback. No replication claim. |
| fetch-offset-sync-fast-path | RPD-217 | excluded | CP5225 | Redpanda #31395 avoids Seastar coroutine/gate work only when the leader's log-eviction STM is synced in the current term. Hatrie has no Kafka fetch-offset or Raft STM path; the source-only screen has no local timing or exact prior attempt. |
| tdigest-centroid-codec | C223 C223d | represented | CP4251 | Compact centroid frames validate order and compression before merging. |
| bounded-topk-merge | C222 | represented | CP4251 | TopK.Merge combines partition states with bounded capacity. |
| streaming-sketches | CH-039 | represented | CP4251 | Global approximate distinct and percentile queries stream. Grouped shapes retain fallback. |
| sql-distinct-state | CH-U42 | represented | CP4251 | SQL HLL state and merge validate precision and empty inputs. |
| aggregate-combinators | CH-038 CH-36 | represented | CP4251 | SQL supports conditional, OrNull and state operations on supported aggregates. |
| filtered-aggregate-state | CH-038 CH-36 CH-U44 | represented | CP4251 | Filtered state and merge forms preserve arity checks and FILTER composition. |
| replica-repair-plan | CH-019 | represented | CP4252 | BuildReplicaPartRepairPlan orders bounded repairs from verified catalogs. |
| repair-metadata-copy | CH-019 | held | CP4252 | CP3339 closed metadata copy reduction at unstable unchanged controls. |
| incremental-part-objects | CH-022 TT-008 TR-09 | represented | CP4252 | Content-addressed changed objects and manifest chains support incremental backups. |
| backup-file-integrity | TT-009 CH-U50 TR-11 | represented | CP4252 | Per-file hashes and sizes bind the verified backup. |
| backup-log-boundary | CH-U50 TR-11 | represented | CP4252 | A consistent immutable file set binds exact part and WAL boundaries. |
| backup-chunks | C241 | represented | CP4252 | Optional fixed-size chunks deduplicate below whole-file granularity. |
| backup-attachment | C240 | represented | CP4252 | Read-only attachment queries backup data in place. |
| parallel-restore | C242 | represented | CP4252 | Independent verified parts can copy concurrently. |
| selective-restore | CH-023 | represented | CP4252 | Validated partitions or prefixes support atomic subset restore. |
| part-quarantine | CH-024 | represented | CP4252 | PartCatalog verifies attach and restore around bounded detach. |
| cache-checksum-validation | C244 | represented | CP4252 | PartManifest verifies part and column identity before reuse. |
| backup-object-encryption | CH-49 | represented | CP4252 | Object storage supports authenticated payload and manifest rotation. |
| compaction-priority-score | CH-025 | represented | CP4252 | CompactionPriorityPolicy weighs lag against reclaimable bytes. |
| compaction-queue-priority | CH-U27 | represented | CP4252 | ScheduleWithPriority orders queued work by explicit priority. |
| compaction-selection | CH-026 | represented | CP4252 | SelectionPolicy offers size-tiered and time-aware choices. |
| compaction-control | CH-U35 | represented | CP4252 | CompactionController coalesces bounded targets and exposes job state. |
| compaction-age | CH-027 | represented | CP4252 | Scheduler timestamps expose queue and work age. |
| compaction-metrics | C239 | represented | CP4252 | Backlog and amplification describe maintenance costs. |
| mutation-admission-window | CH-13 | represented | CP4252 | SQL mutation admission checks maintenance windows. |
| system-parts | CH-U36 | represented | CP4252 | Provider supplies bounded deterministic part metadata. |
| system-mutations | CH-U37 | represented | CP4252 | Provider supplies lifecycle rows by mutation identity. |
| query-workers | CH-028 | represented | CP4252 | Per-query max_threads limits worker concurrency. |
| identity-quota | CH-029 | represented | CP4252 | Sliding windows charge caller identities for resource use. |
| query-step-limit | CH-030 | represented | CP4252 | MaxExecutionSteps checks cooperative executor work. |
| query-shape-limits | C232 | represented | CP4252 | Row, join and intermediate limits constrain query complexity. |
| query-cpu-budget | C233 | represented | CP4252 | CPU budgets use cooperative cancellation. |
| memory-overcommit-wait | C230 | represented | CP4252 | Query admission can wait for memory before cancellation. |
| workload-budgets | C231 | represented | CP4252 | Workload groups bound concurrency and memory per class. |
| workload-priority | CH-U39 | represented | CP4252 | SQLWorkloadAdmission selects pending work by priority and class weights. |
| table-memory-admission | CH-U24 | represented | CP4252 | Schema budgets limit logical rows across upsert and column batches. |
| query-terminal-log | CH-031 M-U25 | represented | CP4253 | SQLQueryManager can retain status as privacy-safe JSON lines. |
| query-log-sampling | CH-U38 M-U25 | represented | CP4253 | Seeded sampling bounds exported log volume. |
| query-samples | CH-032 | represented | CP4252 | Sampled records expose query CPU, blocking and row counters. |
| stage-profiler | C234 | represented | CP4252 | Stage records include elapsed time and bytes with optional boundary allocations. |
| operator-memory-profile | CH-U26 | represented | CP4252 | RecordMemory aggregates bounded operator counters. |
| part-task-profile | C235 | represented | CP4252 | Read and write profiles aggregate by part and column. |
| distributed-fanout | CH-033 | represented | CP4252 | ExecuteSQLDistributedQuery bounds work and orders shard results. |
| node-local-query-batching | FTS-210 | held | CP4778 | CH-033 has per-shard resolvers but no node grouping or batch contract; no application caller or matched transport evidence exists. |
| replica-range-read | CH-034 | represented | CP4252 | Round-robin assignment permits range retries. |
| replica-partition-read | CH-20 | represented | CP4252 | Caller-assigned partitions stop on reader failure. |
| ordered-limit-stop | CH-21 | represented | CP4252 | Ordered sources can stop early when source budgets permit. |
| pruning-explain | CH-22 M238 | represented | CP4253 | ExplainStep.Pruning reports scan and index decisions. |
| skip-index-residual | CH-24 | represented | CP4252 | Residual counters describe usefulness in explain output. |
| prefix-advice | CH-23 | represented | CP4252 | PrimaryPrefixRecommendations ranks equality before range without changing keys. |
| skip-index-advice | CH-U11 | represented | CP4252 | SkipIndexRecommendations ranks supported JSON paths without installing indexes. |
| index-rebuild-queue | CH-U12 MZ-34 | represented | CP4253 | SQLIndexRebuildQueue supports bounded priority scheduling. |
| projection-refresh-status | CH-18 | represented | CP4252 | IncrementalProjectionRunner reports process-local lag and failures. |
| view-budget | CH-19 | represented | CP4252 | Materialized view creation and refresh enforce storage admission. |
| result-cache-entrypoints | CH-U08 | represented | CP4252 | ConfigureSQLResultCache opts materialized HatTrie queries into caching. |
| result-cache-restore | CH-U09 | represented | CP4252 | Persist and Restore check versioned warm-start entries. |
| result-dependencies | CH-U40 | represented | CP4252 | ResultCache indexes opt-in dependencies and restores them on reload. |
| subquery-cache-scope | C205 | represented | CP4252 | Subqueries can control cache use independently. |
| cache-determinism | C206 | represented | CP4252 | Eligibility excludes nondeterministic expressions. |
| prepared-template-storage | CH-U41 | represented | CP4252 | Persistent prepared templates check schema versions. |
| compiled-handles | C213 MZ-045 | represented | CP4253 | Compiled handles have bounded count and estimated bytes. |
| column-statistics | C209 TT-050 | represented | CP4252 | TypedTable.Stats records counts, extrema and nulls. |
| column-histogram | C210 TT-050 | represented | CP4252 | TypedTable.Histogram estimates selectivity. |
| cardinality-join-order | C211 | represented | CP4252 | SourceCardinalityResolver informs ordering with deterministic fallback. |
| typed-join-probe | C212 | represented | CP4252 | Numeric and boolean hash probes can avoid canonical strings. |
| wasm-functions | C214 | represented | CP4252 | User functions run with explicit resource bounds. |
| sql-dictionary-snapshot | CH-049 C215 | represented | CP4252 | Immutable refresh retains last good data under staleness limits. |
| sql-dictionary-functions | CH-049 CH-U47 | represented | CP4252 | DICT_GET, DICT_GET_OR_DEFAULT and DICT_HAS expose miss behavior. |
| sql-dictionary-pin | CH-U47 | held | CP4252 | The SQL function registry lacks expected-version checks. Separate pinned lookups do not cover it. |
| dictionary-layout | C216 | represented | CP4252 | Cardinality and lookup shape guide layout choice. |
| dictionary-cache | CH-27 | represented | CP4252 | Bounded hatDictionary offers batch refresh and optional stale fallback. |
| dictionary-version | CH-28 | represented | CP4252 | VersionedSource supports pinned refresh and lookup provenance. |
| dictionary-point-join | CH-29 | represented | CP4252 | EXTERNAL point joins can require a matching dictionary version. |
| sql-asof | CH-036 CH-U46 | represented | CP4252 | Keyed temporal SQL matching supports constrained ASOF and ASOF LEFT joins. |
| temporal-cursor | CH-43 | represented | CP4252 | TemporalTable.AsOfJoin reuses cursors with binary-search fallback. |
| interval-treap | CH-44 | represented | CP4252 | Embedded subtree metadata replaces sorted interval bucket rebuilding. |
| broadcast-planning | CH-45 | represented | CP4252 | GlobalJoinBroadcastPlanner bounds reuse by size and epoch. |
| array-expansion | CH-037 | represented | CP4252 | Direct arrays and explicit nested paths support row expansion. |
| spill-hash-partitions | C226 | represented | CP4252 | Partitioned hash joins spill bounded runs. |
| join-overflow | C229 | represented | CP4252 | Auto, reject and spill preserve exact output without truncation. |
| spill-bloom | CH-U14 | represented | CP4252 | SpillBloom filters bounded spill joins. |
| runtime-join-bloom | CH-U14 | represented | CP4252 | Streaming CACHE equality joins can skip probes on definite misses. |
| group-limit | C219 | represented | CP4252 | LIMIT BY bounds per-group output. |
| group-limit-early-callback | C219 | held | CP4252 | CP4207 rejected early output that lost or delayed an ordered-source error. |
| arg-extreme | CH-040 C224 | represented | CP4252 | Base argMin and argMax preserve deterministic ties and stream eligible global queries. |
| arg-extreme-state | CH-37 | represented | CP4252 | Serialized scalar states support matching merge functions. |
| grouping-sets | CH-041 | represented | CP4252 | Eligible grouping sets share one-pass state. |
| sample-pushdown | CH-042 | represented | CP4252 | SampledSourceResolver enables repeatable storage sampling. |
| sql-bitmap | CH-38 | represented | CP4252 | SQL bitmap aggregation and exact set operations exist. |
| bitmap-selective-probes | CH-38 | held | CP4347 | Schedule 002 closed at unchanged controls. Three of nine cells failed pair stability. No candidate timing. Engine CH-038 is unrelated. |
| bitmap-json-sizing | CH-38 | held | CP4252 | CP4222 requires stable controls for exact-size output. |
| adaptive-distinct | CH-39 | represented | CP4252 | AUTO_COUNT_DISTINCT promotes exact keys to HLL after the configured limit. |
| bounded-group-array | CH-41 | represented | CP4252 | Literal limits stop evaluation after the first accepted values. |
| window-exclusion | CH-42 | represented | CP4252 | Aggregate and arg-extreme windows support group frames and exclusions. |
| json-scalar-materialization | CH-U20 C248 | represented | CP4252 | Requested paths materialize into aligned scalar columns with presence and validity bits. |
| json-path-promotion | CH-31 C248 | represented | CP4252 | Repeated paths can be promoted with source generation checks. |
| json-scalar-adapter | CH-044 C248 | represented | CP4252 | Bounded HatTrie adapter falls back on cold paths. |
| json-scalar-topn | CH-U20 | represented | CP4252 | Bounded JSON_VALUE ordering can consume typed paths. |
| json-scalar-group | CH-U20 | represented | CP4252 | Narrow JSON_VALUE grouped counts reuse scalar columns. |
| map-path-projection | CH-045 CH-30 | represented | CP4252 | Optional map resolver receives only supported object-rooted paths. |
| json-path-construction | CH-31 | held | CP4252 | CP4242 requires stable paired controls before timing path reuse. |
| columnar-framing | CH-046 | represented | CP4252 | Typed HTTP blocks use per-column framing. |
| adaptive-numeric-codecs | C247 | represented | CP4252 | Delta and Gorilla encoding retain raw fallback. |
| parallel-format-parse | CH-047 | represented | CP4252 | NDJSON and CSV parsing can run in parallel with ordered results. |
| stream-record-import | CH-U21 | represented | CP4252 | CSV and JSONEachRow readers bound ingestion one record at a time. |
| csv-import-recovery | CH-U21 | held | CP4252 | CP4238 deferred matched bounded-reader controls. |
| json-import-recovery | CH-U21 | held | CP4252 | CP4240 requires null-row parity and stable controls on five workloads. |
| column-batch-append | CH-U22 T217 | represented | CP4252 | AppendColumnar validates complete scalar batches. |
| async-queue-monitor | CH-U23 | represented | CP4252 | Queue registry exposes status and flush controls. |
| columnar-predicates | CH-048 | represented | CP4252 | Direct string, literal range and null kernels retain fallback. |
| field-bound-between | CH-048 | held | CP4252 | CP4208 rejected the field-bound kernel after a result budget violation. |
| decimal-kernels | CH-U15 | represented | CP4252 | Fixed-width arithmetic checks overflow and compares decimal words. |
| decimal-codecs | CH-32 | represented | CP4252 | RowBinary carries Decimal128 and Decimal256 schema metadata. |
| uuid-fixed-storage | CH-33 | held | CP4252 | Reverted after slower physical scans and more expensive public reads. Do not retry unchanged. |
| typed-ip | CH-34 FTS-187 | represented | CP4252 | RowBinary supports typed IPv4 and IPv6 values. |
| typed-ip-json | CH-34 | held | CP4252 | CP4229 deferred CPU and allocation controls for JSON output. |
| enum-codecs | CH-35 | represented | CP4252 | Enum8 and Enum16 enforce schema labels and codes. |
| adaptive-dictionary | CH-U16 | represented | CP4252 | A bounded first batch informs typed-table string admission. |
| packed-string-column | CH-51 | represented | CP4252 | LowCardinalityStringColumn packs codes and supports HLC1 snapshots. |
| adaptive-uint-set | CH-U17 | represented | CP4252 | Uint64Set selects an exact sorted, bitmap or hash layout. |
| kafka-batch-adapter | CH-46 | represented | CP4254 | KafkaTableSource provides bounded polling and atomic batch application. |
| offset-inspection | C249 | represented | CP4252 | Read-only offset inspection leaves consumer position unchanged. |
| remote-table-ranges | CH-47 | represented | CP4252 | RemoteTableFunctionResolver handles HTTP ranges and S3 endpoint mapping. |
| schema-inference | CH-48 | represented | CP4252 | Bounded inference uses conservative JSON fallback. |
| rowbinary-stream | CH-50 | represented | CP4252 | HTTP output and bounded embedded or HTTP input use RowBinary. |
| persist-shard | MZ-001 | represented | CP4253 | DurablePersistShard provides bounded local persistence. |
| snapshot-gate | MZ-002 | represented | CP4253 | SnapshotFrontierGate validates fixed inputs before releasing a snapshot. |
| restore-progress | MZ-003 | represented | CP4253 | Snapshot restore reports byte and entry progress with atomic cancellation. |
| restore-checkpoint | MZ-003 TT-042 TR-10 | represented | CP4253 | Bundle and repository restores can checkpoint a source-bound plan. |
| retention-scheduler | MZ-004 MZ-03 | represented | CP4253 | FrontierCompactionScheduler coordinates retention and logical compaction. |
| typed-change-hold | MZ-005 MZ-02 | represented | CP4253 | TypedTableChangeReadHold pins change history and exposes since and upper bounds. |
| generic-antichain | MZ-006 | represented | CP4253 | Generic Antichain removes dominated timestamps. |
| flat-antichain | MZ-08 | represented | CP4253 | FrontierAntichain stores bounded flat frontiers. |
| source-frontier-check | MZ-007 | represented | CP4253 | SQLSourceFrontierResolver checks availability and readiness. |
| temporal-validity | MZ-009 | represented | CP4253 | VALID_AT evaluates half-open intervals. |
| journal-sink | MZ-011 | represented | CP4253 | CommandJournalSink supports bounded delivery. |
| journal-sink-transaction | MZ-012 MZ-45 | represented | CP4253 | Sink commits output and journal watermark together. |
| journal-source-checkpoint | MZ-013 | represented | CP4253 | CommandJournalSourceCheckpointCoordinator persists source progress. |
| upsert-consolidation | MZ-014 | represented | CP4253 | UpsertBatch retains the last value per key. |
| cdc-normalization | MZ-015 | represented | CP4253 | NormalizeCDCEnvelope validates dynamic changes. |
| rolling-schema | MZ-016 | represented | CP4253 | CheckRollingCompatibility accepts compatible additive fields. |
| partition-hydration | MZ-017 | represented | CP4253 | Snapshot and Pebble loaders dispatch independent partitions. |
| manager-compute-pool | MZ-018 | represented | CP4253 | SQLQueryManager can dispatch work to a bounded compute pool. |
| namespace-compute-pool | MZ-019 | represented | CP4253 | NamespaceQueryGovernor isolates workers and queues by namespace. |
| scheduler-resize | MZ-020 | represented | CP4253 | ResizableScheduler changes the target while work is in flight. |
| replica-handoff | MZ-021 | represented | CP4253 | ReplicaHotHandoff coordinates bounded snapshot installation. |
| json-index-ready | MZ-022 | represented | CP4253 | WaitSQLJSONIndexReady waits with cancellation. |
| cluster-index-placement | MZ-023 | represented | CP4253 | ComputeCluster scopes equality and range index selection. |
| arrangement-scoring | MZ-024 | represented | CP4253 | EXPLAIN scores existing arrangements for a workload. |
| arrangement-sharing | MZ-025 | represented | CP4253 | TypedTableAggregateArrangements shares canonical definitions. |
| arrangement-registry-sharding | MZ-025 | held | CP4253 | Parallel Acquire sharding closed at unstable A/A. |
| active-definition-count | MZ-025 | held | CP4253 | Registry counter candidate remains unverified. Do not repeat the closed 12-pair schedule. |
| group-dictionaries | MZ-026 | represented | CP4253 | Typed aggregate grouping can encode dictionary values. |
| arrangement-memory | MZ-027 M243 | represented | CP4253 | Aggregate stats expose retained memory by component. |
| aggregate-group-order | MZ-028 | represented | CP4253 | Cached sorted group references support delta insertion and merge. |
| delta-join | MZ-030 M215 | represented | CP4253 | IncrementalJoin applies signed inner-join changes. |
| skew-routing | MZ-031 | represented | CP4253 | Heavy-key tracking informs deterministic exchange routing. |
| late-reclocking | MZ-032 | represented | CP4253 | Remap sidecar preserves monotone input and processing frontiers. |
| local-oracle | MZ-033 | represented | CP4253 | TimestampOracle assigns process-local timestamps. |
| global-oracle | MZ-033 | represented | CP4253 | GlobalTimestampOracle fences epochs and assigns contiguous ranges. |
| signed-operators | MZ-034 | represented | CP4253 | Differential operators propagate signed rows. |
| incremental-multiset | MZ-035 M208 | represented | CP4254 | IncrementalMultiset preserves multiplicity and row conflicts. |
| multiset-small-batch | MZ-035 | held | CP4253 | CP4211 rejected the mixed-key shortcut for NaN and typed nil byte rows. |
| fixpoint-worklist | MZ-036 | represented | CP4253 | RunFixpoint provides a bounded FIFO worklist. |
| weighted-topk | MZ-037 M-U30 MZ-31 M216 | represented | CP4253 | IncrementalTopK maintains signed weights and rank changes. Automatic planner wiring remains open. |
| incremental-distinct | MZ-039 | represented | CP4253 | Signed changes update distinct membership. |
| incremental-percentile | MZ-040 | represented | CP4253 | Weighted order statistics support exact percentile updates. |
| view-staleness | MZ-041 | represented | CP4253 | Refresh tasks can report maximum staleness. |
| view-selective-refresh | MZ-042 M236 | represented | CP4253 | RefreshChanged selects views through the reverse dependency index. |
| cross-object-ddl | MZ-043 | excluded | CP4253 | Atomic source, view, index and sink DDL would add a transaction contract. |
| explain-cost | MZ-044 | represented | CP4253 | EXPLAIN COST estimates operator CPU and memory. |
| explain-workload-reuse | MZ-045 | represented | CP4253 | EXPLAIN shares one workload across recursive scan and join advice. |
| arrangement-plan-cache | MZ-045 M214 | represented | CP4253 | SQLArrangementPlanCache reuses metadata across compatible plans. |
| frontier-cancellation | MZ-046 | represented | CP4253 | NewFrontierCancellation ties context lifetime to progress. |
| cluster-routing | MZ-047 | represented | CP4253 | Managed queries can target named compute clusters. |
| connector-rotation | MZ-048 | represented | CP4253 | ConnectorRegistry serializes connector resource rotation. |
| resumable-export | MZ-049 | represented | CP4253 | Journal snapshot export supports resumption from immutable data. |
| journal-branch | MZ-050 | represented | CP4253 | BranchAt replays an isolated in-memory timeline. |
| logical-union-base-arity | MZ-051 | excluded | CP5236 | No Hatrie MIR arity pass exists; applying this traversal to SQL would skip branch-column validation and could change errors or output. No behavior-preserving candidate or matched timing exists. |
| upsert-feedback-key-prefix-decode | MZ-052 | excluded | CP5238 | Hatrie has no encoded UPSERT feedback-row key decoder: `MaterializedSource.Upsert` takes a complete map with no in-repository non-test caller, while `TypedTable.Upsert` takes the key separately. No matching current path or local timing exists. |
| fresh-worker-command-history | MZ-053 | excluded | CP5239 | Hatrie has no Materialize-style compute worker/controller reconciliation path. `cloneAsyncCommandRequest` and `AtomicCommandBatch.Add` preserve caller-owned data after handoff; removing those copies would change ownership behavior. No matching current path or local timing exists. |
| projection-only-rewrite | MZ-054 | held | CP5240 | A direct-field projection might skip an inert `rewriteSQLQuery` pass, but the pass also folds expressions, recurses into nested queries, and prunes dead derived columns. No narrow candidate, parity test, or matched timing exists; wait for test-first parity and stable same-workload controls. |
| connector-checkpoint | M-U01 | represented | CP4253 | ConnectorRegistry persists bounded lifecycle status. |
| catalog-compatibility | M-U02 MZ-016 | represented | CP4253 | Fingerprints and compatibility plans govern schema changes. |
| source-snapshot-pages | M-U03 | represented | CP4253 | Authenticated paging bounds external snapshot ingestion. |
| multi-source-snapshot | M-U04 | represented | CP4253 | SQLMultiSourceSnapshotCoordinator captures authenticated source state. |
| arrangement-recovery | M-U05 | represented | CP4253 | Typed table recovery can capture and restore arrangements separately. |
| differential-window | M-U06 | represented | CP4253 | Weighted windows handle retractions and late rows. |
| late-data-policy | M-U07 | represented | CP4253 | DifferentialDataflow enforces lateness and correction policy. |
| temporal-join-compaction | M-U08 | represented | CP4253 | Compact checks safe eviction against both sides of the join. |
| frontier-snapshot | M-U09 | represented | CP4253 | FrontierRegistry saves bounded durable snapshots. |
| temporal-compaction-advice | M-U10 | represented | CP4253 | Update, byte and frontier thresholds inform compaction. |
| arrangement-advisor | M-U11 | represented | CP4253 | Aggregate and join advice checks exact reuse and hydration state. |
| arrangement-explain | M-U12 M238 | represented | CP4253 | Explain metadata includes arrangement keys and reuse. |
| scan-cardinality | M-U13 | represented | CP4253 | Available source and JSON index statistics inform scan estimates. |
| object-dependencies | M-U14 | represented | CP4253 | Versioned catalog rows expose objects and dependencies. |
| source-status | M-U15 | represented | CP4253 | SHOW SOURCE STATUS reports bounded readiness and lag. |
| session-view-transaction | M-U16 | represented | CP4253 | ApplyViewChanges stages dependent session views before publication. |
| projection-backfill | M-U17 | represented | CP4253 | BackfillAtFrontier coordinates partition handoff. |
| sink-commit-ledger | M-U18 | represented | CP4253 | SQLSinkExactlyOnceLedger passes explicit commit identities. |
| source-transactions | M-U19 MZ-17 | represented | CP4253 | SQLSourceTransactionEnvelope groups mutations across relations. |
| connection-resources | M-U20 | represented | CP4253 | ResourceRegistry bounds named connection resources. |
| role-catalog | M-U21 | represented | CP4253 | RoleCatalog manages ownership and namespace hierarchy. |
| connector-retry-journal | M-U22 | represented | CP4253 | Transaction intents and outcomes support bounded retries. |
| cluster-admission | M-U23 M221 | represented | CP4253 | SQLClusterAdmission isolates named serving and maintenance budgets. |
| cluster-classes | M-U24 | represented | CP4253 | Class and priority affect cluster admission. |
| metrics-catalog | M-U26 | represented | CP4253 | SQLDataflowMetricsCatalog bounds source, compute and sink records. |
| logical-publication | M-U27 | represented | CP4253 | SQLPublication exposes fixed-schema contiguous changes. |
| expression-monotonicity | M-U28 | represented | CP4253 | AnalyzeSQLExpressionMonotonicity reports proven expression properties. |
| recursive-retractions | M-U29 MZ-41 | represented | CP4253 | IncrementalRecursiveReachability emits signed changes. |
| aggregate-retraction | M-U31 | represented | CP4253 | Aggregate capabilities opt into retraction and serialization. |
| function-purity | M-U32 | represented | CP4253 | Validated metadata declares determinism and purity. |
| frontier-retention | M-U33 M246 | represented | CP4253 | FrontierRetentionRegistry supports history leases and age or byte policies. |
| subscription-cancel | M-U34 | represented | CP4253 | Acknowledged cancellation supports checkpoint resumption. |
| snapshot-readiness | M-U35 | represented | CP4253 | SQLSnapshotReadinessRegistry bounds waiting for object readiness. |
| arrangement-hydration | M-U36 | represented | CP4253 | Join and aggregate hydration expose status and cancellation. |
| compaction-diagnostics | M-U37 | represented | CP4253 | CompactionDiagnostics reports per-arrangement activity. |
| part-catalog-checkpoint | M-U38 | represented | CP4253 | PartCatalog checkpoints preserve immutable part state. |
| partition-order-metadata | M-U39 | represented | CP4253 | SQLPartitionOrderRegistry exposes declared ordering. |
| schema-registry | M-U40 MZ-016 | represented | CP4253 | SourceSchemaRegistry indexes source versions and fingerprints. |
| webhook-dedup | M-U41 | represented | CP4253 | WebhookEventDeduplicator checks event identity and payload. |
| connector-pause | M-U42 | represented | CP4253 | Paused connector checkpoints retain opaque offsets. |
| sink-lag | M-U43 | represented | CP4253 | SinkBackpressureRegistry tracks emitted and acknowledged frontiers. |
| visibility-barrier | M-U44 | represented | CP4253 | SQLDataflowVisibilityCoordinator gates publication across flows. |
| join-alternative-selection | M-U45 | represented | CP4253 | SelectTypedTableJoinArrangement scores exact alternatives without mutating the registry. |
| differential-checkpoint | M-U46 | represented | CP4253 | HDF1 serializes typed differential state with integrity checks. |
| subscription-progress-frame | M-U47 | represented | CP4253 | QPF1 carries bounded progress-only records. |
| connector-remediation | M-U48 | represented | CP4253 | Health remediation bounds retries and supports cancellation. |
| catalog-migrations | M-U49 | represented | CP4253 | Dependency validation precedes serial migration and recovery. |
| frontier-backup | M-U50 | represented | CP4253 | Binary manifest describes restore order and journal boundaries. |
| sorted-dictionary | MZ-026 | represented | CP4253 | Sorted arrangements can admit and demote dictionary strings. |
| vector-group-codes | MZ-026 | represented | CP4253 | Binary grouping consumes trusted dictionary codes directly. |
| frontier-debt | MZ-04 | represented | CP4253 | FrontierRetentionSnapshot reports blocked progress and compaction debt. |
| sealed-upsert-run | MZ-05 | represented | CP4253 | SealedUpsertRun uses bounded front-coded sorted records. |
| backup-safe-gc | MZ-06 | represented | CP4253 | ObjectStoreTarget plans collection against retained backup objects. |
| source-lag-gate | MZ-07 | represented | CP4253 | FrontierBackpressure gates inputs explicitly. |
| timestamp-domain-lease | MZ-09 | represented | CP4253 | Fenced leases enforce monotone watermarks. |
| source-cutover | MZ-10 | represented | CP4253 | Generation fences and acknowledgments coordinate snapshot cutover. |
| kafka-frontier | MZ-11 | represented | CP4253 | Partition offsets and watermarks support detached snapshots. |
| consumer-fence | MZ-12 | represented | CP4253 | ConsumerGroupFence rejects stale generations. |
| kafka-debezium | MZ-13 | represented | CP4253 | Kafka JSON decoding normalizes Debezium operations. |
| avro-source | MZ-14 | represented | CP4253 | Bounded schema ID cache coalesces fetches for Avro decoding. |
| protobuf-source | MZ-15 | represented | CP4253 | Descriptor and message-path caches support framed Protobuf records. |
| kafka-checkpoint | CH-46 MZ-16 M228 | represented | CP4254 | Existing Kafka path couples rows, offsets and replay markers. |
| source-wait | MZ-18 | represented | CP4253 | Queries can wait for a required source frontier. |
| kafka-pause | MZ-19 | represented | CP4253 | Checkpoints preserve Kafka ingestion lifecycle across fenced generations. |
| sink-two-phase | MZ-20 | represented | CP4253 | SQLSinkTwoPhaseCoordinator persists prepared state. |
| sink-identity | MZ-21 | represented | CP4253 | Frontier-derived identities survive retries. |
| adaptive-sink-batch | MZ-22 | held | CP4253 | Rejected at 1.032x CPU and 1.074x heap on 100 records. |
| sink-audit | MZ-23 | represented | CP4253 | SQLSinkDeliveryAudit records delivery and frontier state. |
| tail-cursor | MZ-24 | represented | CP4253 | Resumable TAIL cursors track subscription position. |
| subscription-heartbeat | MZ-25 | represented | CP4253 | Heartbeat and EmitProgress signal progress without data. |
| subscription-export | MZ-26 | represented | CP4253 | ExportSnapshotsAt fixes the requested frontier. |
| lease-diagnostics | MZ-27 | represented | CP4253 | ActiveLeases reports outstanding compaction pins. |
| temporal-interval-index | MZ-28 | represented | CP4253 | SQLTemporalIntervalArrangement indexes intervals per key. |
| incremental-interval-join | MZ-29 | represented | CP4253 | IncrementalIntervalJoin updates differential interval matches. |
| lookup-join-cache | MZ-30 | represented | CP4253 | SQLLookupJoinCache keys point candidates by frontier. CP4135 found no production constructor caller. |
| arrangement-cost-model | MZ-32 | represented | CP4253 | SQLArrangementCostModel scores reuse alternatives. |
| dataflow-index-advice | MZ-33 | represented | CP4253 | SQLDataflowIndexAdvisor recommends indexes from observations. |
| arrangement-locality | MZ-35 | represented | CP4253 | Advisory hints affect arrangement selection. |
| operator-placement | MZ-36 | represented | CP4253 | PlanDataflowOperatorPlacement plans constrained assignments. |
| exchange-batching | MZ-37 | represented | CP4253 | WorkerLocalExchange bounds partition buffers per worker. |
| pipeline-resize | MZ-38 | represented | CP4253 | ResizablePipeline scales pipeline workers separately from scheduler targets. |
| operator-yield | MZ-39 | represented | CP4253 | OperatorYieldEvery remains off by default. CP4136 measured a slowdown at quantum 64. |
| recursive-limits | MZ-40 | represented | CP4253 | ApplyWithOptions bounds traversal, depth, sources and updates. |
| pipeline-graph | MZ-42 | represented | CP4253 | DataflowGraph and Pipeline.Describe expose dependency and stage metadata. |
| operator-frontier | MZ-43 | represented | CP4253 | OperatorFrontierRegistry tracks lag independently of SQL progress counters. |
| snapshot-fence | MZ-44 | represented | CP4253 | SQLSnapshotTokenCodec carries session snapshot identity into AsOfFrontier. |
| schema-barrier | MZ-46 | represented | CP4253 | Prepare, acknowledge and commit coordinate schema changes. |
| timeline-reconciliation | MZ-47 | represented | CP4253 | Recovery planner compares recorded progress and requests replay when needed. |
| space-catalog-migration | MZ-48 | represented | CP4253 | SpaceCatalog publishes normalized checksummed manifests. |
| schema-quarantine | MZ-49 | represented | CP4253 | Bounded callbacks handle incompatible decoded rows. |
| plan-frontiers | MZ-50 M239 | represented | CP4253 | SQLPlanSnapshot reports required frontiers and query start time. |
| changefeed-progress | M201 M209 | represented | CP4253 | ChangefeedFrontier publishes monotone progress. |
| changefeed-checkpoint | M202 | represented | CP4253 | Persisted ChangefeedCheckpoint binds progress to a source. |
| snapshot-free-subscription | M203 | represented | CP4253 | Consumers with state may omit initial snapshots. |
| subscription-bound | M204 | represented | CP4253 | An exclusive upper sequence limits delivery. |
| subscription-order | M205 | represented | CP4253 | DeterministicOrder sorts within differential batch phases. |
| upsert-envelope | M206 | represented | CP4253 | UpsertEnvelope validates stable keys and current row images. |
| debezium-output | M207 | represented | CP4253 | DebeziumChangefeed emits before and after images for declared keys. |
| differential-fold | M213 | represented | CP4254 | Consolidate equal signed updates before downstream delivery. |
| subscription-frontiers | M209 | represented | CP4253 | Stream consumers observe monotone logical bounds. |
| asof-bounds | M211 | represented | CP4253 | Reads outside the retained half-open interval fail. |
| logical-compaction | M212 | represented | CP4253 | CompactThrough folds earlier updates at a monotone frontier. |
| maintained-point-index | M217 | represented | CP4253 | Point lookups retain complete maintained rows. |
| point-lookup-planner | M218 | represented | CP4253 | Planner chooses between point access and arrangement scan. |
| background-index | M219 | represented | CP4253 | Background builds expose progress frontiers. |
| index-retirement | M220 | represented | CP4253 | Retirement waits for dependent readers. |
| replicated-compute | M222 | excluded | CP4253 | New high availability API doubled bytes and allocations for two replicas. |
| view-hydration-state | M223 | excluded | CP4253 | Serialized lifecycle fields alter the status contract. |
| hydration-eta | M224 | held | CP4253 | Requires the deferred view state machine. |
| persistent-shard-lease | M225 | represented | CP4253 | PersistentShardLease fences shard ownership. |
| durable-frontier-consensus | M226 | excluded | CP4253 | New persistence API. Earlier restore variants could regress fences. |
| first-live-frontier | M227 | excluded | CP4253 | New checkpoint metadata changes recovery behavior. |
| journal-offset-restart | M228 | excluded | CP4253 | The proposed journal API adds restart semantics beyond Kafka. |
| changefeed-schema-relaxation | M229 | excluded | CP4253 | Typed feeds require exact schema versions. |
| blocking-changefeed | M230 | excluded | CP4253 | Blocking on lag changes subscriber overflow behavior. |
| upsert-output-identity | M231 | excluded | CP4253 | Per-record identities extend the commit-level transaction contract. |
| message-checkpoint | M232 | excluded | CP4253 | Numeric progress cannot establish exact-message replay. |
| sink-retry-executor | M233 | held | CP4253 | No current production ledger caller or disconnected retry executor. |
| pending-output-queue | M234 | held | CP4253 | Frontier tracking owns no payloads and no production caller needs this queue. |
| view-invalidation-index | M235 | held | CP4253 | Reverse-index v3 controls exceeded the five percent spread limit. |
| generic-refresh-callback | M236 | excluded | CP4253 | Generic callbacks would require a new graph API. |
| first-read-hydration | M237 | excluded | CP4253 | Lazy first reads would change eager creation and error timing. |
| sql-explain-graph | M240 | represented | CP4253 | Existing ExplainDataflowGraph covers nested and pipeline edges. |
| exchange-explain | M240 | excluded | CP4253 | Adding exchange edges changes versioned JSON and DOT output. |
| optimizer-trace | M241 | represented | CP4253 | Bounded trace records rule decisions. |
| operator-metrics | M242 | represented | CP4253 | ObserveOperator records cumulative updates and batches. |
| arrangement-debt | M244 | represented | CP4253 | CompactionStats measures saturated sequence distance. |
| progress-metrics | M245 | represented | CP4253 | ObserveProgress records frontier throughput and latency. |
| expired-resume | M247 | represented | CP4253 | QuerySubscriptionCheckpointValidator identifies expired history. |
| maintained-expression-cache | M248 | held | CP4253 | Retired after stale-flight and resolver-call behavior failures. |
| read-subscription-fence | M249 | represented | CP4253 | Consistency fence binds point reads to subsequent subscriptions. |
| temporal-alignment | M250 | represented | CP4253 | DifferentialTemporalJoinAligned waits on both inputs. |
| bucket-rebalance | TT-001 | represented | CP4254 | PlanAutomaticBucketRebalance computes target assignments. |
| failover-route-cache | TT-003 | represented | CP4254 | FailoverRouteCache fences routing by generation. |
| journal-write-quorum | TT-004 T-U10 T201 | represented | CP4254 | JournalWriteQuorum tracks exact sequence and fence acknowledgments before caller commit. |
| atomic-cluster-commit | TT-004 | excluded | CP4254 | Acknowledgments alone cannot roll back applied writes across the cluster. |
| hot-standby | TT-006 | represented | CP4254 | HotStandby supports bounded WAL catch-up. |
| snapshot-wal-join | TT-007 RPD-214 | represented | CP4856 | `JoinCommandJournalSnapshot` validates the snapshot before replay. `LoadSnapshotWithMetadata` streams input through a buffered reader and bounded record decoder; PR #30236's broad input-stream mechanism is already present. The existing TT-007 disposition is refreshed here. |
| prefix-backup | TT-010 | represented | CP4254 | Explicit logical prefixes constrain snapshot contents. |
| incremental-restore-cutoff | TT-011 | represented | CP4254 | Snapshot bundles support committed journal sequence cutoffs. |
| restore-metadata-scan | TT-011 | held | CP4254 | CP4209 rejected changed error precedence on corrupt snapshot values. |
| space-store-selection | TT-012 | represented | CP4254 | PersistentSpaceStoreSet binds configured engines to named stores. |
| tuple-range-cache | TT-013 | represented | CP4254 | RangeTupleCache supports bounded range reuse. |
| save-reserve | TT-016 | represented | CP4254 | LevelDB and Pebble saves check optional free-space reserves. |
| native-run-bloom | TT-017 TR-14 | represented | CP4254 | Native persistent Bloom policy filters new runs. |
| page-index-residency | TT-018 | represented | CP4254 | PageIndexResidency bounds retained pages by entries and bytes. |
| packed-spatial | TT-021 T220 | represented | CP4254 | PackedRTree supplies immutable bounding-box search. |
| mutable-spatial | TT-021 | represented | CP4254 | MutablePackedRTree overlays a delta on packed data. |
| sql-spatial | TT-021 | represented | CP4254 | BuildSpatialIndex supplies candidates for geographic SQL predicates. |
| spatial-snapshot | TT-021 | represented | CP4254 | HSI1 snapshots validate materialized spatial indexes. |
| raw-string-equality | TT-023 | represented | CP4254 | Homogeneous JSON string indexes avoid typed encoding. Mixed types retain fallback. |
| online-unique | TT-025 | represented | CP4254 | BuildUniqueIndex checks duplicate non-null values. |
| generated-dependencies | TT-027 | represented | CP4254 | NewValidatedMaterializedSource precomputes generated column order. |
| upsert-conflicts | TT-028 | represented | CP4254 | MaterializedSource.Upsert handles maintained-key conflicts. |
| replace-triggers | TT-029 | represented | CP4254 | Pure before transforms precede apply and ordered after actions remain transactional. |
| atomic-space-ddl | TT-030 | represented | CP4254 | SpaceCatalog.ApplyAtomic publishes validated catalog changes. |
| grpc-command-stream | TT-031 | represented | CP4254 | CommandStream and CommandBatchStream return ordered responses. |
| fiber-quotas | TT-033 | represented | CP4254 | SpawnForTenant bounds retained fibers and steps per Run. |
| scheduler-drain | TT-034 | represented | CP4254 | Scheduler context and bounded drain permit cooperative cancellation. |
| command-timeout | TT-035 | represented | CP4254 | HTTP and gRPC commands share optional timeouts. |
| storage-scheduler-stats | TT-036 | represented | CP4254 | CompactionScheduler.Stats reports maintenance activity. |
| audit-redaction | TT-037 | represented | CP4254 | Audit records are redacted before retention and output. |
| command-grants | TT-038 | represented | CP4254 | Policy checks apply roles and rules to monitored commands. |
| auth-overlap | TT-039 | represented | CP4254 | Previous tokens expire after a configured overlap. |
| space-journal-feed | TT-040 | represented | CP4254 | SubscribeSpace filters exact space keys while retaining global journal position. |
| index-restart | TT-041 | represented | CP4254 | SQL JSON rebuild checkpoints recover across restarts. |
| maintenance-command-gate | TT-043 | represented | CP4254 | Default-off public command gating preserves reads. |
| planner-analyze | TT-050 | represented | CP4254 | Versioned ANALYZE statistics inform what-if planning. |
| planner-stats-snapshot | TT-050 | represented | CP4254 | HPS1 snapshots verify source identity. |
| peer-cooldown | T-U52 | represented | CP4254 | ConnectionPool can increase cooldown after failures. |
| logical-frontier | T-U53 | represented | CP4254 | LogicalFrontier tracks bounded named inputs. |
| sparse-primary-index | T-U54 | represented | CP4254 | Generic SparsePrimaryIndex is distinct from SQL part pruning. |
| zone-map-index | T-U55 | represented | CP4254 | ZoneMapIndex supplies generic min and max skipping. |
| compact-listener | T-U02 RPD-103 | represented | CP4288 | Listener slots bound both pending handshakes and sessions. A failed handshake releases capacity. |
| procedure-registry | T-U03 | represented | CP4254 | StoredProcedureRegistry binds names and versions. |
| bounded-runtime | T-U04 | represented | CP4254 | Capability-free bytecode execution covers a restricted function subset. |
| transaction-settings | T-U05 | represented | CP4254 | SQLSessionTransactionSettings validates session defaults. |
| replica-write-gate | T-U06 | represented | CP4254 | ReplicaWriteGate controls external mutation admission. |
| replica-rpo | T-U07 | represented | CP4254 | Clock-independent replica status computes safe progress gaps. |
| snapshot-coordinate | T-U08 TR-10 | represented | CP4254 | WriteSnapshotWithManifest binds exact journal sequence, size and digest. |
| bootstrap-coordinator | T-U09 T206 | represented | CP4254 | SnapshotWALBootstrapCoordinator checkpoints deterministic bootstrap progress. |
| space-conflict-policy | T-U11 TR-06 | represented | CP4254 | ConflictPolicyRegistry selects policies per space. |
| automatic-failover | T-U12 | represented | CP4254 | AutomaticFailoverCoordinator manages opt-in promotion. |
| membership-journal | T-U13 T207 | represented | CP4254 | MembershipJournal fences generation changes, eviction and rejoin. |
| bucket-migration | T-U14 | represented | CP4254 | PlanBucketMigrations and migration state govern bucket movement. |
| space-catalog | T-U15 | represented | CP4254 | SpaceCatalog names versioned sources and constraints. |
| memtx-table | T-U16 | represented | CP4254 | MemtxTable bounds typed rows in memory. |
| lsm-table | T-U17 RPD-114 | represented | CP4295 | LSMTable flushes bounded memtables and folds newest records over all runs. |
| volatile-cache | T-U18 | represented | CP4254 | VolatileCache provides memory-only LRU storage. |
| tuple-field-journal | T-U19 | represented | CP4254 | TupleFieldOperationJournal persists bounded field edits. |
| online-upgrade | T-U20 | represented | CP4254 | OnlineSpaceUpgrade tracks per-record conversion. |
| versioned-migrations | T-U21 | represented | CP4254 | VersionedMigrationManager executes named plans. |
| cross-index-unique | T-U22 | represented | CP4254 | UniqueConstraintSet coordinates constraints under one lock. |
| tuple-multikey | T-U23 | represented | CP4254 | Typed tuple keys preserve type and duplicate handling. |
| conditional-catalog | T-U24 | represented | CP4254 | ConditionalIndexCatalog maintains predicate-selected entries. |
| spatial-catalog | T-U25 | represented | CP4254 | RTreeSpaceCatalog manages named spatial definitions. |
| index-hints | T-U26 T226 | represented | CP4254 | SQLIndexHint supports FORCE and FORBID with strategy inspection. |
| hinted-query-cost | T226 | held | CP4254 | Selection timing cannot establish hinted execution gains without a caller. |
| config-watch | T-U27 T-U50 | represented | CP4254 | ConfigWatchLog supplies authenticated versioned replay with prefix filtering. |
| peer-lifecycle | T-U28 | represented | CP4254 | Compact sessions and pooled connections expose lifecycle callbacks. |
| stream-recovery | T-U29 | represented | CP4254 | StreamTransactionRecovery protects bounded transaction state. |
| fiber-scheduler | T-U30 | represented | CP4254 | Scheduler runs bounded stackless continuations. |
| fiber-channel | T-U31 | represented | CP4254 | Cooperative channels and conditions coordinate continuations. |
| function-grants | T-U33 | represented | CP4254 | RoleCatalog can restrict function access. |
| space-sync-policy | T-U34 | represented | CP4254 | SpaceSyncPolicyRegistry associates WAL sync policies with spaces. |
| backup-rotation | T-U36 | represented | CP4254 | BackupRotationPolicy governs incremental repository retention. |
| applier-throttle | T-U37 | represented | CP4254 | Optional HTTP journal and gRPC apply hooks pace ordered batches. |
| conflict-log | T-U38 | represented | CP4254 | ConflictIntrospectionLog retains bounded conflict records. |
| typed-space-feed | T-U39 | represented | CP4254 | SpaceChangefeed publishes changes against a fixed schema. |
| tuple-capabilities | T-U40 | represented | CP4254 | TupleFormat advertises compatible format capabilities. |
| ordered-snapshot-cursor | T-U41 TR-42 | represented | CP4254 | OrderedIndex.SnapshotCursor provides stable iteration. |
| cursor-pagination | T-U42 TR-42 | represented | CP4254 | Pagination codec binds continuation to namespace and schema. |
| space-memory | T-U43 | represented | CP4254 | SpaceMemoryQuota reserves caller-declared bytes. |
| runtime-memory | T-U44 | represented | CP4254 | Read-only runtime metrics describe memory use and fragmentation. |
| space-metrics | T-U45 | represented | CP4254 | SpaceOperationMetrics exposes per-space counters. |
| index-hotkeys | T-U46 | represented | CP4254 | Tracker estimates cardinality and hot keys within bounds. |
| peer-pool-cancellation | T-U47 TR-40 | represented | CP4254 | DoWithLifecycleContext composes caller and pool cancellation. |
| peer-retries | T-U48 RPD-175 RPD-176 | represented | CP4336 | RetryPolicy restricts bounded retries by method and caps exponential delay. |
| hedged-read | T-U49 | represented | CP4254 | ExecuteReplicaHedged bounds concurrent replica requests. |
| leader-lease | TR-01 T203 | represented | CP4254 | LeaderLeaseStore.WithFence validates monotone leadership tokens. |
| raft-lease-integration | TR-01 | excluded | CP4254 | Transport and durable consensus integration exceed the lease primitive. |
| replication-quorum | TR-02 | represented | CP4254 | ReplicateCommandWithQuorum acknowledges local and synchronous replica writes. |
| promotion-barrier | TR-03 | represented | CP4254 | ReplicaPromotionBarrier checks monotone catch-up. |
| replication-filter | TR-04 | represented | CP4254 | HTTP replication filters literal key prefixes. |
| target-fanout | RPD-094 TR-05 | represented | CP4273 | MaxInFlightTargets bounds target-group concurrency. |
| compaction-debt-scheduler | TR-13 RPD-117 | represented | CP4295 | CheckInterval polls debt and preserves retryable work. |
| execution-row | TR-17 | represented | CP4254 | Single-source execution skips unnecessary row state and sizes projection maps. |
| borrowed-rowbinary | TR-18 | represented | CP4254 | Borrowed field slices last until the next reader advance. |
| field-offset-cache | TR-19 | represented | CP4254 | PrepareFieldOffsets caches schema offsets with mutation invalidation. |
| plain-value-dispatch | TR-19a | represented | CP4254 | ColumnarBatch.Value specializes plain columns. |
| rebuild-verify | TR-22 | represented | CP4254 | Verify callback checks completed rebuilds. |
| functional-index | TR-23 T223 | represented | CP4254 | BuildFunctionalIndex supports generation-checked SQL access. |
| sql-composite-prefix | TR-25 | represented | CP4254 | SQLIndexInt64 uses leading equalities and one final range. |
| spatial-source | TR-27 | represented | CP4254 | RTreeSpatialSource serves bounded geographic lookups. |
| reverse-iterator | TR-29 | represented | CP4254 | OrderedIndex supports reverse seeks and LastSnapshotCursor. |
| equality-planner | TR-30 TR-31 | represented | CP4254 | CP4216 links posting estimates and ranked conjunct selection as one planner optimization. |
| probe-format-elision | TR-31 | held | CP4254 | CP4217 observed formatting effects on custom literals. |
| builtin-scalar-probe | TR-31 | held | CP4387 | CP4218 allocation controls passed. Schedule 001 stopped on pair six with 12.41% paired spread over five valid pairs. Require different controls or a controlled runtime. |
| string-cas | TR-32 | represented | CP4254 | CompareAndSwapString conditionally replaces the current value. |
| mutation-before-rows | TR-33 | represented | CP4254 | RETURNING mutations can expose prior images in BeforeRows. |
| transaction-savepoints | TR-34 | represented | CP4254 | Savepoints retain private snapshots. |
| typed-mvcc | TR-35 | represented | CP4254 | Explicit compaction retains typed-table read versions. |
| mvcc-snapshot-reuse | TR-35 | held | CP4341 | Saved one allocation per visible snapshot row. Matched timing and bytes pending. |
| readonly-transaction | TR-36 | represented | CP4254 | SQLTransactionOptions.ReadOnly limits writes. |
| transaction-timeout | TR-38 | represented | CP4254 | SQLTransactionOptions.Timeout bounds the transaction. |
| network-cursor | TR-42 | excluded | CP4254 | Generic net.box flow control would add a protocol. |
| peer-response-schema | TR-43 | represented | CP4254 | Compact peers negotiate response schemas. |
| peer-template | TR-43a T239 | represented | CP4254 | CallTemplate reuses CompactRequestTemplate metadata. |
| peer-frame-reuse | TR-43b T238 | represented | CP4254 | MarshalInto reuses bounded plain writer buffers including batch frames. |
| peer-gzip | TR-44 | represented | CP4254 | Threshold and frame flags control bounded gzip. |
| peer-breaker | TR-45 | represented | CP4254 | CompactPeerCircuitBreaker gates peer calls. |
| replication-breaker | TR-45 | represented | CP4254 | Target health controls replication attempts. |
| schema-discovery | TR-46 | represented | CP4254 | HSD1 binds discovery to schema and protocol. |
| object-grants | TR-47 | represented | CP4254 | AuthorizeObject applies explicit object rules. |
| audit-sampling | TR-48 | represented | CP4254 | Sample successful events while preserving failures and sink delivery. |
| queue-cutover | TR-49 | represented | CP4254 | Fenced ownership protects online partition migration. |
| replication-byte-limit | TR-50 | represented | CP4254 | Estimated resident bytes bound async replication with durable outbox fallback. |
| queued-transport-memory-credit | RPD-211 | held | CP4798 | CP5233 reproduced the gap with a conforming RoundTripper: the baseline cleared in-flight accounting after a 200 response but before asynchronous request-body Close. The initial channel-based candidate passed seven focused tests, the TR-050 race gate, and package vet; a lower-allocation WaitGroup variant passed the focused lifetime test, but race/vet were not rerun on it. Neither candidate was timed because unchanged-source controls differed by 8.19%, above the preregistered 5% gate (42.322 vs 38.993 ms); both candidates and the regression test were rolled back. Keep held until a fresh quiet-host sample and two stable same-source controls pass, then measure and validate one candidate. |
| host-tuner-script-isolation | RPD-212 | excluded | CP4822 | Redpanda #31670 reports `rpk --output-script` applying a NIC channel change live while omitting it from the script. Hatrie has no host tuner or generated host-command path, and the source reports no performance benefit. No local implementation or timing exists. |
| ena-irq-queue-index-parsing | RPD-213 | excluded | CP4832 | Redpanda #31672 accepts ENA `-Tx-Rx-N` names when parsing IRQ queue indexes. Hatrie has no host IRQ/RPS tuner or caller; RPD-212's generated-script side-effect fix is adjacent but distinct. No Hatrie performance result or exact attempt exists. |
| peer-compression-features | TR-51 | represented | CP4254 | Listener sessions check shared compression support. |
| small-ordered-index | TR-52 | represented | CP4254 | Linear storage promotes above 32 entries. |
| inline-postings | TR-53 | represented | CP4254 | Shared u64PostingList handles inline values. Keep wider layout rejection. |
| single-compaction-task | TR-54 | represented | CP4254 | Run bypasses worker setup for one task while preserving retry. |
| single-replica | TR-55 | represented | CP4254 | ExecuteParallelReplicaRead directly handles a sole replica. |
| single-read-quorum | TR-56 | represented | CP4254 | ExecuteReadQuorum specializes singleton reads. |
| small-upsert-batch | TR-57 | represented | CP4254 | UpsertBatch promotes on the seventeenth distinct key. |
| space-quorum | T201 | represented | CP4254 | SpaceWriteQuorum chooses policy for the target space. |
| shard-election | T202 | represented | CP4254 | ElectionStore supports shard leader election. |
| supervised-failover | T204 | represented | CP4254 | SupervisedFailoverCoordinator tracks explicit operator decisions. |
| replica-lsn | T205 | represented | CP4254 | ReplicaLSNMetrics records per-space lag and throughput. |
| anonymous-member | T208 | excluded | CP4254 | Anonymous membership changes quorum participation. |
| relay-lag-drop | T209 | excluded | CP4254 | Relay admission could drop non-durable work. |
| conflict-hook | T210 | excluded | CP4254 | A source-aware callback adds new conflict semantics. |
| wal-disable-sync | T211 | excluded | CP4254 | Rejected durability change also regressed current workloads. |
| ack-retention | T212 | held | CP4254 | No replication consumer for the acknowledgment registry. |
| scheduled-snapshots | T213 | held | CP4254 | Background publication has no current caller. |
| snapshot-transfer | T214 | represented | CP4254 | Existing HTTP snapshot transport supports separate filesystems. |
| direct-snapshot-stream | T214 | held | CP4254 | In-memory comparison does not qualify the proposed direct APIs. |
| space-engine-selector | T215 | held | CP4254 | Separate typed primitives do not establish a current selector caller. |
| deferred-lsm-compaction | T216 | held | CP4254 | Complete cycle took 1.19x time and 37.4 percent more bytes. |
| columnar-space | T217 | held | CP4254 | Standalone ColumnarSpace lacks a caller. Append and upsert semantics differ. |
| generic-hash | T219 | represented | CP4254 | HashIndex already provides average constant-time access. |
| packed-hash | T219 | held | CP4254 | Generic lookup timing cannot qualify the immutable packed candidate. |
| spatial-tree | T220 | represented | CP4254 | RTree provides bounding-box queries alongside packed storage. |
| json-multikey | T222 | represented | CP4254 | ARRAY_CONTAINS rechecks indexed candidates and preserves fallback. |
| json-partial | T224 | represented | CP4254 | SQL JSON lookup must match both configured equalities. |
| partial-index-cost | T224 | held | CP4254 | No registration caller or retained lookup and update comparison. |
| field-validation | T227 | excluded | CP4254 | Rejected because admitted enum and value shapes changed. |
| versioned-read-conversion | T228 | excluded | CP4254 | New compatibility reads change the tuple contract. |
| space-before-hook | T229 | excluded | CP4254 | Branch-only Space callback is distinct from pure row transforms. |
| replace-changefeed | T230 | excluded | CP4254 | Replacement image hooks would extend the event API. |
| after-replace-audit | T231 | excluded | CP4254 | New audit callback would add transaction behavior. |
| nested-transaction | T232 | excluded | CP4254 | Nested rollback depends on rejected hook contracts. |
| transaction-yield | T233 | excluded | CP4254 | Yielding inside MVCC transactions changes semantics. |
| early-write-conflict | T234 | represented | CP4254 | Competing transactional writes support early detection. |
| application-worker-pool | T235 | held | CP4254 | No caller and claimed gain conflicts with displayed timing. |
| worker-mailbox | T236 | held | CP4254 | No consumer or retained implementation to compare. |
| pool-health-hook | T237 | excluded | CP4254 | Health callbacks change idle recovery behavior. |
| peer-batch | T238 | represented | CP4254 | CallBatch preserves command order and bounded item results. |
| peer-cancel-frame | T240 TR-40 | represented | CP4254 | Opt-in remote cancellation sends a best-effort reserved request. |
| compact-grant-enforcement | T241 | excluded | CP4254 | Wiring object grants into compact sessions changes authorization. |
| audit-logger | T242 TT-037 | represented | CP4254 | Optional AuditLogger serves command, SQL and admin paths. |
| audit-context-hook | T242 | held | CP4254 | Health endpoint measurements missed the actual audited path. |
| mutual-tls | T243 | represented | CP4254 | Mutual TLS supports certificate rotation. |
| queue-delay | T244 | represented | CP4254 | Delay and visibility queues support scheduled availability. |
| queue-dedup | T247 | represented | CP4254 | Client identities deduplicate submitted tasks. |
| dead-letter | T248 | represented | CP4254 | Failed tasks retain retry counts and can route to dead letters. |
| queue-stats | T249 | represented | CP4254 | Queue snapshots expose capacity, age, retry and lag. |
| durable-sequence | T250 | represented | CP4254 | DurableSequence persists a candidate before advancing. |
| posting-update-repair | TT-024 | held | CP4254 | CP4210 rejected stale positions after an update. |
| roaring-snapshot-decode | TR-58 | held | CP4254 | Lookup timings do not validate decoding. Require materially different stable controls. |
| command-distance-common-prefix | FTS-260 | held | CP4911 | Repeated slicing passed parity but grew the sqlEditDistance frame by 32 B. Require a distinct design with no frame growth before allocation and timing checks. |
| suggestion-edit-band | FTS-081 | held | CP4618 | Integer schedule 001 closed for stack growth. Byte rows passed parity and race, four heap wins and one tie. Combined frames down 88 B. Timing 002 pending. |
| wal-append-chunks | RPD-060 | represented | CP4257 | Existing 128 KiB chunks balance heap and write count while preserving a single final sync. |
| audit-line-buffer | RPD-061 | held | CP4614 | Direct JSONL encoding saved 144 to 163840 bytes in five warmed cases. Both controls tied. Race passed, timing pending. |
| audit-timer-drain | RPD-062 | excluded | CP4257 | Delayed delivery changes synchronous error reporting. |
| label-aggregation | RPD-063 | excluded | CP4257 | Aggregation loses per-operator lag visibility. |
| reserved-io-lanes | RPD-064 | held | CP4257 | Prefetch and upload do not share a measured worker pool. |
| extent-commit | RPD-065 | excluded | CP4257 | Committing partial compaction output changes recovery boundaries. |
| trigram-query-probes | FTS-082 | held | CP4616 | CP4615 closed eight probes for 32 B stack growth. Four packed probes passed parity and race, nine median heap ties, local frame down 8 B. Timing 002 pending. |
| trigram-window | FTS-083 | represented | CP4259 | Add already walks fixed byte windows with no offset list. |
| stop-word-omission | FTS-084 | excluded | CP4259 | Removing common terms would cause false negatives. |
| token-length-filter | FTS-085 | excluded | CP4259 | Length filtering loses required long terms. |
| language-stemming | FTS-086 | excluded | CP4259 | Stems change exact token identity and ranking. |
| filtered-replay-reservation | RPD-066 | held | CP4611 | CP4262 public parity and race passed. All nine median heap checks passed. Paired timing pending. |
| sorted-restore-page-reservation | RPD-066 | held | CP4862 | First-stale reservation failed five of 16 full restore resource gates despite all-kept savings. Keep this schedule closed. Require independent allocation attribution before reconsideration. |
| consumer-debounce | RPD-069 | excluded | CP4261 | Waiting for minimum bytes changes prompt delivery. |
| fetch-delay-feedback | RPD-070 | held | CP4261 | No isolated scheduler utilization signal or measured target. |
| shared-fetch-budget | RPD-071 | excluded | CP4261 | Shared admission changes independent subscriber limits. |
| call-field-normalization | FTS-087 | held | CP4620 | Direct preparation saved 80 B on invalid calls. Direct frames down 32 B, race passed. Timing 002 pending. CP4619 closed 001. |
| call-vocabulary-cutoff | FTS-088 | held | CP4620 | Direct cutoff saved 1120 or 1168 B on overlong names. Direct frames down 32 B, race passed. Timing 002 pending. CP4619 closed 001. |
| required-typo-prefix | FTS-089 | excluded | CP4263 | A prefix requirement suppresses key for xey. |
| short-query-suppression | FTS-090 | excluded | CP4263 | A minimum length of four hides key for ke. |
| swap-edit-cost | FTS-091 | excluded | CP4263 | Treating a swap as one edit admits priority for xroirity. |
| suggestion-frequency-filter | FTS-092 | excluded | CP4263 | Dropping candidates changes tie suppression on valuex. |
| journal-size-roll | RPD-072 | represented | CP4265 | Configured byte thresholds already rotate active journal files. |
| journal-roll-jitter | RPD-073 | excluded | CP4265 | Varying archive boundaries changes count-based retention. |
| journal-age-roll | RPD-074 | excluded | CP4265 | Time-based rotation changes sparse journal archive lifetimes. |
| journal-byte-retention | RPD-075 | represented | CP4265 | Archive byte accounting already honors protected segments. |
| partition-replay-concurrency | RPD-076 | held | CP4265 | A single journal needs ordered checkpoint validation and callbacks. |
| journal-segment-reserve | RPD-077 | excluded | CP4265 | A new segment reserve could reject writes that currently succeed. |
| query-length-normalization | FTS-093 | held | CP4268 | Previous-length reuse passed parity but grew the root frame by 32 bytes. Require a different design. |
| lossy-length-buckets | FTS-094 | excluded | CP4267 | Merging adjacent lengths can turn a strict score order into an ID tie. |
| folded-frequency-weight | FTS-095 | excluded | CP4267 | Folding the saturation factor changes a finite score for go go. |
| inverse-norm-saturation | FTS-096 | excluded | CP4267 | The reciprocal subtraction form fails finite score parity. |
| phrase-idf-sum | FTS-099 | excluded | CP4267 | A phrase weight cannot replace independent per-term contributions. |
| producer-lru-eviction | RPD-078 | excluded | CP4269 | Access recency would change which retry increments the counter. |
| producer-session-reset | RPD-079 | excluded | CP4269 | Clearing retry identity on reconnect loses durable protection. |
| producer-retry-barrier | RPD-080 | excluded | CP4269 | Journal admission lacks a producer session ordering later calls. |
| producer-validation-elision | RPD-081 | excluded | CP4269 | Transport metadata cannot establish command validity. |
| command-request-byte-limit | RPD-082 | represented | CP4269 | HTTP command admission already bounds incoming requests. |
| flush-credit-budget | RPD-083 | excluded | CP4269 | Exhausted flush credits can extend the configured commit window. |
| bitmap-container-promotion | FTS-101 | represented | CP4270 | Promotion and demotion thresholds preserve history-dependent layouts. |
| full-block-marker | FTS-102 | excluded | CP4270 | A marker cannot replace exposed words in a mutable visitor contract. |
| range-container-format | FTS-103 | excluded | CP4270 | A new portable range tag would change existing snapshots. |
| dense-range-construction | FTS-104 | held | CP4612 | CP4271 parity and race passed. Four dense heap wins and eight ties. Timing pending. |
| inverse-container-format | FTS-105 | excluded | CP4270 | An inverse array would change dense visitor and snapshot payloads. |
| packed-nonzero-words | FTS-106 | excluded | CP4270 | Packed words cannot directly satisfy the borrowed contiguous slice. |
| approximate-posting-count | FTS-107 | excluded | CP4270 | A statistical estimate cannot replace exact constant-time cardinality. |
| ordered-sparse-append | FTS-108 | held | CP4270 | The two sparse append controls closed before candidate timing. |
| reclaim-burst-growth | RPD-087 | excluded | CP4272 | Burst-based overeviction changes hits and victim counts. |
| reclaim-quiet-reset | RPD-088 | excluded | CP4272 | Elapsed time cannot change required reclamation. |
| reclaim-byte-floor | RPD-089 | excluded | CP4272 | A larger minimum may evict an additional visible key. |
| reclaim-byte-ceiling | RPD-090 | excluded | CP4272 | Capping eviction before all required victims changes retained keys. |
| roll-cache-invalidation | RPD-091 | excluded | CP4272 | Journal rotation cannot invalidate unrelated cached parts. |
| fallback-page-staging | RPD-093 | represented | CP4273 | Two estimated pages maximum before payload splitting. Ten pages rejected for peak memory. |
| replica-flush-deadline | RPD-095 | held | CP4273 | A group collection window does not bound dirty log age. |
| replica-dirty-threshold | RPD-096 | held | CP4273 | No dirty byte workload justifies a new flush trigger yet. |
| replication-payload-split | RPD-097 | represented | CP4273 | Outgoing batch estimates govern splitting separately from the scan page limit. |
| cross-core-raft-quota | RPD-099 | excluded | CP4273 | Requires shard service groups. |
| transfer-catchup-timeout | RPD-100 | excluded | CP4273 | Adds a leadership transfer failure condition. |
| dense-bitmap-pair-union | FTS-109 | held | CP4275 | Public parity and race checks passed on twelve workloads. Await stable timing and bytes. |
| mixed-bitmap-pair-union | FTS-109 | excluded | CP4548 | Dense copy plus sparse inserts saved 14 allocations on four targets but otherKey rose from 18 to 19 in suite and tied in isolation. Timing closed. |
| disjoint-bitmap-ranges | FTS-109 | held | CP4550 | Deep-copy ordered container ranges with separate high keys. Five heap reductions and three ties. Await CPU and paired resource checks. |
| unary-bitmap-clone | FTS-109 | held | CP4555 | Clone a single canonical bucket. Unguarded cloning failed retained dense parity. Guarded heap checks passed, CPU timing pending. |
| journal-tail-wire-reservation | RPD-101 | excluded | CP4607 | Reservation 001 reduced allocated bytes on six inputs but grew the shared writer stack by 16 B. Close this layout. |
| journal-tail-pointer-sizing | RPD-101 | excluded | CP4608 | Passing the tail address to sizing still grew the shared writer stack 16 B in 002. |
| journal-tail-indexed-copy | RPD-101 | excluded | CP4608 | Indexed record copies in 003 still grew the shared writer stack 8 B. |
| journal-tail-request-snapshot | RPD-101 | held | CP4610 | 004 passed heap, parity, race and bounded stack checks. Six entry allocation ties. Require matched entry and tail timings. |
| bitmap-pair-direct-membership | FTS-111 CH-38 | held | CP4666 | CP4546 and CP4663 reject unchecked misses and hidden hits. Retire 003. Schedule 004 uses operation-specific probes. Await 25 controls. |
| compact-tail-prefix | RPD-102 | excluded | CP4606 | Eight local records add 360 B to the decoder stack even on empty pulls. Retire prefix 001 after CP4286 parity. |
| ranked-single-posting | FTS-112 CH-U48 | held | CP4502 | Skip the temporary union after resolving one ranked term. Five query byte reductions, three ties and unchanged frames. Await timing. |
| connection-arrival-rate | RPD-104 | excluded | CP4288 | New burst admission policy per core. |
| connection-address-cap | RPD-105 | excluded | CP4288 | No per-address listener limit or override contract. |
| tcp-liveness | RPD-106 | excluded | CP4288 | Socket probes change session failure timing. |
| peer-byte-pacing | RPD-107 RPD-108 | excluded | CP4288 | Both traffic directions require a new shared bandwidth policy. |
| throughput-client-exemption | RPD-109 | excluded | CP4288 | Changes quota eligibility by client. |
| throughput-command-selection | RPD-110 | excluded | CP4288 | Changes quota eligibility by operation. |
| token-refill-threshold | RPD-111 | excluded | CP4288 | Deferred credit changes Allow and AllowN results. |
| ranked-bulk-heap | FTS-113 CH-U48 FTS-205 | held | CP4673 | CP4501 callback grew 8 B. Bounded bulk construction with typed fallback restored the frame. Hold 002 for timing. |
| required-token-miss | FTS-114 FTS-074 CH-25 | held | CP4365 | Stop MatchAllInto on missing required tokens. Distinct from distributed scheduling. Schedule 001 stopped after six control pairs. |
| predicate-immutable-fill | FTS-115 CH-013 C207 FTS-030 | represented | CP4291 | CP4291 keeps equal fills allocation free and copies changed replacements. Preserve global recency and statistics. M248 stale publication remains closed. No timing claim. |
| predicate-lead-cost | FTS-116 CH-013 C207 FTS-030 | excluded | CP4291 | Exclude. Bypassing selected fills changes observable cache statistics. C020 cold overhead does not establish a lead cost. |
| predicate-local-eviction | FTS-117 CH-013 C207 FTS-030 | excluded | CP4291 | Exclude. Different victims change subsequent hit counts. C020 measured reuse without establishing lock contention. |
| predicate-retired-segments | FTS-118 CH-013 C207 FTS-030 | excluded | CP4291 | Exclude. Guessing retirement changes Entries and reuse. Keep the M248 stale-result attempt closed and avoid a background lifecycle. |
| adjacent-merge-range-count | RPD-112 | held | CP4295 | No local adjacent range planner. Scheduler concurrency counts workers. |
| adjacent-merge-fan-in | RPD-113 T-U17 | excluded | CP4295 | Partial folds change run counts and snapshot bytes. |
| private-lsm-value-borrow | RPD-114 T-U17 MZ-05 | held | CP4295 | Check duplicate-value copies separately from T216. Require caller evidence, exact parity and full-cycle costs. |
| transaction-control-retirement | RPD-115 | excluded | CP4295 | Journal replay requires protected sequence boundaries. |
| message-compaction-eligibility | RPD-116 | excluded | CP4295 | New eligibility deadlines differ from queue aging. |
| bitmap-result-isolation | FTS-119 CH-38 CH-U08 | represented | CP4296 | Copy compressed bitmap containers on typed result publication and retrieval. Preserve sparse and dense encoding. |
| ranked-buffer-selection | FTS-120 CH-U48 | held | CP4299 | Repeated median trimming needs bounded scratch and evidence of frequent replacements. Preserve nonfinite order. |
| ranked-equal-score-rejection | FTS-121 CH-U48 CH-25 | represented | CP4299 | Increasing posting IDs lose equal-score comparisons against the worst retained row once full. |
| journal-prefix-seek | RPD-118 RPD-154 | excluded | CP4319 | CP4300 indexed seeking and CP4319 consumer stop both bypass validation. Hatrie Tail and ReplayThrough must detect damage before the cursor and past the target. |
| batch-time-monotonicity | RPD-119 | excluded | CP4300 | maybe_track compares consecutive time bounds. Journal ranges use sequence numbers. Sequence validation cannot establish monotone event times. |
| derived-segment-index-rebuild | RPD-120 | excluded | CP4300 | materialize_index_from_file distinguishes a decoder failure from a short read. Hatrie uses authoritative archive records and filename bounds without a derived sidecar. |
| clean-segment-index-flush | RPD-121 | excluded | CP4300 | flush checks _needs_persistence. Hatrie has no segment sidecar flush. Journal checkpoints advance replay state. |
| archive-size-reuse | RPD-122 RPD-075 | represented | CP4300 | disk_usage reuses size metadata. pruneSegmentsLocked reads each archive size once and reuses sizes while subtracting victims under the byte budget. |
| phrase-position-exhaustion | FTS-122 TT-024 CH-26 | held | CP4305 | materializedTextPositionsMatch tries later starts even when no successor exists. Each greedy successor is monotone in its predecessor. |
| phrase-lead-realignment | FTS-123 TT-024 CH-26 | held | CP4306 | Exact-only realignment passed SQL parity. Preserve bounded gaps and await paired measurements. |
| phrase-frequency-ceiling | FTS-124 | excluded | CP4305 | TT-024 returns boolean membership. CH-U48 scores individual terms. Neither has a competitive threshold for a phrase score. |
| phrase-position-compaction | FTS-125 TT-024 | held | CP4305 | TT-024 takes position slices directly from the shared index. Mutating one could affect other readers and repeated terms. |
| phrase-existence-only | FTS-126 TT-024 CH-U13 CH-26 | represented | CP4305 | TT-024 returns at the first matching start. CH-U13 stops on the first aligned byte match. |
| remote-entry-invalidation | RPD-125 | represented | CP4307 | Reclaim invalidates the range before index removal. Invalidate drops accounting immediately while live handles retain their original entry. |
| optional-read-promotion | RPD-126 | excluded | CP4307 | batch_cache_index::read supports skip_lru_promote. Prefetch calls Get and updates both recency and priority. |
| shared-batch-range | RPD-127 | excluded | CP4307 | put groups small batches and dedicates a range to a large batch. Hatrie admits and charges individual parts. |
| dirty-offset-interval | RPD-128 | excluded | CP4307 | dirty_tracker records increasing dirty offsets and advances the clean boundary. Remote parts are immutable. |
| deferred-cache-index-drain | RPD-129 | excluded | CP4307 | do_pending_index_removals detaches a pending list before yielding. Invalidate synchronously removes a map entry. |
| ordered-cache-erasure | RPD-130 | excluded | CP4307 | batch_cache_index::remove sorts offsets to reuse an ordered index cursor. RemotePartCache uses a Go map. |
| cache-offset-coverage | RPD-131 | excluded | CP4307 | has_contiguous_coverage and contiguous_end follow adjacent offset ranges. Whole-part keys have no offset ordering. |
| sql-two-term-stream | FTS-127 | held | CP4308 | SQL row rechecks can stream value tokens for two terms. Require matched controls and public SQL parity. |
| sql-dense-token-positions | FTS-128 | held | CP4309 | Dense SQL value and query token slices supply implicit offsets at every length. Sparse indexed postings still need positions. |
| compact-inflater-reuse | RPD-132 TR-44 | held | CP4311 | Strong reuse retained history. Weak reuse added 136 bytes including startup in every cold pair. Require different ownership. |
| compact-stream-completion | RPD-133 TR-44 | represented | CP4310 | Redpanda checks the final decompression return code. CompactProtocol reads through the gzip trailer with Multistream(false) and rejects trailing bytes. |
| compact-chunk-delivery | RPD-134 TR-44 | excluded | CP4310 | A gzip read returns a chunked iobuf. CompactFrame.Payload exposes one independent byte slice after complete validation. |
| compact-pledged-size | RPD-135 TR-44 | excluded | CP4310 | Redpanda supplies the input size to ZSTD_CCtx_setPledgedSrcSize. Compact payload length is known but gzip.Writer has no equivalent setting. |
| compact-codec-yield | RPD-136 TR-44 | excluded | CP4310 | Redpanda yields to a cooperative scheduler between codec steps. CompactProtocol.Read uses synchronous Go gzip reads. |
| compact-paired-buffers | RPD-137 TR-44 | excluded | CP4310 | The LZ4 allocator tracks aligned input and output allocations and distinguishes managed addresses on free. Go gzip exposes no allocator hook. |
| compact-writer-reuse | RPD-138 TR-44 | represented | CP4310 | Redpanda resets compression contexts separately from decompression. acquireCompactGzipWriter and releaseCompactGzipWriter already reset destinations and bound the idle cache to four. |
| sql-like-single-gap | FTS-129 | held | CP4312 | sqlLikeParts verifies both ends and then repeats a substring search. For one percent, the two anchored lengths must fit without overlap. |
| sql-like-match-all-null | FTS-130 | excluded | CP4312 | sqlLikeProgram.evaluate returns nil on NULL. evalSQLExpr returns false for NULL IS NOT NULL. |
| sql-like-exact | FTS-131 | represented | CP4312 | sqlLikeParts compares value and pattern directly when the split has one element. |
| sql-like-prefix-guard | FTS-132 | represented | CP4312 | sqlLikeParts checks an anchored prefix before walking the remaining literals. The middle pieces must still occur in order. |
| compact-count-precheck | RPD-139 T238 | excluded | CP4313 | do_read_array checks the count before reserving. UnmarshalBatch can report a command limit before it reaches missing items. |
| compact-array-reserve | RPD-140 T238 | represented | CP4313 | do_read_array reserves the element count. UnmarshalBatch and UnmarshalBatchResponses already reserve the validated count up to 256. |
| compact-callback-encode | RPD-141 T238 | held | CP4313 | write_array emits each element through a callback. NewCompactBatchHandlerWithProtocol copies each result before MarshalBatchResponses. |
| compact-borrowed-fields | RPD-142 T238 | excluded | CP4313 | read_fragmented_nullable_flex_bytes shares input fragments. Both public batch decoders promise owned command and payload bytes. |
| compact-null-length | RPD-143 T238 | excluded | CP4313 | Nullable flexible bytes use zero for null and one for empty. appendCompactBatchBytes writes the actual length without a bias. |
| compact-command-validation | RPD-144 T238 | excluded | CP4313 | read_string_with_control_check validates a text field. Compact commands are byte strings checked for length. |
| compact-fixed-backfill | RPD-145 | excluded | CP4313 | write_bytes_wrapped reserves a fixed int32 before writing the body. CompactProtocol.MarshalInto sizes a minimal variable-length prefix first. |
| compact-unknown-tags | RPD-146 | excluded | CP4313 | consume_unknown_tag stores unknown fields by ID. CompactProtocol.decodeBody rejects unknown flags and bytes after the declared payload. |
| compact-varint-width | RPD-147 | represented | CP4313 | unsigned_vint::size counts seven-bit groups. compactUvarintSize already sizes request IDs, schema IDs and lengths before MarshalInto. |
| compact-prefix-accumulation | RPD-148 | held | CP4313 | var_decoder::accept combines each seven-bit group. readCompactUvarint checks the full outer encoding for minimal width. |
| sql-regex-capture-offsets | FTS-133 | held | CP4314 | Grok reads capture boundaries. SQL evalSQLRegexFunction builds all strings. Require paired time and byte checks for selective extraction. |
| sql-regex-literal-match | FTS-134 | held | CP4390 | Use a byte search for plain literal boolean matches only. Anchored one-pass expressions can also report a complete prefix. Schedule 001 failed unchanged controls. |
| sql-regex-dictionary-result-memo | FTS-216 | held | CP4818 | PR #3368 extends Tantivy's per-term-ordinal JIT memo with block-eager evaluation and compact Bool pages, but has no comparable benchmark and no Hatrie segment/JIT owner. CP4790's direct regex-by-code parity passed; its unchanged-source A/A failed at 28.17% paired spread before candidate timing. Keep that schedule closed and the result-memo candidate held; do not treat the A/A failure as a block-cache measurement. |
| pebble-generation-read-window | RPD-149 | held | CP4317 | Reject CP4316 reuse. Four dirty saves held 256 KiB of buffers through ingestion in all eight pairs. Timing closed until ownership changes. |
| pebble-replay-metadata | RPD-150 | held | CP4426 | CP4318 verified bounded scratch and heap retention. Two forced fallback generations passed parity and race. Require replay and fallback timing before adoption. |
| journal-copy-body | RPD-151 | excluded | CP4319 | copy_helper::run writes a new header and the original body. Hatrie rewrites accepted records in the selected format. |
| journal-partial-result | RPD-152 | excluded | CP4319 | continuous_batch_parser::consume can report a positive byte count despite a later failure. Hatrie distinguishes visitor refusal, parse errors and incomplete records. |
| journal-zero-padding | RPD-153 | excluded | CP4319 | read_header_impl recognizes zero-filled preallocation. Hatrie dispatches nonmagic input to a JSON line reader. |
| journal-header-integrity | RPD-155 | excluded | CP4319 | read_header_impl validates an independent header CRC. Hatrie's binary prefix carries magic and a variable-length size. |
| journal-complete-body | RPD-156 | represented | CP4319 | verify_read_iobuf checks exact length before copy_helper emits a batch. readCommandJournalBinaryEntry uses io.ReadFull before decode and callback. |
| journal-physical-offset | RPD-157 | excluded | CP4319 | consume_header advances the physical cursor for accepted and skipped batches. Hatrie can report encoded physical bytes separately from decoded lengths. |
| journal-transform-flush | RPD-158 | represented | CP4319 | copy_helper::run flushes the output stream after the copy loop. writeFileAtomicStream already buffers and flushes before sync, close and rename. |
| sql-contains-remaining-slice | FTS-135 | held | CP4399 | CP4320 bounded query slice. Schedule 001 closed with a byte mismatch and host stop. Keep single-term calibrations closed. |
| sql-text-accent-fold | FTS-136 | excluded | CP4321 | TextTokens lowercases CAFÉ but keeps café distinct from cafe. The two phrases select different IDs. |
| sql-text-ascii-only | FTS-137 | excluded | CP4321 | TextTokenPositions retains 猫² at position one. Dropping it destroys a two-term match. |
| sql-text-raw-field | FTS-138 | excluded | CP4321 | TextTokens returns nil for !!! and multiple words for CAFÉ_猫². Raw values would change both outputs. |
| sql-text-space-only | FTS-139 | excluded | CP4321 | TT-024 finds go lang across Go-Lang and malformed UTF-8. Both separators would remain inside a word. |
| sql-text-regex-decimal | FTS-140 | excluded | CP4321 | A word regex using letters and decimal digits loses ² in 猫². TextTokens accepts every Unicode number category. |
| sql-text-dictionary-split | FTS-141 | excluded | CP4321 | A dictionary containing go and lang splits golang. SQL returns ID 5 for golang and excludes it from go lang. |
| rowbinary-buffered-field | RPD-159 | held | CP4508 | CH-50 is the stream format. Decode buffered fixed fields and copy strings directly with caller read state preserved. Six heap reductions and two ties. CP4508 rejected 48 B value frame growth. Require a revised layout. |
| repeated-term-position-run | FTS-142 | held | CP4324 | Scan a single posting list for repeated query terms. Reset after excessive adjacent gaps. Keep FTS-122 exhaustion and FTS-123 alignment separate. |
| sql-exact-phrase-prefix-table | FTS-143 | held | CP4325 | SQL CONTAINS_PHRASE can stream exact runs of 3–32 tokens using a bounded prefix table to recover overlaps. |
| sql-aggregate-interval-gap | FTS-144 | excluded | CP4325 | At gap one, a x b y c matches a b c while a x y b c fails. Both spans have width five and two skipped words. |
| sql-unordered-proximity | FTS-145 | excluded | CP4325 | CONTAINS_PROXIMITY rejects c b a for a b c even at gap two. Ignoring order admits a new row. |
| journal-reclaim-floor | RPD-160 | excluded | CP4326 | size_based_gc_max_offset stops before crossing the excess. TestRPD160RetentionBoundaries/oneOver drops seven bytes when one byte over budget. |
| journal-age-expiration | RPD-161 | excluded | CP4326 | time_based_gc_max_offset uses segment retention timestamps. The journal prunes by sequence, count and bytes even with reversed file ages. |
| journal-empty-tail-delete | RPD-162 | excluded | CP4326 | remove_empty_segments closes and removes empty tail segments. The emptyTail case retains the final named archive at the exact byte limit. |
| journal-newest-archive | RPD-163 | represented | CP4326 | request_eviction_until_offset requires more than one segment. Hatrie caps removal at archive count minus one even with a separate active file. |
| journal-pinned-prefix | RPD-164 | represented | CP4326 | Reclaim categorization stops when the dirty offset exceeds max_removable. Hatrie stops at an inclusive outbox pin or beyond the minimum projection watermark. |
| journal-combined-cutoff | RPD-165 | represented | CP4326 | retention_offset takes the greater size or time offset. Hatrie combines count and bytes by removing until both pass, subject to pins. |
| journal-pressure-roll | RPD-166 | excluded | CP4326 | Reclaim categorization reports force_roll for an active segment within reach. Hatrie keeps active bytes outside pruneSegmentsLocked and rotates separately. |
| pebble-capture-header-reservation | RPD-167 | held | CP4428 | CP4327 closed schedule 001 on constructor heap pairs 2 and 7. CP4329 passed fixed-path heap checks. Writer-only fallback parity and race passed. Await CP4330 timing and full-save costs. |
| sql-regex-literal-end-anchor | FTS-146 | held | CP4389 | Compare a plain literal at the end of TEXT after normal compilation. Keep syntax and replacement characters on the original matcher. Schedule 001 failed unchanged controls. |
| journal-overlap-rejection | RPD-168 | represented | CP4332 | accept_batch_start rejects overlapping offsets. A duplicate sequence 1 after 1 fails local tail validation before either request mutates the trie. |
| journal-synthetic-gap | RPD-169 | excluded | CP4332 | do_load_slice can synthesize batches when fill_gaps is enabled. A 1,3 journal page fails before applying sequence 1. |
| journal-filtered-segment-advance | RPD-170 | represented | CP4332 | do_load_slice continues when all batches were filtered out. KeyPrefix replay traverses nonmatching archives 1 and 3, returns 2 and 4 and hands off to live sequence 5. |
| journal-stalled-pull | RPD-171 | represented | CP4332 | do_load_slice checks _last_base to avoid spinning. Local pull rejects HasMore with zero entries and leaves the local tail empty. |
| journal-range-reader-reset | RPD-172 | excluded | CP4332 | reset_config reuses the current segment reader. A warmed Tail must still detect later damage before its cursor. |
| journal-cached-batch-handoff | RPD-173 | excluded | CP4332 | consume_batch_end can yield to the cache at the next offset. Hatrie has no validated batch cache and checks archives beyond a full page. |
| journal-first-batch-allowance | RPD-174 | excluded | CP4332 | accept_batch_start can admit a first batch over budget and stop before the next. Tail(0, 2) returns a 70 KiB value and a second record in one page. |
| dense-matchany-word-replay | FTS-147 | held | CP4348 | Schedule 001 stopped during controls. Count and emit dense three-to-eight term unions directly to the row destination. FTS-109 builds a bitmap and FTS-039 sorts sparse hits. |
| ranked-dense-word-replay | FTS-147 CH-U48 | held | CP4566 | Direct aligned word traversal saved 16 allocations per dense query. Reject nested fallback stack growth and revised mixed fallback byte growth. CP4567 reproduced the byte difference on both arms by varying GC boundaries. Original cause unproven. Keep timing closed. |
| ranked-sparse-word-cursor | FTS-147 FTS-148 CH-U48 | held | CP4568 | Merge one sparse cursor into aligned dense words. Five heap reductions, three ties and lower mixed bytes at all GC splits. CP4569 registered eleven cases. Both term orders saved 44072 B. Two sparse postings tied. Await timing. CP4570 grouped up to seven sparse postings, saving 44072 B on twoSparse. Separate timing required. CP4571 closed CP4569 after distinctPair byte growth. Grouped saved 44072 B/call on three distinct cases. Await grouped timing. |
| ranked-sparse-pair-merge | FTS-148 | held | CP4355 | Host stopped controls. Visit the ordered union of two sparse postings directly during ranked scoring. Advance both lists on equal IDs. Four allocation wins and four ties. CP4564 copied ordered disjoint headers under the read lock. Four heap wins, seven ties. Separate timing required. |
| phrase-recent-pair-writes | FTS-149 | held | CP4359 | Host gate interrupted controls. Skip repeated per-row phrase bitmap writes for the last two adjacent keys. Allocation counts tied on eight workloads. |
| retry-delay-admission | RPD-177 | excluded | CP4336 | A custom sleeper can return early enough for another successful attempt. |
| retry-additive-jitter | RPD-178 | excluded | CP4336 | One-sided jitter changes the observed distribution. |
| retry-fixed-polling | RPD-179 | excluded | CP4336 | Fixed polling loses the observed exponential delay sequence. |
| ranked-dense-query-positions | FTS-150 | held | CP4506 | CP4503 fixed array remains rejected. Dynamic byte positions with ID checks saved heap bytes in seven cases without frame growth. Hold for timing. |
| ranked-narrow-positions | FTS-150 | held | CP4505 | Use uint32 map positions. Seven heap byte wins and smaller public frame. Hold for ten-case timing. |
| ranked-term-links | FTS-150 | held | CP4505 | Store bounded bucket heads and links in query terms with narrow map fallback. Collision parity and memory passed. Hold for ten-case timing. |
| atomic-weighted-admission | RPD-180 | represented | CP4338 | AllowN reserves all requested credits or none. |
| idle-credit-cap | RPD-181 | represented | CP4338 | Refill clamps credit after idle windows. |
| refill-clock-discount | RPD-182 | excluded | CP4338 | A 5 ms deduction denies the fifth token after 50 ms at 100/s. |
| integral-refill-signal | RPD-183 | excluded | CP4338 | Dropping two half credits loses one admission. |
| refill-waiter-timer | RPD-184 | excluded | CP4338 | Timer-driven waiting changes immediate admission. |
| excess-waiter-credit | RPD-185 | excluded | CP4338 | Requests above the burst limit must fail. |
| postings-latin-class-table | FTS-151 | held | CP4354 | Identifier controls failed. Combine letter and digit checks in one Latin-1 lookup for postings. All eight query allocation counts tied. |
| replication-batch-log-index | RPD-186 | held | CP4362 | Full batch observations match with zero steady-state allocations. Snapshot allocations tie at four. One-item controls failed before comparison. |
| histogram-overflow-clamp | RPD-187 | excluded | CP4342 | Oversized observations must leave finite counters alone. |
| histogram-export-prefix | RPD-188 | represented | CP4342 | Prometheus target rendering accumulates independent counts. |
| integer-latency-units | RPD-189 | excluded | CP4342 | Whole milliseconds lose fractional samples at inclusive bounds. |
| finite-bucket-sample-count | RPD-190 | excluded | CP4342 | Summing finite counts omits observations above the largest bound. |
| pool-idle-fast-path | RPD-191 | represented | CP4344 | Both pools probe idle channels before blocking. |
| pool-waiter-withdrawal | RPD-192 | represented | CP4344 | Acquisition can exit on cancellation without a retained waiter. |
| pool-scoped-return | RPD-193 | represented | CP4344 | Peer Do defers release and discards failed connections. |
| pool-idle-stack | RPD-194 | excluded | CP4344 | Stack order changes which idle connection is returned. |
| pool-ready-before-cancel | RPD-195 | excluded | CP4344 | Replication checks caller cancellation before idle reuse. |
| pool-external-seeding | RPD-196 | excluded | CP4344 | External provisioning changes dial timing and error ownership. |
| facet-ancestor-tokens | FTS-152 | excluded | CP4345 | Ancestor terms cannot replace independent words at consecutive positions for SQL phrase searches. |
| bloom-validated-decode-reuse | RPD-197 | held | CP4353 | Five allocation wins and three ties. Both schedules stopped during controls. Require a controlled runtime for timing. |
| sql-like-bounded-interior | FTS-153 | held | CP4358 | Middle controls failed. Search only between verified anchors for multiple percent signs and a fixed suffix. FTS-129 covers a single percent. |
| rolling-sample-ring | RPD-198 | held | CP4360 | Prior ring and prefix trials increased local frames. |
| rolling-warmup-width | RPD-199 | represented | CP4360 | The divisor already caps the number observed at the requested width. |
| rolling-evict-first | RPD-200 | excluded | CP4360 | Subtracting first changes floating-point rounding. |
| rolling-stop-at-gap | RPD-201 | excluded | CP4360 | Rolling windows span gaps in timestamps. |
| delta-encoder-history | RPD-202 | held | CP4415 | CP4414 encoder and CP4415 decoder failed unchanged wide controls independently. Require a different method or controlled runtime. |
| ranked-input-frequency-floor | FTS-154 | excluded | CP4361 | Ranked queries must retain all 32 singletons. |
| ranked-document-frequency-band | FTS-155 | excluded | CP4361 | Both a one-row term and a term in every row contribute. |
| ranked-query-term-heap | FTS-156 | excluded | CP4361 | A bound of 25 or 26 loses rows in a 32-term disjunction. |
| ranked-peak-term-boost | FTS-157 | excluded | CP4361 | A lone term would have the same boost after repetition. The public score increases. |
| ranked-absent-term-skip | FTS-158 | represented | CP4361 | MatchRankedInto already skips unknown term IDs and returns identical rows and scores. |
| single-token-deferred-normalization | FTS-159 | held | CP4364 | Reject at the second word before allocating lowercase text. Two allocation wins and six ties. Schedule 001 stopped during controls. |
| time-series-shared-endpoints | FTS-160 | held | CP4369 | Schedule 001 failed empty-grid controls. Reuse the last bucket end as the next start in BucketTimeSeries. |
| time-series-rounded-dedup | FTS-161 | excluded | CP4366 | Collapsing equal timestamps in an observation stream would lose samples. |
| time-series-rounded-bounds | FTS-162 | excluded | CP4366 | Filtering bucket starts alone can admit an out-of-range observation into a clipped last bucket. |
| time-series-exact-endpoints | FTS-163 | represented | CP4366 | Retain exact integer duration arithmetic when floating-point timestamps cannot distinguish adjacent boundaries. |
| time-series-empty-suppression | FTS-164 | excluded | CP4366 | Suppressing empty intervals would shrink the public result. |
| time-series-compensated-sum | FTS-165 | excluded | CP4367 | Compensating the sum of 2^53, 1, 1 and -2^53 gives two. BucketTimeSeries returns zero in input order. |
| time-series-nonfinite-propagation | FTS-166 | excluded | CP4367 | NaN and either infinity in range must return a finite-value error and no partial buckets. |
| time-series-deferred-division | FTS-167 | represented | CP4367 | BucketTimeSeries already counts and sums in one input pass, then divides once per occupied bucket. |
| time-series-empty-mean | FTS-168 | excluded | CP4367 | An empty interval requires a zero average. A populated bucket can also have mean zero and is distinguished by count. |
| hll-precision-bias | FTS-169 | excluded | CP4370 | At precision four with thirteen rank-three registers and three zeros the public count is 27. Source arithmetic predicts 37. |
| hll-sparse-coupons | FTS-170 | excluded | CP4370 | Direct sparse substitution changes the visible register layout on first insertion. |
| hll-high-register-index | FTS-171 | excluded | CP4370 | At precision four the test word selects register three locally and eight with high bits. |
| hll-register-validation | FTS-173 | held | CP4373 | Validate eight ranks per word before merge. Schedule 001 failed dense controls. |
| geo-radius-envelope | FTS-174 | represented | CP4375 | WithinRadius already uses geoRadiusBounds and WithinBox before exact distance checks. |
| geo-longitude-split | FTS-175 | represented | CP4375 | WithinBox handles a wrapped longitude interval and avoids a duplicate scan on the world grid. |
| geo-quantized-latitude | FTS-176 | excluded | CP4375 | Latitude zero and 1e-9 degrees both encode to zero. Replacing the original points loses exact box membership. |
| geo-cosine-key | FTS-177 | excluded | CP4375 | The one-minus-cosine term rounds to zero at 1e-9 degrees. GeoDistanceMeters returns a positive distance. |
| geo-inverse-docset | FTS-178 | excluded | CP4375 | GeoIndex has mutable string IDs and no dense live document ordinals. Direct inversion needs an additional mapping. |
| geo-prepared-center | FTS-179 | held | CP4377 | Share center radians and cosine across exact radius checks. Schedule 001 failed dense controls. |
| vector-unit-score | FTS-180 | excluded | CP4379 | Opposite vectors return -1 locally. A nonnegative score changes that public result. |
| vector-unit-dot | FTS-181 | excluded | CP4379 | Normalizing (3,4) into float32 gives a first coordinate of 0.6000000238418579. The public float64 score is 0.6. |
| vector-squared-distance | FTS-182 | excluded | CP4379 | For query (1,0), (0,1) is closer than (10,0) by distance but ranks below it by cosine. |
| vector-max-inner | FTS-183 | excluded | CP4379 | For query (1,0), (30,40) beats (10,0) by inner product but loses by cosine. |
| vector-exact-filter | FTS-184 | represented | CP4379 | `SearchVectorHybrid` materializes admitted SQL rows, then `VectorIndex.Search` scans every index entry and calls its membership predicate before exact cosine scoring. Lucene #16811's selective bulk scorer consumes a candidate iterator, which Hatrie's vector API does not expose. Keep existing exact behavior; no new API or matched local timing. |
| vector-approx-switch | FTS-185 | excluded | CP4379 | Skipping entries can lose exact boundary ties. The public filter also runs once per ID. |
| vector-hit-queue | FTS-186 | excluded | CP4379 | A caller can reslice a two-hit result to recover all five sorted matches including the third-place tie. |
| ip-mapped-storage | FTS-188 | excluded | CP4384 | RowBinary uses four bytes for IPv4. Both typed parsers reject IPv4-mapped IPv6 input. |
| ip-prefix-range | FTS-189 | excluded | CP4384 | Typed address parsers reject CIDR prefixes. No network predicate owns this rewrite. |
| ip-point-set | FTS-190 | excluded | CP4384 | The SQL codec and min/max stats have no sorted point-set reader. |
| float-sortable-key | FTS-191 | excluded | CP4386 | RowBinary writes little-endian IEEE bits. Replacing them changes the wire format. |
| float-canonical-nan | FTS-192 | excluded | CP4386 | Distinct signed NaN payloads survive SQL round trips. Canonicalization loses data. |
| float-zero-step | FTS-193 | excluded | CP4386 | SQL stats keep the first zero on ties. Stepping between signs would split equal values. |
| private-token-compaction | FTS-194 | held | CP4418 | Counted writes save 40 frame bytes with CP4393 allocation results. Supersede append timing. Require stable paired measurements. CP4418 closed fts194count-001. Ratio spread reached 7.05%, above 5%. Seven workloads remain unmeasured. |
| sql-minimum-phrase-width | FTS-195 | held | CP4420 | Remaining-position guard preserves the full successor scan and primary frame size. Supersede CP4394 sliced timing. Require stable paired SQL evidence. CP4420 closed fts195left-001. Ratio spread reached 6.41%, above 5%. Seven pairs differed in bytes. |
| term-block-ownership | FTS-197 | held | CP4408 | CP4407 retained deleted text. Bounded adjacent pairs grew the shared resolver frame by 48 bytes. Require distinct ownership with bounded retention and no frame growth. |
| phrase-ordinal-handoff | FTS-198 | held | CP4402 | Zero exact matches in 20,000 CH-U13 documents. The separate sort buffer enlarged the shared frame. |
| phrase-token-storage | CH-U13 | held | CP4431 | CP4429 staging and CP4430 packed frames grew by 184 and 88 bytes. Indexed writes with reserved tail space saved 40 combined frame bytes. Require stable timing and byte checks. |
| retained-term-reset | FTS-199 | excluded | CP4401 | Clear already releases all term tables. Avoid new retention. |
| token-span-probe | FTS-200 | represented | CP4401 | Probe normalized input slices before cloning new resident keys. |
| ranked-reverse-drain | FTS-201 | excluded | CP4466 | Reversing heap pops changes public order with unordered scores. |
| ranked-default-drain | FTS-201 | held | CP4671 | CP4650 now includes bounded custom K1. Keep CP4466 excluded. Hold 002 separately from destination sorting. |
| ranked-sentinel-fill | FTS-202 | excluded | CP4466 | Comparing every hit to a sentinel loses an unordered hit during initial fill. |
| ranked-root-repair | FTS-203 | represented | CP4466 | A competitive hit already replaces the root in place with one heap repair. |
| numeric-union-width | RPD-203 | held | CP4469 | Isolated width reduction passed selector and encoder parity and race. Require stable timing for both APIs. |
| numeric-aligned-stores | RPD-204 | held | CP4685 | CP4473 helper grew the frame. CP4676 holds inline 002 for all eight aligned widths with 12 controls. CP4685 separately holds compact 001 for HCS1 stores at 24, 40, 48 and 56 bits. |
| numeric-aligned-loads | RPD-205 | held | CP4677 | Keep CP4473 and CP4474 frame regressions closed. Fixed shifts matched both frames. Hold 002 for 16 controls. |
| numeric-zero-pack | RPD-206 | held | CP4479 | Public writer parity, race and frame passed. Require stable timing on RPD204Packing/zero. No internal production caller found. |
| numeric-zero-unpack | FTS-204 | held | CP4479 | Both APIs passed parity, race and frame checks. Require stable controls and timing on both sizes. |
| ranked-typed-insertion | FTS-205 | held | CP4480 | Initial pushes retained exact order while saving one allocation per inserted hit. Require stable timing and resource checks. |
| ranked-bounded-capacity | FTS-206 | held | CP4672 | CP4523 standalone reservation saved heap but increased the public frame by 8 B. Retire 001 and CP4485 combined timing. CP4538 post-init slices.Grow reproduced allocation savings but grew the frame 32 B. Reject both layouts. CP4559 separate initializer matched caller and callback frames and saved heap on five cases. Hold bounded K1 initializer 002 for timing. |
| boolean-covering-posting | FTS-207 | held | CP4512 | Both covering layouts match primary frames. Time separate scan first when controls pass. |
| boolean-required-universal | FTS-208 | held | CP4513 | Count partial postings during seed selection. Baseline frames and three heap reductions. Await 004 timing. CP4515 combined savings overlap. |
| numeric-residual-block | RPD-207 | held | CP4668 | Balanced sub-byte groups passed parity and race. Reject 002 for 8 B growth. Await 003 timing. |
| numeric-residual-unpack | RPD-208 | held | CP4669 | Grouped fixed shifts retain the scalar tail. Reject 002 through 004 for frame growth. Await 005 timing. |
| suppressed-bitmap-seek | FTS-209 | held | CP4497 | Single-index seek passed parity and race with unchanged frames. Require stable CPU and resource checks. |
| suppressed-varint-length | RPD-147 | held | CP4498 | Compute suppressed nonzero sizes without scratch writes. Selector and encoder parity, frames and race passed. Hold for timing. |
| suppressed-terminal-group | RPD-147 | held | CP4557 | Avoid re-encoding nonzero values during decode. Reject terminal byte reload for frame growth. Decoded shift passed parity, race and frames. Await timing. |
| compact-selected-size | RPD-197 | held | CP4499 | Reuse the selected HCS1 payload size during encoding. Parity, frames and race passed. Hold for timing. |
| compact-zero-threshold | FTS-207 | held | CP4500 | End the HCS1 eligibility scan after eight zeros. Exact bytes, frames and race passed. Hold for timing. |
| compact-packed-bound | FTS-207 | held | CP4653 | Skip both suppression scans on a proven packed win or tie. CP4500 only stops counting zeros. Await selector and encoder timing. |
| rowbinary-field-scratch | RPD-147 RPD-159 | held | CP4510 | Preserve direct source capacity. Narrower fields retain five heap reductions with unchanged frames. Hold for 002 paired checks. |
| required-private-ids | FTS-002 | held | CP4514 | Retire per-row ID lookup for callback growth. Posting pointers preserve the callback and save 160 B on partialOnly. Await 002 timing. CP4515 combined savings overlap. |
| numeric-wide-carry | RPD-207 RPD-147 | held | CP4517 | Carry split values between words and write count directly. Encoder frame fell 40 B. Hold for 004 timing. |
| numeric-direct-count | RPD-147 | held | CP4518 | Direct packed count alone saved 48 B of encoder frame. Overlaps CP4517. Await 001 timing. |
| numeric-wide-unpack | RPD-208 | held | CP4667 | Keep 001, 002 and 004 frame regressions closed. Byte carry 005 supersedes unrun 003. Await timing. |
| compact-width-count | FTS-167 RPD-147 | held | CP4520 | Count zeros during maximum scan and omit common size prefix. Reject eager sizing and 001/002 stack growth. Hold 003 for timing. |
| ranked-narrow-heap | FTS-150 FTS-205 FTS-206 | held | CP4521 | Narrow positions with typed reserved heap saved 56 public frame bytes versus primary and heap bytes in 16 of 18 cases. CP4523 blocked reservation timing on stack growth. CP4560 separate initializer restored the 672-byte map frame and reproduced all heap totals. Await component timings. |
| ranked-destination-sort | FTS-194 | held | CP4674 | CP4522 caller-local escape remains rejected. CP4539 typed suffix sorting now includes bounded K1. Hold 002 for timing. |
| ranked-narrow-growth | FTS-150 FTS-205 | held | CP4524 | Ordinary growth avoids CP4523 reservation. Public frame fell 64 B and 16 of 18 cases saved heap. Await both component timings. |
| ranked-covering-posting | FTS-207 CH-U48 | held | CP4525 | Borrow a full posting for ranked multi-term candidates. Saved 20 allocations per covering call. Await timing. CP4563 combined this with ranked-single-posting. Seven reductions and three ties. Require both component timings. |
| ranked-unit-frequency | FTS-031 CH-U48 | held | CP4526 | Unique ranked tokens imply unit frequency. Separate duplicate check saved one allocation in eight cases. Backfill grew the helper frame. Await timing. |
| ranked-single-term-reservation | FTS-206 | excluded | CP4527 | Exact termRefRows before union still grew the public frame 8 B. Timing closed. |
| sql-universal-intersection | FTS-208 | held | CP4530 | Remove full AND postings after SQL snapshot resolution. Five probe reductions, three ties, unchanged allocations and frame. Hold for resolver controls. |
| sql-covering-union | FTS-207 | held | CP4533 | After SQL OR resolution, clone all rows at the common return site on full coverage. Saved 12–13 allocations. Reject separate return for 48 B frame growth. Await timing. |
| sql-single-posting | FTS-112 | held | CP4535 | One nonempty OR posting already yields sorted unique ordinals. Saved 7–9 allocations across three cases with three ties. Await timing. |
| bool-byte-groups | RPD-207 | held | CP4537 | Fixed bit positions for full bytes in EncodeBoolBitmap. Reject separate loop for 8 B growth. Existing loop preserved frame and allocation count. Await timing. |
| ranked-typed-insertion-suffix | FTS-205 FTS-194 | held | CP4540 | Combined insertion and suffix sorting saved 270456 B on all results. No frame growth. Await both individual timings. CP4561 added the CP4559 initializer in a trial. Seven cases saved bytes with fresh and reused results. Await all three timings. |
| bitmap-container-count | FTS-110 FTS-003 | held | CP4541 | Count matching low values with an array merge or dense word probes when at most one operand spans containers. All 21 evaluator cases saved allocations against primary. Await timing. CP4545 rejects unchecked counts on value copies. Require guarded builds. CP4665 tests container shape first and retains CP4664 copied-operand checks. |
| bitmap-bounded-multi-count | FTS-110 FTS-003 | held | CP4542 | Sum matches across two to four high keys per side. All 15 evaluator checks saved allocations versus primary. Await timing. CP4545 rejects unchecked counts on value copies. Require guarded builds. CP4665 tests container shape first and retains CP4664 copied-operand checks. |
| phrase-varint-capacity | RPD-147 CH-U13 | excluded | CP4572 | Exact width prepass saved up to two allocations but lost inlining. Combined frames grew 72 B on updates and 24 B on both reads. Timing closed. |
| phrase-query-buffer | CH-U13 | held | CP4573 | Reject 001 for 8 B growth on a 17-byte phrase. Bound 002 by ID count and dictionary slots. Four heap reductions, ten ties and unchanged frames. CP4574 registered 14 append and visit workloads. Await timing. |
| phrase-first-id | FTS-114 CH-U13 | held | CP4575 | Reject in-loop allocation on three short cases. First lookup outside the loop saved one allocation on four first misses and tied on eighteen cases. CP4576 saved 48 or 576 B per first miss on the four cases. Await CPU checks. |
| phrase-read-token-count | CH-U13 | held | CP4577 | Count word starts before allocating query tokens. Twenty byte reductions and two ties. Require independent timing of the extra scan on both phrase APIs. |
| phrase-query-boundary-mask | FTS-209 CH-U13 | held | CP4578 | Record transitions in one word through 64 bytes. Twelve byte reductions and ten ties. CP4579 saved 384 B at 63/64 bytes and 80 B on corpus reads. Fallback tied at 65 bytes. Await timing. |
| phrase-result-collection | CH-U13 | held | CP4580 | Exact hit reservation changes caller storage. Direct collection keeps capacity and removes a callback per match. All 37 heap profiles tied. Await corpus CPU timing. |
| sql-rebuild-posting-tail | FTS-031 | excluded | CP4589 | Deduplicate within each ascending row by the last posting. Three allocation reductions and one tie in fresh builds. CP4582 passed refresh and reuse parity under race. CP4583 saved allocated bytes on five inputs with one tie and six retention ties. Close 001 for 64 B ready-path frame growth. |
| sql-lazy-position-stream | FTS-127 FTS-128 | excluded | CP4589 | Stream every normalized occurrence with a per-row ordinal into lazy position lists. Race parity passed. Five byte reductions and one tie with unchanged retention. Close 001 for 16 B ready-path frame growth. |
| sql-json-phrase-union-words | FTS-011 | excluded | CP4589 | Pack same-field phrase matches by row and emit set bits in source order. Five 20000-row cases saved 17792 bytes each with unchanged retention. Close 001 for 8 B ready-path frame growth. |
| sql-json-phrase-consume | FTS-011 | held | CP4592 | Clear bits in the private scratch words after emission. Saved 17792 B per query on five inputs with unchanged frames and retention. Await timing. |
| sql-rebuild-row-helper | FTS-031 | excluded | CP4600 | Isolate term streaming in a row helper during rebuilds. Ready sum fell 24 B, five allocation reductions and one tie. Posting append grew 144 B. Close 002. |
| sql-rebuild-split-tail | FTS-031 | excluded | CP4601 | Returning all terms before checking posting tails grew ready and append paths 32 B. Close 003. |
| sql-rebuild-bounded-distinct | FTS-031 FTS-194 | excluded | CP4601 | Private compaction with a map on the ninth distinct term tied stack checks but exceeded retained bytes by 16 on distinct. Close 004. |
| sql-rebuild-single-byte-lazy | FTS-031 FTS-194 | excluded | CP4605 | One-byte bitmap with lazy longer-term map added 208 B/row on prefix. Close 005. |
| sql-rebuild-single-byte-dispatch | FTS-031 FTS-194 | excluded | CP4605 | Whole-row bitmap or eager map increased tokenizer stack by 32 B. Close 006. |
| sql-position-row-split | FTS-128 | held | CP4591 | Use split token ordinals directly. Close streaming helper 002 for 8 B rebuild growth. Splitter 003 lowered both frame sums and allocated fewer bytes on five cases. Await CPU timing. |
| sql-position-doc-reserve | FTS-019 | excluded | CP4594 | Reserving 256 positions for frequent terms increased the ready builder frame by 56 B on first append and 24 B with a separate tokenKeys pass. Both rolled back. |
| ranked-single-winner | FTS-203 FTS-194 | held | CP4659 | At limit one omit root repair and final sort. Need representative custom K1 traffic. Savings overlap the drain and suffix trials. |
| ranked-hole-repair | FTS-203 FTS-205 | held | CP4675 | Move each child once after typed insertion. Removing initialization grew the frame. Memory tied typed insertion with initialization. Require a measured replacement bottleneck. |
| compact-suppression-bounds | FTS-207 RPD-147 RPD-203 | held | CP4682 | CP4658 and CP4678 bound suppression after counting zeros. OR reduction tightens the varint bound and allows exact one-byte sizing. CP4682 charges one widest varint in the minimum. Hold 004 for 24 controls. |
| ranked-typed-drain | FTS-205 FTS-201 FTS-206 | held | CP4688 | CP4687 typed insertion and bounded drain saved bytes on 21 of 24 cases. CP4688 reservation saved more on 18. Await all three independent timings. Keep CP4466 closed. |
| ranked-spare-storage | FTS-206 FTS-150 FTS-205 FTS-203 FTS-201 | held | CP4690 | CP4689 reused sufficient output. Grow once when short and fall back for fewer hits. Reject the wide map for 56 B caller growth. Require separate timing with reusable and short destinations. |
| tantivy-batched-posting-range-read | FTS-217 | held | CP4791 | Hatrie has no file-backed FTS posting reader or current multi-range caller. SpillableArrangement has only cold single-key reads and no in-tree caller; the old disk-resident MZ-029 branch is absent from primary and measured 15.1x slower. Upstream PR review also flagged batch-byte retention and lost synchronous coalescing risks. |
| blockwise-numeric-fast-field | FTS-218 | held | CP4793 | Hatrie has in-memory fixed-width numeric columns but no persistent fast-field owner. Hold any private representation until exported Kind/Data and exact values, NULL, bounds, and errors pass parity plus stable matched size, random-lookup, and range-read controls. |
| term-ordinal-direct-access | FTS-219 | represented | CP4796 | TokenPostingsIndex resolves token keys to term IDs once, then indexes aligned term, posting, and reference-count arrays directly; no ordinal-to-key round trip exists. |
| readonly-bitset-set-iteration | FTS-220 | represented | CP4797 | Dense Roaring appendValues already scans bitset words and extracts set bits with trailing-zero instructions; there is no iterator-chain state machine to remove. |
| dense-fts-posting-intersection | FTS-220 | held | CP4797 | MatchAllInto still uses the smallest posting plus per-row Contains probes. A separate TR-026 wordwise prototype passed parity, but unchanged-source A/A controls failed 5% stability before candidate timing. Any FTS adaptation needs separate parity and fresh stable controls; do not retry the TR-026 schedule unchanged. |
| empty-docstore-offset-suppression | FTS-221 | excluded | CP4824 | Issue #3245 reports 4.02 `.store` bytes per no-STORED document and 471 MB at 117M docs. Open PR #3393 has two unresolved review findings: alternating stored/empty docs fragment payload blocks (5,000 one-doc blocks plus 5,000 checkpoints versus 9 payload blocks), and 10,000 single-doc segments retain 10,000 checkpoints (~28 KiB) after merge. Hatrie has no persistent document-store owner or caller; tuple/column field offsets are in-memory. No local attempt or candidate timing exists. |
| scored-unscored-sloppy-phrase-parity | FTS-235 | excluded | CP4825 | Tantivy #3215 changes 3+-term sloppy phrase membership so scoring and unscored collectors agree. Hatrie has exact phrase and adjacent-token max-gap proximity predicates, no accumulated slop or scored/unscored phrase path, and no DeleteQuery FTS owner. Upstream review iterations reported large isolated slowdowns; the latest long-phrase thread remains unresolved and no final comparative benchmark is provided. Do not change Hatrie query behavior. |
| monotonic-journal-sequence-after-reopen | FTS-236 | represented | CP4827 | Tantivy #3383 advances a reopened IndexWriter opstamp to last committed + 1 so concurrent segment merges do not skip a new delete. Hatrie's `OpenCommandJournalWithOptions` scans the maximum persisted sequence and `advanceSequenceLocked` starts the next append at max + 1, with explicit maximum-sequence exhaustion handling. The journal has no Tantivy-style segment delete advancement or index merge. No local FTS-236 attempt or performance timing exists. |
| typed-fast-field-empty-array-distinction | FTS-237 | excluded | CP4828 | Tantivy #3371 preserves typed fast-field empty arrays separately from NULL; Hatrie has no matching fast-field or `ExistsQuery` owner. SQL LEFT ARRAY JOIN intentionally returns NULL for both empty and NULL arrays. The source reports `ExistsQuery` regressions and has unresolved old-reader format, deleted-only numeric inference, and JSON-parser findings. No behavior-preserving candidate or local timing exists. |
| orphan-segment-delete-file-recovery | FTS-238 | excluded | CP4829 | Tantivy #3367 adopts only a committed-live or exact footer-validated orphan `.del` file and never unlinks collisions; its latest review still requires syncing the adopted file before metadata publication. Hatrie already stages Pebble generation rows before a synced active pointer and removes unactivated generations on reopen, but that is a distinct owner and no recovery-path performance result exists. |
| overlapping-range-bucket-aggregation | FTS-239 | excluded | CP4831 | Tantivy #3397 introduces overlapping range-bucket semantics and prefix-max skipping but reports no comparative timing. Hatrie has only equal-width histogram snapshots and contiguous time buckets, with no matching collector or caller; adding this API would change behavior. The older histogram-guided SQL planner is a separate rejected method. |
| binary-fuse-term-membership-filter | FTS-240 | excluded | CP4833 | Lucene #16843 places a static Binary Fuse filter ahead of absent term-dictionary lookups in an immutable postings format. Hatrie has no matching segment writer: `TokenPostingsIndex` supports mutations and uses an in-memory term map; existing Bloom filters own different paths. The upstream build comparison hashes differently and no local matched timing exists. CP2940's unstable fused-FNV control is a distinct method; do not retry it unchanged. |
| facets-partition-reduction | FTS-241 | excluded | CP4834 | Lucene #17127 reduces repeated per-leaf facet document-set and score-array construction. Hatrie has no FacetsCollector or segment-local MatchingDocs; its SQL group aggregation merges worker-local aggregate states by key. FTS-069 per-row collection is different; its CH-042 closures are not evidence for this method. No matched local timing exists. |
| long-excluded-run-score-skip | FTS-242 | excluded | CP4835 | Lucene #17150 jumps over long `MUST_NOT` runs before scoring required docs and retains window scoring for short runs. Hatrie's `MatchRankedInto` only unions positive-term postings; it has no negative-clause or segment-window scorer. FTS-001/004/005 are adjacent but distinct; the closed WAND A/A schedules remain closed. No matched local timing exists. |
| adaptive-vector-threshold-exact-scan | FTS-243 | excluded | CP4836 | Lucene #17210 samples match density, then switches dense unfiltered HNSW similarity queries to exact scanning. Hatrie's `VectorIndex.Search` already scores every filter-admitted entry exactly and has no ANN graph or threshold query. FTS-184's filtered exact ranking and FTS-185/186 completeness rules are adjacent. No matched local timing exists. |
| column-block-borrowed-values | FTS-244 | held | CP5217 | Refreshed from open, non-draft Tantivy #3402 at head `b425012048f577b4bef60ec9c70182c242e6011c`. Its typed block results and per-block missing counts report -4.6% over 364 upstream benchmarks, with confirmed +8% full extended-stats and +4% full terms-with-histogram medians. The PR changes the `load_block` signature and changes `value_count` with missing for Text/IP; those changes are unacceptable as Hatrie behavior or API changes. Hatrie's SQL numeric/group aggregates still use stateless per-row `ColumnarBatch.Value`; FTS-253 is the separate whole-column metadata path. Keep held for a profiled caller, exact NULL/count/aggregate parity, and stable matched controls; no exact local attempt or timing exists. |

| date-histogram-bool-filter-rewrite | FTS-230 | excluded | CP4814 | OpenSearch #24161 recognizes a date range under `bool.filter` for an existing points-index histogram fast path, with `min_score` and score-dependent subaggregation guards. Hatrie has no points index or SQL date-histogram caller; `TypedTable.Histogram` is a separate snapshot API. FTS-054 interval skipping and FTS-069 collection batching are distinct. |

| dictionary-ordinal-inversion-term-id | FTS-231 | excluded | CP4815 | Lucene #17140 caches dictionary ordinals as term IDs during batched DOCS-only indexing. Hatrie has no matching columnar inverted-index writer; `TokenPostingsIndex.Upsert` takes raw text, and `MaterializedSource.BuildTextIndex` reads generic rows without a non-test caller. FTS-216 expression-result memoization and FTS-219 direct term-ID array access are distinct. |

| sparse-regex-phrase-postings-reuse | FTS-232 | excluded | CP4816 | Tantivy #3190 reuses loaded sparse regex-phrase doc IDs while filling a bitset. Hatrie's phrase index handles exact token sequences through pair bitmaps and row verification; SQL regex works on values. FTS-147/148/149 are adjacent but distinct. |
| automaton-matched-term-sink | FTS-261 | excluded | CP5215 | Tantivy #3212 collects matched dictionary term bytes during an opted-in automaton walk and deduplicates them across segments. Hatrie has exact-token row postings and SQL value regex, with no fuzzy/regex term-expansion caller or term-result API. Adding the sink changes the public contract; no exact local attempt or comparative timing exists. FTS-016, FTS-058, and FTS-232 are adjacent but distinct. |
| regex-phrase-expansion-budget-early-stop | FTS-262 | excluded | CP5216 | Tantivy #3189 stops the regex-phrase term dictionary stream as soon as the phrase-wide expansion count exceeds its cap. Hatrie has no regex-phrase term expansion owner. FTS-232 reuses already-loaded sparse postings, a different stage; no exact Hatrie attempt or timing exists. |
| compound-token-mutable-buffer-reuse | FTS-263 | excluded | CP5221 | Tantivy #3273 yields compound-word parts through one reusable mutable Token and text buffer. Hatrie has no compound dictionary/filter and stores terms as posting-map keys, which require stable copied content. Adding compound splits would change token behavior. The upstream 800-word benchmark reports -13.9%, with a +12% unchanged RemoveLongFilter control; its current Unit tests workflow failed. Related byte-view, raw-token-reuse, and tokenizer-capacity failures are distinct; no exact CP5221 local timing exists. |
| typed-json-numeric-range-bound-conversion | FTS-264 | excluded | CP5226 | Tantivy #3405 fixes out-of-range, fractional, NaN, and >2^53 JSON fast-field bounds. Hatrie's packed int64 predicate converts values to float64 before comparison; a type-exact rewrite changes current predicate results and has no matched performance result. FTS-226's min-relative packed-bound rule and FTS-211's min/max segment pruning are distinct. CH-048's unstable numeric OR A/A is unrelated and remains closed; no exact conversion attempt exists. |
| demand-grown-ranked-topn-buffer | FTS-265 | represented | CP5227 | Tantivy PR #3323 caps initial top-N storage at 1,024 entries and grows on demand, but reports no comparison benchmark. Hatrie already starts its ranked heap empty and grows through heap.Push only for positive-score candidates; the default result limit is 100 and the hard maximum is 10,000. No non-test in-repo caller was found. Focused ranked tests passed. Earlier FTS-206 reservation trials saved allocations and bytes but remain held for CPU timing; CP4523 and CP4538 increased public frames by 8 B and 32 B respectively, while CP4559 preserved frames and still awaits FTS-205 and quiet-host controls. The demand-grown policy is already represented; no candidate timing or implementation change was made. |
| fuzzy-prefix-automaton-correction | FTS-266 | excluded | CP5231 | Tantivy #3372 fixes distance-2 fuzzy-prefix false negatives with a sticky accepted-prefix DFA state and reports zero misses/false positives across 1.44M oracle checks. Hatrie has no fuzzy term-dictionary owner; static SQL-name suggestions, exact TokenPostings lookup, and row-value REGEXP are different paths. The source benchmark changes results and is upstream-only. CP4911's +32 B frame result was a distinct repeated-prefix-slicing method. No exact local attempt or matched timing exists. |
| versioned-negative-result-cache | FTS-267 | held | CP5241 | OpenSearch #24157 separates no-pipeline metadata from bounded positive pipeline entries and invalidates by index metadata version. `hatDictionary.Dictionary` refreshes repeated misses and does not retain absent results; versioned APIs exist but have no non-test in-repository caller or repeated-miss profile. `SQLExternalDictionary` checks a complete snapshot map. Require version/freshness parity and stable same-workload controls before any candidate. |
| repeated-regex-capture-match-sharing | FTS-268 | held | CP5242 | Tantivy #3359 interns duplicate extraction patterns and shares one same-haystack/pattern match per row. Hatrie's public SQL evaluator repeats `FindStringSubmatch` per extraction; CH-051 compiles per expression, FTS-133 selects capture offsets, and FTS-216 memoizes direct boolean results by dictionary code. Preserve Hatrie's unavailable-capture SQL error and require exact parity plus stable same-path controls before candidate timing. |
| bounded-binary-decode-preallocation | FTS-233 | represented | CP4819 | Hatrie binary readers reject truncated/overflowing Uvarints and lengths beyond remaining payload; snapshot collection preallocation validates representability and minimum encoded bytes before applying its cap. The focused impossible-count test passes; no new performance candidate is selected. |
| per-segment-string-codec | FTS-234 | held | CP4823 | Tantivy #3375 proposes plain/dictionary selection per segment; Hatrie has whole-column `DictionaryColumn` encoding and per-segment masks over one global dictionary. C216's 1.05x retained-memory reduction came with 1,152 more B/op, one more allocation, and about 1.8x slower generic reads; CH-051's 20k/20k dictionary build was 9.65x slower. Keep held until exact mixed-segment parity and stable same-source controls pass, including broad-range reads and memory limits. No candidate timing exists. |
| block-coalesced-stored-document-read | FTS-269 | excluded | CP5253 | Tantivy #3325 fetches selected documents in one persistent document-store block, but Hatrie has no stored-document block owner or caller. The upstream change also removes public per-document async APIs. FTS-217 posting-range reads and FTS-221 empty-store offsets are distinct. No Hatrie attempt or matched timing exists. |
| xcontent-json-recycler-locality | FTS-270 | excluded | CP5262 | OpenSearch #23150 fixes Jackson 3's shared-recycler contention during concurrent bulk indexing. Hatrie's Go JSON libraries already pool encoder/decoder state internally, and Hatrie has no equivalent full-text indexing path or global JSON recycler. The failed wire-buffer A/A and CP4179 pool-cap result concern different reuse methods. |
