# Redpanda-Inspired Optimization Screen

This is a source-backed Redpanda screen for the correctness-first optimization
goal. The first pass recorded 23 rows; a second pass adds five patterns from
the November 2026 R2 report, for 28 rows total. This remains a seed rather than
the hundreds-item Redpanda inventory requested by the larger goal. A pattern
is not implementation approval: preserve existing contracts and behavior, add
focused tests first, measure against stable controls, and reject regressions.

## Primary sources

- [Cloud Topics architecture](https://www.redpanda.com/blog/cloud-topics-architecture)
  describes time/size batching across topics, ingest-oriented L0 files,
  background reconciliation into partition-local sorted L1 files, and reads
  selected by each partition's reconciled offset.
- [Little's Law in practice with Cloud Topics](https://www.redpanda.com/blog/littles-law-in-practice-with-cloud-topics)
  describes adding bounded queueing to hide high-latency object-store uploads
  and advancing later requests once order and dependencies are established.
- [Thread-per-core buffer management](https://www.redpanda.com/blog/tpc-buffers)
  describes fragmented reference-counted buffers, fixed allocation classes,
  and memory ownership in a pinned-thread runtime.
- [How Redpanda Works](https://docs.redpanda.com/streaming/current/get-started/architecture/)
  and [sizing guidelines](https://docs.redpanda.com/streaming/current/deploy/redpanda/manual/sizing/)
  describe hot/cold metadata residency, partition parallelism, and managed
  memory and I/O.
- [Performance considerations](https://www.redpanda.com/blog/top-performance-considerations-redpanda)
  discusses batching, skew, tiered storage, and write caching. Write caching
  changes durability timing, so that behavior is excluded from this goal.
- [R2: The engine of engines](https://www.redpanda.com/blog/r2-the-engine-of-engines)
  (November 12, 2026) describes deterministic simulation, memory allocation
  across cores, background alien threads, and Redpanda SQL's S3 read path. Its
  SQL benchmark reports both cold-read gains and a 20–30% peak-memory increase;
  those results are source-reported and are not transferable measurements for
  this Go repository.

## First-pass crosswalk

| ID | Source pattern | Current repository overlap | Disposition |
| --- | --- | --- | --- |
| RPD-001 | Batch small writes across multiple partitions/topics by size or age. | `hatCache.AsyncInsertBuffer` and `hatPipeline.AsyncBatcher` already batch writes; the generic batcher remains caller-owned. See [CH009](CH009_ASYNC_INSERT_BUFFER.md) and [C202](C202_PARTITIONED_ASYNC_BATCHER.md). | Existing overlap. Audit exact workloads before proposing another batching layer. |
| RPD-002 | Size a bounded in-flight window for high-latency object-store work using measured latency and throughput. | Partial overlap: `RemotePartCache.Prefetch` already bounds caller-owned remote reads and the cache can apply a global cap; this is the same owner and evidence as RPD-024. Separate remote upload and backup paths still need an identified owner and queue-depth audit. | Keep the shared prefetch work classified under RPD-024; screen only the upload/backup residual after locating its owner and measuring queue depth. Do not count or implement another generic prefetch window. See [remote-part prefetch](REMOTE_PART_PREFETCH.md) and [TT-015](TT015_READ_WORKER_TUNING.md). |
| RPD-003 | Pipeline the next request after ordering and dependencies are secured, while prior durable work continues. | Existing overlap for live gRPC replication: `replicationGRPCStreamTarget.run` sends sequence-tagged flights up to the bounded acknowledgement window (32 by default), while `CacheGRPCServer.ReplicationStream` applies each batch in receive order through `executeCacheCommand` and acknowledges after it returns. Configured journal and dirty tracking are passed through that command path. | Do not add a second generic pipeline. Existing tests cover the bounded acknowledgement window, paged order, and rejected acknowledgements; the benchmark records the live path's throughput and one-caller tradeoff. This mapping is scoped to replication and does not prove a separate owner for every durable workflow. See [live gRPC replication](BENCHMARK.md#pipelined-live-grpc-replication). |
| RPD-004 | Write ingest-efficient mixed-partition fragments, then reconcile them in the background into read-efficient runs. | Related primitives exist, but there is no integrated owner for this lifecycle. `RemotePartReference` is metadata-only; multipart upload handles one immutable object; publication and GC are caller-injected helpers; `SelectSQLColumnarPartFormat` leaves physical writing and reading to its caller; CH-09 batches ordinary journal records. The Cloud Topics design also needs durable L0 upload before per-partition placeholders, a background L1 reconciler, and a read boundary. No RPD-004 benchmark or same-pattern failed attempt is recorded locally. See [Cloud Topics architecture](https://www.redpanda.com/blog/cloud-topics-architecture). | Park until an existing object-store-backed partitioned writer, manifest/read path, and crash/recovery owner are identified. Do not introduce a new storage lifecycle as a behavior-preserving optimization. |
| RPD-005 | Co-locate records for one partition/key range and sort them for sequential historical reads. | Partial overlap: `TypedTableSortedArrangement` maintains an in-memory ordered key vector, and MZ-038 adds binary-searched `RowsRange` plus a stable range cursor. Focused tests cover bounds, composite order, paging, and mutation invalidation; recorded medians show `RowsRange` 325x faster than full-snapshot filtering and the cursor 1.22x faster than repeated range paging. This does not create durable partition-local object runs. That residual is the same missing L0/L1 storage owner as RPD-004. No RPD-005-specific performance attempt is recorded; the separate MZ-038 packed-page-copy A/A failed stability before candidate timing. See [MZ-038 range reads](MZ038_SORTED_ARRANGEMENT_RANGE.md) and [benchmark history](BENCHMARK.md#mz-038-sorted-arrangement-range-reads). | Count the in-memory ordered-range behavior as an existing partial overlap. Deduplicate the durable run-layout residual under parked RPD-004; do not retry the unstable MZ-038 packed-page calibration unchanged. |
| RPD-006 | Publish rewritten data and its metadata before retiring source fragments. | Partial safety overlap: CH-U33 gates a caller-owned store publication on matching quorum votes and a newer fencing token; CH-U32 plans deletion from caller-supplied live manifest references and an object listing, then deletes only unreachable objects past retention. These are separate opt-in helpers; no current production caller composes a rewrite, manifest switch, and source retirement. Their focused tests cover quorum/fencing/store failures and reachability/retention/cancellation/partial-delete behavior. Benchmarks measure local control costs, not remote I/O. A 2026-11-13 MU38 test-only integration failed to compile when the GC API was absent on that then-current master and was removed before test execution; this is not a performance rejection, and the APIs now exist separately. See [CH-U33](CHU33_REMOTE_PART_PUBLICATION.md), [CH-U32](CHU32_REMOTE_PART_GC.md), and [benchmark history](BENCHMARK.md). | Count the safety primitives as an existing partial overlap. Do not add another generic publish/delete protocol; reopen only for a current rewrite owner whose publication and retirement ordering is not already guaranteed. |
| RPD-007 | Keep recently updated segment metadata resident and move older metadata to a colder tier. | Partial overlap: CH-020's opt-in `RemotePartRegistry` is a bounded, generation-fenced in-memory table of remote-part references (4,096 entries by default); it does not age or demote entries and is not wired into replica transport. `StorageTierPolicy` moves whole part data through a caller-owned callback, `RemotePartCache` stores whole part bytes, and MZ-045 caches SQL planner metadata; none is a cold tier for segment metadata. No cold-metadata owner or matched memory/read workload is identified. CH-020's copy-on-write map was rolled back after 1,024-entry replacement measured about 103 us, 213 KB, and 9 allocations versus about 20 ns and zero allocations for the raw map. | Count the bounded reference registry only as partial overlap. Keep the cold-tier residual open until its metadata owner and hot/cold workload are identified; do not retry the copy-on-write map unchanged. See [CH-020](CH020_ZERO_COPY_PART_SHARING.md) and [Storage Tiers](STORAGE_TIERS.md). |
| RPD-008 | Load archived metadata only when an older range is requested, then reuse it within a bounded cache. | `RemotePartCache` is bounded and single-flight for whole parts; it is not evidence that historical metadata is lazily loaded. | Candidate, needs owner and exact memory/read-amplification baseline. |
| RPD-009 | Route reads using a published boundary between ingest-layout and reconciled-layout data. | Current remote and ordered-source resolvers may have comparable boundaries, but no Redpanda-specific mapping is verified. | Candidate, only if it preserves exact visibility and ordering. |
| RPD-010 | Fetch and cache only needed ranges of a remote segment instead of downloading the whole object. | `RemotePartCache` stores complete immutable parts; the existing loader interface is whole-part. | Parked unless current storage sources already support ranges without a public contract change. |
| RPD-011 | Trigger cache trimming before capacity is exhausted and reserve headroom for active reads. | Remote-part cache uses bounded bytes, priority, LRU, pinning, and admission controls. | Candidate only if measurements show eviction scans or full-cache behavior are a bottleneck. |
| RPD-012 | Schedule upload/archive work fairly across partitions so a busy partition cannot starve quiet ones. | Existing schedulers and remote upload paths require owner-specific review. | Candidate, needs starvation and throughput controls. |
| RPD-013 | Merge adjacent small remote segments during idle periods into larger read-efficient objects. | Remote-part garbage collection and publication exist; a semantic-preserving compaction owner is not established. | Candidate, requires byte, request-count, recovery, and retention-cost measurements. |
| RPD-014 | Bound background reconciliation concurrency so it does not overwhelm foreground reads. | Several project schedulers expose bounded workers, but no matching remote-reconciliation path is verified. | Candidate after selecting an owner; preserve foreground latency and cancellation. |
| RPD-015 | Use bounded cache chunks for remote historical reads and evict cold chunks without blocking active reads. | The current cache is whole-part; pinned handles and eviction behavior are implemented. | Candidate only for an existing range-capable source; no new loader contract by default. |
| RPD-016 | Use explicit size classes for frequent buffer sizes to reduce allocator fragmentation. | The repository already has pooled wire buffers and bounded pools. | Candidate only after profiling a concrete allocation-heavy path; no generic allocator rewrite. |
| RPD-017 | Pass immutable buffer fragments by reference to avoid flattening and copying between stages. | Public wire/storage paths often expose contiguous `[]byte`; existing pooled paths already reduce some copies. | Parked until a concrete internal path can keep the public representation and ownership rules unchanged. |
| RPD-018 | Allocate shared cache capacity according to observed demand rather than fixed per-partition slices. | `RemotePartCache` already has a shared byte budget; per-partition ownership is not part of its contract. | Existing overlap; audit only a separate cache with demonstrated fragmentation. |
| RPD-019 | Detect skewed partitions and give independent partitions parallel work. | Index and query statistics exist, but this is not yet mapped to a specific storage scheduler. | Candidate for a bounded scheduler only after a hot-partition workload is identified. |
| RPD-020 | Use a thread-per-core/message-passing model to avoid shared locks. | Redpanda's pinned Seastar runtime is not directly transferable to Go goroutines. | Do not copy the runtime model; screen only measured local contention in an existing Go path. |
| RPD-021 | Bypass the operating-system page cache and manage disk I/O directly. | The repository supports portable Go storage paths and has no verified cross-platform direct-I/O contract. | Excluded from default behavior; consider only as a separately designed opt-in storage backend. |
| RPD-022 | Hold writes in memory and acknowledge before durable storage to batch sync work. | This changes durability and acknowledgement timing. | Excluded by the no-contract/no-behavior-change requirement. |
| RPD-023 | Upload independent multipart pieces concurrently within a bounded in-flight window. | `UploadRemotePartMultipart` uploads in part order, persists after each successful part, returns completed-part state on failure, and skips persisted ETags on resume. See [CHU31 multipart upload](CHU31_MULTIPART_REMOTE_UPLOAD.md) and its ordering/resume tests. | Excluded for this API: concurrent completions change callback timing/order and failure/resume boundaries. Do not retry concurrency here unchanged; an opt-in API would require a separately approved contract. |

## R2 source expansion — second pass

| ID | Source pattern | Current repository fit | Disposition |
| --- | --- | --- | --- |
| RPD-024 | Keep multiple remote reads in flight per execution worker so high-latency S3 waits do not cap useful work at one read per core. | Existing partial overlap: `hatStorage.RemotePartCache.Prefetch` exposes bounded per-call concurrency (default 2), and `RemotePartCacheOptions.MaxPrefetchConcurrency` optionally caps loaders across concurrent calls. `TestTT015RemotePartCacheGlobalPrefetchConcurrency` covers that cap. The API remains caller-invoked and is not tied to execution workers. | Do not raise defaults or add automatic prefetch from the source result. Existing benchmarks are latency-dependent: zero-latency prefetch was 1.49x slower; a modeled 100 us loader was 1.99x faster. TT-015's cache-wide cap was 2% slower and 2% higher in bytes/allocations. A separate worker-owned path needs representative object-store evidence and bounded request, byte, and memory controls. See [remote-part prefetch](REMOTE_PART_PREFETCH.md), [TT-015](TT015_READ_WORKER_TUNING.md), and [benchmark history](BENCHMARK.md#tt-015-read-worker-tuning). |
| RPD-025 | Optimize data movement for memory bandwidth per core: reduce bytes touched and copied, then preserve locality in hot traversals. | No memory-bandwidth profile or specific owner is recorded in this checkout. The Merkle table occupancy-sentinel attempt reduced retained bytes but made missing-key lookup 1.40x slower and full index construction 1.08x slower due to the locality tradeoff; it was rolled back. | Park this as a profiling lens until a named workload is shown to be bandwidth-bound. Do not retry the generic compact-table/cache-locality rewrite; see [the recorded rollback](BENCHMARK.md#merkle-table-occupancy-sentinel-rollback). |
| RPD-026 | Use virtual clocks and seeded deterministic simulation to replay concurrency interleavings. | This changes test methodology, not runtime performance; current repository tests use ordinary Go scheduling and real time in some paths. | Conditional correctness-tooling idea. Consider only alongside a concrete concurrent feature and keep it out of the runtime optimization count. |
| RPD-027 | Keep a cheap thread-local allocation path while allowing cross-thread frees and shared memory capacity to be reclaimed instead of stranded in fixed per-core partitions. | Go already supplies a general runtime allocator; the repository has bounded caches but no confirmed per-core allocator or fixed shard heap owner. | Parked until a local owner and measured memory-fragmentation or stranded-capacity problem are found. Do not add a custom allocator from this analogy alone. |
| RPD-028 | Run blocking or long background maintenance work on movable workers so it cannot monopolize a latency-sensitive execution core. | Go's scheduler already moves goroutines around blocking syscalls; no pinned production reactor or specific serialized maintenance owner has been confirmed. | Conditional screen for a measured blocking or starvation path. Preserve ordering, cancellation, and bounded concurrency. |

## Recorded cautions

- Do not make prefetch unconditional. The existing remote-part prefetch
  benchmark measured `1.49x` slower with a zero-latency loader, although it was
  `1.99x` faster with the modeled `100 us` remote wait. See
  [REMOTE_PART_PREFETCH.md](REMOTE_PART_PREFETCH.md).
- Do not treat hardware pinning, DMA, direct I/O, or write caching as portable
  Go optimizations. They either depend on Redpanda's runtime and operating
  system or alter durability behavior.
- Do not parallelize `UploadRemotePartMultipart` under its current API. Its
  sequential callback and failure state are observable; concurrent work would
  change when checkpoints appear and which uploads may still be in flight when
  an error returns. This design screen found a contract constraint, not a
  measured performance regression. Do not retry the same concurrency design.
- No Redpanda source idea in this file has been implemented or performance
  qualified. The next step is to map candidate rows to exact current owners,
  existing tests, and prior benchmark failures; only then select a test-first
  implementation. The R2 SQL figures are source-reported; no corresponding
  performance claim is made for this repository.
