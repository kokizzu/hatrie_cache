# Full-Text Search Product Idea Map

Status: supplementary seed map; 60 patterns screened as of 2026-12-26.

This is a supplementary seed, not an additional primary catalog. Its patterns
overlap one another and the five existing source catalogs, so they are not
added to the core 662 row total. No unique eligible count is claimed. Source
benchmarks describe their own products and workloads; their speedup figures
are not Hatrie measurements.

## Pattern crosswalk

| ID | Source pattern | Hatrie owner and current evidence | Disposition / next action |
| --- | --- | --- | --- |
| FTS-001 | [Tantivy Block-Max top-K pruning](https://docs.rs/crate/tantivy/latest/source/CHANGELOG.md) and [Lucene impacts](https://lucene.apache.org/core/10_3_1/core/org/apache/lucene/index/package-summary.html) retain score bounds per block to skip rows that cannot enter top-K. | `TokenPostingsIndex.MatchRankedInto` is the ranked owner. Test-only WAND parity passed, but both unchanged-source A/A schedules closed on unstable controls before candidate timing. See the [original](BENCHMARK.md#defer-chu48-bm25-wand-exact-topk-001) and [expanded](BENCHMARK.md#defer-chu48-bm25-wand-expanded-aa-001) rejection records. | Closed at the existing owner. Do not retry either closed schedule unchanged; only reconsider with a materially different preregistered method or controlled runtime. |
| FTS-002 | [Tantivy orders intersection scorers by estimated cost](https://docs.rs/crate/tantivy/latest/source/CHANGELOG.md) so selective lists lead. | `TokenPostingsIndex.MatchAllInto` already seeds from the term posting with the smallest `Count()`. | Implemented for candidate-row selection. FTS-058 concerns Boolean scorer-construction order, a distinct stage with no local scorer owner; do not count it as a second posting-seed optimization. |
| FTS-003 | Tantivy uses a dense-bitset intersection path for counting matches. | Hatrie stores per-term membership in `RoaringBitmap`; no separate measured dense-count path was found. The related TR-026 `BitmapIndex.Intersect` experiment has a different typed-index owner: its parity passed, but the unchanged-source ten-pair A/A closed on unstable controls before candidate timing. This is not FTS count evidence; see the [TR-026 record](BENCHMARK.md#tr-026-dense-intersection-aa-closure). | Conditional screen only after a real caller workload shows bitmap intersection/counting is hot and exact cardinality behavior is measured. Do not replay the separate TR-026 schedule unchanged; no FTS candidate is selected. |
| FTS-004 | Tantivy's range doc set can seek past non-overlapping ranges during intersection. | `TokenPostingsIndex` has no range-query or range-doc-set API. | No direct owner. Do not add range semantics as an optimization. |
| FTS-005 | Tantivy uses k-ary search within posting blocks and avoids allocation in intersection seek. | Hatrie owns `RoaringBitmap` in `hat/hatDataStructure/roaring.go`; sparse containers already use `roaringLowerBound`, and dense containers use bitsets. There is no FTS-level block-seek API. The separate bounded-scratch `MatchAllInto` experiment is recorded under the [unstable A/A](BENCHMARK.md#experiment-chu13-matchall-stack-scratch-001) and [changed-method preregistration](BENCHMARK.md#retry-chu13-matchall-stack-scratch-long-window-001). | Deduplicate lower-bound lookup with the existing Roaring path. Do not repeat the failed eight-pair schedule; the changed scratch method still requires a fresh eligible host sample and stable controls. |
| FTS-006 | Tantivy recognizes saturated postings and substitutes an all-document scorer for boolean queries. | Hatrie uses bitmap membership rather than scorer objects; no caller-level saturated-posting bottleneck is recorded. | No direct scorer owner. Consider only if a measured Hatrie workload shows repeated full-cardinality postings are costly. |
| FTS-007 | Tantivy avoids materializing a union when evaluating multiple excluded document sets. | `TokenPostingsIndex` exposes `MatchAll` and `MatchAny`, but no excluded-postings query. | No direct owner; do not add a new query contract under this optimization goal. |
| FTS-008 | Tantivy can construct an expensive phrase scorer only after an intersection finds a candidate document. | `materializedTextIndex.matchingRows` seeds from the shortest token posting, checks other token postings, and evaluates positions only for survivors in [text_index.go](hat/hatSchema/text_index.go). The exact SQL API is covered by parity tests; the recorded 20,000-row benchmark is synthetic and no non-test application caller was found. | Already structurally present. Keep phrase parity and source order; do not retry the same-owner cursor calibration unchanged after its unstable controls. |
| FTS-009 | Tantivy compiles regex phrase expressions once per query. | Hatrie has no regex phrase-query API or FTS regex scorer. The separate `CH-051` SQL path already compiles literal regex programs once per bound expression. | No FTS owner. Deduplicate the compile-once mechanism with `CH-051`; do not add regex phrase semantics under this optimization goal. |
| FTS-010 | Tantivy 0.27's `warm_postings_automaton_with_bitset` warms an automaton's postings and emits matching documents in one pass (PR #3157; [changelog](https://github.com/quickwit-oss/tantivy/blob/main/CHANGELOG.md)). | `TT-024` has a sorted token-key sidecar for `CONTAINS_PREFIX`, but no automaton query surface or automaton postings owner. | No direct automaton owner. The adjacent test-only prefix-streaming calibration closed at the unchanged-source stability gate before candidate timing; it is not automaton evidence. Do not retry that calibration unchanged. Reconsider only for a current automaton caller with exact match/order parity and a representative workload. |
| FTS-011 | Tantivy builds a document bitset for existence queries across multiple dynamic JSON columns instead of probing every document against every column ([PR #2694](https://github.com/quickwit-oss/tantivy/pull/2694)); its [current changelog](https://github.com/quickwit-oss/tantivy/blob/main/CHANGELOG.md) also lists a sparse-fast-field `ExistsQuery` optimization (#3052). | Hatrie's `ColumnarMapColumn` supports `JSON_EXISTS` through `executeSQLColumnarMapScan`. A disjunction of top-level paths currently evaluates each branch per row, with a binary search through that row's sorted keys per path. Existing CH-048 validity-bit kernels cover typed `IS NULL`; the CH-030 benchmark does not measure multi-path `JSON_EXISTS`. The sparse-fast-field item is adjacent to that typed validity-mask owner, not a second dynamic-map candidate. | The test-only row-local scan remains unimplemented. FTS-011 v5 closed before timing when same-source fixed-work resource arms differed by 24 bytes and one allocation across four queries; v6's consumed one-shot closed at the inner runnable-count gate before fixture setup. Neither produced candidate timing or a production edit. Keep nested/mixed-predicate fallbacks and #3052 deduplicated with CH-048; do not retry v5 or v6 unchanged. Reopen only with a materially revised preregistered method and a fresh eligible host gate. Tantivy's measurements are not Hatrie results. |
| FTS-012 | Tantivy batches bit unpacking for column access. | Hatrie has packed decimal comparison kernels and typed column predicate masks, but its FTS postings do not decode bit-packed fast fields. | No direct owner. Do not add a bit-unpack path without a current FTS column representation and measured decode cost. |
| FTS-013 | Tantivy adds NEON and SVE vector filters for ARM. | CH-048 has generic typed column kernels and CH-U15 has portable word-parallel decimal kernels; neither is an architecture-specific FTS filter. | No ARM FTS workload or local NEON/SVE measurement. Require ARM parity and representative profiles before considering an architecture path. |
| FTS-014 | Tantivy speeds rank operations in sparse optional-column blocks. | Hatrie has a generic sparse primary-key anchor index, but no optional-column fast-field rank operation. | No direct FTS owner. Keep T-U54 primary-key range scanning as a separate, caller-unqualified capability. |
| FTS-015 | Tantivy optimizes ranges over multi-valued fast fields. | Hatrie supports exact SQL array membership and typed tuple multikey lookup, but no range query over multi-valued fast fields. | Existing membership is a different contract. Do not add range semantics under the behavior-preserving optimization goal. |
| FTS-016 | Tantivy advances automaton/range streamers without loading unused keys. | Hatrie has no SSTable streamer or automaton/range FTS iterator. Its opt-in `CONTAINS_PREFIX` path binary-searches a sorted token-key sidecar and reads postings only for matching prefixes; that is an adjacent token-prefix path. See the [prefix benchmark](BENCHMARK.md#tt-024-sql-text-token-prefix-lookup). | No direct streamer owner or measured automaton/range caller. The adjacent test-only streaming-matcher calibration closed at unstable unchanged-source controls before candidate timing; it does not measure an SSTable streamer ([history](BENCHMARK.md#candidate-tt024-streaming-prefix-scan-001)). |
| FTS-017 | Tantivy avoids copies and unnecessary flushes while writing index segments. | Hatrie has no FTS segment writer. The opt-in positional text index is exported as one bounded deterministic `HTI1` frame; the existing build/marshal/restore measurements cover whole-index work, not segment copies or flushes. See [TT-024 persistence measurements](BENCHMARK.md#tt-024-text-index-persistence). | No segment-level transfer owner or isolated copy/flush candidate. Preserve exact frame bytes and validation; no matching failed attempt was found. |
| FTS-018 | Tantivy uses `Vec` storage for up to 20k terms, count lanes at very low cardinality, omits bucket IDs without sub-aggregations, and uses `select_nth` for top-k term buckets ([current changelog](https://github.com/quickwit-oss/tantivy/blob/main/CHANGELOG.md)). | Hatrie has no term-facet aggregation layer in its FTS index. Adjacent SQL paths already group dictionary values by code; MZ-026's code-keyed `GROUP BY` benchmark is not an FTS term-facet workload. See the [MZ-026 measurement](BENCHMARK.md#mz-026-columnar-dictionary-group-keys). | No direct FTS owner, caller, or benchmark. Keep generic SQL grouping deduplicated under MZ-026; do not claim FTS facet coverage or copy Tantivy's cardinality thresholds without a current caller and matched measurements. |
| FTS-019 | [Lucene postings](https://lucene.apache.org/core/10_3_1/core/org/apache/lucene/index/package-summary.html) expose term-to-document lists, optional frequencies, and positional data. | Hatrie already splits these capabilities across exact `TokenPostingsIndex` membership, opt-in CH-U13 phrase sequences/bigram postings, opt-in CH-U48 term-frequency ranking, and TT-024 positional SQL postings. See [CH-U13](CHU13_PHRASE_POSTINGS.md), [CH-U48](CHU48_RANKED_FULL_TEXT.md), and [TT-024](TT024_POSITIONAL_TEXT_INDEX.md). | Existing capabilities with separate opt-in/default contracts, not a new optimization. Preserve those boundaries; the synthetic phrase and ranked benchmarks are not a caller-level combined-postings workload ([phrase](BENCHMARK.md#tt-024-text-index-persistence), [ranking](BENCHMARK.md#chu48-ranked-full-text)). |
| FTS-020 | Elastic's [`index_phrases`](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/search-speed) stores two-token phrases to accelerate exact phrase queries. | CH-U13 already stores adjacent-token pairs as Roaring candidate postings and verifies full encoded token sequences; TT-024 separately uses positional postings. CH-U13 reports the retained bigram payload in [its design and measurements](CHU13_PHRASE_POSTINGS.md). | The bigram index already exists opt-in. A test-only two-token direct-emit shortcut passed parity but closed before candidate timing after all six unchanged-source A/A workloads exceeded the 5% spread gate; production stayed unchanged. Do not retry that schedule unchanged ([failure record](BENCHMARK.md#candidate-chu13-two-token-posting-fastpath-001)). |
| FTS-021 | Elastic's [`index_prefixes`](https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/index-prefixes) adds a prefix index for a bounded prefix range. | `TokenPostingsIndex` remains exact-token only, but the opt-in SQL `CONTAINS_PREFIX` path already has a sorted token-key sidecar. A test-only direct-posting shortcut passed parity; its unchanged-source A/A schedules closed before candidate timing. See the [indexed-prefix baseline](BENCHMARK.md#tt-024-sql-text-token-prefix-lookup) and [failure records](BENCHMARK.md#tt024-prefix-single-posting-aa-closed). | Keep the existing SQL prefix owner; do not add a duplicate index or retry either closed schedule unchanged. Reopen the direct-posting shortcut only with a materially different stable measurement method and a current caller workload. |
| FTS-022 | [Elastic index sorting](https://www.elastic.co/docs/reference/elasticsearch/index-settings/sorting-conjunctions) clusters low-cardinality filter values to skip ranges during conjunctions. | TT-024 returns row IDs in source order; physically reordering text rows would require a permutation-aware index and update path. | Preserve source order. A physical sort needs exact ordering compatibility, update-cost accounting, and a measured current workload before selection. |
| FTS-023 | Elastic [`copy_to`](https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/copy-to) consolidates fields so a query searches one combined field. | Hatrie indexes explicitly selected fields; combining them can create cross-field phrase matches and alter ranking or result membership. | Excluded from behavior-preserving optimization unless field-boundary semantics are retained and proven identical. |
| FTS-024 | Elastic [constant-keyword filters](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/search-speed) can skip shards that cannot match. | Hatrie already has opt-in generic remote shard pruning through `CH-035`; adapters can prove exclusion from safe partition predicates, but there is no built-in FTS constant-keyword field. See the [CH-035 benchmark](BENCHMARK.md#ch-035-remote-shard-pruning). | Reuse the existing safe shard-pruner contract when its caller has valid partition metadata. Do not add a duplicate FTS shard phase; preserve fail-safe fan-out when metadata is unavailable. |
| FTS-025 | Elastic [`preference`](https://www.elastic.co/docs/reference/elasticsearch/rest-apis/search-shard-routing) can route repeated searches to the same shard copy to improve cache reuse. | `ReadReplicaPolicy.PreferredRegions` prefers a locality match only after consistency filtering, but `SelectReadReplica` has no non-test caller; `hatSql.ReadReplicaSet` uses round-robin selection and has no warm-cache affinity. The selector benchmark measures selection cost, not end-to-end cache latency. | Count the region selector as partial overlap. Keep routing unchanged without a current caller and a consistency-preserving end-to-end cache workload; do not infer cache gains from selector timings. |
| FTS-026 | [Typesense enables prefix search by default and makes infix search explicit](https://typesense.org/docs/guide/faqs.html); infix has additional CPU and memory cost. | Standalone `TokenPostingsIndex` has no default prefix/infix mode; the opt-in SQL `CONTAINS_PREFIX` sidecar is a separate explicit path (see FTS-021). | Do not make prefix matching default or add infix semantics under an optimization goal. Preserve the existing explicit query modes; the separate direct-posting prefix shortcut is closed at unstable A/A. |
| FTS-027 | [Typesense token separators](https://typesense.org/docs/guide/tips-for-searching-common-types-of-data.html) can split structured identifiers instead of enabling infix matching. | Existing token boundaries are embedded in FTS and SQL tokenizers; there is no per-field separator setting. | Separator changes alter token IDs, phrase positions, and search results across existing APIs; excluded absent an explicit contract and compatibility plan. |
| FTS-028 | [Meilisearch trims searchable attributes and recommends configuring index settings before ingestion](https://www.meilisearch.com/blog/best-practices-for-faster-indexing). | `MaterializedSource.BuildTextIndex(field)` already builds only the explicitly requested field and leaves indexing disabled by default. | Field selection is already opt-in. A global searchable-field setting would change which queries match and is not an internal optimization. |
| FTS-029 | Meilisearch batches document ingestion to amortize indexing work and task overhead. | TT-024's `BuildTextIndex` snapshots rows and constructs a field index in one pass; later inserts/upserts maintain it incrementally. No non-test `BuildTextIndex` caller or caller-level write-batch bottleneck was found. The 20k-row build benchmark measures a full build, not batch-vs-sequential updates ([benchmark](BENCHMARK.md#tt-024-text-index-persistence)). | Keep the existing bulk build. Do not add an FTS batch mutation API without a current write-heavy caller and sequential-equivalence measurements; the unrelated async flush rejection is not an FTS result ([C201](BENCHMARK.md#c201-rejected-adaptive-asynchronous-batch-flush)). |
| FTS-030 | [Elasticsearch's node query cache](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/node-query-cache-settings) caches frequently reused filter-context results per segment with bounded LRU eviction; [Lucene's `LRUQueryCache`](https://lucene.apache.org/core/9_12_2/core/org/apache/lucene/search/LRUQueryCache.html) exposes hit, miss, and eviction accounting. | `SQLQueryConditionCache` already stores bounded row-position matches for versioned columnar predicates, but it is source-version scoped rather than segment scoped and is opt-in through query options. `TestSQLQueryConditionCacheReusesVersionedSelection`, version-change, unversioned/drifting-source, and capacity tests cover exact rows and invalidation. The synthetic 20,000-row selective-filter benchmark reports 355.27 us uncached, 11.21 us warm (31.69x), and 441.37 us cold (0.80x); no non-test constructor caller was found. See [C207](C207_QUERY_CONDITION_CACHE.md) and [benchmark](BENCHMARK.md#versioned-columnar-condition-cache). | Deduplicate under Engine `CH-013` and Round 2 `C207`; the existing cache is not per-segment. Do not add another cache without an immutable segment owner and a measured repeated-query caller workload. |
| FTS-031 | Tantivy [deduplicates duplicate clauses in the parsed query AST](https://github.com/quickwit-oss/tantivy/pull/2698); for example, repeated terms in a set-style query collapse before execution. | `tokenPostingsTokens` lowercases, sorts, and deduplicates tokens before `MatchAllInto` and `MatchAnyInto` look up postings. `MatchPhrase` uses ordered tokens and must retain repeats. A focused regression test covers repeated normalized terms and append-to-destination behavior. | Already implemented for set-style postings. No parser-level AST or non-test FTS caller exists here, and no repeated-term benchmark demonstrates additional work. Preserve ordered phrase semantics; do not add a second query-deduplication layer. |
| FTS-032 | Tantivy fuses terms and histogram aggregation into a specialized collector (source reports 2x faster; [PR #2957](https://github.com/quickwit-oss/tantivy/pull/2957), [PR #3018](https://github.com/quickwit-oss/tantivy/pull/3018)). | Hatrie has no FTS terms or histogram collector. `TypedTable.Histogram` is a separate typed-table API and does not share a terms collector. | No joint FTS owner, caller, benchmark, or failed attempt. Keep the existing APIs separate; do not add facet or histogram query semantics under this optimization screen. |
| FTS-033 | Tantivy prunes terms buckets after segment collection when buckets are ordered by a sub-aggregation ([PR #2916](https://github.com/quickwit-oss/tantivy/pull/2916)). | Hatrie has no nested term-facet or per-segment FTS aggregation layer. Its SQL grouped paths do not expose Tantivy-style nested bucket ordering. | No direct owner or representative workload. Do not add nested aggregation behavior as an optimization. |
| FTS-034 | Tantivy reduces aggregation-result merge cost across many segments, including multi-terms, composite, and range results (source reports up to 50x; [PR #3040](https://github.com/quickwit-oss/tantivy/pull/3040), [PR #3114](https://github.com/quickwit-oss/tantivy/pull/3114)). | Hatrie's columnar SQL grouping can merge worker-local group states, but it has no segment-level FTS aggregation results. The existing [MZ-026 measurement](BENCHMARK.md#mz-026-columnar-dictionary-group-keys) compares code-keyed grouping with a row executor, not partial-result merge cost. | Partial SQL mechanism overlap only. No matched high-fan-out merge workload or FTS owner; do not infer a local speedup from Tantivy's result. |
| FTS-035 | Tantivy speeds cardinality aggregation with term-ordinal bitsets and a per-segment coupon cache for nested cardinality (source reports up to 13x; [PR #2922](https://github.com/quickwit-oss/tantivy/pull/2922), [PR #2889](https://github.com/quickwit-oss/tantivy/pull/2889), [PR #2893](https://github.com/quickwit-oss/tantivy/pull/2893), [PR #3120](https://github.com/quickwit-oss/tantivy/pull/3120)). | Hatrie provides `HyperLogLog` sketches, but its FTS postings do not expose Tantivy term ordinals or nested per-segment cardinality collectors. | No direct FTS owner or matched benchmark. Keep the existing cardinality contract and sketch behavior; do not add segment caches without a current caller and exact/error-bound tests. |
| FTS-036 | Tantivy's [current changelog](https://github.com/quickwit-oss/tantivy/blob/main/CHANGELOG.md) reports up to 2.5x faster sum/avg/min/max/count/stats aggregation with accumulator lanes ([PR #3180](https://github.com/quickwit-oss/tantivy/pull/3180)). | Hatrie's SQL has scalar per-row `sqlOrderedAggregate` and `sqlColumnarNumericAggregate` updates, separate from FTS term/facet collectors. MZ-026 and M052q/M052x/M052ad compare grouping or native execution with other paths; none isolates lane updates. | No FTS metric caller, lane-specific benchmark, or lane trial exists. The older SQL6 per-row physical-probe attempt was rejected after fallback-control regressions of 5.38%–22.52%; execution-level COUNT selection was held after a 26.96% small-query regression and a dictionary-SUM oracle failure; filtered COUNT stayed unadopted pending fallback controls. These are different mechanisms, not lane failures; do not retry unchanged. Any distinct SQL proposal must preserve SUM/AVG reduction-order results, NULL/missing behavior, COUNT, MIN/MAX, and errors, then pass exact parity and matched current-path performance gates. No candidate is ready. See [benchmark history](BENCHMARK.md). |
| FTS-037 | Tantivy reduces nested high-cardinality aggregation overhead with one collector per request and uses `PagedTermMap` for medium-cardinality terms ([PR #2715](https://github.com/quickwit-oss/tantivy/pull/2715), [PR #2759](https://github.com/quickwit-oss/tantivy/pull/2759)). | Hatrie has no nested term-bucket collector or paged term map. Its grouped SQL paths are separate and retain their current row/code grouping semantics. | No direct FTS owner or measured caller. Do not add a second generic aggregation map from this analogy alone. |
| FTS-038 | Tantivy avoids quadratic nested-aggregation memory-accounting work by inspecting only the current parent bucket ([current changelog](https://github.com/quickwit-oss/tantivy/blob/main/CHANGELOG.md)). | Hatrie has bounded SQL group controls, but no nested term-aggregation parent-bucket accounting path. | No direct owner, matching test, benchmark, or failed attempt. Keep the bound controls unchanged; revisit only if a nested aggregation owner exists and profiling identifies this cost. |
| FTS-039 | Tantivy's open [PR #3224](https://github.com/quickwit-oss/tantivy/pull/3224) proposes choosing Boolean union strategies from estimated match density. The PR is an unmerged proposal, not a measured release result. | Hatrie's current owner is `TokenPostingsIndex.MatchAnyInto`: it inserts each matching posting into a temporary `RoaringBitmap`, then appends ascending unique row IDs. `BenchmarkCH025TokenPostings/match_any` currently covers a synthetic two-token query only, and no non-test in-repository caller was found. | A separate density-gated append/sort/deduplicate candidate is preregistered in [BENCHMARK.md](BENCHMARK.md#candidate-ch025-matchany-sparse-density-append-sort-001). It is distinct from the closed exact-two pairwise emitter and requires exact result/destination-prefix parity, stable thread-CPU A/A controls, and a measured sparse win with a neutral dense control before production changes. |
| FTS-040 | [Lucene's numeric point-range optimization](https://lucene.apache.org/core/10_3_1/changes/Changes.html) computes the non-matching side and complements it when most documents match. | Engine `CH-048` already owns direct typed numeric predicates, but `NOT BETWEEN` currently uses a row-source fallback. The test-only complement candidate's first harness admitted a NaN and selected an incompatible packed-only resolver; corrected exact parity later passed, but the unchanged-source A/A exceeded the 1.05x stability limit in all four selectivity workloads. No production change occurred. See the [closed candidate record](BENCHMARK.md#candidate-ch048-numeric-not-between-direct-predicate-001). | Adjacent numeric SQL mechanism, not a current FTS owner. Preserve `sqlCompare` NaN, NULL, endpoint, ordering, and fallback semantics. Do not retry the original complement schedule unchanged; any future method must first account for the dirty `query.go` state and independently satisfy parity and stable controls. |
| FTS-041 | Lucene [lazily iterates possible query-graph paths](https://lucene.apache.org/core/10_3_1/changes/Changes.html) instead of eagerly materializing every path. | Hatrie's tokenizer and `TokenPostingsIndex` use flat normalized terms; current SQL text predicates have no synonym/query-graph expansion owner. No matching test, benchmark, caller, or prior attempt was found. | No transferable local owner. Do not add synonym graph semantics as an optimization; reconsider only if a current owner and unchanged result/order contract exist. |
| FTS-042 | Meilisearch's [ranking score threshold](https://github.com/meilisearch/MeiliSearch/releases) stops scanning after the first result below a configured score; v1.55 describes this as a performance improvement but warns result ordering may change ([release notes](https://www.meilisearch.com/docs/changelog/v1.55)). | `CH-U48` owns exact ranked top-K retrieval and deterministic result order; there is no threshold option or caller. A score threshold changes result membership and may change ordering. No local threshold attempt or benchmark exists. The separate CH-U48 WAND calibration closures test top-K block pruning, not a score-threshold early exit. | Excluded from the current behavior-preserving optimization scope. Do not add a threshold or treat it as top-K pruning without a separately requested behavior contract. |

| FTS-043 | Elasticsearch recommends sequential deep pagination with search_after and point-in-time snapshots, avoiding from/size work that grows with earlier pages. | Hatrie already has direct and partitioned SQL keyset pages. Optional AsOfFrontier binds them to an immutable source view; authenticated cursor tokens are also implemented. The saved 100,000-row page-900 comparison measured 840x lower median time, 832x lower heap, and 540x fewer allocations than offset pagination. No pagination-specific failed attempt was found; the closed TT-024 posting-lookup cursor has a different owner. | Existing overlap. Do not add a second FTS cursor contract or change default pagination; keep the existing keyset and snapshot semantics. Source: https://www.elastic.co/docs/reference/elasticsearch/rest-apis/paginate-search-results |
| FTS-044 | Elastic's best_compression index codec uses a smaller on-disk index to improve page-cache residency for a disk-bound search workload. Elastic reports about 25% smaller indexes and about 50% lower query service time on its own 500-million-document workload. | TT-024 maintains compact sorted postings and can marshal or restore deterministic HTI1 frames through a caller-owned catalog. Hatrie has no segment-backed search reader, page-cache-aware FTS path, or matched disk-bound query benchmark. Existing wire and columnar compression have different owners. No FTS-044-specific failed attempt was found. | Parked: no matching disk-backed search owner or local I/O evidence. Reconsider only after an existing persistent FTS reader is shown to be I/O-bound; do not transfer Elastic's result as a Hatrie measurement. Source: https://www.elastic.co/search-labs/blog/improve-elasticsearch-performance-best-compression |
| FTS-045 | Elastic's Swiss-style hash tables for its SQL analytics language use compact control-byte fingerprints and SIMD-friendly group probing; Elastic reports 2–3x faster build and iteration for uniform high-cardinality groups in its workload. | Hatrie's SQL grouping paths have hash-backed group state, but MZ-026's current code-keyed vector benchmark uses 64 values and does not measure this probe strategy. The existing 2,048-distinct-group dictionary-encoding benchmark made Apply 1.25x slower. TypedTableAggregate supports retractions and deletes zero-count groups, while Elastic's table never deletes entries. No Swiss-table-specific attempt or failure was found. | Conditional SQL candidate, not an FTS postings optimization. Keep it parked until a current high-cardinality one-pass group path is isolated and a separate parity and stable-control plan covers ordering, NULL/collation, collisions, and removal semantics. Do not retry MZ-026 automatic dictionary selection unchanged; CP3196 found no non-test caller or general CPU win. Source: https://www.elastic.co/search-labs/blog/esql-swiss-hash-stats |
| FTS-046 | Typesense v30.2 batches index removals while preserving per-document cascaded effects; Meilisearch v1.45 batches filter-based deletions mixed with document additions and still recommends ID deletes for the fastest delete path. | Hatrie already has `INTERNALBATCH` deletes and snapshot reconciliation in 1,024-key pages, but those are cache/snapshot operations rather than an FTS segment lifecycle. Existing delete tests and `BenchmarkInternalReplicationDeleteBatchApply` do not compare sequential and batched FTS delete-by-query or cascading-index work. | Existing core batching overlap; no FTS delete/cascade owner or caller. A prior fused scalar-batch delete attempt improved hit pairs 1.021x–1.024x but made missing-delete batches up to 1.096x slower and repeated reads up to 1.116x slower, so it was rolled back. Do not retry that implementation unchanged. Reopen only with a current caller, exact per-document/cascade parity, and stable mixed-index-load controls. Sources: https://typesense.org/docs/api/ and https://www.meilisearch.com/docs/changelog/v1.45 |
| FTS-047 | Typesense v30.2 reports lower search lock contention and improved concurrency/memory efficiency, but does not describe the internal algorithm. | `HatTrie.mu` and `MaterializedSource.mu` are read/write lock owners, but no FTS read/write contention profile or matched search workload was found. The current FTS map has no non-test query caller for a lock-specific candidate. | No transferable algorithm or measured Hatrie bottleneck. Keep synchronization unchanged until profiling isolates a current search path and stable same-source controls plus exact result parity are available. The broader RPD-020 lock-avoidance analogy and its failed shared-lock bitmap trial are separate evidence; do not retry that trial unchanged. Source: https://typesense.org/docs/api/ |
| FTS-048 | Lucene 10.6 writes set-only NUMERIC or BINARY DocValues changes into sparse delta overlays layered over the base column at read time, avoiding whole-column rewrites; the feature is opt-in. | `MaterializedSource` has an in-memory row-based positional text index, not segment-backed numeric/binary DocValues. TT-024's local token-posting delta prototype is a different structure and update contract. Its parity passed, but the 524K unchanged-source A/A closed on unstable controls before candidate timing and the newer thread-CPU schedule deferred before setup ([benchmark history](BENCHMARK.md)). | No matching Hatrie owner. Do not transfer Lucene's source result to Hatrie or reopen TT-024 from this analogy; reconsider only with a current persistent-column update owner and exact parity plus stable same-source controls. Source: https://lucene.apache.org/core/10_6_0/changes/Changes.html |
| FTS-049 | Lucene 10.6 adds an ASCII-only fast path to `CharacterUtils.toLowerCase`, avoiding per-character code-point conversion; Lucene reports 2.16x throughput on its English-text workload. | `TextTokenPositions` calls `strings.ToLower` before Unicode letter/number tokenization. The active Go standard library already detects ASCII strings and has a byte-oriented lowercase path, so Hatrie inherits an ASCII fast path. No Hatrie benchmark isolates this helper, and no non-test `BuildTextIndex` caller was found. A separate SQL ASCII single-token scan calibration stopped at its sibling-load gate before candidate timing; it does not measure this function. | Existing dependency overlap; no second lowercase implementation or local speedup claim. Any new scanner needs exact Unicode, malformed-UTF-8, boundary, and ordering parity plus a dedicated stable benchmark. Source: https://lucene.apache.org/core/10_6_0/changes/Changes.html |

| FTS-050 | Tantivy 0.27's `ConstScoreQuery` skips scoring the wrapped query when only its match result is needed. | Ranked text retrieval is owned by `TokenPostingsIndex.MatchRankedInto`; unranked posting membership paths do not compute scores. No Hatrie query wraps a scorer for membership-only use. The distinct CH-U48/WAND prototype targets top-K pruning and remains closed before candidate timing on unstable controls. | No current constant-score owner. Do not add a scoring mode or alter ranked output contracts from this source pattern; reconsider only if a measured caller computes scores it discards. See the [Tantivy changelog](https://github.com/quickwit-oss/tantivy/blob/main/CHANGELOG.md). |
| FTS-051 | Lucene 10.6.1 reduces Hunspell dictionary-load allocations and makes input-cleaning and word-case checks cheaper. | Hatrie has no Hunspell analyzer, stemming pipeline, or spell-check dictionary loader. `hatDictionary` is a bounded cache for caller-provided dimension values, not a lexical dictionary; `TextTokenPositions` tokenizes Unicode text without morphology. No matching local benchmark or failed attempt was found. | No transferable current owner. Keep this as a screened source pattern; do not add a dictionary-loading path or claim a local performance gain. See the [Lucene 10.6.1 release highlights](https://lucene.apache.org/core/corenews.html) and [change log](https://lucene.apache.org/core/10_6_1/changes/Changes.html). |
| FTS-052 | Tantivy 0.27 exposes postings `rank()` to count document IDs below a target using the block skip list, without scanning earlier postings. | Hatrie's `RoaringBitmap` postings support membership and cardinality but have no rank/select API; no current text-postings caller requests an ordinal count below a row ID. FTS-014 concerns rank in sparse optional-column blocks, and FTS-005 concerns intersection seek, so both are adjacent structures. No local rank workload, benchmark, or failed attempt was found. | No current posting-rank owner or caller. Keep parked until an existing path needs rank and a matched scan-versus-index workload plus exact boundary parity can be measured. Do not add an unused public API. See the [Tantivy changelog](https://github.com/quickwit-oss/tantivy/blob/main/CHANGELOG.md). |
| FTS-053 | Tantivy 0.27 adds experimental `jitexpr` compilation for calculated expressions, including predicates over fast fields and computed aggregation values. | `CompiledSQLQuery` caches an immutable parsed SQL template, while `evalSQLExpr` and `evalSQLExprBatch` still evaluate the expression tree. Hatrie already has narrower typed predicate kernels, prepared regex and `IN` programs, and native dataflow plans; none is general machine-code JIT. No local JIT-vs-evaluator benchmark or current caller workload isolates this path. | Screened and parked: Round 2 C213 explicitly keeps machine-code JIT out of scope. Tantivy's changelog gives no local-transferable speed measurement. Do not add a JIT runtime or dependency under this checkpoint. Reconsider only after scope approval, a named hot expression workload, exact NULL/type/error/UDF parity, and stable same-source controls. C214's Wasm UDF and T-U04's Lua/runtime function work are adjacent, not equivalent owners. Source: https://docs.rs/crate/tantivy/0.27.0/source/CHANGELOG.md |
| FTS-054 | OpenSearch doc-value skip indexes keep hierarchical min/max ranges per document interval. During date-histogram collection, they skip intervals outside a bucket, bulk-count filtered matches when all values fall in one bucket, and fall back to per-document work across bucket boundaries. | Hatrie's `ColumnarNumericSegments` already skips disjoint segments for numeric predicates, and SQL supports grouped aggregates and `WITH FILL`; there is no aggregate-side block index or filtered-row popcount path. `TypedTable.Histogram()` is an independent snapshot API with no current SQL executor caller. CH-U11 recommends JSON-path equality skip indexes, and Backlog CH-24 measures predicate-pruning usefulness; neither owns bucket collection. | Conditional aggregate-side candidate, not a measured Hatrie result. OpenSearch reports 28x p90 for a pure date histogram and 40% lower p90 for histogram plus metrics on its `http_logs` workload; those figures do not transfer to Hatrie. The prior range-histogram planner regression (+59.3% broad, +17.0% selective latency) is a distinct method and remains closed. Reconsider only for an existing grouped time-bucket workload, with exact filtered membership, NULL, ordering, and mixed-metric parity plus stable same-source controls. Source: https://opensearch.org/blog/beyond-filter-rewrite-how-doc-value-skip-indexes-accelerate-aggregations-in-opensearch/ |
| FTS-055 | Vespa fast-search map fields index a single encoded key/value pair as one searchable value, avoiding per-document key/value subexpression intersections for supported map equality and numeric-range queries. | Hatrie's `ColumnarMapColumn` stores sorted per-row keys and values; `Lookup` binary-searches a row. The existing `SQLJSONPathSkipIndex` is a per-path segment Bloom filter and exact-checks candidate rows, so it is related but not a row-level composite pair posting. No local composite map-pair index was found. | Conditional internal index-sidecar candidate only for a measured current JSON map query. Preserve existing SQL syntax and exact fallback for unsupported or unindexed shapes. Vespa describes over 100x improvement in its Graviton 4 experiment but omits directly comparable Hatrie workload data. FTS-011's multi-path `JSON_EXISTS` row-local scan is a different method: v5 closed on unstable resource controls and v6 deferred at the host gate before timing. Do not retry either unchanged. Reconsider an index-sidecar candidate only with exact missing/null/key/value/update parity, bounded memory accounting, and stable same-source comparison against both the current path skip index and full scan. Source: https://blog.vespa.ai/fast-map-search/ |
| FTS-056 | Tantivy's proposed PlainStr/PlainBytes fast-field codec stores string or byte values in bounded blocks, with block-local dictionaries, bitpacked codes and offsets, and lazy reads of a selected block. The cited PR establishes storage groundwork; its writer was not yet emitting these columns. | Hatrie's `LowCardinalityStringColumn` and `ColumnarBatch` use whole-column dictionary layouts, not block-backed FTS fast fields. CH-051's 20,000-unique-value build measured raw strings at 0.196 ms versus dictionary at 1.888 ms (9.65x slower); retained sizes were 560 KB and 600 KB, and dictionary construction used 6.8x more bytes/op. C216's generic dictionary reads were about 1.8x slower. No block-backed text fast-field owner or repeated-within-block caller workload was found. | Conditional/parked only as a distinct block-local codec. Do not retry whole-column dictionary encoding on high-cardinality unique input or change a global layout. Reconsider only for an existing column-backed FTS fast-field caller, with exact null/Unicode/order/update and serialization parity, bounded retained-memory accounting, random/range-read coverage, and stable same-source controls. Source: https://github.com/quickwit-oss/tantivy/pull/3179 |
| FTS-057 | Tantivy 0.27 can generate tie-breaker fast fields whose values are consecutive within each segment, start at a random offset, and survive segment merges ([changelog](https://github.com/quickwit-oss/tantivy/blob/main/CHANGELOG.md)). | Hatrie's `TokenPostingsIndex.MatchRankedInto` orders by descending score and then ascending row ID; it has no segment-backed fast-field sort owner. FTS-022's filter-oriented physical index sorting is adjacent but has a different purpose. | Excluded from this behavior-preserving goal: using the generated field as a ranking tie-breaker would change the existing row-ID order, and the source changelog gives no transferable Hatrie workload measurement. No local tie-breaker implementation attempt was found. The closed WAND calibrations are a separate pruning method and must stay closed. |
| FTS-058 | Tantivy issue [#3195](https://github.com/quickwit-oss/tantivy/issues/3195) proposes building required BooleanQuery clauses in estimated refutation-cost order so a selective exact term can reject a segment before an expensive regex/automaton scorer is built. Its 200-segment, 1M-document report varies from about 860 ms to 0.011 ms by clause order; these are Tantivy issue measurements, not Hatrie results. | `TokenPostingsIndex.MatchAllInto` already selects the smallest-`Count()` Roaring posting as the candidate seed (FTS-002). Hatrie has no BooleanQuery weight/scorer construction or regex/automaton FTS clauses, so there is no equivalent expensive construction stage. No non-test FTS caller or matched clause-construction workload was found. | Adjacent to, but distinct from, FTS-002's row-candidate seed ordering. The CH-U13 `MatchAllInto` stack-scratch attempt passed parity but its unchanged-source A/A closed before candidate timing at 26.98% current-arm, 37.12% frozen-arm, and 34.42% paired-ratio spread; it tests scratch allocation, not clause ordering. No Hatrie refutation-cost attempt exists. Keep this source idea parked with no implementation candidate; do not retry the CH-U13 method unchanged. Revisit only if a current caller has mixed-cost FTS clauses and exact result/order/error behavior plus stable construction-cost controls can be measured. |
| FTS-059 | Tantivy issue [#3287](https://github.com/quickwit-oss/tantivy/issues/3287) reports that `SegmentPostings::seek` can advance linearly across posting blocks through a single-level skip list, slowing conjunctions with a long filter term. This is an upstream bottleneck report, not a Hatrie measurement or a merged optimization. | Hatrie's `TokenPostingsIndex` stores term postings as `RoaringBitmap`s. `RoaringBitmap.findContainer` binary-searches sorted container keys; sparse containers use `roaringLowerBound`, and dense containers test bits. `MatchAllInto` seeds from the smallest-cardinality posting and probes membership in the others. There is no compressed posting-block cursor or equivalent linear block walk. No non-test FTS caller or matched long-filter conjunction workload was found. | Distinct from FTS-005's within-block search and allocation-free seek detail, but no local block-level seek path exists to optimize. No FTS block-skip attempt was found. The CH-U13 `MatchAllInto` scratch A/A closed before candidate timing at 26.98% current-arm, 37.12% frozen-arm, and 34.42% paired-ratio spread; that is a different allocation method and must not be retried unchanged. Keep parked with no implementation candidate. Reconsider only if a current caller has segmented postings and a long-filter conjunction workload, with test-first exact membership/order/lifecycle parity and stable same-source controls. |
| FTS-060 | Tantivy issue [#3351](https://github.com/quickwit-oss/tantivy/issues/3351) reports that Tantivy 0.27 boxed AND scorers retain a large term buffer per segment. The issue listing supplies no Hatrie result or transferable quantitative measurement. | Hatrie's `TokenPostingsIndex` is an in-memory term-to-Roaring map with no segment-backed `Weight`/`Scorer` or boxed AND scorer. `MatchAllInto` uses per-call token and term-ID slices plus a temporary slice of bitmap values; those are query-call scratch, not a buffer retained per segment. `TestCH025TokenPostingsIndexMemoryReport` reports index resident payload, and `BenchmarkCH025TokenPostings` measures query/build allocations, not scorer-buffer retention. No non-test FTS caller or matched retention profile was found. | Distinct from FTS-058's scorer-construction ordering and FTS-059's cross-block seek. No local per-segment scorer buffer exists to optimize, and no scorer-buffer-specific Hatrie attempt was found. The CH-U13 `MatchAllInto` scratch A/A closed before candidate timing at 26.98% current-arm, 37.12% frozen-arm, and 34.42% paired-ratio spread; it concerns per-call allocation, not retained segment memory, and must not be retried unchanged. Keep parked with no implementation candidate. Reconsider only if a current segmented scorer owner and retained-buffer workload appear, with test-first exact result/order/lifecycle parity and a measured retained-memory profile. |

## Screen result

The first pass added 31 external technique patterns. The 2026-12-14 Tantivy
changelog screen added FTS-032 through FTS-038, bringing the supplementary map
to 38 patterns. The 2026-12-21 screen added the open Boolean-union proposal as
FTS-039; it is a distinct unmeasured multi-posting candidate, not an accepted
Hatrie optimization. The 2026-12-25 screen added FTS-040 through FTS-042:
one adjacent numeric range/complement candidate with a closed unstable A/A,
one query-graph pattern without a local owner, and one score-threshold pattern
that changes result membership. Lucene query-cache admission maps to existing
FTS-030; it adds no row. The map identifies existing behavior, one direct phrase-index
sidecar candidate that still needs caller-level workload evidence, one locally
preregistered posting-scratch experiment with a changed method still gated, the
new multi-posting density proposal with no local measurement, and many ideas
that have no matching owner or would alter query semantics. It
does not select a production change. Reconcile these patterns against the 662
core rows before claiming any unique or eligible total.

The 2026-12-25 current-source screen adds FTS-043 through FTS-045. Keyset
pagination is already implemented; block compression has no disk-backed FTS
owner; Swiss-style group probing is conditional SQL work with a distinct
deletion contract and adverse adjacent high-cardinality update evidence.
Tantivy 0.26.1's nested-aggregation accounting fix maps to FTS-038, and its
0.26.2 changelog adds no distinct performance pattern. The Meilisearch
filter-parser advisory reports quadratic memory consumption, but does not
describe a transferable fix algorithm; it is recorded as a security signal,
not a new optimization row.

## 2026-12-20 current-source screen

The current documentation check did not add a source row or implementation
candidate:

- Tantivy's [sorted-ordinal lookup change](https://github.com/quickwit-oss/tantivy/blob/main/CHANGELOG.md)
  avoids repeating an SSTable index binary search for ordinals in the same
  block. Hatrie's `TokenPostingsIndex` resolves term strings through a map;
  `LowCardinalityStringColumn.LookupCode` performs one value-to-code binary
  search. Neither has the source's per-ordinal SSTable lookup loop, so there is
  no matching owner to optimize.
- Meilisearch's [v1.58 word-position setting](https://www.meilisearch.com/blog/november-2026-updates)
  skips position work, but also skips the `wordPosition` ranking rule and makes
  `attribute` and `exactness` ranking less precise. That changes search
  behavior and is excluded under this goal.
- Typesense's [v30.0 transliterator pool](https://github.com/typesense/typesense/releases)
  targets Cyrillic and Chinese transliteration. Hatrie's tokenizers split on
  Unicode letters and digits and lowercase tokens; they do not transliterate.
  Adding transliteration would change token matching, so there is no equivalent
  behavior-preserving pooling candidate.

At that checkpoint the 42-row catalog was the source-screen count. These are screened
exclusions and owner mismatches, not additional eligible optimization counts.

## 2026-12-22 FTS-039 candidate preregistration

The current Tantivy PR #3224 still appears as an open proposal in the
[upstream pull-request list](https://github.com/quickwit-oss/tantivy/pulls);
its strategy is not accepted performance evidence. A density-gated
append/sort/deduplicate candidate for `TokenPostingsIndex.MatchAnyInto` is now
preregistered separately from the closed exact-two pairwise emitter. Its
implementation and adoption remain gated by exact parity, stable thread-CPU
controls, sparse-workload gains, and a neutral dense control. No production
code or candidate measurement has run. At that checkpoint the 42-row source
count included the 2026-12-25 screened rows below.

## 2026-12-25 current-source screen

- Lucene's LUCENE-7677/LUCENE-7680 query-cache admission and cheap-filter
  avoidance are the same cache-admission family already mapped under FTS-030
  (`CH-013`/`C207`). The local cache is opt-in, has no non-test constructor
  caller, and its warm/cold synthetic measurements do not establish a caller
  workload. No new FTS row is added; M248's stale-result-sharing failure stays
  separate from the source's admission policy.
- Tantivy changelog optimizations already represented by FTS-001 through
  FTS-039 were checked for duplicates; no distinct current changelog owner was
  added by this pass. Typesense's display-only-field advice is already covered
  by FTS-028, which records explicit selected-field indexing. No runtime
  candidate was selected, and no test or benchmark was run for this catalog
  screen.

## 2026-12-25 CP4152 current-source screen

- Redpanda's current producer guidance confirms that compression operates on
  complete batches and trades producer CPU, bytes, latency, and memory. This
  is already screened as RPD-035; no separate batching mechanism was found.
- Lucene 10.4's larger postings blocks and SIMD bulk scoring/filtering overlap
  FTS-012/013/019. Its experimental columnar batch-index API has no matching
  local writer/collector owner. Tantivy's current main changelog items overlap
  FTS-002 through FTS-008 and FTS-018/032–039; no distinct current-primary
  implementation was selected.
- FTS-046 records Typesense/Meilisearch batched index removal. Hatrie has
  cache-command and snapshot-delete batching, but no equivalent text-index
  cascade owner or matched workload. The fused scalar-batch delete rollback
  remains relevant caution and must not be retried unchanged.
- FTS-047 records Typesense's lock-contention result without a published
  algorithm. Hatrie has lock owners but no profile identifying a current FTS
  search bottleneck. Keep it parked; do not change synchronization based on
  the source result alone.
- Meilisearch's v1.45 settings-indexer improvement has no local mutable FTS
  settings/reindex owner. FTS-028 already covers explicit field selection,
  which is a different mechanism. No production code or tests/benchmarks were
  changed or run for this documentation screen.

## 2026-12-25 CP4153 current-source screen

- Redpanda v26.2 says its batch-cache reclamation path was optimized to avoid
  reactor stalls on the fetch path. The release note publishes no algorithm,
  workload, or measurements. Record this as adjacent support for RPD-011's
  cache-pressure question, not a distinct transferable optimization or reason
  to retry either closed RPD-011 A/A schedule.
- FTS-048 records Lucene 10.6's opt-in sparse numeric/binary DocValues update
  overlays. Hatrie has no segment-backed DocValues owner: `MaterializedSource`
  maintains in-memory text postings, and TT-024's local posting-delta prototype
  is not a DocValues overlay. Preserve its 524K unstable-control closure and
  deferred thread-CPU history; no candidate timing or production change is
  justified by this source analogy.
- FTS-049 records Lucene's ASCII lowercase path. `TextTokenPositions` already
  calls Go's standard-library `strings.ToLower`, which has its own ASCII fast
  path. No local tokenizer benchmark isolates a missing lowering optimization;
  the separate SQL ASCII single-token scan's sibling-load closure is a
  different owner and did not reach candidate timing. Keep Unicode and token
  boundary behavior unchanged.
- The supplementary FTS map now has 49 rows; the five-source total remains
  655 because FTS is supplementary. No implementation, Go test, or benchmark
  was added. Before this screen's documentation edits, the 15-case FTS audit
  passed and the owned-temp inventory was zero. Post-edit validation and
  publication are recorded in `GOAL_PROGRESS.md`.

## 2026-12-25 CP4156 Tantivy calculated-field screen

- Tantivy 0.27's experimental `jitexpr` adds compiled predicates over fast
  fields and calculated aggregation values. Its changelog describes the
  mechanism but gives no performance measurement for a transferable Hatrie
  workload.
- Hatrie's compiled SQL template still evaluates expression trees through
  `evalSQLExpr` and `evalSQLExprBatch`, alongside narrower typed predicates,
  prepared regex and `IN` programs, and native dataflow plans. Round 2 C213
  explicitly keeps machine-code JIT out of scope. Keep FTS-053 parked; do not
  introduce a JIT runtime or dependency from this analogy. T-U04's stored
  function/LuaJIT results are a separate owner and are not JIT-expression
  evidence.
- The supplementary FTS map now has 53 rows; the five-source core total stays
  657. No product code, Go test, or performance benchmark changed or ran.

## 2026-12-25 CP4157 OpenSearch aggregation skip-index screen

- OpenSearch's doc-value skip-index source describes hierarchical min/max
  summaries over document intervals. Aggregation collection skips intervals
  outside a bucket, bulk-counts the filtered document set when an interval is
  contained in one bucket, and falls back to individual work across boundaries.
- Hatrie already has numeric segment min/max pruning for predicates and SQL
  grouped aggregates with `WITH FILL`, but no aggregate-side interval index or
  filtered-row bitmap popcount path. `TypedTable.Histogram()` is a separate
  snapshot API without a current SQL executor caller. CH-U11's JSON-path index
  advisor and Backlog CH-24's pruning telemetry are adjacent, not duplicate owners.
- OpenSearch reports 28x p90 for a pure date histogram and 40% lower p90 for a
  histogram with metrics on its `http_logs` workload. These are source-system results,
  not Hatrie measurements. The earlier range-histogram planner regression is
  a distinct method and remains closed. Keep this candidate conditional on an
  existing grouped time-bucket workload, exact parity, and stable controls.
- No production code or benchmark changed. The FTS catalog now has 54 rows.

## 2026-12-25 CP4158 Vespa fast-search map-field screen

- Vespa documents a generated fast-search map field that indexes an encoded
  key/value pair as one value. Its `mapMatch` path avoids intersecting the
  documents and per-document element positions from separate key and value
  subexpressions. The article reports more than 100x on its Graviton 4 test;
  those source results are not comparable Hatrie measurements.
- Hatrie's `ColumnarMapColumn.Lookup` binary-searches sorted key spans per row.
  `SQLJSONPathSkipIndex` is a per-path, per-segment Bloom summary that narrows
  candidate rows and leaves exact predicate evaluation in place; it is partial
  overlap rather than a direct composite pair index.
- FTS-011's same-field, multi-path `JSON_EXISTS` row-local scan is adjacent but
  uses a different query shape and algorithm. Its v5 A/A closed on resource
  instability and v6 deferred at the fresh host gate before timing. Do not
  retry either unchanged. Keep a new index-sidecar candidate conditional on a
  matched current equality/range workload, exact missing/null/update parity,
  bounded retained-memory accounting, and stable controls.
- Vespa's September 2026 latency-bounded ANN feature changes recall and has no
  Hatrie vector-search owner; separate ranking controls change result order.
  Neither is selected under this behavior-preserving goal.
- No production code or benchmark changed. The supplementary FTS map now has
  55 rows; core source total remains 657 and Redpanda remains 39.

## 2026-12-26 CP4161 Tantivy plain fast-field codec screen

- Tantivy PR #3179 describes an opt-in PlainStr/PlainBytes fast-field layout
  with bounded blocks, block-local dictionaries, bitpacked codes and offsets,
  and lazy selected-block reads. In the cited PR, the storage format was
  groundwork and the writer was not yet producing plain columns.
- Hatrie's `LowCardinalityStringColumn` and `ColumnarBatch` have whole-column
  dictionary layouts, not block-backed FTS fast fields. CH-051's 20,000-unique
  build was 9.65x slower with dictionary encoding (1.888 ms vs. 0.196 ms),
  retained 600 KB vs. 560 KB, and used 6.8x more bytes/op. C216's generic
  dictionary reads were about 1.8x slower. These are related evidence against
  retrying whole-column high-cardinality encoding, not a test of a distinct
  block-local codec; no matching local fast-field owner or caller workload was
  found.
- Keep FTS-056 conditional and parked. No implementation is selected. Require
  a current column-backed FTS fast-field caller, exact null/Unicode/order/update
  and serialization parity, bounded memory accounting, random/range-read
  coverage, and stable same-source controls before considering that distinct
  method. No production code or benchmark changed or ran.
- The supplementary FTS map now has 56 rows. The five-source total is 662
  under the crosswalk's existing counting convention; FTS remains supplementary.

## 2026-12-26 CP4162 Tantivy 0.27 changelog deduplication

- Rechecked the 0.27 performance entries against the existing map. Automaton
  warming is already FTS-010; batched fast-field bit unpacking, multi-valued
  range queries, and automaton/range streamers are FTS-012, FTS-015, and
  FTS-016. The sorted-term-ordinal lookup was screened on 2026-12-20 and has no
  matching local owner. No duplicate rows were added for those mechanisms.
- Added FTS-057 for Tantivy's generated per-segment tie-breaker field. Hatrie's
  ranked postings use score descending and row ID ascending for equal scores.
  Using generated values to break ties would change that order; no local
  segment-backed owner, matched benchmark, or implementation attempt exists.
  FTS-022's physical filter-sorting idea is adjacent but distinct.
- The adjacent TT-024 prefix-streaming calibration closed at unchanged-source
  control instability before candidate timing; it does not test automaton
  warming. WAND and MatchAny density A/A closures concern different methods.
  Keep all three failure boundaries separate and do not retry their schedules
  unchanged. No production code or benchmark changed or ran.
- The supplementary FTS map now has 58 rows. No candidate is implementation
  ready from this Tantivy screen.

Run `make test-fts-product-ideas-audit` for the parser's in-memory regression
cases and `make verify-fts-product-ideas` to check IDs, required scope notes,
source coverage, and local links.
