# Inspiration Catalog Crosswalk

Raw inventory revalidated: 2026-12-12. This is a working, evidence-backed
crosswalk for the optimization goal. Source rows overlap; the gross row sum is
not a count of unique, unimplemented, or eligible optimizations.

## Source inventory

| Source | Rows | Current status evidence | Crosswalk state |
| --- | ---: | --- | --- |
| [Product Idea Gaps](PRODUCT_IDEA_GAPS.md) | 153 | 50 ClickHouse, 50 Materialize, 53 Tarantool | Row-level semantic deduplication remains open. |
| [Engine Ideas](ENGINE_IDEAS.md) | 150 | 50 each for ClickHouse, Materialize, and Tarantool numbered ideas; `CH-014b` is a supplementary status note, not a numbered idea row. | Row-level semantic deduplication remains open. |
| [Inspiration Backlog](INSPIRATION_BACKLOG.md) | 163 | `verify-inspiration-backlog`: 51 ClickHouse, 50 Materialize, 58 numbered Tarantool, four lettered Tarantool variants; no duplicate IDs. Current markers: 160 checked, one unchecked, two deferred. | Its checkboxes record adoption, not unique eligibility across catalogs. |
| [Inspiration Round 2](INSPIRATION_ROUND2.md) | 150 | 100 `[x]`, 49 `[ ]`, one `[-]` among primary ID rows. | Row-level semantic deduplication remains open. |
| [Redpanda Ideas](REDPANDA_IDEAS.md) | 31 | 23 first-pass rows, five November 2026 R2 patterns, and three current-documentation patterns. | Needs exact owner/test/failure mapping and substantial expansion for the broader goal. |

The five source counts total 647 raw rows. They contain duplicate ideas and
different levels of granularity, so no deduplicated open or eligible count is
claimed yet. `INSPIRATION.md` is a separate combined checklist, not another
source catalog: its audit reports 636 checked, 14 unchecked, and seven
deferred entries. `ADOPTED_QUERY_ENGINE_IDEAS.md` records adoption evidence;
it is not added to the source-row total.

The repository has no primary Tantivy idea catalog. The supplementary
[full-text search product map](FTS_PRODUCT_IDEAS.md) records 29 first-pass
patterns from Tantivy, Lucene, Elastic, Typesense, and Meilisearch. Those
patterns overlap the primary catalogs and one another; they are not added to
the core 647 row total and do not change the unknown unique eligible count.
Tantivy's WAND-family top-K pruning is one implementation candidate within
ranked retrieval, not a separate product feature row.

After the Redpanda third pass, the five gross row totals are (153, 150, 163,
150, 31), for 647 source rows. `INSPIRATION.md`, the combined checklist rather
than a sixth source catalog, reports 636 checked, 14 unchecked, and seven
deferred markers. Round 2 remains 100 checked, 49 unchecked, and one deferred;
the Redpanda catalog now has 31 rows. These are source-local counts. The row-level
crosswalk remains incomplete, so no current unique eligible count is claimed;
the historical 847 open-or-unverified figure is not a fresh count.

## Full-text search overlap

| Source rows | Current implementation evidence | Remaining work and deduplication |
| --- | --- | --- |
| Product Idea Gaps `CH-U13` | `TokenPostingsIndex` supports exact contiguous phrase matching. Token Bloom filtering is a separate opt-in path. | Ranked phrase queries remain open. Ranked token-OR retrieval is covered separately by `CH-U48`. |
| Product Idea Gaps `CH-U48` | `NewRankedTokenPostingsIndex` and bounded `MatchRanked` / `MatchRankedInto` implement opt-in BM25-like token-OR ranking. Ordinary token postings remain unchanged and ranking stays disabled by default. See [CH-U48 Ranked Full-Text Search](CHU48_RANKED_FULL_TEXT.md). | Keep phrase ranking distinct from token-OR ranking. WAND pruning is a possible implementation optimization for this path, not a second ranking feature. |
| Inspiration Backlog `CH-25`, `CH-26` | Both are checked. The backlog maps full-text postings and phrase/proximity predicates to the existing opt-in SQL text index. | These overlap the phrase/postings capability in `CH-U13` and `TT-024`; preserve their separate SQL surface and acceptance coverage when deduplicating. |
| Engine Ideas `TT-024` | Partially adopted: positional postings, repeated positions, `HTI1` snapshots, same-field `OR` union, and a sorted token-key sidecar for SQL `CONTAINS_PREFIX` are implemented. See [TT-024 Positional Text Index](TT024_POSITIONAL_TEXT_INDEX.md). | Cross-field and mixed-boolean planner wiring remains open. This is an integration residual within the same phrase/proximity family, not a wholly separate index idea. |
| Tantivy-inspired WAND | The test-only prototype was checked against exhaustive ranked results. Both the original and expanded unchanged-source A/A schedules closed on instability before candidate timing; no production WAND change or performance result exists. | Do not retry either closed schedule unchanged. Reopen only with a materially different preregistered method or controlled runtime and stable controls. See the WAND sections in `BENCHMARK.md`. |

The FTS source patterns and catalog rows are summarized in
[the supplementary product map](FTS_PRODUCT_IDEAS.md); its owner/status
crosswalk includes prior failed and deferred attempts. The original catalog
rows form two capability clusters with distinct residuals:

1. Phrase/proximity indexing and SQL integration: `CH-U13`, `CH-25`,
   `CH-26`, and `TT-024` overlap, while ranked phrase behavior and the
   remaining planner integrations are still separate open requirements.
2. Ranked token-OR retrieval: `CH-U48` is adopted. Tantivy-style WAND is an
   unqualified implementation candidate nested under this cluster.

## FTS primary-catalog deduplication (FTS-001 through FTS-025)

This mapped prefix crosswalks supplementary FTS source ideas against each of
the five primary catalogs. `None` means the catalog has no matching FTS
optimization row; related rows are named with their different owner or
contract. The map records local callers, tests, benchmark scope, and failed
calibrations so a later screen does not reopen a closed attempt unchanged.

| FTS row | Product Idea Gaps | Engine Ideas | Inspiration Backlog | Inspiration Round 2 | Redpanda Ideas | Current owner, caller, tests, benchmark, and failed attempts | Dedup disposition |
| --- | --- | --- | --- | --- | --- | --- | --- |
| FTS-001 | `CH-U48` is the ranked owner; `CH-U13` is the separate phrase path. | None: no ranked token-search row. | `CH-25` covers postings and `CH-26` phrase/proximity, not ranked top-K. | `C222` aggregate top-K and `M216` incremental arrangement top-K have different owners and result contracts. | None: no full-text ranking pattern. | Owner: `TokenPostingsIndex.MatchRankedInto`. `TestCHU48WANDCandidateParity` and randomized lifecycle parity passed. The [ranked baseline](BENCHMARK.md#chu48-ranked-full-text) exists, but both unchanged-source WAND A/A schedules closed on unstable controls before candidate timing ([original](BENCHMARK.md#defer-chu48-bm25-wand-exact-topk-001), [expanded](BENCHMARK.md#defer-chu48-bm25-wand-expanded-aa-001)). No non-test FTS caller was found. | Nested under `CH-U48`; no second ranked-search feature and no unchanged retry of either closed schedule. |
| FTS-002 | `CH-U48` shares the postings index, but its ranked scorer is not `MatchAllInto` intersection ordering. | None: no FTS scorer-cost row. | `CH-25` is the same postings capability; `TR-30`/`TR-31` choose among SQL index estimates, not term postings. | `M218` chooses point lookup versus arrangement scan, a different planner decision. | None: no posting-intersection pattern. | `MatchAllInto` already picks the term bitmap with minimum `Count()`. `TestCH025TokenPostingsIndexSearchAndUpdates` covers exact results; [`BenchmarkCH025TokenPostings`](hat/hatDataStructure/ch025_token_postings_index_benchmark_test.go) includes a synthetic `match_all` case, but no isolated seed-choice comparison or non-test FTS caller was found. The older three-allocation benchmark is explicitly historical, not a current comparison ([failed-history review](BENCHMARK.md#candidate-chu13-matchall-stack-scratch-001)). | Already implemented. Preserve current exact ordering; do not count the same owner twice. |
| FTS-003 | `CH-U17` selects dense or sparse representations for integer membership, not token-posting intersections. | `CH-048` has predicate masks and typed validity bitmaps, a different filter owner. | `CH-38` bitmap aggregation and `TR-26` typed bitmap indexes have different query owners. | None: no FTS dense-count row. | None: no FTS bitmap-count row. | Hatrie's `RoaringBitmap` has sparse-array and dense-bitset containers. `TestCH025TokenPostingsIndexZeroValueAndDensePosting` checks dense posting results, but no separate exact FTS intersection-count path, caller-level workload, or count-only benchmark was found. | Conditional screen only after a real caller workload shows bitmap intersection/counting is hot; no candidate selected. |
| FTS-004 | `CH-U18` primary marks and `T-U55` zone maps skip storage ranges, not row-ID ranges in postings. | `CH-002` part marks and `CH-003` partition pruning have separate storage owners. | `CH-23` and `TR-25` concern primary-key range planning, not FTS docsets. | `T218` proposes ordered multi-part TREE range scans, a different index contract. | None: no range-docset FTS pattern. | `TokenPostingsIndex` exposes no range query or range-docset owner; no matching test or benchmark exists. A range-search method would add query behavior rather than optimize current results. | Exclude from this behavior-preserving optimization set unless a separate API/contract change is requested. |
| FTS-005 | `CH-U48` shares the postings owner but does not specify container seeking; `CH-U17` is only a representation analogy. | `TT-022` uses the general bitmap index; its SQL wiring is caller-owned and not FTS block seeking. | `TR-58` already covers Roaring sparse-array lower-bound lookup; `TR-26` is the separate typed bitmap index. | `T221` is a separate BITSET index proposal, not a posting cursor. | None: no FTS block-seek pattern. | Hatrie owns `RoaringBitmap`: sparse containers use `roaringLowerBound`, dense containers use bitsets, and `Contains` probes those representations. `TestRoaringBitmapLookupBoundaries` and `BenchmarkRoaringBitmapLookupFastPathC211` cover the existing lookup path. `MatchAllInto` bounded scratch is a separate experiment: exact parity passed, its original A/A closed on unstable controls before candidate timing, and only a materially changed longer-window schedule is preregistered ([A/A history](BENCHMARK.md#experiment-chu13-matchall-stack-scratch-001), [changed schedule](BENCHMARK.md#retry-chu13-matchall-stack-scratch-long-window-001)). No non-test FTS caller was found. | Count the existing Roaring lower-bound work under `TR-58`; keep the separate scratch calibration gated and do not retry the failed schedule unchanged. |
| FTS-006 | `CH-U48` is a nearby ranked-postings owner, not an all-document scorer. | None: no saturated-posting scorer row. | `CH-25` is the base postings capability, without all-document substitution. | `C222` aggregate top-K and `M216` incremental arrangement top-K are different owners. | None: no full-text scorer pattern. | `TokenPostingsIndex` stores bitmap membership, not scorer objects. `TestCH025TokenPostingsIndexZeroValueAndDensePosting` covers a dense posting, but no repeated full-cardinality caller workload, non-test FTS caller, or all-document benchmark was found. | Conditional only if a current caller shows a costly repeated full-cardinality posting; no implementation is selected. |
| FTS-007 | `CH-U13` and `CH-U48` cover positive phrase and token-OR matches; neither exposes excluded postings. | `TT-024` covers positional phrase and same-field union behavior, not an excluded-docset query. | `CH-25`/`CH-26` cover positive posting and phrase search. | None: no excluded-postings FTS row. | None: no excluded-postings FTS pattern. | `TokenPostingsIndex.MatchAll` and `MatchAny` accept positive terms only; no excluded-postings owner, focused test, or benchmark exists. Adding exclusion behavior would add a query/API contract. | Exclude from the behavior-preserving optimization set; do not add a new query mode under this goal. |
| FTS-008 | `CH-U13` is the phrase owner; `CH-U48` remains separate token-OR ranking. | `TT-024` partially adopts positional postings and exact phrase/proximity execution. | `CH-25`/`CH-26` map to the same postings and phrase family. | None: no corresponding FTS phrase-scoring row. | None: no phrase-postings FTS pattern. | `materializedTextIndex.matchingRows` seeds from the shortest posting, intersects other token rows, then checks positions. `TestTT024MaterializedTextIndexMatchingRowsParity` and `TestTT024TextIndexIsOptInAndPreservesSQLPhraseSemantics` cover exact behavior. The [20,000-row synthetic baseline](BENCHMARK.md#tt-024-text-index-persistence) measured 35.53 us/op, 30,896 B/op, and 210 allocs/op versus 28.66 ms/op for a full scan; no non-test application caller was found. The same-owner cursor candidate closed at 57.8% A/A spread before comparison ([record](BENCHMARK.md#defer-tt024-posting-lookup-cursor-001)); the separate CH-U13 two-token pair path also closed before candidate timing ([record](BENCHMARK.md#candidate-chu13-two-token-posting-fastpath-001)). | Existing intersection-before-position behavior is present. Preserve parity and keep both closed calibrations closed unless a materially changed control first passes. |
| FTS-009 | `CH-U13` phrase matching has no regex scorer; `CH-U48` ranks ordinary token queries. | `TT-024` is positional phrase matching without regex expressions. | `CH-051` already compiles literal SQL regex programs once per bound expression; this shares the compile-once technique but not the FTS query owner. | None: no regex-phrase FTS row. | None: no regex-phrase FTS pattern. | `hat/hatSql/regex.go` prepares literal `REGEXP`/`REGEXP_LIKE`/`REGEXP_EXTRACT` programs. `TestCH051RegexLiteralEvaluation` and `TestCH051RegexPredicateLiteralEvaluation` cover reuse and exact results. [The recorded benchmark](CH051_PREPARED_REGEX_PROGRAMS.md) reports 188.1 ns/op, 112 B/op, and 1 alloc/op for prepared `REGEXP_LIKE`, versus 3,158 ns/op, 4,071 B/op, and 50 allocs/op before preparation. No regex phrase API or FTS caller exists. | Deduplicate the generic mechanism with `CH-051`; do not add regex matching semantics to the FTS surface. |
| FTS-010 | `CH-U13` and `CH-U48` are FTS owners, but neither provides an automaton query. | `TT-024` has an opt-in sorted token-key sidecar for `CONTAINS_PREFIX`; that prefix API is adjacent and does not scan automaton postings. | `CH-25`/`CH-26` cover the base FTS postings and phrase behavior, not automata. | None: no automaton-postings FTS row. | None: no automaton-postings FTS pattern. | No automaton query or postings owner was found. The existing TT-024 prefix sidecar is a distinct query path, and `BuildTextIndex` has no in-repository non-test application caller. No automaton workload, test, or benchmark exists. | No direct owner or measured current path; do not add an automaton/query surface solely to mirror the product. |
| FTS-011 | `CH-U17` stores sparse/dense query-side `IN` sets; `CH-U18` prunes ordered primary marks. Neither scans sparse-field existence. | `CH-048` runs typed `IS NULL`/`IS NOT NULL` over validity bits; `CH-002` prunes physical ranges, not FTS fields. | `CH-06` caches sparse primary marks; `TR-26` maps values to row bitmaps; `CH-38` covers bitmap aggregates and set operations. | `T221` is a low-cardinality BITSET membership index, not a fast-field existence scorer. | None: `RPD-025` is only a general memory-bandwidth profiling lens. | `BitmapIndex` has no non-test construction caller; `TestTR026BitmapIndexTypedLookupAndUpdates` and `BenchmarkTR026BitmapIndexIntersect` cover exact membership. `TestCH048NullPredicateMatcher` and its 4,096-row Linux/amd64 benchmark cover nullable typed columns, not sparse FTS existence. No FTS fast-field caller or matching benchmark/failure was found. | No direct owner or caller; do not create fast-field existence semantics without a measured existing query. |
| FTS-012 | `CH-U15` writes packed decimal predicate results to caller-owned bitmap words; `CH-U22` is columnar ingestion, not an FTS decoder. | `CH-048` has packed numeric and dictionary predicate kernels; `MZ-026` consumes dictionary codes for grouping. Neither unpacks FTS fast fields. | `TR-19a` dispatches existing column layouts; `CH-51` encodes low-cardinality strings. Neither is an FTS bit-unpack path. | `T217` proposes columnar storage and `C216` chooses dictionary layouts; neither supplies an FTS decoder. | None: no bit-unpack FTS pattern. | `TestSQLDecimal128BatchFilterPacksMatches` and `TestCH048BetweenMatchersPreservePackedResults` cover caller-owned result masks and typed predicates. The CH-U15 1,024-value and CH-048 4,096-row measurements are decimal/predicate kernels, not bit-unpack workloads. No FTS decoder caller, benchmark, or same-pattern failure was found. | No direct owner; require an existing bit-packed FTS column and measured decode cost before considering this mechanism. |
| FTS-013 | `CH-U15` is portable word-parallel decimal arithmetic and explicitly leaves architecture-specific SIMD outside its scope. | `CH-048` is the nearby SIMD/generic predicate owner, but its typed kernels do not add NEON/SVE FTS filters. | `TR-26` bitmap membership and `TR-58` lower-bound lookup are data-structure paths, not architecture-specific vector filters. | `C216` dictionary selection and `T221` BITSET membership have no ARM vector filter. | `RPD-025` asks for memory-bandwidth profiling but identifies no SIMD owner. | CH-U15 and CH-048 focused tests cover exact portable results and fallback; their recorded measurements are Linux/amd64. No ARM FTS workload, NEON/SVE implementation, benchmark, or matching failed candidate was found. | No architecture-specific FTS path is selected; retain portable semantics and require ARM parity plus representative profiles before any SIMD work. |
| FTS-014 | `T-U54` stores sparse primary-key marks and `CH-U18` prunes composite primary ranges; neither computes optional-column rank. | `CH-002` skips physical primary-key ranges, not positions within a sparse fast field. | `CH-06` caches sparse marks; `TR-25` plans scalar composite-prefix ranges. These are range-skip paths, not rank queries. | `T218` covers ordered TREE prefix/range scans; `T221` covers membership, not rank. | None: no optional-column rank or fast-field index owner. | `hatDataStructure.SparsePrimaryIndex` returns stride-bounded scan windows over primary-key anchors and has no rank method or non-test application caller. `TestTU54WindowStartsAtFirstDuplicateAcrossAnchorBlocks` covers exact duplicate boundaries; T-U54 performance remains a separate host-gated check ([history](BENCHMARK.md)). | No direct owner. Do not conflate primary-key mark skipping with fast-field rank or add a new rank contract. |
| FTS-015 | `T-U23` provides typed tuple multikey lookup while nested-array expansion remains caller-owned; `CH-U20` covers selected JSON/array subcolumns, not indexed ranges. | `CH-045` prunes nested map paths; `TT-020` scans ordered scalar-key ranges. Neither ranges over multiple values per field. | `TR-53` compacts multikey posting lists; `TR-26` is exact bitmap membership; `TR-25` covers scalar composite ranges. | `T222` proposes array-valued multikey indexes; `T218` is an ordered TREE range index. Neither is a multi-valued fast-field range query. | None: no multi-valued FTS range pattern; `RPD-025` is only a broad profiling lens. | The SQL `ARRAY_CONTAINS` multikey resolver preserves exact membership (`TestSQLJSONMultikeyIndexUsesArrayMembershipAndRefreshes`); its 10,000-row, 1%-selective scan comparison measured 230.1x lower median query time, but does not measure range semantics or resident index memory ([benchmark](BENCHMARK.md#sql-json-multikey-index-planner-fix)). `TupleMultikeyIndex` is also exact lookup; its small-scratch A/A closed at 20.02% paired spread before candidate timing ([failed calibration](BENCHMARK.md#candidate-tuple-multikey-set-small-scratch-001)). | Existing equality membership is adjacent only. Multi-valued range queries would add semantics; keep them outside this behavior-preserving optimization set. |
| FTS-016 | `CH-U18`/`T-U55` prune physical primary-key ranges, not term streams. | `TT-024` has an opt-in sorted token-key prefix lookup, not an SSTable/automaton streamer. | `CH-25`/`CH-26` own postings and phrase search; `TR-58` is Roaring lower-bound lookup, not a term-range streamer. | `T218` covers ordered TREE ranges, not automaton-driven term streams. | None: no term streamer or automaton range row; `RPD-025` is only a general profiling lens. | `HatTrie.ResolveSQLTextPrefixSource` binary-searches sorted token keys and consumes only matching prefixes. `TestSQLTextIndexPrefixContains` and `TestSQLTextPrefixResolverRefreshesAndNormalizes` cover results and refresh. The 10,000-row, 100-result, five-token benchmark measured 71,786 ns/op indexed versus 15,348,738 ns/op scan (213.8x), a token-prefix workload rather than SSTable streaming ([benchmark](BENCHMARK.md#tt-024-sql-text-token-prefix-lookup)). The adjacent test-only streaming matcher A/A failed its 5% gate on all three workloads (22.51%, 11.96%, 12.98%) before candidate timing; it is not an SSTable streamer ([record](BENCHMARK.md#candidate-tt024-streaming-prefix-scan-001)). | Prefix lookup is adjacent and already implemented. No direct FTS streamer owner or caller-level range/automaton bottleneck is identified; do not add a new query surface. |
| FTS-017 | `CH-U09` persists versioned SQL cache snapshots, not FTS segments; `CH-U13`/`CH-U48` are in-memory FTS owners. | `TT-024` exports one deterministic `HTI1` text-index frame; it has no segment writer or flush pipeline. | `CH-25`/`CH-26` cover postings and phrase behavior; `TR-21a` builds a secondary index online, not FTS segments. | `C216` selects dictionary layouts, not segment output. | `RPD-017` covers lifetime-bounded buffer borrowing in wire/replication, while `RPD-031` concerns compaction memory; neither owns an FTS segment writer. | `TestTT024TextIndexBinaryPersistenceRoundTripAndValidation` covers frame parity, checksum, and source mismatch. On 20,000 rows, TT-024 measured 36.45 ms build, 12.84 ms marshal (392,482-byte frame), and 10.86 ms restore; these whole-frame costs do not isolate segment copies or flushes ([benchmark](BENCHMARK.md#tt-024-text-index-persistence)). No in-repo non-test application caller of `BuildTextIndex` was found; no segment-copy failure was found. | No direct segment writer or in-scope transfer candidate. Keep snapshot bytes and validation exact; do not transfer the separate wire-buffer ownership result to FTS. |
| FTS-018 | `CH-U16` adapts dictionary storage; `CH-U13`/`CH-U48` are search owners, with no term-facet aggregation. | `MZ-026` has code-keyed SQL `GROUP BY`, not FTS term aggregation. | `CH-38` is SQL aggregate syntax/state; it does not count FTS terms. | `C216` selects columnar dictionary layouts, not FTS facets. | None: no term-facet aggregation pattern; `RPD-025` is only a generic profiling lens. | `TestSQLColumnarTwoLevelGroupAggregateMatchesSequentialResults` and `TestMZ026AdaptiveSortedArrangementUsesDictionaryForLowCardinality` cover neighboring grouped paths. The 20,000-row/64-value MZ-026 code-keyed `GROUP BY` measured 2.57 ms versus 4.54 ms before (1.77x; 4.66x fewer bytes and 36.31x fewer allocations), but it is not an FTS facet workload ([benchmark](BENCHMARK.md#mz-026-columnar-dictionary-group-keys)). No FTS caller, matching benchmark, or failed attempt was found. | No direct FTS owner or behavior-preserving candidate. Do not count general SQL grouping as a term-aggregation optimization. |
| FTS-019 | `CH-U13` supplies exact phrases; `CH-U48` separately stores opt-in term frequencies and document lengths for ranking. | `TT-024` supplies positional SQL phrase/proximity postings and `HTI1` snapshots. | `CH-25`/`CH-26` cover exact term postings and phrase/proximity search. | None: `C216` dictionary layouts and `C222` aggregate top-K are different owners/contracts. | None: no Lucene-style postings storage row. | `TestCH025TokenPostingsIndexSearchAndUpdates`, `TestCHU13PhrasePostingsIndexMatchesContiguousNormalizedTokens`, `TestCHU48RankedTokenPostingsIndex`, and TT-024 phrase/persistence tests cover the split owners. CH-U13's 20,000-row fixture records 273,344 additional tracked phrase bytes; CH-U48's 100,000-document benchmark measures ranked limit-10 at 224,278 ns/op versus 65,635 ns/op for plain postings and 1,475,217 ns/op for scan. TT-024's synthetic 20,000-row phrase query measures 35,530 ns/op versus a 28,656,751 ns/op scan ([CH-U48](BENCHMARK.md#chu48-ranked-full-text), [TT-024](BENCHMARK.md#tt-024-text-index-persistence)). No in-repo application caller combines these opt-in structures, and no separate postings-format attempt was found. | Existing split capabilities, not an unimplemented optimization. Preserve opt-in ranking/phrase memory and separate API semantics; do not duplicate the feature or infer a caller-level gain from synthetic tests. |
| FTS-020 | `CH-U13` is the exact phrase owner; `CH-U48` ranks token OR and is not the phrase-pair index. | `TT-024` uses per-token positions, not the CH-U13 bigram candidate structure. | `CH-26` covers exact phrase/proximity queries; `CH-25` is the base postings owner. | None: no exact-phrase bigram FTS row. | None: no phrase-bigram FTS pattern. | CH-U13 already keeps adjacent term-pair Roaring postings plus encoded row sequences; `rarestPhrasePostingLocked` selects a pair candidate and exact sequence verification preserves phrase boundaries. `TestCHU13PhrasePostingsIndexMatchesContiguousNormalizedTokens` and lifecycle tests cover updates/deletes; `PhraseInfo` reports the retained bigram payload. The test-only two-token direct-emission candidate passed parity but its six unchanged-source A/A workloads ranged from 23.09% to 104.56% spread, so candidate timing never ran and production stayed unchanged ([failure](BENCHMARK.md#candidate-chu13-two-token-posting-fastpath-001)). TT-024's 20,000-row benchmark is separate and synthetic ([history](BENCHMARK.md#tt-024-text-index-persistence)). | Elastic-style bigram postings already exist in opt-in CH-U13. Do not add a duplicate sidecar or retry the closed direct-emission schedule unchanged; reopen only with a materially different stable measurement design. |
| FTS-021 | `CH-U13`/`CH-U48` cover phrase and ranked token queries, not a standalone prefix-postings API. | `TT-024` already has the opt-in sorted token-key `CONTAINS_PREFIX` sidecar. | `CH-25`/`CH-26` are the base postings/phrase APIs; `TR-58` is generic bitmap lower-bound lookup, not text-prefix indexing. | `T218` covers ordered TREE prefix/range scans with different keys and query semantics. | None: no text-prefix index row. | `HatTrie.ResolveSQLTextPrefixSource` binary-searches sorted token keys and unions only matching postings. `TestSQLTextIndexPrefixContains`, normalization/refresh tests, and missing-index coverage preserve behavior. The 10k-row/100-match indexed query measured 71,786 vs 15,348,738 ns/op (213.8x; [baseline](BENCHMARK.md#tt-024-sql-text-token-prefix-lookup)). No in-repo application caller was found. Test-only direct-posting parity passed, but the 8×300 ms A/A failed all six spread gates and the changed 8×2 s schedule failed its four completed controls; candidate timing never ran ([short schedule](BENCHMARK.md#tt024-prefix-single-posting-aa-closed), [long schedule](BENCHMARK.md#tt024-prefix-single-posting-long-aa-closed)). | The opt-in SQL analogue already exists. Do not add a duplicate prefix index or retry either closed A/A schedule unchanged; reconsider the direct-posting shortcut only with a materially different stable method and a qualified caller. |
| FTS-022 | `CH-U18` prunes primary-key marks; `CH-U13`/`CH-U48` own text search, with no physical text-row sort. | `TT-024` preserves source order; `MZ-038` orders typed-table arrangements, not FTS document rows. | `CH-25`/`CH-26` are text postings; `TR-25` plans scalar composite ranges, not FTS row clustering. | `T218` is an ordered TREE index, not physical ordering of text documents. | `RPD-019` concerns partition-work skew, not text-row sorting. | `TestSQLTextPhraseResolverPreservesSourceOrder`, `TestSQLTextPhraseIndexUnionDeduplicatesAndPreservesSourceOrder`, and `TestTT024TextIndexUnionLargeSourceParity` cover source-row ordering. The synthetic 20k-row phrase benchmark measures indexed lookup vs scan, not physical reordering ([benchmark](BENCHMARK.md#tt-024-text-index-persistence)); no FTS row-sort attempt or matching benchmark was found. | Do not reorder rows under the current source-order behavior. A permutation-aware index/update path needs exact ordering parity and a measured current workload before selection. |
| FTS-023 | `CH-U13` preserves phrase boundaries; `CH-U48` ranks token-OR results. Neither defines cross-field consolidation. | `TT-024` builds an index for one explicit field; there is no `copy_to` field group. | `CH-25`/`CH-26` cover postings and phrase predicates, not cross-field concatenation. | None: no cross-field FTS consolidation row. | `RPD-017` concerns immutable buffer ownership, not field aggregation. | `TestSQLContainsPhraseAndProximity` and `TestTT024TextIndexIsOptInAndPreservesSQLPhraseSemantics` cover the existing query surface. The TT-024 synthetic benchmark indexes one field and does not measure `copy_to` ([benchmark](BENCHMARK.md#tt-024-text-index-persistence)); no cross-field candidate or matching failed attempt was found. | Exclude: combining fields can change phrase membership, token positions, ranking, and result order. It is not a behavior-preserving optimization without explicit boundary equivalence. |
| FTS-024 | None: no FTS constant-keyword or FTS shard-pruning row. | `CH-033` provides opt-in fan-out; `CH-035` adds opt-in safe remote-shard pruning from bound partition predicates. | `CH-20` is parallel replica coordination; `CH-35` is enum encoding, not query pruning. | `M225`/`M226` persist shard ownership/consensus metadata, not query-time exclusion. | `RPD-030` prefers an eligible replica region; locality is not shard pruning. | `SQLDistributedQueryShardPruner` skips only when adapter metadata proves exclusion; unavailable metadata keeps the shard and metadata errors abort before remote reads. Focused tests cover bound predicates, fallback, empty aggregate shape, and errors. Eight-shard benchmark: pruning seven measured 4.17x faster, 4.50x fewer bytes, and 5.05x fewer allocations ([CH-035](BENCHMARK.md#ch-035-remote-shard-pruning)). No FTS-specific failed attempt was found. | Reuse CH-035 for a caller with safe partition metadata; do not add a duplicate FTS shard phase or a built-in constant-keyword field without a separate measured owner. |
| FTS-025 | None: no warm-cache request-affinity row. | `CH-033` is distributed fan-out; `CH-020` is remote-part metadata, neither routes repeat searches to warm caches. | `CH-20` parallelizes reads but does not retain request-to-replica affinity. | `T202` elects leaders; it does not choose a warm read replica per request. | `RPD-030` partially overlaps: `PreferredRegions` ranks only consistency-eligible replicas and falls back safely. | `SelectReadReplica` has no non-test caller; `hatSql.ReadReplicaSet` is round-robin and also has no in-repo caller. `TestSelectReadReplicaPrefersConfiguredRegionWithoutReducingEligibility` covers preference/fallback. C213's 1,024-candidate selector benchmark measured 32,584→20,022 ns/op with zero allocations, but not request routing, cache hits, or network latency ([selector benchmark](BENCHMARK.md#read-replica-selection-fast-path)). No warm-affinity attempt or failed calibration was found. | Count region preference as partial overlap only. Do not add sticky routing without a current caller and consistency-preserving end-to-end cache workload; selector timings are not an end-to-end gain. |

## Redpanda screen disposition

`REDPANDA_IDEAS.md` contains owner, caller, test, benchmark, and failure notes
for all 31 source rows. Current classifications are:

Current row counts: one candidate, nineteen existing or partial overlaps,
eight conditional or parked patterns, and three exclusions.

- Existing or partial overlap: `RPD-001`, `RPD-003`, `RPD-005`, `RPD-006`, `RPD-007`, `RPD-008`, `RPD-009`, `RPD-011`, `RPD-014`, `RPD-015`, `RPD-016`, `RPD-017`, `RPD-018`, `RPD-019`, `RPD-020`, `RPD-024`, `RPD-029`, `RPD-030`, `RPD-031`.
- `RPD-003` maps to the live gRPC replication stream: the sender keeps
  sequence-tagged flights in a bounded acknowledgement window (32 by default),
  and the receiver applies batches serially before sending acknowledgements.
  `TestReplicationGRPCStreamLivePipelinesBoundedAckWindow`,
  `TestReplicationGRPCStreamSyncPreservesPagedOrder`, and
  `TestReplicationGRPCStreamPreservesRejectedAcknowledgement` cover those
  ordering and acknowledgement properties. The receiver passes configured
  journal and dirty-tracker options through `executeCacheCommand`. The
  benchmark reports a 1.06x live gRPC improvement over HTTP and a 1.29x
  micro-batch improvement over one-command batches; a one-caller run paid 1.6%,
  and a 25 us wait was slower. These results support the existing bounded
  design, not a second general-purpose pipeline or a claim about every durable
  workflow. See [the live gRPC history](BENCHMARK.md#pipelined-live-grpc-replication).
  Path-level failed attempts remain recorded there: direct HTTP dispatch was
  removed after a 1.5% paired CPU regression, and receive-envelope reuse was
  removed after production-default regressions.
- `RPD-017` partially overlaps narrow private borrowed-view paths. In
  `hat/hatCommand/wire.go`, the public proto converters copy `BinaryValue` so
  returned values remain independently owned; the pooled internal marshaller
  borrows the input only until synchronous serialization completes. Replication
  also uses locked live views, and cold persistent DUMP appends from a private
  borrowed record before its view expires. The recorded direct-live replication
  and borrowed-persistent-record workloads preserve exact wire bytes and show
  measured savings ([direct live replication](BENCHMARK.md#direct-live-fixed-replication);
  [borrowed cold records](BENCHMARK.md#borrowed-cold-persistent-records)).
  The replication payload arena still copies values into owned contiguous
  storage; its separate target-group append helper has test-only call sites.
  Generic fragment handoff remains parked until an existing producer/consumer
  can prove lifetime and immutability without changing public ownership. The
  related decode-transfer calibration had a 15.88% spread on its 1 MiB control,
  missing later A/A artifacts, and no candidate result; do not retry its matrix
  unchanged ([history](BENCHMARK.md#candidate-wire-decode-binary-transfer-001)).
  The inbound-read-buffer A/A also closed before candidate timing because all
  nine unchanged controls exceeded 5%; do not retry that schedule unchanged.
- `RPD-018` partially overlaps the shared budget of one `RemotePartCache`
  instance. `MaxBytes` and `MaxEntries` apply to one map spanning its keys;
  `Stats` reports aggregate bytes/entries, and `makeRoomLocked` evicts from
  the same map by priority/recency while preserving pins. The focused tests
  exercise a six-byte/two-entry cap across distinct three-byte references.
  No in-tree production constructor caller or partition-scoped cache limit was
  found. A caller can still construct separate instances with separate budgets,
  but no current owner or stranded-capacity profile demonstrates that problem.
  CH-008 measures warm hits (66.79 ns/op, zero bytes/allocations) against a
  direct 64 KiB copy; it does not measure budget sharing. CH-015/C245's
  `MinAccesses` admission is a distinct mechanism: its cold path measured 1.095x
  the CPU and one extra byte, not a failure of capacity sharing. Do not retry
  it unchanged as a capacity fix. No RPD-018-specific failed implementation or
  matched fragmentation workload was found. Reopen only with an identified
  multi-instance caller and matched retained bytes, hit/eviction rates, and
  latency; preserve each cache's public ownership and eviction rules. See
  [Remote-Part Cache](REMOTE_PART_CACHE.md), [CH-008 cache measurements](BENCHMARK.md#ch-008-remote-part-cache),
  and [CH-015 admission measurements](BENCHMARK.md#ch-015-filesystem-cache-admission).
- `RPD-019` partially overlaps existing local partition facilities. Per-partition
  key counts are exposed by `LocalPartitioningStats`; `runLocalPartitionTasks`
  dynamically claims independent partitions across a `GOMAXPROCS`-bounded
  worker set and merges ordered scan results; maintenance and restore use
  bounded parallel workers. `localPartitionSpillPlan` measures hot bytes per
  partition and water-fills a global spill cap, which addresses byte-budget
  imbalance but does not schedule skewed foreground work. Existing scan
  measurements use 100,000 deterministic keys across 16 partitions; there is
  no matched skew-heavy storage workload or per-partition straggler profile.
  `WorkStealingPool` supports explicit queue affinity and stealing, but current
  production callers are SQL compute/governance rather than partitioned cache
  storage. Its no-op benchmark was slower and allocated more than the shared
  scheduler, so it is not general throughput evidence. The T042 partitioned
  and independent-key parallel journal replay variants were rolled back at
  1.06x and 1.52x slower, with 2.26x and 2.20x bytes; the latter also used
  1.34x allocations. Those are journal replay results, not a measured storage
  skew candidate; do not retry either variant unchanged. Reopen only when a
  named existing storage operation shows partition-level stragglers and idle
  workers. Require matched balanced/skewed workload results, exact ordered
  output and snapshot consistency, lower tail or total latency, and acceptable
  CPU/memory costs without changing public contracts. See [partition-parallel
  scans](BENCHMARK.md#partition-parallel-whole-keyspace), [work-stealing
  overhead](BENCHMARK.md#work-stealing-pool), [T042 partitioned replay](BENCHMARK.md#rejected-t042-partitioned-parallel-journal-replay), and [T042 independent-key replay](BENCHMARK.md#rejected-t042-independent-setint-parallel-replay).
- `RPD-024` maps to `hatStorage.RemotePartCache.Prefetch` and the optional
  cache-wide `MaxPrefetchConcurrency` guardrail. `TestTT015RemotePartCacheGlobalPrefetchConcurrency`
  covers the global bound; [TT-015](TT015_READ_WORKER_TUNING.md) and
  [CH-016](REMOTE_PART_PREFETCH.md) record that concurrency is caller-owned
  and latency-dependent. No default change or per-worker scheduler was adopted.
- `RPD-002`'s prefetch portion is the same owner and evidence as RPD-024, so it
  is not counted as a second generic read-window candidate. Keep only its
  separate remote upload/backup residual in the candidate screen until those
  paths have confirmed owners and queue-depth evidence.
- `RPD-004` is parked rather than counted as a current candidate. The local
  remote-part reference, sequential multipart upload, quorum publication, and
  garbage-collection helpers do not form a mixed-partition writer plus
  background reconciler. The columnar part-format API only chooses a layout;
  physical read/write remains caller-owned. CH-09 batches journal records, not
  object-store fragments. Redpanda's source design adds durable L0 objects,
  per-partition placeholders, L1 reconciliation, metadata, and a read frontier
  ([Cloud Topics architecture](https://www.redpanda.com/blog/cloud-topics-architecture)).
  No local RPD-004 benchmark or failed implementation attempt was found, so
  this is an owner/scope deferral, not a performance rejection. Reopen only if
  an existing in-scope object-store writer and its crash/recovery/read path are
  identified.
- `RPD-005` partially overlaps `hatSql.TypedTableSortedArrangement` and
  MZ-038's binary-searched range reads and cursor. Focused tests cover exact
  bounds, composite order, paged reads, and invalidation after mutation. The
  recorded range-read median is 325x faster than full-snapshot filtering; the
  cursor is 1.22x faster than repeating range searches. This is an in-memory
  query index, not durable partition-local object placement. The persistent
  L1-layout remainder is the same parked owner as RPD-004, so do not count a
  second storage-layout candidate. No RPD-005-specific benchmark or failed
  implementation attempt was found. The separate MZ-038 packed-page-copy
  experiment closed at an unstable unchanged-source A/A before candidate timing;
  do not repeat that calibration unchanged. See [MZ-038 range history](BENCHMARK.md#mz-038-sorted-arrangement-range-reads), [range cursor history](BENCHMARK.md#mz-038-sorted-arrangement-range-cursor), and [the closed packed-page calibration in BENCHMARK.md](BENCHMARK.md).
- `RPD-006` has partial safety overlap in CH-U33's quorum/fencing gate and
  CH-U32's manifest-reachability/retention planner plus explicit delete
  executor. Both are separate caller-owned helpers; no production caller
  composes rewritten-part publication, manifest replacement, and source
  retirement. CH-U32's local planner is 32.8x faster than the fair naive plan
  for 10,000 listed / 2,000 reachable objects, with 1.40x the memory; CH-U33
  records 2,161 ns/op, 930 B/op, and 24 allocs/op for a three-voter quorum.
  Neither measurement includes remote I/O. The 2026-11-13 MU38 test-only
  integration failed to compile because CH-U32 was absent on that then-current
  `master` and was removed before test execution; this is not a performance
  rejection, and the APIs now exist separately. Do not retry that old
  integration patch unchanged. See [CH-U32](CHU32_REMOTE_PART_GC.md),
  [CH-U33](CHU33_REMOTE_PART_PUBLICATION.md), and [benchmark history](BENCHMARK.md).
- `RPD-007` partially overlaps CH-020's bounded, generation-fenced,
  in-memory `RemotePartRegistry` of remote-part references (4,096 entries by
  default). It has no age-based demotion or cold metadata store and is not
  connected to replica transport. `StorageTierPolicy` moves whole parts through
  caller callbacks, `RemotePartCache` stores part bytes, and [MZ-045](MZ045_ARRANGEMENT_PLAN_CACHE.md)
  caches SQL planner metadata; none supplies a cold tier for segment metadata. CH-020's
  registry lookup is about 2.6x slower than a raw map and replacement about
  3.7x slower, with zero allocations. Its copy-on-write map was rolled back:
  1,024-entry replacement measured about 103 us, 213 KB, and 9 allocations
  versus about 20 ns, 0 B, and 0 allocations for the raw map. Do not retry that
  design unchanged. No cold-metadata workload or owner-specific measurement is
  recorded. See [CH-020](CH020_ZERO_COPY_PART_SHARING.md),
  [Storage Tiers](STORAGE_TIERS.md), and [CH-021](CH021_OBJECT_STORAGE_TIERING.md).
- `RPD-008` partially overlaps CH-008 and CH-021's on-demand whole-part read
  cache. `StorageTierReader.Read` accepts a caller-selected immutable part and
  only then invokes bounded `RemotePartCache.Get`; it does not select archived
  metadata for an older range. The cache stores full part bytes, while
  `RemotePartReference` contains caller-supplied location, checksum, size, and
  local manifest-path metadata. There are no non-test production call sites for
  these APIs and no current historical-metadata owner. The focused CH-021 test
  verifies repeated reads of one part use one loader call. CH-008's warm 64 KiB
  cache hit is 66.79 ns/op versus 9,723 ns/op for direct loading (145.6x), with
  65,536 data bytes retained. C245's opt-in `MinAccesses: 2` admission prevents
  one-off whole-part retention; the measured cold path costs 10,143 ns/op versus
  9,263 ns/op for eager admission, while the default remains unchanged. The
  related C243 per-miss SHA-256 check was rolled back at about 3.6x slower with
  no byte or allocation savings; do not retry it unchanged. The archived
  metadata residual stays open until an owner and matched read-amplification/
  memory workload are identified. See [CH-008](REMOTE_PART_CACHE.md),
  [CH-021](CH021_OBJECT_STORAGE_TIERING.md), [C243](C243_REMOTE_PART_CACHE.md),
  and [benchmark history](BENCHMARK.md).
- `RPD-009` partially overlaps CH-015's age-based tier placement and CH-021's
  explicit local/object reader. `StorageTierPolicy.Select` chooses a placement
  from caller-supplied part age; `StorageTierReader.Read` chooses a source from
  caller-supplied `StorageTierReadPart.Tier`. Neither publishes a boundary
  between ingest-layout and reconciled-layout data. The tier-move executor
  delegates copying, metadata publication, and source retirement to its caller,
  and a source-wide search found no non-test caller composing the policy and
  reader. Existing tests cover age thresholds, deterministic move planning and
  partial execution, and explicit local/object reads, but do not prove layout
  visibility or order. SQL source-frontier checks gate a minimum logical
  sequence; `AsOfFrontier` requests an immutable source view; ordered-source
  resolvers order rows within one source. None selects between ingest and
  reconciled layouts. CH-021 measured its wrapper at 1.07x slower for local
  reads and 1.19x slower for a remote-cache hit. CH-015's 256-part move planner
  is 25,142 ns/op, 35,368 B/op, and four allocations, while the selector control
  for the same 256 parts is 3,534 ns/op and allocation-free; these are not a
  matched boundary comparison. No RPD-009-specific failure or workload is
  recorded. Keep the Redpanda boundary residual open until a current
  manifest/read owner can prove its exact visibility and ordering. See
  [Storage Tiers](STORAGE_TIERS.md),
  [Storage Tier Movement](STORAGE_TIER_MOVEMENT.md),
  [CH-021](CH021_OBJECT_STORAGE_TIERING.md),
  and [benchmark history](BENCHMARK.md#ch-015-storage-tier-movement).
- `RPD-010` remains parked. `RemotePartCacheLoader` receives a whole part
  reference and returns all bytes; the cache checks a nonzero declared total
  size and retains a complete part; `StorageTierReader.Read` returns the full
  payload. Neither the reference nor loader exposes an offset/length. The
  parallel replica-range coordinator accepts an injected callback over opaque
  replica ranges, not an object-store range API. Existing tests cover whole-part
  loads, single-flight caching, and bounded prefetch, not byte-range requests.
  CH-008/C245 benchmark history measures whole-part cache paths; there is no
  matched short-range/full-object workload. No RPD-010-specific failed attempt
  was found; C243's per-miss digest rollback is unrelated whole-part validation.
  RPD-015's chunk-cache residual depends on this same range-capable owner and is
  deduplicated here. Reopen only if an existing object adapter supports range
  reads without a public contract change. See [Remote-Part Cache](REMOTE_PART_CACHE.md),
  [CH-021 Object Storage Tiering](CH021_OBJECT_STORAGE_TIERING.md), and
  [benchmark history](BENCHMARK.md).
- `RPD-011` partially overlaps the cache's explicit byte/entry limits and its
  priority-then-LRU eviction on admission. Pinned entries are skipped; when no
  victim is available the loaded part is returned uncached. The optional
  `MinAccesses` setting controls admission, not pre-trimming. `makeRoomLocked`
  scans all entries once per victim under the cache mutex, while `MaxBytes`
  counts retained payloads rather than concurrent loader/copy buffers.
  The separate pure `PartCachePolicy.PlanEvictions` helper has no non-test
  caller and sorts by frequency/recency/size/key, so it is not a drop-in for
  the cache's priority/LRU rule. Existing tests
  cover priority eviction and pins, but not sustained high occupancy, multi-
  victim scan cost, or a headroom threshold. CH-008 measures warm hits and C245
  measures cold admission (about 9.5% slower with `MinAccesses: 2`); neither is
  an eviction/headroom comparison. No RPD-011-specific failed attempt or
  matched high-occupancy workload was found. Keep the residual open only for a
  measured workload that shows scan cost or transient-memory pressure, while
  preserving victim order and avoiding a new public contract. See
  [Remote-Part Cache](REMOTE_PART_CACHE.md) and [benchmark history](BENCHMARK.md).
- `RPD-012` is parked pending a real partition-aware upload/archive owner.
  `UploadRemotePartMultipart` has no non-test caller and processes one object
  sequentially, checkpointing each completed part for resume; its tests cover
  part order, failure/resume, and cancellation. `CompactionScheduler` is
  caller-driven and can select named jobs by priority, size, or enqueue time,
  but it has no partition identity and does not own remote uploads or archives.
  `RemotePartCache.Prefetch` is the separate read path already mapped under
  RPD-002/RPD-024. T246's bounded-fairness queue is not an upload owner and
  measured 375.4 ns/op versus 273.4 ns/op for strict priority at 1,024 ready
  items (1.37x); it also deliberately changes queue order when enabled. No
  matched hot/quiet-partition workload or RPD-012-specific failed
  implementation was found. Reopen only after an existing owner and its
  ordering contract are known, with stable starvation and throughput controls;
  do not add a scheduler contract or change existing ordering for this idea.
  See [CH-U31](CHU31_MULTIPART_REMOTE_UPLOAD.md),
  [T246](T246_PRIORITY_QUEUE_STARVATION.md), and
  [benchmark history](BENCHMARK.md#ch-u31-multipart-remote-upload).
- `RPD-013` is the same missing remote-object rewrite/reconciliation owner as
  parked `RPD-004`, so it is deduplicated there rather than counted as another
  candidate. CH-U32 plans and deletes old unreachable whole objects; it does
  not read or combine live parts. CH-U33 gates publication of one immutable
  part, while CH-015 plans whole-part tier moves and delegates the actual copy
  to its caller. `CompactionScheduler` only runs caller-supplied callbacks.
  Existing tests cover GC reachability/deletion, quorum/fencing, and partial
  tier-move progress; corresponding benchmarks use no-op stores or measure
  local planning, not merged-object correctness, crash recovery, or remote
  I/O. No RPD-013-specific failed attempt or matched adjacent-segment workload
  was found. Reopen only when an existing writer/manifest/read owner can prove
  content and ordering preservation across rewrite and recovery, with matched
  byte, request-count, latency, and retention-cost measurements. See
  [RPD-004](REDPANDA_IDEAS.md), [CH-U32](CHU32_REMOTE_PART_GC.md),
  [CH-U33](CHU33_REMOTE_PART_PUBLICATION.md), and
  [CH-015](STORAGE_TIER_MOVEMENT.md).
- Candidate needing a concrete owner and code/test/benchmark screen:
  `RPD-002` (upload/backup residual).
- Conditional or parked: `RPD-004`, `RPD-010`, `RPD-012`–`RPD-013`, `RPD-025`–`RPD-028`.
- Excluded from the current contract or default behavior: `RPD-021`–`RPD-023`.

The single candidate label is not an implementation-ready optimization. It
still needs a confirmed owner, current tests, prior-attempt search, correctness
gate, and stable performance evidence. Redpanda now has 31 rows, still far
short of the hundreds of screened ideas in the larger goal.

## Redpanda R2 second-pass mapping

The five added rows are not five new implementation candidates. `RPD-024`
extends the high-latency I/O family in `RPD-002` to remote reads and possible
per-worker read concurrency. It partially overlaps the existing
`RemotePartCache.Prefetch` API and optional cache-wide concurrency cap; the
remaining gap is worker-owned scheduling, which has no established local owner.
The repository's prefetch benchmark is explicitly latency-dependent: it was
slower with a zero-latency loader and faster with modeled remote wait. The
TT-015 cache-wide cap also paid a small time and allocation cost. These results
do not justify an unconditional default change; any distinct comparison needs
representative remote-I/O controls and a bounded memory budget.

`RPD-025` is a screening lens for data movement, not a duplicate candidate
until a memory-bandwidth-limited owner is demonstrated. No such profile is
recorded in this checkout, and the previous Merkle occupancy-sentinel attempt
shows that shrinking a hot table can worsen locality; it was rolled back.
`RPD-026` is test-only methodology, while `RPD-027` and `RPD-028` are
conditional analogies: Go already provides a runtime allocator and movable
goroutines, so a custom allocator or worker model needs a specific measured gap
before implementation. R2's own SQL article reports cold-read gains, roughly
level warm ClickBench performance, and 20–30% more peak memory; that source
result is not a benchmark of this repository. See the [R2 source screen](REDPANDA_IDEAS.md#r2-source-expansion--second-pass) and the [Merkle rollback](BENCHMARK.md#merkle-table-occupancy-sentinel-rollback).

At the R2 checkpoint the 28 Redpanda rows classified as one candidate, sixteen
existing or partial overlaps, eight conditional or parked patterns, and three
exclusions. The current 31-row totals are recorded above.

## Redpanda current-documentation screen — third pass

- RPD-029 is the same local owner family as CH-008 and CH-021. RemotePartCache
  already coalesces same-key concurrent misses in one load and returns the
  shared bytes or error to waiters. Focused single-flight and prefetch-
  deduplication tests exist, but no high-fan-out benchmark or non-test cache
  constructor caller was found. Do not add a second generic coalescer. Redpanda
  additionally shares serialized fetch responses; the local cache does not
  own that response path. See [RPD-029](REDPANDA_IDEAS.md) and
  [fetch read coalescing](https://docs.redpanda.com/streaming/current/manage/cluster-maintenance/fetch-read-coalescing/).
- RPD-030 partially overlaps the existing read-replica selector: configured
  regions are ranked only after consistency filtering, and the tests cover
  fallback. Its selector benchmarks do not measure network locality. No
  non-test selector caller or rack-aware follower-fetch transport was found,
  so no routing change is eligible. See [RPD-030](REDPANDA_IDEAS.md) and
  [follower fetching](https://docs.redpanda.com/streaming/current/develop/consume-data/follower-fetching/).
- RPD-031 shares only a generic memory-admission concept with in-memory trie
  compaction and the opt-in compaction controller. The former bounds temporary
  replacement storage; the latter caps caller-estimated queued/running bytes.
  Neither caps a persistent segment index or key map, and no local segment
  index writer or non-test controller caller was found. No per-index benchmark
  or failed implementation is recorded; keep that residual parked rather than
  count it as an eligible optimization. See [RPD-031](REDPANDA_IDEAS.md) and
  [compaction properties](https://docs.redpanda.com/streaming/current/reference/properties/cluster-properties/).

## ClickHouse cross-catalog links — first pass

These links identify exact or closely related idea families. A shared family
does not mean the rows have identical scope, implementation status, or
acceptance gates; consult each source row before counting it as adopted.

| Product Idea Gaps row | Related rows in other catalogs | Crosswalk note |
| --- | --- | --- |
| `CH-U01` durable async-insert deduplication | Engine `CH-017`; Backlog `CH-10`; Round 2 `C201`–`C204`, `C250` | Direct identity/deduplication overlap with `C250`. Keep `C202` partition affinity, `C203` acknowledgement modes, and `C204` token propagation distinct. `C201` adaptive flush timing was rejected after a 2.8–3.0x slowdown; do not retry that candidate unchanged. `CH-U23` queue lifecycle is adjacent. |
| `CH-U02` external `ORDER BY` spill | Round 2 `C228` | Direct external-sort/spill overlap. Stable tie, NULL, collation, and cleanup acceptance still belongs to the owning implementation. |
| `CH-U03` versioned partial aggregate wire states | Engine `CH-038`, `CH-039`; Backlog `CH-36`; Round 2 `C223`, `C223a`–`C223c` | Same aggregate-state family. `C223c` covers versioned transfer envelopes; SQL `State`/`Merge` syntax in `CH-36` and `CH-U42`–`CH-U44` is a separate surface. Keep codec framing, sketch merge semantics, and SQL operators distinct. |
| `CH-U04` external `DISTINCT` spill | Round 2 `C227`, `C228` | Related external-run substrate only: `C227` spills aggregate state and `C228` sorts runs, while `DISTINCT` must preserve exact equality, NULL, and deduplication semantics. |
| `CH-U05` external window state | Round 2 `C225` | Same incremental-window family, but `C225` is repeated ordered frame state, not the same external spill path. |
| `CH-U06` persistent lightweight delete bitmap | Engine `CH-005`; Backlog `CH-12`; Round 2 `C245` | Same bitmap family: `CH-005`/`CH-12` cover persistent delete state and compaction, while `C245` applies a vertical deletion read. Automatic typed-table part-manifest wiring remains a separate integration gap. |
| `CH-U07` mutation wait/status lifecycle | Engine `CH-006`; Backlog `CH-14`; Round 2 `C238` | Same mutation lifecycle family. The durable queue and terminal state are distinct from `C238`'s derived read-time progress estimates and `CH-14`'s dependency scheduling. |
| `CH-U10` feedback-driven projection selection | Engine `CH-012`; Backlog `CH-17`; Round 2 `C237` | `CH-012` and `CH-17` directly overlap on projection advice. `C237` explains projection choice and is related observability, not the advisor itself. |
| `CH-U11` data-skipping-index selection; `CH-U49` skip-index diagnostics | Backlog `CH-22`, `CH-23`, `CH-24`; Round 2 `C236` | `CH-23` is primary-key tuning; `CH-22`/`CH-24` and `C236` cover explain/telemetry. They are neighboring selection and observability tasks, not duplicate implementations. |
| `CH-U12` background skip-index rebuild queue | Backlog `MZ-34` | Direct implementation overlap: both refer to the bounded `hatSql.SQLIndexRebuildQueue`. `MZ-34` describes online index-build admission more broadly; keep automatic selection, retry policy, and operator integration as separate residuals. |
| `CH-U14` join-derived runtime filter propagation | Round 2 `C212` (adjacent) | No direct duplicate was found in the other four catalogs. `C212` avoids repeated typed-key conversion in hash probes; it does not propagate a join-derived filter or change the join planner. |
| `CH-U15` vectorized decimal kernels | Engine `CH-048`; Backlog `CH-32` | Related numeric-kernel family: `CH-048` covers generic columnar predicates, while `CH-32` covers decimal physical codecs. Neither subsumes the fixed-width decimal arithmetic and batch-filter kernels. |
| `CH-U16` adaptive low-cardinality dictionaries | Engine `CH-046`, `MZ-026`; Backlog `CH-51`; Round 2 `C216` | Related dictionary family. Keep SQL-column admission/demotion, dictionary-backed grouping, wire encoding, and lookup-shape selection distinct; the wire codec remains optional because its measured CPU/allocation cost is higher. |
| `CH-U17` compressed `IN`-set representation | Backlog `CH-38`; Engine `CH-048` (adjacent); Round 2 `T221` | Related exact-membership/bitmap work, but SQL literal evaluation is a separate caller path. The standalone dense bitmap lookup is faster while its measured build is 1.52x slower; the later whole-query literal-staging candidate remains held by `HOLD-CHU17-STAGING-WHOLE-RESOURCE-001` (10 stable-control misses and 65 unstable controls). Do not retry either unchanged; the 16-byte event remains unresolved. See [benchmark history](BENCHMARK.md#ch-u17-dense-integer-in-sets) and [the held query-level evidence](GOAL_PROGRESS.md). |
| `CH-U18` composite primary-mark pruning | Engine `CH-002`; Backlog `CH-06`; Round 2 `C236` (adjacent) | Related ordered-mark family: `CH-002` covers pruning, `CH-06` caches sparse mark metadata, and `C236` explains selected-index decisions. Index selection, cache retention, and explain output have separate owners and invalidation rules. |
| `CH-U19` general `PREWHERE` | Engine `CH-001` | Direct syntax/execution-stage overlap; keep parser, fallback, and specialized-resolver coverage attached to the canonical owner. |
| `CH-U20` array/JSON late materialization | Engine `CH-044`, `CH-045`; Backlog `CH-30`, `CH-31`; Round 2 `C248` | Same JSON/array subcolumn family. Typed scalar paths, map pruning, and dynamic JSON projection have different supported shapes and remain separately gated. |
| `CH-U21` streaming `JSONEachRow` and CSV ingestion | Engine `CH-047`; Backlog `CH-48` (adjacent) | External table functions can retrieve text sources, and schema inference can classify them, but neither replaces the bounded streaming record readers and atomic table replacement. No direct duplicate was found. |
| `CH-U22` direct columnar append ingestion | Engine `CH-016`, `CH-017`; Backlog `CH-09`; Round 2 `C202`, `C250` (adjacent) | Related ingestion paths only: async batching and retry-safe identities do not provide the typed, validate-before-mutation `AppendColumnar` API or SQL `INSERT` routing. |
| `CH-U23` async-insert queue status and flush API | Engine `CH-016`; Backlog `CH-09`; Round 2 `C202`, `C203` | Same async-insert queue family. Queue lifecycle/status and explicit acknowledgement modes are related but separate; partition affinity and adaptive flush timing remain their own policies. |
| `CH-U24`–`CH-U26` resource limits and profiles; `CH-U39` admission priorities | Backlog `CH-03`, `CH-19`; Round 2 `C231` | Related resource-budget family, but per-table, per-query, projection-storage, and workload-group budgets are distinct scopes. |
| `CH-U27` merge scheduling; `CH-U28` I/O throttling | Engine `CH-025`, `CH-026`; Backlog `CH-13` | Related background-maintenance controls. Priority, merge choice, mutation throttling, and device-I/O pacing should not be collapsed into one candidate. |
| `CH-U29` TTL tier movement | Engine `CH-007`–`CH-009`; Backlog `CH-15`; Round 2 `C245`, `C246` | Same TTL/retention family. Row deletion, column expiry, rollup, movement, vertical deletion, and recompression have different data and recovery semantics. |
| `CH-U30` remote-part prefetch cache | Engine `CH-015`, `CH-021`; Backlog `CH-08`, `CH-16`; Round 2 `C243` | Related caching/tiering family. Filesystem admission, whole-part caching, tier-aware prefetch, and immutable checksum-keyed read-through remain distinct paths. |
| `CH-U31`–`CH-U33` multipart upload, remote garbage collection, quorum publication | Redpanda `RPD-006`, `RPD-013`, `RPD-023` | These are related lifecycle primitives, not a remote-object compactor: `RPD-013` is deduplicated under the missing writer/reconciler owner in `RPD-004`; `RPD-023` concurrent completion remains excluded for the current sequential callback/failure contract. |
| `CH-U34` idempotent mutation retries | Engine `CH-017`; Backlog `CH-10`; Round 2 `C204` | Same idempotency-token family as `CH-U01`, but the SQL mutation endpoint/replay contract differs from async-insert deduplication and propagation into dependent views. Preserve the distinct result, conflict, and retention gates. |
| `CH-U35` `OPTIMIZE`/merge-control command | Engine `CH-025`, `CH-026`; Backlog `CH-13`; Round 2 `C239`, `T216` (adjacent) | Related maintenance family, not one scheduler: operator commands/status, merge selection and priority, mutation windows, compaction metrics, and Tarantool run scheduling have different owners and controls. `T216` remains open. |
| `CH-U36`–`CH-U38` system catalogs and sampled query-log export | Engine `CH-027`, `CH-031`, `CH-032`; Backlog `CH-04`, `CH-05`; Round 2 `C234`, `C235` | Same observability family, with query logs, mutation/merge events, stage profiling, and task profiling as separate records and APIs. |
| `CH-U42`–`CH-U44` approximate aggregates and combinators | Engine `CH-038`, `CH-039`; Backlog `CH-36`, `CH-39`, `CH-40`; Round 2 `C223` | Related aggregate-state family. Approximate distinct, quantile sketches, combinator syntax, and mergeable transfer states are different capabilities. |
| `CH-U45` `WITH TIES` | Round 2 `C221` | Direct SQL semantics overlap; preserve deterministic boundary ordering and tie behavior. |
| `CH-U46` `ASOF JOIN` | Engine `CH-036`; Backlog `CH-43` | Direct temporal-join overlap; keep exact time-boundary and duplicate-key behavior with the owning implementation. |
| `CH-U47` dictionary lookup functions | Engine `CH-049`; Backlog `CH-27`–`CH-29`; Round 2 `C215`, `C216` | Related dictionary family. Reload/cache policy, version/fallback semantics, dictionary joins, and layout selection remain separate gates. |
| `CH-U08`–`CH-U09`, `CH-U40`–`CH-U41` result invalidation and plan caches | Backlog `CH-02`; Round 2 `C205`–`C208`, `C213`, `M235`–`M236` | Related cache family, not one duplicate: settings fingerprints, subquery scope, eligibility, condition state, metrics, compiled handles, dependency invalidation, and selective refresh have distinct key/lifetime rules. |
| `CH-U50` part/WAL-consistent backup manifest | Engine `TT-008`, `TT-009`; Backlog `TR-09`–`TR-11`; Round 2 `C240`, `C241` (adjacent) | Direct manifest/checksum overlap with `TT-009` and `TR-11`; incremental chains and chunk deduplication are related, while `C240` attaches a read-only backup. Keep exact part/WAL boundary binding and restore compatibility with the owning manifest implementation. |

All 50 ClickHouse Product Idea Gaps rows now have an explicit entry, including
rows with no direct counterpart. A link can indicate direct overlap or only an
adjacent family; it is not evidence that two ideas are duplicates or equally
implemented. Implementation, test, benchmark, failure, and checkbox status
reconciliation across every source catalog is still required before deriving
any eligible count.

## Remaining crosswalk work

- Map every row in the four larger catalogs to current implementation owners,
  tests, benchmark evidence, prior failures, and overlapping IDs.
- Reconcile source checkboxes with current-primary code before counting open
  ideas; keep rejected, deferred, adopted, and unverified states distinct.
- Continue expanding the 31-row Redpanda catalog and recover any additional FTS-product source
  ideas from repository history and the goal notes; map each new row to a
  current owner, tests, benchmark evidence, failures, and overlaps before
  counting it as eligible.
- Derive a unique eligible count only after that mapping is complete.

## Materialize cross-catalog links — first pass

The first-pass table maps 38 of the 50 Materialize entries in Product Idea Gaps
to related Engine Ideas, Backlog, and Round 2 IDs. The following table covers the
other 12. Use each source row's stated owner and evidence links where present;
an ID match does not transfer a checked status or imply that linked ideas have
identical scope.

| Product Idea Gaps row | Related Engine Ideas rows | Related Backlog rows | Related Round 2 rows | Crosswalk note |
| --- | --- | --- | --- | --- |
| `M-U01`, `M-U22`, `M-U42` | `MZ-013` | `MZ-19` | `M228` | Connector checkpoints, pause/resume, and retry state share a recovery family. Lifecycle snapshots (`M-U01`), a fenced retry journal (`M-U22`), opaque pause/resume offsets (`M-U42`), and exactly-once source restart (`M228`) have different state and replay contracts. |
| `M-U03`, `M-U04`, `M-U05`, `M-U09`, `M-U17`, `M-U50` | `MZ-001`–`MZ-003`, `MZ-049` | `MZ-01`, `MZ-10`, `MZ-16`, `MZ-26` | `M202`, `M227` | Snapshot paging, multi-source cutover, arrangement recovery, durable frontiers, backfill handoff, and backup share snapshot/recovery machinery. They remain distinct at their source barriers, offset coupling, recovery order, and publication boundary; `MZ-049` is an exactly-once exported snapshot, while `M-U50` also specifies restore ordering and journal-gap checks. |
| `M-U19` | `MZ-013` | `MZ-17` | `M227` | Grouping relation updates under one source transaction is a direct family overlap with source transaction envelopes. `M227` couples snapshot offsets to the first live frontier, a related but different cutover boundary. |
| `M-U02`, `M-U40` | `MZ-016` | `MZ-14`, `MZ-15`, `MZ-49` | `M229` | Schema compatibility and registry admission overlap directly. Avro/Protobuf adapters and drift quarantine add format-specific decoding and failure policy; they are not duplicates of the compatibility plan or registry. |
| `M-U27`, `M-U34`, `M-U47` | `MZ-010` | `MZ-24`–`MZ-26` | `M201`–`M205` | Logical publication, acknowledged cancellation/resume, and progress-only frames cover replay, consumer state, and metadata delivery. `M201`/`M202` overlap progress and durable resume; snapshot-free starts, bounded tails, and deterministic ordering remain separate subscription semantics. |
| `M-U18`, `M-U43` | `MZ-011`, `MZ-012` | `MZ-20`–`MZ-23` | `M231`–`M234` | Exactly-once sink checkpoints and upstream backpressure share sink lifecycle. Output identity, transaction ownership, retry audit, adaptive batching, and pending-output limits remain separate acceptance paths. |
| `M-U11`, `M-U12`, `M-U45` | `MZ-024`, `MZ-025` | `MZ-32`, `MZ-33` | `M214`, `M238` | Arrangement reuse advice, explain annotations, and join-index selection are related to cost scoring and cross-plan metadata reuse. Advisory ranking, physical arrangement sharing, exact plan-step annotation, and actual planner rewrites are distinct; opt-in advice does not establish automatic plan selection. |
| `M-U13` | `MZ-024`, `MZ-044` | `MZ-32` | `M238` | Cardinality estimates inform costed explain and arrangement choice, but estimates are not the same as arrangement advice or filter-pushdown explain output. Preserve unknown estimates where statistics are absent. |
| `M-U35`, `M-U36` | `MZ-003`, `MZ-017`, `MZ-022` | `MZ-01`, `MZ-34` | `M223`, `M224`, `M237` | Snapshot readiness, arrangement hydration progress, parallel hydration, index readiness, and lazy hydration share readiness state. Wait/admission APIs, worker scheduling, durable progress, and first-reader triggering have different owners and cancellation rules. |
| `M-U14`, `M-U16` | `MZ-042`, `MZ-043` | `MZ-42`, `MZ-46` | `M235`, `M236` | Object dependency catalogs describe graph state; invalidation and selective refresh act on it. Transactional view DDL and schema barriers add atomic mutation semantics, so catalog visibility, refresh planning, and DDL commit remain separate capabilities. |
| `M-U26`, `M-U37` | `MZ-027` | `MZ-04`, `MZ-27`, `MZ-43` | `M242`–`M245` | The metrics catalog, per-arrangement compaction diagnostics, memory estimates, frontier lag, and operator progress share observability. Their dimensions, retention bounds, and scrape APIs differ; one metric family does not subsume the others. |
| `M-U08`, `M-U10`, `M-U33` | `MZ-004`, `MZ-005` | `MZ-02`–`MZ-04`, `MZ-27` | `M210`–`M212` | Temporal join compaction, adaptive recommendations, as-of leases, read holds, and logical compaction share safe-frontier constraints. Recommendation policy, lease lifetime, compaction admission, and since/upper-frontier visibility remain distinct. |
| `M-U23`, `M-U24` | `MZ-019` | `MZ-34` | `M221` | Per-cluster admission and workload priorities relate to compute isolation and bounded index-build admission. Build scheduling is not query admission; legacy FIFO defaults, priority fairness, and independent resource pools retain separate gates. |
| `M-U30` | `MZ-037` | `MZ-31` | `M216` | The weighted incremental Top-K operator is the shared implementation family. Its planner/arrangement wiring remains open and is not implied by the operator or the checked catalog rows. |
| `M-U06`, `M-U07`, `M-U28`, `M-U29`, `M-U31` | `MZ-034`–`MZ-036`, `MZ-039`, `MZ-040` | `MZ-28`, `MZ-29`, `MZ-40`, `MZ-41` | `M215` | Differential windows, late-data policy, monotonicity proofs, recursive maintenance, and retractable aggregates share signed-update and incremental-maintenance concepts. `M215` links only the join-maintenance portion; temporal joins, generic negative diffs, recursive fixpoints, and delta joins remain distinct operator semantics. |

Round 2 `M221`–`M237` remain open in their source checklist; their related
Product Idea Gaps or Engine Ideas entries do not close them. This first pass
classifies links, not implementation eligibility. Source checkbox reconciliation
and exact owner/test/benchmark review are still required before counting unique
open optimizations.

## Materialize cross-catalog links — remaining rows

This second pass covers the other 12 Product Idea Gaps Materialize rows. These
are direct or adjacent links only; where the catalogs have no exact counterpart,
the note preserves the distinction rather than treating a related row as a
replacement.

| Product Idea Gaps row | Related Engine Ideas rows | Related Backlog rows | Related Round 2 rows | Crosswalk note |
| --- | --- | --- | --- | --- |
| `M-U15` | `MZ-007`, `MZ-010` | `MZ-18`, `MZ-25`, `MZ-43` | `M201`, `M202`, `M242`, `M245` | The source-status catalog reports readiness, frontier, lag, and bounded error state. Freshness rejection, subscription progress, and operator metrics consume or expose related state but do not provide the same one-call source-status contract. |
| `M-U20` | `MZ-048` | `MZ-19` | — | Secret/connection metadata and connector credential rotation overlap directly at versioned secret handoff. Connector pause/resume is adjacent lifecycle state; values, rotation policy, and external secret-manager ownership remain distinct. |
| `M-U21` | `TT-038` | `TR-47` | `T241` | Role hierarchy, namespace ownership, and inherited membership are related to object-grant authorization and per-space RBAC. The scoped object grants do not replace parent-role inheritance or namespace lifecycle. |
| `M-U25` | `CH-031` | `CH-04` | `C234`, `C235` | Durable redacted query history directly overlaps retained query-log rows. Stage and task profilers are adjacent observability, not persistent query-history storage. |
| `M-U32` | — | — | `C214` | UDF purity metadata is adjacent to resource-bounded WebAssembly UDF execution. Determinism/purity eligibility and sandbox resource limits are independent safety properties. |
| `M-U38` | `MZ-001` | `MZ-01`, `MZ-05` | `M225`, `M226` | The part catalog, durable persist shards, persisted collections, and sealed runs share immutable durable-state storage. `M-U38` tracks active/quarantined part metadata and checksums; shard leases, consensus, and run lookup have separate ownership and recovery requirements. |
| `M-U39` | `MZ-024`, `MZ-025` | `MZ-32`, `MZ-33` | `M238` | Partition/order declarations inform source-side pruning and explain output. Arrangement key scoring, sharing, and index recommendations are related physical-planning advice, not source adapter declarations or automatic pruning. |
| `M-U41` | `MZ-013`, `MZ-014`, `MZ-015`, `MZ-016` | `CH-10`, `MZ-16` | `C204`, `M228` | Webhook payload-fingerprint deduplication is related to mutation tokens, source offsets, and idempotency-token propagation. TTL conflict detection and payload privacy differ from transaction offset checkpoints and downstream token propagation. |
| `M-U44` | `MZ-012`, `MZ-043` | `MZ-45` | `M231`, `M232` | A common visibility version across dataflows is related to sink transactions and transactional DDL dependencies. Cross-dataflow read visibility is not the same as atomic source-to-sink publication or catalog mutation. |
| `M-U46` | `MZ-049` | `MZ-26` | `M202`, `M227` | Differential HDF1 export/import and atomic frontier application are related to resumable snapshot export and exact-frontier subscription snapshots. Delta transfer, immutable full-snapshot publication, and source-offset/live-frontier cutover retain different formats and recovery contracts. |
| `M-U48` | `MZ-007`, `MZ-013`, `MZ-046` | `MZ-07`, `MZ-19`, `MZ-49` | `M228`, `M230` | Bounded retry/backoff and quarantine are adjacent to stale-read rejection, source checkpoints, frontier cancellation, backpressure, lifecycle pause/resume, drift quarantine, and exactly-once restart. These existing controls do not implement the source-health remediation policy or its retry-storm acceptance gate. |
| `M-U49` | `MZ-043` | `MZ-48` | — | The dependency-aware validate/dry-run/apply/rollback runner is related to versioned catalog-manifest migration and transactional DDL dependencies. A procedural migration runner does not itself supply durable manifest history, locks, or mixed-version rollout policy. |

Together the two tables classify all 50 Materialize Product Idea Gaps rows against
at least one exact or adjacent catalog row. This does not complete the global
crosswalk: remaining Engine Ideas and Backlog rows still need owner, test,
benchmark, failure, and overlap reconciliation, and Round 2 `M221`–`M237` remain
open. No unique eligible-optimization count is claimed.

## Tarantool cross-catalog links — first pass

The Product Idea Gaps catalog has 53 Tarantool rows with non-contiguous IDs;
there is no `T-U01` source row, so no entry is inferred for that label.
The identifiers below retain their source prefixes: Engine Ideas `TT-`, Backlog
`TR-`, Round 2 `C`/`M`/`T`, and Redpanda `RPD-`.

| Product Idea Gaps row | Related rows in other catalogs | Crosswalk note |
| --- | --- | --- |
| `T-U02` authenticated compact peer daemon integration | Backlog `TR-43a`, `TR-43b`, `TR-44`, `TR-51`; Round 2 `T238`–`T240`; Redpanda `RPD-017` (adjacent) | These rows cover compact-peer request batching, prepared calls, frame-buffer reuse, cancellation, compression negotiation, and borrowed wire views. They do not replace T-U02's listener lifecycle, mandatory authorization, optional TLS, admission bounds, handshake deadlines, and shutdown contract. A measured request-path saving is not proof that the daemon is safe to enable by default. |
| `T-U03` stored procedure registry | Round 2 `C214` (adjacent) | `C214` bounds WebAssembly UDF execution; T-U03 registers named/versioned procedures and bounds calls. Resource isolation and procedure lookup/authorization are separate capabilities. Do not count the registry as a sandbox. |
| `T-U04` sandboxed stored Lua/runtime functions | Round 2 `C214` | Both concern bounded user-code execution, but C214's Wasm UDF is not Lua-compatible and does not replace T-U04's bytecode runtime. T-U04 remains slower than direct Go and its SQL LuaJIT adapter remains build-tag gated; neither result establishes a faster default SQL function path. |
| `T-U05` session transaction settings | Backlog `TR-36`; Round 2 `T232` (open, adjacent) | `TR-36` enforces explicit read-only transactions, while open `T232` describes nested atomic rollback scopes. Neither supplies T-U05's session-local isolation/durability metadata, inherited timeout, and reset behavior. |
| `T-U06` replica-wide read-only enforcement | Engine `TT-043` (adjacent) | Both gate writes, but `TT-043` is a default-off maintenance-mode command gate; T-U06 also distinguishes external writes from internal replication and supports generation-fenced operator override. Keep their scope and transport-integration requirements separate. |
| `T-U07` replica lag/RPO status object | Engine `TT-006`; Backlog `TR-50` (adjacent); Round 2 `T205` | `TT-006` tracks hot-standby replay lag and `T205` reports LSN lag/throughput. T-U07 adds clock-independent RPO status and ordered batch construction. `TR-50` budgets asynchronous replication queue bytes, not replica lag or RPO. |
| `T-U08` snapshot plus exact WAL coordinate | Engine `TT-007`; Backlog `TR-10`; Round 2 `T206` (adjacent) | These share exact snapshot/journal-coordinate metadata. T-U08's online manifest and verifier do not perform the snapshot-plus-WAL join; catch-up, transfer, and topology activation belong to T-U09/TT-007. |
| `T-U09` snapshot-plus-WAL join bootstrap | Engine `TT-006`, `TT-007`; Backlog `TR-03`, `TR-10`; Round 2 `T206` | Direct snapshot/bootstrap overlap with TT-007 and T206. Keep continuous hot-standby replay (`TT-006`) and the promotion catch-up barrier (`TR-03`) distinct from T-U09's bounded join state machine, restart checkpoint, and caller-owned transfer/publication. |
| `T-U10` journal-wide synchronous write quorum | Engine `TT-004`; Backlog `TR-02`; Round 2 `T201` | These share `JournalWriteQuorum`; T201 adds a per-space policy selector and TR-02 covers public write-quorum integration. Count the quorum primitive once while preserving the distinct per-space selection, transport, durability, and caller-integration gates. |
| `T-U11` per-space conflict policy | Engine `T056`; Backlog `TR-06`; Round 2 `T210`, `T229` (open) | `TR-06` is the same bounded `ConflictPolicyRegistry` and `T056` supplies deterministic conflict ordering, so count the registry once. It is not wired into the current replication write path; its default/priority medians are 17.02/22.10 ns versus 2.624 ns for the direct LWW resolver, all with zero allocations. Open `T210` master-master context and `T229` before-replace hooks are additional integration contracts, not present optimizations. See [benchmark history](BENCHMARK.md#t-u11-per-space-conflict-policy) and [caller audit](GOAL_PROGRESS.md#L16108). |
| `T-U12` automatic failover workflow | Engine `T057`, `T059`, `T067`; Backlog `TR-01`, `TR-03`; Round 2 `T202`–`T204` | These cover complementary stages of failover safety: leader election, lease/fencing, caught-up promotion, supervised override, and read-only admission. T-U12 validates observations/quorum and proposes a deterministic candidate; consensus transport, old-source fencing, and topology publication remain caller-owned. Its default-off policy evaluation is 84.53 ns against a 0.482 ns eligibility lower-bound control, not an end-to-end speedup. See [benchmark history](BENCHMARK.md#tu12-automatic-failover). |
| `T-U13` durable cluster membership | Engine `T053`–`T055`; Backlog `TR-01`, `TR-03`; Round 2 `T206`, `T207` (same journal), `M225`, `M226` (open, adjacent) | T-U13 and T207 share `hatTopology.MembershipJournal`; T207 adds fenced eviction/rejoin records to that membership history. Bootstrap and catch-up rows describe surrounding recovery stages. Open M225/M226 concern shard leases and durable consensus metadata, not this journal API. Consensus authorization, cross-node quorum, and retention beyond the configured window remain outside the journal. See [benchmark history](BENCHMARK.md#t-u13-durable-cluster-membership) and [duplicate-journal rejection](GOAL_PROGRESS.md#L34368). |
| `T-U14` VShard bucket map and migration | Engine `T072`–`T075` (deferred); Backlog `TR-49` (adjacent); Round 2 `M225`, `M226` (open, adjacent); Redpanda `RPD-019` (adjacent) | T-U14 plans fenced bucket ownership/catch-up/cutover but leaves data transfer and topology publication to callers. TR-49 migrates queue partitions, while RPD-019 schedules work across skewed partitions; neither implements VShard ownership migration. Planning costs 2.02x CPU, 1.34x bytes, and 2.81x allocations versus a bare bucket diff, so it is control-plane functionality, not a routing-path optimization. A duplicate coordinator proposal was rejected; do not retry it unchanged. See [benchmark history](BENCHMARK.md#t-u14-vshard-bucket-migration) and [disposition](GOAL_PROGRESS.md#L42730). |
| `T-U15` named space catalog | Engine `C154b`; Backlog `MZ-48`, `TR-46`; Round 2 `T228` (open) | `C154b` applies validated named-space DDL atomically, and MZ-48 persists migrations of the same `SpaceCatalog` metadata. TR-46 negotiates schema/DDL capabilities and T228 proposes compatible tuple versions; neither supplies T-U15's named definitions, constraints, or index declarations. SQL/index construction and row-format migration remain caller-owned. See [catalog measurements](BENCHMARK.md#t-u15-named-space-catalog). |
| `T-U16` selectable memtx-style row engine | Engine `T002`; Backlog `TR-12`; Round 2 `T215` (open); Redpanda `RPD-005` (adjacent) | T215 proposes per-space memtx versus on-disk selection; TR-12 plans movement of storage parts and does not provide row-engine selection. RPD-005's sorted historical ranges are not a mutable in-memory row engine. The opt-in Memtx table scans 6.49x faster than the locked-map control but point lookup is 1.50x slower; construction is 2.10x slower and allocates 1.78x the bytes and 21 versus 17 allocations. It is workload-specific, not a general speedup. See [benchmark history](BENCHMARK.md#t-u16-selectable-memtx-style-row-table). |
| `T-U17` selectable vinyl-style LSM engine | Engine `T002`, `T014a`, `T015a`; Backlog `TR-12`–`TR-14`; Round 2 `T216` (open); Redpanda `RPD-004`, `RPD-005` (adjacent) | T002 supplies the existing Pebble-backed durable LSM path. T014a caps queued compaction bytes and T015a caps remote-part loaders; neither provides an embedded LSM. TR-13 schedules caller-supplied compaction debt and TR-14 adds optional Bloom filters, also distinct from T-U17's per-space Vinyl engine. RPD-004/005 concern remote object-run layout, not embedded sorted runs. Current opt-in `LSMTable` benchmarks show 36.8x slower point reads and 1.30x slower hot upserts than map controls; do not present it as a general cache optimization. The sealed-run branch candidate is separately rejected for missing prerequisites and read cost; do not retry unchanged. See [benchmark history](BENCHMARK.md#t-u17-selectable-vinyl-style-lsm-table) and [rejection](GOAL_PROGRESS.md#L42641). |
| `T-U18` explicit volatile cache engine | Backlog `CH-08`; Redpanda `RPD-015`, `RPD-018` (adjacent) | T-U18 is a generic bounded key/value LRU with lazy TTL. CH-08 and RPD-015 cache whole remote parts and do not provide its key/value semantics; RPD-018 shares a per-instance remote-cache budget rather than a generic volatile engine. Current hot `Get`/`Set` are 2.25x/1.64x slower than a plain map, with zero timed allocations; keep this as an opt-in capability, not a speedup. See [benchmark history](BENCHMARK.md#t-u18-volatile-cache) and [matched-control correction](GOAL_PROGRESS.md#L33388). |
| `T-U19` durable tuple field-operation journal | Engine `C036`, `T033`, `T042`, `T055`; Backlog `CH-10`, `MZ-20`; Round 2 `T206` (adjacent) | These share durable replay, idempotency, or checkpoint concerns, but T-U19 records bounded tuple `SET`/`SPLICE`/`ADD` operations and applies them atomically; command journals, SQL mutation tokens, sink checkpoints, and replica bootstrap use different owners and recovery identities. Its in-memory append is 7.2x slower than direct tuple mutation and adds 678 B/6 allocations; file-backed durability is an explicit recovery cost, not a default-path optimization. A second stateful-journal candidate was rejected as duplicate; do not retry unchanged. See [benchmark history](BENCHMARK.md#t-u19-durable-tuple-field-operation-journal) and [duplicate disposition](GOAL_PROGRESS.md#L33759). |
| `T-U20` online space upgrade | Engine `C154`, `C155`; Backlog `MZ-46`, `MZ-48`, `TR-46`; Round 2 `T228` (open) | T-U20 converts per-record formats with dual-format reads and bounded batches. C154/MZ-46 coordinate replica or dataflow schema rollout, MZ-48 migrates catalog manifests, C155/TR-46 gate protocol compatibility, and T228 covers tuple schema versions; these are related migration boundaries, not the row-conversion engine. Current hot `Get`/`Set` are 1.77x/2.16x slower than map controls. A prior conversion benchmark compared unlike setup paths and is not valid evidence; see [current benchmark](BENCHMARK.md#t-u20-online-space-upgrade) and [comparison warning](GOAL_PROGRESS.md#L37477). |
| `T-U31` fiber channels and conditions | `TR-40` cancellation propagation into fibers | Related, not duplicate: T-U31 supplies scheduler-owned bounded channels and park/wake coordination; TR-40's adopted portion propagates caller or pool-shutdown cancellation/deadlines through peer-pool and compact-session calls. The coordination primitive and request-lifecycle propagation have separate owners and costs. See [T-U31](TU31_FIBER_CHANNELS_AND_CONDITIONS.md), [peer-pool cancellation](PEER_CALL_CANCELLATION.md), and [compact-session cancellation](T240_COMPACT_REQUEST_CANCELLATION.md). |
| `T-U32` fiber-local storage | `TR-39` fiber-local allocation pools and context | Direct overlap on fiber-local context: `T-U32` already implements opt-in, generation-safe `hatFiber.Local[T]`. Its repeated Set/Get benchmark is 1.27x faster than a preallocated map with zero allocations, while setup at 64 slots is 1.48x slower. This does not measure replacing `sync.Pool`; there is no non-test `NewLocal` caller or matched pool workload. Keep only the allocation-pool residual parked until a named production hot path and lifecycle/memory gate are identified. See [T-U32](TU32_FIBER_LOCAL_STORAGE.md), [TR-39 source table](INSPIRATION_BACKLOG.md#tarantool-58-candidates), and [benchmark history](BENCHMARK.md#t-u32-fiber-local-storage). |
| `T-U33` function grants | `TR-47` role and object-grant authorization | Adjacent, not duplicate: T-U33 adds an optional function-identity selector to `RoleCatalog`; TR-47 adds an optional cache-object/SQL-source selector to `Policy.AuthorizeObject`. These constrain different authorization dimensions and expose separate APIs. The recorded selector benchmarks measure security-feature overhead, not optimization wins. See [T-U33](TU33_FUNCTION_GRANTS.md), [TR-47](TR047_OBJECT_GRANTS.md), and [TR-47 benchmark history](BENCHMARK.md#tr-047-object-scoped-rbac-grants). |
| `T-U34` per-space WAL sync policy | `TR-07` adaptive WAL group-commit and fsync policy | Related, not duplicate: TR-07 changes the group-commit collection window under queued-writer pressure; T-U34 resolves a named space's periodic, immediate, or disabled sync policy and does not wire the resolver into append/fsync. TR-07's matched workload measured 1.12x faster adaptive commits with the same 89 allocations per round. T-U34's resolver is 1.80x slower than a direct-map lookup, and its clean end-to-end baseline could not compile; make no journal-throughput claim. Keep T-U34's previously rejected durability-changing attempts closed. See [TR-07 benchmark history](BENCHMARK.md#tr-007-adaptive-wal-group-commit), [T-U34 benchmark history](BENCHMARK.md#t-u34-per-space-wal-sync-policy-registry), and [T-U34 rejection history](GOAL_PROGRESS.md#L41819). |
| `T-U35` WAL encryption and key rotation | `TR-08` WAL encryption and key-rotation metadata | Exact overlap: both rows refer to the same opt-in authenticated AES-GCM journal-frame implementation, key IDs, mixed legacy compatibility, keyring rotation, and encrypted checkpoint installation in [TR-08](TR008_WAL_ENCRYPTION.md). Count this implementation once; its crypto cost is a security tradeoff, not a behavior-preserving speed optimization. See [TR-08 benchmark history](BENCHMARK.md#tr-08-wal-encryption-and-key-rotation). |
| `T-U36` snapshot rotation policy | `TR-09` incremental snapshot chains | Related, not duplicate: TR-09/TT-008 provide content-addressed chain creation and safe chain/count-retention planning; T-U36 adds optional time/journal-delta cadence and unique-byte retention around the existing repository writer. The rotation decision costs 16.67 ns versus a 9.348 ns inline control (both zero allocation), paid only by the backup scheduler, so it is an operational feature rather than a cache/write-path speedup. See [T-U36](TU36_SNAPSHOT_ROTATION.md), [TR-09 source table](INSPIRATION_BACKLOG.md#tarantool-58-candidates), [T-G22 chain planner](T22_INCREMENTAL_BACKUP_CHAIN.md), [TT-008](TT008_INCREMENTAL_SNAPSHOT_CHAINS.md), and [T-U36 benchmark history](BENCHMARK.md#t-u36-snapshot-rotation-policy). |
| `T-U37` replica applier throttling | `TR-50` rate-aware WAL and replication backpressure | Related, not duplicate: T-U37 paces ordered replica apply batches by entry rate; TR-50 admits asynchronous replication jobs by estimated resident bytes and retains durable jobs in the outbox when the byte budget is full. One controls consumer replay rate, the other producer-side queue memory. Keep their lag/throughput and foreground-memory gates separate. See [T-U37](TU37_REPLICA_APPLIER_THROTTLE.md) and [TR-50](TR050_REPLICATION_BYTE_BACKPRESSURE.md). |
| `T-U38` conflict introspection stream | `TR-06` conflict-resolution hooks; `TR-48` audit sampling/export | Related, not duplicate: TR-06 selects conflict outcomes and TR-48 samples or exports audit events; T-U38 keeps bounded, digest-only conflict decision history with replay and snapshots, without changing resolution policy or providing audit export. CIF1 snapshot encode/decode is 6.36x/21.0x faster and 2.47x smaller/26% fewer allocations than JSON, but explicit recording costs 13.1x direct resolution and is paid only when diagnostics are requested. This is a diagnostic codec result, not a replication throughput win; no in-repo production caller was found. The separate T-U38 owned-string-arena v1/v2 A/A was closed for unstable controls; do not retry it unchanged ([closure](GOAL_PROGRESS.md#L49545)). See [T-U38](TU38_CONFLICT_INTROSPECTION.md), [TR-06](CONFLICT_POLICY.md), [TR-48 source table](INSPIRATION_BACKLOG.md#tarantool-58-candidates), and [benchmark history](BENCHMARK.md#t-u38-conflict-introspection-stream). |
| `T-U39` space-level changefeed | `TR-42` streaming cursors with backpressure | Related, not duplicate: T-U39 is a typed in-process feed with schema identity, payload-copy isolation, bounded event replay, and consumer checkpoints. TT-040 instead streams committed journal records for an exact key with global journal sequences; MZ-010 adds journal-tail and SQL subscriptions, while TR-42 covers ordered cursors. The T-U39 benchmark costs 110.6 ns/op, 32 B, and two allocations to publish without subscribers versus a 1.019 ns direct-append control; one subscriber costs 230.3 ns/op, 64 B, and four allocations. This optional feature does not make the append path faster, and no in-repo production caller was found. See [T-U39](TU39_SPACE_CHANGEFEED.md), [TT-040](TT040_SPACE_CHANGEFEED.md), [MZ-010 source row](ENGINE_IDEAS.md#L95), [TR-42 source table](INSPIRATION_BACKLOG.md#tarantool-58-candidates), and [benchmark history](BENCHMARK.md#t-u39-named-space-changefeed). |
| `T-U40` tuple format version negotiation | `TR-20` versioned tuple boundaries; `TR-46` schema and DDL discovery protocol | Related, not duplicate: T-U40's HTF1 advertises tuple name, version, and physical-shape fingerprints and chooses an exact common format; TR-20's HTV1 validates a tuple's logical schema version at a boundary, while TR-46's HSD1 advertises protocol, schema, and DDL capabilities. HTF1 marshal/unmarshal measured 4.5x/24.6x faster than JSON for the same values, but this is a codec/control-plane comparison, not an end-to-end or existing tuple-path speedup; no non-test caller of the capability exchange was found in current-primary source. The API remains opt-in and does not alter existing tuple validation or peer sessions. See [T-U40](TUPLE_FORMAT_NEGOTIATION.md), [TR-20](TR020_VERSIONED_TUPLE.md), [TR-46](TR046_SCHEMA_DDL_DISCOVERY.md), [TR-20 benchmark history](BENCHMARK.md#tr-20-versioned-tuple-boundaries), and [TR-46 benchmark history](BENCHMARK.md#tr-46-schema-and-ddl-discovery-protocol). |
| `T-U41` snapshot-consistent iterator cursors | `TR-42` streaming cursors with backpressure | Direct implementation overlap: T-U41 names the existing zero-copy `OrderedIndex.SnapshotCursor`, which TR-42 already lists among its adopted cursor primitives; count this implementation once. The generic net.box cursor protocol remains unimplemented. The existing C220 small-vector seek fast paths measured 1.06x–1.29x faster for one- and two-entry cursors with zero allocations before and after; larger vectors retain `sort.Search`. See the [cursor implementation](hat/hatDataStructure/ordered_snapshot_cursor.go), [cursor tests](hat/hatDataStructure/ordered_snapshot_cursor_test.go), [TR-42 source table](INSPIRATION_BACKLOG.md#tarantool-58-candidates), and [seek benchmark history](BENCHMARK.md#ordered-snapshot-cursor-seek-fast-paths). |
| `T-U42` cursor `after` pagination contract | `TR-28` SQL keyset resume tokens; `MZ-24` resumable TAIL cursor tokens; `TR-42` streaming cursors with backpressure | Direct existing-capability overlap with TR-42: its adopted portion already includes signed cursor pagination, while the generic net.box cursor protocol remains open. T-U42's HPT1 codec binds an opaque key to caller-supplied namespace/schema and expiry; TR-28 signs a SQL cursor carrying query/partition state, and MZ-24's HCT1 journal cursor binds a sequence to journal identity and uses compaction/secret rotation for invalidation without its own expiry. MZ-24 uses `hatDataStructure.CursorTokenCodec` in the monitoring caller; the separate `hatPagination.Codec` has no current-primary non-test caller, but preserve both public APIs because their token payloads and expiry contracts differ. T-U42's binary encode/decode medians are 307/313 ns with five allocations; URL-safe forms are 445/405 ns with seven/six allocations. Its 272 ns unsigned JSON encoder baseline is not comparable for authentication, expiry, or pagination correctness. Prior HMAC-state pooling already reduced binary encode/decode from about 750/698 ns and 11/10 allocations to 307/313 ns and five/five allocations. The older T-U42 benchmark's approximately 673 ns, nine-allocation results measure the separate HCT1 `hatDataStructure.CursorTokenCodec`, not a baseline for the later HPT1 `hatPagination.Codec` results. The separate streamed `EncodeText` candidate failed its allocation gate (8 versus 7 allocations), and the stack `DecodeText` candidate failed (9 versus 6); do not retry either unchanged ([encode closure](GOAL_PROGRESS.md#L3272), [decode closure](GOAL_PROGRESS.md#L3249)). The caller still owns strict ordering and applying the decoded key. See [T-U42](TU42_CURSOR_TOKENS.md), [TR-28](TR028_AUTHENTICATED_KEYSET_TOKENS.md), [MZ-24](MZ024_JOURNAL_CURSOR.md), [journal cursor implementation](hat/hatCache/journal_cursor.go), [TR-28 benchmark history](BENCHMARK.md#tr-028-authenticated-sql-keyset-cursor-tokens), [MZ-24 benchmark history](BENCHMARK.md#mz-024-signed-journal-tail-cursors), [the earlier HCT1 benchmark](BENCHMARK.md#t-u42-cursor-pagination-token), and [the HPT1 benchmark](BENCHMARK.md#t-u42-cursor-continuation-tokens). |
| `T-U43` per-space memory quotas | `TR-50` rate-aware WAL and replication backpressure | Related, not duplicate: T-U43 reserves caller-declared logical bytes for one named storage space; [CH-U24](PRODUCT_IDEA_GAPS.md#L46) charges typed-table rows during mutations, [C231](C231_MEMORY_ADMISSION.md) budgets queued/in-flight work by workload class, and TR-50 admits estimated replication-job bytes. [TT-033](TT033_FIBER_QUOTAS.md) limits retained fibers and cooperative steps, while CH-029/`SQLQuotaRegistry` limits query count, result bytes, and execution time; these are different resources and owners. `SpaceMemoryQuota` has no current-primary non-test caller, so no storage integration or production speedup is evidenced. Its feature-doc microbenchmark measures direct reserve/release at 4.33 ns and registry lookup plus reserve/release at 29.08 ns, both zero allocation; these are API costs, not a before/after win. The declared-byte estimate does not account for all heap/RSS, and the default path does no work because existing code does not use the API. See [T-U43](SPACE_MEMORY_QUOTA.md), [CH-U24 design](CHU24_TYPED_TABLE_MEMORY_BUDGET.md), [CH-029 quota design](QUERY_QUOTA.md), [TR-50 design](TR050_REPLICATION_BYTE_BACKPRESSURE.md), [C231 benchmark history](BENCHMARK.md#c231-workload-memory-admission), [CH-U24 benchmark history](BENCHMARK.md#ch-u24-typed-table-memory-budget), and [TR-50 benchmark history](BENCHMARK.md#tr-050-rate-aware-replication-byte-backpressure). |

| `T-U44` slab fragmentation diagnostics | `RPD-016` explicit buffer size classes | Related, not duplicate: T-U44 reports process-wide heap reuse and allocator counters; RPD-016 changes allocation reuse for a measured buffer-size distribution. The older `hatMetrics.ReadHeapFragmentationReport` reads `runtime.MemStats`, including allocator metadata; the newer `hatMemoryStats` API uses `runtime/metrics` and bounded ratios. These are overlapping diagnostic APIs with different fields, and no in-repo non-test caller was found for either. The direct `MemStats` report medians (19.614/19.116 us) overlap with zero allocations and are not a speedup. `hatMemoryStats.Compute` and `Snapshot` cost 12.21 ns/0 B/0 alloc and 596.7 ns/208 B/1 alloc; these are API costs, not before/after improvements or size-class evidence. The recorded T-U44 failures concern runner/setup/allowlist regressions, not a rejected production-performance candidate. Keep RPD-016 size classes conditional on a named owner and measured size distribution; process-wide heap totals cannot establish per-class fragmentation. See [T-U44 source row](PRODUCT_IDEA_GAPS.md#L179), [RPD-016](REDPANDA_IDEAS.md#L55), [MemStats implementation](hat/hatMetrics/t044_heap_fragmentation.go), [runtime-metrics implementation](hat/hatMemoryStats/report.go), [MemStats benchmark history](BENCHMARK.md#t-u44-heap-fragmentation-diagnostics), [runtime-metrics benchmark history](BENCHMARK.md#t-u44-memory-fragmentation-diagnostics), and [runner history](GOAL_PROGRESS.md#L30337). |

| `T-U45` per-space operation statistics | `TR-15` persistent filter and read-amplification telemetry; `MZ-43` per-operator frontier lag metrics | Related, not duplicate: T-U45 records caller-supplied read/write/delete/scan operations, outcomes, bytes, and summed latency for bounded space/index names. TR-15 exposes Pebble filter/read counters, while MZ-43 exposes operator frontier progress; Round 2 M242 reports SQL operator updates/batches/frontiers and T205 reports replication LSN lag/throughput. Sibling T-U46 also counts exact index operations/hits/misses, but adds approximate cardinality and sampled posting/hot-key data; count shared counters once. Current-primary searches found no in-repo non-test caller for `SpaceOperationStatsRegistry`, matching the earlier owner screen. `SPACE_OPERATION_STATS.md` reports five-run medians of 11.42 ns/0 B/0 alloc for direct `Record` and 17.17 ns/0 B/0 alloc through registry `Record` (1.50x, 5.75 ns added for name lookup); `BENCHMARK.md` has no T-U45 section, and these package-only figures do not measure a caller or query-path effect. No failed T-U45 production-performance candidate was found. Keep the API opt-in until a bounded production owner is identified; its cost measurements are not a performance improvement. See [T-U45](SPACE_OPERATION_STATS.md), [T-U46 source row](PRODUCT_IDEA_GAPS.md#L181), [T-U46](TU46_INDEX_STATS.md), [TR-15](TR015_PERSISTENT_FILTER_TELEMETRY.md), [MZ-43](MZ043_OPERATOR_FRONTIER_LAG.md), [M242](M242_OPERATOR_METRICS.md), [T205](T205_REPLICATION_LAG_METRICS.md), [TR-15 benchmark](BENCHMARK.md#tr-015-persistent-filter-and-read-amplification-telemetry), [MZ-43 benchmark](BENCHMARK.md#mz-043-operator-frontier-lag), [M242 benchmark](BENCHMARK.md#m242-per-operator-metrics), [T205 benchmark](BENCHMARK.md#t205-replication-lag-and-apply-throughput), and [the earlier no-caller screen](GOAL_PROGRESS.md#L2438). |

| `T-U46` index cardinality/hot-key statistics | `T-U45` per-space operation statistics; `MZ-35` arrangement locality hints | Partial overlap with T-U45: both count index operations and hits/misses, so count those counters once; T-U46 adds a 64-register approximate-distinct estimate, sampled posting totals, maximum posting length, and bounded heavy hitters. Related, not duplicate, to MZ-35: T-U46 observes sampled index keys, while MZ-35 consumes caller-supplied arrangement-locality hints for advisory `EXPLAIN` selection; there is no connected producer/consumer path. The current-primary Go search found no non-test caller of `hatIndexStats.Tracker`. Its five-run package medians are 1.81 ns for a direct atomic counter reference, 9.34 ns for sampled `Observe`, 14.07 ns for every-key `Observe`, and 1.03 us/648 B/12 allocs for `Snapshot`; these are diagnostic API costs, not a behavior-equivalent comparison or production speedup. The live SQL planner separately consumes exact `HatTrie.SQLJSONIndexStats` rows/distinct-count/frequency data through `JSONIndexStatsResolver`; that is not a `Tracker` caller. MZ-35's locality-hint benchmark was 507.5 ns/80 B/4 allocs versus 464.9 ns/56 B/3 allocs without a hint (1.09x slower); it measures a distinct advisory selector path, not T-U46. The historical branch-only SHA `7ea19f5e4796fabac23a9eeaac75cc5e2cd08e0a` was rejected as superseded docs/build/runner work, not as a failed performance candidate; the distinct fused `hatDataStructure.IndexStats` scan remains closed under its measured regression. No T-U46 production change or query-path benefit is selected. See [T-U46 source row](PRODUCT_IDEA_GAPS.md#L181), [T-U46 guide](TU46_INDEX_STATS.md), [T-U45](SPACE_OPERATION_STATS.md), [MZ-35](MZ035_ARRANGEMENT_LOCALITY.md), [MZ-35 benchmark](BENCHMARK.md#mz-035-arrangement-locality-hints), [exact SQL statistics producer](hat/hatCache/sql_query.go#L1706), [SQL planner consumer](hat/hatSql/query.go#L8574), [T-U46 benchmark and rejection history](BENCHMARK.md#t-u46-index-cardinality-and-hot-key-statistics), [branch disposition](GOAL_PROGRESS.md#L46388), and [separate fused-scan failure](GOAL_PROGRESS.md#L25675). |

| `T-U47` cancellation/deadline propagation to peer calls | `TR-40` cancellation propagation into fibers | Direct existing-capability overlap for the peer-pool portion: both identify `ConnectionPool.DoWithLifecycleContext`. TR-40 also covers compact-session remote cancellation, which sends a best-effort request-cancel frame and is a separate protocol path; see T240. T-U28's connected/disconnected/post-drain events are also separate from handler-context cancellation. No non-test caller of `DoWithLifecycleContext` was found. Five-run package medians are 48.73 ns/0 B/0 allocs for legacy `Do`, 72.28 ns/0 B/0 allocs for lifecycle context with `context.Background()` (1.48x), and 434.5 ns/224 B/4 allocs for a cancelable context (8.92x); these costs do not measure real peer RPCs. The old branch tip `1fbd821defe19d0dd1fc14be6f7f91335412db5a` was rejected before candidate tests; its 1.25x CPU, 1.67x bytes, and seven-allocation enabled-path report is unverified and must not be retried unchanged. No default-path optimization is demonstrated. See [T-U47 source row](PRODUCT_IDEA_GAPS.md#L182), [TR-40 source row](INSPIRATION_BACKLOG.md#L192), [pool lifecycle context](PEER_CALL_CANCELLATION.md), [compact remote cancellation](T240_COMPACT_REQUEST_CANCELLATION.md), [T-U28 pool lifecycle events](TU28_CONNECTION_POOL_LIFECYCLE.md), [pool benchmark history](BENCHMARK.md#t-u47-peer-call-lifecycle-cancellation), and [the prior rejection](GOAL_PROGRESS.md#L41896). |

| `T-U48` idempotent remote-call retry policy | `TR-40` cancellation propagation; `TR-41` request multiplexing | Related, not duplicate: `RetryPolicy` composes method safety, bounded attempts, backoff, and callback-supplied identity; TR-40 supplies cancellation/deadlines, while TR-41 correlates transport calls but does not transmit mutation identity or deduplicate server effects. The Materialize M-U22 retry journal is also related but owns durable connector transaction intent/outcome replay, not generic RPC retries. No non-test current-primary caller of `RetryPolicy` was found. The saved five-sample callback medians are 0.49 ns/0 B/0 allocs direct, 6.11 ns/0 B/0 allocs for one policy attempt, and 24.18 ns/0 B/0 allocs for three attempts with injected zero-delay sleep; these are API costs, not network-path gains. The exact compact mutation integration test found duplicate application: the key/fencing token remained in the callback and were absent from `CompactPeerSession.Call` frames. Keep `HOLD-TU48-COMPACT-MUTATION-IDENTITY-001` closed unchanged; do not retry this compact mutation integration without negotiated identity transport and atomic, bounded server deduplication/fencing with replayable outcomes. No source or contract change is selected. See [T-U48 source row](PRODUCT_IDEA_GAPS.md#L183), [retry policy and safety gate](RETRY_POLICY.md#compact-peer-mutation-safety), [TR-40](INSPIRATION_BACKLOG.md#L192), [TR-41](INSPIRATION_BACKLOG.md#L193), [callback benchmark history](BENCHMARK.md#t-u48-idempotent-remote-call-retry-policy), and [the exact counterexample](GOAL_PROGRESS.md#L17435). |

| `T-U49` replica-set request hedging | `TR-55` single-replica read routing fast path | Direct existing-capability overlap: `hatReplication.ExecuteParallelReplicaRead` already supports first-success reads, delayed or immediate fan-out, failure-triggered fallback, and loser cancellation; T-U49 adds a separate generic candidate type, explicit maximum-attempt cap, and fallback observer. Neither coordinator has a current-primary non-test caller. TR-55 overlaps the singleton inline-call path, but its result contains a one-entry attempt slice; its 47.57 ns/48 B/1 allocation post-change measurement is not comparable to T-U49's 12.42 ns/0 B/0 allocation path, which returns no attempt report. The T-U49 slow-first test shows 5.12 ms/248 B/3 allocations sequentially versus 1.06 ms/1,070 B/13 allocations hedged: 4.81x lower latency for 4.31x more bytes and 4.33x more allocations. Its healthy-first path costs 1,167 ns/616 B/8 allocations. These are API microbenchmarks, not a production speedup; the existing [parallel/hedged benchmark](BENCHMARK.md#parallel-and-hedged-replica-reads) is a different coordinator and workload. TR-56 read quorum remains distinct because it waits for enough matching responses. Materialize C145's sequential `ReadReplicaSet.ExecuteWithRetry` is also adjacent but distinct: it retries after failure with classifier/backoff instead of overlapping in-flight reads. RP051's `hatReplication.hedged_read.go` resource/contract attempt is separate and remains closed; do not replay it unchanged or apply it as T-U49 evidence. No new code or routing change is selected without a named caller and explicit duplicate-load/consistency budget. See [T-U49 source row](PRODUCT_IDEA_GAPS.md#L184), [T-U49 guide](REPLICA_HEDGING.md), [existing coordinator](hat/hatReplication/parallel_replica_read.go#L53), [TR-55](TR055_SINGLE_REPLICA_READ_FASTPATH.md), [C144](INSPIRATION.md#L245), [C145](INSPIRATION.md#L246), [C145 guide](READ_REPLICA_RETRIES.md), [benchmark history](BENCHMARK.md#t-u49-replica-set-request-hedging), [TR-55 benchmark](BENCHMARK.md#tr-055-single-replica-read-routing-fast-path), and [the separate RP051 closure](GOAL_PROGRESS.md#L51673). |

The preceding 38-link Tarantool table adds `T-U02`–`T-U20` to the original
nineteen-row seed; it is not a completed Tarantool crosswalk. The original seed
contains one exact implementation overlap (T-U35/TR-08), one partial
fiber-local overlap (T-U32/TR-39), a second partial overlap for the shared
T-U45/T-U46 counters, four direct existing-capability overlaps
(T-U41/TR-42, T-U42/TR-42, the peer-pool portion of T-U47/TR-40, and T-U49's
existing replica-hedging path), and twelve related-but-distinct crosswalk rows.
The T-U46 row also records its separate related connection to MZ-35. The added
rows identify shared implementations in TR-06/T-U11, T202/T-U12,
T207/T-U13, and MZ-48/T-U15; the other links preserve adjacent ownership and
performance boundaries. At that checkpoint, fifteen of the 53 Tarantool rows
were not yet represented.

## Tarantool cross-catalog links — T-U21 through T-U30

This extension records the current owners, closest source rows, measured costs,
and known failed or superseded attempts before selecting any new optimization.
The rows below bring the first-pass Tarantool coverage to 48 of 53; five source
rows remain unrepresented: `T-U50` and `T-U52`–`T-U55`. This remains a semantic
crosswalk, not a unique eligible-optimization count.

| Product Idea Gaps row | Related rows in other catalogs | Crosswalk note |
| --- | --- | --- |
| `T-U21` versioned space migration manager | Engine `TT-030`, `TT-044`; Backlog `MZ-48`, `TR-49`; Round 2 `M225`, `M226` (adjacent); Redpanda `RPD-006` (adjacent) | `TT-030` atomically publishes catalog DDL and `TT-044` validates a schema copy; `MZ-48` versions persisted catalog manifests, `TR-49` migrates queue ownership, and `M225`/`M226` track shard leases and consensus metadata. None supplies T-U21's named-plan dependency, client-compatibility, pause/resume, and rollback state; `RPD-006` orders immutable object publication, a separate storage lifecycle. Five-sample lifecycle medians are 46.33 ns `Status` and 14.06 ns `Advance`, both allocation-free; snapshot decode is 4.261 us, 1,952 B, and 25 allocations. The earlier branch first failed date/timestamp checks (fixed during review), then failed to compile against missing current schema APIs; it was rolled back before candidate benchmarking. Do not retry unchanged. See [migration guide](TU21_VERSIONED_MIGRATION_MANAGER.md), [benchmark](BENCHMARK.md#t-u21-versioned-migration-manager), and [rollback record](GOAL_PROGRESS.md#L29631). |
| `T-U22` cross-index unique constraints | Engine `TT-025`; Round 2 `T227` (adjacent); Backlog `TR-23`, `TR-31` (adjacent) | `TT-025` validates and maintains one unique materialized index; T-U22 atomically checks several typed unique keys before a row mutation. `T227` is broader field validation, while `TR-23` builds expression indexes and `TR-31` selects access paths; none replaces cross-index admission. The registry costs 12.39 vs. 7.267 ns for ID lookup and 122.5 vs. 43.6 us for a 256-row build, using 113,416 vs. 58,440 B. A separate 9–64-constraint candidate panicked by slicing an eight-entry stack array too early, and a standalone string-key registry duplicated the existing generic API; neither should be retried unchanged. See [uniqueness guide](TU22_CROSS_INDEX_UNIQUENESS.md), [benchmark](BENCHMARK.md#t-u22-cross-index-unique-constraints), [correctness rejection](GOAL_PROGRESS.md#L39558), and [duplicate API rejection](GOAL_PROGRESS.md#L41319). |
| `T-U23` automatic multikey tuple indexes | Round 2 `T222` (same capability); Backlog `TR-53` (related posting storage), `TR-23` (adjacent); Engine `TT-023` (adjacent equality index) | `T222` proposes array-valued multikey indexes. `TR-53` reduces posting-list costs for functional, hash, conditional, and string multikey indexes; it does not establish that the typed tuple index uses that storage or supply its tuple extraction policy. The typed 100,000-item benchmark reports string lookup at 146.3 ns, 16 B, 1 allocation versus 88.95 ns and zero allocations for the string-index control; build is 4.078 ms, 2.437 MB, and 31,347 allocations versus 3.360 ms, 2.197 MB, and 21,347. The SQL JSON multikey query's 230.5x scan comparison is a different implementation and workload, not evidence for this typed API. The earlier branch review added only benchmark fixtures and compile evidence. See [typed multikey guide](TU23_TYPED_MULTIKEY_INDEX.md), [benchmark](BENCHMARK.md#t-u23-typed-tuple-multikey-index), and [baseline review](GOAL_PROGRESS.md#L55518). |
| `T-U24` conditional space indexes | Round 2 `T224` (same partial-index capability); Backlog `TR-23`, `TR-53` (shared expression/posting primitives); Engine `TT-027` (adjacent generated-column dependencies) | `T224` restricts an index by a validated predicate; `TR-23` indexes deterministic expressions and `TR-53` supplies shared posting storage, while `TT-027` orders generated-column evaluation. They do not provide the conditional catalog's readiness, generation fencing, and atomic replacement rebuild. Catalog `Upsert` and `LookupIDs` are 1.53x and 1.52x slower than direct-index controls, with the same allocations. The older SQL/materialized-source branch was rejected because it depends on absent parent-only APIs; keep that rejection separate from the current standalone catalog and do not retry the branch unchanged. See [catalog guide](TU24_CONDITIONAL_INDEX_CATALOG.md), [benchmark](BENCHMARK.md#t-u24-conditional-index-catalog), and [prerequisite rejection](GOAL_PROGRESS.md#L29980). |
| `T-U25` R-tree space integration | Engine `TT-021`; Backlog `TR-27`; Round 2 `T220` (same spatial capability) | These rows share R-tree spatial candidate search; T-U25 adds named definitions, automatic membership updates, planner metadata, and fenced atomic rebuild around the tree. At 1,024 points, catalog upsert/search cost 1.02x/1.04x direct R-tree operations with equal steady-state allocations; rebuild costs 1.240 ms, 336,536 B, and 314 allocations. This is a lifecycle capability, not a tree-throughput gain. No corresponding spatial row was found in the 31-row Redpanda catalog. See [catalog guide](TU25_RTREE_SPACE_CATALOG.md), [benchmark](BENCHMARK.md#t-u25-r-tree-space-catalog), [TT-021](ENGINE_IDEAS.md#L161), and [TR-27](INSPIRATION_BACKLOG.md#L179). |
| `T-U26` index hints and strategy inspection | Round 2 `T226` (same explicit-hint feature); Backlog `TR-31` (automatic selection, adjacent); Engine `MZ-023` (placement/explain, adjacent) | `T226` is the matching explicit hint/diagnostic proposal. `TR-31` ranks candidate indexes and explains fallback rather than honoring a caller-selected strategy; `MZ-023` reports cluster placement. The explicit `ExplainSQLIndexStrategy` path costs 518.3 ns, 600 B, and 4 allocations versus an 8.46 ns allocation-free selector control; ordinary selection does not pay this report-only cost. Current focused tests passed, while the full race baseline and candidate share pre-existing SUMROWS and merge-join failures. A separate exact branch commit with missing scripts and an unsafe push helper was rejected before application; do not treat its measurements as current evidence. See [hint guide](TU26_INDEX_STRATEGY_INSPECTION.md), [benchmark](BENCHMARK.md#t-u26-index-strategy-hints-and-inspection), [feature result](GOAL_PROGRESS.md#L31158), and [branch rejection](GOAL_PROGRESS.md#L45969). |
| `T-U27` prefix/config watchers over peer connections | `T-U50` (same `ConfigWatchLog` owner); Engine `MZ-010` (query/command subscriptions, adjacent); Backlog `TR-40`, Round 2 `T240` (cancellation, adjacent) | T-U27 adds prefix filtering to `ConfigWatchLog.Read`/`Wait`; T-U50's whole-stream cursor path shares the same bounded versioned log, but prefix filtering and cursor seeking are distinct operations. MZ-010 streams command/SQL changes rather than authenticated configuration versions. Reading 16 matches from 128 retained events costs 653.1 vs. 526.7 ns for whole-stream reading (1.24x), with identical 1,280 B and one allocation. A prior peer-watch candidate advanced the cursor before the caller applied events, allowing reconnect to skip unapplied changes; no acknowledgement cursor exists. Do not retry that protocol unchanged. See the [current prefix benchmark](BENCHMARK.md#t-u27-prefix-filtered-configuration-watch-replay), [cursor-ack rejection](BENCHMARK.md#rej-round34-tu27-config-watch-cursor-ack-001), [duplicate reconnect rejection](BENCHMARK.md#rej-tu27-peer-config-watch-reconnect-001), and the [T-U50 screen](GOAL_PROGRESS.md#L57564). The branch failures have no candidate timing result. |
| `T-U28` connection/schema lifecycle triggers | `T-U47` (shared `ConnectionPool` owner, distinct cancellation contract); Backlog `TR-40` and Round 2 `T240` (cancellation, adjacent); Engine `TT-029` (row-mutation triggers, adjacent) | T-U28 adds bounded connected/disconnected/post-drain events to the pool and compact sessions; T-U47's lifecycle context cancels calls and does not emit those events. Explicit event production costs about 1.23x on dial/close with 240 B and 5 allocations unchanged; reused idle connections remain allocation-free at 0.98x. A duplicate `NotifySchemaReloaded` wrapper was rejected because the existing public lifecycle registry already emits that event and no schema owner called the wrapper. See [lifecycle guide](TU28_CONNECTION_POOL_LIFECYCLE.md), [benchmark](BENCHMARK.md#t-u28-connection-pool-lifecycle), and [redundant-wrapper review](GOAL_PROGRESS.md#L33263). |
| `T-U29` stream transaction API | Engine `TT-031`, `TT-032` (transport streaming/multiplexing, adjacent); Backlog `MZ-17` (source transaction envelope, related); Round 2 `T240` (cancellation, adjacent) | The recovery ledger is separate from streaming command transport, request-ID multiplexing, and source transaction grouping; existing peer stream endpoints are unchanged unless callers opt into it. `LookupInto` costs 15.05 ns with no allocation versus defensive `Lookup` at 52.45 ns, 80 B, and one allocation. A persisted sync-on-commit transaction costs 1.656 ms, 3,224 B, and 44 allocations; the initial sync-every-mutation design cost 6.726 ms, 6,740 B, and 95 allocations. This is opt-in durability/recovery, not a faster stream path. See [recovery guide](TU29_DURABLE_STREAM_TRANSACTION_RECOVERY.md) and [benchmark](BENCHMARK.md#t-u29-durable-stream-transaction-recovery). |
| `T-U30` cooperative fiber scheduler | Engine `TT-033`, `TT-034` (same `hatFiber.Scheduler` owner, quotas/cancellation); Backlog `TR-54` and Redpanda `RPD-014`, `RPD-019` (different scheduling owners, adjacent); no matching Round 2 row | T-U30's stackless scheduler is a shared base for later fiber quota/cancellation APIs; TR-54 runs one compaction callback synchronously, while RPD-014/019 concern remote-maintenance concurrency and partition skew. The 256-task/eight-step benchmark is 22,508 ns, 0 B, and zero allocations versus 1.400 ms, 7,269 B, and 266 allocations for goroutines plus `Gosched`; this synthetic cooperative workload does not replace blocking goroutines, and defaults remain unchanged. A later duplicate Scheduler proposal broke T-U31/T-U32 compatibility and was rejected; the original close/requeue defect was fixed and its focused/race tests passed. Do not retry the duplicate scheduler. See [scheduler guide](TU30_COOPERATIVE_FIBER_SCHEDULER.md), [benchmark](BENCHMARK.md#t-u30-cooperative-fiber-scheduler), [correctness history](GOAL_PROGRESS.md#L3557), and [duplicate API rejection](GOAL_PROGRESS.md#L33308). |

The first-pass Tarantool crosswalk now covers 48 of 53 rows. Five rows remain
unrepresented (`T-U50`, `T-U52`, `T-U53`, `T-U54`, and `T-U55`); full owner,
test, benchmark, failure, and overlap reconciliation across the five catalogs
is still required before a unique eligible count can be reported.

## Tarantool cross-catalog links — T-U50 and T-U52 through T-U55

This completes the semantic row map for all 53 Tarantool ideas. It does not
deduplicate the five source catalogs or establish a fresh count of eligible
production optimizations.

| Product Idea Gaps row | Related rows in other catalogs | Crosswalk note |
| --- | --- | --- |
| `T-U50` cluster-wide configuration watch | `T-U27` (same `ConfigWatchLog` owner); Engine `MZ-010` (query/command subscription, adjacent); Backlog `TR-40` and Round 2 `T240` (cancellation, adjacent); no direct Redpanda match | `hatTopology.ConfigWatchLog` already provides an authenticated bounded version log, but has no non-test constructor caller and still scans retained events from the ring start. Prefix filtering from T-U27 and whole-stream cursor seeking are distinct read operations on the same owner. The prior indexed cursor object `bb59a7a3b740ee32d9c0b0a2da8c36161f2ba7e3` is absent from current primary, predates prefix reads, and is not safe to apply unchanged. The registered cursor A/A remains host-gated; see [T-U50 history](BENCHMARK.md) and [T-U50 progress](GOAL_PROGRESS.md). |
| `T-U52` per-peer adaptive breaker policy | Engine `TT-003` (route-cache cooldown, adjacent); Backlog `TR-45` (related breaker with different compact-session/replication owners); no matching Round 2 or Redpanda row | Current primary already has opt-in adaptive cooldown in `hatPeer.ConnectionPool`, but no non-test constructor caller was found. Its synthetic failing-dial benchmark reports 430.1 vs. 452.7 ns/op for adaptive versus fixed cooldown, with 224 B/op and 4 allocations in both; reduced probes trade off slower recovery detection. A different rejected `hatReplication` branch policy cost 6.20x for admission and 1.70x for failure recording, without allocation savings; do not reoffer it. See [current breaker measurements](BENCHMARK.md#adaptive-peer-circuit-breaker), [rejected branch policy](BENCHMARK.md#rej-tu52-adaptive-breaker-hot-path-cost-001), and [review history](GOAL_PROGRESS.md#L32317). |
| `T-U53` logical-time progress frontiers | Round 2 `M209` (same broad monotone logical-frontier idea, query/subscription owner); Engine `MZ-006` and Backlog `MZ-08` (multidimensional antichains, adjacent); no direct Redpanda match | `hatDataStructure.LogicalFrontier` already exists on primary, but has no non-test caller. Its 64-source advance comparison is 26.33 vs. 33.45 ns/op and allocation-free; a deterministic 64-source snapshot is 6,994 ns/op, 1,888 B, and 4 allocations. These primitive measurements do not establish a caller-level gain. The old exact source commit is already on primary; do not reapply it. See [benchmark and disposition](BENCHMARK.md#rej-tu53-logical-frontier-new-api-001) and [history reconciliation](GOAL_PROGRESS.md). |
| `T-U54` sparse primary-key marks | Engine `CH-002` (existing sparse mark/range pruning, direct capability overlap but different owner); Backlog `CH-06` (mark metadata cache, adjacent); no matching Round 2 or Redpanda row | The generic `SparsePrimaryIndex` API is already on primary but has no non-test caller; SQL's typed-columnar sparse marks use a separate implementation. Its historical index build was 2.06x slower than full-key copying for 32x less memory, while the 1.17x block-location result omitted row scanning. A test-first local correction now makes lower-bound windows include the first duplicate block across anchors; its performance comparison remains gated, and no production speedup is claimed. Do not reapply the old source commit or treat its stage-only result as end-to-end evidence. See [T-U54 result and pending correctness fix](BENCHMARK.md#rej-tu54-sparse-window-cross-anchor-duplicates-001) and [history reconciliation](GOAL_PROGRESS.md). |
| `T-U55` min/max zone-map data skipping | Engine `CH-002` (physical sparse-mark/part pruning, adjacent); Backlog `CH-06` (sparse-mark cache, adjacent); no matching Round 2 or Redpanda row | The generic `ZoneMapIndex` source is already on primary, but has no non-test caller. SQL numeric `ColumnarNumericSegments` already uses segment minima and maxima for production range pruning, so the generic index is not integrated with that path. Historical generic API measurements range from 10.7x faster for clustered equality to 4.13x slower for raw-value-copy build; candidates still require row verification. Do not reapply the old source commit or count these microbenchmarks as an end-to-end production gain. See [benchmark and disposition](BENCHMARK.md#rej-tu55-zone-map-unintegrated-new-api-001) and [history reconciliation](GOAL_PROGRESS.md). |

The row map now covers **53 of 53** Tarantool entries. The catalogs contain 647
gross records with known overlap; owner, caller, test, benchmark, failure, and
deduplication reconciliation across all five catalogs remains open. No fresh
unique eligible-optimization count is claimed.
