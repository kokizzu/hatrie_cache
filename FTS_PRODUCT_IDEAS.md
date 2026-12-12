# Full-Text Search Product Idea Map

Status: supplementary seed map, first-pass local screen, 2026-12-12.

This is a supplementary seed, not an additional primary catalog. Its patterns
overlap one another and the five existing source catalogs, so they are not
added to the core 644 row total. No unique eligible count is claimed. Source
benchmarks describe their own products and workloads; their speedup figures
are not Hatrie measurements.

## Pattern crosswalk

| ID | Source pattern | Hatrie owner and current evidence | Disposition / next action |
| --- | --- | --- | --- |
| FTS-001 | [Tantivy Block-Max top-K pruning](https://docs.rs/crate/tantivy/latest/source/CHANGELOG.md) and [Lucene impacts](https://lucene.apache.org/core/10_3_1/core/org/apache/lucene/index/package-summary.html) retain score bounds per block to skip rows that cannot enter top-K. | `TokenPostingsIndex.MatchRankedInto` is the ranked owner. Test-only WAND parity passed, but both unchanged-source A/A schedules closed on unstable controls before candidate timing. See [the recorded rejection](BENCHMARK.md#defer-chu48-bm25-wand-expanded-aa-001). | Closed at the existing owner. Do not retry either closed schedule unchanged; only reconsider with a materially different preregistered method or controlled runtime. |
| FTS-002 | [Tantivy orders intersection scorers by estimated cost](https://docs.rs/crate/tantivy/latest/source/CHANGELOG.md) so selective lists lead. | `TokenPostingsIndex.MatchAllInto` already seeds from the term posting with the smallest `Count()`. | Implemented. Keep this as existing behavior and avoid counting a second idea for the same owner. |
| FTS-003 | Tantivy uses a dense-bitset intersection path for counting matches. | Hatrie stores per-term membership in `RoaringBitmap`; no separate measured dense-count path was found. | Possible workload-specific screen only. First show dense intersection or count is a current hot path and compare exact cardinality behavior; no candidate is selected yet. |
| FTS-004 | Tantivy's range doc set can seek past non-overlapping ranges during intersection. | `TokenPostingsIndex` has no range-query or range-doc-set API. | No direct owner. Do not add range semantics as an optimization. |
| FTS-005 | Tantivy uses k-ary search within posting blocks and avoids allocation in intersection seek. | The internal block layout belongs to the `RoaringBitmap` dependency. The closest local candidate is bounded scratch in `MatchAllInto`; its first A/A closed at instability, and a longer-window method is separately preregistered in [BENCHMARK.md](BENCHMARK.md#retry-chu13-matchall-stack-scratch-long-window-001). | Do not repeat the failed one-second schedule. The changed method remains gated on a fresh eligible host sample and stable unchanged-source controls. |
| FTS-006 | Tantivy recognizes saturated postings and substitutes an all-document scorer for boolean queries. | Hatrie uses bitmap membership rather than scorer objects; no caller-level saturated-posting bottleneck is recorded. | No direct scorer owner. Consider only if a measured Hatrie workload shows repeated full-cardinality postings are costly. |
| FTS-007 | Tantivy avoids materializing a union when evaluating multiple excluded document sets. | `TokenPostingsIndex` exposes `MatchAll` and `MatchAny`, but no excluded-postings query. | No direct owner; do not add a new query contract under this optimization goal. |
| FTS-008 | Tantivy can construct an expensive phrase scorer only after an intersection finds a candidate document. | `materializedTextIndex.matchingRows` already seeds from the shortest token posting, checks the other token postings, and evaluates positions only for surviving candidates in [text_index.go](hat/hatSchema/text_index.go). | Structurally present. Keep phrase parity and source-order guarantees when reviewing this path. |
| FTS-009 | Tantivy compiles regex phrase expressions once per query. | Hatrie has no regex phrase-query API or regex scorer. | No direct owner. |
| FTS-010 | Tantivy warms an automaton's postings and emits matching documents in one pass. | No automaton query surface or automaton postings owner was found. | No direct owner. |
| FTS-011 | Tantivy accelerates existence queries on sparse fast fields. | This repository has no Tantivy-style fast-field store or FTS existence query. | No direct owner. |
| FTS-012 | Tantivy batches bit unpacking for column access. | Hatrie FTS postings do not use a columnar fast-field encoding. | No direct owner. Do not add columnar decoding solely to mirror the source product. |
| FTS-013 | Tantivy adds NEON and SVE vector filters for ARM. | No architecture-specific FTS vector filter exists; the current posting representation delegates bitmap internals to its dependency. | No measured local SIMD gap. Revisit only with representative ARM profiles and portable parity coverage. |
| FTS-014 | Tantivy speeds rank operations in sparse optional-column blocks. | No optional-column/fast-field rank structure is present in the FTS implementation. | No direct owner. |
| FTS-015 | Tantivy optimizes ranges over multi-valued fast fields. | No multi-valued fast-field range query is present. | No direct owner. |
| FTS-016 | Tantivy advances automaton/range streamers without loading unused keys. | Hatrie has no Tantivy-style SSTable streamer or automaton/range FTS iterator. | No direct owner. |
| FTS-017 | Tantivy avoids copies and unnecessary flushes while writing index segments. | Hatrie persists the opt-in positional text index as one deterministic `HTI1` snapshot; there is no segment writer. Existing marshal/restore measurements cover whole-frame work, not an isolated copy-removal opportunity. See [TT-024 measurements](TT024_POSITIONAL_TEXT_INDEX.md#benchmark). | No segment-level transfer. Any snapshot-buffer optimization needs a separately isolated allocation/copy profile and exact frame parity first. |
| FTS-018 | Tantivy uses a vector rather than a hash map for low-cardinality term aggregations. | Hatrie has no term-facet aggregation layer in its FTS index. | No direct owner. |
| FTS-019 | [Lucene postings](https://lucene.apache.org/core/10_3_1/core/org/apache/lucene/index/package-summary.html) expose term-to-document lists, optional frequencies, and positional data. | Exact token membership is represented by `TokenPostingsIndex`; phrase positions are represented by the opt-in SQL text index and `HTI1` snapshot. See [CH-U48](CHU48_RANKED_FULL_TEXT.md) and [TT-024](TT024_POSITIONAL_TEXT_INDEX.md). | Existing capabilities, not a new optimization row. Preserve the two owners' separate contracts when deduplicating. |
| FTS-020 | Elastic's [`index_phrases`](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/search-speed) stores two-token phrases to accelerate exact phrase queries. | TT-024 already stores token positions and checks phrase candidates from the shortest posting. In this checkout, `BuildTextIndex` and `LookupText` have no non-test application caller; the 20,000-row benchmark is synthetic. A bigram sidecar would add index memory and update work. | Not eligible in this checkout without a named caller showing a repeated exact-phrase bottleneck. If such a caller appears, require exact phrase/proximity parity and include build/update memory in any comparison. |
| FTS-021 | Elastic's [`index_prefixes`](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/search-speed) adds a prefix index for a bounded prefix range. | `TokenPostingsIndex` has exact-token membership but no token-prefix query entry point. | No direct behavior-preserving optimization is identified. A prefix API/index would add a query capability and storage policy. |
| FTS-022 | [Elastic index sorting](https://www.elastic.co/docs/reference/elasticsearch/index-settings/sorting-conjunctions) clusters low-cardinality filter values to skip ranges during conjunctions. | TT-024 returns results in source order; physical row reordering also affects index maintenance and row mapping. | Do not reorder rows under the current contract. A separate permutation-aware design would need explicit ordering compatibility and update-cost evidence. |
| FTS-023 | Elastic `copy_to` consolidates fields so a query searches one combined field. | Hatrie indexes explicitly selected fields; concatenating fields can create cross-field phrase matches and alter ranking or result membership. | Excluded from behavior-preserving optimization unless field-boundary semantics are retained and proven identical. |
| FTS-024 | Elastic constant-keyword filters skip shards that cannot match. | This is a distributed shard-layout optimization; Hatrie has no shard query phase. | No local owner. |
| FTS-025 | Elastic request preference routes repeated searches toward a node whose caches are warm. | Hatrie is an in-process library with no replicas or request router. | No local owner. |
| FTS-026 | [Typesense enables prefix search by default and makes infix search explicit](https://typesense.org/docs/guide/faqs.html); infix has additional CPU and memory cost. | Hatrie has no prefix/infix query mode on `TokenPostingsIndex`. | This is a search contract and index-layout choice, not a transparent optimization. Do not change matching behavior. |
| FTS-027 | [Typesense token separators](https://typesense.org/docs/guide/tips-for-searching-common-types-of-data.html) can split structured identifiers instead of enabling infix matching. | The Hatrie tokenization path is shared by exact, phrase, and ranked queries. | Separator changes alter tokenization and search results; excluded absent an explicit contract change. |
| FTS-028 | [Meilisearch trims searchable attributes and recommends configuring index settings before ingestion](https://www.meilisearch.com/blog/best-practices-for-faster-indexing). | `MaterializedSource.BuildTextIndex(field)` already builds only the explicitly requested field and leaves indexing disabled by default. | Field selection is already opt-in. A global searchable-field setting would change which queries match and is not an internal optimization. |
| FTS-029 | Meilisearch batches document ingestion to amortize indexing work and task overhead. | TT-024's `BuildTextIndex` snapshots rows and constructs a field index in one build pass; later inserts/upserts maintain it incrementally. No current caller-level write-batch bottleneck is recorded. | Existing bulk-build shape covers the direct analogue. A new batch mutation API is not selected without a measured write-heavy caller and sequential-equivalence tests. |

## Screen result

This first pass adds 29 external technique patterns to the research queue. The
map identifies existing behavior, one direct phrase-index sidecar candidate
that still needs caller-level workload evidence, one locally preregistered
posting-scratch experiment with a changed method still gated, and many ideas
that have no matching owner or would alter query semantics. It does not select
a production change. Reconcile these patterns against the 644 core rows before
claiming any unique or eligible total.

Run `make test-fts-product-ideas-audit` for the parser's in-memory regression
cases and `make verify-fts-product-ideas` to check IDs, required scope notes,
source coverage, and local links.
