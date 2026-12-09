# Inspiration Catalog Crosswalk

Audit date: 2026-12-09. This is a working, evidence-backed crosswalk for the
optimization goal. Source rows overlap; the gross row sum is not a count of
unique, unimplemented, or eligible optimizations.

## Source inventory

| Source | Rows | Current status evidence | Crosswalk state |
| --- | ---: | --- | --- |
| [Product Idea Gaps](PRODUCT_IDEA_GAPS.md) | 153 | 50 ClickHouse, 50 Materialize, 53 Tarantool | Row-level semantic deduplication remains open. |
| [Engine Ideas](ENGINE_IDEAS.md) | 150 | 50 each for ClickHouse, Materialize, and Tarantool numbered ideas; `CH-014b` is a supplementary status note, not a numbered idea row. | Row-level semantic deduplication remains open. |
| [Inspiration Backlog](INSPIRATION_BACKLOG.md) | 163 | `verify-inspiration-backlog`: 51 ClickHouse, 50 Materialize, 58 numbered Tarantool, four lettered Tarantool variants; no duplicate IDs. | Its checkboxes record adoption, not unique eligibility across catalogs. |
| [Inspiration Round 2](INSPIRATION_ROUND2.md) | 150 | 100 `[x]`, 49 `[ ]`, one `[-]` among primary ID rows. | Row-level semantic deduplication remains open. |
| [Redpanda Ideas](REDPANDA_IDEAS.md) | 23 | Initial seed only: 14 candidates, three existing overlaps, three conditional/parked patterns, and three excluded under the present contract. | Needs exact owner/test/failure mapping and substantial expansion for the broader goal. |

The five source counts total 639 raw rows. They contain duplicate ideas and
different levels of granularity, so no deduplicated open or eligible count is
claimed yet. `INSPIRATION.md` is a separate combined checklist, not another
source catalog: its audit reports 636 checked, 14 unchecked, and seven
deferred entries. `ADOPTED_QUERY_ENGINE_IDEAS.md` records adoption evidence;
it is not added to the source-row total.

The repository has no standalone Tantivy idea catalog. Tantivy is represented
by the WAND-family top-K pruning candidate in `BENCHMARK.md`; it is a candidate
within ranked retrieval, not a separate product feature row.

## Full-text search overlap

| Source rows | Current implementation evidence | Remaining work and deduplication |
| --- | --- | --- |
| Product Idea Gaps `CH-U13` | `TokenPostingsIndex` supports exact contiguous phrase matching. Token Bloom filtering is a separate opt-in path. | Ranked phrase queries remain open. Ranked token-OR retrieval is covered separately by `CH-U48`. |
| Product Idea Gaps `CH-U48` | `NewRankedTokenPostingsIndex` and bounded `MatchRanked` / `MatchRankedInto` implement opt-in BM25-like token-OR ranking. Ordinary token postings remain unchanged and ranking stays disabled by default. See [CH-U48 Ranked Full-Text Search](CHU48_RANKED_FULL_TEXT.md). | Keep phrase ranking distinct from token-OR ranking. WAND pruning is a possible implementation optimization for this path, not a second ranking feature. |
| Inspiration Backlog `CH-25`, `CH-26` | Both are checked. The backlog maps full-text postings and phrase/proximity predicates to the existing opt-in SQL text index. | These overlap the phrase/postings capability in `CH-U13` and `TT-024`; preserve their separate SQL surface and acceptance coverage when deduplicating. |
| Engine Ideas `TT-024` | Partially adopted: positional postings, repeated positions, `HTI1` snapshots, and same-field `OR` union are implemented. See [TT-024 Positional Text Index](TT024_POSITIONAL_TEXT_INDEX.md). | Cross-field and mixed-boolean planner wiring remains open. This is an integration residual within the same phrase/proximity family, not a wholly separate index idea. |
| Tantivy-inspired WAND | The test-only prototype was checked against exhaustive ranked results. Both the original and expanded unchanged-source A/A schedules closed on instability before candidate timing; no production WAND change or performance result exists. | Do not retry either closed schedule unchanged. Reopen only with a materially different preregistered method or controlled runtime and stable controls. See the WAND sections in `BENCHMARK.md`. |

The FTS rows therefore form two capability clusters with distinct residuals:

1. Phrase/proximity indexing and SQL integration: `CH-U13`, `CH-25`,
   `CH-26`, and `TT-024` overlap, while ranked phrase behavior and the
   remaining planner integrations are still separate open requirements.
2. Ranked token-OR retrieval: `CH-U48` is adopted. Tantivy-style WAND is an
   unqualified implementation candidate nested under this cluster.

## Redpanda seed disposition

`REDPANDA_IDEAS.md` already contains a first-pass row crosswalk. Its 23 rows
currently classify as follows:

- Existing overlap: `RPD-001`, `RPD-006`, `RPD-018`.
- Candidate needing a concrete owner and code/test/benchmark screen:
  `RPD-002`–`RPD-005`, `RPD-007`–`RPD-009`, `RPD-011`–`RPD-016`, `RPD-019`.
- Conditional or parked: `RPD-010`, `RPD-017`, `RPD-020`.
- Excluded from the current contract or default behavior: `RPD-021`–`RPD-023`.

The 14 candidate labels are not 14 implementation-ready optimizations. Each
still needs a confirmed owner, current tests, prior-attempt search, correctness
gate, and stable performance evidence. Redpanda remains a 23-row seed rather
than a catalog of hundreds of screened ideas.

## Remaining crosswalk work

- Map every row in the four larger catalogs to current implementation owners,
  tests, benchmark evidence, prior failures, and overlapping IDs.
- Reconcile source checkboxes with current-primary code before counting open
  ideas; keep rejected, deferred, adopted, and unverified states distinct.
- Expand the Redpanda seed and recover any additional FTS-product source ideas
  from repository history and the goal notes.
- Derive a unique eligible count only after that mapping is complete.
