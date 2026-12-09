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

## ClickHouse cross-catalog links — first pass

These links identify exact or closely related idea families. A shared family
does not mean the rows have identical scope, implementation status, or
acceptance gates; consult each source row before counting it as adopted.

| Product Idea Gaps row | Related rows in other catalogs | Crosswalk note |
| --- | --- | --- |
| `CH-U01` durable async-insert deduplication | Engine `CH-017`; Backlog `CH-10`; Round 2 `C201`–`C204`, `C250` | Direct identity/deduplication overlap with `C250`. Keep `C202` partition affinity, `C203` acknowledgement modes, and `C204` token propagation distinct. `C201` adaptive flush timing was rejected after a 2.8–3.0x slowdown; do not retry that candidate unchanged. `CH-U23` queue lifecycle is adjacent. |
| `CH-U02` external `ORDER BY` spill | Round 2 `C228` | Direct external-sort/spill overlap. Stable tie, NULL, collation, and cleanup acceptance still belongs to the owning implementation. |
| `CH-U05` external window state | Round 2 `C225` | Same incremental-window family, but `C225` is repeated ordered frame state, not the same external spill path. |
| `CH-U10` feedback-driven projection selection | Engine `CH-012`; Backlog `CH-17`; Round 2 `C237` | `CH-012` and `CH-17` directly overlap on projection advice. `C237` explains projection choice and is related observability, not the advisor itself. |
| `CH-U11` data-skipping-index selection; `CH-U49` skip-index diagnostics | Backlog `CH-22`, `CH-23`, `CH-24`; Round 2 `C236` | `CH-23` is primary-key tuning; `CH-22`/`CH-24` and `C236` cover explain/telemetry. They are neighboring selection and observability tasks, not duplicate implementations. |
| `CH-U19` general `PREWHERE` | Engine `CH-001` | Direct syntax/execution-stage overlap; keep parser, fallback, and specialized-resolver coverage attached to the canonical owner. |
| `CH-U20` array/JSON late materialization | Engine `CH-044`, `CH-045`; Backlog `CH-30`, `CH-31`; Round 2 `C248` | Same JSON/array subcolumn family. Typed scalar paths, map pruning, and dynamic JSON projection have different supported shapes and remain separately gated. |
| `CH-U24`–`CH-U26` resource limits and profiles; `CH-U39` admission priorities | Backlog `CH-03`, `CH-19`; Round 2 `C231` | Related resource-budget family, but per-table, per-query, projection-storage, and workload-group budgets are distinct scopes. |
| `CH-U27` merge scheduling; `CH-U28` I/O throttling | Engine `CH-025`, `CH-026`; Backlog `CH-13` | Related background-maintenance controls. Priority, merge choice, mutation throttling, and device-I/O pacing should not be collapsed into one candidate. |
| `CH-U29` TTL tier movement | Engine `CH-007`–`CH-009`; Backlog `CH-15`; Round 2 `C245`, `C246` | Same TTL/retention family. Row deletion, column expiry, rollup, movement, vertical deletion, and recompression have different data and recovery semantics. |
| `CH-U30` remote-part prefetch cache | Engine `CH-015`, `CH-021`; Backlog `CH-08`, `CH-16`; Round 2 `C243` | Related caching/tiering family. Filesystem admission, whole-part caching, tier-aware prefetch, and immutable checksum-keyed read-through remain distinct paths. |
| `CH-U31`–`CH-U33` multipart upload, remote garbage collection, quorum publication | Redpanda `RPD-006`, `RPD-013`, `RPD-023` | Shared remote-publication/compaction patterns. `RPD-023` concurrent completion remains excluded for the current sequential callback/failure contract. |
| `CH-U36`–`CH-U38` system catalogs and sampled query-log export | Engine `CH-027`, `CH-031`, `CH-032`; Backlog `CH-04`, `CH-05`; Round 2 `C234`, `C235` | Same observability family, with query logs, mutation/merge events, stage profiling, and task profiling as separate records and APIs. |
| `CH-U42`–`CH-U44` approximate aggregates and combinators | Engine `CH-038`, `CH-039`; Backlog `CH-36`, `CH-39`, `CH-40`; Round 2 `C223` | Related aggregate-state family. Approximate distinct, quantile sketches, combinator syntax, and mergeable transfer states are different capabilities. |
| `CH-U45` `WITH TIES` | Round 2 `C221` | Direct SQL semantics overlap; preserve deterministic boundary ordering and tie behavior. |
| `CH-U46` `ASOF JOIN` | Engine `CH-036`; Backlog `CH-43` | Direct temporal-join overlap; keep exact time-boundary and duplicate-key behavior with the owning implementation. |
| `CH-U47` dictionary lookup functions | Engine `CH-049`; Backlog `CH-27`–`CH-29`; Round 2 `C215`, `C216` | Related dictionary family. Reload/cache policy, version/fallback semantics, dictionary joins, and layout selection remain separate gates. |
| `CH-U08`–`CH-U09`, `CH-U40`–`CH-U41` result invalidation and plan caches | Backlog `CH-02`; Round 2 `C205`–`C208`, `C213`, `M235`–`M236` | Related cache family, not one duplicate: settings fingerprints, subquery scope, eligibility, condition state, metrics, compiled handles, dependency invalidation, and selective refresh have distinct key/lifetime rules. |

The first pass links the strongest repeated capability families; IDs without
an explicit mapping above remain unclassified rather than being assumed
unique. Implementation and checkbox status reconciliation is still required
before deriving any eligible count.

## Remaining crosswalk work

- Map every row in the four larger catalogs to current implementation owners,
  tests, benchmark evidence, prior failures, and overlapping IDs.
- Reconcile source checkboxes with current-primary code before counting open
  ideas; keep rejected, deferred, adopted, and unverified states distinct.
- Expand the Redpanda seed and recover any additional FTS-product source ideas
  from repository history and the goal notes.
- Derive a unique eligible count only after that mapping is complete.
