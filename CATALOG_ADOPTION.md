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
