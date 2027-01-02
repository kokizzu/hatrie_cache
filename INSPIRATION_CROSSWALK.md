# Inspiration Catalog Crosswalk

Source totals revalidated on 2027-01-02. This is a working, evidence-backed
crosswalk for the optimization goal. Source rows overlap; the gross row sum is
not a count of unique, unimplemented, or eligible optimizations.

## Source inventory

The [adoption ledger](CATALOG_ADOPTION.md) groups reviewed source IDs
by mechanism. Run `make verify-catalog-adoption` for coverage, outstanding
IDs and the eligibility gate. This separate index includes CH-014b and
the supplementary FTS inventory. Missing ledger links may already have
review evidence below.

| Source | Rows | Current status evidence | Crosswalk state |
| --- | ---: | --- | --- |
| [Product Idea Gaps](PRODUCT_IDEA_GAPS.md) | 153 | 50 ClickHouse, 50 Materialize, 53 Tarantool; exact crosswalk audit coverage is 153/153. | Product-row coverage is complete; CP4254 reconciled the catalog. |
| [Engine Ideas](ENGINE_IDEAS.md) | 152 numbered rows | 50 ClickHouse, 52 Materialize, and 50 Tarantool; supplementary `CH-014b` makes 153 audited IDs. Product links cover 90/153; 63 have no Product Idea Gaps link. | CP4254 reconciled the catalog. |
| [Inspiration Backlog](INSPIRATION_BACKLOG.md) | 163 | 51 ClickHouse, 50 Materialize, 58 numbered Tarantool, four lettered Tarantool variants; no duplicate IDs. Current markers: 160 checked, one unchecked, two deferred. Product links cover 107/163; 56 have no Product Idea Gaps link. | Checkboxes record adoption, not unique eligibility across catalogs. |
| [Inspiration Round 2](INSPIRATION_ROUND2.md) | 150 primary rows | Four supplementary `C223a`–`C223d` IDs make 154 audited IDs; 111 `[x]`, 42 `[ ]`, one `[-]`. Product links cover 120/154; 34 have no Product Idea Gaps link. | CP4254 reconciled the catalog. |
| [Redpanda Ideas](REDPANDA_IDEAS.md) | 217 | CP4496 checks sub-byte decoding; CP4777 screens Parquet delta encoding; CP4780 screens Iceberg file-pruning metadata; CP4784 confirms the v26.3.2 tiered-v2 cadence is already RPD-048; CP4798 screens queued transport memory-reservation lifetime; CP4822 screens rpk --output-script NIC channel mutation under RPD-212. CP4832 screens ENA IRQ queue-index parsing under RPD-213. CP4853 refreshes RPD-002 with Redpanda PR #31615's bounded Iceberg I/O evidence; no ID is added. CP4856 screens PR #30236 under represented RPD-214; its streamed read maps to existing TT-007 snapshot restore, adding one ID but no mechanism. CP4904 adds RPD-215 for Count-Min snapshot encoding. CP4912 maps RPD-216 to existing bitmap storage. CP5225 adds excluded RPD-217 for PR #31395 current-term offset sync; Hatrie has no matching owner. CP5233 reproduced RPD-211's request-body accounting lifetime gap but kept it held after the unchanged-source timing gate failed; no new ID or adoption edge. | Source rows include existing implementations, held candidates and exclusions. |
| [FTS product map](FTS_PRODUCT_IDEAS.md) (supplementary) | 266 | Tantivy, Lucene, Solr, Elastic, Typesense, Meilisearch, OpenSearch, Quickwit, and Vespa patterns; CP4778 screens node-local query batching, CP4779 doc-value skippers, CP4781 SIMD postings decode, CP4782 score vectorization, CP4783 bitset posting iteration, CP4784 updates FTS-022 with Tantivy sorting evidence, CP4785 screens OpenSearch's cancellable point visitor, CP4787 updates FTS-039, CP4788 updates FTS-016, CP4789 screens Tantivy term-ordinal expression memoization, CP4791 screens asynchronous posting-range batch reads, CP4793 screens numeric fast fields, CP4794 refreshes FTS-014 with Tantivy #3159, CP4795 screens full optional-index blocks, CP4796 screens direct ordinal-to-TermInfo lookup, CP4797 screens bitset iteration and dense intersection, CP4799 excludes empty-document store offsets with no Hatrie owner, CP4800 screens Tantivy's sorted-distinct `u32` type while deduplicating its composite correction under FTS-066, CP4801 screens Tantivy's `u128` linear-runs fast-field codec, and CP4802 screens first-class unsigned `u128` column support; CP4803 screens same-position n-gram token deduplication, and CP4804 screens packed-column range-bound normalization; CP4805 updates FTS-004 with Tantivy range-pruning evidence; CP4806 screens Tantivy #3390 under FTS-001; CP4807 screens #3388's Block-WAND clause-order and range-gap behavior under FTS-001/004; CP4808 screens #3227's required-input pruning under FTS-053 without adding an ID. CP4809 screens PR #3352 under FTS-227; CP4810 screens Lucene PR #17191 run containers under FTS-228; CP4811 screens Lucene PR #17219 multi-valued DocValues ordinal buffering under FTS-229; CP4812 screens Tantivy PR #3283 under existing FTS-017 and adds no ID; CP4813 screens draft Tantivy PR #3395 under existing FTS-057 and adds no ID. CP4814 adds FTS-230 for OpenSearch PR #24161's date-histogram bool-filter rewrite. CP4815 adds FTS-231 for Lucene PR #17140's dictionary-ordinal term-ID reuse. CP4818 screens open draft Tantivy PR #3368 under existing FTS-016/216 without adding an ID; CP4819 adds FTS-233 for PR #3378's bounds, already represented in Hatrie. CP4820 screens Tantivy issue #3389 under existing FTS-001; no ID. CP4821 screens Lucene PR #17173 under existing FTS-030; no ID. CP4823 adds held FTS-234 for Tantivy issue #3375; CP4824 refreshes existing FTS-221 with issue #3245 and two unresolved PR #3393 review findings, without adding an ID; CP4825 adds excluded FTS-235 for Tantivy PR #3215's scored/unscored sloppy-phrase correction; CP4827 adds represented FTS-236 for Tantivy PR #3383's reopened-writer opstamp high-water invariant; CP4828 adds excluded FTS-237 for Tantivy PR #3371's empty-array fast-field distinction; CP4829 adds excluded FTS-238 for Tantivy PR #3367's orphan segment-delete recovery; CP4830 refreshes existing FTS-012 with draft Tantivy PR #3336 range-unpacking evidence without adding an ID; CP4831 adds excluded FTS-239 for Tantivy PR #3397's overlapping range-bucket request semantics; CP4833 adds excluded FTS-240 for Lucene PR #16843's Binary Fuse membership prefilter; CP4834 adds excluded FTS-241 for Lucene PR #17127's one-pass facet partition reduction; `verify-fts-catalog-crosswalk` CP4835 adds excluded FTS-242 for Lucene PR #17150's long excluded-run skip; CP4836 adds excluded FTS-243 for Lucene PR #17210's adaptive vector exact-scan threshold; CP4837 refreshes represented FTS-184 with Lucene PR #16811 selective exhaustive-KNN evidence without adding an ID; CP4838 adds held FTS-244 for draft Tantivy PR #3402's fetched column-block values; CP4839 refreshes excluded FTS-057 with Tantivy PR #3401 DenseUuid generated document-ID evidence without adding an ID; CP4840 adds excluded FTS-245 for Tantivy PR #3400's direct UniqueId fast-field term/set lookup; CP4841 adds excluded FTS-246 for Tantivy PR #3303's full-range short-circuit and chunked fast-field range-ID scan; CP4842 screens Tantivy PR #3398 panic containment outside the optimization scope; CP4843 refreshes FTS-001 with PR #3357 fieldnorm-disabled Block-WAND evidence without adding an ID; CP4844 screens PR #3236 fieldnorm-aware Block-WAND corrections under existing FTS-001 without adding an ID; CP4845 screens Tantivy PR #3231 conjunction score and pruning-bound corrections under existing FTS-001 without adding an ID; CP4846 adds excluded FTS-247 for OpenSearch PR #23768's per-parent terms-result sizing; CP4847 adds held FTS-248 for Tantivy PR #3403's AVX-512 filter-vector backend pending capable-host parity and timing; CP4848 adds excluded FTS-249 for OpenSearch PR #24147's nested rewrite permit sharing; CP4849 adds held FTS-250 for Lucene PR #17215's live-document word-rank remapping pending distinct stable controls; CP4850 adds excluded FTS-251 for Tantivy PR #3205's computed-text aggregation memory accounting; CP4851 adds excluded FTS-252 for Tantivy PR #3331's block-wise u64 column encoding, which has no matching Hatrie codec writer or columnar merge owner; CP4852 adds represented FTS-253 for Tantivy PR #3077's whole-column aggregate metadata path, already present in Hatrie's SQL executor; CP4853 refreshes existing RPD-002 with Redpanda PR #31615's bounded Iceberg I/O evidence and adds no ID; CP4854 adds excluded FTS-254 for Lucene PR #17024's per-postings-enum bitset and shared frequency-buffer allocation, with no matching Hatrie block-postings owner; CP4855 adds held FTS-255 for Meilisearch PR #6807's lazy query-cache bitmap materialization, pending a distinct cold-restore use/cost and parity screen; CP4857 refreshes existing FTS-244 with updated Tantivy PR #3402 block-result and missing-value benchmark evidence, retaining its held status and adding no ID; CP4858 adds excluded FTS-256 for Lucene PR #17219's sorted-set ordinal streaming during DocValues flush/merge, with no matching Hatrie persistent writer; CP4859 adds excluded FTS-257 for Meilisearch PR #6770's no-op word-FST rebuild gate; CP4860 adds excluded FTS-258 for Tantivy PR #3292's equal-bucket key tie-break, which changes visible ordering and has no compatible Hatrie terms-facet owner; At CP4860, verify-fts-catalog-crosswalk mapped 263/263; CP5226 extends that audited total to 264/264. CP4897 adds held FTS-259 for merging two ordered SQL partitions. CP4910 adds FTS-260 for SQLite spellfix prefix skipping; CP5215 adds excluded FTS-261 for Tantivy PR #3212 matched automaton-term collection, which has no Hatrie term-expansion caller; CP5216 adds excluded FTS-262 for Tantivy PR #3189 expansion-budget early termination, which has no regex-phrase term-expansion owner. CP5217 refreshed existing FTS-244 with updated Tantivy PR #3402 evidence and kept it held. CP5218 refreshed existing FTS-061 with Tantivy PR #3406 at head `b923a4feef6b52caf87405c02b277d27a6f3990c`; both mechanisms remain excluded. CP5219 refreshes existing FTS-057 with draft Tantivy PR #3408 at head `9d3b883b41c5291893b48f858b50415955cac0f8`, recording interleaved DenseUuid sorting and its current compile failure. CP5219 added no source ID or mechanism. CP5220 screens open non-draft Tantivy PR #3279's typed HLL coupon and missing-key correctness changes. Hatrie's JSON-key HAG1 contract has no matching segment-local collector; no comparative performance result exists; CP5220 added no FTS ID or mechanism. CP5221 adds excluded FTS-263 for Tantivy PR #3273's compound-token buffer reuse. Hatrie has no compound-word splitter or matching token-stream owner; the reusable mutable buffer cannot serve as persistent posting-map keys without copying, and adding compound splits would change token behavior. The upstream PR reports -13.9% on its 800-word SplitCompoundWords benchmark, but also a +12% unchanged RemoveLongFilter control; its Unit tests workflow failed. No exact CP5221 local implementation attempt or matched Hatrie timing exists. Related token-capacity failures remain closed. CP5222 screens Tantivy PR #3413 as warmer-GC thread lifetime cleanup; Hatrie has no reader-owned GC loop and the PR reports no comparative performance evidence, so no source ID or mechanism is added. CP5226 adds excluded FTS-264 for PR #3405 numeric JSON fast-field bound conversion; it is a correctness conversion with no matched performance result and differs from FTS-226 min-relative bound normalization. CP5227 adds represented FTS-265 for PR #3323 demand-grown top-N capacity; Hatrie already starts its ranked heap empty, grows on positive-score hits, and caps results at 10,000. No comparative performance result exists, and FTS-206 reservation timing remains held behind FTS-205 and quiet-host controls. CP5228 screens open, non-draft Tantivy PR #3379 at head 7c45249ec5e74598d6d815431c0ee09337a54c08; its 34 added lines are tests only, it reports no performance result, and it adds no FTS ID or mechanism. CP5230 screens open, non-draft Tantivy PR #3404 at head 5e691d0005eb3ced785d45159684ff229144c585; it fixes an out-of-range top_hits from panic, reports no performance result, and has no Hatrie top_hits/from owner; no FTS ID or mechanism is added. CP5231 adds excluded FTS-266 for Tantivy PR #3372; this correctness fix has no matching Hatrie fuzzy-term owner or local timing. | Per-row overlap and dedup dispositions are recorded; not added to the primary source total. |
| Materialize I/O screen (supplementary) | 2 | `MIO-001` buffer residency and `MIO-002` initial-source snapshots are documented below. | Both overlap existing owners and are excluded from a separate eligible count. |

The four core catalogs contain 623 audited IDs when both supplementary groups
(`CH-014b` and `C223a`–`C223d`) are included. The five-source convention
counts the Round 2 variants and omits the extra Engine entry.
The primary gross total is 839 rows. Including CH-014b gives 840 IDs.
Adding 266 supplementary FTS IDs gives 1106 audited IDs.
These conventions count source rows,
not unique ideas. The Product Idea Gaps audit leaves 153 unreferenced IDs
across the other three core catalogs (`63 + 56 + 34`); those are link gaps,
not counts of unimplemented or eligible optimizations. Cross-catalog matches
can also be many-to-one, narrower than their source row, or already adopted.
See [the adoption ledger](CATALOG_ADOPTION.md) for the deduplicated
mechanisms. `INSPIRATION.md` is a separate combined checklist,
not another source catalog. `ADOPTED_QUERY_ENGINE_IDEAS.md` records adoption
evidence and is not added to the source-row total.

The repository has no primary Tantivy idea catalog. The supplementary
[full-text search product map](FTS_PRODUCT_IDEAS.md) records 260 patterns from
Tantivy, Lucene, Solr, Elastic, Typesense, Meilisearch, OpenSearch, Quickwit, Vespa and SQLite spellfix1. Those
patterns overlap the primary catalogs and one another; they are not added to
the primary gross total and are included in the adoption ledger
audit. Its catalog crosswalk validator maps all 227 rows. The 2026-12-20,
2026-12-25, and 2026-12-26 current-source screens found no additional ready
behavior-preserving owner;
CP4152 added two screened patterns, CP4153 added two Lucene 10.6 patterns,
CP4161 added a conditional block-local Tantivy codec row, and CP4162 added a
separate generated tie-breaker field row after deduplicating current automaton
and ordinal entries. CP4163 refined RPD-033/RPD-035 with the latest Summit
PGO and broker-side compression claims; CP4185 added RPD-049 and FTS-067 after
screening reader-handle caching and tied segment top-K merging against local
owners and failed-attempt history. Neither cleared the implementation gate.
CP4186 added RPD-050 for Redpanda's post-read-error CPU-spin fix and FTS-068
for Elastic's min-competitive TopN threshold. Hatrie has no matching Redpanda
Raft error loop; the Elastic threshold already overlaps the current SQL
columnar Top-N path. Neither adds an implementation candidate.
CP4187 added RPD-051 through RPD-053 and FTS-069 through FTS-071. All six
were screened against current owners, adoption, benchmark evidence, and prior
failures; none clears the behavior-preserving implementation gate.
CP4777 adds RPD-209 from Redpanda v26.3.1's per-column Parquet delta encoding.
Hatrie's current writer emits optional UTF-8 text columns, so numeric delta
encoding requires a schema change and is excluded from the behavior-preserving
scope. No local encoding-specific timing or exact failed attempt exists.
CP4780 adds RPD-210 for Redpanda's Iceberg file-level column statistics and
per-column Parquet Bloom filters. Hatrie has no selective Iceberg/Parquet
reader; its importer materializes every row. Existing in-memory min/max and
Bloom structures, Parquet page indexes, and FTS-211 are adjacent at different
layers. No matching caller, timing, or RPD-210-specific failed attempt exists.

CP4798 adds RPD-211 from open Redpanda PR #31594. The source retains
`ssx::semaphore_units` in each queued transport entry until dispatch/drop or
socket-write completion, preventing a timed-out response future from freeing
credit while its serialized buffer remains queued. Hatrie's HTTP replicator
already tracks estimated pending and in-flight job bytes; dequeue transfers
the estimate to in-flight until `runAsyncJob` returns. Its tests cover
in-flight budget admission and a blocked destination, but not a caller timeout
with a payload still retained inside the HTTP transport. This exact transport
lifetime remains held; TR-50 is related evidence, not proof of socket-buffer
ownership. No exact Hatrie attempt exists, and RPD-017's buffer-transfer
closures concern different paths. No local timing or production change ran.

CP5233 used a conforming `RoundTripper` that returned a success response
before asynchronously closing its request body. The unchanged Hatrie path
cleared estimated in-flight bytes first. An initial channel-based close-wait
candidate passed seven focused tests, the TR-050 race gate, and package vet;
a lower-allocation WaitGroup variant passed the focused lifetime test, but its
race/vet checks were not rerun. Neither candidate was timed: unchanged-source
benchmark controls differed by 8.19%, beyond the preregistered 5% stability
limit. Both candidates and the regression test were rolled back; RPD-211
remains held until fresh quiet-host controls pass and one candidate is timed
on the same workload.

CP4822 screens Redpanda issue #31670 and open PR #31674. The issue reports
that `rpk redpanda tune net --output-script` can change live NIC channels while
omitting the mutation from its generated script; deferred IRQ/RPS discovery
must use the topology produced when that script runs. This is a dry-run
correctness problem with no reported performance result. Hatrie has no host
NIC tuner or host-command renderer, so RPD-212 is excluded from the Hatrie
optimization scope; no implementation or candidate timing ran. CP4822's first
FTS candidate, Tantivy issue #3324, was already fully screened as FTS-062 in
CP4171, so that mapping was not repeated and no duplicate ID was added.
CP4832 screens Redpanda PR #31672's ENA `-Tx-Rx-N` queue-index parsing. It is
a separate correctness bug from RPD-212's generated-script side effect. Hatrie
has no host IRQ/RPS tuning owner or caller, and the source reports no performance
measurement; RPD-213 is excluded without a local attempt or candidate timing.
CP4856 screens merged Redpanda PR #30236, which replaced a bulk segment-index read with `make_file_input_stream` and `read_iobuf_exactly()` to avoid contiguous allocation failure on large or damaged index files. Hatrie's `LoadSnapshotWithMetadata` path already reads through `scanSnapshotIntoRestoreStage` and `scanSnapshotFileReader`, using a buffered reader and bounded per-record decode. `JoinCommandJournalSnapshot` is the current journal-join caller. Map the broad streaming materialization mechanism to represented TT-007; RPD-120's unreadable-index rebuild is a different error-recovery behavior. The PR reports no comparative timing. The closed raw-byte JSON serialization A/A has a different owner and is not retried or reused as evidence.
CP4904 maps RPD-215 to portable Count-Min snapshot output. Redpanda writes
Base64 fragments into one reserved string. Hatrie first packs a full
little-endian matrix (32,768 bytes at the default populated shape).
C223 and C223b merge counters. CH-039 streams SQL aggregates. Neither
changes this writer. Direct live fixed replication skips the string.
The previous restore reuse grew the constructor frame from 160 to 176
bytes. SNAPSHOT-RAW-BYTES-JSON-STREAM-001 failed unchanged controls for
captured byte values. Both stay closed. CP4906 isolated allocation
controls passed. CP4908 and CP4909 rejected the 192-counter builder
and direct three-counter writer respectively. Both increased the
compiled writer frame despite matching all nine wire cases.

CP4912 maps RPD-216 to the existing LevelDB bitmap writer. Redpanda
base64_to_iobuf fills writable fragments. Hatrie's independently padded
containers require separate decoder calls. Both bitmap writers use
writeSnapshotValueBinaryBase64 and fall back on a size mismatch. This
covers storage only. The rejected preliminary validation scan slowed
storage by 1.100× and replication by 1.076×. Keep it closed. The
Count-Min writer and sparse restore experiments have different owners.
CP4781 screens Lucene 10.3.0's SIMD-oriented postings decode loop. Hatrie's
token postings are in-memory Roaring bitmap sets, with no compressed FTS
posting stream to decode. FTS-012, FTS-013, and Redpanda RPD-205/208 are
different data representations; the prior WAND and seek calibration closures
do not measure this decoder. Exclude the direct transfer.
CP4784 rechecked Redpanda v26.3.2 and Tantivy 0.27 against the complete
existing source rows. The tiered_v2 reconciliation interval is already RPD-048;
Tantivy posting `rank()` is already FTS-052. Tantivy's restored index sorting
and caller-provided finalization order overlap FTS-022, now updated with those
sources. Tantivy's earlier #2352 removal rationale cited little-to-no benefit
and indexing/merge complexity. Hatrie has no mapping-aware FTS segment path or
matched sort workload, and physical reordering conflicts with source-order
parity. No new source ID or eligible mechanism was added.
CP4785 adds FTS-215 for OpenSearch 3.10's forwarding of bulk visit methods
through `ExitableIntersectVisitor` for cancellable point queries. Hatrie has
columnar numeric min/max segment pruning followed by exact row kernels, but no
BKD point tree or wrapped point visitor. FTS-069 collector batching and
FTS-214 bitset posting iteration are adjacent, different interfaces. No
comparable Hatrie workload or exact local attempt exists; the direct transfer
is excluded and no implementation candidate is selected. CP4786 updates
existing FTS-056 with Tantivy draft PR #3217's plain-column writer and merge
methods. It remains the same block-local fast-field codec; Hatrie has no
matching segmented text owner, and no new source ID or candidate is added.
CP4787 reconciles Tantivy PR #3224's mixed Boolean-union density results into
FTS-039; its local controls remain closed. CP4788 reconciles PR #3291's
SSTable-reader changes into FTS-016 because Hatrie delegates those internals
to Pebble. CP4789 adds FTS-216 for PR #3225's per-term-ordinal expression
memoization. Hatrie's repeated-string SQL dictionary and row-evaluated regex
function provide a distinct candidate path; keep it held until exact
test-first parity and new stable same-workload controls pass. The PR's merged
term ceiling disagrees with its description, and its timings are not Hatrie
measurements.
CP4791 adds FTS-217 for merged Tantivy PR #3261's batch reads of
automaton-selected posting ranges. Hatrie has no file-backed FTS posting
reader or current multi-range caller; SpillableArrangement performs single-key
cold reads, while the parallel replica range helper is an unrelated opt-in
coordinator with no in-tree caller. The prior MZ-029 disk-resident index branch
lacks its base and measured 15.1x slower repeated reads. Upstream review flagged
possible whole-batch byte retention and loss of synchronous adjacent-block
coalescing. Hold without an implementation candidate; require bounded memory,
exact range/order/error/cancellation parity, stable controls and a matched
sparse-read workload if a current caller appears.
CP4792 reconciles open Tantivy PR #3304 into existing FTS-039. It folds in
closed PR #3224's density-based union and adds adaptive buffering plus direct
posting-block bitset fill. The upstream PR reports zero mismatches and gains
across architectures, but unresolved review notes identify a possible
near-sentinel nontermination and about 5x slower wide sparse unions; a resolved
thread reported about 10% slower dense two-clause traversal. Hatrie has no
scorer union or compressed postings stream, and the local FTS-039 candidate
still has no candidate timing because unchanged-source controls failed. This
overlaps FTS-039, FTS-147, and FTS-214; no new row or candidate is added.
CP4817 reconciles open Tantivy PR #3228 into existing FTS-039, with no new
source ID or implementation candidate. It replaces TermSetQuery with Boolean
union and selects a whole-segment bitset for wider sparse-to-moderate all-term
unions during Count and unscored bulk collection. The 5M-document Apple M4 Max
source fixture reports 53-term sparse Count improving from 250 to 92
microseconds, while peak allocation rises from 276 to 544 KB; broader runs
include slower cases and thresholds remain unvalidated on x86 and other
segment sizes. Two upstream correctness review findings remain unresolved.
Hatrie has no scorer union or segment Count path; its related MatchAnyInto
owner already has a density-aware candidate whose unchanged-source controls
failed before candidate timing. Do not treat upstream measurements as local
results or reopen that schedule unchanged.
CP4793 adds FTS-218 for open Tantivy PR #3188's fixed block records and batched
numeric fast-field range decoding. Hatrie has packed in-memory numeric columns
but no persistent fast-field file owner. CH-046 wire compression, CH-048 packed
numeric predicates, CH-07 decoded-block caching, and C216 dictionary selection
are adjacent with different contracts. Redpanda RPD-202/RPD-204 codec trials
are wire-format work and their control or frame findings do not validate this
path. Keep FTS-218 held until a private representation preserves the exported
column contract and exact values, NULL, bounds, and errors, then passes parity
and stable size, random-read, and range-read controls.

CP4794 refreshes existing FTS-014 with merged Tantivy PR #3159. The upstream
Apple Silicon report covers 79 sparse aggregation cases, but review discussion
also cites slower composite cases and a possible worst-case output-allocation
problem. Hatrie's generic sparse-primary index has no rank method or
non-test caller. Current SQL segment min/max searches are an adjacent CH-U18
path; saved point-lookup gains over a linear walk do not measure the upstream
branchless method, and full-range results were within noise. No branchless
parity test, stable same-source controls, or exact failed attempt exists.
The initial screen kept FTS-014 excluded; CP4795 adds a distinct current
nullable-column lookup path as a held byte-level candidate, not a duplicate
source row. Any specialized SQL lower-bound candidate needs its own
correctness and control gates.
CP4795 adds open Tantivy PR #3396's fully populated optional-index block
shortcut to the same FTS-014 row. The upstream method skips bitmap rank/select
for 65,536-row full blocks but retains the dense bytes for older readers. Its
nearly-full benchmark is much faster, while sparse and half-full controls are
slightly slower. Hatrie's `ColumnarPackedColumn.Value` is a live nullable-field
reader that computes a dense index from a per-byte validity bitmap and prefix
rank. A fully set byte permits the exact local expression
`Ranks[byteIndex] + (row & 7)` without changing the exported layout. This is a
byte-level analogue, not Tantivy's block metadata. Existing 75%-NULL lookup
benchmarks use repeating `0x11` bytes and do not cover it. The focused
rank-boundary test passed on unchanged production. Hold this candidate until
test-first full-byte parity, stable same-source controls, and matched
non-full-byte regression checks pass. The existing SQL6 packed COUNT schedule
closed at unstable controls and is a different execution path; do not retry it.
CP4796 adds FTS-219 for open Tantivy PR #3219's direct ordinal-to-`TermInfo`
lookup. Hatrie's `TokenPostingsIndex` resolves a token to its term ID and then
directly indexes aligned `terms`, `postings`, and `termRefRows` arrays; there
is no ordinal-to-term-bytes-to-key-lookup chain. `LowCardinalityStringColumn`
and SQL `DictionaryColumn` also resolve codes by direct array access. The
source's 358 wildcard-body / 21,149-ordinal timings (21–25 ms through `get`,
0.8–1.7 ms through direct ordinal lookup) are upstream-only. This is distinct
from FTS-061's persistent term-block encoding and FTS-216's expression-result
memoization. No exact local attempt or Hatrie benchmark exists; the mechanism
is already represented by direct term-ID access, with no new candidate.

CP4797 adds FTS-220 for open Tantivy PR #3376's read-only bitset iterator and
wordwise intersection. Hatrie's dense Roaring `appendValues` already scans
words with `bits.TrailingZeros64`, so the iterator half is represented. Its
`TokenPostingsIndex.MatchAllInto` still seeds from the smallest posting and
checks other postings row by row; this is a possible distinct dense path, but
the existing `BenchmarkCH025TokenPostings/match_all` is sparse, not a matched
dense workload. The related TR-026 test-only wordwise `BitmapIndex.Intersect`
prototype passed exact parity, while unchanged-source A/A spreads of 11.32%,
13.77%, 3.98%, and 11.88% failed the 5% gate before candidate timing. Keep
that schedule closed and do not count it as FTS performance evidence. Any
adaptation to token postings needs its own exact order/lifecycle parity and
fresh stable same-source controls.

CP4154's current-source FTS screen also checked Tantivy's
membership-only constant scoring and posting rank, plus Lucene's Hunspell
loader, against TT-024 and the Go ASCII lowercase path; none had a matching
local implementation owner.
CP4168 added Tantivy's reported cross-block posting seek bottleneck as a
distinct parked row; Hatrie's Roaring membership path has no matching linear
block walk or measured long-filter caller.
CP4169 added the boxed AND scorer buffer-retention issue as a separate parked
row; Hatrie has no segment scorer that can retain the same kind of buffer.
Tantivy's WAND-family top-K pruning is one implementation candidate within
ranked retrieval, not a separate product feature row. The supplementary
Materialize I/O screen below records two patterns outside the core source-row
total; both overlap existing mechanisms.

CP4187's 53 Redpanda rows are a historical subset. CP4680 reconciled
the current catalog IDs and the newer trials. Run `make verify-catalog-adoption`
for current dispositions. The historical 847 open-or-unverified figure
does not measure eligibility.

### Combined checklist M065 — incremental window maintenance

`INSPIRATION.md` M065 is an umbrella in the combined checklist, not an
additional source-catalog row. Its specialized `hatSql` window operators are
opt-in APIs. Round 2 C225 covers the bounded append-only frame subset (M065d);
Materialize M-U06 owns a distinct signed, retracting `ROWS`/`RANGE`
`DifferentialWindow`. ClickHouse CH-U05 streams bounded window state from direct
`EXTERNAL` sources, while C220 filters already-computed window rows with
`QUALIFY`; these are separate execution stages. Redpanda RPD-002/RPD-003/RPD-023
use “window” for bounded object-store or replication work, not SQL frames. No
exact Tarantool or FTS SQL-window owner was found.

A non-test Go search in the primary checkout found the M065 and
`DifferentialWindow` owners only in implementation files and internal helpers;
there is no SQL planner or materialized-view callsite. The M065d component
benchmark compares rebuilding 1,025 outputs with one append after a 1,024-row
seed, so it is not matched evidence for a current query path. Keep the broad
M065 row open and do not count its API-level benchmark as a production-query
optimization. Do not retry the M065j adaptive distinct slice unchanged: it was
rolled back after 4.4% lower time came with 6.2% more transient bytes. The
separate M065m unchanged-source A/A schedule closed on unstable controls; do
not retry it unchanged. See the [M065d benchmark](BENCHMARK.md#m065d-incremental-frame-windows),
[M065j rollback](BENCHMARK.md#rejected-m065j-small-cardinality-distinct-arrangement),
and [M065m A/A closure](BENCHMARK.md#defer-m065m-one-value-inline-distinct-001).

### Combined checklist M052 — reusable SQL dataflow fragments

`INSPIRATION.md` M052 is an open umbrella, not an additional source-catalog
row. Its checked M052a/M052b items add reusable lowered-plan and caller-owned
fragment APIs; later items add built-in scalar, aggregate, grouping, distinct,
ordered, set-operation, and join operators. Narrow automatic selection is
already wired through `executeSQLAutoNativeDataflow` in the ordinary SQL
executor. It preserves the general executor as the fallback, including for
specialized resolvers, richer plans, and unsupported runtime values;
`DisableNativeDataflow` explicitly selects that fallback. The dispatch is
reached through `ExecuteSQLQueryParameters` and its package callers, including
SQL sessions, pgwire, distributed-query workers, cache monitoring, and the
`hatCache` query wrapper.

The nearest cross-catalog rows are adjacent cache or planning owners, not the
same execution path: Product Idea Gaps CH-U41 persists schema-versioned
prepared templates; Round 2 C213 caches compiled SQL plan handles; Engine
MZ-045 caches workload and arrangement metadata for plan-equivalence/EXPLAIN.
No exact Inspiration Backlog, Tarantool, FTS, or Redpanda row was found. Keep
those plan-cache and advisor capabilities separate from automatic operator
execution.

Focused `hat/hatSql/m052*_test.go` coverage checks plan and fragment
validation, automatic-versus-fallback parity, supported and rejected shapes,
and query result ordering and ownership. The current-primary M052aa automatic
INNER equality join measured 5.478 versus 8.331 ms/op, 7,870,950 versus
14,338,191 B/op, and 57,618 versus 70,711 allocations on the recorded
4,096-by-256 fixture. The M052aa join-frame reuse follow-up closed before
candidate timing because its revised unchanged-source A/A spreads were
6.92%/11.87%/11.79%; do not retry that schedule unchanged. The first M052ae
LEFT-join calibration also closed before implementation at 5.74% spread. Its
materially changed paired controller is still waiting for a fresh strict
`8/8` gate; the last recorded run deferred before setup, so it has no candidate
result. The stack-backed M052i key-scratch attempt was measured and reverted;
do not retry it unchanged. These histories and exact controls remain in
[BENCHMARK.md](BENCHMARK.md).

M052 stays open for additional built-in operator shapes. Count an extension
as a current-path optimization only after exact fallback parity and a stable,
equivalent-work improvement; do not count the opt-in fragment API or component
microbenchmarks as default-path gains.

### Combined checklist M090 — independent compute and storage scaling

`INSPIRATION.md` M090 remains unchecked and is an umbrella, not another source
catalog row. Its checked M090a–M090c items add resolver-only registration,
context cancellation, and projected source reads; they do not provide a
distributed compute/storage protocol or independently scalable deployment.
`SQL_COMPUTE_STORAGE_SEPARATION.md` leaves remote transport, consistency,
authentication, retries, and data locality with the caller. A non-test search
under `hat` and `cmd` found no construction or callsite for
`hatStorage.SQLResolverAdapter`; M090b/M090c are available through optional
contracts and executor dispatch, but no in-repository remote storage consumer
was found.

The M090a matched local-engine benchmark reports 1.00x latency with identical
bytes and allocations, so resolver-only registration itself is not a speedup.
M090b propagates cancellation but leaves successful payload size unchanged.
M090c's deterministic 4,096-row synthetic resolver benchmark reports 9.52x
less source payload and 1.27x regular / 1.19x native query throughput; executor
heap is effectively unchanged, and the workload is not an in-repository remote
deployment. Treat this as a promising transport-level capability result, not
proof of a current application-path gain.

Cross-catalog matches are adjacent rather than equivalent: Product Idea Gaps
M-U23/M-U24 cover cluster admission and workload priority; Engine MZ-018 is an
optional managed-query pool, whose saved comparison is 1.11x slower with 1.26x
the bytes and 1.30x the allocations; Round 2 M221 isolates resource budgets,
while M222 adds replicated-compute availability and its branch-reported refresh
cost is 1.97x CPU and 2.00x bytes/allocations. Do not retry M222 unchanged.
ClickHouse CH-033 fan-out, FTS-024/FTS-025 shard routing, and Redpanda RPD-019
partition parallelism have different query, cache-locality, or storage-work
owners. No exact Tarantool counterpart was found. Keep M090 open and outside
the behavior-preserving optimization count until an existing production
caller and matched end-to-end workload can demonstrate independent scaling
without changing contracts or ordinary execution behavior.

### Combined checklist T042 — recovery-time parallel replay

`INSPIRATION.md` T042 is a combined-checklist item, not an additional row in
the five source catalogs. Its checked T042a replay-apply fast path and T042b
cached replay-metadata path are separate current-path optimizations; neither
implements parallel replay. `CommandJournal.Replay` remains the ordered default
recovery API, and no parallel replay runtime path is retained. The focused
tests and current-path measurements for T042a/T042b are documented in
[`JOURNAL_REPLAY.md`](JOURNAL_REPLAY.md).

All measured parallel fan-out attempts are closed after regressions: trie
mutation locking serialized worker writes while worker scheduling increased
latency or memory. Do not retry the partitioned, independent-key, counter, or
plain-string schedules unchanged ([partitioned](BENCHMARK.md#rejected-t042-partitioned-parallel-journal-replay),
[independent-key](BENCHMARK.md#rejected-t042-independent-key-parallel-journal-replay),
[counter](BENCHMARK.md#rejected-t042-counter-journal-parallel-replay),
[plain-string](BENCHMARK.md#rejected-t042-parallel-journal-replay)).

No exact Product Idea Gaps, Round 2, or FTS owner was found. Product Idea
`M-U50` leaves journal replay to its backup caller, and Backlog `CH-057` uses
replay for idempotency recovery; neither proposes faster journal execution.
Redpanda `RPD-019` schedules partition work and is adjacent, but it does not
parallelize the serialized command journal. Keep T042 open only for a distinct
change to the existing `Replay` API that preserves ordering, record validation,
and corruption detection. The rejected worker/fan-out attempts do not count as
eligible optimizations on current evidence.

## Full-text search overlap

| Source rows | Current implementation evidence | Remaining work and deduplication |
| --- | --- | --- |
| Product Idea Gaps `CH-U13` | `TokenPostingsIndex` supports exact contiguous phrase matching. Token Bloom filtering is a separate opt-in path. | Ranked phrase queries remain open. Ranked token-OR retrieval is covered separately by `CH-U48`. |
| Product Idea Gaps `CH-U48` | `NewRankedTokenPostingsIndex` and bounded `MatchRanked` / `MatchRankedInto` implement opt-in BM25-like token-OR ranking. Ordinary token postings remain unchanged and ranking stays disabled by default. See [CH-U48 Ranked Full-Text Search](CHU48_RANKED_FULL_TEXT.md). | Keep phrase ranking distinct from token-OR ranking. WAND pruning is a possible implementation optimization for this path, not a second ranking feature. |
| Inspiration Backlog `CH-25`, `CH-26` | `CH-25` is the opt-in exact token-to-row `TokenPostingsIndex`; `CH-26` is the separate SQL phrase/proximity predicate path. | `CH-25` overlaps the postings component of `CH-U13` and FTS-019; `CH-26` overlaps phrase behavior in `CH-U13`/`TT-024`. CH-25's postings API is not wired into SQL; CH-26 uses the SQL text index only when callers opt in. No application-level in-repository caller of either surface was found. Keep API surfaces, phrase metadata, and opt-in costs separate. |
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

## FTS primary-catalog deduplication (FTS-001 through FTS-266)

This mapped prefix crosswalks supplementary FTS source ideas against each of
the five primary catalogs. `None` means the catalog has no matching FTS
optimization row; related rows are named with their different owner or
contract. The map records local callers, tests, benchmark scope, and failed
calibrations so a later screen does not reopen a closed attempt unchanged.

| FTS row | Product Idea Gaps | Engine Ideas | Inspiration Backlog | Inspiration Round 2 | Redpanda Ideas | Current owner, caller, tests, benchmark, and failed attempts | Dedup disposition |
| --- | --- | --- | --- | --- | --- | --- | --- |
| FTS-001 | `CH-U48` is the ranked owner; `CH-U13` is the separate phrase path. | None: no ranked token-search row. | `CH-25` covers postings and `CH-26` phrase/proximity, not ranked top-K. | `C222` aggregate top-K and `M216` incremental arrangement top-K have different owners and result contracts. | None: no full-text ranking pattern. | Owner: `TokenPostingsIndex.MatchRankedInto`. Hatrie computes one corpus-wide average length and has no segment-local Block-WAND maxima, fieldnorm metadata, encoded skip-metadata owner, or ranked conjunction scorer. Its test-only WAND candidate uses row-ordered cursors and a length-independent per-term upper bound, then delegates accepted scores to the exact scorer. Tantivy issue #3389 reports a correctness miss when segment-local and searcher-wide averages differ; open PR #3357 fixes a full-block bound under disabled fieldnorms, PR #3236 adds fieldnorm-aware bounds/cache corrections, and PR #3231 fixes conjunction score and pruning-bound alignment with canonical intersection scoring. Neither stored source-metadata path exists in Hatrie's production scorer. `TestCHU48WANDCandidate` passed 12 parity/lifecycle cases. The [ranked baseline](BENCHMARK.md#chu48-ranked-full-text) exists; both unchanged-source WAND A/A schedules closed on unstable controls before candidate timing ([original](BENCHMARK.md#defer-chu48-bm25-wand-exact-topk-001), [expanded](BENCHMARK.md#defer-chu48-bm25-wand-expanded-aa-001)). Tantivy PR #3390's cache, #3388's clause-order change, #3357's fieldnorm-disabled bounds, and #3236's fieldnorm-aware Block-WAND corrections remain recorded in their [source screens](BENCHMARK.md#fts-001-source-screen-tantivy-pr-3390-global-stat-block-maxima-2026-12-29), [here](BENCHMARK.md#fts-001-004-source-screen-tantivy-pr-3388-clause-order-block-wand-2026-12-29), [here](BENCHMARK.md#fts-001-source-screen-tantivy-pr-3357-fieldnorm-disabled-wand-2026-12-30), and [here](BENCHMARK.md#fts-001-source-screen-tantivy-pr-3236-fieldnorm-aware-block-wand-2026-12-30), plus the [PR #3231 screen](BENCHMARK.md#fts-001-source-screen-tantivy-pr-3231-conjunction-score-and-pruning-bounds-2026-12-30). No non-test Hatrie FTS caller was found. | Nested under CH-U48; #3390 is a cache variant, #3388 is a WAND scoring/range variant, and #3357/#3236 are stored-bound corrections, and #3231 is a conjunction-specific score/bound correction; none has a matching production Hatrie owner. Issue #3389 and those PRs identify Tantivy correctness risks, not evidence of a transferable Hatrie speedup. Hatrie has no equivalent segment/fieldnorm metadata owner. Keep both closed A/A schedules closed; no candidate timing exists. |
| FTS-002 | `CH-U48` shares the postings index, but its ranked scorer is not `MatchAllInto` intersection ordering. | None: no FTS scorer-cost row. | `CH-25` is the same postings capability; `TR-30`/`TR-31` choose among SQL index estimates, not term postings. | `M218` chooses point lookup versus arrangement scan, a different planner decision. | None: no posting-intersection pattern. | `MatchAllInto` already picks the term bitmap with minimum `Count()`. `TestCH025TokenPostingsIndexSearchAndUpdates` covers exact results; [`BenchmarkCH025TokenPostings`](hat/hatDataStructure/ch025_token_postings_index_benchmark_test.go) includes a synthetic `match_all` case, but no isolated seed-choice comparison or non-test FTS caller was found. The older three-allocation benchmark is explicitly historical, not a current comparison ([failed-history review](BENCHMARK.md#candidate-chu13-matchall-stack-scratch-001)). | Already implemented. Preserve current exact ordering; do not count the same owner twice. |
| FTS-003 | `CH-U17` selects dense or sparse representations for integer membership, not token-posting intersections. | `CH-048` has predicate masks and typed validity bitmaps, a different filter owner. | `CH-38` bitmap aggregation and `TR-26` typed bitmap indexes have different query owners. | None: no FTS dense-count row. | None: no FTS bitmap-count row. | Hatrie's `RoaringBitmap` has sparse-array and dense-bitset containers. `TestCH025TokenPostingsIndexZeroValueAndDensePosting` checks dense posting results, but no separate exact FTS intersection-count path, caller-level workload, or count-only benchmark was found. Related TR-026 `BitmapIndex.Intersect` parity passed under a different typed-index owner, but its unchanged-source ten-pair A/A closed on unstable controls before candidate timing ([record](BENCHMARK.md#tr-026-dense-intersection-aa-closure)); it is not FTS count evidence. | Conditional screen only after a real caller workload shows bitmap intersection/counting is hot; do not retry the separate TR-026 schedule unchanged; no FTS candidate selected. |
| FTS-004 | `CH-U18`/`T-U55` prune storage-key ranges; `CH-U48` owns ranked postings but has no interval collector. | `CH-002`/`CH-003` prune storage marks and partitions, not ranked DocId intervals. | `CH-23`/`TR-25` plan primary-key ranges; `CH-25` has postings without segment-local range collection. | `T218` proposes multi-part TREE range scans under a different index contract. | None: no FTS DocId-range collector. | Open Tantivy PRs #3386/#3387 add segment-local range pruning and scorer reuse; #3388 stacks on #3387 to seek over disjoint-range gaps. Its source benchmark improves 64 sparse ranges but regresses unrestricted four-term union. Hatrie's `TokenPostingsIndex.MatchRankedInto` has no interval parameter, range-docset owner, or segment collector; CH-U48 parity tests and its benchmark cover whole-index ranking only. No FTS-004-specific local attempt or range-workload timing exists. | Exclude the range API because it adds query behavior without a matching Hatrie owner or caller. Also exclude #3388's clause-order score change because low score bits and top-K ties can change. Keep FTS-001/005 WAND A/A schedules closed and count #3386–#3388 under existing FTS-004 rather than adding duplicate IDs. |
| FTS-005 | `CH-U48` shares the postings owner but does not specify container seeking; `CH-U17` is only a representation analogy. | `TT-022` uses the general bitmap index; its SQL wiring is caller-owned and not FTS block seeking. | `TR-58` already covers Roaring sparse-array lower-bound lookup; `TR-26` is the separate typed bitmap index. | `T221` is a separate BITSET index proposal, not a posting cursor. | None: no FTS block-seek pattern. | Hatrie owns `RoaringBitmap`: sparse containers use `roaringLowerBound`, dense containers use bitsets, and `Contains` probes those representations. `TestRoaringBitmapLookupBoundaries` and `BenchmarkRoaringBitmapLookupFastPathC211` cover the existing lookup path. `MatchAllInto` bounded scratch is a separate experiment: exact parity passed, its original A/A closed on unstable controls before candidate timing, and only a materially changed longer-window schedule is preregistered ([A/A history](BENCHMARK.md#experiment-chu13-matchall-stack-scratch-001), [changed schedule](BENCHMARK.md#retry-chu13-matchall-stack-scratch-long-window-001)). No non-test FTS caller was found. | Count the existing Roaring lower-bound work under `TR-58`; keep the separate scratch calibration gated and do not retry the failed schedule unchanged. |
| FTS-006 | `CH-U48` is a nearby ranked-postings owner, not an all-document scorer. | None: no saturated-posting scorer row. | `CH-25` is the base postings capability, without all-document substitution. | `C222` aggregate top-K and `M216` incremental arrangement top-K are different owners. | None: no full-text scorer pattern. | `TokenPostingsIndex` stores bitmap membership, not scorer objects. `TestCH025TokenPostingsIndexZeroValueAndDensePosting` covers a dense posting, but no repeated full-cardinality caller workload, non-test FTS caller, or all-document benchmark was found. | Conditional only if a current caller shows a costly repeated full-cardinality posting; no implementation is selected. |
| FTS-007 | `CH-U13` and `CH-U48` cover positive phrase and token-OR matches; neither exposes excluded postings. | `TT-024` covers positional phrase and same-field union behavior, not an excluded-docset query. | `CH-25`/`CH-26` cover positive posting and phrase search. | None: no excluded-postings FTS row. | None: no excluded-postings FTS pattern. | `TokenPostingsIndex.MatchAll` and `MatchAny` accept positive terms only; no excluded-postings owner, focused test, or benchmark exists. Adding exclusion behavior would add a query/API contract. | Exclude from the behavior-preserving optimization set; do not add a new query mode under this goal. |
| FTS-008 | `CH-U13` is the phrase owner; `CH-U48` remains separate token-OR ranking. | `TT-024` partially adopts positional postings and exact phrase/proximity execution. | `CH-25`/`CH-26` map to the same postings and phrase family. | None: no corresponding FTS phrase-scoring row. | None: no phrase-postings FTS pattern. | `materializedTextIndex.matchingRows` seeds from the shortest posting, intersects other token rows, then checks positions. `TestTT024MaterializedTextIndexMatchingRowsParity` and `TestTT024TextIndexIsOptInAndPreservesSQLPhraseSemantics` cover exact behavior. The [20,000-row synthetic baseline](BENCHMARK.md#tt-024-text-index-persistence) measured 35.53 us/op, 30,896 B/op, and 210 allocs/op versus 28.66 ms/op for a full scan; no non-test application caller was found. The same-owner cursor candidate closed at 57.8% A/A spread before comparison ([record](BENCHMARK.md#defer-tt024-posting-lookup-cursor-001)); the separate CH-U13 two-token pair path also closed before candidate timing ([record](BENCHMARK.md#candidate-chu13-two-token-posting-fastpath-001)). | Existing intersection-before-position behavior is present. Preserve parity and keep both closed calibrations closed unless a materially changed control first passes. |
| FTS-009 | `CH-U13` phrase matching has no regex scorer; `CH-U48` ranks ordinary token queries. | `TT-024` is positional phrase matching without regex expressions. | `CH-051` already compiles literal SQL regex programs once per bound expression; this shares the compile-once technique but not the FTS query owner. | None: no regex-phrase FTS row. | None: no regex-phrase FTS pattern. | `hat/hatSql/regex.go` prepares literal `REGEXP`/`REGEXP_LIKE`/`REGEXP_EXTRACT` programs. `TestCH051RegexLiteralEvaluation` and `TestCH051RegexPredicateLiteralEvaluation` cover reuse and exact results. [The recorded benchmark](CH051_PREPARED_REGEX_PROGRAMS.md) reports 188.1 ns/op, 112 B/op, and 1 alloc/op for prepared `REGEXP_LIKE`, versus 3,158 ns/op, 4,071 B/op, and 50 allocs/op before preparation. No regex phrase API or FTS caller exists. | Deduplicate the generic mechanism with `CH-051`; do not add regex matching semantics to the FTS surface. |
| FTS-010 | `CH-U13` and `CH-U48` are FTS owners, but neither provides an automaton query. | `TT-024` has an opt-in sorted token-key sidecar for `CONTAINS_PREFIX`; that prefix API is adjacent and does not scan automaton postings. | `CH-25`/`CH-26` cover the base FTS postings and phrase behavior, not automata. | None: no automaton-postings FTS row. | None: no automaton-postings FTS pattern. | Tantivy 0.27's `warm_postings_automaton_with_bitset` (PR #3157) has no Hatrie automaton query or postings owner. The existing TT-024 prefix sidecar is a different query path, and `BuildTextIndex` has no in-repository non-test application caller. The adjacent test-only prefix-streaming A/A closed at unstable unchanged-source controls before candidate timing; it does not measure automaton warming. No automaton workload or local attempt exists. | No direct owner or measured current path; do not add an automaton/query surface solely to mirror the product or retry the adjacent prefix calibration unchanged. |
| FTS-011 | `CH-U17` stores sparse/dense query-side `IN` sets; `CH-U18` prunes ordered primary marks. Neither scans dynamic-field existence. | `CH-048` runs typed `IS NULL`/`IS NOT NULL` over validity bits; `CH-002` prunes physical ranges, not JSON field presence. | `CH-06` caches sparse primary marks; `TR-26` maps values to row bitmaps; `CH-38` covers bitmap aggregates and set operations. | `T221` is a low-cardinality BITSET membership index, not a dynamic-field existence scorer. | None: `RPD-025` is only a general memory-bandwidth profiling lens. | `executeSQLColumnarMapScan` handles public SQL `JSON_EXISTS`; current multi-path disjunctions evaluate per row and binary-search each requested top-level key. The CH-030 single-path benchmark does not isolate this case. No non-test application caller was found. Test-only FTS-011 v5 closed before timing after its first same-source resource arms differed by 24 bytes and one allocation; v6's consumed one-shot closed on its internal runnable-count gate before fixture setup. Neither schedule ran candidate timing or changed production source. | Screen only a row-local scan for same-field top-level `JSON_EXISTS` OR branches. Preserve nested/mixed-predicate fallbacks, and do not retry the closed v5/v6 schedules unchanged. |
| FTS-012 | `CH-U15` writes packed decimal predicate results to caller-owned bitmap words; `CH-U22` is columnar ingestion, not an FTS decoder. | `CH-048` has packed numeric and dictionary predicate kernels; `MZ-026` consumes dictionary codes for grouping. Neither owns FTS fast-field range decoding. | `TR-19a` dispatches existing column layouts; `CH-51` encodes low-cardinality strings. Neither is an FTS bit-unpack path. | `T217` proposes columnar storage and `C216` chooses dictionary layouts; neither supplies an FTS range decoder. | `RPD-205` owns Hatrie's whole-block bit-packed uint64 decode, not a search fast-field range reader. | Draft Tantivy PR #3336 specializes `BitUnpacker::get_range` for aligned and constant bit widths and adds runtime AVX2 dispatch. It has no comparative timing and an unresolved review question about dispatch. Hatrie's `DecodeBitPackedUint64` validates then materializes a full `[]uint64`; no Hatrie FTS fast-field/range caller exists. RPD-205's existing decode schedule is adjacent and still gated; earlier indexed/advancing variants were rejected before timing for stack-frame growth. No exact PR #3336 local attempt or matched timing exists. | Keep held under existing FTS-012; require a matching search-column range caller and measured decode cost. Do not count the unrelated full-block codec or decimal result masks as an FTS owner. |
| FTS-013 | `CH-U15` is portable word-parallel decimal arithmetic and explicitly leaves architecture-specific SIMD outside its scope. | `CH-048` is the nearby SIMD/generic predicate owner, but its typed kernels do not add NEON/SVE FTS filters. | `TR-26` bitmap membership and `TR-58` lower-bound lookup are data-structure paths, not architecture-specific vector filters. | `C216` dictionary selection and `T221` BITSET membership have no ARM vector filter. | `RPD-025` asks for memory-bandwidth profiling but identifies no SIMD owner. | CH-U15 and CH-048 focused tests cover exact portable results and fallback; their recorded measurements are Linux/amd64. No ARM FTS workload, NEON/SVE implementation, benchmark, or matching failed candidate was found. | No architecture-specific FTS path is selected; retain portable semantics and require ARM parity plus representative profiles before any SIMD work. |
| FTS-014 | `T-U54` stores sparse primary-key marks and `CH-U18` prunes composite primary ranges; neither computes optional-column rank. | `CH-002` skips physical primary-key ranges, not positions within a sparse fast field. | `CH-06` caches sparse marks; `TR-25` plans scalar composite-prefix ranges. These are range-skip paths, not rank queries. | `T218` covers ordered TREE prefix/range scans; `T221` covers membership, not rank. | No Tantivy optional-column rank owner; Hatrie has a current nullable-column reader. | Tantivy PR [#3159](https://github.com/quickwit-oss/tantivy/pull/3159) is branchless sparse optional rank; open PR [#3396](https://github.com/quickwit-oss/tantivy/pull/3396) skips bitmap rank/select on fully populated 65,536-row blocks. `ColumnarPackedColumn.Value` is reached through `ColumnarBatch.Value` and prepared SQL field readers. It loads a validity byte, checks one bit, then adds a lower-bit popcount to the prefix rank. When the byte is `0xff`, the exact local dense index is `Ranks[byteIndex] + (row & 7)`. This byte-level analogue requires no layout field or API change; current packed lookup benchmarks use 75%-NULL repeating `0x11` bytes and miss the full-byte case. The unchanged rank-boundary test passed; no exact fast-byte attempt was found. | Hold a private full-validity-byte candidate for parity and stable controls. The existing SQL6 packed COUNT A/A schedule failed its stability gate on a different execution-level method; do not retry or reuse it. Existing T-U54 primary-key windows and CH-U18 segment pruning are separate owners. |
| FTS-015 | `T-U23` provides typed tuple multikey lookup while nested-array expansion remains caller-owned; `CH-U20` covers selected JSON/array subcolumns, not indexed ranges. | `CH-045` prunes nested map paths; `TT-020` scans ordered scalar-key ranges. Neither ranges over multiple values per field. | `TR-53` compacts multikey posting lists; `TR-26` is exact bitmap membership; `TR-25` covers scalar composite ranges. | `T222` proposes array-valued multikey indexes; `T218` is an ordered TREE range index. Neither is a multi-valued fast-field range query. | None: no multi-valued FTS range pattern; `RPD-025` is only a broad profiling lens. | The SQL `ARRAY_CONTAINS` multikey resolver preserves exact membership (`TestSQLJSONMultikeyIndexUsesArrayMembershipAndRefreshes`); its 10,000-row, 1%-selective scan comparison measured 230.1x lower median query time, but does not measure range semantics or resident index memory ([benchmark](BENCHMARK.md#sql-json-multikey-index-planner-fix)). `TupleMultikeyIndex` is also exact lookup; its small-scratch A/A closed at 20.02% paired spread before candidate timing ([failed calibration](BENCHMARK.md#candidate-tuple-multikey-set-small-scratch-001)). | Existing equality membership is adjacent only. Multi-valued range queries would add semantics; keep them outside this behavior-preserving optimization set. |
| FTS-016 | `CH-U18`/`T-U55` prune physical primary-key ranges, not term streams. | `TT-024` has an opt-in sorted token-key prefix lookup, not an SSTable/automaton streamer. | `CH-25`/`CH-26` own postings and phrase search; `TR-58` is Roaring lower-bound lookup, not a term-range streamer. | `T218` covers ordered TREE ranges, not automaton-driven term streams. | None: no term streamer or automaton range row; `RPD-025` is only a general profiling lens. | Tantivy PR #3291 merged a cluster of reader changes: automaton pruning through the block-index FST, terminal-prefix caching within blocks, lazy `TermInfo` decoding, zero-copy uncompressed blocks, and reused thread-local Zstd decompression. It reports SSTable overall latency improvements of 12.5% on Zen 5 and 10.1% on Graviton4, plus 47.6% and 49.0% for JSON regex, respectively; these are not Hatrie results. Open draft PR #3368 adds SSTable dictionary-block iteration and a bounded decoded-byte cache with lazy UTF-8 validation, without a comparative benchmark. `HatTrie.ResolveSQLTextPrefixSource` binary-searches sorted token keys and consumes only matching prefixes. Its 10,000-row, 100-result, five-token benchmark measured 71,786 ns/op indexed versus 15,348,738 ns/op scan (213.8x), a token-prefix workload rather than SSTable streaming ([benchmark](BENCHMARK.md#tt-024-sql-text-token-prefix-lookup)). Hatrie writes SSTables through Pebble and reads via its public DB API; it does not own the block-index FST, value reader, decompressor, or term-block dictionary/cache internals. The adjacent test-only streaming matcher A/A failed its 5% gate on all three workloads (22.51%, 11.96%, 12.98%) before candidate timing; it is not an SSTable streamer ([record](BENCHMARK.md#candidate-tt024-streaming-prefix-scan-001)). | Prefix lookup is adjacent and already implemented. No direct FTS streamer or SSTable block-reader owner or caller-level automaton bottleneck is identified. Keep the merged reader cluster and open draft #3368 screened under FTS-016; do not add a duplicate row or claim their upstream results as Hatrie evidence. |
| FTS-017 | `CH-U09` persists versioned SQL cache snapshots, not FTS segments; `CH-U13`/`CH-U48` are in-memory FTS owners. | `TT-024` exports one deterministic `HTI1` text-index frame; it has no segment writer or merge pipeline. | `CH-25`/`CH-26` cover postings and phrase behavior; `TR-21a` builds a secondary index online, not FTS segments. | `C216` selects dictionary layouts, not segment output. | `RPD-017` covers lifetime-bounded buffer borrowing in wire/replication, while `RPD-031`/`RPD-032` cover compaction memory/scheduling; neither owns an FTS segment writer. | Open Tantivy PR #3283 reuses stored position deltas in plain and sorted term-postings segment merges. Hatrie's `materializedTextPosting` keeps absolute position integers in memory, and `MarshalTextIndex` emits deltas once into a whole-index `HTI1` frame; no merge of positional segments exists. Existing `TT-024` build/marshal/restore timings do not isolate merge work. No non-test in-repository `BuildTextIndex` caller, exact merge attempt, or local candidate timing was found. The `TT-024` cursor A/A closure concerns query lookup, not this writer path. | Deduplicate #3283 under FTS-017 and exclude direct transfer because Hatrie has no segment-merge writer or caller. Preserve snapshot bytes and validation. |
| FTS-018 | `CH-U16` adapts dictionary storage; `CH-U13`/`CH-U48` are search owners, with no term-facet aggregation. | `MZ-026` has code-keyed SQL `GROUP BY`, not FTS term aggregation. | `CH-38` is SQL aggregate syntax/state; it does not count FTS terms. | `C216` selects columnar dictionary layouts, not FTS facets. | None: no term-facet aggregation pattern; `RPD-025` is only a generic profiling lens. | SQL already has two neighboring dictionary-group paths: `executeSQLColumnarDictionaryGroupAggregate` indexes state by trusted dictionary code, while `executeSQLColumnarDictionaryGroupStates` uses a code-to-state map. The 20,000-row/64-value MZ-026 code-keyed `GROUP BY` measured 2.57 ms versus 4.54 ms before (1.77x; 4.66x fewer bytes and 36.31x fewer allocations), but this compares SQL grouping with the row executor, not Tantivy's terms collector or its storage strategies ([benchmark](BENCHMARK.md#mz-026-columnar-dictionary-group-keys)). `TestSQLColumnarTwoLevelGroupAggregateMatchesSequentialResults` covers adjacent SQL semantics. No FTS caller, matching benchmark, or failed FTS attempt was found. | No direct FTS owner or new behavior-preserving candidate. Deduplicate the SQL paths under MZ-026; do not count general SQL grouping as an FTS term-aggregation optimization. |
| FTS-019 | `CH-U13` supplies exact phrases; `CH-U48` separately stores opt-in term frequencies and document lengths for ranking. | `TT-024` supplies positional SQL phrase/proximity postings and `HTI1` snapshots. | `CH-25`/`CH-26` cover exact term postings and phrase/proximity search. | None: `C216` dictionary layouts and `C222` aggregate top-K are different owners/contracts. | None: no Lucene-style postings storage row. | `TestCH025TokenPostingsIndexSearchAndUpdates`, `TestCHU13PhrasePostingsIndexMatchesContiguousNormalizedTokens`, `TestCHU48RankedTokenPostingsIndex`, and TT-024 phrase/persistence tests cover the split owners. CH-U13's 20,000-row fixture records 273,344 additional tracked phrase bytes; CH-U48's 100,000-document benchmark measures ranked limit-10 at 224,278 ns/op versus 65,635 ns/op for plain postings and 1,475,217 ns/op for scan. TT-024's synthetic 20,000-row phrase query measures 35,530 ns/op versus a 28,656,751 ns/op scan ([CH-U48](BENCHMARK.md#chu48-ranked-full-text), [TT-024](BENCHMARK.md#tt-024-text-index-persistence)). No in-repo application caller combines these opt-in structures, and no separate postings-format attempt was found. | Existing split capabilities, not an unimplemented optimization. Preserve opt-in ranking/phrase memory and separate API semantics; do not duplicate the feature or infer a caller-level gain from synthetic tests. |
| FTS-020 | `CH-U13` is the exact phrase owner; `CH-U48` ranks token OR and is not the phrase-pair index. | `TT-024` uses per-token positions, not the CH-U13 bigram candidate structure. | `CH-26` covers exact phrase/proximity queries; `CH-25` is the base postings owner. | None: no exact-phrase bigram FTS row. | None: no phrase-bigram FTS pattern. | CH-U13 already keeps adjacent term-pair Roaring postings plus encoded row sequences; `rarestPhrasePostingLocked` selects a pair candidate and exact sequence verification preserves phrase boundaries. `TestCHU13PhrasePostingsIndexMatchesContiguousNormalizedTokens` and lifecycle tests cover updates/deletes; `PhraseInfo` reports the retained bigram payload. The test-only two-token direct-emission candidate passed parity but its six unchanged-source A/A workloads ranged from 23.09% to 104.56% spread, so candidate timing never ran and production stayed unchanged ([failure](BENCHMARK.md#candidate-chu13-two-token-posting-fastpath-001)). TT-024's 20,000-row benchmark is separate and synthetic ([history](BENCHMARK.md#tt-024-text-index-persistence)). | Elastic-style bigram postings already exist in opt-in CH-U13. Do not add a duplicate sidecar or retry the closed direct-emission schedule unchanged; reopen only with a materially different stable measurement design. |
| FTS-021 | `CH-U13`/`CH-U48` cover phrase and ranked token queries, not a standalone prefix-postings API. | `TT-024` already has the opt-in sorted token-key `CONTAINS_PREFIX` sidecar. | `CH-25`/`CH-26` are the base postings/phrase APIs; `TR-58` is generic bitmap lower-bound lookup, not text-prefix indexing. | `T218` covers ordered TREE prefix/range scans with different keys and query semantics. | None: no text-prefix index row. | `HatTrie.ResolveSQLTextPrefixSource` binary-searches sorted token keys and unions only matching postings. `TestSQLTextIndexPrefixContains`, normalization/refresh tests, and missing-index coverage preserve behavior. The 10k-row/100-match indexed query measured 71,786 vs 15,348,738 ns/op (213.8x; [baseline](BENCHMARK.md#tt-024-sql-text-token-prefix-lookup)). No in-repo application caller was found. Test-only direct-posting parity passed, but the 8×300 ms A/A failed all six spread gates and the changed 8×2 s schedule failed its four completed controls; candidate timing never ran ([short schedule](BENCHMARK.md#tt024-prefix-single-posting-aa-closed), [long schedule](BENCHMARK.md#tt024-prefix-single-posting-long-aa-closed)). | The opt-in SQL analogue already exists. Do not add a duplicate prefix index or retry either closed A/A schedule unchanged; reconsider the direct-posting shortcut only with a materially different stable method and a qualified caller. |
| FTS-022 | `CH-U18` prunes primary-key marks; `CH-U13`/`CH-U48` own text search, with no physical text-row sort. | `TT-024` preserves source order; `MZ-038` orders typed-table arrangements, not FTS document rows. | `CH-25`/`CH-26` are text postings; `TR-25` plans scalar composite ranges, not FTS row clustering. | `T218` is an ordered TREE index, not physical ordering of text documents. | `RPD-019` concerns partition-work skew, not text-row sorting. | `TestSQLTextPhraseResolverPreservesSourceOrder`, `TestSQLTextPhraseIndexUnionDeduplicatesAndPreservesSourceOrder`, and `TestTT024TextIndexUnionLargeSourceParity` cover source-row ordering. The synthetic 20k-row phrase benchmark measures indexed lookup vs scan, not physical reordering ([benchmark](BENCHMARK.md#tt-024-text-index-persistence)); no FTS row-sort attempt or matching benchmark was found. | Do not reorder rows under the current source-order behavior. A permutation-aware index/update path needs exact ordering parity and a measured current workload before selection. |
| FTS-023 | `CH-U13` preserves phrase boundaries; `CH-U48` ranks token-OR results. Neither defines cross-field consolidation. | `TT-024` builds an index for one explicit field; there is no `copy_to` field group. | `CH-25`/`CH-26` cover postings and phrase predicates, not cross-field concatenation. | None: no cross-field FTS consolidation row. | `RPD-017` concerns immutable buffer ownership, not field aggregation. | `TestSQLContainsPhraseAndProximity` and `TestTT024TextIndexIsOptInAndPreservesSQLPhraseSemantics` cover the existing query surface. The TT-024 synthetic benchmark indexes one field and does not measure `copy_to` ([benchmark](BENCHMARK.md#tt-024-text-index-persistence)); no cross-field candidate or matching failed attempt was found. | Exclude: combining fields can change phrase membership, token positions, ranking, and result order. It is not a behavior-preserving optimization without explicit boundary equivalence. |
| FTS-024 | None: no FTS constant-keyword or FTS shard-pruning row. | `CH-033` provides opt-in fan-out; `CH-035` adds opt-in safe remote-shard pruning from bound partition predicates. | `CH-20` is parallel replica coordination; `CH-35` is enum encoding, not query pruning. | `M225`/`M226` persist shard ownership/consensus metadata, not query-time exclusion. | `RPD-030` prefers an eligible replica region; locality is not shard pruning. | `SQLDistributedQueryShardPruner` skips only when adapter metadata proves exclusion; unavailable metadata keeps the shard and metadata errors abort before remote reads. Focused tests cover bound predicates, fallback, empty aggregate shape, and errors. Eight-shard benchmark: pruning seven measured 4.17x faster, 4.50x fewer bytes, and 5.05x fewer allocations ([CH-035](BENCHMARK.md#ch-035-remote-shard-pruning)). No FTS-specific failed attempt was found. | Reuse CH-035 for a caller with safe partition metadata; do not add a duplicate FTS shard phase or a built-in constant-keyword field without a separate measured owner. |
| FTS-025 | Engine `TT-003` is adjacent: its bounded stable-key failover route cache can keep a key on one route while the topology is stable, but it has no search/cache caller or explicit warm-cache-affinity contract. | `CH-033` is distributed fan-out; `CH-020` is remote-part metadata, neither routes repeat searches to warm caches. | `CH-20` parallelizes reads but does not retain request-to-replica affinity. | `T202` elects leaders; it does not choose a warm read replica per request. | `RPD-030` partially overlaps: `PreferredRegions` ranks only consistency-eligible replicas and falls back safely. | `SelectReadReplica` has no non-test caller; `hatSql.ReadReplicaSet` is round-robin and also has no in-repo caller. `TestSelectReadReplicaPrefersConfiguredRegionWithoutReducingEligibility` covers preference/fallback. C213's 1,024-candidate selector benchmark measured 32,584→20,022 ns/op with zero allocations, but not request routing, cache hits, or network latency ([selector benchmark](BENCHMARK.md#read-replica-selection-fast-path)). TT-003's separate route-cache lookup is 12.35 vs. 7.868 ns/op for a static scan (1.57x slower, both zero allocations) and also has no non-test caller; this does not measure search-cache hits ([route-cache benchmark](BENCHMARK.md#tt-003-failover-route-cache)). No warm-affinity attempt or failed calibration was found. | Count region preference as partial overlap only. TT-003's health-aware stable-key router is an adjacent opt-in control-plane capability, not evidence of warm search-cache affinity. Do not add sticky routing without a current caller and consistency-preserving end-to-end cache workload; selector timings are not an end-to-end gain. |
| FTS-026 | `CH-U13`/`CH-U48` are opt-in phrase/ranked owners; neither changes default token matching to prefix or infix. | `TT-024` has an explicit opt-in SQL `CONTAINS_PREFIX` sidecar; it is separate from standalone postings modes. | `CH-25`/`CH-26` define existing token and phrase queries; `TR-58` is bitmap lookup, not infix search. | `T218` is an ordered TREE prefix/range index, not default text-prefix or infix matching. | None: no default-prefix or infix FTS row. | `TestSQLTextIndexPrefixContains`, `TestSQLTextPrefixContainsWithoutIndex`, and `TestSQLTextPrefixResolverRefreshesAndNormalizes` cover the separate SQL prefix contract. Its 10k-row indexed-vs-scan benchmark is 213.8x CPU faster, not a default-prefix or infix workload ([baseline](BENCHMARK.md#tt-024-sql-text-token-prefix-lookup)). The one-token direct-posting shortcut passed parity but both A/A schedules closed before candidate timing; preserve those failures ([short](BENCHMARK.md#tt024-prefix-single-posting-aa-closed), [long](BENCHMARK.md#tt024-prefix-single-posting-long-aa-closed)). | Keep existing explicit query semantics. Do not make prefix matching default or add infix behavior; do not retry the closed shortcut schedules unchanged. |
| FTS-027 | `CH-U13`/`CH-U48` depend on their established token boundaries; no structured-identifier separator setting is defined. | `TT-024` stores `TextTokenPositions`; it has no per-field separator configuration. | `CH-25`/`CH-26` own token and phrase semantics, not identifier splitting. | None: no FTS token-separator row. | None: no FTS token-separator row. | The FTS tokenizer uses its letter/digit boundary rule, while SQL `TextTokens`/`TextTokenPositions` use Unicode letter/number boundaries. `TestCH025TokenPostingsIndexNormalizationAndReusableBuffers`, `TestCHU13PhrasePostingsIndexMatchesContiguousNormalizedTokens`, and TT-024 phrase tests cover existing normalization/positions. No identifier-specific benchmark or separator-change attempt was found. | Exclude: changing separators alters token IDs, phrase positions, and results. Any new rule needs an explicit API contract and cross-owner compatibility tests. |
| FTS-028 | `CH-U13`/`CH-U48` are opt-in index/query owners, not global searchable-field settings. | `TT-024` builds an index for one caller-selected field and leaves it disabled by default. | `CH-25`/`CH-26` cover indexed text behavior, not global searchable attributes. | None: no searchable-field configuration row. | None: no searchable-field configuration row. | `MaterializedSource.BuildTextIndex(field)` takes one explicit field; `TestTT024TextIndexIsOptInAndPreservesSQLPhraseSemantics` verifies unbuilt fallback and matching results, and TT-024 persistence tests cover the selected field. The 20k-row build/persistence measurements are single-field only ([benchmark](BENCHMARK.md#tt-024-text-index-persistence)); no non-test caller or global field-setting candidate was found. | Existing explicit field selection already avoids indexing other fields. Do not add a global setting that changes which fields match or are indexed by default. |
| FTS-029 | `CH-U13` owns text indexing; `CH-U21` streaming ingestion and `CH-U22` columnar append are adjacent data-ingest APIs, not FTS batching. | `TT-024` builds a selected field in one snapshot pass and then maintains it on inserts/upserts; `TT-030` batches catalog DDL, not document indexing. | `CH-09` batches asynchronous inserts; `CH-25`/`CH-26` own FTS, and `TR-57` changes generic `UpsertBatch` representation. | `C202` batches async writes by partition; `C201` is an adaptive async-flush rejection, not an FTS batch. | `RPD-001` batches small writes generally, not text-index updates. | `TestTT024TextIndexMaintainsInsertAndUpsert` covers incremental maintenance. The 20k-row `BuildTextIndex` benchmark is 32.76 ms, 26.26 MB/op, and 260,258 allocs/op, with no batch-vs-sequential comparison or non-test caller ([benchmark](BENCHMARK.md#tt-024-text-index-persistence)). The unrelated C201 adaptive flush was 2.8–3.0x slower and reverted ([failure](BENCHMARK.md#c201-rejected-adaptive-asynchronous-batch-flush)); no FTS-batch attempt was found. | Keep the existing one-pass bulk build. Do not add a batch mutation API without a current write-heavy caller, sequential-equivalence coverage, and a matched benchmark. |
| FTS-030 | `CH-U09` persists complete SQL results, not intermediate filter matches. | `CH-013` is the same bounded, source-versioned SQL predicate-match cache. | `CH-25` exposes term postings but no reusable query-filter cache. | `C207` is the same condition-cache owner; M248's retired full-result coalescing changed resolver-call behavior. | None: remote-part cache/prefetch owners are unrelated. | Lucene PR #17173 uses per-segment `maxDoc` for cache-entry admission and caps one query to 20% of partition RAM. Its patch adds dense/sparse estimate, actual-size, and per-query-cap tests, but has no reported performance numbers or combined status entries. Hatrie's `SQLQueryConditionCache` is opt-in and keyed by source version, predicate, collation, and row count; it has an entry-count cap and a per-entry row limit, with no segment partition or non-test constructor caller. Existing C207 evidence is a 31.69x warm hit and 0.80x cold cost, not a per-query byte-budget measurement. CP4291 fixed an earlier `[1 2]`/`[0 2]` reader mismatch and a race from rewriting a published slice. M248's separate stale-result publication race remains deferred ([C207](C207_QUERY_CONDITION_CACHE.md), [benchmark](BENCHMARK.md#versioned-columnar-condition-cache), [M248 disposition](BENCHMARK.md#m248-maintained-result-sharing-deferred)). | Deduplicate under `CH-013`/`C207`; the current cache is source-version scoped, not segment scoped. A query-share byte cap has no matching owner or measured repeated-filter caller, and would change cache admission/eviction counters. Do not add it. M248 remains deferred for correctness and strict behavior-preservation reasons. |
| FTS-031 | None: no repeated-query optimization gap. | `CH-025` is compaction priority and unrelated; no query-AST row. | `CH-25` is the adjacent full-text postings owner. | None: no query-parser rewrite row. | None: no FTS query-parser pattern. | `tokenPostingsTokens` lowercases, sorts, and removes duplicate terms before `MatchAllInto`/`MatchAnyInto` lookup. `TestCH025TokenPostingsIndexDeduplicatesRepeatedQueryTokens` checks exact rows and destination append; phrase matching retains ordered repeated tokens. The synthetic postings benchmark has no repeated-term workload and no non-test FTS caller was found. The closed MatchAny pairwise-union A/A is a separate emission algorithm, not a duplicate-token attempt. | Already covered for set-style postings; do not add a parser rewrite or deduplicate ordered phrase terms. CP4409 separately streams document tokens into one SQL membership set, preserving the query path. CP4416 retains CP4413's corrected allocation results in a separate scan. CP4417 closed separate scan controls after host and byte mismatches. Require different controls before timing. CP4526 separately tests implicit unit frequencies for unique ranked queries. Retain repeat weights. Reject backfill for stack growth and hold the separate check for timing. |
| FTS-032 | None: no FTS terms/histogram collector. | `MZ-026` is dictionary SQL grouping, not a fused FTS collector. | `CH-38` covers SQL aggregate states, not terms×histogram collection. | `C216` concerns dictionary layouts, not joint facet collection. | None: no terms/histogram aggregation pattern. | `TokenPostingsIndex` has no aggregation collector; `TypedTable.Histogram` is separate. No joint tests, caller, benchmark, or failed attempt exist. | No direct owner; do not add facet/histogram query semantics under this optimization screen. |
| FTS-033 | None: no FTS segment bucket pruning. | `MZ-026` has single-field dictionary grouping, not nested sub-aggregation buckets. | `CH-38` is aggregate state, not nested term facets. | `C216` is dictionary storage, not bucket pruning. | None: no nested FTS bucket pattern. | No segment-level terms collector or nested bucket ordering exists in the FTS path; no matching test, benchmark, or failed attempt was found. | No direct owner; do not add nested aggregation behavior as a runtime optimization. |
| FTS-034 | None: no FTS segment-result merge. | `MZ-026` has worker-local SQL group-state merge, a related but separate owner. | `CH-38` provides aggregate states, not segment merge. | `C216` concerns dictionary layouts, not facet-result merging. | None: no segment aggregation result map. | `executeSQLColumnarTwoLevelGroupStates` merges worker-local groups and `TestCH042ColumnarDictionaryGroupTwoLevelUsesCodes` checks code grouping. `BenchmarkCH042ColumnarDictionaryGroup` does not measure worker/segment merge; the MZ-026 benchmark is also not a merge comparison. | Partial SQL overlap only. Require a current multi-worker merge profile and matched controls before changing it; no FTS optimization selected. |
| FTS-035 | `CH-U48` is ranked FTS, not cardinality aggregation. | `CH-048` has typed predicate bitmaps, not term-ordinal cardinality. | `TR-26` is a typed bitmap index; no FTS cardinality cache row. | `T217` concerns columnar storage; no term-ordinal cardinality collector. | None: no FTS cardinality aggregation pattern. | Hatrie has `HyperLogLog`, but no FTS term ordinals or nested per-segment coupon cache. No matching FTS caller or benchmark was found. | No direct FTS owner; preserve the existing sketch and cardinality behavior; do not add a segment cache without a named caller and measured workload. |
| FTS-036 | `CH-U16` is dictionary representation, not FTS metric lanes. | `MZ-026` groups SQL values; no FTS metric collector. | `CH-38` is adjacent SQL aggregate state, not term-facet accumulation. | `C216` selects column layouts, not aggregate lanes. | `RPD-025` is a memory-bandwidth profiling lens, not metric aggregation. | `sqlOrderedAggregate` and `sqlColumnarNumericAggregate` update scalar state per row. MZ-026 and M052q/M052x/M052ad compare different executor/grouping paths, not lane layouts; no FTS metric caller or lane benchmark exists. Earlier SQL6 per-row probing was rejected on fallback regressions; execution-level COUNT was held on a 26.96% small-query regression and dictionary-SUM oracle failure; filtered COUNT remained unadopted pending fallback controls. These methods do not measure or constitute failed lane trials. | No FTS lane candidate. Keep those SQL6 methods closed unchanged. Any distinct SQL lane proposal must preserve reduction-order, NULL/missing, COUNT, MIN/MAX, and error behavior and pass exact parity plus matched current-path performance gates. |
| FTS-037 | None: no nested term-facet collector. | `MZ-026` is single-field SQL grouping, not nested terms. | `CH-38` is aggregate state, not nested FTS buckets. | `C216` is dictionary layout, not a paged term map. | `RPD-025` does not define an FTS term-map owner. | Hatrie's grouped FTS/query path has no nested term buckets or `PagedTermMap`; no matching test, benchmark, or failure record exists. | No direct owner; do not add a generic nested aggregation or map API from this analogy alone. |
| FTS-038 | None: no nested FTS aggregation memory account. | `MZ-026` does not account nested parent buckets. | `CH-38` aggregate state is not nested bucket accounting. | `C216` is dictionary layout, not nested accounting. | `RPD-025` is a generic memory profile, not an FTS parent-bucket owner. | SQL group limits are present, but Hatrie has no nested term bucket memory-accounting loop corresponding to this source fix. No matching test, benchmark, or failed attempt was found. | No direct owner; leave existing group budgets unchanged; reconsider only if a nested aggregation path exists and profiling shows quadratic accounting. |
| FTS-039 | `CH-U13`/`CH-U48` share the postings owner, but cover phrase and ranked-query behavior rather than density-based union choice. | None: Engine `CH-025` is compaction priority, a numeric collision. | `CH-25` is the same full-text postings owner. | None exact; `M218` chooses point lookup versus arrangement scan, not posting union shape. | None: no FTS Boolean-union pattern. | `TokenPostingsIndex.MatchAnyInto` currently inserts every posting row into a temporary Roaring bitmap, then emits ascending unique IDs. `TestCH025TokenPostingsIndexDeduplicatesRepeatedQueryTokens` checks normalization and destination append; the test-only CH-U13 pairwise union also passed exact lifecycle parity. `BenchmarkCH025TokenPostings/match_any` is a two-token synthetic benchmark and no non-test caller was found. Tantivy PR #3224 closed unmerged on 2026-12-06; its upstream comparison reports pure-union COUNT 3.11% slower by geomean, pure-union TOP_100_FF 16.75% faster, 40 mixed queries 11.85% faster for TOP_100, and two expensive TOP_100_COUNT regressions of 54% and 80%. These are not Hatrie measurements. Current main lacks this dispatch; open PR #3304 folds in #3224 and adds adaptive buffering and posting-block bitset fill. Open PR #3228 separately replaces TermSetQuery with Boolean union and uses whole-segment bitsets for wider sparse-to-moderate Count and unscored bulk collection; its M4 Max 53-term Count is 250 to 92 microseconds with peak allocation 276 to 544 KB, while broader runs include slower cases and x86/segment thresholds remain unvalidated. Its current upstream review summary still flags sole-MustNot Count short-circuit and consumed-bitset correctness. Its upstream reports of zero mismatches and cross-architecture gains do not resolve the two open review concerns (near-sentinel nontermination and about 5x slower wide sparse unions); a resolved thread reported about 10% slower dense two-clause traversal. The exact-two candidate remains closed at unstable A/A ([record](BENCHMARK.md#candidate-chu13-matchany-pairwise-union-emit-001)). The distinct density-aware candidate passed test-first parity, but its preregistered thread-CPU A/A failed before candidate timing: four-rare live/frozen/paired spreads were 19.61%/17.05%/8.25%, and common-plus-rare live/frozen spreads were 6.74%/7.68% ([record](BENCHMARK.md#candidate-ch025-matchany-sparse-density-append-sort-001)). No production code changed and no in-repository non-test caller was found. | Keep the current A/A schedule closed and do not retry it unchanged. Upstream mixed-query gains do not establish local benefit or supersede Hatrie's failed control. Reconsider only with a materially different preregistered stability method and representative current workload; do not claim a candidate gain or regression from upstream results or the local control failure. |

| FTS-040 | No exact Product row; `CH-U17` is integer membership, not numeric range predicates. | `CH-048` is the adjacent direct typed-predicate owner. | `CH-055` prepares literal `BETWEEN` bounds but does not provide the complement optimization. | None exact; `C222` is aggregate top-K with a different result owner. | None: no numeric point-range pattern. | The test-only `NOT BETWEEN` complement first admitted NaN and used a packed-only resolver; corrected parity later passed. Its unchanged-source A/A then failed the 1.05x stability gate across all four selectivities, before candidate comparison. No production change occurred. The candidate is recorded in [BENCHMARK.md](BENCHMARK.md#candidate-ch048-numeric-not-between-direct-predicate-001); current `query.go` and its related test are dirty. | Adjacent SQL mechanism only. Preserve exact NULL/NaN/order/fallback behavior. Do not retry its original schedule unchanged; defer implementation until the active edits are reconciled and a new parity plus stable-control plan is available. |
| FTS-041 | None: no query-graph or synonym-expansion owner. | None: no token graph expansion in the engine catalog. | `CH-25`/`CH-26` are flat token postings and phrase matching, not lazy graph-path enumeration. | None exact: no query-graph expansion owner. | None: no query-graph pattern. | The current tokenizer and `TokenPostingsIndex` use flat normalized terms; SQL text predicates have no graph-path expansion. No matching test, caller, benchmark, or prior failed attempt was found. | No transferable owner. Do not add query-graph behavior under the optimization goal; reconsider only with an existing contract whose result and ordering semantics can remain exact. |
| FTS-042 | `CH-U48` owns ranked top-K retrieval, but has no score threshold. | None exact: `CH-048` is numeric predicate execution. | `CH-25`/`CH-26` are text predicates, not ranked result thresholds. | `C222` is aggregate top-K, not an FTS score cutoff. | None: no FTS score-threshold pattern. | `TokenPostingsIndex.MatchRankedInto` returns deterministic exact top-K results; a configured score cutoff would remove otherwise valid rows and can change ordering. Meilisearch v1.55 explicitly warns its early-stop threshold change may alter ordering. No local threshold attempt or benchmark exists. The separate CH-U48 WAND calibration closures test block pruning, not a score threshold. | Excluded: this changes query-result membership/order and is not a behavior-preserving top-K optimization. |

| FTS-043 | T-U42 already supplies cursor-after tokens, a related API contract. | MZ-008 binds SQL keyset pages to an optional immutable AS OF frontier. | TR-28 owns signed keyset resume tokens; TR-42 is a broader cursor capability. | C249 is read-only offset inspection, not search pagination. | RPD-003 pipelines replication batches, not query pages. | Direct and partitioned SQL keyset pagination already exists, with optional snapshot binding and authenticated tokens. The saved page-900 benchmark reports 840x lower median time than offset pagination. No pagination-specific failed attempt was found; the TT-024 posting-lookup cursor A/A is a different owner. | Existing SQL overlap; do not add another FTS cursor or alter default pagination. |
| FTS-044 | CH-U16 is low-cardinality dictionary representation, not an on-disk search codec. | TT-024 owns the text index and HTI1 frame persistence; CH-046 wire compression has a different data path. | CH-51 is low-cardinality column encoding, not segment compression. | C246/C247 cover tuple recompression and numeric codecs, not search page-cache residency. | RPD-010 is remote byte-range access, not a segment-backed FTS reader. | Hatrie's TT-024 index is built in memory and serialized as a caller-owned frame; its 20,000-row build/marshal/restore benchmark does not measure disk-bound queries. No segment reader or page-cache owner, matched I/O profile, or FTS-044-specific failed attempt exists. Elastic's 25%/about-50% results are from its own disk-bound cluster. | Parked for lack of a disk-backed search owner and local I/O evidence. |
| FTS-045 | CH-U16 and CH-U20 are dictionary or typed-JSON grouping neighbors, not Swiss-table probes. | MZ-026 is code-keyed dictionary grouping; it does not implement control-byte hash probing. | CH-51 is low-cardinality column representation, not a group hash layout. | C216 selects dictionary layouts, not the group map probe algorithm. | RPD-025 is a profiling lens, not a grouping owner. | SQL aggregation has hash-backed group state. The existing high-cardinality dictionary group benchmark uses 2,048 groups and found 1.25x slower Apply for the encoded layout; the 64-value columnar code-key benchmark is a different workload. CP3196 found no non-test caller or general CPU gain for automatic MZ-026 selection. TypedTableAggregate removes zero-count groups, unlike Elastic's no-delete table. No Swiss-specific attempt was found. | Conditional SQL candidate only; require an isolated current high-cardinality owner and exact parity/stability plan before implementation. |

| FTS-046 | `CH-U21` streaming ingest and `CH-U22` columnar append are adjacent, not FTS deletion batching. | None exact: no text-index delete/cascade row. | `TR-57` is generic upsert-batch representation, not FTS index deletion. | `C201`/`C202` are insert/flush batches, not FTS deletion. | `RPD-001` batches writes; it does not define index-removal behavior. | Existing `INTERNALBATCH` commands support deletes, and snapshot reconciliation pages stale-key removals at 1,024. `TestDeleteKeysNotInBatchesHandlesEmptyKeyCursor` covers a cursor edge; `BenchmarkInternalReplicationDeleteBatchApply` has no saved sequential-vs-batched FTS/cascade comparison. The fused native scalar-batch delete was rolled back after missing deletes reached 1.096x and repeated reads 1.116x slower ([failure](BENCHMARK.md#fused-native-batch-delete-rollback)). No FTS deletion caller was found. | Existing core batch overlap only. Do not add an FTS delete API or change per-document effects without a current caller, exact cascade parity, and stable mixed-index-load measurements; do not retry the fused-delete implementation unchanged. |
| FTS-047 | `CH-U13`/`CH-U48` are search owners, not synchronization-layout ideas. | No exact query-lock row; MZ-018 is compute-pool admission. | `CH-25`/`CH-26` cover postings and phrase behavior, not lock layout. | `C222` is ranked aggregate top-K, not search locking. | `RPD-020` is a broader adjacent lock-avoidance architecture. | Typesense reports lower search lock contention but gives no method. Primary has `HatTrie.mu` and `MaterializedSource.mu`, but no FTS contention profile or matched search workload. The broad RPD-020 path's shared-lock bitmap trial hurt serial membership 1.45x–1.54x and was reverted; the distinct generic GETTOPK read-lock candidate also had a 1.05x CPU regression ([record](BENCHMARK.md#multi-item-top-k-read-materialization)). No FTS-specific candidate or caller was found. | Parked: no transferable algorithm or measured local bottleneck. Keep synchronization and results unchanged; reconsider after profiling identifies a current FTS search path and exact parity plus stable controls are available. |
| FTS-048 | `CH-U13`/`CH-U48` and `CH-25`/`CH-26` own text postings, not column DocValues updates. | `TT-024` owns in-memory positional text postings; it has no numeric/binary per-segment column overlay. | `CH-09` cache snapshots and `CH-25`/`CH-26` text indexes update different structures. | `C216` chooses dictionary layouts; it is not a per-document update overlay. | `RPD-010` concerns remote byte ranges, not column update amplification. | Hatrie has no segment-backed numeric/binary DocValues owner. TT-024's local posting-delta prototype passed parity, but its 524K unchanged-source A/A closed on unstable controls before candidate timing and its thread-CPU schedule deferred before setup ([history](BENCHMARK.md)). | No transferable current owner. Do not turn the source result into a Hatrie performance claim or use it to reopen TT-024; require an actual persistent-column update path first. |
| FTS-049 | `CH-U13`/`CH-U48` and `CH-25`/`CH-26` already use normalized token owners; no missing ASCII lowercase API exists. | `TT-024` calls `TextTokenPositions`, whose `strings.ToLower` dependency already has an ASCII fast path in the active Go standard library. | `CH-25`/`CH-26` define token boundaries; FTS-027's separator setting is a different behavior contract. | None exact: no lowercase fast-path row. | None: no text tokenization owner. | `TextTokenPositions` calls `strings.ToLower` before Unicode letter/number tokenization. No local benchmark isolates lowering, and no non-test `BuildTextIndex` caller was found. The separate SQL ASCII single-token scan stopped at its sibling-load gate before candidate timing; it measures a different function. | Existing dependency overlap, not a local optimization result. Do not add a second lowercase implementation without a dedicated benchmark and exact Unicode, malformed-UTF-8, boundary, and ordering parity. |

| FTS-050 | No exact Product Idea Gaps row; ranked top-K (`CH-U48`) computes scores and is a different operation. | No SQL membership-only wrapper around a score-producing FTS query exists. | No exact query scorer owner; existing `TT-024` uses token-posting membership and positional checks. | No exact scorer-discard path found. | None: no search-scoring owner. | `TokenPostingsIndex.MatchRankedInto` retains scoring semantics; unranked match APIs do not compute scores. No local API computes a score and then discards it. The separate WAND attempt remains closed at unstable controls before candidate timing. | No current owner; keep parked. Do not add a scoring mode or change ranked output semantics from this source pattern. |
| FTS-051 | No exact Product Idea Gaps row; no lexical dictionary or stemmer owner exists. | `TT-024` tokenizes text but does not load Hunspell data or apply morphology. | No matching dictionary-loader optimization row found. | No matching stemming or spell-check loader owner found. | None: no lexical dictionary loader. | `hatDictionary` caches caller-provided dimension values and is not an analyzer. No local Hunspell, stemming, spell-check, or dictionary-load benchmark/failed attempt exists. | No transferable owner; document the source screen without adding a loader or changing tokenization behavior. |

| FTS-052 | No exact Product Idea Gaps row; FTS-014 is sparse optional-column rank, not posting rank. | No `RoaringBitmap` posting-rank API or caller was found. | No exact ordinal-count path; FTS-005 intersection seeking is adjacent. | No matching posting-rank owner found. | None: no posting-rank owner. | Hatrie postings expose membership and cardinality but no rank/select operation. No row-ID rank caller, matched workload, benchmark, or failed attempt exists. | No current owner or caller. Keep parked; do not add an unused API. |
| FTS-053 | No exact Product Idea Gaps row; CH-U17's reusable integer membership representation is narrower than expression JIT. | CH-048 typed predicate kernels and CH-051 prepared regex programs are specialized, not general machine-code expression compilation. | TR-23 indexes deterministic derived values; it is not runtime code generation. | C213 caches immutable SQL templates and explicitly excludes machine-code JIT; C214 is an additive Wasm UDF runtime, not this evaluator optimization. | None: no FTS expression engine. | Open Tantivy PR #3227 computes required-input presence, batches optional first-value lookups, and filters sparse required inputs before compiled expression aggregation. Its synthetic two-million-document benchmark shows 1.05–6.6x gains on calculated expressions and flat/slightly slower physical reads; details are in the [source screen](BENCHMARK.md#fts-053-source-screen-tantivy-pr-3227-required-input-presence-2026-12-29). Hatrie has no `JitExprValueSource`: `evalSQLExprBatch` is a tree evaluator used by general columnar filters and selected custom-function projections, while grouped aggregate arguments use scalar expression evaluation. `ColumnarBatch.Value` reads packed nullable values; safe AND/OR short-circuit and CASE selection already cover narrower cases. #3396's full optional-block rank shortcut is adjacent FTS-014 storage work, not the required-input expression source. No exact Hatrie attempt exists. The recovered `SQL-COLUMNAR-NULL-FASTPATH-REJ-001` lacks source and raw evidence and is a different `IS NULL` vector candidate; its reported cost failure is only an adjacent guard, not #3227 evidence. | Keep #3227 nested under FTS-053, with no new ID. C213 excludes JIT; native pruning is not ready without a named hot workload and a proven strict expression subset preserving NULL, custom-UDF, error-order, and cancellation semantics. Require focused parity and stable same-source controls before any candidate timing. |
| FTS-054 | `CH-U11`/`CH-U49` cover JSON-path skip-index advice and diagnostics, not aggregation-field interval summaries. | `CH-048` skips disjoint numeric predicate segments; it does not bulk-count grouped buckets. | `CH-22`/`CH-24` are pruning diagnostics, while `CH-38` covers aggregate state rather than interval skipping. | `C210` exposes a typed-table histogram snapshot but has no SQL executor consumer; `C236` reports skip decisions rather than accelerating bucket collection. | None: no matching distributed aggregation owner. | SQL has grouped aggregates and `WITH FILL`; numeric segment min/max metadata is currently used for predicate pruning. No aggregate-side interval summaries or filtered-row popcount path exists. `TypedTable.Histogram()` has no current SQL consumer. OpenSearch reports 28x p90 for pure date histograms and 40% lower p90 for histogram plus metrics on `http_logs`; these are not Hatrie measurements. The prior range-histogram planner regression is a distinct closed method. | Conditional only for an existing grouped time-bucket workload. Require exact filtered-row, NULL, ordering, and mixed-metric parity plus stable same-source controls; do not retry the distinct range-histogram planner. |
| FTS-055 | `CH-U11` owns per-path skip-index advice; `CH-U49` explains selected JSON-path indexes. Neither indexes composite key/value pairs as one exact searchable value. | `CH-048` has typed predicate masks; it is not a dynamic-map pair index. | `CH-30` typed JSON subcolumns and `CH-45` map validation have different access/validation paths. | `C236` reports index choices; no exact map key/value composite index row was found. | None: no dynamic map key/value search owner. | `ColumnarMapColumn.Lookup` binary-searches sorted keys within each row. The existing `SQLJSONPathSkipIndex` is a per-path segment Bloom filter with exact row rechecks, not row-level pair postings. FTS-011's multi-path `JSON_EXISTS` candidate shares the map owner but is a different query shape; its v5 controls were unstable and v6 deferred before timing. Vespa reports over 100x on a Graviton 4 map-search experiment, with no comparable local workload. | Conditional internal index-sidecar candidate only for an existing hot JSON map query. Preserve current SQL syntax and exact fallback for unsupported or unindexed shapes. Require exact missing/null/update parity, bounded memory accounting, and stable same-source comparison; keep FTS-011's failed/host-gated schedule closures separate and do not retry them unchanged. |
| FTS-056 | `CH-U16` adaptive dictionaries are related but select whole-column storage, not block-local fast fields. | `CH-048` consumes dictionary-backed predicates and `CH-046` covers wire dictionary encoding; neither is a block-backed FTS storage codec. | `CH-51` owns `LowCardinalityStringColumn` and its whole-column dictionary layout. | `C216` selects dictionary layouts by cardinality and lookup shape, not per-block fast-field encoding. | None: no fast-field owner. | Tantivy PR #3179 adds block-local PlainStr/PlainBytes storage groundwork; open draft PR #3217 adds string/byte writer methods, block cutting at serialization, document-ID remapping, and plain-column merge support. Hatrie has no matching segmented fast-field writer or merger. CH-051 measured whole-column dictionary build 9.65x slower for 20,000 unique strings, with 6.8x more bytes/op and 600 KB vs. 560 KB retained; C216 generic dictionary reads were about 1.8x slower. These are adjacent dictionary results, not tests of the block-local codec. No Hatrie FTS-056-specific attempt or matched benchmark was found. | Keep held as the same conditional block-local codec/writer path, not a new source idea. Require a current column-backed FTS caller, exact null/Unicode/order/update/document-remap/merge and serialization parity, bounded memory, and stable encode/random/range-read controls. Do not retry whole-column high-cardinality dictionary encoding. |
| FTS-057 | `CH-U48` owns ranked FTS but has no segment-generated tie-breaker; `CH-U18` is primary-key mark pruning, not a sort key. | `CH-048` has typed predicate kernels, not per-segment FTS sort fields. | `CH-25`/`CH-26` own token postings; neither adds a generated sort field or segment merge. | `T218` is an ordered TREE index, not a generated per-segment FTS tie-breaker. | None: Hatrie has no local FTS segment-sort owner. | CP5219 refreshes FTS-057 from open draft Tantivy #3408 at head `9d3b883b41c5291893b48f858b50415955cac0f8`. The follow-up adds an RLE group/run representation for interleaved DenseUuid sorting and merge remapping; its PR body reports tests, but current-head CI fails stable compilation and `test-all` with E0308 in `term_weight.rs:129`, while two other jobs are cancelled. It supplies no comparative performance benchmark. Hatrie has no generated segment ID or interleaved segment-sort owner; `MatchRankedInto` preserves score-descending and row-ID-ascending order. No exact local attempt or timing exists; the CH-U48 WAND A/A closure is unrelated. | Keep FTS-057 excluded: the feature introduces schema/query/sort/merge behavior and generated ranking ties change current ordering. FTS-223/224 and the closed WAND schedule remain separate. No source ID or mechanism is added. |
| FTS-058 | No exact row; `CH-U48` is scored top-K output, not required-clause scorer construction. | No exact FTS scorer-cost row; `CH-048` evaluates typed SQL predicates. | `CH-25` shares `TokenPostingsIndex`; `TR-30`/`TR-31` estimate SQL index choices instead of FTS scorer build costs. | `M218` chooses point lookup versus arrangement scan, not Boolean clause build order. | None: no local Redpanda search scorer owner. | Tantivy PR #3196 adds a defaulted `Weight::refutation_cost`, free/term/scan estimates, and stable required-clause ordering after SHOULD promotion; its tests check cost order, stable ties, and skipping expensive scorer construction after a cheap missing term. GitHub's open-PR index listed it, but live metadata was unavailable, so current merge status is unverified. The fetched PR diff supplies no comparative benchmark; the 860 ms/0.011 ms result belongs to issue #3195. `TokenPostingsIndex.MatchAllInto` already seeds from the smallest-count bitmap, but Hatrie has no Boolean weight/scorer or regex/automaton clause-construction stage. SQL logical `AND` retains left-to-right short-circuit and error behavior; numeric segment predicate sorting and the separately preregistered SQL row 50 probe-order candidate are different owners. The CH-U13 scratch-allocation A/A closed before candidate timing at 26.98%/37.12% arm spreads and 34.42% paired spread; it is a different method. No clause-order trial was found. | Adjacent to FTS-002's candidate-seed ordering but no transferable construction-cost owner. Keep parked; no implementation candidate. Do not retry the CH-U13 scratch method or schedule unchanged. Reopen only with a current mixed-cost FTS caller, exact output/order/error parity, and stable same-source scorer-construction measurements. |
| FTS-059 | `CH-U48` and `CH-U13` share the text-posting family, but neither defines compressed posting-block traversal. | `CH-048` skips numeric column segments and `TT-022` uses a generic bitmap; neither owns a compressed FTS posting cursor. | `CH-25` shares `TokenPostingsIndex`; `TR-58` covers existing Roaring sparse-array lower-bound lookup, not a multi-block skip list. | `T221` is a separate BITSET index proposal, not a compressed posting cursor. | None: no Redpanda FTS or posting-block owner. | Tantivy issue #3287 reports linear advancement across posting blocks through a single-level skip list. Hatrie's `RoaringBitmap.findContainer` binary-searches sorted container keys, sparse containers use `roaringLowerBound`, and dense containers use direct bit tests. `MatchAllInto` scans the smallest-cardinality posting and probes membership in other postings. Existing Roaring boundary tests and lookup benchmarks do not measure long-filter conjunctions; no non-test FTS caller or matched workload was found. The CH-U13 scratch A/A closed before candidate timing at 26.98%/37.12% arm spreads and 34.42% paired spread, but it measures a different allocation method; no block-skip attempt was found. | Distinct topology from FTS-005's within-block search, but no local linear block walk or transferable current workload exists. Keep parked with no implementation candidate; do not retry the CH-U13 scratch schedule unchanged. Reconsider only for a current segmented-posting caller with exact membership/order/lifecycle parity and stable same-source long-filter controls. |
| FTS-060 | `CH-U48` owns ranked text matching and `CH-U13` owns phrase postings, but neither has segment-local boxed AND scorers. | No exact query scorer-memory row; `CH-048` evaluates typed SQL predicates. | `CH-25` shares `TokenPostingsIndex`; `TR-58` covers Roaring lower-bound lookup, not per-segment scorer state. | `T221` is a separate bitmap index, not scorer-buffer retention. | None: no Redpanda FTS scorer owner. | Tantivy issue #3351 reports a large term buffer retained by boxed AND scorers per segment. Hatrie's `TokenPostingsIndex` has no segment-backed `Weight`/`Scorer`; `MatchAllInto` has per-call query slices and temporary bitmap references only. `TestCH025TokenPostingsIndexMemoryReport` reports index payload, while `BenchmarkCH025TokenPostings` measures operation/build allocations, not retained scorer memory. No non-test FTS caller or matched retention profile was found. The CH-U13 scratch A/A closed before candidate timing at 26.98%/37.12% arm spreads and 34.42% paired spread; it concerns per-call scratch and is a different method. No scorer-buffer-specific attempt was found. | Distinct from FTS-058's clause-construction ordering and FTS-059's block seek, but no local per-segment scorer buffer exists to optimize. Keep parked with no implementation candidate; do not retry the CH-U13 scratch schedule unchanged. Reconsider only for a current segmented scorer owner with exact result/order/lifecycle parity and a measured retained-memory profile. |
| FTS-061 | `CH-U16` and `CH-051` use whole-column dictionaries, not SSTable term blocks; `CH-U18` skips primary-key marks, not per-term metadata. | `CH-046` encodes row-value dictionaries and `CH-048` consumes SQL dictionary columns; neither owns an FTS `.term` file codec. | `CH-51` is the local low-cardinality column owner, not a sorted posting-term dictionary. | `C216` selects in-memory column layout by cardinality and lookup shape; it does not pack per-block posting metadata. | None: no Redpanda FTS term-dictionary owner. | CP5218 refreshed existing FTS-061 from open, non-draft Tantivy PR #3406 at head `b923a4feef6b52caf87405c02b277d27a6f3990c`. The PR implements v4 common-prefix term blocks and min-plus-bitwidth `TermInfo` columns with v2/v3 read compatibility, but reports no comparative benchmark and leaves CI unchecked. The older issue #3309 file-size figures remain source-reported, not Hatrie results. Hatrie's token postings are in-memory and `pebble_generation.go` delegates SSTable encoding to Pebble. CH-051/C216 whole-column dictionary results are adjacent, not tests of this block codec. | Keep both FTS-061 mechanisms excluded: no Hatrie-owned term-block format, caller, local attempt, failure, or matched timing exists. Do not retry whole-column encoding. Reconsider only with an owned caller, exact key/order/metadata parity, stable size/read controls, and a compatible format plan. No source ID or mechanism was added. |
| FTS-062 | `CH-U18` skips primary marks, not separator allocations per SSTable block. | `CH-002` prunes physical part ranges, not boundary-key builder capacity. | `TR-52` changes an in-memory `OrderedIndex` representation, not an SSTable separator lifetime. | `T218` covers ordered TREE ranges; neither it nor `T221` owns a block-index writer. | `RPD-025` is a generic profiling lens, not a boundary-key retention mechanism. | Tantivy issue #3324 reports an open proposal to shrink spare capacity after shortening each block separator. Its author reports 8,388,608 to 66,171 retained bytes for 128 boundaries with identical serialized index bytes and lookups. Hatrie's `pebbleGenerationSSTBuilder` uses one reusable key buffer and delegates per-block index keys to Pebble's `sstable.Writer`; the builder is local to one generation save. The 10,000-record Pebble generation benchmark has 9.61 MB heap but no large-to-short key case. No local per-block separator owner or matched workload exists. The rejected unconditional last-result backing reuse is an adjacent high-water retention failure, not a Pebble separator attempt. | Distinct from FTS-061 term encoding and FTS-060 scorer-buffer retention; no Hatrie-owned per-block separator allocation is present. Keep parked. Reconsider only with measured large-to-short generation-key retention, exact serialized-byte/read parity, and stable memory and small-key timing controls. |
| FTS-063 | `CH-U16` is a general SQL dictionary, not a string fast-field decoder. | `CH-046` covers wire dictionary values; it does not have random-access FTS string columns. | `CH-51` owns `LowCardinalityStringColumn`, not segmented fast fields. | `C216` chooses an in-memory dictionary layout; it does not remove incremental decode from a segment fast field. | None: no Redpanda FTS string fast-field owner. | Tantivy issues #2806 and #2090 discuss string/bytes fast-field access and alternate encodings. Quickwit's current index docs specify a plain text fast-field codec that stores compressed blocks without dictionary term IDs, targets long high-cardinality values, and cannot directly aggregate, range-query, or sort; no numeric comparison is reported. Hatrie's `LowCardinalityStringColumn.ValueAt` reads a compact row code and indexes an in-memory full-string dictionary; its binary encoding is a whole-column dictionary plus codes, not a segmented fast field. No matched application caller or decode benchmark exists. CH-051's 20,000-unique-string dictionary build was 9.65x slower and used 6.8x more bytes/op; C216 generic dictionary reads were about 1.8x slower. Those results are not measurements of the plain codec. PR #2795 is listed in the Tantivy 0.26.1 notes as a string search/get benchmark addition, not a codec change. | Quickwit's plain codec is related to FTS-063's non-dictionary request but is distinct from FTS-056's block-local dictionary storage. Keep parked: Hatrie has no matching segmented fast-field owner or caller, and replacing a representation used for aggregation/range/sort would lose operations. No exact local attempt or matched timing exists; keep whole-column high-cardinality dictionary failures separate and closed. Reconsider only with a current repeated string-fast-field caller, exact value/NULL/Unicode/order/serialization parity, and stable random/sequential controls. |
| FTS-064 | `CH-U48` is ranked token top-K, not string fast-field sort-key conversion; `CH-U16` is an adjacent column-dictionary representation. | `CH-051` is the low-cardinality string owner, but has no segment-backed sort collector or non-test caller. | `CH-51` covers the same optional column representation, not compressed term-ordinal blocks in a search collector. | `C216` selects the plain layout for ordering and reports slower generic dictionary reads; it has no Tantivy-style per-segment `TermOrdinal` decoder. | None: no Redpanda FTS string-sort owner. | Tantivy issue #2776 reports a string-sort regression after PR #2726 and suspects repeated dictionary-block decompression. A contributor reports a same-index 1M-string/~120-segment `MatchAll` top-10 case at 6.12 ms before, 12.58 ms after, and 6.96 ms with a prototype. Hatrie `LowCardinalityStringColumn` has lexical in-memory codes but no non-test caller or compressed segment-sort path. Upstream simple batch conversion regressed TopX workloads by 2–29%; a last-block cache made random string search/get 5x slower, and a buffered batch had no measurable improvement. An opt-in batch variant restored string sort with TopX within ±3% noise but added API complexity. No matching Hatrie attempt or workload was found. CH-051/C216 are adjacent evidence, not measurements of this collector. | Distinct from FTS-063's random value decoding and FTS-056's storage codec. Keep parked because no matching local owner or caller exists; require exact sort/tie/NULL parity and stable sort plus random-read controls if that owner appears. |
| FTS-065 | `CH-U16` selects low-cardinality storage and `CH-U42` implements approximate distinct state; neither specifies nested dictionary-backed subaggregation. | `MZ-026` consumes trusted dictionary codes for flat SQL grouping; `CH-038` covers aggregate combinators, not nested buckets. | `CH-51` is low-cardinality column representation and `CH-38` is bitmap aggregation; neither owns nested term ordinals. | `C216` selects dictionary layouts and `C223` transfers mergeable sketch states; neither provides a nested segment collector. | None: no Redpanda nested FTS aggregation owner. | Hatrie's `executeSQLColumnarDictionaryGroupStates` and typed aggregate dictionaries are flat group-key paths. `TestCH042ColumnarDictionaryGroupTwoLevelUsesCodes` covers the separate worker-local merge; the MZ-026 20,000-row/64-code benchmark measures 2.57 ms versus 4.54 ms on the row executor, not nested subaggregation reuse. No matching Hatrie nested coupon-cache attempt exists. Adjacent CH-039 raw-string distinct was rejected because promoted-HLL bytes rose by 2,095 B/op and allocations by 129 despite 1.64% lower median latency; the high-cardinality MZ-026 dictionary Apply case was 1.25x slower under a different owner. | Distinct generalization from FTS-035's nested-cardinality coupon cache; FTS-033 bucket pruning and FTS-037 nested term-map storage are adjacent. No nested dictionary-backed aggregate owner or workload exists, so park with no implementation candidate. Do not retry CH-039 unchanged; reconsider only with exact aggregate/bucket/NULL parity, bounded memory, and stable same-workload controls. |
| FTS-066 | `M-U31` and `CH-U44` are adjacent SQL aggregate owners, not composite pagination. | `MZ-026` is flat dictionary `GROUP BY`, not a composite collector. | `CH-38` is bitmap aggregate/set operations, a different owner. | `C223` transfers mergeable sketch states, not composite tuple pages. | None: no matching Redpanda aggregation owner. | Hatrie has flat grouping only, no composite collector or current caller. The open PR reports a 5.17% median regression and 844% more memory in one multivalue/deletion/sum-child case. No Hatrie attempt was found; CH-039 is adjacent, not the same method. | Distinct from FTS-065 nested dictionary-cardinality work; parked with no eligible current path and no test selected. |
| FTS-067 | `CH-U48` is ranked token top-K over one flat postings index, not a segment merge. | No exact engine row; `CH-048` covers SQL predicates. | `CH-25` shares the flat postings owner, not per-segment top-K. | `C222` is aggregate top-K, not a text segment merge. | None: no Redpanda FTS ranking merge. | Open Tantivy PR #3220 admits threshold-equal hits from unordered segments and uses document address during truncation to keep tied top-K results independent of iterator order; it reports no transferable speedup. Hatrie's `MatchRankedInto` already orders by descending score then ascending row ID but has no segment-backed collector. No exact Hatrie attempt exists; the closed CH-U48 WAND A/A schedules concern pruning and are not tie-merge evidence. | Park until a segmented ranking owner exists. Preserve exact score bits, row-ID tie order, and page membership; require full-oracle parity and stable same-path controls before considering implementation. |
| FTS-068 | `CH-U45`'s `WITH TIES` boundary is adjacent, not the same ordered TopN pruning method. | `MZ-038` has an optional sorted-ordinal projection; `CH-048` supplies numeric segment summaries. Hatrie's current `executeSQLColumnarTopN` already uses a bounded heap threshold and skips numeric segments whose min/max cannot beat it. | `CH-25` is token postings, not the generic SQL order path. | `C222` is aggregate Top-K, a different result owner. | None: no Redpanda sorted TopN owner. | Elastic ES&#124;QL pushes the evolving worst sort value into Lucene and shares it across parallel drivers; its source reports 100x on a 346-million-document Nginx workload and 37x on Cloud Serverless. Hatrie's ascending/descending segment-pruning test covers tie boundaries. Its published generic Columnar Top-N benchmark does not isolate segment pruning. No exact threshold-specific attempt exists; historical Top-N scratch and CH-U48 WAND failures are different methods. | Existing SQL-path overlap; no new implementation candidate. Preserve the existing order/tie/NULL/fallback contract and do not infer the Elastic result locally. |
| FTS-069 | `CH-U44` has SQL aggregate combinators, not a bulk collector. | `MZ-026` has block-oriented dictionary `GROUP BY`, a partial SQL-path overlap. | `CH-38` supplies SQL aggregate functions, not per-document collector dispatch. | `C223` covers mergeable aggregate states, not the collection loop. | `RPD-025` is a profiling lens, not an aggregation collector. | OpenSearch 3.4 reports 5–40% gains from batching Lucene aggregation collection to amortize virtual calls. Hatrie's columnar group paths already scan 1,024-row blocks and update local aggregate state; no equivalent per-document virtual collector interface exists. The 2.57 ms vs 4.54 ms MZ-026 result compares code-keyed grouping with the row executor, not collector dispatch. No exact bulk-collector attempt exists. CH-042's fixed 16-query resource A/A stopped at resource mismatch before timing (CP3491); its separate per-query A/A closed on instability before candidate timing (CP3513). Both are different methods. | Separate from FTS-032's fused terms×histogram collector and FTS-036's accumulator lanes. Park: block traversal already exists, but the upstream virtual-dispatch cost has no matching local owner or workload. Require exact SQL result/order/NULL/error parity and stable same-path controls if profiling later finds that cost. |
| FTS-070 | `CH-U43` implements opt-in t-digest SQL state/merge, the same percentile family. | `MZ-040` is an exact incremental percentile treap, not an approximate digest implementation. | `CH-40` already compares GK and t-digest percentile variants. | `C223d` is the compact t-digest state codec, not query timing. | None: no Redpanda percentile aggregation owner. | OpenSearch 3.4 reports about 2× high-cardinality and up to 30× low-cardinality speedups after switching from `AVLTreeDigest` to `MergingDigest`. Hatrie's current t-digest benchmark is 3.946 ms, 35,200 B/op, 38 allocs versus GK at 2.935 ms, 17,528 B/op, 36 allocs; it does not measure MergingDigest. The local p99.9 example also shows different approximate answers: GK returns 10,900,000 where the exact tail and current t-digest return 1,000,000. The strict-right-tail A/A closed at unstable unchanged-source controls in CP3266; no candidate timing ran. | Same existing percentile owner family as CH-U43/CH-40, but an algorithm replacement can change estimates, merges, and serialized states. Park and do not retry the closed eight-pair/two-second A/A unchanged; no behavior-preserving candidate is established. |
| FTS-071 | `CH-U48` is exact lexical ranked search, not neural sparse retrieval. | `TT-024` is positional lexical indexing, not a sparse-vector model or SEISMIC index. | `CH-25` owns token postings, not neural embeddings or approximate semantic search. | `C222` is aggregate top-K, not neural retrieval. | None: no Redpanda neural sparse search owner. | OpenSearch 3.9 reports native SEISMIC retrieval at 6–32× query speed with matched recall and 2.1–3.7× faster indexing on 138M documents. Hatrie has no embeddings, neural sparse vectors, SEISMIC block summaries, or approximate-recall query; `TokenPostingsIndex.MatchRankedInto` scores exact lexical terms. No comparable local workload or failed candidate exists. | Exclude from this behavior-preserving optimization set: it requires a new index and semantic/approximation contract. The source result is not transferable to Hatrie's lexical index. |
| FTS-072 | No standalone Product row; Backlog CH-056 owns prepared SQL `LIKE`. | No matching Engine row; MZ-026 is grouped SQL, not substring search. | CH-056 is the existing prepared literal `LIKE` path. | No direct Round 2 row; C216 concerns dictionary layout. | None: no Redpanda substring-search owner. | Elastic's `*term*` columnar rewrite replaces automaton work with substring search and reports 2.3×. Hatrie's `sqlLikeParts` already calls `strings.Index`, CH-056 prepares literal pattern parts, and optional NGram segments prune impossible `%literal%` blocks. The CH-056 4.72× local result is a scalar pattern-preparation comparison, not SIMD evidence; the NGram benchmark has no saved result. No exact failed attempt exists. | Existing same-path overlap; no new implementation selected. Preserve SQL LIKE and collation semantics, and do not claim Elastic's speedup locally. |
| FTS-073 | CH-U16 is adjacent low-cardinality storage, not empty-string equality filtering. | MZ-026 groups dictionary codes; it does not optimize empty-string equality. | CH-051 is the adjacent whole-column dictionary owner. | C216 selects dictionary layout by lookup shape, not an empty-string predicate. | None: no Redpanda string-offset predicate owner. | Hatrie's packed `DictionaryColumn` has contiguous `ValueOffsets`; `sqlDictionaryCode` currently reads values through `ValueAt`. CP4213 passed 16 comparison cases and four malformed layouts through both SQL APIs on primary. The offset shortcut remains unmeasured. No exact empty-offset attempt failed. CH-051's unique-string build was 9.65× slower with 6.8× more bytes/op; C216's generic reads were about 1.8× slower. Those are adjacent representation results, not this method. | Conditional candidate only. Restrict any future path to validated packed dictionaries, preserve malformed-offset/NULL/equality semantics, and pass stable unchanged-source controls before candidate timing. No local performance gain is established. |
| FTS-074 | No exact Product Idea row for distributed search scheduling. | No distributed search Engine owner; Hatrie's search path is in-process. | CH-25 is a local postings structure, not split-search scheduling. | C222 top-K is a result operator, not a cluster scheduler. | RPD-019 partition work and RPD-032 compaction scheduling are adjacent, separate owners. | Quickwit schedules split searches using node load, prioritizes result merging, and can stop warmup when a required term is absent. Hatrie has no distributed searcher or split scheduler. No exact local attempt or workload exists; CH-U48 WAND failures concern pruning and are not scheduler evidence. | Park with no implementation candidate until a local distributed search owner exists; do not retry WAND schedules as scheduling evidence. |
| FTS-075 | CH-U30 bounds the remote cache. | CH-021 wraps tiered reads. | CH-08 caches whole parts. TR-18 borrows RowBinary fields with an explicit lifetime. | C243 and C244 cover read-through caching and checksum validation. | RPD-017 borrows wire fragments and RPD-024 prefetches reads. | `StorageTierReader.Read` uses `RemotePartCache.load`, which copies loader bytes on misses. The CH-021 wrapper was 1.19× slower on hits, where that copy never runs. No isolated copy benchmark or failed removal attempt was found. | Park until a measured caller can transfer exclusive ownership without changing cache isolation. |
| FTS-076 | CH-U48 scores terms and needs more than a count. | TT-024 resolves text rows. | CH-25 maintains token postings. TR-58 optimizes membership lookup. | T221 bitmap indexing is adjacent. | None for live term frequency. | `RowsForTokenInto` enumerates IDs. `RoaringBitmap.Count` already sizes output. CH025 update tests cover membership. The FT031 audit found no matching count path and materialization benchmarks do not measure counts. | Park without a count-only caller. Distinct from FTS-003 intersection counting and FTS-052 rank. Keep TR-026 controls closed. |
| FTS-077 | CH-U13 owns full pair postings. | TT-024 stores positions. | CH-25 indexes terms. | T221 is generic bitmap indexing. | No common-word policy. | Lucene selective bigrams would invalidate the current missing-pair shortcut. PhraseInfo exposes storage. | Park pending exact all-rare fallback and metadata parity. Keep FTS-020 emission controls closed. |
| FTS-078 | CH-U13 has no reverse term keys. | TT-024 preserves token positions. | CH-25 is a forward token index. | T218 supports generic ordered ranges. | No reverse index. | Solr reverses leading-wildcard terms. CH-056 checks complete field suffixes under SQL semantics. | Park without a compatible reverse dictionary. FTS-021 and FTS-072 address different predicates. |
| FTS-079 | CH-U48 owns BM25. | TT-024 positional lookup lacks ranking. | CH-25 has separate union and intersection methods. | C222 and M216 use different Top-K owners. | None for scoring. | MatchRankedInto builds a union before a heap threshold exists. No application caller found. | Park. A threshold switch needs strict per-clause bounds and tie parity. Preserve both failed FTS-001 controls. |
| FTS-080 | CH-U48 holds decoded term counts. | TT-024 stores positions. | CH-25 unranked membership needs no counts. | T221 bitmap membership is adjacent. | RPD-035 batch compression has no scoring iterator. | tokenPostingsBM25Score gates frequency access on query membership. Lifecycle tests cover updates. | Partial overlap only. No decode cost or failed decoder experiment found. Ranked output-reuse failures are separate. |
| FTS-081 | CH-U48 ranks documents, not parser names. | CH-048 compares column values. | TR-31 preserves diagnostic formatting on a different path. | C213 caches compiled handles after parsing. | No matching fuzzy name lookup. | hatSql.nearestSQLName checks implicit aliases and errors. TestFTS081Parity compares the bounded candidate with primary. | Hold for matched parser controls. No earlier edit-distance closure found. Keep hatCache CALL suggestions separate. |
| FTS-082 | No dedicated query probe row. | No equivalent segment literal cache. | CH-056 prepares LIKE matching. | C216 dictionary layout is independent. | No SQL filter owner. | sqlColumnarStringNGramMaterialize invokes MayContainSubstring per segment. TestFTS082 compares eight shapes. BenchmarkColumnarNGramLikeFilter compares sidecar presence only. | Hold. C010 parity and FTS-072 final matching do not establish a probe reuse speedup. |
| FTS-083 | No gram offset table. | No gram boundary table. | CH-056 uses matching after pruning. | No trigram boundary row. | No tokenizer. | ColumnarStringNGramBloomSegment.Add already walks three-byte slices. TestColumnarStringNGramSegmentHasNoFalseNegatives protects short inputs. | Represented at indexing. C010 uses byte windows, independently of FTS-082 query preparation. |
| FTS-084 | CH-U13 depends on complete positions. | TT-024 retains normalized terms. | CH-25 indexes complete terms. | No stop list. | No text filter. | TokenBloomFilter.AddText and TestTokenBloomFilterMatchesNormalizedWordsAndRoundTrips require membership. | Exclude term omission. FTS-077 pairs preserve terms. No comparable timing applies. |
| FTS-085 | CH-U48 needs complete frequencies. | TT-024 has no token length cap. | CH-25 owns posting membership. | No term size filter. | No tokenizer. | MatchAllInto and TestCH025TokenPostingsIndexSearchAndUpdates depend on all requested tokens. | Exclude length pruning. CH-U13 scratch tests preserve long terms and cannot support dropping them. |
| FTS-086 | CH-U13 phrase and CH-U48 rank depend on exact terms. | TT-024 indexes TextTokenPositions. | CH-26 retains positions. | No stemming stage. | No lexical index. | TestCH025TokenPostingsIndexNormalizationAndReusableBuffers covers normalization. The TT-024 stale position failure is independent. | Exclude stemming. FTS-049 retains the current equivalence classes. |
| FTS-087 | No CALL field dictionary. | CH-048 compares values after parsing. | TR-31 preserves scalar diagnostics. | C213 caches compiled handles. | No SQL name owner. | compileSQLNamedCall invokes nearestSQLName on eight fields. TestFTS087Call checks mixed case and exact error spans. | Hold prepared spellings for timing. CP4255 banded distance is independent. |
| FTS-088 | No field length bound. | No fixed CALL vocabulary row. | TR-31 covers scalar keys. | C213 does not handle failed parses. | No parser cap. | TestFTS087Call checks 14 and 15 bytes at the unix_seconds boundary. | Hold the dictionary-wide cutoff separately from FTS-081. Preserve two-edit ties. |
| FTS-089 | CH-U48 ranks documents. | No initial-letter rule. | CH-25 indexes token membership. | No typo prefix. | No field scorer. | TestFTS087Call/first locks in key on xey. | Exclude prefix filtering on this path. |
| FTS-090 | No minimum typo length. | No short-name suppression. | CH-26 owns phrase terms. | No short-field cutoff. | No name search. | TestFTS087Call/short requires key on ke. | Exclude short-input suppression. |
| FTS-091 | No transposition metric. | No edit metric. | TR-31 does not rank candidates. | No edit model. | No candidate scorer. | TestFTS087Call/threeEdits protects the no-winner result. The earlier kyeq fixture was incorrect. | Exclude changing swap cost. |
| FTS-092 | CH-U48 uses document counts. | TT-024 stores text positions. | CH-25 indexes document terms. | No field popularity policy. | No parser usage ranking. | TestFTS087Call/tie preserves the empty suggestion when value and values tie. | Exclude frequency filtering. No vocabulary statistics justify dropping either. |
| FTS-093 | CH-U48 owns ranking. | TT-024 stores positions without BM25. | CH-25 membership does not use lengths. | No BM25 weight owner. | No ranked text scorer. | TestFTS093LengthReuse found 95,760 adjacent repeats in 100,000 dense candidates and none in the alternating control. Both builds preserved score bits. | CP4268 rejected previous-length caching at the native frame gate (736 to 768 bytes). Preserve fresh corpus averages. No unchanged retry. |
| FTS-094 | CH-U48 owns ranking. | TT-024 stores positions without BM25. | CH-25 preserves exact token membership. | No BM25 weight owner. | No ranked text scorer. | TestCHU48RankedTokenPostingsIndexAdjacentLengths ranks the shorter 256-token row ahead of the lower ID with 257 tokens. | Exclude lossy length buckets. A collision would reverse these rows. FTS-093 retains exact lengths. |
| FTS-095 | CH-U48 owns ranking. | TT-024 stores positions without BM25. | CH-25 has no scoring product. | No BM25 weight owner. | No ranked text scorer. | TestCHU48RankedTokenPostingsIndexScoreOrder observes different finite score bits when moving k1+1 ahead of term frequency. | Reject the reassociation. The earlier direct-ID scorer also broke NaN parity. No timing warranted. |
| FTS-096 | CH-U48 owns ranking. | TT-024 stores positions without BM25. | CH-25 does not calculate saturation. | No BM25 weight owner. | No ranked text scorer. | TestCHU48RankedTokenPostingsIndexScoreOrder distinguishes the reciprocal subtraction form even with float64 and the local scale restored. | Reject. It changes exact score bits. The guarded single-term resource hold gives no exemption. |
| FTS-097 | CH-U48 owns ranking. | TT-024 stores positions without BM25. | CH-25 set membership differs from weighted frequency. | No BM25 weight owner. | No ranked text scorer. | tokenPostingsBM25QueryWeight already uses k3=8. TestCHU48RankedTokenPostingsIndexScoreOrder requires the weight for two occurrences. | Represented by CH-U48. FTS-031 set deduplication cannot erase ranking multiplicity. |
| FTS-098 | CH-U48 owns ranking. | TT-024 stores positions without BM25. | CH-25 postings alone lack corpus length. | No BM25 weight owner. | No ranked text scorer. | MatchRankedInto reads totalLength and the live document count under the read lock. TestCHU48RankedTokenPostingsIndexScoreOrder covers a replacement changing the average. | Represented by CH-U48. A stale mean changes scores even when the matching document stays unchanged. |
| FTS-099 | CH-U48 ranks individual terms. | TT-024 stores positions without BM25. | CH-26 positional matching differs from scoring. | No BM25 weight owner. | No ranked text scorer. | CH-U13 matches exact positions. TestCHU48RankedTokenPostingsIndex admits rows matching only one query term and scores each term separately. | Exclude replacing ranked OR with a phrase weight. The WAND trials preserve term contributions and remain closed. |
| FTS-100 | CH-U48 owns ranking. | TT-024 stores positions without BM25. | CH-25 has no explanation objects. | No BM25 weight owner. | No ranked text scorer. | MatchRankedInto already stores only term ID, query weight and IDF in tokenPostingsRankTerm. TestCHU48RankedTokenPostingsIndex checks public row and score output. | Represented by CH-U48. FTS-050 skips scoring entirely. The held singleton scorer is a different experiment. |
| FTS-101 | CH-U13 uses postings. | TT-022 indexes typed values. | TR-58 owns Roaring storage. | T221 uses bitmap membership. | No posting layout. | RoaringBitmap splits high and low 16-bit words. TestRoaringBitmapFixedBitmapBackingPreservesTransitions covers promotion above 4096 and demotion at 2048. | Represented. Preserve hysteresis. CP4270 corrected a fixture that compared different histories. |
| FTS-102 | CH-U13 uses postings. | TT-022 indexes typed values. | TR-58 owns Roaring storage. | T221 uses bitmap membership. | No posting layout. | TestFTS104DenseRange/full checks the full 1024-word visitor payload, then removes a middle bit. | Exclude a marker exposed in place of words. FTS-006 skips scorer work and does not validate a storage change. |
| FTS-103 | CH-U13 uses postings. | TT-022 indexes typed values. | TR-58 owns Roaring storage. | T221 uses bitmap membership. | No posting layout. | TestFTS104DenseRange/unaligned checks exact snapshots and visitor contents before and after punching a hole. | Exclude a new range snapshot kind. The held single-decode restore work requires identical validation and formats. |
| FTS-104 | CH-U13 uses postings. | TT-022 indexes typed values. | TR-58 owns Roaring storage. | T221 uses bitmap membership. | No posting layout. | TestFTS104DenseRange validates the public variadic Add path in a disposable build. Complete consecutive dense batches use two allocations versus sixteen at three sizes. | Hold for timing including late disorder. This concerns the bulk API and AddOne wrapper. CH-25 single-row postings do not receive this speedup. |
| FTS-105 | CH-U13 uses postings. | TT-022 indexes typed values. | TR-58 owns Roaring storage. | T221 uses bitmap membership. | No posting layout. | TestFTS104DenseRange/nearlyFull covers a 65535-element block and a second missing value. | Exclude emitting missing IDs instead of the required bitmap. FTS-040 complements a numeric query result, a different stage. |
| FTS-106 | CH-U13 uses postings. | TT-022 indexes typed values. | TR-58 owns Roaring storage. | T221 uses bitmap membership. | No posting layout. | VisitContainers lends a contiguous bitset. TestFTS104DenseRange/promotion verifies all words, including zeroes. | Exclude replacing the borrowed slice with a packed word list. The failed snapshot calibration supplies no evidence for decompression on each visit. |
| FTS-107 | CH-U13 uses postings. | TT-022 indexes typed values. | TR-58 owns Roaring storage. | T221 uses bitmap membership. | No posting layout. | RoaringBitmap.Count reads an exact maintained counter. TestFTS104AllocationProfile checks each build against the input cardinality. | Exclude approximate counts. FTS-039 uses posting totals for strategy selection and still requires exact output. |
| FTS-108 | CH-U13 uses postings. | TT-022 indexes typed values. | TR-58 owns Roaring storage. | T221 uses bitmap membership. | No posting layout. | RoaringBitmap.Add accepts arbitrary order and suppresses duplicates. TestFTS104DenseRange checks duplicate batches and interior repeats. | Hold only a guarded sparse append. Original and paired-reference Roaring append calibrations failed. Do not retry unchanged or reject unordered input. |
| FTS-109 | CH-U13 uses postings. | TT-022 indexes typed values. | TR-26 owns BitmapIndex. | T221 uses bitmap membership. | No posting layout. | BitmapIndex.Union rebuilds each row. TestFTS109DenseUnion combines two matching dense containers into owned words and counts set bits. A deleted bucket may still be dense below the promotion threshold. | Hold for matched time and bytes. Four dense pairs fell from 16 allocations to 2 in isolation. TR-26 intersection controls failed on a different operation. SQL row 51 and CH-025 do not return this mutable bitmap. |
| FTS-110 | CH-U17 selects membership layouts. | CH-048 handles predicate masks. | CH-38 supplies SQL bitmap operations. | T221 uses bitmap membership. | No SQL count caller. | BITMAP_COUNT over BITMAP_AND, BITMAP_OR or BITMAP_XOR currently materializes the child. TestFTS110Count checks exact counts and input snapshots. The isolated candidate counts common bits once and derives union and XOR from both input counts. | Hold for race, time and bytes. CP4276 reduced allocations on 24 evaluator fixtures. FTS-003 shares intersection counting. The failed TR-26 controls and pending CH-38 selective probes target materialized sets. CP4665 tests container shape first and retains CP4664 copied-operand checks. |
| FTS-111 | CH-U17 covers IN sets. | TT-022 indexes typed values. | CH-38 owns bitmap functions. | T221 covers indexed membership. | No SQL expression probe. | BITMAP_CONTAINS over a pair of bitmaps builds a result used for one probe. TestFTS111Membership compares direct probes with materialized AND, OR and XOR. Keep both operand evaluations and their error order. | Hold for race, time and bytes. CP4283 observed zero allocations on all twelve evaluator cases. FTS-110 needs cardinality and CH-38 selective probes return full sets. Do not reuse the failed TR-26 intersection calibration. CP4666 supersedes 003. Hold operation-specific probes 004 for 25 controls. Keep CP4546 and CP4663 failures closed. |
| FTS-112 | CH-U48 owns ranked search. | TT-024 stores positions without BM25. | CH-25 supplies postings. | No ranked union owner. | No text scorer. | MatchRankedInto rebuilds a bitmap when one term resolves. TestFTS112Ranked checks exact score bits, ties and repeated query weights while reusing that posting under the read lock. | CP4502 saved 44,380 B per dense query with unchanged frames. Hold for timing. CP4287 found five allocation wins and three ties. CH-U48 WAND and output reuse failed controls on different mechanisms. |
| FTS-113 | CH-U48 owns the result heap. | TT-024 indexes positions. | CH-25 supplies postings. | No ranked heap builder. | No BM25 heap. | MatchRankedInto can append the first K ranked rows and heapify once when full. TestFTS113Nonfinite shows why potentially unordered scores need incremental insertion. | CP4501 bulk callback grew 8 B. FTS-205 matched or improved all heap byte totals. Hold for timing. CP4289 recorded six allocation wins and two ties. FTS-112 skips a posting union. The closed CH-U48 output and WAND trials changed different stages. CP4673 restored the callback frame using typed insertion outside the finite-score bound. Hold 002 for timing. |
| FTS-114 | CH-U13 already stops on missing phrase terms. | TT-024 handles positional postings. | CH-25 owns MatchAllInto. | No matching token resolver. | No posting dictionary. | MatchAllInto resolves sorted tokens through a helper that skips misses for MatchAnyInto. TestFTS114Required checks stopping on the first absent required token and delaying ID storage until the first hit. | CP4365 held after host contention stopped controls. CP4290 saved one allocation on the long first miss. Keep the unstable CH-U13 scratch controls closed. FTS-058 changes clause ordering and FTS-074 also covers distributed warmup. |
| FTS-115 | CH-U09 caches full results. | CH-013 owns condition matches. | CH-25 postings have no query cache. | C207 owns versioned selections. | No SQL predicate cache. | SQLQueryConditionCache.get releases the lock before readers consume matches. A concurrent miss can finish later. TestSQLQueryConditionCacheDuplicateFill reproduces a write to a live selection. | CP4291 keeps equal fills allocation free and copies changed replacements. Preserve global recency and statistics. M248 stale publication remains closed. No timing claim. |
| FTS-116 | CH-U09 caches full results. | CH-013 owns condition matches. | CH-25 postings have no query cache. | C207 owns versioned selections. | No SQL predicate cache. | sqlColumnarConditionMatches scans the whole batch on a miss. It has no lead iterator estimating the subset needed by a conjunction. | Exclude. Bypassing selected fills changes observable cache statistics. C020 cold overhead does not establish a lead cost. |
| FTS-117 | CH-U09 caches full results. | CH-013 owns condition matches. | CH-25 postings have no query cache. | C207 owns versioned selections. | No SQL predicate cache. | SQLQueryConditionCache.put evicts the global oldest entry. With capacity two, two keys mapped to the same single-slot partition would evict one early. | Exclude. Different victims change subsequent hit counts. C020 measured reuse without establishing lock contention. |
| FTS-118 | CH-U09 caches full results. | CH-013 owns condition matches. | CH-25 postings have no query cache. | C207 owns versioned selections. | No SQL predicate cache. | SQLQueryConditionCache keys include source versions. No segment close event identifies an unreachable version. Bounds and version tests cover retention and bypass. | Exclude. Guessing retirement changes Entries and reuse. Keep the M248 stale-result attempt closed and avoid a background lifecycle. |
| FTS-119 | CH-U08 owns result caching. | TT-022 indexes typed values. | CH-38 owns SQLBitmap. | C208 observes cache usage. | RPD-017 shares immutable fragments only. | ExecuteSQLQueryParameters returned BITMAP_AGG values sharing mutable containers across versioned cache hits. TestFTS119BitmapAggregateCache isolates sparse and dense values. TestFTS119TypedBitmapCache covers nested raw and wrapped pointers. | CP4296 copies compressed storage directly. Replaying members can change dense containers below the promotion threshold. No timing claim. Keep the unstable snapshot restore and CH-U08 automatic integration trials closed. |
| FTS-120 | CH-U48 owns ranked results. | TT-024 indexes positions. | CH-25 supplies ordered postings. | C222 merges aggregate summaries. | No BM25 collector. | MatchRankedInto repairs a K-entry heap after each competitive replacement. FTS-113 only changes initial construction. | Hold. Require a replacement-heavy caller and a bounded scratch plan before testing. TestFTS113Nonfinite rules out unrestricted reordering. Keep the unstable WAND controls closed. |
| FTS-121 | CH-U48 owns ranked results. | TT-024 indexes positions. | CH-25 supplies ordered postings. | C222 merges aggregate summaries. | No BM25 collector. | visitTokenPostingRows traverses sorted container keys, sparse values and ascending dense bits. Once full, the ranked heap rejects ties because every later row has a larger ID. | Already represented by rankedTokenPostingsBetter. Preserve the row tie break even for reverse insertion. This is a post-score decision, distinct from failed WAND calibration. |
| FTS-122 | CH-U13 uses encoded sequences. | TT-024 owns within-row positions. | CH-26 covers positional matching. | No phrase scorer. | No positional scorer. | materializedTextPositionsMatch tries later starts even when no successor exists. Each greedy successor is monotone in its predecessor. | Hold FTS-122 for paired measurements. A gap miss can recover. The failed TT-024 cursor calibration concerned row lookup. |
| FTS-123 | CH-U13 uses encoded sequences. | TT-024 owns within-row positions. | CH-26 covers positional matching. | No phrase scorer. | No positional scorer. | TT-024 checks every start after a gap miss. An exact phrase could seek a new start by subtracting the term offset. | CP4306 verified exact-only realignment against unindexed SQL. Eight allocation ties. Hold for timing and bytes. Applying fixed offsets to bounded gaps can skip matches. Keep CP2838 closed. |
| FTS-124 | CH-U48 scores token matches. | TT-024 owns within-row positions. | CH-26 covers positional matching. | No phrase scorer. | No positional scorer. | TT-024 returns boolean membership. CH-U48 scores individual terms. Neither has a competitive threshold for a phrase score. | Exclude. Introducing ranked phrases changes results. FTS-099 concerns the weight, not a frequency bound. Unstable WAND controls provide no speed evidence. |
| FTS-125 | CH-U13 uses encoded sequences. | TT-024 owns within-row positions. | CH-26 covers positional matching. | No phrase scorer. | No positional scorer. | TT-024 takes position slices directly from the shared index. Mutating one could affect other readers and repeated terms. | Hold for private scratch and a measured long-phrase caller. Preserve positions under concurrent reads. The two-token CH-U13 shortcut failed calibration. |
| FTS-126 | CH-U13 uses encoded sequences. | TT-024 owns within-row positions. | CH-26 covers positional matching. | No phrase scorer. | No positional scorer. | TT-024 returns at the first matching start. CH-U13 stops on the first aligned byte match. | Represented. Both paths avoid counting further occurrences. Preserve repeated terms and do not retry the closed direct-emit trial. |
| FTS-127 | CH-U13 encodes postings. | TT-024 consumes positions from the index. | CH-26 owns positional matching. | No token stream. | No SQL token stream. | SQL textContainsProximity materializes every token position even for two terms. Keep the latest first term while streaming the value with Go's existing lowercase and letter-or-number rules. | Hold for FTS-127 public SQL controls. CH-U13's failed two-token calibration targeted encoded postings. FTS-049 targeted lowercase conversion. Neither changes this scan. |
| FTS-128 | CH-U13 encodes sparse offsets. | TT-024 stores per-term postings. | CH-26 matches positions. | No equivalent SQL scan. | No equivalent SQL scan. | SQL textContainsProximity can derive each position from its slice index. TextTokenPositions emits a dense sequence even for repeated terms and punctuation. | Hold for FTS-128 controls. Preserve greedy per-step gaps. FTS-127 streams two-term values only. The closed CH-U13 two-token trial read encoded postings. |
| FTS-129 | No standalone LIKE rewrite. | No corresponding wildcard rule. | CH-056 prepares literal patterns. | C216 concerns dictionary layout. | No SQL matcher. | sqlLikeParts verifies both ends and then repeats a substring search. For one percent, the two anchored lengths must fit without overlap. | Hold for FTS-129 timing. FTS-072 concerns contains patterns and FTS-082 prunes segments. Neither eliminates this redundant suffix scan. |
| FTS-130 | No standalone LIKE rewrite. | No corresponding wildcard rule. | CH-056 prepares literal patterns. | C216 concerns dictionary layout. | No SQL matcher. | sqlLikeProgram.evaluate returns nil on NULL. evalSQLExpr returns false for NULL IS NOT NULL. | Exclude a general expression rewrite. A filter can hide this distinction but a projection exposes it. Preserve CH-056 null checks. |
| FTS-131 | No standalone LIKE rewrite. | No corresponding wildcard rule. | CH-056 prepares literal patterns. | C216 concerns dictionary layout. | No SQL matcher. | sqlLikeParts compares value and pattern directly when the split has one element. | Represented. TestCH056PreparedLikePreservesPatternSemantics covers exact and literal underscores. Keep string conversion and collation before equality. |
| FTS-132 | No standalone LIKE rewrite. | No corresponding wildcard rule. | CH-056 prepares literal patterns. | C216 concerns dictionary layout. | No SQL matcher. | sqlLikeParts checks an anchored prefix before walking the remaining literals. The middle pieces must still occur in order. | Represented. TestFTS129Anchors covers multiple percent signs. A prefix alone cannot prove the residual match. |
| FTS-133 | No equivalent capture row. | No corresponding offset rule. | CH-051 prepares literal regexes. | No extraction shortcut. | No matching group selection. | SQL evalSQLRegexFunction builds every capture string even when the caller requests only one. Test byte offsets for multi-group patterns. | Hold for timing and bytes. CH-051 and FTS-009 prepare patterns. No prior capture-offset rejection found. Keep the original path for numbered captures with possible repetition padding. |
| FTS-134 | No matching literal regex bypass. | No equivalent regex rule. | CH-051 prepares patterns. | No equivalent predicate shortcut. | No matching regex dispatch. | For SQL REGEXP, NOT REGEXP and REGEXP_LIKE, use substring search only when Go reports a complete literal equal to the source pattern. | Hold for timing and bytes. CH-051 prepares the pattern and FTS-133 extracts captures. CP4390 closed schedule 001 after unstable controls and byte mismatches. A complete prefix alone would misclassify anchored patterns. |
| FTS-135 | CH-U13 concerns postings. | TT-024 stores positions. | No equivalent scan of remaining terms. | No equivalent scalar membership shortcut. | No matching text evaluator. | SQL textContains can remove matched terms from its own query slice while streaming the value. Limit this to two through eight distinct terms. | Hold. CP4399 closed schedule 001 after a byte mismatch and host stop. CP1315 used a map and materialized value parts. FTS-127 checks ordered proximity. Leave the rejected single-term routes closed. |
| FTS-136 | CH-U13 consumes postings. | TT-024 stores positions. | No equivalent analyzer substitution. | No matching SQL token rule. | No equivalent text analyzer. | TextTokens lowercases CAFÉ but keeps café distinct from cafe. The two phrases select different IDs. | Exclude accent folding. FTS-049 already covers lowercase conversion. Its single-token calibration cannot justify merging terms. |
| FTS-137 | CH-U13 consumes postings. | TT-024 stores positions. | No equivalent analyzer substitution. | No matching SQL token rule. | No equivalent text analyzer. | TextTokenPositions retains 猫² at position one. Dropping it destroys a two-term match. | Exclude ASCII-only filtering. FTS-084 removes dictionary entries instead. Neither filter preserves all positions. |
| FTS-138 | CH-U13 consumes postings. | TT-024 stores positions. | No equivalent analyzer substitution. | No matching SQL token rule. | No equivalent text analyzer. | TextTokens returns nil for !!! and multiple words for CAFÉ_猫². Raw values would change both outputs. | Exclude whole-field tokenization. FTS-135 depends on distinct normalized terms. |
| FTS-139 | CH-U13 consumes postings. | TT-024 stores positions. | No equivalent analyzer substitution. | No matching SQL token rule. | No equivalent text analyzer. | TT-024 finds go lang across Go-Lang and malformed UTF-8. Both separators would remain inside a word. | Exclude this specific FTS-027 boundary change. FTS-127 requires the existing Unicode boundaries. |
| FTS-140 | CH-U13 consumes postings. | TT-024 stores positions. | No equivalent analyzer substitution. | No matching SQL token rule. | No equivalent text analyzer. | A word regex using letters and decimal digits loses ² in 猫². TextTokens accepts every Unicode number category. | Exclude that narrower matcher. An exact letter-or-number expression duplicates the existing split and has no demonstrated benefit. |
| FTS-141 | CH-U13 consumes postings. | TT-024 stores positions. | No equivalent analyzer substitution. | No matching SQL token rule. | No equivalent text analyzer. | A dictionary containing go and lang splits golang. SQL returns ID 5 for golang and excludes it from go lang. | Exclude dictionary splitting. FTS-086 changes word forms and CP4210 concerned stale positions. Neither permits adding phrase hits. |
| FTS-142 | CH-U13 uses encoded postings. | TT-024 supplies ordered positions. | No matching repeat scan. | No equivalent repeated interval iterator. | No positional lookup. | TT-024 looks up the same row repeatedly for an all-equal query. Count consecutive acceptable gaps in one sorted position list and emit each qualifying row once. | Hold for paired time and bytes. FTS-122 and FTS-123 change general alignment. The closed TT-024 cursor trial joined distinct lists and CP4210 changed updates. Preserve query multiplicity. |
| FTS-143 | CH-U13 checks adjacent terms. | TT-024 preserves per-step order. | No matching interval rule. | No equivalent scalar phrase rewrite. | No text proximity evaluator. | SQL CONTAINS_PHRASE can stream exact runs of 3–32 tokens using a bounded prefix table to recover overlaps. | Hold for time and bytes. FTS-127 handles pairs. FTS-128 materializes words. The closed CH-U13 bigram trial targeted indexed postings. |
| FTS-144 | CH-U13 checks adjacent terms. | TT-024 preserves per-step order. | No matching interval rule. | No equivalent scalar phrase rewrite. | No text proximity evaluator. | At gap one, a x b y c matches a b c while a x y b c fails. Both spans have width five and two skipped words. | Exclude both total-gap and equivalent whole-width replacements. FTS-128 preserves greedy per-step limits. TestFTS143GapRules distinguishes the results. |
| FTS-145 | CH-U13 checks adjacent terms. | TT-024 preserves per-step order. | No matching interval rule. | No equivalent scalar phrase rewrite. | No text proximity evaluator. | CONTAINS_PROXIMITY rejects c b a for a b c even at gap two. Ignoring order admits a new row. | Exclude unordered substitution. FTS-135 removes matched terms for CONTAINS only. That approach loses order here. |
| FTS-146 | No matching suffix regex rule. | No equivalent end-anchor check. | CH-051 retains compiled regex programs. | No matching scalar shortcut. | No regex suffix matcher. | evalSQLRegexPredicateWithProgram and evalSQLRegexFunction match text after validation. TestFTS146SuffixParity and BenchmarkFTS146SQL cover literal suffixes and fallback. CP4389 closed schedule 001 after unstable controls. | Hold for timing. FTS-129 targets LIKE and FTS-134 handles complete unanchored literals. |
| FTS-147 | CH-U13 covers phrases and CH-U48 ranks matches. | TT-024 uses positions. | CH-25 owns exact postings. | No matching window collector. | No posting union. | TokenPostingsIndex.MatchAnyInto can count and emit aligned dense words directly under its read lock. TestFTS147Lifecycle covers high keys and demotion. BenchmarkFTS147Window includes caller reuse. | CP4348 retired schedule 001 during controls. Keep FTS-039 sparse sorting and CH-U13 pairwise union closures separate. |
| FTS-148 | CH-U48 owns exact ranking. | TT-024 uses positions. | CH-25 owns token postings. | No equivalent ranked disjunction. | No ranked scoring path. | MatchRankedInto builds a temporary union. TestFTS148Lifecycle checks full unsigned IDs and nonfinite scores. BenchmarkFTS148Sparse includes duplicate hits and dense fallback. | CP4355 retired schedule 001 during controls. Preserve the original order without WAND pruning, output reuse or FTS-113 heap changes. |
| FTS-149 | CH-U13 owns consecutive pair postings. | TT-024 owns SQL positions. | CH-25 provides basic postings. | No equivalent pair write. | No matching postings owner. | addPhraseSequenceLocked and removePhraseSequenceLocked repeat bitmap updates. TestFTS149Lifecycle checks ordered sequences and replacement. BenchmarkFTS149Pairs covers repeated and distinct keys. | CP4359 held after host contention interrupted run controls at pair seven. Leave direct pair reads and exact varint capacity trials closed. |
| FTS-150 | CH-U48 owns ranked scoring. | TT-024 indexes phrase positions. | CH-25 provides dense term IDs. | MZ-026 groups dictionary codes. | No ranked scorer. | MatchRankedInto looks up query positions per document term. TestFTS150LastSlot covers position 256, slot reuse and map fallback. BenchmarkFTS150Positions checks both sides of the bound. | CP4503 rejected the fixed table for 536 B public frame growth even on fallback. CP4504 reduced frames with a uint32 map and with links embedded in query terms. CP4506 checks zero-based byte positions against term IDs without collision chains. Hold for timing. Preserve CP4267 score order. FTS-148 and WAND change traversal. |
| FTS-151 | CH-U13 uses ordered tokens. | TT-024 has a separate SQL scanner. | CH-25 owns isTokenPostingsRune. | No corresponding class table. | No matching tokenizer. | TestFTS151Runes checks every code point. BenchmarkFTS151Classes exercises MatchAll with digits, identifiers, separators, mixed scripts and malformed bytes. | CP4354 retired schedule 001 at identifier controls. Leave FTS-049 lowercase handling and FTS-137 exclusions unchanged. |
| FTS-152 | CH-U13 preserves word order. | TT-024 matches consecutive positions. | CH-25 indexes terms. | No facet ancestry. | No facet tokenizer. | TestFTS136Analysis matches a suffix across different parents in scans, built indexes and restored indexes. | Exclude ancestor substitution. FTS-018 covers counts only. |
| FTS-153 | No dedicated Product row. | TT-024 matches word positions. | CH-056 prepares LIKE patterns. | No equivalent interior bound. | No LIKE matcher. | TestFTS153Interior checks overlapping anchors, folding and malformed input. BenchmarkFTS153SQL validates ordered IDs and NULL behavior. | CP4358 held after middle controls failed bytes and time stability. FTS-129 leaves multiple wildcards untouched. FTS-146 concerns regular expressions. |
| FTS-154 | CH-U48 owns ranked OR. | TT-024 covers positional search. | CH-25 supplies term IDs. | No matching ranked rewrite. | No similarity query. | TestFTS154RankedTermSelection exercises MatchRanked. Ranked queries must retain all 32 singletons. | Excluded. FTS-097 saturates repeated tokens without dropping singletons. |
| FTS-155 | CH-U48 owns ranked OR. | TT-024 covers positional search. | CH-25 supplies term IDs. | No matching ranked rewrite. | No similarity query. | TestFTS154RankedTermSelection exercises MatchRanked. Both a one-row term and a term in every row contribute. | Excluded. FTS-084 uses a static stop list. Here the decision depends on corpus counts. |
| FTS-156 | CH-U48 owns ranked OR. | TT-024 covers positional search. | CH-25 supplies term IDs. | No matching ranked rewrite. | No similarity query. | TestFTS154RankedTermSelection exercises MatchRanked. A bound of 25 or 26 loses rows in a 32-term disjunction. | Excluded. FTS-113 and FTS-120 bound output rows. Neither permits pruning query terms. |
| FTS-157 | CH-U48 owns ranked OR. | TT-024 covers positional search. | CH-25 supplies term IDs. | No matching ranked rewrite. | No similarity query. | TestFTS154RankedTermSelection exercises MatchRanked. A lone term would have the same boost after repetition. The public score increases. | Excluded. FTS-097 uses k3. Preserve the exact score order guarded by CP4267. |
| FTS-158 | CH-U48 owns ranked OR. | TT-024 covers positional search. | CH-25 supplies term IDs. | No matching ranked rewrite. | No similarity query. | TestFTS154RankedTermSelection exercises MatchRanked. MatchRankedInto already skips unknown term IDs and returns identical rows and scores. | Represented. FTS-114 stops a required conjunction. This optional disjunction continues. |
| FTS-159 | CH-U13 retains ordered tokens. | TT-024 records positions. | CH-25 owns single-token postings. | No single-token gate. | No matching analyzer. | TestFTS159Boundaries checks 1,331 inputs. BenchmarkFTS159Single exercises RowsForTokenInto. VisitToken shares validation. | CP4364 held after host contention interrupted controls. FTS-151 classifier controls failed. FTS-159 instead delays normalization and rejects invalid input early. |
| FTS-160 | No matching date collector. | CH-043 fills SQL gaps. | No fixed time grid. | C217 fills SQL gaps. | RPD-201 covers rolling windows. | QueryTimeSeries calls BucketTimeSeries. BenchmarkFTS160Boundaries covers eight grids. Reuse the last bucket end as the next start in BucketTimeSeries. | CP4369 held after unstable empty-grid controls. Time-series UTC elision failed its CPU gate. This keeps every UTC conversion and changes initialization only. |
| FTS-161 | No matching date collector. | CH-043 fills SQL gaps. | No fixed time grid. | C217 fills SQL gaps. | RPD-201 covers rolling windows. | QueryTimeSeries calls BucketTimeSeries. TestFTS160Edges covers clipped nanosecond buckets. Collapsing equal timestamps in an observation stream would lose samples. | Excluded. Two points at the same instant contribute independently to a count of three and sum of nine. |
| FTS-162 | No matching date collector. | CH-043 fills SQL gaps. | No fixed time grid. | C217 fills SQL gaps. | RPD-201 covers rolling windows. | QueryTimeSeries calls BucketTimeSeries. TestFTS160Edges covers clipped nanosecond buckets. Filtering bucket starts alone can admit an out-of-range observation into a clipped last bucket. | Excluded. The exact end carries infinity and must be ignored. One nanosecond earlier the same value must fail. |
| FTS-163 | No matching date collector. | CH-043 fills SQL gaps. | No fixed time grid. | C217 fills SQL gaps. | RPD-201 covers rolling windows. | QueryTimeSeries calls BucketTimeSeries. TestFTS160Edges covers clipped nanosecond buckets. Retain exact integer duration arithmetic when floating-point timestamps cannot distinguish adjacent boundaries. | Represented. Nanosecond UTC ranges in 2026 require distinct boundaries. The current path uses time.Time and time.Duration throughout. |
| FTS-164 | No matching date collector. | CH-043 fills SQL gaps. | No fixed time grid. | C217 fills SQL gaps. | RPD-201 covers rolling windows. | QueryTimeSeries calls BucketTimeSeries. TestFTS160Edges covers clipped nanosecond buckets. Suppressing empty intervals would shrink the public result. | Excluded. Two internal gaps must remain even with no observations in either. RPD-201 concerns rolling means across gaps. |
| FTS-165 | CH-U44 covers aggregate combinators. | CH-043 fills gaps. | CH-38 covers SQL aggregate states. | C217 fills SQL gaps. | RPD-200 concerns rolling arithmetic. | TestTimeSeriesBucketsSumOrder checks BucketTimeSeries, called by QueryTimeSeries. Compensating the sum of 2^53, 1, 1 and -2^53 gives two. BucketTimeSeries returns zero in input order. | Excluded. RPD-200 protects rolling eviction order, a different accumulator. Keep UTC elision closed. |
| FTS-166 | CH-U44 covers aggregate combinators. | CH-043 fills gaps. | CH-38 covers SQL aggregate states. | C217 fills SQL gaps. | RPD-200 concerns rolling arithmetic. | TestTimeSeriesBucketsSumOrder checks BucketTimeSeries, called by QueryTimeSeries. NaN and either infinity in range must return a finite-value error and no partial buckets. | Excluded. FTS-162 concerns clipping before validation. Keep UTC elision closed. |
| FTS-167 | CH-U44 covers aggregate combinators. | CH-043 fills gaps. | CH-38 covers SQL aggregate states. | C217 fills SQL gaps. | RPD-200 concerns rolling arithmetic. | TestTimeSeriesBucketsSumOrder checks BucketTimeSeries, called by QueryTimeSeries. BucketTimeSeries already counts and sums in one input pass, then divides once per occupied bucket. | Represented. FTS-032 fuses terms and histogram collectors, not mean calculation. Keep UTC elision closed. |
| FTS-168 | CH-U44 covers aggregate combinators. | CH-043 fills gaps. | CH-38 covers SQL aggregate states. | C217 fills SQL gaps. | RPD-200 concerns rolling arithmetic. | TestTimeSeriesBucketsSumOrder checks BucketTimeSeries, called by QueryTimeSeries. An empty interval requires a zero average. A populated bucket can also have mean zero and is distinguished by count. | Excluded. FTS-164 concerns whether to emit the empty interval. Keep UTC elision closed. |
| FTS-169 | CH-U03 covers partial states. | CH-038 covers aggregate state. | CH-36 covers partial aggregates. | C223 and C223a cover HLL merge. | No matching sketch. | TestFTS169EstimateThresholds checks count, info and restored bytes. At precision four with thirteen rank-three registers and three zeros the public count is 27. Source arithmetic predicts 37. | Excluded. FTS-035 uses term ordinals. Keep the failed snapshot restore calibration closed. |
| FTS-170 | CH-U03 covers partial states. | CH-038 covers aggregate state. | CH-36 covers partial aggregates. | C223 and C223a cover HLL merge. | No matching sketch. | TestFTS169FirstObservation checks 1024 exposed bytes at precision ten. Direct sparse substitution changes the visible register layout on first insertion. | Excluded. FTS-035 uses term ordinals. Keep the failed snapshot restore calibration closed. |
| FTS-171 | CH-U03 covers partial states. | CH-038 covers aggregate state. | CH-36 covers partial aggregates. | C223 and C223a cover HLL merge. | No matching sketch. | TestFTS169RegisterSelection protects snapshot compatibility. At precision four the test word selects register three locally and eight with high bits. | Excluded. FTS-035 uses term ordinals. Keep the failed snapshot restore calibration closed. |
| FTS-172 | CH-U03 covers partial states. | CH-038 covers aggregate state. | CH-36 covers partial aggregates. | C223 and C223a cover HLL merge. | No matching sketch. | TestHyperLogLogMergeRejectsPrecisionMismatchWithoutMutation guards unequal precision. HyperLogLog.Merge already combines register maxima and saturates observations. | Represented. FTS-035 uses term ordinals. Keep the failed snapshot restore calibration closed. |
| FTS-173 | CH-U03 validates partial states. | CH-038 covers aggregate state. | CH-36 covers partial aggregates. | C223 and C223a merge sketches. | No matching validation. | TestFTS173Ranks covers byte lanes and observation bounds. TestFTS173Merge checks snapshots and failure atomicity. | CP4373 held after unstable dense controls. Leave FTS-172 maxima and failed snapshot decode work alone. |
| FTS-174 | T-U25 catalogs spatial indexes. | TT-021 indexes materialized data. | TR-27 covers spatial sources. | T220 covers R-trees. | No geographic grid match. | TestGeoIndexRadiusAcrossDateline filters a corner inside the box. WithinRadius already uses geoRadiusBounds and WithinBox before exact distance checks. | Represented. The standalone grid is independent of the deferred SQL resolver merge. |
| FTS-175 | T-U25 catalogs spatial indexes. | TT-021 indexes materialized data. | TR-27 covers spatial sources. | T220 covers R-trees. | No geographic grid match. | TestGeoIndexWithinBoxDoesNotDuplicateDatelineCandidates covers both grid widths. WithinBox handles a wrapped longitude interval and avoids a duplicate scan on the world grid. | Represented. The standalone grid is independent of the deferred SQL resolver merge. |
| FTS-176 | T-U25 catalogs spatial indexes. | TT-021 indexes materialized data. | TR-27 covers spatial sources. | T220 covers R-trees. | No geographic grid match. | TestGeoIndexSubMillimeterBoundaries distinguishes them in a zero-width box. Latitude zero and 1e-9 degrees both encode to zero. Replacing the original points loses exact box membership. | Excluded. The standalone grid is independent of the deferred SQL resolver merge. |
| FTS-177 | T-U25 catalogs spatial indexes. | TT-021 indexes materialized data. | TR-27 covers spatial sources. | T220 covers R-trees. | No geographic grid match. | TestGeoIndexSubMillimeterBoundaries distinguishes the exact radius from its predecessor. The one-minus-cosine term rounds to zero at 1e-9 degrees. GeoDistanceMeters returns a positive distance. | Excluded. The standalone grid is independent of the deferred SQL resolver merge. |
| FTS-178 | T-U25 catalogs spatial indexes. | TT-021 indexes materialized data. | TR-27 covers spatial sources. | T220 covers R-trees. | No geographic grid match. | Upsert and Delete maintain grid membership. The sparse scan already skips empty cells. GeoIndex has mutable string IDs and no dense live document ordinals. Direct inversion needs an additional mapping. | Excluded. The standalone grid is independent of the deferred SQL resolver merge. |
| FTS-179 | T-U25 catalogs spatial indexes. | TT-021 indexes materialized data. | TR-27 covers spatial sources. | T220 covers R-trees. | No geographic grid match. | TestFTS179Thresholds compares prepared centers with the public distance function at 384 thresholds. | CP4377 held after unstable dense controls. Retain FTS-174 filtering and avoid FTS-177 reduced precision. |
| FTS-180 | M-U30 covers weighted updates. | MZ-037 ranks changes. | MZ-31 tracks rank movement. | C222 merges approximate counts. | No matching vector scorer. | TestVectorIndexExactCosineAndTruncatedOrder checks the public results. Opposite vectors return -1 locally. A nonnegative score changes that public result. | Excluded. Keep signed scores including zero. |
| FTS-181 | M-U30 covers weighted updates. | MZ-037 ranks changes. | MZ-31 tracks rank movement. | C222 merges approximate counts. | No matching vector scorer. | TestVectorIndexExactCosineAndTruncatedOrder checks the public results. Normalizing (3,4) into float32 gives a first coordinate of 0.6000000238418579. The public float64 score is 0.6. | Excluded. Even without score remapping this loses precision. |
| FTS-182 | M-U30 covers weighted updates. | MZ-037 ranks changes. | MZ-31 tracks rank movement. | C222 merges approximate counts. | No matching vector scorer. | TestVectorIndexExactCosineAndTruncatedOrder checks the public results. For query (1,0), (0,1) is closer than (10,0) by distance but ranks below it by cosine. | Excluded. Magnitude affects this ordering. |
| FTS-183 | M-U30 covers weighted updates. | MZ-037 ranks changes. | MZ-31 tracks rank movement. | C222 merges approximate counts. | No matching vector scorer. | TestVectorIndexExactCosineAndTruncatedOrder checks the public results. For query (1,0), (30,40) beats (10,0) by inner product but loses by cosine. | Excluded. Monotone scaling preserves the wrong order. |
| FTS-184 | M-U30 covers weighted updates. | MZ-037 ranks changes. | MZ-31 tracks rank movement. | C222 merges approximate counts. | No matching vector scorer. | TestVectorIndexExactCosineAndTruncatedOrder checks public result and tie behavior. `SearchVectorHybrid` materializes admitted SQL IDs, but `VectorIndex.Search` still scans every vector entry and checks membership; there is no candidate-iterator API. | Represented. Keep exact scoring. Lucene #16811's filtered exhaustive bulk scorer would need a candidate-iterator API; CP4837 records it as adjacent evidence without adding a source ID. |
| FTS-185 | M-U30 covers weighted updates. | MZ-037 ranks changes. | MZ-31 tracks rank movement. | C222 merges approximate counts. | No matching vector scorer. | TestVectorIndexExactCosineAndTruncatedOrder checks the public results. Skipping entries can lose exact boundary ties. The public filter also runs once per ID. | Excluded. Preserve exhaustive admission and exact results. |
| FTS-186 | M-U30 covers weighted updates. | MZ-037 ranks changes. | MZ-31 tracks rank movement. | C222 merges approximate counts. | No matching vector scorer. | TestVectorIndexExactCosineAndTruncatedOrder checks the public results. A caller can reslice a two-hit result to recover all five sorted matches including the third-place tie. | Excluded. A bounded queue discards this observable tail. Keep the typed sorter closed. |
| FTS-187 | No address point index. | No IP point query. | CH-34 covers typed IP values. | No address point reader. | No matching IP index. | TestSQLIPTypesFamilyAndUnsignedBoundaries covers typed storage and parsing. RowBinary stats use unsigned IPv4 and lexicographic IPv6 order. | Represented. CH-34 already provides family-specific ordering. Keep CP4381 JSON timing closed. |
| FTS-188 | No address point index. | No IP point query. | CH-34 covers typed IP values. | No address point reader. | No matching IP index. | TestSQLIPTypesFamilyAndUnsignedBoundaries covers typed storage and parsing. RowBinary uses four bytes for IPv4. Both typed parsers reject IPv4-mapped IPv6 input. | Excluded. Direct substitution changes width and accepted input. Keep CP4381 JSON timing closed. |
| FTS-189 | No address point index. | No IP point query. | CH-34 covers typed IP values. | No address point reader. | No matching IP index. | TestSQLIPTypesFamilyAndUnsignedBoundaries covers typed storage and parsing. Typed address parsers reject CIDR prefixes. No network predicate owns this rewrite. | Excluded. Accepting prefixes requires a new contract. Keep CP4381 JSON timing closed. |
| FTS-190 | No address point index. | No IP point query. | CH-34 covers typed IP values. | No address point reader. | No matching IP index. | TestSQLIPTypesFamilyAndUnsignedBoundaries covers typed storage and parsing. The SQL codec and min/max stats have no sorted point-set reader. | Excluded. A new index and query path would be required. Keep CP4381 JSON timing closed. |
| FTS-191 | No double point index. | No point range rewrite. | CH-048 covers numeric comparisons. | No sortable double reader. | No matching point codec. | TestSQLRowBinaryStatsFloatBitsAndZeroTies checks both zero orders and signed NaNs. RowBinary writes little-endian IEEE bits. Replacing them changes the wire format. | Excluded. Keep FTS-040 separate. Its failed NOT BETWEEN complement admitted NaN. |
| FTS-192 | No double point index. | No point range rewrite. | CH-048 covers numeric comparisons. | No sortable double reader. | No matching point codec. | TestSQLRowBinaryStatsFloatBitsAndZeroTies checks both zero orders and signed NaNs. Distinct signed NaN payloads survive SQL round trips. Canonicalization loses data. | Excluded. Keep FTS-040 separate. Its failed NOT BETWEEN complement admitted NaN. |
| FTS-193 | No double point index. | No point range rewrite. | CH-048 covers numeric comparisons. | No sortable double reader. | No matching point codec. | TestSQLRowBinaryStatsFloatBitsAndZeroTies checks both zero orders and signed NaNs. SQL stats keep the first zero on ties. Stepping between signs would split equal values. | Excluded. Keep FTS-040 separate. Its failed NOT BETWEEN complement admitted NaN. |
| FTS-194 | No equivalent private word buffer. | TT-024 consumes distinct terms. | CH-25 already deduplicates terms. | No matching tokenizer compaction. | No matching text storage. | TextTokens owns its split result. TestFTS194Ownership checks full capacity and independent calls. FTS-125 cannot overwrite shared positions. FTS-135 changes the membership scan instead. | Hold for timing and bytes. CP4410 favors counted writes over append with equal allocation savings and a 48-byte smaller frame. Keep failed single-token scans closed. CP4418 closed fts194count-001. Ratio spread reached 7.05%, above 5%. Seven workloads remain unmeasured. CP4522 separately rejected sorting the appended ranked destination for local buffer allocation growth. CP4674 holds a separate bounded ranked suffix sort for timing. Keep CP4522 closed. |
| FTS-195 | No matching minimum-width bound. | TT-024 uses indexed positions. | CH-26 addresses positional matching. | No equivalent phrase scan. | No matching interval operator. | textContainsProximity can omit impossible starts. TestFTS195LastStart checks the inclusive boundary and repeated terms. FTS-128 removes position storage and FTS-143 uses a prefix table for short exact phrases. | Hold for paired measurements. CP4411 replaces sliced starts with a remaining-position guard to avoid CP4410's 16-byte frame increase. Keep FTS-144 total-gap semantics excluded. CP4420 closed fts195left-001. Ratio spread reached 6.41%, above 5%. Seven pairs differed in bytes. |
| FTS-196 | CH-U48 ranks hits. | No packed term table. | CH-25 owns the term map. | No packed lookup. | No posting dictionary. | TokenPostingsIndex.termIDs uses a Go map. Lucene rejects collisions using spare bits in an integer slot. Local IDs are recycled and no profile isolates comparison cost. | Group with the FTS-045 fingerprint screen. Hold until probes dominate. Keep full token equality. |
| FTS-197 | CH-U13 consumes IDs. | TT-024 stores positions. | CH-25 owns term lifetime. | No term arena. | No shared token blocks. | resolveTermIDsLocked clones new strings. Deletion releases individual terms and reuses IDs. Pooling can retain deleted text for the lifetime of a single survivor. | CP4407 rejected shared per-insert storage after one surviving term per block retained about 4.5 MiB extra across 64 rows. CP4408 rejected 16-byte pairs because the shared resolver frame grew by 48 bytes. Lucene block length limits cannot apply here. FTS-062 concerns separator capacity. |
| FTS-198 | CH-U13 stores phrases. | TT-024 indexes positions. | CH-25 resolves term IDs. | No phrase-ID handoff. | No token ordinals. | Upsert resolves sorted distinct tokens before lookupOrderedTermIDsLocked. TestFTS198PhraseOrder rules out length-only reuse. Equal sequences occurred in seven of 363 synthetic documents. | CP4402 found zero hits in 20,000 CH-U13 documents. Hold for real input. FTS-149 skips pair writes later. Keep its original controls closed. |
| FTS-199 | No reusable term table. | No term reset policy. | CH-25 already releases tables. | No capacity target. | No matching reset. | TokenPostingsIndex.Clear drops term maps and posting slices. A smaller retained table would still keep memory across Clear. Delete has a separate free list. | Exclude retained reset storage. FTS-062 concerns live keys. No measured reset bottleneck. |
| FTS-200 | CH-U13 consumes normalized tokens. | TT-024 has separate tokenization. | CH-25 already slices input. | No character-array API. | No text span owner. | tokenPostingsOrderedTokens slices the input at rune boundaries before lowercasing. resolveTermIDsLocked probes by string and clones only new stored keys. | Span lookup is represented. Keep normalization and storage ownership. FTS-159 changes second-word rejection and its first schedule is closed. |
| FTS-201 | CH-U48 final ordering. | TT-024 indexes positions. | CH-25 supplies postings. | No ranked collector. | No BM25 heap. | MatchRankedInto copies and sorts the retained heap. TestFTS201QueueOrder reverses successive minima for descending output. | Reject unconditional drain. A valid K1 changes row order. Output reuse 001 and 002 kept sorting and failed calibration. CP4671 extends the private drain to bounded K1. Its savings overlap CP4674. Hold 002 for timing. CP4687 combines typed insertion and bounded drain. Await both timings. |
| FTS-202 | CH-U48 initial admission. | TT-024 indexes positions. | CH-25 supplies postings. | No ranked collector. | No BM25 heap. | Underfilled CH-U48 heaps push every qualifying hit. TestFTS201QueueOrder shows that even negative infinity fails to admit a NaN score. | Reject unconditional sentinel comparison. FTS-113 builds from actual hits and already guards nonfinite order. |
| FTS-203 | CH-U48 full heap. | TT-024 indexes positions. | CH-25 supplies postings. | No ranked collector. | No BM25 heap. | MatchRankedInto assigns top[0] and calls heap.Fix at index zero only for a better candidate. | Already represented. FTS-121 covers equal scores and FTS-120 changes buffering. Keep WAND controls closed. CP4659 needs limit-one traffic. CP4675 child moves require a measured repair bottleneck. |
| FTS-204 | CH-U48 ranks hits. | TT-024 indexes positions. | CH-25 stores postings. | No packed zero decoder. | RPD-206 writes the header. | DecodeCompactUint64 calls DecodeBitPackedUint64 for packed data. CP4477 retains the zeroed allocation and validation. | Distinct from RPD-205 positive widths. Hold until zero workloads cover both public APIs and the CP4474 frame increase is excluded. |
| FTS-205 | CH-U48 initial fill. | TT-024 indexes positions. | CH-25 supplies postings. | No typed ranked insertion. | No ranked heap. | MatchRankedInto keeps incremental order and shifts parents without heap.Push boxing. | CP4480 held for timing. FTS-113 builds in bulk, FTS-203 repairs a full heap, FT006 removes an output copy. Preserve NaN order and keep WAND schedules closed. CP4521 combines the FTS-150 narrow map and FTS-206 reservation with typed insertion. CP4523 blocked the reservation. CP4524 omits it and awaits typed insertion and narrow map timing. CP4675 tied typed insertion on memory. Keep insertion first for timing. CP4687 combines typed insertion and bounded drain. Await both timings. |
| FTS-206 | CH-U48 heap capacity. | TT-024 indexes positions. | CH-25 supplies candidate postings. | No ranked reservation. | No ranked collector. | MatchRankedInto can use the union count as an upper bound before inserting hits. | CP4523 rejects CP4483 reservation for 8 B frame growth. FTS-202 changes length, FTS-205 changes insertion and FT006 changes output copying. Avoid the CP4289 unordered-score failure. CP4527 rejects single-term reservation before union for the same 8 B increase. Keep CP4486 and CP4487 closed. CP4672 extends the CP4559 initializer to bounded custom K1. Hold 002 for timing. CP4688 adds bounded reservation to CP4687. Await independent timings. CP4689 borrows spare output for the heap with FTS-150 narrow positions, FTS-205 insertion, FTS-203 repair and FTS-201 drain. Reject the wide map for frame growth. CP4690 grows short output once and preserves the fallback for fewer hits. Hold for timing. |
| FTS-207 | CH-U48 scores hits. | TT-024 indexes positions. | CH-25 owns Boolean union. | No covering posting. | No posting union. | MatchAnyInto can emit one full posting from the current snapshot. | CP4488 hold for timing. FTS-147 still merges dense words. Leave CP4348 closed. CP4525 skips ranked multi-term union construction when one term covers all rows. Preserve every scoring term. Hold for timing. CP4533 separately tests full SQL OR coverage after all lookups. Hold shared cloning for timing. CP4653 separately skips HCS1 suppression sizing when the packed byte count proves it cannot lose. Await timing. CP4679 combines early decision with RPD-203 width reduction and RPD-147 varint lengths. CP4682 tightens the minimum using one widest varint. Hold HCS1 schedule 004 separately. |
| FTS-208 | CH-U48 ranks hits. | TT-024 indexes positions. | CH-25 owns required postings. | No term pruning. | No posting intersection. | MatchAllInto can omit universal membership probes after complete term resolution. | CP4491 hold for timing. FTS-002 chooses a seed, FTS-114 handles misses and FTS-207 handles OR. CP4530 separately filters universal SQL AND postings after complete resolution. Hold for resolver timing. |
| FTS-209 | No suppressed cursor. | TT-024 indexes positions. | CH-25 visits postings. | No HCS1 bitmap seek. | RPD-208 handles packed values. | Seek set bits in the existing default suppression reader. | CP4497 holds the flat loop for timing. FTS-106 changes storage. Nested iteration grew the frame. |
| FTS-210 | No exact node-local batching row; Product `CH-U33` is quorum part publication, not query fanout. | Engine `CH-033` is adjacent per-shard distributed query fanout, but has no data-node grouping or batch resolver. | `CH-45` broadcasts small global-join inputs; it does not batch same-node shard requests. | `M240` explains exchange topology, not query execution. | `RPD-019` schedules partitions, not search requests. | `ExecuteSQLDistributedQuery` runs one resolver call per shard with bounded concurrency and shard-order merge. Its tests cover order, concurrency, limits, validation, and cancellation. No non-test application caller exists. The synthetic eight-shard/1 ms benchmark compares serial and concurrent fanout, not node-local batching. | Hold this distinct batching extension until a real caller and a compatible per-node resolver contract exist. CP2200's CH-033 base was deferred before candidate timing for no caller; do not retry that API unchanged. No exact FTS-210 attempt or performance comparison exists. |
| FTS-211 | `CH-U18` prunes local primary-key marks, an adjacent storage layer. | Engine `CH-002` is physical mark pruning; `ColumnarNumericSegments` already applies min/max range skips. | Backlog `CH-06` caches sparse marks, not columnar doc-value bounds. | No exact Round 2 row. | `RPD-043` covers Parquet page indexes in a different format and without a selective Hatrie reader. | Elasticsearch 9.5.0's columnar mode is a technical preview; doc-value skippers use numeric min/max bounds to skip blocks. Hatrie's `ColumnarNumericSegments` stores per-batch min/max and skips disjoint predicate segments. `TestSQLColumnarNumericFilterSkipsDisjointSegments` verifies exact results and skip counts. `BenchmarkSQLColumnarMinMaxMetadata` measures aggregate MIN/MAX, not range-filter pruning. | Represented by existing numeric-segment range pruning; no new implementation candidate. No same-workload timing or exact failure was found. FTS-054's histogram bulk-count path and T-U55's unintegrated generic ZoneMapIndex are separate. |
| FTS-212 | `CH-U48` is the optional ranked owner, not a compressed postings decoder. | Engine `CH-25` stores exact token membership; `CH-26` has positional phrase data. Neither adds a compressed postings stream. | Backlog `CH-25` covers token postings and `CH-26` phrases, not SIMD decoding. | No exact Round 2 row; `C216` dictionary layout and `C222` aggregate top-K are adjacent. | `RPD-205`/`RPD-208` decode HCS1 wire payloads, not Lucene-style term postings. | Lucene 10.3.0 interchanges `PostingsDecodingUtil` loops for memory access and SIMD. Hatrie's `TokenPostingsIndex` stores per-term membership in `[]RoaringBitmap`; `MatchAllInto` intersects bitmap sets. CH-U48 stores optional frequencies/document lengths separately. Existing CH-025 benchmarks cover bitmap lookup/intersection, not compressed postings decode. | Exclude the direct transfer because Hatrie has no compatible compressed FTS posting stream or measured decode bottleneck. FTS-012 packed fast fields and FTS-013 ARM vector filters are adjacent but distinct. No FTS-212-specific attempt exists; FTS-001/005 WAND and seek calibration failures are not decoder evidence. |
| FTS-213 | CH-U48 is the ranked scoring owner; no other Product row owns this score loop. | Engine `CH-25` stores exact token membership and `CH-26` stores phrase positions; neither supplies a batch scorer. | Backlog `CH-25` covers postings and `CH-26` phrase search, not vectorized score computation. | `C222` is aggregate top-K and `C216` selects dictionary layouts; both are adjacent, not term scoring. | None: no Redpanda lexical score owner. | Lucene 10.3.0 GITHUB#15039 says score computations are more reliably vectorized. Hatrie scores one candidate at a time over variable sparse row terms and query-position lookups. CH-U48's 224,278 ns/op limit-10 benchmark includes union and heap work, so it does not isolate scoring. CP4267's FTS-095/096 reassociations changed finite score bits; the earlier direct-ID scorer failed NaN parity. No vectorized scoring attempt or score-only profile was found. | Hold pending a measured scoring bottleneck and a distinct batch design that preserves exact score bits, order, ties, lifecycle, and errors. Require stable same-source controls before candidate timing; do not retry the score reassociations or WAND closures as vectorization evidence. |
| FTS-214 | No exact Product row; CH-U48 and CH-U13 both depend on token postings but own ranked and positional work separately. | Engine `CH-25` exposes postings visitation; its dense bitmap path emits row IDs, not batched document/frequency records. | Backlog `CH-25` owns token postings; no batch frequency buffer is listed. | `T221` bitmap membership is adjacent, not a ranked postings cursor. | No Redpanda lexical-postings owner. | Lucene 10.3.0 GITHUB#14935 speeds `PostingsEnum#nextPostings` for bitset blocks; its internal API fills a document/frequency buffer. Hatrie's `visitTokenPostingRows` already scans dense words and emits set bits with `bits.TrailingZeros64`. Dense 5,000-row visit order is tested, but the saved 100k `visit_token` benchmark has ~1% sparse `needle` rows (1,645–1,920 ns/op, 0 B/op, zero allocs). No dense single-token timing was found. | Hold the batch transfer because the Hatrie buffer shape and workload are absent; preserve callback order and early stop. FTS-147 dense union/replay work is adjacent. CP4348 closed before timing on controls; CP4566/CP4567 recorded dense ranked allocation savings but rejected frame or mixed-byte results. Do not retry those schedules unchanged. No FTS-214-specific attempt was found. |
| FTS-215 | `CH-U18` supplies numeric range pruning, not a point visitor. | Engine `CH-002` is physical mark/min-max pruning, not BKD traversal. | Backlog `CH-06` is sparse-mark caching, not point-query visitation. | No exact Round 2 point-visitor row. | `RPD-043` concerns Parquet page indexes, a different format. | OpenSearch 3.10 PR #23201 forwards `ExitableIntersectVisitor` bulk visit methods for cancellable point queries. Hatrie's `ColumnarNumericSegments` rejects disjoint ranges before `sqlColumnarNumericMaterialize` runs exact row kernels. `TestSQLColumnarNumericFilterSkipsDisjointSegments` covers this existing path; there is no BKD tree, visitor wrapper, matched caller, or comparable benchmark. FTS-069 aggregation collection and FTS-214 posting iteration are different interfaces. No exact local attempt was found. | Exclude the direct transfer: Hatrie has no compatible point visitor owner or behavior-preserving candidate. If a current point-query path appears, require exact NULL, membership, order, error, and cancellation parity with stable same-path controls. |
| FTS-216 | `CH-U16` selects dictionary storage; this memoizes computed predicate results, not the encoding. | Engine `CH-048` owns dictionary-backed predicate kernels, not scalar regex result reuse. | Backlog `CH-51` owns low-cardinality dictionary encoding; its CH-051 prepared-regex note caches compiled patterns, not results by code. | Round 2 `C216` selects dictionary layouts, not expression results. | No exact Redpanda expression-memoization mechanism was found. | Tantivy PR #3225 memoizes one-text-input JIT expression results by term ordinal; open draft PR #3368 adds eager block evaluation after 16 distinct ordinals and compact Bool memo pages, with no comparative timing. Hatrie's `TypedTable.columnarBatchLocked` calls `EncodeRepeatedStrings`, and the live direct binary `REGEXP` / `NOT REGEXP` columnar filter currently calls `MatchString` per row. CP4790 confirmed function-expression predicates `REGEXP_LIKE` / `REGEXP_EXTRACT` do not enter that scan: `sqlCanColumnarScan` rejects them and they use the row-source path. The Tantivy PR body reports 21.5x and 36.3x faster 200-term REGEXP_EXTRACT/UPPER cases and 6.5x for 10k terms, with a 2M-unique no-memo control 1.4% slower; the merged diff's term ceiling is 5,000,000 although the body says 65,536. These are upstream results only. PR #3368 reports no comparable benchmark. FTS-035/065 nested-cardinality caches, FTS-133 capture offsets, and FTS-134/146 matcher rewrites are distinct. SQL-C76 scalar-subquery memoization was closed after broad resource and timing failures; CP4790's test-only direct binary REGEXP/NOT REGEXP-by-code candidate passed parity, but its unchanged-source A/A failed at 28.17% paired spread before candidate timing; this is adjacent evidence and not a test of PR #3368's SSTable-block cache. | Hold only a batch-local direct `REGEXP` / `NOT REGEXP` memo keyed by validated dictionary code. Keep missing-dictionary, NULL-containing, invalid-code, and invalid-pattern cases on the existing path. The prior function-expression fixture is closed and must not be retried unchanged. CP4790's FTS216-REGEXP-AA-001 failed stability with 28.17% paired spread on the first cell; no candidate timing exists. Do not retry unchanged; reopen only with materially different controlled runtime and new preregistration. Do not reopen SQL-C76 or retry the closed FTS-134/146 controls unchanged. |
| FTS-217 | No exact Product row; CH-U30 caches whole remote parts and does not batch search posting ranges. | Engine MZ-029 owns opt-in cold single-key SpillableArrangement reads; CH-034 is a separate multi-replica range coordinator with no application caller. | Backlog CH-08 caches whole remote parts; no exact file-range batch reader exists. | C226–C229 spill relational operator runs, not FTS posting ranges. | RPD-010/015 cover remote-object range hydration; RPD-029 shares one in-flight whole-part load. These are adjacent, different contracts. | Merged Tantivy PR #3261 adds asynchronous batch reads for automaton-selected posting ranges, preserving input-order buffers and limiting the default implementation to five concurrent reads. Hatrie has no file-backed FTS posting reader. SpillableArrangement.readColdValueLocked issues one File.ReadAt per cold key and has no non-test caller; its cold-read baseline is about 10.4x slower than the in-memory path. ExecuteParallelReplicaRangeRead is an unrelated opt-in multi-replica coordinator with no in-tree caller. The MZ-029 disk-resident index branch is absent from primary and measured 15.1x slower repeated reads; do not retry it unchanged. PR review comments flagged possible retention of all bytes until batch completion and lost adjacent-block coalescing on synchronous scans. No FTS-217-specific Hatrie attempt or matched workload exists. | Hold without a local candidate. Reconsider only for a current multi-range file-backed owner, with bounded result retention, exact range/order/error/cancellation parity, stable unchanged-source controls, and a representative sparse-read workload. Do not conflate range batching with RPD-029 in-flight whole-part sharing. |
| FTS-218 | No exact Product row; CH-U18 prunes numeric ranges but does not encode persistent fast fields. | CH-046 owns native wire framing/compression and CH-048 consumes packed numeric columns for predicates; neither owns a persistent search column codec. | CH-07 caches decoded column blocks; it does not define a numeric fast-field representation. | C216 selects dictionary layouts, not blockwise numeric fast fields. | RPD-202/RPD-204 cover RowBinary wire codec history and aligned stores; RPD-209 changes Parquet output schema and is not a persistent search fast field. | Open Tantivy PR #3188 proposes fixed-size block records for blockwise-linear numeric columns and batched `get_range`; it is unmerged, bumps codec/columnar/index versions, and reports no release-mode performance numbers. A review comment says mapped numeric types fall back to per-value decoding. Hatrie has fixed-width in-memory `PackNumericColumns`, `ColumnarNumericColumn.Value`, and a decoded-block cache, but no persistent numeric fast-field reader or writer. Existing packed lookup/filter benchmarks do not measure cold open or blockwise codec size. FTS-012/056 and FTS-211 are different bit-unpack, string-block, and min/max owners. No FTS-218-specific implementation or failure was found. RPD-202's encoder/decoder controls failed stability and RPD-204's helper grew the stack, but those are separate wire paths and are not fast-field evidence. | Hold only as a possible private representation. Preserve exported Kind/Data and exact int64/float64 bits, NULL, bounds, and errors; require test-first parity and stable matched build, size, random-lookup, and range-read controls on correlated and adversarial data. Do not adopt the upstream format-version changes. |

| FTS-219 | No exact Product row; CH-U48 uses token postings but exposes no term-metadata lookup API. | Engine `CH-25` owns the in-memory token-to-row index, not a serialized `TermInfo` reader. | Backlog `CH-25` covers the same token-postings owner, with no ordinal-to-key round trip. | `T221` covers bitmap membership, not term metadata lookup. | No Redpanda term-dictionary owner. | Open Tantivy PR #3219 exposes `term_info_from_ord` to avoid turning a known ordinal back into a key and walking the FST again. Its PR body reports 358 wildcard bodies over 21,149 candidate ordinals at 21–25 ms through `get` versus 0.8–1.7 ms through direct lookup; these are Tantivy figures. Hatrie's `lookupTermIDsLocked` resolves keys once, and `TokenPostingsIndex` directly indexes its aligned `terms`, `postings`, and `termRefRows` arrays by term ID. `LowCardinalityStringColumn` and SQL `DictionaryColumn` also use direct code-to-array access. Hatrie has no Tantivy `TermInfo` object or serialized FST/SSTable term dictionary. No FTS-219-specific attempt or Hatrie timing exists; CH-051/C216 whole-column dictionary results and FTS-061's persistent block encoding are different mechanisms. | Represented by the existing direct term-ID-to-array path. No contract or production change is needed; do not add a second ordinal lookup candidate or conflate it with FTS-061 term-block packing or FTS-216 expression memoization. |

| FTS-220 | No exact Product row; CH-U48 owns token postings, not a flat read-only bitset. | Engine `CH-25` owns TokenPostingsIndex; `TR-026` owns BitmapIndex.Intersect as a separate membership-index path. | Backlog `CH-25` owns token postings; it has no general bitset-intersection API. | `T221` covers bitmap membership, not the combined FTS set-intersection caller. | RPD-205/208 handle packed wire values, not FTS read-only bitsets. | Open Tantivy PR #3376 replaces a read-only iterator chain with a dedicated word-skipping iterator and changes bitset intersection to a single-pass wordwise AND. Its PR reports 1.50x/1.60x faster dense/1%-sparse 1M-bit iteration and 2.97x/3.10x faster 1M/64K-bit intersection; these are upstream results. Hatrie's dense Roaring `appendValues` already uses word scans and trailing-zero iteration. `TokenPostingsIndex.MatchAllInto` chooses the smallest posting then applies `Contains` probes; no dense FTS AND benchmark exists. The separate TR-026 wordwise BitmapIndex prototype passed exact parity, but its unchanged-source A/A spreads (11.32%, 13.77%, 3.98%, 11.88%) failed the 5% gate before candidate timing; do not retry that schedule unchanged. | Split into two mechanisms: read-only word iteration is represented by dense Roaring traversal; dense posting intersection is held as a possible `MatchAllInto` path, pending focused test-first order/lifecycle parity and fresh stable same-source controls. No Hatrie candidate measurement exists. |
| FTS-221 | None: no stored-document search index or empty-payload checkpoint row. | None: the primary engine catalog has no per-document stored-field offset writer. | None: no matching stored-document format optimization. | None: no matching document-store checkpoint mechanism. | None: transport memory-credit lifetimes are a different owner. | Tantivy issue #3245 reports 4.02 `.store` bytes per no-STORED document and 471 MB at 117M docs. Open, non-draft PR #3393 omits empty-doc offsets and reports under 500 bytes for 10M empty docs, plus merge and mixed round-trip tests; it has no comparative latency result. Two unresolved reviews identify 5,000 one-document payload blocks plus 5,000 empty checkpoints for alternating stored/empty docs (versus 9 payload blocks), and 10,000 retained checkpoints (~28 KiB) after stacking 10,000 one-document segments. These are upstream findings. Hatrie has no persistent full-text document store; its tuple/column offset caches are in-memory. No exact local attempt or matched workload exists. | Excluded: no compatible current path or Hatrie workload; retain the FTS-221 disposition and do not add persistent document-store behavior. |
| FTS-222 | `M-U31` and `CH-U44` are flat aggregate owners; FTS-066 already covers the composite-aggregation overlap. | `CH-38` is bitmap aggregation/set operations, not a composite document collector. | `CH-38` is adjacent set aggregation, not type-level sorted document IDs. | `C223` transfers mergeable sketch states, not composite tuple pages. | None: no matching Redpanda aggregation or sorted-document API. | Open Tantivy PR #3394 corrects per-bucket repeated-document counts for multivalued composite keys and adds exported `SortedAndDistinctU32Ref`/`Vec` wrappers. The count correction changes `doc_count` and has no Hatrie composite collector; deduplicate it under FTS-066. Hatrie's token-posting match results use sorted unique Roaring rows, while `Into` APIs append to a caller-owned `[]uint32`; there is no equivalent invariant type. Three public callback signatures change in Tantivy, and the PR reports no comparative performance result. No exact Hatrie type-wrapper attempt exists. FTS-066's upstream collector trial reported 5.17% slower median and 844% more memory in one multivalue/deletion/sum-child case; it is separate evidence. Keep FTS-220's unstable TR-026 A/A schedule closed and unrelated. | Split and deduplicate: map composite per-bucket correction to FTS-066; exclude the new public sorted-distinct type because it changes signatures and has no measured Hatrie performance candidate. |
| FTS-223 | No exact Product Idea Gaps row; CH-U15 covers decimal arithmetic and filtering, not a fast-field value codec. | Engine CH-048 covers SQL predicate kernels, not persistent numeric-column encoding. | Backlog CH-32 covers fixed-width RowBinary decimal codecs, not `u128` fast fields. | No exact numeric fast-field run-codec row. | No Redpanda `u128` fast-field codec owner. | Open Tantivy PR #3391 adds a `u128` `LinearRuns` codec that stores contiguous `+1` value sequences as `(offset, count)` pairs. Its PR reports 600,000 synthetic values in 60 runs at about 1.5 MB/1,085 B serialized, 88.3/2.73 ms serialization, 1.32 ms/222 ns single lookup, and 128.5 ms/15.3 µs for 100 lookups (CompactSpace/LinearRuns); these are upstream only. Hatrie's packed numeric columns cover `int64`/`float64`, while SQLDecimal128 is used in RowBinary and arithmetic paths. There is no persistent `u128` fast-field owner or matched workload. FTS-218's fixed-block addressing and FTS-103's Roaring range snapshot are distinct. HCR1 encodes repeated equal values and has no current production caller. No FTS-223 attempt or local timing exists; the closed Roaring snapshot single-decode A/A concerns a different restore operation. | Exclude: no compatible current owner or matched workload. Do not add a persistent `u128` fast-field or reuse adjacent decimal, range-snapshot, or restore evidence. |
| FTS-224 | No exact Product Idea Gaps row; CH-U15 is signed scaled decimal arithmetic/filtering, not generic unsigned column support. | Engine CH-048 covers SQL predicate kernels, not U128 column typing or storage. | Backlog CH-32 covers Decimal128/256 RowBinary codecs, not a generic U128 column and fast-field API. | No exact unsigned-128 typed-column source row. | No Redpanda U128 column or query API owner. | Open Tantivy PR #3392 adds `ColumnType::U128`, `Type::U128`, `OwnedValue::U128`, term access, fast-field range queries, and aggregation support. It appends enum variants for postcard compatibility and uses decimal strings for U128 JSON. There is no `FieldType::U128` in this PR; the described schema consumer is follow-up #3395. The PR reports no comparative performance results; its lazy writer map is intended to avoid a 1 MiB arena allocation when no U128 column exists. Hatrie `SQLDecimal128` is signed and scaled, while `ColumnarNumericColumn` supports only int64/float64; it has no generic U128 type or current owner. FTS-223 is a codec, not type/API support. No FTS-224-specific attempt or local timing exists. | Exclude as new type/API functionality outside this behavior-preserving optimization scope; there is no current matching Hatrie owner or performance candidate. |
| FTS-225 | CH-U13 phrase tokens preserve ordered positions; CH-U48 ranks token postings, not tokenizer output. | CH-025 deduplicates set-style query terms, not same-position tokenizer emissions. | CH-25/CH-26 cover postings and phrase/proximity, with no n-gram tokenizer owner. | None: no matching n-gram token-filter row. | None: no Redpanda tokenizer owner. | Open Tantivy PR #3384 adds `RemoveDuplicatesFilter` for duplicate token texts at one position from `NgramTokenizer`; repeated words at different positions remain. Hatrie's `TextTokenPositions` assigns one sequential position per emitted token. `TextTokens` deduplicates set-style terms; the byte-trigram Bloom sidecar is for SQL `LIKE`, not tokenization. FTS-031 and FTS-083 are adjacent, different mechanisms. PR #3384 reports 45 tokenizer tests passing, two Windows mmap failures also seen on clean `main`, and no comparative performance data. No FTS-225-specific attempt or local timing exists. | Exclude as a new tokenizer-filter API without a compatible Hatrie owner or measured duplicate-emission cost. |

| FTS-226 | No exact Product Idea row; CH-U18 concerns sparse primary-key marks, not packed value-range normalization. | CH-002 is the direct numeric min/max segment-skip owner, not a bitpacked fast-field range transform. | CH-06 caches sparse marks; it does not normalize numeric fast-field bounds relative to a column minimum. | None: no matching bitpacked range-bound transform. | RPD-043 covers persisted Parquet page indexes, a different storage layer. | Open Tantivy PR #3385 fixes a false positive when a query range lies wholly below a bitpacked column minimum by checked-subtracting the upper bound. Hatrie stores direct numeric min/max sidecars and compares predicate values directly; admitted rows still pass through exact SQL matching. `TestSQLColumnarNumericFilterSkipsDisjointSegments` checks exact rows and skip/residual counts but is not this packed-range property test. No FTS-226-specific Hatrie attempt or matched timing was found. | Exclude the distinct encoding-side correctness rule because Hatrie has no matching transform or performance candidate. Keep its relationship to FTS-211 explicit; FTS-211 represents direct segment skipping, not upper-bound normalization. |
| FTS-227 | No Product Idea row; `CH-U48` scores ranked output but is not Boolean-intersection scorer storage. | `CH-25` owns `TokenPostingsIndex`, but it stores Roaring posting values rather than boxed scorer objects. | `CH-25` is the same posting-index owner; its query-local posting descriptors do not retain an empty scorer buffer. | None: no Boolean term-scorer storage mechanism. | None: no matching Redpanda FTS scorer owner. | Tantivy PR #3352 retains boxed `TermScorer`s through ordinary intersection construction to avoid retaining an oversized concrete-scorer vector for Block-WAND. Hatrie's `MatchAllInto` allocates a query-local slice of `RoaringBitmap` descriptors and checks each candidate with `Contains`; the existing 100,000-row `match_all` benchmark does not measure retained heap. No non-test in-repository constructor or MatchAll caller was found. FTS-002's smallest-posting seed, FTS-058's clause-construction ordering, and FTS-220's dense wordwise intersection are distinct. The CH-U13 scratch A/A schedule failed stability before candidate timing and is not retained-scorer evidence. No exact FTS-227 attempt or matched Hatrie measurement exists. | Exclude the direct memory-layout transfer: Hatrie has no scorer-buffer owner or matched caller. A local allocation candidate would need separate specification, parity, and stable same-source controls. |
| FTS-228 | No exact Product Idea row; CH-U17 is query-side membership encoding, not clustered posting storage. | TT-022 is the typed Roaring bitmap-index owner, not a run-container layout. | TR-58 optimizes sorted array membership and mutation, not container encoding. | T221 is the same opt-in BITSET membership index, not run storage. | RPD-205/207/208 optimize packed delta bits, not Roaring membership sets. | Open Lucene PR #17191 adds a per-65,536-document-block run representation, plus bulk DocIdStream construction and specialized complement-to-bitset materialization. Its description gives no comparative performance numbers. Hatrie uses `RoaringBitmap` in token postings, `BitmapIndex`, and SQL bitmaps; its public snapshot and visitor contracts expose array/bitset payloads only. Existing tests cover array/bitset transitions and range insertion; current benchmarks do not isolate clustered multiple runs. FTS-101/103/104/105/108 are related but distinct; the PR bulk builder maps to FTS-104/108, and complement materialization to FTS-105/109. No FTS-228 attempt or candidate timing exists. | Hold only a private container candidate after exact behavior/view parity and stable same-source clustered, fragmented, and random controls; no implementation timing yet. |
| FTS-229 | None: no Product Idea row describes a multi-valued sorted-set DocValues writer. | None: no persistent DocValues ordinal writer or segment-merge consumer. | None: no equivalent sorted-set ordinal adapter. | None: no matching Round 2 DocValues write path. | None: no Redpanda multi-valued DocValues writer/merge owner. | Open Lucene PR #17219 delegates `docValueCount()` and lazy `nextOrd()` instead of eagerly buffering per-document ordinals in the sorted-set DocValues adapter. It leaves the disk format unchanged and reports upstream CPU reductions for one multi-valued field's merge (23.6%), its flush (17.7%), and all 24 DocValues fields' merge (4.4%) on a 33.3M-document Wikipedia index. Hatrie has no persistent DocValues writer or index merge consumer; its tuple and column offsets are in-memory structures. FTS-221, FTS-223/224, and FTS-014 have distinct owners. No exact Hatrie attempt or timing exists. | Exclude: no compatible current owner or matched workload; keep persistence and query behavior unchanged. |
| FTS-230 | No exact Product row; `CH-U11`/`CH-U49` discuss skip-index selection, not query-wrapper recognition for a date-histogram points-index fast path. | `CH-002` and `CH-048` use numeric segment min/max for SQL predicate pruning, not point-index aggregation rewrites. | `CH-24` covers skip-index diagnostics and `CH-38` aggregate state; neither rewrites point queries. | `C210` exposes an exact `TypedTable.Histogram` snapshot, with no SQL executor caller. | None: no Redpanda point-index date-aggregation or query-rewrite owner. | OpenSearch PR #24161 unwraps `BoostQuery` so a date range inside `bool.filter` reaches an existing points-index date-histogram rewrite. It also skips that path for positive `min_score` and score-dependent subaggregations. Hatrie has no point index, SQL `date_histogram`, or compatible aggregation rewrite owner; its on-demand `TypedTable.Histogram` is separate. Upstream bool-filter gains do not measure Hatrie. No exact local attempt or candidate timing exists. | Exclude direct transfer because the compatible point-index/date-aggregation path is absent. FTS-054 doc-value interval skipping and FTS-069 bulk collection are related to histograms but use different mechanisms. The recorded range-histogram planner regression is also a different method. |
| FTS-231 | No exact Product row; CH-U16/CH-25 dictionary and token-posting owners do not add a batched ordinal-to-term-ID inverted-index writer. | Engine CH-25 owns token postings and term IDs, but `TokenPostingsIndex.Upsert` takes raw text rather than column dictionary ordinals. | Backlog CH-25 postings and CH-51 dictionary encoding are separate owners; neither defines dictionary-backed FTS ingestion. | Round 2 C216 covers dictionary layout selection, not inversion of DictionaryColumn ordinals into postings. | None: no Redpanda dictionary-column inverted-index batch writer. | Open Lucene PR #17140 adds a per-batch dictionary-ordinal-to-term-ID cache while indexing DOCS-only `addBatch` columns. Hatrie has no matching writer or caller. `MaterializedSource.BuildTextIndex` reads generic rows and has no non-test in-repository caller; current TT-024 build benchmarks do not measure ordinal reuse. FTS-216 caches expression outputs and FTS-219 uses direct term-ID arrays, distinct mechanisms. The Lucene issue's repeated-cardinality speedups and unique-value neutral/slower controls are upstream only. No exact Hatrie implementation attempt or candidate timing exists. | Exclude direct transfer because the compatible indexed-column writer is absent and adding one would change the API surface. Do not infer a Hatrie gain from the upstream JMH report. |
| FTS-232 | CH-U13 owns exact contiguous phrases and CH-U48 owns ranked term postings; neither expands regex phrase terms into a sparse bucket bitset. | CH-25 token postings, CH-26 phrase matching, and TT-024 positional postings are exact-token paths; no regex-phrase loaded-postings bitset owner. | CH-25/26 describe exact postings and phrase matching, not regex-expanded phrase queries. | None: no matching regex-phrase postings/bitset mechanism. | None: no Redpanda regex-phrase postings owner. | Tantivy PR #3190 reuses already-loaded doc IDs when filling a bitset for sparse terms in `RegexPhraseWeight`; its description reports correctness tests but no quantified benchmark. Hatrie's `MatchPhraseInto` selects a rarest exact bigram bitmap, then verifies stored token sequences. SQL regex filters operate on values, not regex-expanded postings. FTS-149 is write-side pair-posting deduplication; FTS-147/148 are distinct union methods. No exact local attempt or candidate timing exists. | Exclude direct transfer because Hatrie has no matching regex-phrase query owner or caller. Do not infer a Hatrie gain from the upstream description. |
| FTS-233 | No exact Product Idea Gaps row for corrupted-length decode allocation; the existing codec rows cover other formats. | No exact generic deserialization-preallocation row; typed snapshot and storage validation are separate owners. | TR-58 covers Roaring snapshot decode and remains held for matched controls; it does not cover generic length prefixes. | No exact Round 2 row for malformed VInt preallocation; T228's versioned tuple format contract is adjacent. | RPD-147/148 cover varint width and group decoding, not corrupt-length allocation or checked SSTable offsets. | Tantivy PR #3378 adds capped `Vec`/`String`/`Cow` initial capacity, truncation errors, and checked VInt/offset decoding, with no comparative performance result. Hatrie's `binaryFieldReader` rejects truncated/overflowing Go Uvarints and bounds reads to remaining bytes; `snapshotValueBinaryInitialCapacity` bounds and caps collection reservation, and TJF1 validates configured limits before allocation. The focused impossible-count test passed four checks. The upstream 32-bit test concern was fixed; no exact Hatrie attempt or performance timing exists. | Represented by the current decoder safeguards. Do not add generic decoding behavior or change malformed-input error precedence without a distinct bug and compatibility tests. |
| FTS-234 | No exact Product Idea row; C216 is whole-column layout selection, not per-segment codec mixing. | `CH-U16`/CH-051 cover whole-column dictionary storage; neither selects segment-local codecs. | CH-51 covers low-cardinality dictionary encoding for a whole column; no per-segment codec selector. | C216 selects whole-column layout from lookup shape and cardinality; it is adjacent, not the same representation. | None: no Redpanda string-column segment codec owner. | Open Tantivy issue #3375 proposes per-segment plain/dictionary choice, while draft ParadeDB PR #8171 reports UUID-oriented upstream ratios with severe query regressions for some plain segments. Hatrie's `DictionaryColumn` has one global dictionary and row codes; `DictionaryCodeSets` are per-segment masks over that dictionary. C216 and CH-051 supply adverse adjacent whole-column measurements, not this candidate's result. | Hold pending exact mixed-segment parity, stable same-source controls, representative read/build workloads, and a bounded-memory rule. Do not copy threshold 12 or infer local performance from upstream numbers. |
| FTS-235 | No exact Product Idea Gaps row; this PR fixes accumulated sloppy-phrase matching semantics. | Engine CH-025/CH-026 own exact phrase and positional SQL checks, without a scored/unscored phrase-scorer split. | Backlog CH-25/CH-26 map the same token/phrase owners; no accumulated-slop scorer. | FTS-020 covers exact two-token phrase postings, not total-window slop semantics. | None: no Redpanda sloppy-phrase scorer or delete-query path. | Open Tantivy PR #3215 aligns scored and unscored 3+-term sloppy PhraseQuery membership after the unscored path could ignore carried slop. Hatrie's `CONTAINS_PHRASE` is contiguous exact match and `CONTAINS_PROXIMITY` bounds gaps between adjacent tokens; there is no accumulated slop or scored/unscored split. The PR's review iterations reported large isolated slowdowns; the latest long-phrase review thread remains unresolved although the author reports a fix. Those figures are upstream and no final comparative benchmark is supplied. No exact Hatrie attempt or candidate timing exists. | Exclude: adopting the total-slop matching and scoring path would add query semantics and behavior; no behavior-preserving optimization candidate is established. |
| FTS-236 | No exact Product Idea Gaps row for an index-writer delete opstamp. | No exact Engine row for per-segment delete advancement during index merge. | No exact Backlog row for a Tantivy writer opstamp. | None: no matching search-index segment delete sequence. | None: no matching Redpanda index-writer opstamp owner. | Open, non-draft Tantivy PR #3383 fixes reuse of the last committed opstamp after reopening `IndexWriter`, which could let a concurrent merge skip a new delete. Hatrie's `CommandJournal` scans the maximum persisted sequence at open and starts its next append at max+1; its tests cover loaded high-water and max-sequence exhaustion. The local journal has no segment delete opstamp or concurrent search-index merge. The upstream regression test is reported, but full Cargo tests could not run because the package cache was locked and `alloca` was unavailable offline. No comparative performance result or exact Hatrie attempt exists. | Represent the general non-reuse invariant through the existing command-journal high-water sequence; do not add a Tantivy segment-delete or merge mechanism. |
| FTS-237 | No exact Product Idea Gaps row for a typed fast-field empty-array marker. | No exact Engine row for typed FTS fast fields; CH-037 owns SQL ARRAY JOIN execution, not stored presence bits. | No exact Backlog row; CH-37 is an aggregate-state row with an unrelated ID collision. | None: no typed fast-field presence or `ExistsQuery` owner. | None: no Redpanda typed search fast-field owner. | Open, non-draft Tantivy PR #3371 distinguishes empty arrays from NULL in typed fast fields. Hatrie has no corresponding FTS column index; its LEFT ARRAY JOIN preserves SQL behavior by returning NULL for both nil and empty arrays, covered in row and columnar tests. Tantivy reports `ExistsQuery` regressions up to about 2x. Unresolved upstream review findings identify an old-reader panic unless the encoding is versioned, numeric precision loss after deleted-only values, and a JSON-parser path that still drops empty arrays. | Exclude: there is no compatible Hatrie fast-field owner, and adopting the distinction would change query behavior. Do not infer a performance gain from the upstream representation. |
| FTS-238 | No exact Product Idea Gaps row for adopting an orphan segment-delete file after replay. | No exact Engine row for a segment/opstamp delete-file recovery path. | No exact Backlog row for an FTS writer's orphan delete-file adoption. | None: no search-index segment delete-file or commit-opstamp owner. | None: no Redpanda segment-delete writer with the same deterministic collision path. | Open, non-draft Tantivy PR #3367 recovers an orphan `.del` left between delete-file writing and `meta.json` publication by adopting only a committed-live or exact footer-validated match and never unlinking collisions. Hatrie's Pebble generation save already stages rows and commits a synced active pointer; reopen cleans unactivated generations, with focused crash-boundary tests. This is adjacent recovery, not the same segment-delete path, and the repository has no non-test `OpenPebbleStore` caller. The author reports four local delete-file tests but no full Cargo run or comparative performance result; the latest review still requires syncing an adopted file before metadata publication. | Exclude: this is correctness/recovery work without a measured speedup or a matching Hatrie FTS owner. Keep the unresolved durability finding visible; do not infer performance from the existing Pebble generation tests. |
| FTS-239 | No exact Product Idea Gaps row for overlapping user-specified range aggregation buckets. | `CH-048` prunes disjoint numeric predicate segments but does not assign rows into overlapping aggregation buckets; `MZ-026` is flat dictionary `GROUP BY`. | No exact Backlog row for per-document overlapping range-bucket collection. | `C210` exposes an equal-width `TypedTable.Histogram` snapshot and `C236` reports pruning decisions; neither is a query aggregation collector. | None: no Redpanda range-bucket aggregation collector or matching interval ownership. | Open, non-draft Tantivy PR #3397 uses prefix maxima of range ends to skip expired ranges while assigning each document once to each matching bucket, including child aggregations. Hatrie's `TypedTable.Histogram` creates equal-width numeric snapshots and has no non-test caller; `BucketTimeSeries` emits contiguous fixed-duration buckets. FTS-054, FTS-069, FTS-230, and FTS-015 are adjacent but distinct. Tantivy reports correctness tests but no comparative timing. The old Hatrie histogram-guided SQL planner failed its selective-range and `BETWEEN`-control gates; that planner is not this collector and remains rolled back. No exact local attempt or candidate timing exists. | Exclude: this requires adding overlapping range-aggregation behavior, with no compatible Hatrie owner or source-backed speedup. Keep the old planner failure closed; do not retry it as this mechanism. |
| FTS-240 | No exact Product row for a static term-membership filter ahead of an immutable segment dictionary. | CH-25 owns a mutable token-to-Roaring-postings index, not a persisted term dictionary or postings-format writer. | No exact Backlog row for a static Fuse filter in an immutable FTS term dictionary. | No exact Round 2 row for a static Fuse filter in a postings format. | No Redpanda immutable FTS segment term-dictionary owner. | Open Lucene PR #16843 adds Binary Fuse 8/16 membership filters to a new postings format. The PR reports about 2.5x faster absent lookups and about 1.8x slower construction on its microbenchmark; its build arms use different hashing code, so construction is not a matched comparison. Hatrie's `TokenPostingsIndex` supports Upsert/Delete and checks an in-memory `termIDs` map; current token Bloom, SQL JSON path, spill/runtime, and persistent-store filters are different owners. No exact Hatrie attempt or comparable timing exists. CP2940's fused-FNV Bloom A/A failed its stability gate in five of six cells before candidate timing; it is a distinct hash-combination experiment, not Binary Fuse evidence. | Exclude: no immutable segment dictionary owner or matched workload exists, and adding a new postings format would expand Hatrie's API/storage surface. Keep the CP2940 schedule closed and do not infer local performance from Lucene. |
| FTS-241 | No exact Product row for reducing Lucene facet partitions by segment. | No exact Engine row for merging per-leaf facet document sets and score arrays; current SQL group-state reduction is a different representation. | No exact Backlog row for Lucene-style facet collector reduction. | No exact Round 2 row for segment-local FacetsCollector reduction. | No Redpanda facet collector or segment-local document-set owner. | Open Lucene PR #17127 groups `MatchingDocs` partitions by `LeafReaderContext` and builds one document-ID set/score array per leaf. Its 5-partition benchmark reports unscored reduction 89.4 µs/2.0 MB to 47.9 µs/502.5 kB and scored reduction 3,505 µs/48.6 MB to 1,144 µs/16.7 MB; its 2-partition unscored time is unchanged and allocation is slightly higher. Hatrie's `executeSQLColumnarVectorGroupAggregateBatch` and `executeSQLColumnarDictionaryGroupStates` merge worker-local aggregate values by key, not facet document sets. `MergeSQLPartialAggregateState` has no production caller. FTS-069 is per-row bulk collection and uses distinct closed CH-042 controls. No exact local attempt or matched timing exists. | Exclude: Hatrie has no matching facet collector or repeated per-leaf document-set builder, and the Lucene benchmark does not measure Hatrie's aggregate-state merge. |
| FTS-242 | No exact Product row for skipping long runs excluded by a Boolean MUST_NOT scorer. | No exact Engine row for `ReqExclBulkScorer` run-end skipping. | No exact Backlog row for score-window skipping across long prohibited DocId runs. | No exact Round 2 row for two-phase prohibited-run scoring. | No Redpanda required/excluded document scorer or segment-window owner. | Open Lucene PR #17150 skips a prohibited run when `docIDRunEnd()` covers at least one 4,096-doc score window, including two-phase runs. Lucene reports 12,590 ± 788 to 31,972 ± 1,187 ops/s at 65,536-doc intervals, 9,231 ± 591 to 9,121 ± 512 at interval 128, and dense cases within 1%. Hatrie's `MatchRankedInto` unions positive-term postings and has no negative-clause scoring path. FTS-001 score-bound pruning and FTS-004 positive range seeking are adjacent but distinct. No exact attempt or local timing exists. | Exclude: there is no Hatrie `MUST_NOT` scorer or matched long-run workload, and adopting it would add query behavior. |
| FTS-243 | No exact Product row for switching a dense unfiltered vector threshold query from HNSW to a segment scan. | No matching Engine adaptive ANN/scan query owner. | No matching Backlog mechanism for sampling vector match density. | No exact Round 2 row for ANN-to-exact scanning by estimated vector match fraction. | No Redpanda vector-similarity query owner. | Open Lucene PR #17210 samples 128 vectors per segment and switches unfiltered threshold queries to exact scanning at an estimated 5% match fraction. On its synthetic 200K-vector benchmark, latency changes 32.0 to 7.69 ms at 20% matches and 58.5 to 8.42 ms at 50%; at 0.01% it changes 0.024 to 0.028 ms. Recall rises at dense thresholds. Hatrie's `VectorIndex.Search` already exhaustively scores all admitted entries and exposes no ANN graph or threshold query. FTS-184 exact filtered-vector scoring and FTS-185/186 result-completeness constraints are adjacent, not this strategy. | Exclude: Hatrie already uses the exact scan and has no graph path for the sample to bypass; changing to approximate retrieval or adding a threshold query changes behavior. |
| FTS-244 | CH-U44 covers aggregate functions and CH-U16 dictionary representation, not query-local typed block results or block-scoped missing counts. | MZ-026 owns columnar grouping and CH-042 is an adjacent SQL execution path; neither replaces per-row access with a typed block-result API. | CH-38 covers bitmap aggregation/set operations, not field-block reads in aggregation. | C216 covers column-layout selection and C223 mergeable aggregate states; neither owns a borrowed block accessor or per-block missing-value reduction. | None: no matching Redpanda query-column accessor. | CP5217 refreshes FTS-244 from open, non-draft Tantivy #3402 at head `b425012048f577b4bef60ec9c70182c242e6011c`, which returns typed full/optional/multivalued blocks and `LoadedValues`; missing-value aggregation is reduced per block. Its updated 364-case upstream benchmark reports -4.6% overall but confirms +8% full extended-stats and +4% full terms-with-histogram medians. Hatrie still has stateless per-row `ColumnarBatch.Value`; FTS-253's whole-column metadata path is distinct. FTS-014/036/069/222 remain adjacent but different. | Hold pending a profiled Hatrie caller, exact NULL/count/aggregate parity, and stable matched local controls. Upstream signature and `value_count` behavior changes violate Hatrie's compatibility constraint; no exact local attempt or matched timing exists. |
| FTS-245 | No exact Product row: CH-U48 is ranked FTS, and CH-U15 is signed Decimal128, not generated UniqueId direct lookup. | CH-048 covers typed predicate kernels, not a UniqueId field's fast-field TermQuery/TermSetQuery. | CH-32 covers decimal RowBinary codecs, not generated unique document IDs or no-inverted-index lookup. | No exact generic UniqueId fast-field query row. | No matching Redpanda UniqueId field or direct query owner. | Tantivy #3400 resolves generated UniqueId terms and sets directly through `.fast` values, avoiding `.term`/`.idx`; its full library tests pass, but it reports no comparative benchmark. It is stacked on #3399's generated UniqueId storage. Hatrie has SQL UUID string values but no generated unique-ID field or fast-field term path. FTS-057, FTS-223, and FTS-224 cover adjacent generated IDs/U128 dependencies, not this direct lookup method. No local attempt or timing exists. | Exclude the new field, uniqueness guarantee, and query behavior under the no-contract-change scope. This direct lookup is distinct from U128 storage and generated ranking ties. |
| FTS-246 | `CH-U15` writes packed predicate results to bitmap words and `CH-048` owns typed numeric predicates; neither scans a compressed fast-field range into row IDs. | `CH-048` has direct typed numeric predicate kernels, but no bitpacked fast-field range-ID iterator. | No exact row: MZ-026 dictionary codes feed grouping and are not numeric fast-field row-ID selection. | No exact row: C216 selects column layouts but does not decode an indexed numeric range into matching document IDs. | RPD-204 writes packed values and RPD-205 decodes a whole uint64 block; neither owns a high-level fast-field range scan. | Tantivy #3303's `get_ids_for_value_range` has a full-domain early-out and decodes wide values in 128-element chunks. Hatrie has fixed-width numeric columns, per-row exact predicates, and segment min/max pruning, but no compressed fast-field range-to-ID reader. FTS-012 tracks the lower-level `get_range` decoder; FTS-211 tracks direct segment min/max pruning. Related RPD-204/205 frame and timing gates are recorded separately. No exact local attempt or matched Hatrie timing exists. | Exclude direct transfer because a compatible compressed fast-field range-ID owner is absent; preserve the existing SQL numeric and row-selection behavior. |
| FTS-247 | CH-U44 covers aggregate functions, not per-parent terms result selection; CH-U16 covers dictionary representation, not nested bucket sizing. | No exact Engine row for per-parent terms-selection arrays; current columnar group paths create state only for matched keys. | MZ-026's code-keyed group path is related, but it is flat grouping rather than nested parent-bucket selection. No exact Backlog owner was found. | C223 covers mergeable aggregate states, not parent-bucket result arrays. | No Redpanda nested terms aggregator or per-parent result-selection owner was found. | OpenSearch PR #23768 adds `bucketsInOrd` and sizes per-parent selection/quick-select structures by collected child buckets when `min_doc_count > 0`; its reproduction reports identical response hashes and 4,800 MB of outside-TLAB allocations before versus zero events after for 1,000 parents and 50 terms each. Hatrie's columnar SQL group-state maps add state on the first matched key and do not allocate a global-ordinal array per parent. The MZ-026 benchmark (20,000 rows/64 values; 4.54 ms to 2.57 ms) is existing code-keyed flat grouping, not this candidate. No exact local attempt or matched timing exists. | Exclude: Hatrie lacks the nested per-parent terms selection structure. Preserve current SQL grouping and output behavior; do not infer the OpenSearch allocation result as a Hatrie gain. |
| FTS-248 | CH-U15's packed predicate words are result masks, not an AVX-512 range-to-ID compactor. | CH-048 has numeric predicate kernels; C015's AVX2 helper handles signed int64 equality/inequality and writes reusable masks, not the source's inclusive u32 range/compaction operation. | No exact Backlog owner for an AVX-512 filter-vector backend. | No exact Round 2 SIMD filter-vector owner. | RPD-204/205 cover packed codec writes and whole-block decode, not runtime-dispatched predicate filtering. | Tantivy PR #3403 adds a runtime AVX-512F/POPCNT `filter_vec_in_place` path for inclusive u32 ranges, compacting matching IDs. It reports 17.5–19.7% end-to-end and 2.06–2.43x isolated gains versus AVX2 on a Ryzen 9 7950X3D. Hatrie's C015 SIMD owner is signed int64 equality/inequality to a reusable bitmask; its 5950X baseline is 39.0–42.0 µs/op versus 92.6–103.7 µs/op portable at zero allocations. Current host has no AVX-512 and the helper has no in-repo production caller. No exact local attempt or comparable AVX-512 timing exists. | Hold: require exact output-mask parity and matched same-workload timing on AVX-512 hardware before implementation; upstream u32 compaction numbers do not establish an Hatrie gain. Preserve current predicate results and API. |
| FTS-249 | No exact Product owner; CH-U24–U26 resource limits and CH-U39 scheduling do not carry rewrite-parent context. | No matching Engine query-rewrite task or nested-search permit owner exists. | CH-03/CH-19 resource guards and CH-029 query quotas are separate admission policies. | C231's per-class concurrency and memory budgets are adjacent, opt-in; no caller wires them to a nested rewrite/parent-context path. | RPD-014/031 concern background compaction concurrency/memory, not nested search rewrite admission. | OpenSearch #24147 propagates the counted local parent search task through rewrite callbacks and suppresses a second throttle charge only for a same-group, same-principal nested request. Its integration test reports preserving rejection of an independent search, but it provides no comparative performance result. Hatrie has only the separate opt-in C231 admission APIs and no query rewrite callback or task-parent context. Existing C231 memory admission measured 2.35x basic-admission latency with 2x bytes and allocations on a 64-byte request; this is adjacent evidence, not a #24147 measurement. Automated review noted a `getLocalTask`/`getTask` test mismatch and possible async context propagation; the maintainer replied on context restoration. No exact local attempt or timing exists. | Exclude: this changes nested-search admission behavior, and Hatrie has no same-owner path. Preserve current query and admission semantics. |
| FTS-250 | No exact Product row for Lucene live-document rank-to-DocMap translation; CH-U15's packed predicate-result words are query masks, not merge document maps. | No exact Engine row; MZ-032's remap sidecar translates late-data frontiers, not document ordinals. | No exact Backlog owner for the Lucene segment-merge DocMap representation. | C245's persistent TTL deletion bitmap is adjacent storage reuse, but it reads deletion masks and key columns rather than remapping merge document IDs. | RPD-031's per-shard compaction index/key-map memory budget is adjacent capacity control; Hatrie has no matching persistent segment index writer. | Lucene #17215 replaces per-document merge DocMap values with live-document rank counts, skips maps for contiguous deletion runs, and falls back for unsupported bitsets. Upstream reports 8.9–18.2% lower merge CPU and 86.0–91.8% lower DocMap heap on a 33M-document, 27-segment Wikipedia index across 1–99% deletions; the initial no-deletion result regressed CPU by 7.3%. Hatrie's `CompactMemory` already maps reusable-slot bitmaps into dense backing positions, but its unit is in-memory backing slots rather than segment document ordinals. The same-owner known-live-remap A/A failed stability in five of six cells in 2026-11; no rank-remap candidate attempt or timing exists. | Hold for a materially different stable control method or controlled runtime and exact parity; do not replay the closed known-live-remap schedule unchanged. Preserve memory-compaction results, errors, and behavior. |
| FTS-251 | CH-U26 reports caller-supplied per-query/operator memory figures, and CH-U24 bounds logical typed-table resident data; neither tracks dynamically interned text terms inside aggregation sources. | No exact Engine row: C227 bounds decoded spill-merge memory and C231 queues caller-supplied reservations, not source-owned dictionary growth. | CH-51 owns whole-column low-cardinality dictionaries, not per-request computed aggregation dictionaries. | C227's external group-merge budget is a separate post-spill frontier bound. | RPD-031 bounds a persistent compaction index/key map, not computed-text aggregation state. | Tantivy #3205 accounts for computed-source term dictionary capacities and per-block growth under existing aggregation limits. Hatrie's grouped SQL consumes existing dictionary codes; it has no matching computed-text term source or per-source memory ledger. The PR's 2,000-term/1,024-byte regression expects `MemoryExceeded`; it reports no comparative performance measurement. FTS-038 nested parent-bucket accounting and FTS-035 nested cardinality are adjacent but distinct. No exact Hatrie attempt or matched timing exists. | Exclude direct transfer from this behavior-preserving performance goal because it adds limit enforcement/error behavior and has no matching Hatrie owner. Do not infer a performance gain from the correctness-only regression. |
| FTS-252 | CH-U15 decimal kernels and Backlog CH-32 fixed-width decimal RowBinary codecs are typed numeric work with different owners and representations; neither supplies a u64 fast-field writer. | CH-048 owns numeric predicate kernels, not serialized column encoding or merge. | No exact Backlog owner for block-wise u64 fast-field codec fitting and columnar merge. | C247's numeric stream codec is adjacent but encodes a different persistent stream contract. | RPD-204 packs values and RPD-205 decodes full blocks in a wire codec; neither owns Tantivy's multi-pass u64 column statistics, codec fitting, and merge writer. | Tantivy #3331 batches u64 column statistics, codec fitting, bitpacking, and stacked/shuffled column merges. Hatrie's `PackNumericColumns` has one validation pass and one scalar fixed-width in-memory conversion pass, not that serializer/merge pipeline. Upstream microbenchmarks report 2.4–5.4x faster serialization/merges, but only 3% on fast-field-only index builds and noise elsewhere; no matched Hatrie timing exists. | Exclude direct transfer because Hatrie has no matching codec writer or columnar merge owner. Any separate batch-conversion candidate must pass its own parity and benchmark gates; preserve current packed bytes, null bitmap, and SQL results. |
| FTS-253 | FTS-211 covers the same numeric segment metadata for predicate pruning, not whole-column aggregate evaluation; FTS-054's histogram bucket counting is also a different consumer. | Engine CH-002 uses segment min/max to skip predicate ranges; the aggregate consumer is the existing SQL fast path. | CH-06's sparse-mark caching is a different metadata owner and consumer. | C209 caches a separate typed-table statistics snapshot; its API is adjacent, not the SQL aggregate route. | RPD-043 Parquet page indexes can carry file/page bounds, but Hatrie has no matching remote columnar reader or file-level aggregate path. | Tantivy #3077 proposes using whole-column min/max/count metadata to avoid an aggregate scan, but its draft has no comparative timings and review flags NaN correctness and duplicate scorer construction. Hatrie's `executeSQLColumnarNumericAggregate` already uses complete segment metadata for unfiltered `COUNT(*)`, `MIN`, and `MAX`; `sqlColumnarMetadataAggregates` limits this to the supported exact shape. The five-sample 100,000-row MIN/MAX benchmark measured medians of 4,133,465 ns/op for row scanning and 11,477 ns/op for metadata, with 23 allocs/op each; timing spreads exceeded 5%, so this is descriptive, not a stable acceptance result. Existing parity tests cover NULLs, invalid/non-finite metadata fallback, filters, and empty/limit behavior. | Represented by current Hatrie SQL aggregate metadata execution. Do not duplicate the method or accept the unstable benchmark as a fresh candidate gate; retain exact fallback behavior for unsupported and ambiguous metadata. |
| FTS-254 | No exact Product Idea Gap owner for Lucene's per-enum postings buffers. | No exact Engine owner: Hatrie stores token postings as Roaring bitmaps, not codec-backed posting blocks. | No exact Backlog owner for a Lucene `BlockPostingsEnum` buffer lifecycle. | CH-U13 and CH-U48 cover token-posting union and ranking, but not lazy per-enum bitset/frequency storage. | No matching Redpanda segment-postings or keyword-sort collector. | Lucene #17024 lazily creates the block-postings `FixedBitSet` and shares an immutable all-ones frequency array for no-frequency reads. Its JMH results show lower latency and allocations for keyword sorting and multi-term disjunctions, with a small dense single-term regression. Hatrie's in-memory `TokenPostingsIndex` has no corresponding block enum or frequency buffer. The sole non-test in-repository constructor call is inside `NewTokenPostingsIndexWithPhrases`; no higher-level application call site, exact local attempt, or matched Hatrie measurement was found. | Exclude direct transfer; the storage and allocation owner is absent. FTS-039 and FTS-214 are adjacent but distinct, and the closed FTS-039 control is not a result for this mechanism. |
| FTS-255 | No exact Product Idea Gap owner; SQL predicate-selection caching is adjacent but stores row positions. | No exact Engine owner for Meilisearch's query-local serialized-value cache. | No exact Backlog owner for deferred materialization of a cached bitmap value. | C242 concerns parallel selective restore work, not lazy per-value decode; no exact Round 2 owner. | No exact Redpanda query-cache owner. | Meilisearch #6807 keeps query-cache entries as bytes until an operation needs a materialized bitmap, and uses encoded cardinality when possible. Hatrie has a different local path: snapshot and LevelDB restore materialize each Roaring value through `applySnapshotEntryLocked` and `newRoaringBitmapDataFromSnapshot`. FTS-030/CH-013/C207 caches versioned predicate row positions, not serialized values; FTS-254 is per-postings-enum buffer allocation. The current PR page/API refresh failed, and its linked benchmark report was inaccessible. | Hold a separate cold-restore adaptation until a representative use-rate/cost profile and a parity-preserving load-time validation design exist. No exact local attempt or Hatrie measurement exists. |
| FTS-256 | No exact Product Idea Gap owner; CH-U16 dictionary encoding is adjacent but does not stream multi-valued sorted ordinals to a writer. | MZ-026 covers in-memory dictionary arrangement/grouping, not a persistent DocValues write or merge path. | No exact Backlog owner for multi-valued sorted-set ordinal writing. | C216 covers whole-column layout selection and C223 mergeable aggregate states; neither owns a persisted ordinal stream. | RPD-204/205 pack and decode numeric wire payloads, not Lucene-style sorted-set values during flush/merge. | Lucene #17219 streams ordinals on demand from `SortedSetDocValues`, avoiding an intermediate array and merge-time global-ordinal mapping. Its four-interleaved-round JDK 25 results report -23.6% merge CPU for `Date.sortedset`, -17.7% flush CPU, and -4.4% across all 24 DocValues fields. Hatrie has no matching persistent multi-valued writer; `MergeColumnarParts` is row-shaped and test-only. FTS-252's numeric codec writer and FTS-244's query-time block accessor are distinct. | Exclude direct transfer because no matching production owner or local measured workload exists. No exact Hatrie attempt or matched timing exists; retain list cardinality, NULLs, dictionary order, and disk compatibility if a corresponding writer is introduced. |
| FTS-257 | No exact Product Idea Gap owner; CH-U48 is an opt-in ranked postings API, not persistent vocabulary rebuilding. | TT-024 maintains opt-in SQL text prefix/phrase postings, not a word FST rebuild lifecycle. | CH-26 adds phrase/proximity behavior over text postings, not unchanged-vocabulary FST maintenance. | No exact Round 2 word-dictionary rebuild owner was found. | No exact Redpanda word-FST or full-text indexer owner was found. | Meilisearch #6770 skips word-FST rebuilds for an empty vocabulary delta while still updating prefix document IDs. Hatrie's row-local `TokenPostingsIndex.Upsert` returns early for an identical normalized row; no persistent word FST or higher-level non-test caller exists. FTS-019 and FTS-021 are adjacent token-posting and prefix-search owners. The PR reports two tests but no comparative performance or test-run result. | Exclude direct transfer: the whole-index rebuild owner is absent, and no current Hatrie caller or matched workload exists. No exact local attempt or measurement exists. |
| FTS-258 | FTS-018 has terms-bucket storage/top-k ideas but no Hatrie term-facet owner; FTS-033 prunes nested buckets by sub-aggregation, not equal-key tie order. CH-U46's ASOF duplicate-key rules are temporal-join semantics, not terms buckets. | MZ-026 owns flat dictionary-key SQL grouping; it has no shard/segment terms top-k collector or bucket-key tie-break. | No exact owner for distributed terms-aggregation tie ordering. | No exact owner; C223 mergeable aggregate states do not define truncated terms-bucket ordering. | No matching Redpanda terms-facet aggregation or distributed bucket-pruning path. | Tantivy #3292 orders equal-count/equal-metric terms buckets by ascending key before pruning, preventing shard merge order from changing the selected results. It adds regression tests but reports no comparative performance result. Hatrie has flat SQL grouping and row-set postings, with no matching terms-facet or nested bucket collector. FTS-066/222 cover composite-aggregation collection and duplicate-document handling, not this tie-break. | Exclude because the rule changes observable tie ordering and no compatible Hatrie owner or benchmark exists. No exact local attempt or matched timing exists. |
| FTS-259 | CH-U48 retains scored hits rather than ordered partition heads. | No matching two-partition merge. | TR-28 authenticates resume tokens independently of merge storage. | C222 retains aggregate top-K values. | No equivalent SQL merge. | executeSQLPartitionedKeysetPage uses heap.Push and heap.Pop for two partitions. Six public pagination tests passed. CROSS_PARTITION_PAGINATION.md measured 16 partitions. FTS-148 stopped in controls at CP4355 and would collapse equal document IDs. SQL must emit both rows in partition order. | Distinct from FTS-043 pagination and FTS-205 ranked insertion. CP4898 measured all 12 primary cases. CP4899 passed cursor and allocation checks. CP4900 closed the initial byte profile after a 48-byte primary variation. CP4901 steady profiles and CP4902 concurrent checks passed. CP4903 timing awaits FTS-205 and a quiet host. |
| FTS-260 | No matching edit-distance row. | No suggestion matrix owner. | No prefix trimming in diagnostics. | No matching diagnostic optimizer. | No command-distance prefix reduction. | hatCache.CompileSQL → parseCall → expected → nearestSQLName → sqlEditDistance. CP4910 verified public command errors, spans and ties. The matrix work estimate is not timing. CP4911 rejected repeated prefix slicing (+32 B stack) despite exact parity. | Distinct from FTS-081 in hatSql and FTS-087 CALL field preparation. CP4617 and CP4619 stack regressions stay closed. Require all hatCache callers to retain exact results. |
| FTS-261 | No exact Product Idea Gap row; CH-U48 owns exact token-to-row search, not fuzzy or regex matched-term enumeration. | No SQL term-expansion sink; `REGEXP` evaluates row values. | No matching maintained term dictionary query API. | No exact source mechanism for returning matched automaton terms. | None: no Redpanda FTS query-term expansion owner. | Open, non-draft Tantivy #3212 adds an opt-in `MatchedTermsSink` that collects matched automaton term bytes during the dictionary scan, buffers per segment, then merges into a shared deduplicating set. The PR reports query tests with and without `quickwit` but no comparative benchmark. Hatrie's `TokenPostingsIndex` resolves exact normalized tokens to row postings and exposes row results; no non-test caller of the API was found. `hatSql.REGEXP` evaluates values without an FTS term dictionary. FTS-016's delegated SSTable automaton scan, FTS-058's scorer-build ordering, and FTS-232's regex-phrase posting reuse are different stages. No exact local attempt or timing exists. | Exclude direct transfer: no current caller needs matched expansions, and the opt-in public term-result API changes contract scope. Do not infer a Hatrie speedup from the upstream description. Reconsider only if an existing fuzzy/regex expansion caller proves a second dictionary walk, with exact byte/path/dedup/order parity and stable same-path controls. |
| FTS-262 | No regex-phrase expansion owner; CH-U13 is exact phrase matching. | CH-051 compiles literal SQL regex but evaluates values, not dictionary terms. | CH-26 and TT-024 are exact phrase/proximity posting paths with no regex expansion budget. | No regex-phrase expansion owner. | None: no Redpanda regex-phrase dictionary scan. | Open, non-draft Tantivy PR #3189 at head `fa68a90249c86ed272ff48961aae573ad9e672be` changes `RegexPhraseWeight` to stream `TermInfo` matches and stop at the first phrase-wide count above `max_expansions`. Upstream describes the failure path as proportional to the limit; tests check cap+1, cross-position counts, and reduced matcher visits, but no latency or allocation benchmark is reported. The error kind/message format is unchanged, while the embedded count now stops at first excess. Hatrie exact phrase postings and SQL value regex have no such owner. FTS-232 reuses loaded sparse postings and is a different stage. No exact Hatrie attempt or matched timing exists. | Exclude direct transfer: a regex-phrase query or expansion-limit API would introduce public behavior, and no current owner or caller exists. FTS-147/148/149 are not retries of this failure-path scan. |
| FTS-263 | None: no Product Idea describes compound-word token splitting. | None: no Engine row owns a compound-token filter. | None: no backlog row matches compound-part token-stream reuse. | None: no Round 2 row describes compound-word tokenization. | None: no Redpanda compound-token FTS pipeline. | Open, non-draft Tantivy PR #3273 reuses one mutable `Token` and text buffer while yielding the parts of a `SplitCompoundWords` token. Its author reports 44.7 to 38.5 microseconds (-13.9%) for 800 words over 12 interleaved Criterion rounds on Apple M5/rustc 1.98.0; unchanged `RemoveLongFilter` was 12% slower. One million random texts reportedly had identical old/new token output. Current-head Unit tests workflow #6340 failed; job details are unavailable. Hatrie `TokenPostingsIndex.Upsert` scans Unicode letter/digit runs and lowercases them through `tokenPostingsOrderedTokens`; it has no compound dictionary/filter and stores terms as posting-map keys. A reusable mutable buffer cannot back persistent keys without copying, and compound splitting would change token behavior. Nearby custom byte-view normalization, consecutive raw-token reuse, tokenizer-local empty-capacity, and short-capacity failures are distinct; the last failed unchanged-source stability in all six cells before candidate timing. No exact PR #3273 local attempt or matched timing exists. | Exclude direct transfer: Hatrie has no matching compound-token owner, and a new splitter changes indexed/query tokens. Keep upstream figures separate from Hatrie; no contract, behavior, or production code changed. |
| FTS-264 | No exact Product Idea row; `CH-U18` covers SQL numeric ranges but not typed JSON fast-field bound conversion. | No exact engine mechanism. `CH-048` owns packed numeric predicates and `CH-002` prunes numeric segments; neither owns JSON bound conversion. | No exact backlog row; `CH-06` caches sparse marks, a different stage. | No typed JSON numeric bound-conversion row. | No Redpanda typed JSON fast-field range-bound row. | Open, non-draft Tantivy PR #3405 at head `cdae4c6a4eb5a111218fb9c52b592aa869804484` fixes f64/i64/u64 JSON fast-field range-bound conversion for fractional, out-of-range, NaN, and >2^53 cases; its body reports 37 range-query tests and rustfmt but no comparative benchmark. Hatrie's adjacent owner is `sqlColumnarNumericPredicateKernel`, which converts packed int64 values to float64 and compares against float64 SQL bounds; it has no typed JSON conversion or unsigned u64 column. No exact local attempt or same-path timing exists. | Exclude as a correctness conversion: a type-exact port changes current boundary results and has no matched Hatrie performance evidence. FTS-226 is min-relative bitpacked bound normalization; FTS-211 is segment min/max pruning. The closed CH-048 numeric-OR A/A is a different workload and is not reused. No implementation or behavior changed. |
| FTS-265 | `CH-U48` owns ranked FTS but has no separate buffer-growth row. | No exact engine row; `CH-048` owns typed numeric predicates, not top-N storage. | `CH-25` owns token postings but no top-N allocation policy. | No exact demand-grown ranked-buffer row. | No Redpanda top-N collector path. | Open, non-draft Tantivy PR #3323 at head `153f00c3606b03affa46e129d36a4b6cce984cae` caps initial top-N capacity at 1,024 and grows on demand; the PR reports no comparative benchmark. Hatrie's `MatchRankedInto` starts a zero-value `rankedTokenPostingsHeap`, grows it with `heap.Push` only for positive-score candidates, defaults to limit 100, and rejects limits above 10,000. No non-test in-repo caller was found. `make -s test-chu48-ranked-full-text` passed in 0.048s, covering score order, limits 2/3, lifecycle, and invalid options; no explicit max+1 test exists. CP4483 and CP4559 already measured distinct FTS-206 reservation variants: CP4483 saved 15/17 allocations on large/all but stopped before CPU timing at loads 15.36/15.48/17.92; CP4559 preserved frames and saved 15/17 allocations plus 193,776/365,808 bytes, but remains held behind FTS-205 and quiet-host controls. CP4523 and CP4538 reservation layouts grew public frames by 8 B and 32 B. No exact PR #3323 local attempt or comparative timing exists. | Represented by Hatrie's existing demand-grown, bounded heap. This differs from FTS-206's up-front reservation, FTS-113's one-time heapify, and FTS-120's median trimming. Do not reopen the held FTS-206 timings unchanged; no new code or behavior is proposed. |
| FTS-266 | No exact Product Idea row; CH-U48 owns exact token-to-row matching, not fuzzy term expansion. | No Engine owner for a fuzzy-prefix term dictionary. | No exact Backlog fuzzy-term expansion row. | No Round 2 owner for prefix Levenshtein automata. | No Redpanda fuzzy-prefix FTS owner. | Open, non-draft Tantivy PR [#3372](https://github.com/quickwit-oss/tantivy/pull/3372) at head `f61d201226296e21403d59a94ac33f862cb99d7c` fixes fuzzy-prefix distance-2 false negatives with a full-term DFA and sticky accepted-prefix state; `will_always_match` can short-circuit dictionary descendants. The PR body reports zero misses/false positives across 1.44 million DP-oracle checks and a 50,000-term benchmark: FST wall time +7.0–7.4% as previously missed matches are returned, Quickwit SSTable wall time -0.2–0.5%. These are upstream results; no combined CI status was returned and no Hatrie timing exists. Hatrie's `nearestSQLName` scans a small fixed vocabulary, `TokenPostingsIndex` resolves exact tokens, and SQL `REGEXP` evaluates row values. FTS-081/260 are static name suggestions; FTS-261 collects matched automaton terms. CP4911's +32 B frame growth came from a distinct repeated-prefix-slicing method, not DFA traversal. | Exclude this correctness fix from the behavior-preserving optimization set: Hatrie has no fuzzy FTS term-dictionary owner, and implementing the query would add fuzzy-match results. No exact local attempt or matched timing exists; no Hatrie code, API, or behavior changed. |

## FTS/OpenSearch and Quickwit screen disposition

CP4187 screened FTS-069 through FTS-071. Their local result is `0/3`
implementation-ready candidates: FTS-069 has no matching virtual-dispatch
collector path, FTS-070 belongs to the existing approximate-percentile family
but changes digest results and has no candidate timing, and FTS-071 adds a new
neural sparse retrieval contract. The recent Tantivy changelog scan found no
unmapped duplicate for the existing FTS-010 automaton warming, FTS-012 batched
bit unpacking, FTS-015 multivalued ranges, FTS-016 streamers, FTS-018 term
aggregation strategies, FTS-034 segment-result merging, or FTS-036 accumulator
lanes; those mechanisms remain in their existing rows.

At CP4187 the supplementary FTS inventory had 71 rows and mapped 71/71 to the five
primary catalogs. The primary gross total was 673. This screen does not
settle the global deduplicated eligible count: the crosswalk still has
unreconciled adoption/identity edges across the primary catalogs, and FTS
cross-links do not resolve those gaps. Only the three CP4187 FTS rows are
counted in that screen, with zero eligible candidates.

CP4197 screened FTS-072 through FTS-074. FTS-072 is already represented by
Hatrie's prepared SQL LIKE and optional NGram segment filter. FTS-073 has a
possible packed-dictionary empty-string check, but zero-copy `ValueAt` means
the local gain is unknown; it remains test-first and unmeasured. FTS-074 has
no distributed search owner. The current source screen adds no
implementation-ready FTS change.

The supplementary FTS inventory now has 212 rows and maps 212/212 to the five
primary catalogs. The global deduplicated
eligible count is zero under the current adoption criteria. FTS-081, FTS-082, FTS-087 and FTS-088 need
stable timing controls.

## Redpanda screen disposition

`REDPANDA_IDEAS.md` contains owner, caller, test, benchmark, and failure notes
for all 210 source rows. Current classifications are:

- CP4520 applies FTS-167 to counting zeros during the HCS1 maximum
  scan and RPD-147 to the common prefix. Keep CP4500 separate.
- FTS-207 transfers the full-coverage stop to HCS1 in CP4500.
  After eight zeros the suffix cannot reverse eligibility. The size
  pass still reads every value. This is independent of CP4488 and
  CP4499 and does not reopen the failed FTS-147 controls.
- RPD-197 also applies to HCS1 selection in CP4499. Reuse the size
  already computed for the chosen format. Keep the Bloom experiment
  closed and measure separately from RPD-147 and RPD-203.
- RPD-147 remains represented for peer request sizing. CP4498 tests
  seven-bit group counting on HCS1 suppressed payloads separately.
  CP4518 isolates the packed count header from CP4517 carry packing.
  RPD-203 targets packed width and FTS-209 targets suppressed reads.
- RPD-208 extracts sub-byte groups in the shared packed reader.
  CP4519 tests wider fields by accumulating intersecting bytes.
  RPD-205 reads aligned words and FTS-204 handles zero width.
  CP4496 retains validation and the generic tail. Hold for timing.
- RPD-207 groups eight values of width 1–7 in the public writer.
  CP4517 combines RPD-147 count sizing with carry between 64-bit
  words for widths 9–63 excluding 16 and 32. Hold 004 for timing.
  Compact packing uses byte offsets per value. RPD-204 stores aligned
  words and FTS-204 decodes zero width. CP4494 holds for timing.
- RPD-206 skips the public packing loop only after writing a zero-width
  header. The compact writer already does this. TestRPD204Widths
  covers the public API. No internal production caller was found.
  Keep CP4475 aligned stores and failed RPD-202 schedules separate.

- RPD-205 reads aligned words after the legacy length and
  padding checks. The packed HCS1 branch shares this decoder.
  FTS-012 has no matching search-column caller. RPD-204
  specializes writes. RPD-202 failed separate history controls.
- RPD-203 measures unsigned width during reduction. RPD-204
  targets the public encoder after width selection. The compact
  encoder already writes aligned words directly. Neither changes
  RPD-202 history or FTS-012 unpacking. No internal production
  caller of EncodeBitPackedUint64 was found. Use its existing
  byte benchmark and sparse suppression baseline for API evidence.

Current row counts: zero implementation-ready candidates, sixty-one existing
or partial overlaps, fifty-eight conditional or parked patterns, and ninety-one exclusions.

- Existing or partial overlap: `RPD-001`, `RPD-003`, `RPD-005`, `RPD-006`, `RPD-007`, `RPD-008`, `RPD-009`, `RPD-011`, `RPD-014`, `RPD-015`, `RPD-016`, `RPD-017`, `RPD-018`, `RPD-019`, `RPD-020`, `RPD-024`, `RPD-029`, `RPD-030`, `RPD-031`, `RPD-035`, `RPD-037`, `RPD-043`, `RPD-047`, `RPD-060`, `RPD-067`, `RPD-068`, `RPD-072`, `RPD-075`, `RPD-082`, `RPD-092`–`RPD-094`, `RPD-097`, `RPD-103`, `RPD-114`, `RPD-117`, `RPD-122`–`RPD-125`, `RPD-133`, `RPD-138`, `RPD-140`, `RPD-147`, `RPD-156`, `RPD-158`, `RPD-163`–`RPD-165`, `RPD-168`, `RPD-170`–`RPD-171`, `RPD-175`–`RPD-176`, `RPD-180`–`RPD-181`, `RPD-188`, `RPD-191`–`RPD-193`, `RPD-199`.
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
  direct 64 KiB copy; it does not measure budget sharing. CH-015's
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
  bounded parallel workers. Round 2 `C242` is an adjacent restore-specific
  example: `hatBackup.CopyRestoreFiles` bounds copies of independent
  content-addressed files, while concurrency defaults to serial and gzip or
  resume restores remain serial. C242 verifies each file before the existing
  atomic publication; it does not schedule skewed storage partitions. The
  16-file benchmark is recorded as 1.96x faster in `C242_PARALLEL_RESTORE.md`,
  while CP1714 records 2.34x; its referenced raw receipt is absent from the
  retained checkout, so the exact gain is unresolved and the benchmark must
  not be repeated unchanged. `localPartitionSpillPlan` measures hot bytes per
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
  Replay's sequence filter runs after full record decoding and validation. The
  separate M232 ranged-scan branch was rejected because it skipped corruption
  in excluded records; the historical test name it cited is absent from current
  primary, so any new scan candidate needs equivalent focused coverage
  ([rejection](BENCHMARK.md#rejected-m232-ranged-journal-replay-skips-excluded-corruption)).
- `RPD-024` maps to `hatStorage.RemotePartCache.Prefetch` and the optional
  cache-wide `MaxPrefetchConcurrency` guardrail. `TestTT015RemotePartCacheGlobalPrefetchConcurrency`
  covers the global bound; [TT-015](TT015_READ_WORKER_TUNING.md) and
  [CH-016](REMOTE_PART_PREFETCH.md) record that concurrency is caller-owned
  and latency-dependent. No default change or per-worker scheduler was adopted.
- `RPD-002`'s prefetch portion is the same owner and evidence as RPD-024, so it
  is not counted as a second generic read-window candidate. CP4853 checked open,
  non-draft Redpanda PR #31615 at head `194c148d4687933c9e82b2a765342c78857b5610`.
  It bounds Iceberg manifest downloads at 8, partitioned Parquet writer
  finish/uploads at 10, and manifest-bin merges at 8; downloaded manifests are
  processed serially and merge results are restored to bin order. The PR says
  parallel S3 operations should hide latency but publishes no comparative
  timings. Its manifest-download portion matches the existing RPD-024
  `RemotePartCache.Prefetch` owner. The writer fanout overlaps the held
  `parallel-backup-objects` residual, where Hatrie has no non-test upload caller
  or remote-latency baseline and parallel effects could change error order and
  leave extra objects. The manifest-bin merge has no Hatrie Iceberg manifest
  owner. Existing prefetch measurements (1.49x slower with a zero-latency
  loader, 1.99x faster with modeled 100-us latency) are read-path results, not
  upload or manifest-merge evidence. No new source ID or implementation
  candidate is added; keep the upload residual held.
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
  65,536 data bytes retained. CH-015's opt-in `MinAccesses: 2` admission prevents
  one-off whole-part retention; the measured cold path costs 10,143 ns/op versus
  9,263 ns/op for eager admission, while the default remains unchanged. The
  related C243 per-miss SHA-256 check was rolled back at about 3.6x slower with
  no byte or allocation savings; do not retry it unchanged. The archived
  metadata residual stays open until an owner and matched read-amplification/
  memory workload are identified. See [CH-008](REMOTE_PART_CACHE.md),
  [CH-021](CH021_OBJECT_STORAGE_TIERING.md), [C243](C243_REMOTE_PART_CACHE.md),
  and [benchmark history](BENCHMARK.md).
- `RPD-009` partially overlaps Backlog CH-15's age-based tier placement and CH-021's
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
  reads and 1.19x slower for a remote-cache hit. Backlog CH-15's 256-part move planner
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
  CH-008/CH-015 benchmark history measures whole-part cache paths; there is no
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
  victim scan cost, or a headroom threshold. The preregistered public-API
  `Get` workload ran two unchanged-source A/A schedules for 1, 16, and 64
  victims. Schedule 001 used 200 ms samples; schedule 002 extended them to
  1 second. The source screen found no in-tree non-test cache caller. Both
  schedules closed at the 5% stability gate; candidate timing never ran and
  production stayed unchanged. Do not retry either schedule
  unchanged. Reopen only with a materially different preregistered control
  method and a representative high-occupancy workload. CH-008 measures warm
  hits and CH-015 measures cold admission (about 9.5% slower with
  `MinAccesses: 2`); neither is an eviction/headroom candidate comparison.
  Keep the residual open only for a measured workload that shows scan cost or
  transient-memory pressure, while preserving victim order and avoiding a new
  public contract. See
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
  part, while Backlog CH-15 plans whole-part tier moves and delegates the actual copy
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
  [Backlog CH-15](STORAGE_TIER_MOVEMENT.md).
- `RPD-038` maps to JSON manifest materialization, but no local benchmark covers wide manifests or peak memory; the MZ-48 64-space measurements are slower and include validation/checksum work. Preserve exact bytes, checksum, and atomic publication. The separate RPD-034 payload-streaming row and immutable-manifest clone-elision A/A closure are not the same method.
- `RPD-039` maps to `hatFiber.fiberWaitQueue.wakeAll`, used by synchronous `Condition.Broadcast`, channel close, and wait-group completion. The queue drains FIFO and counts successful resumes. Splitting wakeups across slices can alter interleavings or return timing, and no large-fan-out comparison exists; do not change the contract from the Redpanda release note alone.
- `RPD-040` is timestamp-based Kafka `ListOffsets` tail lookup; Hatrie has no Kafka log/offset owner. `RPD-041` is replicated-log partition movement and recovery; Hatrie has no corresponding transfer owner. Both are excluded from the current repository scope.
- `RPD-042` concerns Parquet writer metadata retention. Hatrie's exporter has no measured application caller or large-export profile; forced flushes change row-group layout and do not implement the dependency-level retention change. Keep it parked, and do not conflate unrelated import A/A failures with export evidence.
- `RPD-043` concerns Parquet page indexes. `ExternalTables.WriteParquet` already uses `parquet-go v0.32.0`, which writes column and offset indexes by default; `ImportParquet` materializes all rows and has no page-selective query path. `ZoneMapIndex` is an adjacent in-memory min/max index, not a Parquet reader. No page-index-specific attempt or application workload exists; the T-U55 no-caller history and RPD-042 import-ownership failures are different methods. Keep this as dependency overlap with no implementation candidate.
- `RPD-044` gates L0 garbage-collection health polling on activity; no matching Hatrie remote health poller or reconciler exists, and the Redpanda release gives no algorithm or comparable measurement. Keep parked until an existing monitor has an idle-poll cost to measure.
- `RPD-045` coalesces L0 health probes from shard to broker scope; Hatrie has no broker/shard health topology. RPD-036's shared quota and RPD-039's waiter wake fan-out are different owners, not prior attempts. Keep parked until a current multi-shard monitor can preserve report freshness and errors under matched request-count/latency controls.
- `RPD-046` concerns a Cloud Topics upload scheduler burning CPU when backlog is ineligible. Hatrie's rebuild and compaction workers use tickers, and its multipart uploader has no production caller. RPD-012 partition fairness and RPD-032 backlog-prioritized compaction are different mechanisms; T246 changes queue order and costs 1.37x at 1,024 ready items. No matching Hatrie busy-spin owner or failure attempt exists; keep parked.
- `RPD-047` has a local event-driven analogue: successful journal commands notify live subscriptions immediately, with tests for live, group-commit, and batch appends. The local benchmark is per-record delivery, not the Redpanda p99 comparison; no Kafka Fetch or read-committed consumer caller exists. Preserve overflow errors; a previous rejected change removed that tested behavior. Count this as existing overlap, not a new candidate.
- `RPD-209` screens Redpanda v26.3.1's per-column Parquet delta encoding. Hatrie's `ExternalTables.WriteParquet` emits optional UTF-8 strings for every column, so a numeric delta leaf does not apply. Typed schema inference would change the exported schema and SQL cast behavior. The transfer benchmark does not measure this encoding, and no exact attempt was found; RPD-202 RowBinary delta work is separate. Exclude it from the behavior-preserving scope. Source: [Redpanda release notes](https://docs.redpanda.com/streaming/current/reference/releases/redpanda/).
- `RPD-210` screens Iceberg file-level bounds/counts and per-column Parquet Bloom filters. Hatrie has no selective Iceberg/Parquet reader; `ImportParquet` reads every row group and materializes all rows. Existing in-memory min/max and Bloom structures do not consume Parquet file metadata. RPD-043 page indexes and FTS-211 numeric doc-value pruning are adjacent, distinct layers. No matching caller, workload, or exact attempt exists; RPD-042's import-ownership A/A failures are unrelated. Hold pending selective-reader evidence. Source: [Redpanda 26.3 release notes](https://docs.redpanda.com/streaming/current/get-started/release-notes/redpanda/).
- Conditional or parked: `RPD-002`, `RPD-004`, `RPD-010`, `RPD-012`–`RPD-013`, `RPD-025`–`RPD-028`, `RPD-032`–`RPD-034`, `RPD-036`, `RPD-038`–`RPD-039`, `RPD-042`, `RPD-044`–`RPD-046`, `RPD-048`–`RPD-049`, `RPD-054`–`RPD-055`, `RPD-057`–`RPD-059`, `RPD-061`, `RPD-064`, `RPD-066`, `RPD-070`, `RPD-076`, `RPD-084`–`RPD-086`, `RPD-095`, `RPD-096`, `RPD-098`, `RPD-101`, `RPD-102`, `RPD-112`, `RPD-132`, `RPD-141`, `RPD-148`, `RPD-149`, `RPD-150`, `RPD-159`, `RPD-167`, `RPD-186`, `RPD-197`, `RPD-198`, `RPD-202`, `RPD-203`, `RPD-204`, `RPD-205`, `RPD-206`, `RPD-207`, `RPD-208`, `RPD-210`.
- `RPD-202` recovers the October delta encoder scratch reduction on current RowBinary APIs. CP4414 and CP4415 closed encoder and decoder 001 after unstable wide controls. CP4396 tests the decoder independently under the same ID. C247 selects adaptive codecs and RPD-159 reads streams. Neither covers prediction history. Do not reuse old EncodeInto measurements or the malformed generator.
- `RPD-197` carries decoded Bloom bytes from validation into construction. RPD-150 retains parser state during spool replay. RPD-155 validates journal headers. Neither removes the second Bloom decode. CP4351 passes the amd64 frame check. CP4353 defers timing until a controlled runtime is available.
- `RPD-167` targets the header allocation in pebbleRecordSpool.append before flush. RPD-101 reserves a journal envelope, RPD-145 covers wire backfill, and RPD-149 and RPD-150 address the later replay. Preserve short writes, counts and writer release.
- `RPD-159` narrows CH-50 to complete buffered values in the incremental stream reader used by hatCache SQL import. It avoids per-field scratch without changing payload ownership. RPD-142 and the separate dictionary, bitmap and delta reuse paths do not supply stream timings. CP4507 profiled complete streams with zero live batch bytes after collection. CP4508 rejects the combined overlay for 48 B value frame growth. CP4509 applies RPD-147 exact sizing to the same fields without peeking. CP4510 restricts sizing to fields under 16 bytes to preserve direct source reads.
- Excluded from the current contract or default behavior: `RPD-021`–`RPD-023`, `RPD-040`–`RPD-041`, `RPD-050`–`RPD-053`, `RPD-056`, `RPD-062`, `RPD-063`, `RPD-065`, `RPD-069`, `RPD-071`, `RPD-073`, `RPD-074`, `RPD-077`, `RPD-078`–`RPD-081`, `RPD-083`, `RPD-087`–`RPD-091`, `RPD-099`, `RPD-100`, `RPD-104`–`RPD-111`, `RPD-113`, `RPD-115`–`RPD-116`, `RPD-118`–`RPD-121`, `RPD-126`–`RPD-131`, `RPD-134`–`RPD-137`, `RPD-139`, `RPD-142`–`RPD-146`, `RPD-151`–`RPD-155`, `RPD-157`, `RPD-160`–`RPD-162`, `RPD-166`, `RPD-169`, `RPD-172`–`RPD-174`, `RPD-177`–`RPD-179`, `RPD-182`–`RPD-185`, `RPD-187`, `RPD-189`–`RPD-190`, `RPD-194`–`RPD-196`, `RPD-200`–`RPD-201`, `RPD-209`, `RPD-212`, `RPD-213`.
- CP4344 compares object_pool.h with hatReplication.Acquire and hatPeer.ConnectionPool.Do. Keep idle-object order distinct from waiter scheduling. Preserve pre-canceled replication requests, on-demand dialing and peer error discard. T-U28 covers lifecycle events and T-U47 composes cancellation. CP1968 rejected T237 health callbacks as new behavior. Adaptive breaker costs do not measure idle ordering.
- CP4342 maps log_hist to replication metrics. The batch-specific integer lookup has exact boundary coverage. CP4362 retired RPD-186 schedule 001 after a 16.9% difference between identical arms. The generic histogram lower-bound control failed seven cells on 2026-11-22 and remains closed. Preserve independent finite counters, separate overflow totals and fractional latency. C210 covers SQL selectivity and FTS-032 concerns search aggregations.
- CP4338 compares Redpanda token_bucket.h with hatRate. The 50 ms refresh interval repeats RPD-111. TestRateLimiterRefillBoundaries admits a token after 10 ms at 100/s. Separate tests within that fixture distinguish elapsed-time discounts, integer rounding and idle clamping. Waiting or accumulating excess credit would change immediate batch admission. Keep the prior shard selection calibration closed.
- CP4336 compares Redpanda retry_chain_node.cc with hatPeer.RetryPolicy. T-U48 already covers method restrictions and capped exponential delays. A deadline precheck would suppress successful injected sleeps. Positive-only jitter and fixed polling alter observable delays. CP3173 documents duplicate compact mutations and callback-only costs. Keep that integration closed.
- CP4332 separates reader progress across filtered archives from a stalled pull. TestRPD168JournalReader also covers overlap rejection, gap rejection and count-based paging. Reusing a stream cursor or switching to cached batches would miss damage observed by TestCommandJournalReplayValidatesExcludedSegments. Keep M232 closed.
- CP4326 separates the RPD-075 byte budget from the RPD-160 rounding rule. RPD-163 through RPD-165 cover the last archive, protected prefix and combined limits. RPD-161, RPD-162 and RPD-166 would change retained history. TestRPD160RetentionBoundaries checks exact surviving bytes. Keep the RP012 stat and projection-prune results separate.
- `RPD-051` is Redpanda's object-store full compaction that keeps the latest key value and later removes tombstones. Hatrie has no remote key-history compactor; RPD-004/013/034 cover file reconciliation or output, while RPD-031/032 cover local compaction bounds and scheduling. No exact attempt exists, and this changes retention behavior.
- `RPD-052` is leaderless cross-AZ Cloud Topics ingress. Hatrie has no multi-zone object writer; RPD-003's ordered gRPC replication and RPD-022's durability relaxation are different mechanisms. No exact attempt or comparable workload exists; exclude because write ownership, acknowledgements, and failure behavior would change.
- `RPD-053` is a replicated LSM metastore with object-store SSTables/manifests and a write-through cache. `RemotePartRegistry`/`RemotePartCache` are bounded in-process helpers; RPD-007/008/009 are related metadata ideas without a durable store. No exact attempt exists. CH-020's copy-on-write map rollback is distinct; don't retry it as a metastore result.
- `RPD-054` maps to Redpanda R2's DWRR scheduler, but Hatrie's local fiber scheduler is bounded round-robin with tenant step quotas and no reactor or non-test in-repository caller. RPD-019/028/039 are adjacent layers. No DWRR attempt exists; T042 and C201 failures are separate methods and remain closed.
- `RPD-055` adds speculative sequential reads beyond requested chunks. CH-08 and CH-U30 cache whole parts. RPD-010 and RPD-024 cover demand ranges and explicit concurrent loads. No matching sequential caller or speculative budget was found. Keep the zero-latency prefetch regression visible.
- `RPD-056` requires broker-side partition state and eviction semantics absent from CommandJournal subscriptions. RPD-047 wakeups and RPD-029 read sharing do not supply that protocol.
- `RPD-057` uses interarrival gaps to bypass linger for sparse writes. TR-07 uses queue pressure and retains its configured idle window. Keep the C201 adaptive flush regression separate.
- `RPD-058` refills local disk reservations. CH-U25 requires exact query-wide live bytes. C230/C231 memory admission cannot justify rounding disk charges.
- `RPD-059` reclaims extra space after overshoot. RPD-011 concerns prospective cache headroom. No safe periodic victim set was found for CH-U25 or pinned cache entries.
- CP4295 distinguishes adjacent range count and fan-in from CH-026
  queue order and CH-027 age reporting. TR-13 already polls for debt.
  T-U17 handles newest-key selection across complete runs. Its internal
  value copies are distinct from T216 scheduling and RPD-051 retention.
  The T216 full-cycle loss and the absence of a production constructor
  caller remain constraints. Do not time the deferred scheduler again.
- CP4288 maps RPD-103 to the existing T-U02 listener cap. Saturation
  counts an authorization in progress even when Active is zero.
  RPD-104 and RPD-105 would change burst and address admission.
  RPD-106 changes socket failure timing. RPD-107 through RPD-110
  require new traffic accounting or exemptions. RPD-111 would alter
  within-window refill. The closed rate-limiter and compact TCP write
  attempts supply no throughput policy or qualifying measurements.
- CP4285 maps RPD-102 to deferred compact input allocation. Redpanda
  grows fragments on demand. The local decoder stages eight records
  before committing to the complete slice. Keep the same fallback on
  mixed command families and the same borrowed strings. RPD-017 already
  covers borrowing, while RPD-066 delays subscription storage.
- CP4655 measures RPD-016 capacity at the public response writer.
  CP4656 confirms retention with continuing small writes. Keep CP3131
  held pending a representative mix and matched improvement.
- CP4278 maps RPD-101 to binary response reservation. RPD-016 covers
  size classes and RPD-066 covers private replay slots. Neither sizes
  the encoded tail. Keep scalar and dynamic fallbacks in the timing gate.
- CP4273 maps RPD-092 and RPD-094 to existing flight and fanout limits.
  RPD-093 bounds staging before RPD-097 splits outgoing payloads. Keep
  the two-page cap after the ten-page memory regression. RPD-095 and
  RPD-096 need distinct dirty-log evidence. RPD-098 shares RPD-057's
  prediction gap. RPD-099 and RPD-100 lack matching scheduling contracts.
- CP4272 maps RPD-084 and RPD-085 to the missing reader pool in
  RPD-049 and RPD-086 to proactive reclamation in RPD-011. RPD-087
  through RPD-091 would change observable retention or couple unrelated
  cache and journal lifetimes. See TestRemotePartCacheReclaimBoundaries.
- CP4269 excludes LRU eviction, session reset, a producer retry barrier,
  selective validation and delaying sync for flush credits. RPD-082 is
  already represented by HTTP request limits. The capacity-two FIFO
  mismatch is a separate correctness issue. See BENCHMARK.md.
- CP4265 found size rotation and byte retention already present (RPD-072,
  RPD-075). Jitter, timed rolls and advance reservation change retention
  or admission. RPD-076 needs independent startup streams.
- RPD-066 defers filtered replay allocation until the first match.
  CP4861 applies the same reservation principle to a separate private
  restore page. CP4862 verified that LevelDB and Pebble call
  `loadPersistentEntryData` and scan sorted keys after apply, once per
  child for partitioned targets. Public file snapshot loads swap staged
  data instead. Only the legacy snapshot loader uses this cleanup.
  The replay cursor and overflow tests do not cover deletion pagination.
  RPD-067 and RPD-068 map to existing per-call prefetch and live
  notification. RPD-069 and RPD-071 change reader behavior. RPD-070
  lacks an isolated utilization signal. See CP4261 for tests and limits.
- RPD-060 maps to the existing WAL chunk limit. Keep its one-sync contract.
- RPD-061 targets the synchronous audit writer only. CP4257 measured
  allocations. RPD-062 timer batching would delay observable errors.
- RPD-063 aggregation would drop operator labels. RPD-064 needs shared
  upload and fetch slots. RPD-065 would expose partial compaction commits.
  See REDPANDA_IDEAS.md for sources, tests and failure boundaries.

No Redpanda row is currently an implementation-ready optimization after this
screen. See the adoption ledger for current eligibility. Redpanda has
208 screened rows. CP4360 links RPD-198 to the rejected ring and
prefix histories. RPD-199 already uses the local window width.
RPD-200 changes rounding and RPD-201 loses observations across gaps.
CH-043 and C217 cover gap generation separately. The SQL resolver
streaming rejection concerns error propagation before averaging.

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
exclusions. The third-pass 31-row snapshot had one candidate, nineteen existing
or partial overlaps, eight conditional or parked patterns, and three
exclusions; the current fourth-pass totals are recorded above.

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

## Redpanda current-documentation screen — fourth pass

- RPD-032 records Redpanda's dirty-ratio priority and its increase in compaction
  CPU time after a per-shard backlog target is exceeded; separate settings bound
  CPU and I/O shares. Hatrie's opt-in `CompactionDebtScheduler` owns only one
  caller-supplied cumulative debt counter and fixed threshold, with a single
  compaction callback; no per-log dirty-ratio queue, dynamic shares, or
  non-test constructor caller exists. Its tests cover fixed-threshold accounting,
  retained debt after callback failure, and cancellation; its benchmark measures
  scheduler overhead rather than actual compaction throughput. Park this policy
  until a production multi-job owner provides debt estimates and an explicit
  fairness/order contract. Do not infer a behavior-preserving scheduling change
  from Redpanda's deployment-specific resource policy. See [RPD-032](REDPANDA_IDEAS.md)
  and [Redpanda compaction settings](https://docs.redpanda.com/streaming/current/manage/cluster-maintenance/compaction-settings/).

## Redpanda current-documentation screen — fifth pass

- The current v26.3 cluster-properties docs refine `RPD-010`: Redpanda hydrates
  only SST byte ranges touched by a read, fetches multiple uncached chunks in
  parallel, and trades point-read/cache amplification against scan request
  count. This remains the existing remote-range pattern rather than a new row.
  Hatrie's `RemotePartCacheLoader` and `StorageTierReader.Read` still consume
  whole parts, with no non-test reader caller or object-range adapter; the
  current CH-008/CH-015 results therefore cannot validate this optimization.
  Adding partial-range loader/cache behavior would change the storage contract.
- Redpanda's per-database uncompressed LSM block-cache size and parallel SST
  pre-open settings are owner-specific. Hatrie's decoded columnar-block cache
  (CH-007) is adjacent, but no local LSM/SST reader or cache-open lifecycle was
  found. Keep these knobs out of the implementation-ready count until a matching
  in-scope owner exists. See [Redpanda cluster properties](https://docs.redpanda.com/streaming/current/reference/properties/cluster-properties/),
  [RPD-010](REDPANDA_IDEAS.md), and [CH-007](TYPED_TABLE_DECOMPRESSED_BLOCK_CACHE.md).

## Redpanda current-documentation screen — sixth pass

- The current [Cluster Balancing documentation](https://docs.redpanda.com/streaming/current/manage/cluster-maintenance/cluster-balancing/)
  refines RPD-019: Redpanda separates leader transfers, topic-aware replica
  placement, and intra-broker partition moves across cores. These control-plane
  placement policies are adjacent to local skew-aware task scheduling, not a
  duplicate RPD row.
- Hatrie's `runLocalPartitionTasks` already schedules independent partitions,
  but there is no measured skew-heavy storage workload. The separate
  `hatTopology.PlanAutomaticBucketRebalance` balances bucket primary counts;
  it has no per-core load input or non-test caller, and its precomputed-target
  benchmark is not a matched current-path speedup. Keep the per-core placement
  policy parked as behavior-changing until an existing caller and workload can
  validate it. No new implementation-ready candidate or failed attempt is
  recorded; see [RPD-019](REDPANDA_IDEAS.md) and [CP3708](GOAL_PROGRESS.md).

## Redpanda current-documentation screen — seventh pass

- The June 18, 2026 [adaptive write-request scheduler](https://www.redpanda.com/blog/adaptive-write-request-scheduling-in-redpandas-cloud-topics)
  uses local backlog thresholds to split buddy groups, raise upload parallelism,
  and merge idle groups to recover larger batches. This is a specific algorithm
  inside the existing RPD-019 partition-parallelism family and overlaps the
  cross-partition batching already recorded by RPD-001; it does not justify a
  new source row.
- Hatrie's `PartitionedAsyncBatcher` fixes one worker per partition and has no
  adaptive group assignment. `TestC202PartitionedAsyncBatcherRoutesAndFlushesPerPartition`
  and `TestC202PartitionedAsyncBatcherRunsPartitionsIndependently` cover the
  existing contract. The C202 benchmark uses balanced partitions (3.09x faster
  at 32 CPUs, 1.07x at one CPU) and shows 3.44x higher setup cost for four
  workers. No non-test constructor caller or skewed-workload measurement was
  found. C201's 2.8–3.0x adaptive async-flush regression is a separate
  controller, not a failed buddy-scheduler attempt.
- Keep adaptive group scheduling parked: changing the existing queues would
  alter batch boundaries, timing, and cross-partition concurrency. Reconsider
  only with a named caller and matched balanced/skewed tests that preserve
  per-partition ordering and define error, cancellation, latency, and resource
  gates. This screen adds no eligible candidate and does not change the 32-row
  Redpanda count or the unknown global eligible count.

## ClickHouse cross-catalog links — first pass

These links identify exact or closely related idea families. A shared family
does not mean the rows have identical scope, implementation status, or
acceptance gates; consult each source row before counting it as adopted.

| Product Idea Gaps row | Related rows in other catalogs | Crosswalk note |
| --- | --- | --- |
| `CH-U01` durable async-insert deduplication | Engine `CH-017`; Backlog `CH-10`; Round 2 `C201`–`C204`, `C250` | The journal-backed fingerprint ledger is already opt-in on primary. The 2026-12-13 paired refresh measured keyed duplicate retries at 1.27x the unkeyed CPU and bytes, and 1.51x allocations; retain the durable behavior and do not claim a default-path speedup. Fingerprint encoding is persisted and replayed, so do not retry a hash/serialization substitution without versioned journal compatibility and matched evidence. Keep `C202` partition affinity, `C203` acknowledgement modes, and `C204` token propagation distinct. `C201` adaptive flush timing is a separate candidate, rejected after a 2.8–3.0x slowdown; do not retry it unchanged. `CH-U23` queue lifecycle is adjacent. See the [CH-U01 benchmark and no-retry record](BENCHMARK.md#ch-u01-durable-asynchronous-insert-deduplication). |
| `CH-U02` external `ORDER BY` spill | Round 2 `C228` | Direct external-sort/spill overlap. Stable tie, NULL, collation, and cleanup acceptance still belongs to the owning implementation. |
| `CH-U03` versioned partial aggregate wire states | Engine `CH-038`, `CH-039`; Backlog `CH-36`; Round 2 `C223`, `C223a`–`C223d` | Same aggregate-state family. `C223c` covers versioned transfer envelopes and `C223d` compact TDigest state; SQL `State`/`Merge` syntax in `CH-36` and `CH-U42`–`CH-U44` is a separate surface. Keep codec framing, sketch merge semantics, and SQL operators distinct. |
| `CH-U04` external `DISTINCT` spill | Round 2 `C227`, `C228` | Related external-run substrate only: `C227` spills aggregate state and `C228` sorts runs, while `DISTINCT` must preserve exact equality, NULL, and deduplication semantics. |
| `CH-U05` external window state | Round 2 `C220` (adjacent), `C225` | Adjacent window-query stages, not duplicate: CH-U05 streams bounded window state for direct `EXTERNAL` sources; C220 filters projected window values with post-window `QUALIFY` and keeps its callback path materialized. C225 covers repeated ordered frame state, not the same external spill path. Do not use C220's nested-query comparison as external-streaming evidence. |
| `CH-U06` persistent lightweight delete bitmap | Engine `CH-005`; Backlog `CH-12`; Round 2 `C245` | CH-U06 owns the standalone HTDB1 codec used for persistence of the bitmap that C245 mutates. CH-12 owns a separate SQL mask, saved by CH-005 in HTDP1. See CP4234 below for the distinct operations and measurement boundaries. |
| `CH-U07` mutation wait/status lifecycle | Engine `CH-006`; Backlog `CH-14`; Round 2 `C238` | Same mutation lifecycle family. The durable queue and terminal state are distinct from `C238`'s derived read-time progress estimates and `CH-14`'s dependency scheduling. |
| `CH-U10` feedback-driven projection selection | Engine `CH-012`; Backlog `CH-17`; Round 2 `C237` | `CH-012` and `CH-17` directly overlap on projection advice. `C237` explains projection choice and is related observability, not the advisor itself. Current primary's `SQLProjectionAdvisor` records bounded diagnostics only when a caller explicitly sets the option; no non-test in-repository caller was found. The enabled query benchmark is `+0.5%` median CPU (within noise), `+5.6%` allocated bytes, and `+19` allocations per observed slow query; the default nil path is unchanged. Explicit `CostBasedRecommendations` is `1.01x` time and `1.23x` bytes with the same allocations, and never changes planning. The forecast API and ranking branch attempts were rejected as additive behavior and/or slower (`CP2399`/`CP2401`); do not retry them. This is diagnostic/advisory work, not a measured current-path optimization. Keep automatic planner action parked until a production caller workload and exact plan-equivalence evidence exist. See [advisor measurements](BENCHMARK.md#ch-17-workload-driven-projection-advisor), [cost-based ranking](BENCHMARK.md#ch-012-projection-advisor-cost), and [CP2399/CP2401](GOAL_PROGRESS.md#L53930). |
| `CH-U11` data-skipping-index selection; `CH-U49` skip-index diagnostics | Backlog `CH-22`, `CH-23`, `CH-24`; Round 2 `C236` | `CH-23` is primary-key tuning; `CH-22`/`CH-24` and `C236` cover explain/telemetry. They are neighboring selection and observability tasks, not duplicate implementations. |
| `CH-U12` background skip-index rebuild queue | Backlog `MZ-34` | Direct implementation overlap: both refer to the bounded `hatSql.SQLIndexRebuildQueue`. `MZ-34` describes online index-build admission more broadly; keep automatic selection, retry policy, and operator integration as separate residuals. |
| `CH-U13` phrase-aware inverted index | Engine `TT-024`; Backlog `CH-25`, `CH-26`; Round 2 `C222` and `M216` are adjacent ranked Top-K owners. | `TokenPostingsIndex` and `MaterializedSource.BuildTextIndex` provide exact phrase paths; phrase ranking remains separate. Focused phrase tests pass, but the synthetic [20k-row TT-024 baseline](BENCHMARK.md#tt-024-text-index-persistence) has no application caller. Keep this distinct from CH-U48 token-OR ranking; see FTS-008 and FTS-019. |
| `CH-U14` join-derived runtime filter propagation | Round 2 `C212`, `C226`, `C229` (adjacent) | No direct duplicate was found in the other four catalogs. `C212` avoids repeated typed-key conversion in hash probes; it does not propagate a join-derived filter or change the join planner. `C226` covers bounded partitioned/grace spill, and `C229` defines the auto/reject/spill overflow policy for that join path. CH-U14 adds opt-in `SpillBloom` filtering before spill-probe hash-table construction and retains exact hash checks for every Bloom hit. These are adjacent layers, not duplicate implementations. C229's tiny 4x4 spill-policy benchmark and CH-U14's 4,096x32 right-heavy filter comparison measure different options and workloads; neither isolates the filter's general end-to-end gain. |
| `CH-U15` vectorized decimal kernels | Engine `CH-048` (adjacent generic columnar predicates); Backlog `CH-32` (same decimal family, physical codecs) | The current owner is `hat/hatSql/decimal_kernels.go`: signed-width word comparison, same-scale add/subtract with overflow flags, and caller-owned packed batch masks. `row_binary_stats.go` uses the fixed-width comparison for decimal min/max statistics and pruning. `ch_u15_decimal_kernels_test.go` covers signed comparison, 128/256-bit overflow, exact packed masks, invalid arguments, and arbitrary-precision parity. At 1,024 values, the paired kernel medians are 1.90x/2.36x faster for 128/256-bit compare, 1.27x/1.94x for add, and 1.35x/1.75x for packed filter, all at 0 B/op and 0 allocs/op. These are per-operation kernel measurements; Add/Sub/Filter have no non-test in-repository caller. Backlog CH-32's opt-in fixed-width RowBinary/schema codecs are a distinct choice: on 10,000 rows Decimal128 encoding is 1.14x slower for a 1.63x smaller payload, while Decimal256 encoding is 1.63x slower and the payload is 1.23x larger; legacy string DECIMAL remains the default. Historical bytewise/word candidates had small/full-width regressions or invalid/incomplete fixtures, including missing signed-overflow and population-count parity and sinks that dropped timed outputs; do not retry those old schedules unchanged. The current clean-baseline CH-U15 table is a separate exact-operation comparison. Round 2 C247 is an adjacent numeric stream codec, not a decimal-kernel owner; no exact FTS, Tarantool, Materialize I/O, or Redpanda counterpart was found. See [CH-U15 kernel measurements](BENCHMARK.md#ch-u15-fixed-width-decimal-kernels), [CH-32 codec tradeoffs](BENCHMARK.md#ch-032-fixed-width-sql-decimal-rowbinary), and the [historical no-retry notes](GOAL_PROGRESS.md). |
| `CH-U16` adaptive low-cardinality dictionaries | Engine `CH-046`, `MZ-026`; Backlog `CH-51`; Round 2 `C216`, `C247` (adjacent via Engine `CH-046` only) | Related dictionary family. Keep SQL-column admission/demotion, dictionary-backed grouping, wire encoding, and lookup-shape selection distinct. `C247` is an opt-in numeric delta/Gorilla stream codec adjacent to `CH-046` wire compression, not dictionary storage; it has no in-tree non-test caller and its decode measurements retain a CPU cost. |
| `CH-U17` compressed `IN`-set representation | Backlog `CH-38`; Engine `CH-048` (adjacent); Round 2 `T221` | Related exact-membership/bitmap work, but SQL literal evaluation is a separate caller path. The standalone dense bitmap lookup is faster while its measured build is 1.52x slower; the later whole-query literal-staging candidate remains held by `HOLD-CHU17-STAGING-WHOLE-RESOURCE-001` (10 stable-control misses and 65 unstable controls). Do not retry either unchanged; the 16-byte event remains unresolved. See [benchmark history](BENCHMARK.md#ch-u17-dense-integer-in-sets) and [the held query-level evidence](GOAL_PROGRESS.md). |
| `CH-U18` composite primary-mark pruning | Engine `CH-002`; Engine `CH-003` (adjacent); Backlog `CH-06`; Round 2 `C236` (adjacent) | `CH-003` is the adjacent physical-partition layer, not duplicate ordered primary-mark pruning. Current `master` has the opt-in `PartitionPruningSourceResolver`: SQL extracts planner-proven literal equality, `IN`, and range predicates for `CACHE`/`KEYS`, `CatalogResolver` and `SQLSession` forward them, and the executor still evaluates the full original `WHERE`. Concrete partition metadata selection remains caller-owned; no non-test resolver implementation exists in-tree. `TestPartitionPruningResolver*`, forwarding/fallback cases in `hat/hatSql/partitioned_source_test.go`, and `TestMZ009ValidityPartitionPruning` cover the contract. The synthetic eight-partition benchmark records 3.15x faster query time and 2.51x fewer bytes with allocations essentially unchanged; the separate 64-partition `VALID_AT` benchmark records 583.1x faster time and 917.7x fewer bytes. Neither establishes a deployed backend integration. The 2026-11-18 MZ-009 missing-base deferral is superseded: exact commit `31810ef4d80d7132a455a323cbda8a332ea6e8e8` is already an ancestor of `master`, and its focused test and benchmark are present there. No rejected CH-003 implementation or same-shape regression was found. Keep the resolver optional and the full predicate authoritative. See [partition-pruning contract and benchmark](PARTITION_PRUNING.md), [MZ-009 benchmark](BENCHMARK.md#mz-009-validity-partition-pruning), and [historical dependency review](GOAL_PROGRESS.md). `CH-06` caches sparse mark metadata and `C236` explains selected-index decisions; cache retention and explain output remain separate owners. |
| `CH-U19` general `PREWHERE` | Engine `CH-001` | Direct syntax/execution-stage overlap; keep parser, fallback, and specialized-resolver coverage attached to the canonical owner. |
| `CH-U20` array/JSON late materialization | Engine `CH-044`, `CH-045`; Backlog `CH-30`, `CH-31`; Round 2 `C248` | Same JSON/array subcolumn family. Typed scalar paths, map pruning, and dynamic JSON projection have different supported shapes and remain separately gated. |
| `CH-U21` streaming `JSONEachRow` and CSV ingestion | Engine `CH-047`; Backlog `CH-47`, `CH-48` (adjacent) | Bounded reader imports are distinct from parallel parsing, remote reads, schema inference and the unbounded byte importer. See CP4237. |
| `CH-U22` direct columnar append ingestion | Engine `CH-016`, `CH-017`; Backlog `CH-09`; Round 2 `C202`, `C250`, `T217` (adjacent) | `TypedTable.AppendColumnar` is the related typed, validate-before-mutation API, but current primary has only its definition and no non-test caller. Earlier T217 SHA `4f8d713571e1d3c73ca7b66845a0040fa79d62f2` adds that method; later T217 SHA `93ab19193f8371dfaa0028740a45215db269de52` is a separate standalone `ColumnarSpace`, also with no primary caller. Async batching and retry-safe identities do not provide either storage contract or SQL `INSERT` routing. Do not combine their benchmark results or treat either API as a current-path optimization. See the [T217 review](#round-2-t217--in-memory-columnar-space). |
| `CH-U23` async-insert queue status and flush API | Engine `CH-016`; Backlog `CH-09`; Round 2 `C202`, `C203` | CH-U23 is the opt-in status/flush surface over the existing bounded CH-09 `AsyncInsertBuffer`; C202 partition affinity and C203 acknowledgement modes are separate policies. A ready-queue head/ring rewrite was screened and closed without a production change: even a synthetic full default queue measured only 0.28 ns of slice-shift work per write, while the max-depth, batch-size-one case has no representative caller profile. The separate `SubmitSQL` adapter was rejected because it adds a public wrapper without speeding an existing path. Keep the historical `CH-016 Remote-Part Prefetch` benchmark label separate from Engine `CH-016`; see the [queue benchmark and rejection records](BENCHMARK.md#rej-ch016-async-insert-ready-queue-shift-001), [SQL adapter rejection](BENCHMARK.md#rej-ch016-sql-adapter-001), and [CH-U23 contract](CHU23_ASYNC_INSERT_QUEUE.md). |
| `CH-U24`–`CH-U26` resource limits and profiles; `CH-U39` admission priorities | Backlog `CH-03`, `CH-19`; Round 2 `C230`, `C231`, `C232` (adjacent) | C230's opt-in FIFO queue reserves a shared query-memory estimate; C231 reserves per-workload-class memory while also waiting for a concurrency slot; CH-U39 schedules workload classes by priority and weight without reserving memory. C232 applies an opt-in row ceiling at source and intermediate stages, returning a row-limit error rather than truncating results. These are adjacent admission and resource controls, not one scheduler or budget. CH-U24 budgets typed-table rows, CH-U25 spill-disk bytes, and CH-U26 reports caller-supplied memory measurements, so their resource scopes remain distinct. C230's default-path controls retain their allocation counts; its opt-in `Acquire` cost is 111.5 ns/op, 48 B, and 2 allocations, not a default-query speedup. C232's safety benchmark does not establish a throughput improvement. See [C230](C230_MEMORY_OVERCOMMIT.md), [C230 benchmark](BENCHMARK.md#c230-memory-overcommit-admission), [C231 benchmark](BENCHMARK.md#c231-workload-memory-admission), [C232](C232_INTERMEDIATE_ROWS.md), and [C232 benchmark](BENCHMARK.md#c232-sql-intermediate-row-guard). |
| `CH-U27` merge scheduling; `CH-U28` I/O throttling | Engine `CH-025`, `CH-026`; Backlog `CH-13` | Related background-maintenance controls. Priority, merge choice, mutation throttling, and device-I/O pacing should not be collapsed into one candidate. |
| `CH-U29` TTL tier movement | Engine `CH-007`–`CH-009`; Backlog `CH-15`; Round 2 `C245`, `C246` | Same TTL/retention family. Row deletion, column expiry, rollup, movement, vertical deletion, and recompression have different data and recovery semantics. |
| `CH-U30` remote-part prefetch cache | Engine `CH-015`, `CH-021`; Backlog `CH-08`, `CH-16`; Round 2 `C243`, `C244` (adjacent) | `C243` implements checksum-keyed remote read-through; `C244` adds whole-part/column checksum metadata and metadata-only equality for immutable-part reuse. The current `hatReplication.BuildReplicaPartRepairPlan` caller uses `PartManifest.Equal` to skip equal replica parts, but this is replica repair, not CH-U30 prefetch. The local-cache `BuildPartManifest`/`Validate` path has no in-tree production caller. Its 1 MiB/four-column validation costs 1.87x one whole-part hash; the 34.69 ns `Equal` result compares precomputed metadata and is not byte-validation-equivalent. The CH-019 planner's 2.1x map-baseline result includes sorted merge work and does not isolate C244. Engine `CH-015` is the opt-in `RemotePartCacheOptions.MinAccesses` admission policy on the same cache owner: zero keeps eager admission; positive values avoid retaining below-threshold payloads. Tests cover default behavior, concurrent single-flight promotion, and bounded candidate metadata, but no non-test constructor caller was found. Its five-sample cold benchmark measures 10,143 vs. 9,263 ns/op (1.095x slower, one extra byte, same three allocations) in a one-byte-budget workload where neither path retains the 64 KiB part; a separate 32 one-hit, three-byte-per-part test retains 0 vs. 96 payload bytes. Warm hits remain allocation-free and their small timing difference is not a reliable speedup. Treat this as an opt-in memory/cold-latency tradeoff, not a general or current in-repository path win; see [CH-015 benchmark](BENCHMARK.md#ch-015-filesystem-cache-admission) and [the historical rejection/adoption record](BENCHMARK.md#rej-c245-filesystem-admission-no-current-caller-001). Keep the local-cache validation opt-in and do not claim an end-to-end cache gain. |
| `CH-U31`–`CH-U33` multipart upload, remote garbage collection, quorum publication | Redpanda `RPD-006`, `RPD-013`, `RPD-023` | These are related lifecycle primitives, not a remote-object compactor: `RPD-013` is deduplicated under the missing writer/reconciler owner in `RPD-004`; `RPD-023` concurrent completion remains excluded for the current sequential callback/failure contract. |
| `CH-U34` idempotent mutation retries | Engine `CH-017`; Backlog `CH-10`; Round 2 `C204` | Same idempotency-token family as `CH-U01`, but the SQL mutation endpoint/replay contract differs from async-insert deduplication and propagation into dependent views. Preserve the distinct result, conflict, and retention gates. |
| `CH-U35` `OPTIMIZE`/merge-control command | Engine `CH-025`, `CH-026`; Backlog `CH-13`; Round 2 `C239`, `T216` (adjacent) | Related maintenance family, not one scheduler: operator commands/status, merge selection and priority, mutation windows, compaction metrics, and Tarantool run scheduling have different owners and controls. T216's exact SHA is deferred after its full write-plus-compaction cycle regressed; see the [T216 review](#round-2-t216--vinyl-style-run-compaction-scheduling). |
| `CH-U36`–`CH-U38` system catalogs and sampled query-log export | Engine `CH-027`, `CH-031`, `CH-032`; Backlog `CH-04`, `CH-05`; Round 2 `C234`, `C235` | Same observability family, with query logs, mutation/merge events, stage profiling, and task profiling as separate records and APIs. |
| `CH-U42`–`CH-U44` approximate aggregates and combinators | Engine `CH-038`, `CH-039`, `CH-040`; Backlog `CH-36`, `CH-39`, `CH-40`; Round 2 `C223`, `C224` (adjacent) | Related aggregate family, not one performance result: CH-040 and C224 cover base `ARGMAX`/`ARGMIN`, deterministic ties, and the eligible global stream path; CH-U44 adds filtered serialized-state and merge forms with the same value/order contract. Keep ordinary aggregate/window behavior distinct from conditional state transfer. CH-038 also routes `COUNT/SUM/AVG/MIN/MAX_OR_NULL` through the columnar grouped kernel for eligible shapes, retaining the row-evaluator fallback and NULL results for empty/all-null inputs; its 4,096-row/32-group synthetic workload measured 2.79x faster than the paired row fallback and 4.65x faster than the pre-change evaluator. This `OR_NULL` path is distinct from CH-U44's serialized state/merge contract. See [CH038 measurements](BENCHMARK.md#ch-038-or-null-columnar-aggregates). C224's two-sort/limit comparison and CH-U44's within-noise filtered-state comparison measure different workloads; neither establishes an end-to-end combinator gain. Approximate distinct and quantile sketches remain separate capabilities. |
| `CH-U45` `WITH TIES` | Round 2 `C221` | Exact same additive SQL behavior; deduplicate the two rows as one implemented feature. `hat/hatSql/query.go` validates the finite ordered limit and expands the boundary in the materialized and external-spill paths; ordinary no-ties fast paths stay unchanged. `hat/hatSql/limit_with_ties_test.go` covers boundary ties, `OFFSET`, zero limit, spill, row streaming, and invalid forms. The saved no-tie comparison is not equivalent: ordinary `LIMIT` uses Top-N while `WITH TIES` uses materialized sort (75,253 vs. 70,233 ns/op, 119,720 vs. 107,047 B/op, 930 vs. 628 allocs). Do not infer a speedup from those different paths. This additive syntax is not a pending behavior-preserving optimization; null/collation and bounded-memory follow-ups remain separate. See [LIMIT WITH TIES](LIMIT_WITH_TIES.md) and [benchmark](BENCHMARK.md). |
| `CH-U46` `ASOF JOIN` | Engine `CH-036`; Backlog `CH-43`; Round 2 `M250` (adjacent) | SQL `ASOF [LEFT] JOIN` is a constrained nearest-match path owned by `executeSQLAsofJoin` in `hat/hatSql/asof_join.go`; it builds sorted per-key buckets and currently calls `sqlAsofJoinCandidateIndex` for each left row. Backlog `CH-43` is the separate opt-in `TemporalTable.AsOfJoin` Go API; no non-test in-repository caller was found. Its saved five-sample 16,384-left/4,096-right, one-key mixed-order batch benchmark reports 1.06x versus a direct binary-search result-building loop, with 65,539 allocations in both cases; it is API-kernel evidence, not an end-to-end SQL or current in-repository path gain. The separate SQL CH-036 result times only the lookup kernel and excludes bucket construction. The new CH-043 per-key cursor is a test-only prototype with boundary-parity coverage; timing is pending the registered strict host gate and no production wiring is proposed before end-to-end SQL confirmation. See the [CH-043 cursor preregistration](BENCHMARK.md#ch043-asof-join-cursor-preregistration). `M250` aligns streaming frontiers rather than matching SQL rows. Keep timestamp boundaries, duplicate ties, NULLs, and ordering with each owner. No exact FTS, Tarantool, Materialize I/O, or Redpanda ASOF row was found. |
| `CH-U47` dictionary lookup functions | Engine `CH-049`; Backlog `CH-27`–`CH-29`; Round 2 `C215`, `C216` | Backlog `CH-28` is implemented by `hatDictionary.VersionedSource`, `RefreshAtVersion`, and `LookupAtVersion`, with explicit fallback-on-miss/error and result provenance; focused tests cover mixed-version rejection, fallback outcomes, and default-off fallback. No non-test in-repository caller of this API/resolver was found. Engine `CH-049` is a separate `hatSql` function registry with immutable snapshots and last-good refresh behavior, but it has no expected source-version pinning. Round 2 `C215` overlaps on TTL/last-known-good refresh; `C216` is dictionary layout selection. The saved five-sample CH-028 microbenchmark reports 105.9 ns/op for a cached expected-version hit versus 86.88 ns/op unversioned (1.22x slower), with 0 B/op and 0 allocs/op for both. This is additive consistency/fallback behavior, not an eligible current-path optimization. No Backlog CH-28-specific failed implementation was found; Engine `CH-028` worker-cap calibration failures are unrelated. Backlog `CH-29` is the opt-in `EXTERNAL` point-lookup `INNER`/`LEFT` join resolver; the SQL executor rechecks the full `ON` expression and preserves NULL right rows for left misses. Focused tests cover join results, delegated fact resolution, typed keys, version pinning, invalid options, and refusal to fake a full scan. No non-test in-repository resolver caller was found. The five-sample 1,000-fact/10,000-dimension comparison reports warm lookup at 1.928 ms/op versus full scan at 4.764 ms/op (2.47x faster, 65.2% fewer bytes, 64.0% fewer allocations); this is workload- and cache-warmth-specific API evidence, not a default application-path result. No CH-29-specific failed implementation was found; source history contains the implementation and a later recovery checkpoint. No exact FTS or Redpanda owner was found. See [CH-028 guide](CH028_DICTIONARY_VERSION_FALLBACK.md), [CH-029 guide](CH029_DICTIONARY_BACKED_JOIN.md), [benchmark](BENCHMARK.md#ch-029-dictionary-backed-join), and [dictionary join tests](hat/hatDictionary/ch029_dictionary_join_test.go). |
| `CH-U08`–`CH-U09`, `CH-U40`–`CH-U41` result invalidation and plan caches | Backlog `CH-02`, `MZ-30`; Round 2 `C205`–`C208`, `C213`, `M235`–`M236` | Related cache family, not one duplicate: Product `CH-U08`/`CH-U09` caches whole-query results, while Backlog `MZ-30` caches only external point-lookup candidates under a captured source frontier. Its `SQLLookupJoinCache` is opt-in and fail-open; no non-test constructor caller was found. The saved five-sample, 512-row fixture with two repeated country keys improves lookup time 1.078x and reduces calls 513x, but retains 4,096 extra B/op at equal 7,724 allocations, so it is not a current application-path gain. Engine `MZ-030`/Round 2 `M215` share the separate `IncrementalJoin` delta-maintenance owner (numeric collision). Round 2 `C207` caches SQL predicate row positions; FTS-030 caches segment filter results; neither owns external lookup results. Redpanda RPD-007's cold segment-metadata proposal and RPD-008's whole-part byte cache cover different storage objects; RPD-010 is range I/O; no exact Redpanda lookup-join cache owner or MZ-30-specific failed attempt was found. The other cache rows cover different dimensions: settings fingerprints, subquery scope, eligibility, condition state, metrics, compiled handles, dependency invalidation, and selective refresh each have distinct keys and lifetimes. M235's `ParameterizedViews.Invalidate` has a test-only reverse-index candidate with exact parity; its v3 unchanged-source A/A closed before candidate timing because paired spreads were 7.26% (small) and 6.45% (fanout), above the 5% cap, despite matching resource maxima. M235 has no candidate result or production change, and its public API has no in-tree non-test caller. Do not repeat v3 unchanged; reopen only with a materially revised, preregistered stability method. See [MZ-30 guide](MZ030_LOOKUP_JOIN_CACHE.md), [MZ-30 benchmark](BENCHMARK.md#mz-30-frontier-aware-lookup-join-cache), and [M235 closure and host-gate history](BENCHMARK.md#m235-parameterized-view-dependency-invalidation-preregistered-2026-12-11). |
| `CH-U48` ranked full-text search | Engine `TT-024` (positional text index; no ranked owner); Backlog `CH-25`, `CH-26` (postings and phrase search, not ranked top-K); Round 2 `C222` aggregate Top-K and `M216` incremental arrangement Top-K are adjacent, different owners. | `NewRankedTokenPostingsIndex` is opt-in and has no non-test FTS caller. The [ranked baseline](BENCHMARK.md#chu48-ranked-full-text) measures synthetic ranking; both WAND unchanged-source schedules closed at unstable controls before candidate timing ([original](BENCHMARK.md#defer-chu48-bm25-wand-exact-topk-001), [expanded](BENCHMARK.md#defer-chu48-bm25-wand-expanded-aa-001)). Keep those closures and the ranked path distinct from phrase indexing. |
| `CH-U50` part/WAL-consistent backup manifest | Engine `TT-008`, `TT-009`; Backlog `TR-09`–`TR-11`; Round 2 `C240`–`C242` (adjacent) | Direct manifest/checksum overlap with `TT-009` and `TR-11`; incremental chains and chunk deduplication are related, while `C240` attaches a read-only backup. `C242` parallelizes verified copies during fresh restore, adjacent to CH-U50's restore-integrity boundary but not its snapshot/WAL consistency or manifest-creation work. Its default remains serial; gzip and resume restores remain serial. The feature note reports 1.96x, while CP1714 reports 2.34x and its cited raw receipt is absent, so the exact gain is unresolved; do not repeat the benchmark unchanged. Keep exact part/WAL boundary binding and restore compatibility with the owning manifest implementation. |

### Backlog owner detail: CH-19 projection storage budget and admission

`CH-19` is implemented by `hatSql.MaterializedViewsOptions`: `MaxRows` and
`MaxBytes` bound the aggregate logical rows and encoded row bytes retained by
one materialized-view registry. Zero limits preserve the unlimited behavior
of `NewMaterializedViews()`. SQL sessions use that default constructor, and no
non-test in-repository caller configures nonzero limits. The focused tests
verify that an oversized refresh preserves the previous snapshot and that an
oversized create retains no rows. The guide clarifies that logical encoded
bytes are not a heap-size estimate.

Product `CH-U24` bounds typed-table rows, `CH-U25` bounds per-query spill disk,
`CH-U26` reports caller-supplied operator memory, and `CH-U39` schedules
workload admission; these are adjacent controls with different owners and
resource scopes. Round 2 `C230` reserves query memory, `C231` combines
workload memory and concurrency admission, and `C232` limits source and
intermediate rows. Engine `CH-019` is a numeric collision for replica-part
consistency planning, not materialized-view storage. FTS-017 concerns writing
text-index segments and has no projection-budget owner. Redpanda RPD-031 is
adjacent per-shard compaction-index memory admission, but no persistent segment
index writer or matching workload exists here.

The saved five-sample refresh benchmark is 4,903 ns/op, 5,456 B/op, and 32
allocations unbounded versus 5,828 ns/op, 5,657 B/op, and 40 allocations with
row and byte limits (1.19x CPU, 1.04x bytes). Byte admission serializes rows;
this is an opt-in safety cost, not a current-path speedup. No CH-19-specific
failed or rolled-back attempt is recorded in current progress or benchmark
history. Keep the distinct Engine CH-019 unstable calibration and no-retry
record separate. Count CH-19 as adjacent safety functionality, not as an
eligible behavior-preserving optimization.

See the [CH-019 budget guide](CH019_MATERIALIZED_VIEW_BUDGET.md),
[focused tests](hat/hatSql/ch019_materialized_view_budget_test.go), and
[benchmark](BENCHMARK.md#ch-019-materialized-view-storage-admission).

### Backlog owner detail: CH-22 structured EXPLAIN pruning telemetry

`CH-22` adds typed `ExplainStep.Pruning` counters and tabular fields only to
`EXPLAIN ANALYZE`; ordinary queries and regular `EXPLAIN` do not collect actual
pruning counters. `TestCH022ExplainAnalyzeIncludesStructuredPruningTelemetry`
covers the row-count invariants, JSON fields, and tabular columns. Its saved
five-sample eight-row Top-N benchmark with two skipped segments measured
10,173 ns/op, 11,521 B/op, and 97 allocations before versus 12,242 ns/op,
12,174 B/op, and 102 allocations after (1.20x CPU, 1.06x bytes, five more
allocations). The EXPLAIN plan grew from 330 to 459 bytes. This is opt-in
diagnostic overhead, not an optimization result.

Product `CH-U11`/`CH-U49` and Round 2 `C236` overlap on skip-index
diagnostics; `C236` explains selected JSON-path index decisions and rejected
marks, while `CH-22` reports typed counters across broader pruning steps.
Backlog `CH-24`'s false-positive usefulness telemetry is the residual-usefulness slice of this same `ExplainPruning` output, not a separate query path. Engine
`CH-022` is incremental part backup, an unrelated numeric collision; MZ-042's
dataflow explain graph is observability in a different domain. No CH-22-
specific failed optimization attempt was found. Exclude this additive
diagnostic feature from the behavior-preserving optimization count. See
[CH-022 guide](CH022_EXPLAIN_PRUNING.md) and
[benchmark](BENCHMARK.md#ch-022-structured-explain-pruning-telemetry).

### Backlog owner detail: CH-24 skip-index usefulness telemetry

CH-24 records residual usefulness in the same `ExplainPruning` payload as
CH-22. The existing columnar segment and primary-mark skip nodes report rows
excluded by coarse metadata, rows admitted to exact predicate checks, matches,
and the residual count/rate. The rate is a row-level measure, not a
probabilistic Bloom-filter rate. Formatting runs only for `EXPLAIN ANALYZE`;
query results and pruning behavior do not change.

`TestCH022ExplainAnalyzeIncludesStructuredPruningTelemetry` verifies row-count
invariants and JSON/tabular fields including residuals. The numeric segment
skip regression in `columnar_segment_skip_test.go` checks the expected 50.00%
rate. The saved five-sample four-row/two-segment benchmark measured 13,078 to
13,162 ns/op (+0.64%), 11,810 to 11,947 B/op (+1.16%), and 104 to 107
allocations (+2.88%). These are opt-in explain costs, not an existing-path
optimization.

Product `CH-U49` and Round 2 `C236` overlap on explain diagnostics for selected
JSON-path skip indexes; `CH-U11` is the separate workload-based selection
advisor. Engine `CH-024` is detach/attach parts, an unrelated numeric
collision. No CH-24-specific failed candidate or exact FTS, Materialize I/O,
or Redpanda owner was found. Treat CH-24 as diagnostic coverage within the
CH-22 explain path and do not count it as a separate optimization. See
[CH-024 guide](CH024_SKIP_INDEX_USEFULNESS.md) and [benchmark](BENCHMARK.md#ch-24-skip-index-usefulness-telemetry).

### Backlog owner detail: CH-25 exact token postings

`hatDataStructure.TokenPostingsIndex` is an opt-in public exact token-to-row
index backed by Roaring postings. Its API covers upsert/delete, token lookup,
streamed visits, and exact `MatchAll`/`MatchAny`; it is not attached to SQL
planning. No in-tree application caller was found; the CH-U13 phrase extension
constructs the base index internally. Focused tests cover exact results and
updates, normalization, reusable destinations, duplicate terms, zero-value
and dense postings, concurrency, and public API shape.

The saved five-sample benchmark uses 100,000 deterministic documents. Against
a linear exact-token scan, indexed lookup reports 218.7x faster for one token
with returned rows, 453.5x for callback visits, 80.4x for `MatchAll`, and
25.5x for `MatchAny`. Building 20,000 rows costs 17.0 ms/op, 14.37 MB/op, and
100,443 allocations; the 73,632-byte Roaring payload excludes Go container
overhead. This is an opt-in API comparison, not an in-repository current-path
gain.

Product `CH-U13` adds phrase sequences/bigram postings and `CH-U48` adds
opt-in ranking metadata to the same index family; `TT-024` is a distinct
positional SQL text index. FTS-019 maps the split postings, phrase, and ranking
capabilities; FTS-002 records the existing minimum-count posting seed. Round 2
C222/M216 top-K operators are different result owners. No exact Materialize
I/O or Redpanda owner was found.

Two `MatchAny` candidate histories remain closed before candidate timing:
`CANDIDATE-CHU13-MATCHANY-PAIRWISE-UNION-EMIT-001` failed unchanged-source
control stability; do not retry its exact-two emitter schedule. The separate
density-gated `CANDIDATE-CH025-MATCHANY-SPARSE-DENSITY-APPEND-SORT-001` passed
test-only parity, but schedule 002 failed unchanged-source stability (four-rare
live/frozen/paired spreads 19.61%/17.05%/8.25%; common-plus-rare live/frozen
6.74%/7.68%). It produced no candidate timing or production edit. Do not retry
schedule 002 unchanged. Exclude the opt-in postings feature from the eligible
behavior-preserving optimization count. See [CH-025 guide](CH025_TOKEN_POSTINGS_INDEX.md) and [benchmark](BENCHMARK.md#ch-025-token-postings-index).

### Backlog owner detail: CH-26 SQL phrase and proximity search

`CONTAINS_PHRASE` and `CONTAINS_PROXIMITY` are opt-in SQL predicates over the
existing JSON text index. `hatSql.sqlTextProximityPredicate` selects the fast
path only for a direct indexed field and literal query (plus a literal valid
distance for proximity); `hatCache.HatTrie.ResolveSQLTextProximitySource`
uses a lazily built positional sidecar. Unsupported expression shapes and a
missing index use the normal evaluator, and the SQL executor rechecks the full
predicate before returning rows. No application-level in-repository caller of
the opt-in index/query path was found.

Focused coverage includes `TestSQLContainsPhraseAndProximity`, invalid
distance rejection, same-field `OR` union, indexed refresh, no-index fallback,
source-order preservation, and `TestTT024TextIndexIsOptInAndPreservesSQLPhraseSemantics`.
No Go test was rerun for this documentation-only mapping.

The saved five-sample CH-026 comparison uses a deterministic 20,000-row
fixture with 40 phrase matches. The full-scan positional matcher measured
6,347,532 ns/op, 2,560,004 B/op, and 40,000 allocations; the warm indexed SQL
query measured 38,063 ns/op, 44,088 B/op, and 306 allocations (166.7x faster,
58.1x fewer allocated bytes, 130.7x fewer allocations). The indexed fixture
retains 100,000 positional postings (800,000 bytes of raw `uint32` payload
before map/slice overhead). This compares the matcher with a warm indexed
query, not two equivalent end-to-end SQL execution paths; it excludes cold
sidecar construction and does not establish an application-path gain.

CH-26 overlaps CH-U13's phrase postings, Backlog CH-25's base postings,
Engine TT-024's positional SQL index, and FTS-019's split postings/phrase/
ranking family. CH-U48 ranking and Round 2 C222/M216 top-K use different
result owners. No exact Materialize I/O or Redpanda owner was found. No
Backlog CH-26-specific failed candidate or calibration is recorded. Keep this
separate from Engine CH-026's compaction-selector time-aware sort-guard
calibration: its size-tiered unchanged-source control exceeded the registered
3% spread limit at 3.18%, so the schedule closed before candidate timing and
no production edit occurred. Do not retry that Engine calibration unchanged;
see [Engine CH-026 calibration history](GOAL_PROGRESS.md#L54870). CH-26 is an
already implemented opt-in SQL capability, so exclude the feature itself from
the unique behavior-preserving optimization count; future internal changes
must preserve predicate results, fallback, and index
refresh semantics while measuring sidecar memory and cold/warm costs. See
[CH-026 guide](SQL_TEXT_PHRASE.md) and
[benchmark](BENCHMARK.md#ch-026-sql-phrase-and-proximity-search).

### Backlog owner detail: CH-27 external dictionary cache

`CH-27` is the bounded source-value cache in `hatDictionary.Dictionary`; it
uses batch-deduplicated refresh, TTL, approximate-LRU entry/byte bounds, and
opt-in stale-on-error behavior. Focused tests cover refresh limits and eviction,
stale values with the source error, and invalid or missing keys. No non-test
in-repository caller of `hatDictionary.New` was found. The saved five-sample
one-key in-memory benchmark reports 91.89 vs. 186.4 ns/op serial (2.03x) and
57.33 vs. 98.16 ns/op parallel (1.71x), with cached hits at 0 B/op and 0
allocs/op versus 336 B/op and 2 allocations for direct source loads. It retains
16 logical bytes in the fixture and excludes network latency; this is an
opt-in API-level result, not a measured application-path gain. No CH-27-specific
failed implementation was found. The separate 2026-10-22 no-retry record for
five SQL vector `GROUP BY` key-cache prototypes concerns different code and
workloads; preserve those resource-regression closures without treating them
as CH-27 failures or reopening them. `C215` shares refresh/last-known-good
themes, while Engine `CH-049` is a separate SQL dictionary registry. See the
[CH-027 guide](CH027_EXTERNAL_DICTIONARY_CACHE.md),
[benchmark](BENCHMARK.md#ch-027-external-dictionary-cache), and
[focused tests](hat/hatDictionary/ch027_external_dictionary_test.go).

### Backlog owner detail: CH-30 map key/value subcolumn pruning

Backlog `CH-30` is implemented by `ColumnarMapColumn` and the optional
`ColumnarMapSubcolumnSourceResolver`; the SQL planner forwards canonical
`JSON_VALUE`, `JSON_QUERY`, and `JSON_EXISTS` paths. Paths must begin with an
object member, but may continue through nested objects or arrays. Root-array
paths fall back to the established row executor. Focused tests cover selected
path forwarding, parity with row execution, missing versus explicit `NULL`,
malformed column layouts, nested maps and arrays, and root-array fallback.
`CatalogResolver` only forwards the optional interface; no non-test in-repo
source adapter or application caller was found.

The saved CH-030 five-sample top-level `$.country` fixture compares reparsing a
4 KiB JSON row with a prebuilt selected map subcolumn. At 10,000 rows it reports
6.59 ms versus 233.47 ms (35.4x), 7.02 MB versus 111.22 MB (15.9x less heap),
and 77,048 versus 164,042 allocations (2.13x fewer). This is synthetic
resolver/API evidence, not an application-path result. Engine `CH-045` extends
planner support to nested paths: its separate three-sample 10,000-row fixture
reports 11.05 ms versus 307.88 ms (27.9x), 7.02 MB versus 115.18 MB (16.4x
less), and 77,053 versus 208,104 allocations (2.70x fewer). That benchmark
temporarily restores the prior one-segment planner for its before arm and uses
a prebuilt nested map for the after arm; it does not measure a storage adapter
or a default application path.

No CH-30-specific failed implementation was found. The CH-045 repeated map
column-validation candidate is a distinct optimization and closed before
candidate timing because unchanged-source controls were unstable; do not repeat
its schedule unchanged. FTS-011 is also distinct: it targets multi-path
top-level `JSON_EXISTS`, and its v5/v6 unchanged-source schedules closed before
candidate timing on resource and runnable-count gates. Do not retry those
schedules unchanged or use CH-030's single-path benchmark as evidence for
FTS-011. Product `CH-U20` is the broader late-materialization family; Engine
`CH-044`/`CH-045`, Backlog `CH-31`, and Round 2 `C248` cover typed scalar or
dynamic JSON projection with different shapes. No exact Tarantool, FTS, or
Redpanda owner was found. See the [CH-030 guide](CH030_MAP_SUBCOLUMNS.md),
[nested-path guide](CH045_NESTED_MAP_SUBCOLUMNS.md),
[benchmark](BENCHMARK.md#ch-030-map-keyvalue-subcolumn-pruning), and
[nested benchmark](BENCHMARK.md#ch-045-nested-map-subcolumn-pruning-2026-09-21).

### Backlog owner detail: CH-31 automatic typed JSON subcolumns

Backlog `CH-31` is the opt-in scalar-path promotion layer built on
`hatSql.JSONSubcolumnAutoMaterializer`. Entries are scoped by source, field,
and canonical path, and tagged with a source generation; generation changes
prevent stale-column reuse. The public `hatCache.HatTrie` method
`ConfigureSQLJSONSubcolumnAutoMaterializer` connects the materializer to
`ResolveSQLColumnarJSONSubcolumns`, while cold, stale, oversized, incompatible,
and unsupported paths keep the existing fallback.
The default is disabled; configured defaults bound promotion to three
observations, 64 entries, 1,048,576 rows per path, and 64 MiB of estimated
retained payload. The `HatTrie` resolver is a real library integration, but no
non-test in-repository caller of its configuration method was found.

Focused coverage includes promotion thresholds and generations, row alignment,
missing-versus-`NULL` behavior, mixed-type rejection, limits, eviction,
invalidation, SQL fallback, and the `HatTrie` adapter's update invalidation.
The CH-031 five-sample 4,096-document query fixture reports 9.30 ms, 7.28 MB,
and 90,138 allocations for the row-source path versus 2.37 ms, 1.71 MB, and
30,508 allocations with a typed subcolumn (3.92x faster, 4.27x less heap,
2.95x fewer allocations). One-time materialization costs 2.87 ms, 2.59 MB, and
40,955 allocations and must be amortized. The separate CH-031 microbenchmark's
large cached `Observe`/`Lookup`/`ResolveBatch` ratios compare primitive reuse
with rematerializing the same fixture on every call; they are not end-to-end
query speedups.

Engine `CH-044` supplies the `HatTrie` dynamic-subcolumn adapter. Its separate
two-path 4,096-document fixture reports 13.90 ms, 8.82 MB, and 118,885
allocations disabled versus 3.29 ms, 2.01 MB, and 36,927 allocations enabled
(4.22x faster, 4.39x less heap, 3.22x fewer allocations), with 134,058
estimated retained typed bytes. This is opt-in adapter evidence; no application
configuration caller exists in the checkout. Product `CH-U20` is the broader
late-materialization family, while Round 2 `C248` covers variant/JSON
projection and `M046`/`M047` reuse typed paths for distinct Top-N and grouping
query shapes. CH-045 map-subcolumn pruning is a separate map layout. Engine
`CH-031` means persistent SQL query log and is a numeric-ID collision, not this
Backlog item.

CP4241 tests parsing a normalized path once inside MaterializeJSONSubcolumn.
This affects construction in observeCanonicalLocked before cache insertion.
On 4,096 text documents it saved 4,095 allocations. No cache-hit or query
speedup follows from that count. Adoption awaits matched timing and heap
checks. Keep the public single-document JSONPathValue scratch attempt
closed after its November unchanged-source failure.

The test-only `ResolvePromotedBatch` canonical-key reuse candidate is closed:
its one-path current/candidate arms spread 11.689%/7.427% and paired spread
19.846%, beyond the 5% gates. The apparent 5.48% median improvement is
unqualified; bytes and allocations matched at 752 B/op and 4 allocs/op, but the
separate two-/four-path candidate and CH-044 gates never ran. A later
control-first v2 schedule also closed after same-source controls exceeded the
spread limits. No production code changed. Do not retry either schedule
unchanged. FTS-011's dynamic-map existence scan is a separate predicate
workload; no exact FTS, Tarantool, or Redpanda owner for automatic typed-scalar
promotion was found. See the [automatic-promotion guide](CH031_AUTOMATIC_TYPED_JSON_SUBCOLUMNS.md),
[typed-subcolumn guide](CH031_TYPED_JSON_SUBCOLUMNS.md),
[CH-031 benchmark](BENCHMARK.md#ch-031-typed-json-subcolumns),
[promotion benchmark](BENCHMARK.md#ch-031-automatic-typed-json-subcolumn-promotion),
and [CH-044 benchmark](BENCHMARK.md#ch-044-json-dynamic-subcolumns).

### Backlog owner detail: CH-36 SQL aggregate combinators

Backlog `CH-36` is the explicit SQL surface for `*_IF`, `*_OR_NULL`, and
`*_STATE`/`*_MERGE`. Product `CH-U44` directly overlaps on filtered built-in
state and merge forms; `CH-U03` covers versioned aggregate-state wire frames,
while Round 2 `C223` and its subitems cover HLL, Count-Min, and t-digest state
transfer. These codec and sketch contracts are related, but they do not replace
the SQL combinator surface. Engine `CH-036` is the unrelated `ASOF JOIN` ID;
Engine `CH-038` is the adjacent grouped columnar `OR_NULL` fast path.

The built-in SQL evaluator handles state/merge names and composes `_IF` with
`FILTER (WHERE ...)`. The HAST v1 state envelope validates kind, flags, count,
length, and trailing bytes. `SUM_STATE` and `SUM_MERGE` are explicit SQL calls;
their saved 1,024-row comparison reports 291,400 ns/op, 584,922 B/op, and
3,095 allocs/op for state creation versus 334,424 ns/op, 610,564 B/op, and
3,103 allocs/op for the existing `SUM` control. The 17-byte state is 482x
smaller than the benchmark's 8,192 scalar input bytes, but that comparison
excludes transport and surrounding protocol overhead. `SUM_MERGE` measures
54.53 ns/op, 32 B/op, and two allocations for one state. The separate
`SQLAggregateCombinatorRegistry` is caller-owned; no non-test in-repository
caller was found.

`SUM_OR_NULL` on 4,096 rows measured 1.19x faster than its control rerun,
1.06x lower allocated bytes, and 13 fewer allocations. This explicitly named
result preserves ordinary `SUM` behavior and is not a default-path speed claim;
the benchmark guide says CPU is machine- and workload-dependent. Focused SQL
coverage lives in `ch036_aggregate_state_test.go`,
`ch036_aggregate_or_null_test.go`, and `chu44_aggregate_combinator_test.go`;
the grouped columnar path also has `ch038_or_null_columnar_test.go`. No
CH-36-specific failed implementation was found. Keep the adjacent C223 t-digest
centroid-bound issue and CH-U44 filtered-state comparison scoped to their own
workloads; neither is a rejection of the base CH-36 SQL state/merge forms.
See [aggregate combinator behavior](AGGREGATE_COMBINATORS.md),
[CH-036 state measurements](BENCHMARK.md#ch-036-sql-aggregate-state-and-merge),
and [CH-036b OrNull measurements](BENCHMARK.md#ch-036b-sql-aggregate-ornull).

### Backlog owner detail: CH-37 argMin/argMax aggregate states

Backlog `CH-37` maps directly to Engine `CH-040` argMin/argMax aggregates and
Round 2 `C224` arg-extreme states. Product `CH-U44` overlaps on filtered
`*_STATE_IF`/`*_MERGE_IF` forms. Engine `CH-037` is the unrelated `ARRAY JOIN`
ID; its physical expansion work is not this aggregate owner. No matching FTS,
Tarantool, Materialize I/O, or Redpanda catalog row was found.

The implementation is owned by `hat/hatSql/arg_extreme_state.go` and its SQL
integration in `query.go`. The focused state, codec, collation/tie, malformed
input, and filtered-combinator coverage lives in
`ch037_arg_extreme_state_test.go`, `ch037_arg_extreme_state_codec_test.go`,
and `chu44_aggregate_combinator_test.go`. On the saved 1,024-row fixture,
`ARGMAX_STATE` took 404,659 ns/op, 699,722 B/op, and 4,119 allocations versus
235,739 ns/op, 346,209 B/op, and 2,063 allocations for ordinary `ARGMAX`;
the emitted state was 25 bytes. `ARGMAX_MERGE` took 100.9 ns/op, 56 B/op, and
three allocations per state. This measures state construction/merge without
network transport; it does not show a faster default aggregate path. State
transfer can still reduce a partial input to one winner, but no transport-level
workload was measured here. No separate failed CH-37 implementation was found,
and this row alone does not nominate another behavior-preserving production
change. See [aggregate state behavior](AGGREGATE_COMBINATORS.md) and the
[CH-037 state benchmark](BENCHMARK.md#ch-037-argmin-argmax-aggregate-state).

### Backlog owner detail: CH-38 bitmap aggregates and set operations

Backlog `CH-38` maps to SQL `BITMAP_AGG`, `BITMAP_COUNT`, `BITMAP_CONTAINS`,
`BITMAP_OR`, `BITMAP_AND`, and `BITMAP_XOR`. Product `CH-U17` uses an adaptive
bitmap representation for literal `IN` sets, while Tarantool `TR-26`/`TT-022`
and Round 2 `T221` cover value-to-row membership indexes; these share bitmap
machinery but have different query owners. FTS-003 intersection counting and
FTS-005 posting-block seeking are related substrate work, not this SQL
aggregate surface. Engine `CH-038` is aggregate combinators, a numeric
collision; it is not the Backlog `CH-38` bitmap row. No exact Materialize I/O
or Redpanda owner was found.

The current SQL value is `hatSql.SQLBitmap`, backed by
`hatDataStructure.RoaringBitmap`, and its implementation lives in
`hat/hatSql/bitmap_aggregates.go`. `bitmap_aggregate_test.go` covers aggregate
range/type validation, membership, union/intersection/XOR results, JSON
encoding, and grouped queries; the implementation skips NULL inputs. The saved
16,384-row/64-group/4,096-value
comparison measured `BITMAP_COUNT(BITMAP_AGG(value))` at 10,930,271 ns/op,
15,521,877 B/op, and 83,123 allocations versus `GROUP_UNIQ_ARRAY(value)` at
21,833,893 ns/op, 16,124,711 B/op, and 82,867 allocations: 2.00x lower CPU,
3.7% fewer bytes, and 0.3% more allocations. JSON still exposes sorted values.
This measures bitmap cardinality aggregation, not an end-to-end FTS or
storage-index gain. `BITMAP_OR`/`AND`/`XOR` do not have a separate saved
performance comparison; the current SQL helper copies input values and adds
members into a new result, so a direct container-operation path is only a
candidate for a separate parity and matched-benchmark screen. No failed
implementation for this SQL aggregate/set-operation owner was found; prior
Roaring membership and intersection attempts belong to different owners. The
old Engine `CH-038` `OR_NULL` compilation deferral is also a different,
numerically colliding owner and is not bitmap evidence. See the
[CH-038 bitmap benchmark](BENCHMARK.md#ch-038-sql-bitmap-aggregates).

The current local selective candidate keeps `BITMAP_OR` on the existing path
and streams `BITMAP_AND`/`BITMAP_XOR` container members. Its expanded focused
correctness target passed exact benchmark parity, reference set semantics over
container shapes, and smaller-operand intersection (`hat/hatSql`, 0.019s);
this is correctness evidence only. CP4347 supersedes the earlier load
deferral. Schedule 002 closed after 180 unchanged-source samples.
Dense OR, sparse AND and mixed XOR missed the paired stability gate.
No candidate timing ran. Preserve the baseline and the closed receipt.

### Backlog owner detail: CH-39 automatic exact/approximate distinct state

Backlog `CH-39` is the SQL `AUTO_COUNT_DISTINCT` policy: retain exact
canonical JSON keys below the configured exact limit (default 1,024), then
promote to HyperLogLog. Engine `CH-039` streams approximate aggregates but
does not make this exact-versus-approximate choice. Product `CH-U42` provides
approximate distinct state/merge forms, and Round 2 `C223` covers mergeable
approximate sketch states; neither adds this selection policy. Product
`CH-U17` selects literal `IN`-set representations, a different exact-membership
owner. No exact FTS, Tarantool, Materialize I/O, or Redpanda counterpart was
found.

The owner is `hat/hatSql/auto_distinct.go`; `auto_distinct_test.go` covers
canonical JSON-key parity, mixed/custom-marshaled values, exact-limit
promotion, errors, and materialized/streamed behavior. On 10,000 rows with 64
distinct values, `AUTO_COUNT_DISTINCT` was 5.0% slower than
`APPROX_COUNT_DISTINCT`, with 2.7% fewer bytes and 10 more allocations. At
10,000 distinct values, promoted HLL was 0.9% slower with 4.0% more bytes and
14 more allocations. This is an exactness/state-bound feature, not a general
speedup.

The separate raw-string exact-state optimization passed correctness and was
measured 71.0% faster for the exact low-cardinality case, but its promoted-HLL
case added 2,095 B/op and 129 allocations, failing the preregistered
zero-increase resource gate. The prototype was fully rolled back; no
production code from that attempt remains. Do not retry that implementation
unchanged. Engine `CH-039` grouped approximate streaming remains a separate
host-gated executor proposal, not a continuation of this rejected state-key
change. See the [CH-039 benchmark](BENCHMARK.md#ch-039-automatic-distinct-state-selection)
and [rollback record](GOAL_PROGRESS.md#cp3514--ch-039-raw-string-candidate-rejection-and-rollback--2026-12-16).

### Backlog owner detail: CH-40 GK and t-digest percentile variants

Backlog `CH-40` compares the existing GK-style `APPROX_PERCENTILE` with the
opt-in SQL `APPROX_TDIGEST_PERCENTILE`. Product `CH-U43` adds t-digest state
and merge syntax, and Round 2 `C223d` owns the compact HAG1 t-digest state
codec; those transfer APIs are related but are not query-percentile timing
results. Engine `CH-039` covers global streaming approximate aggregates,
while Engine `CH-040` is the unrelated argMin/argMax numeric collision.
Materialize `MZ-040` is an importable exact weighted order-statistics
operator with automatic SQL planner wiring still open, not an approximate
GK/t-digest sketch. FTS-018's term-bucket `select_nth` is adjacent without an
FTS percentile collector; no exact Tarantool or Redpanda percentile owner was
found.

The SQL aggregate uses `hat/hatSql/approx_aggregate.go`; focused query coverage
is in `tdigest_aggregate_test.go`. On the saved 10,000-row, tail-heavy p99
fixture, GK measured 2,935,121 ns/op, 17,528 B/op, and 36 allocations, while
t-digest measured 3,946,271 ns/op, 35,200 B/op, and 38 allocations: 1.34x
slower and 2.01x the bytes. In a separate adversarial p99.9 case, GK returned
10,900,000 against an exact 1,000,000 while t-digest returned 1,000,000. This
is an accuracy tradeoff and remains opt-in, not a general speed optimization.
Round 2 `C223d` also records a 65,536-value centroid-bound mismatch in its
wire-state path; keep that codec correctness issue separate from SQL query
percentiles and do not infer a query-performance regression from it. No new
behavior-preserving speed candidate is selected from this row. See the
[SQL percentile guide](SQL_TDIGEST_PERCENTILE.md),
[query benchmark](BENCHMARK.md#ch-040-t-digest-percentile), and
[C223d codec record](BENCHMARK.md#ch-063-compact-mergeable-tdigest-aggregate-state).

### Backlog owner detail: CH-41 bounded `GROUP_ARRAY`

Backlog `CH-41` is the literal-bounded SQL form `GROUP_ARRAY(value, limit)`.
It keeps the first `limit` values after `FILTER` and stops evaluating later
rows; one-argument `GROUP_ARRAY` remains unbounded. Engine `CH-041` is
`GROUPING SETS`/`ROLLUP`/`CUBE`, an unrelated numeric collision. No exact
Product Idea Gaps, Round 2, FTS, Tarantool, Materialize I/O, or Redpanda owner
was found.

The owner is `sqlAggregateCollectionValues` in
`hat/hatSql/aggregate_collections.go`; `aggregate_collection_test.go` covers
ordered bounded output, filtered output, zero limit, and invalid limit forms.
On the saved 16,384-row one-group fixture, `GROUP_ARRAY(value, 16)` measured
10,666,839 ns/op, 19,495,764 B/op, and 65,615 allocations versus unbounded
`GROUP_ARRAY(value)` at 11,848,019 ns/op, 21,591,538 B/op, and 81,984
allocations: 1.11x faster, 9.7% fewer bytes, and 20% fewer allocations. The
filtered bounded form measured 1.26x lower CPU, 16.8% fewer bytes, and 33.3%
fewer allocations against the final unbounded filtered control; this control
isolates avoiding a temporary filtered-row slice and is not the pre-feature
baseline. This is an explicit bounded API result, not a speed claim for
unbounded arrays. No CH-41-specific failed implementation was found. See the
[collection aggregate tests](hat/hatSql/aggregate_collection_test.go) and
[CH-041 bounded collection benchmark](BENCHMARK.md#ch-041-bounded-group_array).

### Backlog owner detail: CH-42 window-frame exclusion

Backlog `CH-42` adds `EXCLUDE CURRENT ROW`, `EXCLUDE GROUP`, `EXCLUDE TIES`,
and `EXCLUDE NO OTHERS` to window frames. Engine `CH-042` is storage-aware
sampling, an unrelated numeric collision. Product `M-U06` covers differential
`ROWS`/`RANGE` frame updates and is adjacent; Round 2 `C225` covers incremental
window-frame state for repeated ordered windows, also adjacent. Neither owns
these SQL exclusion clauses. No exact FTS, Tarantool, Materialize I/O, or
Redpanda row was found.

The parser and executor live in `hat/hatSql/query.go`; frame membership is
handled by `sqlWindowFramePositionIncluded` and `sqlWindowRowsPeers`. Tests in
`window_exclusion_test.go` cover current-row, group and ties exclusion,
`NO OTHERS`, unknown-mode rejection, and `ARGMAX`. The saved 2,000-row,
10-row-frame benchmark measured the default control at 2,763,366 ns/op before
and 2,757,736 ns/op after (1.00x); explicit `EXCLUDE CURRENT ROW` measured
3,008,585 ns/op and 6 fewer allocations. The explicit mode performs its
requested membership check, while default frames bypass it. This is an
additive SQL capability and its cost is not a behavior-preserving optimization
result. No CH-42-specific failed implementation or rollback was found. See the
[window-frame contract](SQL_WINDOW_FRAME_EXCLUSION.md) and
[benchmark history](BENCHMARK.md#ch-042-window-frame-exclusion).

### Backlog owner detail: CH-44 interval join maintenance

Backlog `CH-44` and Backlog `MZ-29` refer to the same
`hatSql.IncrementalIntervalJoin` owner and must count as one implementation.
Backlog `MZ-28` is the separate `SQLTemporalIntervalArrangement` owner; its
temporal arrangement queries are related but do not share this join state.
Engine `MZ-029` is a spillable-arrangement row, an unrelated numeric collision;
Engine `MZ-030` is a general differential join maintainer without this interval
index. Product `CH-U46` and Engine `CH-036` cover point-in-time ASOF matches,
while Product `M-U33` covers as-of retention; none owns overlap-based interval
maintenance. Round 2 `M250` waits for both input frontiers, and Materialize I/O
`MIO-001` is an application-managed out-of-core buffer pool. FTS `FTS-004`
proposes range docsets for posting intersections, `FTS-034` merges segment
aggregation results, and
Redpanda `RPD-010` concerns remote-object byte ranges. These are adjacent
mechanisms, not interval-join owners. No exact Tarantool interval-join row was
found.

`hat/hatSql/m029_incremental_interval_join.go` defines the public API; a
non-test search found no caller outside its implementation file. Focused tests
cover weighted overlap, replacement and atomic validation, row cloning, and a
randomized reference. The saved CH-044 benchmark compares the former sorted
slice/prefix-rebuild bucket with the current embedded-metadata treap for 2,048
interval additions: 4.46x lower median time, 13.19x fewer cumulative B/op, and
1.25x fewer allocations. This is API-level maintenance evidence, not an
end-to-end current-caller gain or retained-heap measurement. No CH-44-specific
failed implementation or rollback was found; do not repeat the saved
comparison unchanged. See [CH-044 benchmark history](BENCHMARK.md#ch-44-interval-join-maintenance),
[CH-44 interval-join notes](CH044_INTERVAL_JOIN_MAINTENANCE.md), and
[MZ-29 incremental-join notes](MZ029_INCREMENTAL_INTERVAL_JOIN.md).

### Backlog owner detail: CH-45 global join broadcast planning

Backlog `CH-45` maps to the caller-owned
`hatSql.GlobalJoinBroadcastPlanner`. It caches bounded fingerprint, epoch, and
shape metadata and reports whether a caller should materialize one small
`GLOBAL IN`/`GLOBAL JOIN` result for worker fanout or execute per worker. The
planner performs no remote query, transport, payload retention, or SQL
execution; a non-test search found no in-repository caller outside its
definition file. Tests cover epoch-aware reuse, large-result fallback,
validation, and bounded invalidation.

The saved eight-worker benchmark measures local bookkeeping only: naive
per-worker accounting is 2.681 ns/op, a cached plan hit 39.10 ns/op, and a cold
plan 117.0 ns/op, all with zero allocated bytes and allocations. It does not
measure remote database work, network transfer, serialization, or the caller's
payload lifecycle. Keep this as an opt-in integration primitive, not a
current-path optimization result. Reopen only with a concrete consumer and an
end-to-end workload that includes repeated remote work and fanout costs.

Engine `MZ-031` includes build-side broadcast in a skew-aware exchange policy,
but automatic planner/executor integration remains future work. Product
`T-U14` concerns virtual-shard bucket migration, Round 2 `M240` adds diagnostic
exchange topology, and Redpanda `RPD-029` coalesces identical in-flight
remote-part reads. These are adjacent mechanisms with different ownership or
effects. No exact FTS, Tarantool, or Materialize I/O execution owner was found.
No CH-45-specific failed candidate or rollback was found; do not repeat the
saved bookkeeping comparison unchanged. See
[CH-045 benchmark history](BENCHMARK.md#ch-045-global-in-global-join-broadcast-planning)
and [CH-045 planning notes](CH045_GLOBAL_JOIN_BROADCAST_PLANNING.md).

### Backlog owner detail: CH-46 Kafka table source

`hatSql.KafkaTableSource` is a dependency-free `SourceResolver` adapter, not a
Kafka client. The application supplies `KafkaTableConsumer.Poll`/`Commit` or
drives `ApplyBatch` itself. It atomically applies decoded upserts/tombstones,
tracks the last applied offset per partition, suppresses replayed transaction
IDs, and lets the caller snapshot/restore rows, offsets, and replay markers.
`ConsumeOnce` commits consumer offsets only after local application succeeds;
the application still owns snapshot persistence and broker integration. A
non-test search found no in-repository constructor or consumer call site beyond
the type's implementation and documentation examples.

Focused tests cover batch application and resolver order,
`TestKafkaTableSourceReplayAndFailedBatchAreSafe`, snapshot/restore with
consumer commit ordering, invalid topic/batch rejection, and offset zero. The
saved five-sample CH-046 benchmark applies 10,000 records in one partition
with one row ownership copy per record. Per-message offset tracking measured
4.43 ms, 3.81 MB, and 20,253 allocations; the batched durable source measured
4.52 ms, 4.15 MB, and 20,283 allocations (1.02x CPU, 1.09x bytes, 1.00x
allocations). This is a small cost for atomic decode/apply and replay safety,
not a throughput improvement. The separate internal `MZ-016` Kafka checkpoint
benchmark measures normal apply at 4,796 ns/op, 2,800 B/op, and 36 allocations
versus checkpointed apply at 5,992 ns/op, 3,728 B/op, and 49 allocations
(1.25x CPU and 1.33x bytes); its checkpoint store is a no-op test double and
does not include durable-store I/O. This benchmark label is distinct from
Engine Ideas `MZ-016` source-schema evolution.

Product `M-U03` is the closest external-source overlap: it pages authenticated
Kafka/PostgreSQL/CDC snapshots and atomically publishes a resolver snapshot,
while CH-46 applies live per-partition record batches to one key-backed SQL
table. `M-U04` coordinates multiple source snapshots and `M-U19` groups
cross-relation source transactions; these remain different owners. Engine
`MZ-013` checkpoints source offsets with a command-journal sequence,
`MZ-014` consolidates upserts/tombstones, and `MZ-015` normalizes CDC
envelopes; they are related components, not duplicate Kafka table adapters.
Round 2 `M228` is the closest exactly-once restart proposal, but its new
command-journal API has no current-primary caller and its branch benchmark
measured 1.04x CPU time, 11.17x bytes, and 9.75x allocations against the
historical control. Keep its older stale-`Restore` failure attached to that
proposal and do not retry it unchanged. `C249` only inspects offsets without
committing a consumer position. Materialize I/O `MIO-002` parallelizes initial
source snapshots by Kafka topic partition and is deduplicated under MZ-017;
it does not own live source consumption. Redpanda `RPD-001` batches writes,
while `RPD-004` reconciles durable remote fragments; neither owns Kafka offset
application. FTS has no exact source-consumer owner; FTS-029 concerns text-index
mutation batching instead.

No CH-046-specific failed performance candidate was found. CH-46 itself adds
an opt-in source and checkpoint contract, so exclude it from the
behavior-preserving optimization count. Any future change must preserve
atomic failure behavior, replay and offset ordering, snapshot compatibility,
and the caller's broker-commit boundary. See [CH-046 guide](CH046_KAFKA_TABLE_SOURCE.md),
[CH-046 benchmark](BENCHMARK.md#ch-046-kafka-table-source), and the [M228
screen](BENCHMARK.md#m228-exactly-once-source-restart-new-api-screen).

### Backlog owner detail: CH-47 S3 and URL table functions

`hatSql.RemoteTableFunctionResolver` adds opt-in `url()` and `s3()` SQL table
functions for bounded CSV, JSON, and NDJSON objects. A caller may request one
byte range; the response must honor a non-zero range and contain complete
records. Response and decoded-row limits are validated, credentials in URL
strings are rejected, redirects are disabled by default, and a custom HTTP
client owns authentication and deployment-specific host policy. Ordinary
sources and unknown table functions delegate to the base resolver. No
non-test in-repository constructor or query caller was found.

Focused tests cover ranged CSV plus resolver delegation, S3-style NDJSON,
unsafe URL rejection, and S3 path traversal. The saved five-sample in-process
HTTP benchmark uses a 2,048-row CSV object: decoding the full 31,667-byte
object measured 981,341 ns/op, 986,640 B/op, and 12,343 allocations; decoding
the first 256 rows from a 3,739-byte range measured 139,174 ns/op, 125,721
B/op, and 1,587 allocations. This is 7.05x faster with 8.47x fewer response
bytes, 7.85x fewer allocated bytes, and 7.78x fewer allocations. The cases
return 2,048 versus 256 rows, so these ratios illustrate work saved for a
caller requesting only 256 rows, not a same-result decoder speedup. Network
latency is excluded, and no in-repository caller was found.

Product `CH-U21` streams JSONEachRow and CSV into `ExternalTables`; it shares
formats but does not retrieve URL/S3 byte ranges. Engine `CH-047` is the
numeric-collision parallel-format parser, which operates on supplied input
bytes and leaves streaming defaults unchanged. Round 2 `C243`/`C244` concern
whole-part read-through and checksum-based local reuse. Materialize I/O
`MIO-002` is initial source snapshot parallelism by Kafka partition, a
different owner. Redpanda `RPD-010` asks for ranged remote-SST chunks and
`RPD-015` for bounded chunk caching: CH-47 performs one caller-specified
HTTP/S3 range but does not expose chunk caching or concurrent range fills.
The RPD notes now record this partial overlap precisely. FTS has no exact
remote table-function owner; FTS-029 batches text-index updates.

No CH-47-specific failed performance candidate was found. Round 2 C243's
per-miss checksum attempt was about 3.6x slower and rolled back, but that is a
separate whole-part cache change; do not transfer it to CH-47 or retry it
unchanged. CH-47 itself adds opt-in SQL table-function behavior and is not a
behavior-preserving optimization. Any future internal change must retain
range response validation, complete-record boundaries, response/row limits,
redirect and credential handling, and base-resolver delegation. See the
[CH-047 guide](CH047_REMOTE_TABLE_FUNCTIONS.md),
[benchmark](BENCHMARK.md#ch-47-s3-and-url-table-functions), and
[Redpanda RPD-010/015 dispositions](REDPANDA_IDEAS.md).

### Backlog owner detail: CH-48 external-format schema inference

`hat/hatSql/external_schema.go` owns the bounded, opt-in
`InferExternalSchema`, `InferExternalJSONSchema`,
`InferExternalNDJSONSchema`, and `ExternalTables.InferSchema` APIs. They return
sorted RowBinary-compatible columns, mark missing/null fields nullable,
preserve JSON integers with `UseNumber`, and conservatively use JSON for mixed
types unless numeric promotion is explicitly enabled. No non-test in-tree
caller was found; existing imports do not invoke inference.

Focused tests cover scalar type mapping, numeric promotion, conservative mixed
type fallback, large JSON integers, empty and malformed input, row/column/byte
bounds, NDJSON, and registered-table inference. The saved five-sample
256-row JSON comparison reports `ParseJSONRows` at 597,121 ns/op,
231,361 B/op, and 6,573 allocations versus parse-plus-inference at
636,052 ns/op, 242,041 B/op, and 6,923 allocations (1.07x CPU, +4.6% bytes,
+5.3% allocations). Inference over already-decoded rows is 44,572 ns/op,
368 B/op, and 2 allocations, with no pre-feature baseline. The JSON overhead
is paid only by callers explicitly requesting the new API; this is not an
existing-path speedup.

Product `CH-U21` shares external JSON/CSV formats but owns streaming import;
`M-U02` plans schema compatibility and `M-U40` admits registered versions,
neither infers types from sampled rows. Engine `CH-048` is the numeric-collision
predicate-kernel family, while Engine `MZ-016` checks source-schema evolution.
Round 2 `M229` is adjacent typed changefeed evolution, not inference: its
proposal let an incompatible later `x:string` reach a typed subscriber after
accepting a missing `x:int64`; do not retry that exact proposal unchanged.
Backlog `MZ-49` quarantine validates rows against caller-supplied columns and
does not infer them. Materialize I/O `MIO-001`/`MIO-002` concern disk-resident
arrangements and parallel source snapshots. No exact FTS or Redpanda
schema-inference owner was found.

No CH-48-specific failed performance candidate was found. CH-48 adds an
explicit planning helper rather than improving an existing behavior path, so
exclude it from the behavior-preserving optimization count. Future changes
must preserve bounded input handling, deterministic columns, exact integer
decoding, nullable rules, conservative fallback, and opt-in numeric-promotion
precision tradeoffs. See the [CH-048 guide](CH048_EXTERNAL_SCHEMA_INFERENCE.md)
and [saved benchmark](BENCHMARK.md#ch-048-external-schema-inference).

### Backlog owner detail: CH-49 encrypted object-store backups

`hat/hatBackup.ObjectStoreTarget` owns opt-in AES-256-GCM chunked payload
encryption and an authenticated manifest envelope. The key ID is recorded in
the encrypted manifest envelope so a configured keyring can restore older
backups after new backups switch to an active key. The historical
`NewObjectStoreTarget` remains plaintext-compatible; an encryption-enabled
target can also restore legacy bundles. Retired keys must remain available
while retained backups depend on them. No non-test in-tree constructor caller
was found.

Focused tests cover an encrypted backup/restore across key rotation, plaintext
manifest and payload hiding, wrong-key rejection before restore publication,
tampered and trailing-byte rejection, legacy bundle restore, and invalid
keyrings. The saved five-sample in-memory object-store benchmark uses the same
10,240-byte payload for each paired mode. Backup measured 53,477 ns/op,
40,263 B/op, and 76 allocations unencrypted versus 57,976 ns/op, 77,828 B/op,
and 94 allocations encrypted (1.08x CPU, 1.93x transient bytes, 1.24x
allocations). Restore measured 1,672,541 ns/op, 52,900 B/op, and 122
allocations versus 1,728,067 ns/op, 78,397 B/op, and 139 allocations
(1.03x CPU, 1.48x transient bytes, 1.14x allocations). The fixture stores
40 extra bytes (0.39%); the in-memory store excludes network latency. These
are the intended authentication and encryption costs, not a speedup claim.

Product `CH-U50` and Engine `CH-022` bind manifests to backup files and
incremental boundaries but do not encrypt them. Product `M-U50` adds
frontier-based backup validation. Product `T-U35` and Backlog `TR-08` share
the authenticated AES-GCM/key-rotation mechanism in journal frames, a
different wire format and restore owner. Engine `TT-008`/`TT-009` and Round 2
`C241` cover incremental chains, checksums, and content-addressed chunks;
`C241` reuses this object-store encryption configuration and includes key
identity in physical content addressing so rotated keys do not reuse old
ciphertext. Count the crypto implementation once, separate from chunk
deduplication. Materialize I/O `MIO-001`/`MIO-002` cover arrangement residency
and parallel initial snapshots, not backup encryption. Redpanda `RPD-002`
concerns remote upload windows and `RPD-004` concerns remote-run lifecycle;
neither adds backup key rotation. No exact FTS encryption owner was found.

No CH-49-specific failed performance candidate was found. This is an opt-in
security capability with intentional CPU and transient-allocation cost, not a
behavior-preserving optimization; exclude it from the optimization count.
Future changes must preserve authentication-before-publication, per-object
nonces, path-bound frame authentication, encrypted manifest metadata,
legacy-restore compatibility, and access to retained key IDs. Local tar/Pebble
backup bundles remain outside this feature. See the [CH-49 guide](BACKUP_ENCRYPTION.md)
and [saved benchmark](BENCHMARK.md#ch-49-encrypted-object-store-backups).

### Backlog owner detail: CH-50 SQL RowBinary streaming import and export

`hatSql` owns the self-describing `HRS1` stream reader/writer, and
`hat/hatCache/monitoring.go` exposes it through normal HTTP entry points:
`/api/sql` selects binary output only when the client advertises
`application/x-hatrie-rowbinary`, while `/api/sql/import` accepts bounded
binary inserts. `ExecuteSQLRowBinaryInsert` applies bounded atomic batches;
earlier successful batches can remain applied if a later batch fails. The
embedded client iterator also consumes rows incrementally. NDJSON remains the
default response, and its `q=0`, empty-result schema, row ordering, truncation
errors, auth/RBAC, write protection, maintenance mode, and body-size checks
are part of the interface.

Focused tests cover typed and nullable values, empty and truncated streams,
content negotiation, the Go client iterator, import batch atomicity and
failure behavior, conversion of scalar types, monitoring authorization and
body limits, and compatibility with NDJSON. The saved same-result benchmark
encodes 2,048 rows: NDJSON measured 1,890,697 ns/result, 187,007 wire bytes,
1,035,890 B/op, and 20,516 allocations; opt-in RowBinary measured 355,768
ns/result, 63,843 wire bytes, 228,729 B/op, and 5,912 allocations (5.31x
faster, 2.93x smaller, 4.53x fewer allocated bytes, 3.47x fewer allocations).
A separate same-payload decoder comparison shows the existing materialized
RowBinary decode is 2.23x faster than incremental streaming and allocates
1.01x more bytes; that is the bounded-consumption tradeoff, not an end-to-end
streaming win. The 10,000-row import benchmark includes cache writes and has
no decode-only baseline, so do not compare its 17.44 ms directly with decode
times.

Product `CH-U21` streams CSV/JSONEachRow into external tables, an adjacent
input-format path. Engine `CH-046` provides an opt-in native typed-block
protocol with a different media type and framing; Engine `CH-050` named
settings is a numeric collision. Round 2 `C247` adds adaptive numeric codecs,
not the SQL HTTP contract. Tarantool `TR-018` is a borrowed RowBinary decoder
with a stricter field-lifetime contract; its 2.94x codec result does not
measure this route or cache-write import. Materialize I/O `MIO-001`/`MIO-002`
cover arrangement residency and source snapshots. No exact FTS or Redpanda
SQL RowBinary owner was found.

No CH-50-specific failed candidate was found. This adds an opt-in protocol
and import surface, so the HTTP comparison is not a behavior-preserving
optimization of existing defaults. Keep it out of the eligible optimization
count. Any future internal optimization must preserve the HRS1 wire contract,
incremental error reporting, batch boundaries, and NDJSON/default compatibility.
See the [CH-050 guide](CH050_SQL_ROW_BINARY_STREAM.md), [stream benchmark](BENCHMARK.md#ch-050-http-sql-rowbinary-streaming), and [import measurements](BENCHMARK.md#ch-050-rowbinary-bulk-import).

### Backlog owner detail: CH-51 low-cardinality string columns

`hatDataStructure.LowCardinalityStringColumn` is an opt-in immutable string
column with a sorted dictionary and packed row codes. `Build` remaps codes
after sorting, `CountCodes` provides dense group counts, and `HLC1` marshal /
unmarshal is deterministic and bounded. `MaxDistinctValues` defaults to 4,096;
there is no automatic SQL planner admission. A non-test repository search
found no constructor or consumer outside the implementation itself.

Focused tests cover sorting and NULL parity, distinct-count admission and its
default, one/two/four-byte code-width boundaries, and binary round-trip plus
corruption rejection. The saved five-sample 100,000-row/64-value benchmarks
show a clear workload split: building is 1.89x slower but retains 27.5x less
memory; dense code-count grouping is 1.77x faster and uses 18.2x fewer bytes,
while the per-row code-map grouping variant is 1.79x slower despite 4.0x
fewer bytes. Binary encoding is 1.13x faster and 12.9x smaller. At 20,000
rows/20,000 distinct values, build is 9.65x slower, retains about 7.1% more
memory, and allocates 6.8x more bytes. Keep this high-cardinality negative
case attached; do not make the representation an automatic default.

Product `CH-U16` is the closest overlap: it probes and demotes adaptive
`TypedTable.ColumnDictionaryAdaptive` storage, while CH-51 is a standalone
column builder with no schema-wide admission/demotion. Engine `CH-046` writes
dictionary codes in its optional typed-block wire frame; `MZ-026` uses trusted
dictionary codes for SQL grouping. Round 2 `C216` selects layouts by
cardinality and lookup shape. These share dictionary machinery but retain
different owners, update rules, and wire formats. Tarantool `T217` is a
deferred new columnar-space API; `T221` is a membership bitmap, not a string
dictionary. FTS-018's term-facet aggregation is adjacent only at grouping;
the FTS index has no matching dictionary-column owner. Materialize I/O
`MIO-001`/`MIO-002` and Redpanda have no exact string-dictionary counterpart.

No CH-51-specific implementation candidate was rejected. The feature is an
opt-in data-structure capability, not a measured improvement to a current
application path, so exclude it from the eligible optimization count. Future
changes must preserve lexical dictionary order, NULL mapping, packed-width
boundaries, strict HLC1 validation, and explicit cardinality limits. See the
[CH-051 guide](CH051_LOW_CARDINALITY.md) and [saved measurements](BENCHMARK.md#ch-051-low-cardinality-string-columns).

### Current ClickHouse release screen — 26.12

The [26.12 release call](https://presentations.clickhouse.com/2026-release-26.12/)
describes three relevant execution changes. Ordered `GROUP BY` parallelizes
key ranges and avoids a final merge; Hatrie's current ordered group stream
accepts one group/order field and has no partitioned worker-stream interface.
Multiway merge JOIN reads commonly sorted INNER inputs together; Hatrie's
current reordered path materializes source rows and applies successive hash
joins, then restores stable source order. A safe equivalent needs a current
multi-input ordered source and explicit duplicate, Cartesian-product, and
ordering parity evidence.

The closest current owner is ordered `LIMIT BY`: Hatrie supports the operator,
and the callback API serves HTTP query paths, but the current dispatcher sends
queries with `LIMIT BY` through materialized execution before its indexed-order
stream path. A narrow candidate can reuse the existing per-key state for direct
binary field keys and stop after a positive global `LIMIT` plus `OFFSET` has
been satisfied from one indexed order stream. Keep expression projections,
`WHERE`, non-binary collations, `WITH TIES`, `WITH FILL`, and unavailable-index
cases on existing execution until exact parity is proven. This candidate is
unimplemented and its performance is unmeasured; see CP3790 in
[`GOAL_PROGRESS.md`](GOAL_PROGRESS.md).

The same release also parallelizes gzip output while retaining a standard gzip
stream. Hatrie's default gzip-best-binary snapshot format is written serially
after the point-in-time capture, outside the trie lock. Existing snapshot
measurements combine capture and output, so they do not establish a compression
gain. Treat this as a separate candidate from the prior gRPC gzip transport
buffer work. Check decoded payload, restore, reader interoperability, journal
sequence, manifest, and error parity before comparing matched elapsed time,
compressed size, allocations, and peak memory. The production snapshot writer
remains serial. A test-only multi-member draft passed payload, restore, manifest,
error, and race checks, but its out-of-order buffer could grow with the snapshot
size when an early chunk lagged; that draft is rejected. The replacement uses a
fixed dispatch window: it schedules at most one chunk per worker and schedules
each replacement only after ordered output, so the reorder buffer is bounded by
the worker count. Its normal and race acceptance tests pass. Matched performance
and retained-memory measurements remain open behind a fresh eligible `8/8` gate.
See CP3791, CP3792, and CP3793 in [`GOAL_PROGRESS.md`](GOAL_PROGRESS.md).

All 50 ClickHouse Product Idea Gaps rows now have an explicit entry, including
rows with no direct counterpart. A link can indicate direct overlap or only an
adjacent family; it is not evidence that two ideas are duplicates or equally
implemented. Implementation, test, benchmark, failure, and checkbox status
reconciliation across every source catalog is still required before deriving
any eligible count.

### Round 2 C223 partial aggregate states — implementation reconciliation

Round 2 C223 and C223a–C223d cover several state layers, not one implementation
or performance result. C223/C223a map to [`HyperLogLog.Merge`](hat/hatDataStructure/hyperloglog.go#L143)
and its HAG1 codec; C223's `QuantileSketch.Merge` is a separate sketch. C223b
maps to [`CountMinSketch.Merge`](hat/hatCache/count_min_sketch.go#L230),
`HatTrie.MergeCountMinSketch`, and the Count-Min HAG1 codec. C223c maps to the
shared kind/version/checksum envelope and registry. C223d maps to the
fixed-width HAG1 t-digest codec and atomic merge-from-wire path. The shared
family links to Engine CH-038/CH-039, Backlog CH-36/CH-40, and Product CH-U03.
Product CH-U43 covers SQL t-digest state and merge; CH-U44 covers the
supported built-in SQL combinator forms. SQL also exposes
`APPROX_COUNT_DISTINCT_STATE/MERGE` for HLL. These are related integrations,
not a claim that all C223 sketches or state operators have SQL support. In
particular, Count-Min state transfer remains an importable API; existing
`CREATECMS`/`INCRCMS` behavior and defaults are unchanged. No exact Redpanda or
FTS state-transfer owner was found; FTS-035's nested-cardinality cache is
adjacent only.

Focused coverage includes [HLL merge](hat/hatDataStructure/hyperloglog_merge_test.go),
[Count-Min merge](hat/hatCache/count_min_sketch_merge_test.go),
[HAG1 framing](hat/hatDataStructure/partial_aggregate_envelope_test.go), and
[t-digest state](hat/hatDataStructure/tdigest_aggregate_state_test.go), with
additional [SQL HLL state tests](hat/hatSql/ch042_approx_distinct_state_test.go)
and [SQL t-digest state tests](hat/hatSql/chu43_tdigest_state_test.go).
Saved measurements are workload-specific: C223's QuantileSketch merge is
135x faster than raw replay with 1.74x heap and the same allocation count;
Count-Min merge is 2.83x slower at 128 events but 3.63x and 50.19x faster at
4,096 and 65,536 events; HAG1 state is 1.33x smaller than JSON, while HLL
encoding is 1.29x slower and HLL/Count-Min decoding is 2.80x/4.75x faster;
compact t-digest encode/decode is 9.44x–54.88x faster and about 2.3x smaller
than JSON. These compare optional state transfer or codecs, not an existing
default query path. The 65,536-value t-digest probe was rejected because the
existing builder can exceed its configured centroid validation bound; it is a
separate compaction issue, not a codec result. Keep all these additive or
opt-in APIs out of the behavior-preserving optimization count. Evidence:
[C223 sketch merge](BENCHMARK.md#c223-mergeable-approximate-sketch-states),
[HLL merge](BENCHMARK.md#ch-059-mergeable-hyperloglog-aggregate-state),
[Count-Min merge](BENCHMARK.md#ch-060-mergeable-count-min-sketch-partial-state),
[HAG1 envelope](BENCHMARK.md#ch-061-versioned-partial-aggregate-envelope), and
[t-digest codec](BENCHMARK.md#ch-063-compact-mergeable-tdigest-aggregate-state).

## Remaining crosswalk work

- Reconcile source-row identity and adoption against current implementation
  owners, tests, benchmark evidence, prior failures, and overlap. Product Idea
  Gaps coverage is exact at 153/153. CP4244's reverse-reference audit
  reports Engine 90/151, Backlog 107/163, and Round 2 120/154. Respectively
  61, 56, and 34 rows lack a direct Product Idea Gaps reference (151 total).
  These are link gaps, not eligibility counts. The stale Engine locator IDs
  `CH-018`, `CH-019`, `CH-020`, `CH-022`, and `CH-023` were screened in
  CP3652–CP3653; CP4183's first five rows overlap the CP3652 review and are not
  a new slice. CP4182 screened all 34 unlinked Round 2 rows at 0/34
  eligible. Continue with the remaining Backlog identity/adoption evidence and
  any source rows not already covered by a dated review.
- Historical audit on 2026-12-19 after the TT-049 source mapping: 87/151
  Engine Ideas, 95/163 Backlog, and 111/154 Round 2 audit IDs were referenced
  by Product Idea Gaps. It listed 64, 68, and 43 unreferenced IDs respectively
  (175 total); those counts are superseded by the 2026-12-23 historical
  snapshot, which is itself superseded by the current CP4187 audit above.
- Prior audit rerun on 2026-12-23 after the T235/T236 source mapping: 87/151
  Engine Ideas, 96/163 Backlog, and 119/154 Round 2 audit IDs are referenced
  by Product Idea Gaps. It lists 64, 67, and 35 unreferenced IDs respectively
  (166 total). The TT-029 through TT-047 and
  TT-049 screens, MZ-035, and source-to-source T246/TT-048 reviews do not
  change these reverse-reference counts. These are historical counts and are
  superseded by CP4187 above. These audit
  IDs include supplementary entries:
  Engine Ideas has 150 primary rows
  plus `CH-014b`, and Round 2 has 150 primary rows plus `C223a`–`C223d`. These
  are coverage IDs, not additional primary source rows. These unreferenced IDs
  are reverse-link gaps, not counts of unimplemented or eligible optimizations.
  The engine-only semantic mappings below for Engine Ideas `CH-018` through
  `CH-023`, `MZ-035`, `TT-029` through `TT-047` and `TT-049`, and the T246/TT-048
  source-to-source mapping do not change the Product Idea Gaps reverse-reference total.
  The corrected parser reads both
  inline labeled references and the Materialize table's dedicated catalog
  columns; the CP3243–CP3247 totals omitted those columns.
- Product Idea Gaps reverse-reference counts do not encode adoption. Reconcile
  source checkboxes and prose with current-primary code before counting open
  ideas; keep rejected, deferred, adopted, and unverified states distinct.
- CP4680 verified both inventories above the 200-row threshold. Expand
  either inventory only when a distinct source mechanism is found; map it to
  current owners, tests, benchmark evidence, failures, and overlaps before
  considering implementation.
- Derive a unique eligible count only after that mapping is complete.

### Direct overlaps without a Product Idea Gaps row

These source-to-source matches have no corresponding Product Idea Gaps row.
They document catalog overlap without adding a Product Idea Gaps reference or
changing the reverse-link audit counts. Do not force an unrelated Product Idea
Gaps item onto these rows.

| Source row | Engine Ideas | Inspiration Backlog | Product Idea Gaps | Relationship, owner, tests, and measurement limits |
| --- | --- | --- | --- | --- |
| `M219` background index creation with an observable build frontier | Engine `MZ-022` is a synchronous readiness barrier and `TT-041` persists rebuild checkpoints; both are adjacent lifecycle stages, not this generic differential-batch builder. | `MZ-34` is the bounded rebuild scheduler; `TR-21`/`TR-21a` build online equality indexes and `TR-22` verifies rebuilds. These share index-lifecycle work but are not the same builder API. | No exact row. Product `CH-U12` schedules background skip-index rebuild jobs and `T-U24` tracks conditional-index readiness/replacement; both are narrower owners. | Current primary has opt-in `SQLBackgroundIndexBuilder`, but its constructor has no non-test in-repository use site and it is not wired into the SQL executor or planner. Existing tests cover frontier publication, failure/cancellation, and input cloning. For 4,096 rows in 32 batches, saved medians are 5,426,655 ns/3,208,669 B/12,859 allocs synchronous versus 5,341,309 ns/3,382,212 B/12,896 allocs background (0.98x CPU, +5% bytes, +37 allocs); `CloneInputs` is 1.47x CPU and 1.54x bytes. No caller-level or total-work gain is established. The later queued-integration SHA `d818830da747923d9be9c05b376891b9b577ecb3` was deferred for no caller and no total-work reduction; do not retry it unchanged. FTS-017/029 discuss text-segment writing/batching, not this SQL builder; Redpanda RPD-013 merges remote segments, not local index build. No exact FTS or Redpanda owner exists. Exclude this opt-in capability from current-path optimization counts; see [M219 history](GOAL_PROGRESS.md). |
| `M220` safe index removal after dependent readers drain | Engine `MZ-022` gates readiness and `TT-041` resumes durable rebuilds; neither owns reader-drained retirement. | `MZ-34` schedules rebuild work; `TR-21`/`TR-22` build and verify indexes. They are adjacent lifecycle operations, not retirement leases. | No exact row. `T-U24` tracks conditional-index readiness and replacement, but its planner metadata does not provide this reader lease. | Current primary has opt-in `SQLIndexRetirementRegistry` with `Register`, `Acquire`, and `Retire`; the final lease release detaches an index, while the caller owns disposal. Its constructor has no non-test in-repository use site, and default SQL queries do not use it. Saved lifecycle medians are 53.02 ns/32 B/1 alloc for acquire-use-release versus a 0.439 ns direct-pointer lower bound; holding one lease across reads is 4.933 ns/0 B/0 alloc. These measure API ownership cost, not a faster current query. Exact branch retirement SHAs `c8a482926cbeafb2ff20ab26508706e0a107db9a` and `5a34458cc009873460bc33f701675438feda63e4` were deferred as duplicate lifecycle APIs; do not retry them unchanged. FTS-017 segment writing and Redpanda RPD-013 remote-segment merging do not define reader-drained local-index removal; no exact FTS or Redpanda owner exists. This is an opt-in safety API, not a current-path optimization. See [M220 history](GOAL_PROGRESS.md). |
| `T223` functional indexes over derived field expressions | No exact Engine Ideas row. `TT-027` validates generated-column dependency order, while `TT-028` maintains functional indexes during upsert; both are adjacent, not this index-build and SQL-lookup capability. | `TR-23` is the exact same functional-expression index capability and current implementation; count the shared owner once. | Product `T-U15` catalogs functional-index declarations but leaves execution-layer construction to callers. `T-U24` owns conditional-index readiness and replacement, a separate predicate lifecycle. | Current primary's opt-in `MaterializedSource.BuildFunctionalIndex` publishes with generation checks, maintains inserts, and supports SQL `LOWER(field) = literal`; no automatic expression registration or planner inference is claimed. The saved five-sample 10,000-row lookup comparison is 9.891 ms/9,986,044 B/70,234 allocs versus 100.409 us/112,900 B/734 allocs (98.5x faster, 88.5x fewer bytes, 95.7x fewer allocs). Building the retained posting map is 4.81x slower and uses 4.51x more bytes, so the feature stays opt-in. Existing focused correctness coverage and these measurements are documented in CP3501; they were reused without rerunning tests or benchmarks. This adopted opt-in feature is not a current-path behavior-preserving optimization candidate. The T223 docs-only SHA `044e7822df9054b2eabc36ffd096119830ec5ba3` was rejected in CP1952 for conflicts, no implementation, and unreceipted branch measurements; CP2061 separately rejects the wrapper/report attempt and says not to retry its helpers unchanged. FTS-009 only compiles regex phrase expressions once per query and does not own derived-field indexing; no exact FTS/Tantivy or Redpanda owner was found. See [TR-023 measurements](BENCHMARK.md#tr-023-functional-indexes) and [CP3501 history](GOAL_PROGRESS.md#cp3501-reconcile-round-2-t223-with-current-primary-tr-023--2026-12-16). |
| `MZ-36` dataflow operator placement constraints by failure domain | Engine `MZ-036` is a zero-padded numeric collision for a recursive fixpoint scheduler, not operator placement. | `MZ-36` is the source owner; `MZ-33` automatic dataflow index advice is adjacent, not worker/failure-domain placement. | No exact Product Idea Gaps row; `M-U26` catalogs dataflow metrics but does not assign operators. | Current primary has opt-in deterministic `hatPipeline.PlanDataflowOperatorPlacement`, which returns metadata without applying movement; a source search found no non-test caller. For 32 operators, three replicas, and 16 workers, the constrained solver costs 57,193 ns/12,512 B/15 allocs versus 532.6 ns/0 B/0 allocs for unchecked round-robin, but the baseline does not enforce placement constraints and is not correctness-equivalent. This is control-plane capability cost, not a current-path speedup. No exact Round 2, FTS/Tantivy, or Redpanda owner was found. `FAILURE_DOMAIN_PLACEMENT.md` is separate replica-admission validation. No MZ-36-specific rejected implementation was found; keep the new opt-in API outside the eligible current-path optimization count. See [MZ-036 guide](MZ036_DATAFLOW_OPERATOR_PLACEMENT.md) and [benchmark](BENCHMARK.md#mz-036-dataflow-operator-placement). |
| `T230` on-replace changefeed hooks with old/new tuple images | `TT-029` supplies optional row-trigger callbacks and `TT-040` streams committed journal records for a space; neither is a per-`Space` on-replace feed hook. | `TR-33` returns before/after values synchronously and `TR-42` streams ordered cursors with backpressure; neither owns this replacement callback. | No exact row. `T-U39` is the adjacent space-level feed with immutable schema identity, journal sequences, replay, and checkpoints, not the proposed `Space` callback contract. | Current primary has `hatReplication.SpaceChangefeed`, `CommandJournal.SubscribeSpace`, and SQL trigger infrastructure, but the branch requires an absent `Space` API and has no primary caller. Its reported 4.1% disabled-path cost and 1.92x enabled callback cost are branch-only and unverified. Redpanda `RPD-003` shares ordered pipelining only; no exact Redpanda or FTS/Tantivy owner exists. The new feed contract depends on deferred T229; preserve the existing contract and do not retry unchanged. See CP1960/CP2069 in [goal history](GOAL_PROGRESS.md). |
| `T231` after-replace audit hooks with transaction identity | `TT-029` has opt-in row triggers and `TT-037` has audit metadata redaction; neither supplies an after-replace audit hook or transaction identity. | `TR-48` samples and exports audit events, not row-replacement callback registration. | No exact row. `T-U33` authorization audit integration and `M-U25` redacted query history are adjacent, with different event owners. | Primary already has `hatAudit.AuditLogger` and SQL/command/admin audit call sites, but no `Space` transaction-identity source or caller for this hook. The branch reports added no-op-callback cost and an enabled-path slowdown; results were not reproduced on primary. Round 2 `T242` is the broader append-only audit owner, not this hook. No exact FTS/Tantivy or Redpanda audit-hook owner exists. Preserve the new-callback scope rejection and do not retry unchanged; see [CP1961](GOAL_PROGRESS.md#cp1961--2026-11-17-t231-after-replace-audit-hook-review). |
| `T234` early conflict detection for competing SQL transaction writes | `TT-028` merges an upsert against a maintained unique key; that is row-conflict handling, not stale-snapshot detection before SQL work. | `TR-06` applies multi-master replication conflict policy, `TR-34` provides savepoints, and `TR-37` detects lock-wait cycles; none checks a SQL snapshot epoch before compiling or staging. | No exact row. `T-U05` stores session transaction settings, while `T-U22` checks typed unique keys at mutation time; neither is the early stale-snapshot guard. | Current primary contains opt-in `SQLTransactionOptions.EarlyConflictCheck`; it checks `Execute`/`Query` before compile or staging and retains the final `Commit` guard. Focused T234 tests already exist. Saved medians are 3,223 ns/2,952 B/13 allocs for stale default versus 13.96 ns/0 B/0 allocs with the early check; the non-stale opt-in path is 3,161 vs. 2,869 ns (1.10x). No non-test caller enables the option. The feature adds opt-in error behavior and is not a behavior-preserving current-path optimization. CP1965/CP2336 retain their historical scope and no-replay dispositions; exact commit `f0580e7be` is already an ancestor of current primary, so do not reapply it. No exact FTS/Tantivy or Redpanda owner exists. See [benchmark](BENCHMARK.md#t234-early-transaction-conflict-detection) and [history](GOAL_PROGRESS.md). |
| `T243` mutual TLS with server certificate rotation | `TT-039` rotates monitoring/gRPC/replication bearer-token acceptance and `MZ-048` rotates connector credentials; neither rotates a peer TLS certificate. | `TR-08` rotates authenticated WAL encryption keys, a different persisted-data lifecycle. | No exact row. `T-U02` has optional TLS enforcement on compact peer listeners, while `M-U20` rotates caller-owned named secrets; neither owns atomic server-certificate rotation. | Current primary has `hatPeer.CompactPeerTLSCertificateProvider` and a TLS 1.3 mutual-auth config; rotation publishes the new server certificate for new handshakes and leaves existing sessions alone. Focused tests exist, but no non-test in-repository caller was found. Rotating-vs-static callback lookup is 0.940 vs. 0.474 ns (about 0.47 ns added, zero allocations); full-handshake medians are 786,266 vs. 793,502 ns with equal allocation counts and effectively equal bytes. This is an additive security capability, not a current-path optimization. No exact Redpanda or FTS/Tantivy mTLS certificate-rotation owner exists. See [T243 measurements and scope](T243_MTLS_CERTIFICATE_ROTATION.md). |
| `C153` metadata consensus for partition ownership | Engine `TT-002` is the direct bucket-ownership consensus idea; `TT-005` is adjacent Raft configuration reconfiguration, not ownership metadata | Backlog `TR-49` covers queue partition ownership and online cutover, not a topology metadata log | No exact Product Idea row; `CH-U33` part-publication quorum, `T-U10` journal-write quorum, and `T-U13`/`T-U14` membership and migration are adjacent. Round 2 `M226` covers durable state-shard/frontier ownership metadata and `T208` anonymous-replica quorum behavior, neither the same topology contract | Current primary has `hatTopology.EvaluatePartitionOwnershipConsensus`, optional HMAC vote auth, `CollectPartitionOwnershipConsensus`, and `hatPipeline` ownership snapshots. Focused tests cover deterministic quorum/fencing validation, authentication, wire bounds, collection cancellation, and atomic snapshot restore, but no non-test `hat`/`cmd` caller integrates the consensus APIs. C153f's delayed-network microbenchmark is 7.41 ms serial versus 1.07 ms concurrent (6.93x lower latency), with 4.25x more bytes and 7.64x more allocations; it is opt-in synthetic work, not a current-path result. C153c measures serialization only; C153e measures a new optional wire format. Exact SHA `e0b54c1a7ade77514f8c1ed80de2a5159cc8f529` failed compilation before candidate tests on its historical base and was rolled back; do not retry it as an optimization ([failed-attempt record](BENCHMARK.md#defer-c153-exact-quorum-collector-sha-001), [CP678](GOAL_PROGRESS.md#checkpoint-cp678--2026-11-10)). C153 remains open for transport and automatic control-plane integration. No exact FTS owner; Redpanda `RPD-006` concerns storage rewrite publication/source retirement, not ownership consensus; FTS-024 is shard pruning, not ownership consensus. |
| `C154` rolling schema changes across replicas | Engine `MZ-016` partially overlaps compatibility and rollout planning; `TT-044` validates migration copies without publishing, and `TT-030` is named-space DDL | Backlog `MZ-46` coordinates dependent-dataflow schema barriers, a distinct cutover owner; `MZ-48` persists catalog manifests and `TR-46` advertises schema/DDL capabilities | No exact Product Idea row. `M-U02`/`M-U40` cover connector evolution and registry admission; `T-U20`/`T-U21` cover per-space conversion and versioned migration. Round 2 `M229` is typed changefeed evolution and `T228` is tuple-format version admission, both adjacent contracts. No exact FTS or Redpanda schema-rollout row; `RPD-003` pipelines ordered live replication without schema coordination. | Current primary has `hatSchema.CheckRollingCompatibility`, the bounded `SourceSchemaRegistry`, `RollingSchemaPlan` phase coordinator/checkpoints, the opt-in `hatCache.ReplicationSchemaCompatibilityPolicy` gates, and the opt-in `hatPipeline.SchemaMigrationBarrier`. `CheckRollingCompatibility` is used by policy/plan constructors, but no in-tree non-test caller constructs those policies/plans/registries/barriers; HTTP/gRPC options are caller-supplied, so the default path is unchanged. Focused tests cover compatibility rejection, deterministic plan order, retry/cancellation, checkpoint fingerprint/CRC validation, and atomic barrier restore. C154e's five-sample medians are 367.2 ns for in-memory checkpoint restore versus 516.3 ns manual replay, but full HRC1 marshal/restore is 607.1 ns, 560 B, and 12 allocs versus 516.3 ns, 468 B, and 6 allocs; these are opt-in recovery operations, not an existing-path speedup. C154f binary snapshot/restore measures 2.06x/5.02x faster than JSON for the same 32-barrier state, but is also an opt-in codec comparison. Exact C154f SHA `8ac1ce9f7222d8d9bab1b4f87dbe99890d8c36f1` was deferred before tests because its base barrier API was absent on the selected primary. C154g SHAs `57216e12ec69cca7e1be9bd44a90bc784557de1a` and `74d37298adc3e192016f63d27e38525b47933ebe` add checkpoint/replication-rollout contracts with no in-tree caller; branch-only results include 4,316 vs 3,377 ns/op (+28%) for checkpoint work and an unverified 2.3% slower control. Do not retry these patches unchanged ([C154f record](BENCHMARK.md#defer-c154f-schema-barrier-missing-base-001), [C154g record](BENCHMARK.md#defer-c154g-replication-rollout-contract-001)). C154 remains open for integrated replica transport and activation; it is not an eligible current-path optimization. |
| `M032` strong consistency across independent source partitions | Engine `MZ-002` is the direct fixed-source frontier gate; MZ-005 exposes per-object since/upper frontiers but not a shared query snapshot | Backlog `MZ-02` pins typed-table read holds and `MZ-09` leases independent timestamp domains; neither coordinates one query across source partitions | No exact Product Idea row. `M-U04` publishes bounded multi-source snapshot views, but its live resolver does not pin one view for an entire SQL query; `M-U09` persists frontier state and `M-U33` retains as-of history. Round 2 `M209` logical frontiers, `M210` historical `AS OF`, and `M211` frontier bounds are adjacent. No exact FTS owner; Redpanda `RPD-019` schedules skewed partition work and treats snapshot consistency as an invariant, not a query-frontier coordinator. | Current primary has opt-in `hatPipeline.SnapshotFrontierGate`, `hatSql.SQLSourceFrontierTracker`/`SQLSourceFrontierBarrier`, `SQLSnapshotProvider`, `SQLFrontierSnapshotProvider`, and `SQLDistributedFrontierCoordinator`. Focused tests cover monotone updates, atomic batches, wait cancellation, and exact-frontier snapshots. A non-test `BeginSQLFrontierSnapshot` call exists only in the M017 backfill helper; there is no concrete non-test `SQLSnapshotProvider`, no `SnapshotFrontierGate` caller, no distributed coordinator constructor/snapshot caller, and no `SQLMultiSourceSnapshotCoordinator` caller. The indexed frontier tracker is 2.65x faster than a full-scan control and the ready barrier is 1.74x faster than `ReadyAt`, but no existing default scan was replaced. M032d's exact-frontier provider costs 8.589 versus 4.666 ns/op (1.84x the provider-dispatch control); M032e's distributed `ReadyAt` is 56.56 versus 55.48 ns/op (1.02x, 1.9% slower), and construction adds 64 B/1 alloc for eight barriers. These are optional consistency/control-plane costs, not default-path optimizations. Exact SHA `e1caf619ca0933c04dd028cbeec81f23bdd59661` adds query-wide pinning to an immutable multi-source view, changing SQL snapshot consistency semantics. Its branch medians were 228.9 ns/op live resolve, 229.3 ns/op begin-and-resolve, and 221.7 ns/op repeated pinned resolve, all 344 B/3 allocs; the small synthetic difference is not a material current-path gain. Do not retry unchanged ([failed-attempt record](BENCHMARK.md#defer-m032-cross-source-snapshot-query-semantics-001), [CP2407](GOAL_PROGRESS.md#checkpoint-cp2407--m032-cross-source-snapshot-change-rejected-from-optimization-merge--2026-11-29)). M032 remains open for concrete source-frontier transport and query integration. |
| `M033` timestamp oracle for globally ordered writes | Exact Engine owner is `MZ-033`: `M033a` maps to process-local `TimestampOracle`, and `M033b` to transport-neutral `GlobalTimestampOracle`/`GlobalTimestampLease`; consensus, leader election, transport, and durability are caller-owned. | Backlog `MZ-09` leases independent timestamp domains, not globally ordered writes; `MZ-33` is the numeric-collision dataflow index advisor. | No exact Product Idea row: `M-U09` and `T-U53` are adjacent frontier/progress APIs; Round 2 `M209` and `M245` cover frontiers and metrics. No exact FTS/ClickHouse/Tarantool runtime allocator; Redpanda `RPD-026` is virtual-clock testing. | `M033a/b` have focused monotonicity, overflow, fencing, retry, snapshot, and concurrency tests but no non-test in-repo caller. `SQLLogicalTimestampOracle.Reserve(1024)` measures 2.221 ns/op versus 1,798 ns/op for 1,024 individual atomic increments; this opt-in allocation-only result has no current SQL caller. MZ-033 global grants measure 54.73 ns for one timestamp and 57.95 ns for 1,024 timestamps, with no network/consensus cost; local lease consumption is 2.294 ns versus 2.109 ns for the local oracle. M033c-f codec, transport, persistence, lease-pool, and durable-coordinator proposals add contracts without a current caller; do not retry unchanged ([MZ-033 disposition](BENCHMARK.md#mz-033-timestamp-oracle), [M033b measurements](BENCHMARK.md#m033b-consensus-bound-global-timestamp-ranges), [CP3616](GOAL_PROGRESS.md#cp3616--engine-mz-033-timestamp-oracle-owner-and-retry-reconciliation--2026-12-17)). The historical audit marked local M033 support complete, while `INSPIRATION.md` keeps the parent open for global ordering; preserve the open parent and exclude these opt-in APIs from the behavior-preserving optimization count. |
| `M037` generic negative-diff support for every SQL operator | Engine `MZ-034` is the exact generic signed-row API family; its stateless helpers are not planner wiring. | Backlog `MZ-28`, `MZ-29`, `MZ-40`, and `MZ-41` are adjacent stateful aggregation/maintenance topics, not this operator surface. | No exact Product Idea row; `M-U06`/`M-U07`/`M-U28`/`M-U29`/`M-U31` are related signed/incremental topics; Round 2 `M215` is a stateful incremental join, not generic batch negative-diff operators. | Current M037a-d/f APIs are opt-in and lack a non-test SQL planner or query caller; MZ-034 EXCEPT/INTERSECT component benchmarks do not measure a current query path. M037e generic keyed reduction was removed: 2,449,013 ns/op, 1,331,823 B/op, 7,521 allocs versus specialized COUNT+SUM at 307,433 ns/op, 209,538 B/op, 1,326 allocs (7.97x slower, 6.36x bytes, 5.67x allocations). Do not retry unchanged; it requires a different incremental-state contract ([failure record](BENCHMARK.md#rejected-generic-keyed-differential-reduction)). No exact FTS or Redpanda counterpart was found. M037 remains open for operator/planner integration; no current result qualifies as a behavior-preserving query-path optimization. |
| `M206` upsert envelopes | `MZ-014` keyed update/tombstone batching and `MZ-015` CDC normalization are adjacent owners, not the same per-record current-image envelope contract | Backlog `MZ-13` Debezium schema/key normalization is adjacent; it decodes connector payloads into signed updates | `M-U03` snapshot ingestion accepts CDC adapter data but does not define the live upsert-envelope shape | `hatSql.UpsertEnvelope` is an additive opt-in API; `NormalizeUpsertEnvelope` and `DecodeUpsertEnvelopeJSON` are covered by `TestM206NormalizeUpsertEnvelope`, tombstone/invalid-input tests, and JSON tests. Five-sample benchmark medians are 91.18 ns/48 B/1 alloc for in-memory normalization and 5,100 ns/984 B/22 allocs for JSON decode, versus 163.6 ns/64 B/1 alloc and 6,783 ns/1,248 B/29 allocs for the existing CDC envelope. Those paths carry different information: upsert omits the previous row and CDC operation normalization. No in-repository non-test caller was found, so this is a capability comparison, not an equivalent-path optimization; exclude it from the eligible optimization count. See [M206](M206_UPSERT_ENVELOPES.md) and [benchmark](BENCHMARK.md#m206-upsert-envelopes). |
| `M207` Debezium changefeed envelopes | Engine `MZ-015` normalizes external CDC envelopes and `MZ-014` folds keyed upserts/tombstones; both are adjacent, not a subscription-to-Debezium event adapter. | Backlog `MZ-13` decodes inbound Debezium JSON to `KafkaTableChange` (opposite direction); `MZ-16` owns transactional source offsets. | No exact row; `M-U03` ingests external snapshots rather than live before/after events. | Current opt-in serial `hatSql.DebeziumChangefeed` emits snapshot/read and create/update/delete envelopes with key and frontier metadata. Tests cover snapshot and transition output, duplicate-key rejection, progress suppression, reset, and atomic validation; repository search found no non-test constructor or `Apply` caller. Its guide-only historical comparison at 1,024 retained rows/eight updates reports full-state copy at 357–419 µs/op versus validate-then-mutate at 22–24 µs/op (425.5 versus 23.1 KB/op; 2,291 versus 220–221 allocations). `BENCHMARK.md` has no M207 entry, and the checked-in benchmark measures only the current adapter. Treat this opt-in result as historical/component evidence, not a current-path optimization. Tarantool `T-U39` is a local space feed and Materialize I/O `MIO-002` covers initial snapshot parallelism; both are adjacent. No exact FTS/Tantivy or Redpanda owner was found; `RPD-003` is a different live replication pipeline. The separate M208 automatic-fold attempt that changes duplicate/multiplicity errors remains rejected; do not retry it unchanged ([M208 review](GOAL_PROGRESS.md#cp1973--2026-11-17-m208-differential-multiplicity-review)). See [M207 guide](M207_DEBEZIUM_CHANGEFEED.md). |
| `M210` historical `AS OF` reads | Engine `MZ-008` is the direct SQL query-execution match | Backlog `MZ-02` read holds pin multi-call changefeed snapshots (adjacent lifetime control); `MZ-08` compact antichain is an unrelated numeric collision | No exact query-execution row; `M-U33` as-of retention leases and `M-U09` durable frontier snapshots are adjacent retention/storage controls | Current primary exposes opt-in `SQLQueryOptions.AsOfFrontier` through `SQLFrontierSnapshotProvider`; normal, streamed, offset-page, and keyset-page tests cover snapshot use, release/error paths, cache bypass, and unchanged nil-option live behavior. No concrete non-test provider implementation appears in-tree, so actual snapshot retention remains caller-owned. The saved five-sample query benchmark is 2,768 ns/op live versus 2,770 historical, both 3,488 B and 15 allocs; provider snapshot construction/retention is excluded, so no optimization gain is claimed. The earlier M210 branch review rejected its additive feature for this optimization pass and recorded branch-reported costs; do not retry that patch unchanged (see [CP1888](GOAL_PROGRESS.md#historical-checkpoint-cp1888--m210-source-review-2026-11-17)). No exact Redpanda counterpart was found. |
| `C217` time-series `WITH FILL` | `CH-043` direct overlap | None; Backlog `CH-43` is ASOF JOIN | None; Product Idea Gaps `CH-U46` is ASOF JOIN | CH-043 covers bounded ordered time-bucket fill; the SQL executor applies `applySQLWithFill`, with focused tests for missing/empty buckets, limits, aliases, streaming output, and invalid forms. C217 is already implemented SQL behavior, not a behavior-preserving optimization. No comparable before/after measurement for basic fill was found. The C218 `LINEAR` benchmark measures an opt-in behavior extension (1.34x CPU, +8 B/op, +1 alloc), not C217's baseline. `BenchmarkC217PostingBuild` measures unrelated monotonic posting insertion; do not reuse it as fill evidence. |
| `C218` interpolation policies | `CH-043` direct overlap | None; Backlog `CH-43` is ASOF JOIN | None; Product Idea Gaps `CH-U46` is ASOF JOIN | CH-043 also covers opt-in `PREVIOUS`, `NEXT`, and numeric `LINEAR` interpolation. C218 applies policies only to generated rows; source values and the no-interpolation path remain unchanged. Focused tests cover Go and SQL paths, boundaries, unsupported endpoints, and invalid configuration. The recorded 100-hour benchmark measures 16,338 ns/op, 38,112 B/op, 305 allocs without interpolation versus 21,937 ns/op, 38,120 B/op, 306 allocs with one LINEAR column (1.34x CPU). This is expected cost for an opt-in behavior extension, not an optimization result. |
| `C219` per-group `LIMIT BY` | No exact Engine Ideas row | Backlog `CH-21` early global ordered `LIMIT` (adjacent; not a per-group cap) | `CH-U45` `WITH TIES` (adjacent boundary semantics; no per-group cap) | `hat/hatSql/limit_by.go` already applies per-group bounded heaps after the general executor materializes projected outputs; `ExecuteSQLQueryRows` currently routes this clause through that materialized executor too. Focused tests cover output order, composite/NULL/collated keys, prepared expressions, and spill. The recorded 10,000-row/100-group benchmark compares materialized full sort (24.707 ms, 9,226,462 B, 50,027 allocs) with materialized bounded Top-N (7.097 ms, 8,571,711 B, 40,444 allocs); it does not measure streaming input. The checkpoint's remaining streaming hypothesis must preserve late expression errors and configured budgets. REJ-005's merge-capacity clamp is a paired CPU regression and must not be retried unchanged; the current benchmark has no detailed REJ-005 measurements, so none are inferred. See the [failed-attempt register](GOAL_PROGRESS.md#failed-attempts-and-inapplicable-research). |
| `M239` logical timestamp and frontier explain snapshot | Engine `MZ-050` has the same numeric suffix but is the unrelated command-journal timeline-branch API | Backlog `MZ-50` is the direct temporal plan-snapshot match | None exact | Current primary contains a related opt-in `SQLPlanSnapshot` from `69ab80538`; six focused tests cover temporal values, offset pages, cache isolation, explicit zero, and deep cloning. No non-test in-repository consumer was found. Do not treat this API as clearing the older exact M239 branch proposal `17eea223`: that implementation attached notices to a plan step without requiring a `SCAN`, omitted the scanless-plan case, and used a benchmark runner that neither pinned its documented parent nor isolated Go caches. Keep that attempt deferred and do not retry it unchanged. The current MZ-050 benchmark's disabled path is 3,302 ns/op, 5,360 B/op, and 22 allocs/op; enabling snapshots is 3,604 ns/op, 5,954 B/op, and 28 allocs/op (+9% CPU, +11% bytes, +6 allocs). It stays disabled by default and is an implemented diagnostic capability, not a behavior-preserving optimization. The older CP2366 absence finding describes its checkpoint, not current primary. See [MZ-050 usage and tradeoff](MZ050_PLAN_SNAPSHOTS.md) and [benchmark history](BENCHMARK.md#mz-050-sql-plan-snapshots). |
| `M240` raw dataflow explain with exchange topology | Engine `MZ-042` is a reverse source-to-view invalidation index, not an explain graph | Backlog `MZ-42` is adjacent bounded dependency-graph introspection; it does not supply SQL exchange metadata | Product Idea Gaps `M-U14`/`M-U16` are adjacent dependency-catalog and invalidation-impact ideas, not exchange topology | `hatSql.ExplainDataflowGraph` derives only `pipeline` and `subplan` edges from indented explain steps. The separate `hatPipeline.DataflowGraph` stores bounded generic dependency nodes, while `Pipeline.Describe()` reports stages, workers, queues, and stage edges. Existing tests cover plan structure/deep copies and generic graph bounds, not distributed exchanges. The MZ-042 benchmark measures opt-in dependency-graph inspection, not exchange rendering. Exact SHA `e394a718fc2abbcc9343e5e3b99c462e2ce8ffa0` remains deferred: it changes the versioned graph JSON/DOT shape, its stage-inequality heuristic lacks metadata proof and can misclassify subplans, and its benchmark runner is not reproducible from the stated parent/cache setup. Do not treat its branch-reported resource deltas as current-primary results or retry that implementation unchanged. M240 is still pending and is not a behavior-preserving optimization. See [MZ-42 graph guide](MZ042_DATAFLOW_GRAPH.md), [MZ-042 benchmark](BENCHMARK.md#mz-042-dataflow-dependency-graph), and the [prior M240 rejection review](GOAL_PROGRESS.md#checkpoint-cp2367-m240-catalog-claim-rejected-2026-11-29). |
| `M241` optimizer-rule trace | Engine `MZ-045` arrangement-plan reuse is adjacent only; it does not retain optimizer-rule history | Backlog `TR-31` explains index selection and fallback alternatives, but does not record bounded ordered rule transitions | None exact; Product Idea Gaps `M-U12` arrangement annotations and `M-U13` cardinality estimates are adjacent EXPLAIN data, not rule traces | The exact implementation commit `d8636eeb16f90e4afe9091fbe94a7067bd4969d0` is already an ancestor of current `master`. `hat/hatSql/optimizer_trace.go`, `SQLQueryOptions.OptimizerTrace`, and `SQLQueryResult.OptimizerTrace` implement this opt-in public diagnostic; focused tests cover rule capture/final hint, errors and bounds, default-off behavior, cache bypass, and attached alternatives/notices. No non-test in-repository caller enabling the option was found. The checked-in five-sample same-query benchmark reports 8,304 ns/op, 8,506 B/op, 42 allocs without tracing versus 8,704 ns/op, 9,386 B/op, 44 allocs with tracing (+5% CPU, +10% bytes, +2 allocs); it measures diagnostic overhead, not an optimization. CP2368's 2026-11-29 rejection records an earlier branch-review state; the exact commit is now on primary, so do not treat it as a pending merge or count it toward behavior-preserving optimizations. Do not retry it as an optimization. See [M241 trace notes](M241_OPTIMIZER_TRACE.md), [benchmark](BENCHMARK.md#m241-optimizer-trace), and the [historical branch review](GOAL_PROGRESS.md#checkpoint-cp2368-bounded-m241-optimizer-trace-rejected-2026-11-29). |
| `T241` role-based authentication and per-space authorization | Engine `TT-038` covers command and object grants, but not per-space peer-request integration | Backlog `TR-47` is the adjacent object-grant policy owner | Product Idea `M-U21` is the direct role/namespace hierarchy owner; `T-U33` adds function grants, not peer-request integration | Current primary has `hatAuth.RoleCatalog.Authorize`, `Policy.AuthorizeObject`, and mandatory connection-level `CompactPeerListenerOptions.Authorize`; no non-test caller constructs the compact listener, and the connection callback is not per-request space authorization. `M-U21` tests cover inheritance, scoped grants, versions, snapshots, and concurrency. Its same-dimension authorization benchmark is 176.6 vs. 81.43 ns/op (2.17x slower, both zero-allocation) because it implements richer behavior; it is not a T241 current-path comparison. Exact T241 SHA `b2db092a5f8ecd5665bd93802d3618a05412ff7e` adds authorization behavior and stays deferred; its 12.45 ns/op role-match arm and 0.2698 ns/op empty-callback arm do different work and do not measure the existing peer path. Do not retry it as a behavior-preserving optimization ([failed-attempt record](BENCHMARK.md#defer-t241-role-space-auth-new-behavior-001), [CP1969](GOAL_PROGRESS.md#cp1969--2026-11-17-t241-role-based-authorization-review)). No exact FTS or Redpanda owner exists. |
| `T242` append-only audit logging for administrative and data operations | Engine `TT-037` is the same general audit-log owner; `MZ-23` is narrower sink-delivery auditing | Backlog `TR-48` covers audit sampling/export sinks; `MZ-23` covers SQL sink delivery | No exact Product Idea row; `M-U25` is durable SQL query history and `T-U33` leaves authorization audit integration caller-owned | Current primary already has optional append-only `hatAudit.AuditLogger` JSONL persistence and `hatCache.MonitoringHandler.auditHTTP` call sites for SQL, commands, and administrative operations. `hatAudit` tests cover retention, redaction, sampling, and sinks; `hatCache` tests cover dangerous commands and SQL/admin events. Existing TT-037/TR-48 logger benchmarks are API-level and do not measure T242's exact request path. Exact SHA `bb256d0e55f7cf88a8aaf14ac80b3bc59459393c` adds a context lookup/type assertion to the existing audit path, including when logging is disabled; its disabled/enabled `/api/health` arms do not exercise that path and no primary before/after result was supplied. The core logger is represented, but this exact extension remains deferred; do not retry it unchanged as an optimization ([failed-attempt record](BENCHMARK.md#defer-t242-audit-context-hook-new-behavior-001), [CP1970](GOAL_PROGRESS.md#cp1970--2026-11-17-t242-append-only-monitoring-audit-review)). No exact FTS or Redpanda owner exists. |
| `T244` delayed and deadline-based task scheduling | Engine `TT-048` is an adjacent priority-queue owner; its lease/fairness contract differs from the generic delayed heap | No exact row; `TR-05` replication fanout and `TR-49` queue ownership are distinct queue roles | No exact Product Idea row; `CH-U12` and `CH-U27` are specialized work queues/schedulers | `hatDataStructure.DelayQueue[T]` is already implemented under T089 and is used internally by `DeadLetterQueue`, `VisibilityQueue`, and `PriorityVisibilityQueue`. T089b's fused `PopReady` is already a behavior-preserving fast path: the saved medians improve one-ready-item pop from 22.54 to 10.64 ns/op (2.12x), `VisibilityQueue` lease+ack from 104.9 to 91.20 ns/op (1.15x), and the 256-active lease case from 530.45 to 518.3 ns/op (1.02x); all remain allocation-free. These are previously implemented results, not a new T244 candidate. The separate 256-resident `DelayQueue` vs. `container/heap` comparison is 288.8 vs. 293.7 ns/op, 0 vs. 96 B/op, and 0 vs. 2 allocs; it is implementation context, not a before/after result against the old project path. Exact adoption-document SHA `2629681ad6524a33561949b493e98d3f1168bc04` and later SHA `ae266c42877ea36f877eefee36af5a24100206db` were rejected for inaccurate T244/T245 adoption claims; do not retry those docs unchanged ([CP1971](GOAL_PROGRESS.md#cp1971--2026-11-17-t244t245-queue-adoption-documentation-review)). No exact FTS or Redpanda owner exists; `RPD-003` is an ordered live-replication pipeline, not deadline scheduling. See [DelayQueue guide](DELAY_QUEUE.md), [T089b fast path](DELAY_QUEUE_POP_READY_FASTPATH.md), and [benchmark](BENCHMARK.md). |
| `T245` visibility leases for priority queues | Engine `TT-048` is the same `PriorityVisibilityQueue` owner | No exact row; `TR-05` replication fanout and `TR-49` partition migration do not provide per-item visibility leases | No exact Product Idea row; `CH-U12` and `CH-U27` are adjacent specialized queues, while `T-U48` owns remote-call retries rather than queue leases | The opt-in feature is already on primary as commit `9a94f92b1`; `hatCache.HatTrie.ClaimPriorityQueueChecked`/`AckPriorityQueueChecked` and `CLAIMPQ`/`ACKPQ` expose it, with focused tests for claim/ack, expiry recovery, command responses, and invalid TTL. The saved ten-sample pair against clean baseline `84ca0f01` reports ordinary push/pop at 552.2 vs. 519.7 ns/op with identical 64 B/op and 2 allocs/op; the raw samples overlap, so this is no meaningful default-path speedup. The priority-queue header grows from 32 to 40 bytes, while a new claim/ack cycle costs 912.1 ns/op, 20 B/op, and 2 allocs/op. This is an opt-in behavior feature with measured costs, not a behavior-preserving optimization; do not replay the already represented commit. CP2339's earlier baseline compile failure predates its landing and is not a current performance result. No exact FTS or Redpanda owner exists; `RPD-003` pipelines ordered replication requests. See [T245 guide](T245_QUEUE_VISIBILITY.md), [benchmark](BENCHMARK.md#t245-priority-queue-visibility-leases), and [historical baseline blocker](GOAL_PROGRESS.md#checkpoint-cp2339--t245-baseline-build-blocks-verification--2026-11-29). |
| `T246` priority-queue starvation bounds | `TT-048` queue/priority primitive (same `PriorityVisibilityQueue` owner) | No exact row; `TR-05` replication fanout and `TR-49` partition ownership are separate queue uses | No exact row; `CH-U12` index-rebuild queue and `CH-U27` priority merge scheduler are adjacent, narrower owners | `hat/hatDataStructure/priority_visibility_queue.go` is an importable queue with tests in `priority_visibility_queue_test.go` and `t246_starvation_queue_test.go`; a search outside its owner and test files found no non-test call sites under `hat` or `cmd`. Its lease/token cycle is 128.2 ns/op, 0 B/op, 0 allocs versus 100.1 ns/op for the simpler `VisibilityQueue`; the semantics differ, so this is context, not an A/B speedup. T246's optional fairness costs 375.4 versus 273.4 ns/op at 1,024 ready items (1.37x) and changes queue order; it is disabled by default. The separate AckToken fusion candidate closed at unstable unchanged-source controls before candidate timing. These are queue capabilities, not current-path optimization evidence; exclude them from the eligible optimization count. See [queue semantics and benchmark](PRIORITY_VISIBILITY_QUEUE.md), [T246 fairness](T246_PRIORITY_QUEUE_STARVATION.md), and [benchmark/rejection history](BENCHMARK.md). |
| `T247` queue task deduplication by client identity | Engine `CH-017` is durable async-insert idempotency; `TT-048` is a queue primitive, not active-key deduplication | Backlog `CH-10` is durable retry-token idempotency; `TR-05` queues replication work, not client-key tasks | No exact row; `CH-U01` durable insert deduplication is adjacent | `hatDataStructure.DeduplicatingQueue[K,T]` has no in-tree non-test caller. Its tests cover FIFO, first-payload-wins duplicate rejection, key reuse after dequeue, and clearing. The five-sample workload is 1,077,623 vs. 156,440 ns/op for duplicate admission/dequeue (6.9x slower; 6,232 vs. 802,820 B/op and 5 vs. 1 allocs), but 1,069,376 vs. 5,959,487 ns/op with 64-step work per task (5.6x faster for 100,000 inputs/100 identities). This is a workload policy, not an existing-path optimization. Exact rejected SHA `b89b94d71c6f1b0ab2c0d7d5cab06e2462641e70` remains closed; its branch results are unverified. The separate implementation is already represented on primary (CP2322); do not replay the rejected SHA. No exact FTS or Redpanda owner exists; `RPD-003` is a bounded live-replication pipeline, not generic task deduplication. See [queue guide](DEDUPLICATING_QUEUE.md), [benchmark](BENCHMARK.md#t247-deduplicating-queue), [CP1910](GOAL_PROGRESS.md#cp1910--2026-11-17-t247-exact-commit-disposition), and [CP2322](GOAL_PROGRESS.md#checkpoint-cp2322--t247-dedup-queue-is-represented--2026-11-29). |
| `T248` retry limits and dead-letter routing | Engine `TT-048` is an adjacent visibility-queue family; `CH-016` is a separate async-insert queue | No exact row; `TR-05` is replication fanout, and `TR-40` propagates cancellation rather than dead-letter policy | No exact row; `T-U48` remote-call retries are adjacent, with different ownership and replay semantics | `NewVisibilityQueueWithRetryPolicy` is an opt-in wrapper with no in-tree non-test caller; focused tests cover attempt limits, expiry recovery, full-buffer lease retention, and invalid bounds. The recorded comparison is 104.8 ns/op for the `origin/master` legacy baseline versus 101.1 ns/op for T248's legacy path (both 0 B/0 allocs, within noise); terminal `Nack` plus dead-letter pop is a different 127.9 ns/op workload. This adds behavior and shows no default-path speedup. Exact SHA `298bdcfdecfc95f377bf0a63a1a8f8bdf489d280` remains deferred as a new retry contract; exact SHA `e38f2f2bc42043fcde0ea518c8c7475affde1c5a` also remains closed because it depends on a different base absent at review and its branch comparison is not current-primary evidence. Do not retry either unchanged. No exact FTS or Redpanda owner exists; `RPD-003` only pipelines ordered replication requests. See [T248 guide](T248_DEAD_LETTER_QUEUE.md), [benchmark](BENCHMARK.md#t248-bounded-visibility-queue-dead-letters), [CP1911](GOAL_PROGRESS.md#cp1911--2026-11-17-t248-exact-commit-disposition), and [CP2335](GOAL_PROGRESS.md#checkpoint-cp2335--t248-dead-letter-queue-deferred--2026-11-29). |
| `T249` queue capacity, age, retry, and consumer-lag metrics | Engine `CH-027` is generic scheduler observability; `CH-016` exposes stats for a different async-insert queue | Backlog `CH-09` owns the bounded async-insert buffer, not `DeadLetterQueue` | No exact row; `CH-U23` is adjacent async-insert queue status and flush | `DeadLetterQueue.Stats(now)` has no in-tree non-test caller and is a separate type from T248's `VisibilityQueueWithRetry`. Existing tests cover capacity, readiness, age, retries, and nil receivers. Its five-run median is 615.4 ns/op, 0 B/op, 0 allocs versus 2,053 ns/op, 12,288 B/op, 1 allocation for manual copy-and-scan (3.34x faster at the measured 4,096 pending/128 dead-letter fixture). This improves an opt-in scrape API, not a current production path. Exact old SHA `6c6062c8c85298187f32ecb71ee9926486a8a0d5` remains deferred unchanged; the separate queue-stats implementation is already represented on primary (CP2323). No exact FTS or Redpanda owner exists; `RPD-003`'s ordered in-flight replication window is a different metric/workload. See [stats guide](QUEUE_STATS.md), [benchmark](BENCHMARK.md#t249-queue-metrics-snapshot), [CP1912](GOAL_PROGRESS.md#cp1912--2026-11-17-t249-exact-commit-disposition), and [CP2323](GOAL_PROGRESS.md#checkpoint-cp2323--t249-queue-stats-is-represented--2026-11-29). |
| `T250` gap-safe durable sequence allocation | Engine `MZ-033` global timestamp-range grants and `TT-040` journal sequence use are adjacent; neither is the same local durable allocator | Backlog `TR-03` replica progress barriers and `TR-10` sequence-bearing snapshot manifests are adjacent, not allocators | No exact Product Idea Gaps row; `T-U39` per-space changefeed sequences are adjacent | `hatDataStructure.DurableSequence` has no in-tree non-test caller. Focused tests cover persist-before-publish, retry after failed persistence, nil/overflow rejection, and uniqueness under 64 concurrent calls. Five-sample medians are 1.964 ns/op for atomic increment and 8.304 ns/op for `Next` with a no-op persistence callback (4.23x slower; both zero bytes and allocations); `Current` is 4.840 ns/op. A real storage callback adds latency. This is an opt-in durability API, not a current-path optimization. Exact branch SHA `d302c2e9a74b5b83b4e532b435207005c1563906` was deferred before tests because it conflicts with the existing API and replaces compatible tests; its 3.24x branch claim is unverified and measures different work. Do not retry that commit or its measurements unchanged ([CP1914](GOAL_PROGRESS.md#cp1914--2026-11-17-t250-exact-commit-disposition), [CP2327](GOAL_PROGRESS.md#checkpoint-cp2327--t250-durable-sequence-is-represented--2026-11-29)). No exact FTS or Redpanda owner was found. |

### Round 2 multi-part TREE idea: T218

`T218` is implemented by Engine `TT-020`'s public
`hatDataStructure.OrderedIndex.Range`; callers can bound a composite-key
prefix with the smallest and largest suffix. It has no exact Product Idea Gaps
row. Backlog `TR-25` is related but distinct: its SQL `SQLIndexInt64` resolver
handles equality prefixes plus one range predicate in the SQL planner. Product
Idea `CH-U18` prunes ordered primary marks, while `CH-23` recommends prefix
layouts; neither is the generic in-memory TREE range owner. No direct FTS or
Redpanda match was found.

Focused `TT-020` tests cover composite inclusive bounds, equal bounds with
duplicate keys, matching and missing tail keys, and inverted ranges. Its
100,000-entry middle-range benchmark reports a 44,680 ns/op median versus
56,991 ns/op for `Seek` plus caller-side filtering, with zero allocations in
both paths. A non-test repository search found no `NewOrderedIndex` caller, so
this is an existing public-API microbenchmark, not evidence of an application
path gain. The CP2056 branch `OrderedIndex.Upsert` edit was not measured and its
prefix-versus-scan comparison omitted index build/rebuild costs. The separate
`CANDIDATE-TT020-RANGE-UPPER-BOUND-SUFFIX-001` follow-up passed parity tests but
closed before candidate timing: unchanged-source control spreads were 14.37%,
6.56%, and 44.65% against a 5% limit. Do not repeat that schedule unchanged;
the T218 API capability is already present and adds no new eligible
current-path optimization. See [Round 2 T218](INSPIRATION_ROUND2.md),
[TT-020 benchmark and closure](BENCHMARK.md#tt-020-generic-multi-part-ordered-ranges),
and [history](GOAL_PROGRESS.md).

### Round 2 standalone hash-index idea: T219

`T219` has no exact Product Idea Gaps or Engine Ideas row. Backlog `TR-58`
covers sparse-container lower-bound search in `RoaringBitmap`, which is a
different index owner; no exact Redpanda counterpart was found.

The current owner is the public `hatDataStructure.HashIndex[T,K]`. A repository
search found no non-test constructor caller; external use is unknown. Existing
tests cover the mutable index contract, and
`TestHashIndexLookupCapacityCandidateParity` compares the live result against
the test-only exact-capacity variant across unique and non-unique indexes,
misses, updates, deletes, clear/reinsert, output ordering, and destination reuse.
That test-first parity passed before measurement. The saved 10,000-entry
baseline reports unique lookup at 34.14–36.29 ns/op with zero allocations and
non-unique lookup neutral versus `FunctionalIndex`.

Two separate candidates remain deferred: the branch-only immutable
`PackedHashIndex` lacks a current snapshot consumer and matched rebuild
measurements; the behavior-preserving `LookupInto` exact-capacity variant had
no candidate timing because five of six unchanged-source A/A controls exceeded
the stability limit. Do not repeat the closed eight-pair, one-second schedule.
Reopen only with a materially revised preregistered method, a fresh eligible
host gate, and exact caller-relevant results. Neither candidate is counted as
an eligible current-path optimization. See [T219's source status](INSPIRATION_ROUND2.md),
[benchmark history](BENCHMARK.md), and [prior disposition](GOAL_PROGRESS.md).

### Round 2 T224 partial-index source reconciliation

Round 2 `T224` and Product Idea `T-U24` belong to the same partial/conditional
index feature family, but they are separate implementations and lifecycle
owners. T224 is the opt-in `HatTrie.CreateSQLJSONPartialIndex` SQL JSON path;
it uses one indexed equality plus a configured predicate equality. T-U24 is
the generic `ConditionalIndexCatalog`, with readiness, generation fencing,
rebuild, and atomic replacement. Group the source ideas together for
deduplication, but keep their caller, lifecycle, and measurement evidence
separate.

The T224-focused tests cover predicate restriction, SQL parity, refresh after
writes, and index consistency. No non-test caller registers this index. Its
checked-in benchmark defines a partial-index refresh comparison but has no
retained run or end-to-end lookup/update measurement. Do not count this as a
current-path optimization. The prior docs-only wrappers and unverified
performance report were rejected at CP2062 for missing cleanup guarantees and
an unsafe publisher; do not retry them unchanged.

Backlog `TR-23` is functional-expression indexing and `TR-53` is shared
posting storage; these are neighboring implementation primitives, not another
predicate-index owner. Engine `TT-027` covers generated-column dependencies,
Product `T-U15` catalogs named-space declarations, and Backlog `CH-18` is
projection-refresh status; those are adjacent concerns. No exact FTS/Tantivy
or Redpanda row was found. T224 remains open pending a real caller and
cleanup-safe matched lifecycle measurements, as recorded in the [Round 2 T224 source row](INSPIRATION_ROUND2.md).

### Backlog rows screened without a Product Idea Gaps counterpart

| Inspiration Backlog row | Engine Ideas | Round 2 | Owner, caller, tests, benchmark, and disposition |
| --- | --- | --- | --- |
| `CH-18` projection refresh lag and failure state | Engine `MZ-041` reports a freshness SLA for managed materialized views; it is adjacent scheduler-level policy, not the projection runner's applied/observed sequence and last failure status. | Round 2 `C204` carries idempotency metadata through projection refresh; it does not expose lag or failure status. | No exact Product Idea Gaps, FTS, or Redpanda row was found; Product `M-U15` is adjacent source lifecycle/frontier status. Owner is opt-in `hatSql.IncrementalProjectionRunner.Status`; non-test source search found the exported constructors but no in-repository caller and no application reader of `Status`. `TestCH018ProjectionRefreshStatusTracksLagFailureAndRecovery`, `TestCH018ProjectionRefreshStatusBoundsErrorsAndTracksRebuild`, and `TestCH018ProjectionRefreshStatusDefaultsOffAndReportsUnappliedFutureInput` cover recovery, bounds, defaults, and lag state. The saved five-sample coalesced 32-change `Apply` median is 4.638 ms/op before and 4.717 ms/op after status bookkeeping (1.02x, +1.7%, within short-run variance), with 3 fewer B/op and unchanged 30,177 allocations. `Status()` is 16.75 ns/op, 0 B/op, and 0 allocations, 3.54x the `Checkpoint()` control. This is an optional diagnostic API and its bookkeeping is not a measured current-caller optimization. No CH-18-specific failed optimization attempt was found. Exclude it from the eligible behavior-preserving optimization count. See [CH-018 guide](CH018_PROJECTION_REFRESH_STATUS.md) and [benchmark](BENCHMARK.md#ch-018-projection-refresh-lag-and-failure-state). |
| `CH-20` parallel-replica read coordinator | Engine `CH-034` is the closest overlap: both fan out independent read partitions across replicas with bounded concurrency and ordered output; CH-20 uses caller-assigned replicas and stops on reader error, while CH-034 assigns replicas round-robin and retries failed ranges. | Round 2 `C242` parallelizes backup restore of independent parts, not query reads; `T202` is leader election. | `hatPipeline.RunParallelReplicaReads` is opt-in and has no non-test in-repository caller. Tests cover ordered results and bounded concurrency, reader-error cancellation, invalid and duplicate assignments, caller cancellation, and concurrent result slots. The saved five-sample synthetic 32-partition benchmark reports 33.858 ms/op sequential versus 4.277 ms/op parallel for 100 us sleeping callbacks (7.92x faster, but +5,397 B/op and +29 allocations); no-op callbacks regress from 1,140 to 23,185 ns/op (20.3x slower, +4,380 B/op, +21 allocations). This is a latency-bound opt-in capability, not a current-path optimization. Product `T-U49` single-request hedging, FTS `FTS-024` shard pruning and `FTS-025` region preference, Materialize I/O `MIO-002` parallel source snapshots, and Redpanda `RPD-019` partition skew are adjacent rather than exact owners. No CH-20-specific failed optimization attempt was found. Do not count CH-20 and overlapping CH-034 as separate eligible optimizations. See [CH-20 guide](CH020_PARALLEL_REPLICA_READ.md) and [benchmark](BENCHMARK.md#ch-20-parallel-replica-read-coordinator). |
| `CH-21` read-in-order early LIMIT completion | Engine `CH-021` is object-storage tiering, an unrelated numeric collision. | Round 2 `C219` is per-group LIMIT BY and Product `CH-U45` plus Round 2 `C221` are WITH TIES; these are adjacent limit semantics, not early ordered-scan termination. | The materialized `ExecuteSQLQuery` path stops eligible ordered-index scans after `OFFSET + LIMIT`; `LIMIT 0` visits no rows, and positive `MaxRows` budgets keep the full source check. `hat/hatCache/ch021_read_in_order_test.go` covers exact rows, visit counts, OFFSET, zero limit, and source-budget errors. The saved five-sample 20,000-row LIMIT 3 benchmark reports 3,701,185 ns/op, 6,774,116 B/op, 40,962 allocs before and 4,700 ns/op, 6,065 B/op, 30 allocs after (787.49x CPU, 1,116.92x fewer bytes, 1,365.40x fewer allocs). This is a measured current-path optimization. No CH-21 early-LIMIT-specific failed attempt was found; CH-021 object-tier history is a numeric collision. The current worktree has uncommitted `query.go` and `limit_by_test.go` edits that extend the shared ordered-stream helper for per-group LIMIT BY; the saved CH-21 benchmark does not measure those edits. The focused CH-021 regression test passes on the current worktree, but it does not validate or benchmark the per-group candidate. No exact FTS or Redpanda row was found. See [CH-021 guide](CH021_READ_IN_ORDER.md) and [benchmark](BENCHMARK.md#ch-021-read-in-order-early-limit-completion). |
| `CH-23` workload-based primary-key prefix advice | Engine `CH-023` is selective partition restore, an unrelated numeric collision. Product `CH-U18` prunes ordered primary marks and `CH-U11` recommends JSON-path skip indexes; neither recommends composite primary layouts. Product `M-U45` selects incremental join arrangements, an adjacent but different owner. | Round 2 `T218` exposes generic inclusive `OrderedIndex.Range`; it does not derive workload-history advice. Backlog `TR-25` plans a leading-equality plus terminal-range composite index, not a primary-layout recommendation. No exact FTS, Materialize I/O, or Redpanda owner was found. | `hatSql.SQLIndexAdvisor.observeSlowQuery` records bounded conjunction prefixes only for successful slow `CACHE` scans when the optional `QueryOptions.IndexAdvisor` is configured. `PrimaryPrefixRecommendations(maxFields)` returns deterministic, read-only advice; it does not change layouts or query plans. A non-test search found no in-repository call to the recommendation method. Focused tests cover equality-before-range order and copied results, snapshot round-trip including legacy v1, and invalid-snapshot atomicity. The saved five-run Ryzen 9 5950X comparison reports slow-unindexed observation at 11,504→11,932 ns/op (+3.7%), +153 B/op and +2 allocs; covering-shape observation at 12,781→13,263 ns/op (+3.8%), +152 B/op and +2 allocs; existing primary-order reporting at 7,996→8,194 ns/op (+2.5%) with unchanged bytes and allocations. The new prefix report is 15,388 ns/op, 15,592 B/op, and 28 allocs, with no before baseline. These are opt-in advisor/reporting costs, not a measured current-path optimization. No CH-23-specific failed candidate was found; exclude this advisory feature from the eligible optimization count. See [SQL Index Advisor guide](SQL_INDEX_ADVISOR.md) and [saved benchmark](BENCHMARK.md#sql-primary-prefix-advice-ch-023). |
| `CH-33` UUID typed encoding and scalar functions | No exact Engine UUID table-storage row; Engine `CH-034` is parallel replica range reads, an unrelated numeric collision. | No exact Round 2 UUID table-storage row was found. | The fixed-width typed-table candidate existed only in a test branch and was reverted. Current `hatSql.SQLUUID` remains a canonical string, and `hatSchema.TypeUUID` generates that string-backed type. Current `SQLRowBinaryUUID` is a 16-byte wire codec, not the rejected typed-table storage representation. Existing SQL/schema and RowBinary tests cover those current string/wire contracts, not the rejected storage branch. In the 4,096-value comparison, fixed storage cut retained payload from 212,992 to 65,536 bytes (3.25x lower) but slowed physical scanning from 1,000 to 1,988 ns/op (1.99x); public reads slowed from 17.55 to 51.41 ns/op (2.93x) and added 48 B/op plus one allocation. This is a measured regression and a completed rollback, not an open candidate; do not retry the representation unchanged. No exact FTS, Tarantool, Materialize I/O, or Redpanda counterpart was found. See [CH-033 UUID storage evaluation](BENCHMARK.md#ch-033-uuid-typed-table-storage-evaluation) and [the catalog rejection record](GOAL_PROGRESS.md). |
| `CH-34` IPv4 and IPv6 typed encoding and functions | No exact Engine IP-address row; Engine `CH-034` parallel replica range reads is an unrelated numeric collision. | No exact Round 2 IPv4/IPv6 encoding row was found. | Current owners are `hatSql.SQLIPv4` (`uint32`) and `hatSql.SQLIPv6` (`[16]byte`) with strict parsers, canonical formatting, explicit schema types, and fixed-width RowBinary encoding/statistics. The SQL parser, generated schema types, and RowBinary import/export paths use these types; focused coverage is in `ip_types_test.go`, `row_binary_test.go`, `row_binary_stream_test.go`, and the CH-050 import tests. The saved four-row codec comparison reports 1,356 vs. 1,084 ns/op, 1,904 vs. 1,656 B/op, 32 vs. 23 allocations, and 104 vs. 80 payload bytes for string vs. typed values (1.25x faster CPU, 1.15x lower B/op, 1.39x fewer allocations, 1.30x smaller payload). This is an opt-in typed schema/codec result and does not include input parsing or result formatting; it is not a default string-path speedup. No CH-34-specific rejected performance implementation was found. No exact Product Idea Gaps, FTS, Tarantool, Materialize I/O, or Redpanda counterpart was found. Keep this typed IP owner distinct from CH-33's reverted UUID table-storage representation. See [CH-034 typed IP RowBinary measurements](BENCHMARK.md#ch-034-typed-ipv4ipv6-rowbinary). |
| `CH-35` enum physical encoding and schema validation | Engine `CH-035` is remote SQL shard pruning, an unrelated numeric collision. `CH-046` optional wire dictionary encoding and `MZ-026` dictionary arrangements are adjacent but distinct owners. | No exact Round 2 enum physical codec row. `T221` is bitmap membership; `T227` changes previously accepted enum/value shapes and the `NotNull` error path, so that validation-contract candidate was rejected. | `hatSql.SQLRowBinaryEnum8/16` stores schema-validated zero-based codes in one or two bytes while labels stay in schema metadata; `hatSchema.TypeEnum8/16` generates the corresponding Go types. RowBinary, stream, bitmap/adaptive/delta, stats, read-accounting, and import paths support the codes. Focused coverage is in `hat/hatSql/enum_row_binary_test.go` and `hat/hatSchema/enum_test.go`. The 10,000-row/four-label fixture reports 1.20x faster encode, 6.13x lower B/op, 1.38x fewer encode allocations, and 6.75x smaller payload; default decode is 1.11x faster with 2.00x fewer allocations. These opt-in typed RowBinary results are not default string-path gains. The historical indexed-parallel candidate was rejected because all eight workload medians used more bytes and allocations; the eight-row case added 8,192 B and one allocation, and timings were mixed and uncalibrated. Do not repeat that candidate schedule unchanged; later fallback and fixed-width-boundary work is recorded separately in `GOAL_PROGRESS.md`. No exact FTS, Tarantool, Materialize I/O, or Redpanda enum-storage counterpart was found; CH-U16, CH-51, MZ-026, and FTS-018 cover adjacent dictionary or facet workloads, not schema-aware enum RowBinary. See [SQL enum types](SQL_ENUM_TYPES.md) and [CH-035 benchmark](BENCHMARK.md#ch-035-compact-sql-enum-rowbinary-values). |
| `MZ-35` arrangement shard locality hints | Engine `MZ-035` is the separate `IncrementalMultiset` owner, a numeric collision. Engine `MZ-038`'s typed-table sorted-range APIs order rows but do not select arrangements by locality. | Round 2 `M214` reuses arrangement metadata across compatible plans; that is adjacent cache reuse, not locality-scored selection. No exact Round 2 owner was found. | Product `M-U11` reuse advice, `M-U12` arrangement annotations in `EXPLAIN`, and `M-U45` incremental-join index selection are adjacent, not duplicate owners. FTS/Tantivy `FTS-025` has partial replica-region preference after consistency filtering but no non-test selector caller or end-to-end cache benchmark; `FTS-022` concerns physical text-row sorting. Redpanda `RPD-005` partially overlaps in-memory ordered ranges, while its durable run-layout residual is parked under `RPD-004`; `RPD-019` is partition-work scheduling. Materialize I/O `MIO-001` buffer residency and `MIO-002` initial-source snapshot parallelism are separate. The current owner is `hatSql.RecommendSQLArrangement` using bounded `SQLArrangementMetadata.Locality` and `SQLArrangementWorkload.LocalityHints`; hints add advisory selection weight only when query shape matches, and empty hints preserve existing scoring and ties. Focused tests cover matching choice, no-hint parity, normalization/bounds, and the public API. No non-test in-repository call was found. The saved five-sample 100 ms selector medians are 464.9 ns/op, 56 B/op, 3 allocs without hints versus 507.5 ns/op, 80 B/op, 4 allocs with hints (1.09x CPU, +24 B, +1 allocation). This synthetic selector comparison is not an application-path gain; exclude this optional advisor from the eligible optimization count. No MZ-35-specific failed or rolled-back production attempt was found; Engine MZ-035's separate multiset candidate schedule is not evidence for MZ-35. See [MZ-035 Arrangement Locality Hints](MZ035_ARRANGEMENT_LOCALITY.md) and [benchmark](BENCHMARK.md#mz-035-arrangement-locality-hints). |
| `MZ-37` worker-local exchange batching | `MZ-037` is the distinct incremental weighted Top-K operator, not a match | No direct row | `hatPipeline.WorkerLocalExchange` is implemented and covered by focused lifecycle, routing, and handler-error tests. The five-sample synthetic four-partition benchmark reports 94.48 vs. 12.87 ns/op (7.34x faster), with zero allocations on both paths, but no non-test in-repository constructor caller was found. Treat this as an existing opt-in API result, not a production-path gain or new candidate. The historical `MZ037`/C213 scratch-reuse deferral applies to the Top-K operator and is not a failure of this worker-local exchange. See [MZ-37 guide](MZ037_WORKER_LOCAL_EXCHANGE.md) and [benchmark](BENCHMARK.md#mz-037-worker-local-exchange-batching). |
| `MZ-38` dynamic dataflow worker scaling | Engine `MZ-038` is the separate typed-table sorted-order/range arrangement owner, a numeric collision. | `M222` replicates compute workers for maintained-index availability; it does not resize caller-owned pipeline stages. `C212` is a join-probe-key numeric collision. | Product `CH-U39`/`M-U23` query admission and `T-U30`'s fiber scheduler are adjacent but do not own this pipeline. Current `hatPipeline.ResizablePipeline` lets a caller resize bounded stage workers; it does not preempt active callbacks or move stage state, which remains caller-owned. No non-test in-repository constructor caller was found. Focused tests cover scale-up value parity, queued-value draining on downscale, stage failure propagation, and validation. The saved five-sample 256-value/two-stage benchmark reports the existing fixed `Pipeline` at 182,655 ns/op, 4,647 B/op, 24 allocations; resizable with fixed workers is 235,839 ns/op, 4,472 B/op, 29 allocations (1.29x CPU and five more allocations); scaling 1-to-4 is 231,842 ns/op, 4,708 B/op, 33 allocations (1.27x CPU and nine more allocations). This is opt-in control-plane overhead, not a current application-path gain or behavior-preserving optimization. No exact Materialize I/O row was found; MIO-002 parallelizes initial source snapshots. FTS-024/025 cover shard exclusion and replica preference, not pipeline stage scaling. Redpanda RPD-019 partition-skew work, RPD-028 movable background workers, and RPD-032 compaction CPU allocation are adjacent queues with different owners. No MZ-38-specific failed/rolled-back attempt was found. Engine MZ-038's unstable packed-page and order-preserving bulk-update calibrations concern the distinct typed-table arrangement owner; do not transfer that no-retry history to `ResizablePipeline`. See [MZ-038 worker-scaling guide](MZ038_DYNAMIC_DATAFLOW_WORKER_SCALING.md) and [benchmark](BENCHMARK.md#mz-038-dynamic-dataflow-worker-scaling). |
| `MZ-39` operator fuel or yield budgets | Engine `MZ-039` is the separate `IncrementalDistinct` API, a numeric collision. Engine `CH-030` is a hard execution-step limit that errors, while `TT-033` budgets cooperative fiber scheduler steps; both are adjacent controls with different owners and effects. | `C233` is a per-query CPU-time budget with cancellation, and `T233` adds yield semantics to a `Space` transaction; neither is this SQL-operator fairness quantum. | Product `CH-U39` admission priorities and `T-U30`'s cooperative fiber scheduler are adjacent queue/scheduler owners, not SQL operator yielding. `SQLQueryOptions.OperatorYieldEvery` calls `runtime.Gosched` after existing SQL execution-control checks; zero remains the default, so existing scheduling stays unchanged. A source search found no non-test in-repository caller configuring the option. Focused tests cover the disabled default, quantum counting, cancellation, result parity, validation, and native-dataflow reach. The saved five-sample 4,096-row benchmark measures 1,376,788 ns/op, 1,409,630 B/op, 8,199 allocs with yielding disabled; quantum 64 is 1,504,495 ns/op, 1,409,651 B/op, 8,200 allocs (9.27% slower), and quantum 1,024 is 1,391,944 ns/op, 1,409,652 B/op, 8,200 allocs (1.10% slower). This opt-in fairness control is not a throughput optimization; enabling it intentionally changes scheduling. No exact Materialize I/O, FTS/Tantivy, or Round 2 owner was found: `MIO-001/002` concern storage residency and source snapshots, and FTS-031 deduplicates query-AST clauses. Redpanda `RPD-012` schedules upload work across partitions and `RPD-032` allocates compaction CPU by backlog; both are adjacent but different queues. No MZ-39-specific failed or rolled-back attempt was found. Exclude it from the behavior-preserving optimization count. See [MZ-039 operator-yield guide](MZ039_OPERATOR_YIELD.md) and [benchmark](BENCHMARK.md#mz-039-operator-yield-budgets). |
| `MZ-40` recursive convergence diagnostics and iteration bounds | Engine `MZ-040` is the unrelated incremental-percentile owner (numeric collision); Engine `MZ-036` is the separate generic bounded `RunFixpoint` scheduler. | No exact Round 2 recursive-convergence owner was found; `M215` is delta-join maintenance. | Product `M-U29` and Backlog `MZ-41` share the broader mutable recursive-reachability family; MZ-40 adds limits and stats to `ApplyWithOptions`, so count the shared API once. The API bounds affected sources, recursion depth, traversal steps, and emitted updates; it reports observed work, rejects negative limits, and leaves the existing `Apply` method unchanged. No non-test in-repository caller of `ApplyWithOptions` was found. Tests cover statistics, the single-insert fast path, parity, pre-mutation rejection, iteration and emitted-update limits, and invalid budgets. The saved three-sample 255-edge-chain results are `Apply` 30,029,433 ns/op, 26,122,280 B/op, 171,002 allocs; source/update-bounded `ApplyWithOptions` 28,968,193 ns/op, 26,162,632 B/op, 171,003 allocs (1.04x faster, but +40,352 B and one allocation); full bounds 41,189,034 ns/op, 34,991,008 B/op, 177,715 allocs (1.37x slower, +8,868,728 B and 6,713 allocations). This opt-in safety capability has no in-repository caller and is not a current-path optimization. The M064 SQL-wide fixpoint rollback and Engine MZ-036 scheduler deferral are separate scopes; no MZ-40-specific failed or rolled-back attempt was found. No exact Tarantool, FTS/Tantivy, Redpanda, or Materialize I/O counterpart was found; RPD-019 is only adjacent partition-work scheduling. See [MZ-40 guide](MZ040_RECURSIVE_CONVERGENCE_BOUNDS.md) and [benchmark](BENCHMARK.md#mz-40-recursive-convergence-bounds). |
| `MZ-41` recursive negative differential propagation | Engine `MZ-041` is the unrelated materialized-view freshness SLA (numeric collision). Engine `MZ-034` generic stateless signed-row operators and `MZ-036` generic fixpoint scheduler are adjacent but distinct. | Round 2 `M215` is stateful delta-join maintenance, not recursive graph retractions; no exact Round 2 owner was found. | Product `M-U29` is the direct broader recursive-maintenance family; Backlog `MZ-40` adds bounded convergence accounting to this same API, so count the implementation family once. The owner is opt-in `hatSql.IncrementalRecursiveReachability`: append-only constructors stay append-only, while explicit mutable mode applies insert/update/delete and emits signed row retractions. No non-test in-repository caller of `NewMutableIncrementalRecursiveReachability` or `Apply` was found. Tests cover cycle retractions, mixed-batch atomicity, validation, and naive-closure parity. In saved five-sample 1,024-edge comparisons, mutable leaf delete is 13,121 ns/op, 496 B/op, 7 allocs versus rebuild 148,622 ns/op, 114,752 B, 1,028 allocs (11.33x faster); mutable endpoint update is 20,518 ns/op, 1,368 B, 18 allocs versus 159,252 ns/op, 114,768 B, 1,029 allocs (7.76x faster). These are API-algorithm benchmarks without an in-repository consumer, not current-query gains or an eligible behavior-preserving optimization. Exact branch SHA `15de939e719291ff47d8862dc54bebcd53dc215f` was deferred at CP2388 before candidate tests because the base API was absent then; no candidate regression or rollback was measured, and that SHA is not a validated merge candidate. The current primary API does not retroactively validate the old branch SHA. No exact Tarantool, FTS/Tantivy, Redpanda, or Materialize I/O owner was found; RPD-019 is adjacent partition-work skew only. See [recursive reachability guide](INCREMENTAL_RECURSIVE_REACHABILITY.md) and [benchmark](BENCHMARK.md#m064b-mutable-recursive-reachability-retractions). |
| `MZ-42` dataflow dependency graph introspection | Engine `MZ-042` is the reverse source-to-view invalidation index used by `MaterializedViews.RefreshChanged`; it is a related invalidation owner, not this generic runtime graph. | Round 2 `M235` is a test-only parameterized-view reverse-index candidate; its v3 A/A spread failed the 5% gate (7.26% small, 6.45% fanout) before candidate timing, so keep that schedule closed. `M236` adds a generic callback API over absent `SQLDependencyGraph`; primary already selects changed views through `RefreshChanged`, and callback failures can leave partial side effects. Its exact SHA `2b6a97895734159998157ee5a6d850711e86d95d` remains deferred and closed to unchanged retry. | Product `M-U14` exposes SQL object dependencies and bounded closure; `M-U16` atomically stages session-local view DDL. These are adjacent SQL catalog/DDL owners, not runtime pipeline introspection. The local owner is opt-in bounded `hatPipeline.DataflowGraph` plus `Pipeline.Describe`; searches found no non-test caller, and default `Pipeline.Run` is unchanged. Tests cover detached deterministic snapshots, cycles/capacity, removal, limits, descriptions, and concurrent access. The saved 2,048-node chain benchmark reports Snapshot 523,249 ns/163,840 B/3 allocs, TopologicalOrder 399,021 ns/174,752 B/11 allocs, and Impact 582,490 ns/242,672 B/2,068 allocs. There is no equivalent prior execution path, so these are capability costs, not a behavior-preserving current-path optimization. SQL `ExplainDataflowGraph` is separate. M240 is a separate SQL exchange-topology proposal: exact SHA `e394a718fc2abbcc9343e5e3b99c462e2ce8ffa0` remains deferred before candidate tests due to a versioned JSON/DOT shape change, an unproven stage-inequality heuristic, and an unreproducible benchmark setup; do not retry unchanged. No MZ-42-specific failed candidate was found. No exact FTS/Tantivy, Tarantool, Materialize I/O, or Redpanda owner was found; FTS-008/028 concern phrase candidate pruning and searchable-field selection, while RPD-019 concerns partition-work skew. See [MZ-42 guide](MZ042_DATAFLOW_GRAPH.md) and [benchmark](BENCHMARK.md#mz-042-dataflow-dependency-graph). |
| `MZ-43` per-operator frontier lag metrics | Engine `MZ-043` is transactional DDL (numeric collision); Engine `MZ-027` is arrangement-memory telemetry, adjacent but distinct. | Round 2 `M242` exposes SQL update/batch/frontier counters and `M245` adds progress throughput and input-to-output latency through `SQLDataflowMetricsCatalog`; `M243`/`M244` report arrangement memory and compaction debt. These overlap in observability, not implementation. | Product `M-U15` reports source-level lifecycle/frontier/lag; `M-U26` is a bounded SQL metrics catalog and `M-U37` is compaction diagnostics. The local opt-in `hatMetrics.OperatorFrontierRegistry` feeds Prometheus operator-frontier and lag gauges. No non-test constructor or monitoring configuration caller was found; the default exporter path has no registry cost. Registry advance/snapshot are within noise of the source-frontier registry at 128 names with identical allocations. Enabling the scrape is 219,176 ns/op and 25,229 response bytes, 185,720 B/op, 606 allocs versus disabled at 145,748 ns/op and 6,572 response bytes, 68,150 B/op, 592 allocs (1.50x CPU, +18,657 response bytes, +117,570 B, +14 allocs); keep this diagnostic feature opt-in, not in the behavior-preserving optimization tally. The initial `fmt.Fprintf` exporter was replaced by direct builder writes before the final benchmark, reducing CPU 12.1%, bytes 4.8%, and allocations 51.4%; this is not a separate rejected candidate. FTS-036 search metric lanes, Tarantool `T-U45`/`T-U46` operation/index statistics, and Redpanda `RPD-019` partition-work skew are adjacent, not exact owners; no exact Materialize I/O owner was found. No MZ-43-specific failed candidate was found. See [MZ-43 guide](MZ043_OPERATOR_FRONTIER_LAG.md) and [benchmark](BENCHMARK.md#mz-043-operator-frontier-lag). |
| `MZ-44` session snapshot consistency tokens | Engine `MZ-008` provides underlying `AsOfFrontier` query execution but not a signed token handoff; Engine `MZ-044` costed EXPLAIN is a numeric collision. | Round 2 `M210`/`M211` define historical `AS OF` and frontier-boundary semantics, not a cross-query signed token; `M239` annotates plan snapshots. | Product `M-U04` coordinates multi-source snapshots, `M-U09` persists frontier snapshots, and Tarantool `T-U08` binds a snapshot to an exact WAL coordinate; these are adjacent snapshot owners with different contracts. Current `hatSql.SQLSnapshotTokenCodec` is stateless HMAC-SHA256 with issue time and a uint64 frontier, applied through existing `BeginSQLSnapshotAt`; it is not authorization, and source access remains resolver-checked. The default empty token path adds no work, and no non-test in-repository constructor caller was found. Tests cover round-trip/query application, tampering/expiry, invalid settings/conflict, and default/stream execution. The saved five-sample query-with-token path is 3,790 ns/op, 4,384 B/op, 27 allocations versus direct `AsOfFrontier` at 2,993 ns/op, 3,800 B/op, 19 allocations (1.27x CPU, +584 B, +8 allocs); default live query is 2,924 ns/op, 3,784 B/op, 18 allocations, so token use is 1.30x CPU, +600 B, +9 allocs. Encoding/decoding also adds 612/617 ns and 9/7 allocations. This additive consistency capability is not an existing-path performance optimization. No exact Materialize I/O, FTS/Tantivy, or Redpanda owner was found; MIO-002 concerns parallel initial source hydration. No MZ-44-specific failed/rolled-back attempt was found; Engine MZ-044's costed-EXPLAIN history is a separate collision. See [MZ-044 token guide](MZ044_SNAPSHOT_TOKENS.md) and [benchmark](BENCHMARK.md#mz-044-session-snapshot-tokens). |
| `MZ-45` transactional source-to-sink boundary | Engine `MZ-012` is the exact existing sink-owned transaction API: `CommandJournalExactlyOnceSink` commits output with its journal watermark and reloads that watermark after restart, with the guarantee conditional on the sink transaction. Backlog `MZ-12` is the unrelated Kafka `ConsumerGroupFence`, a numeric collision. | Round 2 `M231` per-record identities, `M232` exact-message checkpoints, `M233` retry execution, and `M234` bounded pending output are adjacent contracts with separate deferred/no-retry histories; do not transfer those failures to MZ-45. | Backlog `MZ-45` is already covered by Engine `MZ-012`, not Backlog `MZ-12`; count this implementation once. Product `M-U18` is a SQL idempotency/frontier ledger with a different owner, and Backlog `MZ-20` two-phase coordination and `MZ-21` token derivation remain adjacent. No non-test caller of `StartCommandJournalExactlyOnceSink` was found. The saved five-sample 100-record in-memory comparison is 129,303 ns/op, 142,146 B/op, 535 allocs for the at-least-once runner versus 126,302 ns/op, 141,969 B/op, 535 allocs for the transactional runner (0.98x CPU within noise, same allocations); it does not measure durable connector latency or establish a current-path gain. This is an additive safety contract, not a behavior-preserving optimization. FTS-017/029 bulk segment writes and Redpanda `RPD-006` remote object publication/retirement and `RPD-022` acknowledgement timing are different owners; no exact Tarantool or Materialize I/O owner was found. No MZ-45-specific failed candidate was found. See [MZ-012 sink guide](MZ012_EXACTLY_ONCE_SINK.md) and [benchmark](BENCHMARK.md#mz-012-exactly-once-sink-checkpoints). |
| `MZ-46` dependent-dataflow schema migration barrier | Engine `MZ-016` overlaps schema compatibility and rollout planning; Engine `MZ-046` is the unrelated frontier-aware cancellation numeric collision. | Round 2 `C154` coordinates rolling schema changes across replicas and shares barrier primitives, but its replica rollout plans and checkpoints have a different owner. `M229` adds typed changefeed schema evolution and `T228` adds tuple-format compatibility; preserve their separate no-retry histories. | Product `M-U02` manages connector compatibility/projection and `M-U40` source-version admission; neither is the dependent-dataflow cutover barrier. Tarantool `T-U20`/`T-U21` convert per-space data and `TT-030` publishes catalog DDL; these are adjacent. Materialize I/O `MIO-002` is parallel initial source snapshot loading, not schema rollout. No exact Product Idea or FTS/Tantivy row was found. Redpanda `RPD-003` pipelines ordered replication but does not coordinate schema changes. Current owner is the bounded opt-in `hatPipeline.SchemaMigrationBarrier` prepare/acknowledge/commit protocol. It does not store or apply schemas, pause tables, or affect default query behavior; the caller validates and applies schema. A non-test search found only the constructor definition and no application caller. Focused tests cover exact-version/dependency acknowledgement, deterministic snapshots, bounds, abort/forget, and restore. For four dependencies, the direct-set lower bound is 21.19 ns/op, 0 B, 0 allocs; barrier `Acknowledge` is 56.45 ns/op, 7 B, 0 allocs (2.66x versus that lower bound). The initial status-returning acknowledgement was 257.5 ns/op, 240 B, 3 allocs and was split into the lean normal acknowledgement plus diagnostics. This additive capability cost does not establish a current-path optimization. Keep C154f/C154g no-retry dispositions with C154, not MZ-46. See [MZ-046 guide](MZ046_SCHEMA_MIGRATION_BARRIER.md) and [benchmark](BENCHMARK.md#mz-046-schema-migration-barrier). |
| `MZ-47` timeline recovery and frontier reconciliation | Engine `MZ-006` provides an antichain frontier primitive and `MZ-046` derives frontier-aware cancellation; both are adjacent. Engine `MZ-047` session compute routing is an unrelated numeric collision. | Round 2 `M209` covers monotone logical frontiers, `M226` durable shard/frontier ownership, and `M228` committed-offset restart; these are distinct owners, and their rollback/no-retry records stay separate from MZ-47. | Product `M-U46` exports/imports durable state with atomic frontier application, `M-U47` emits progress-only subscription frames, and `M-U48` handles connector retry/quarantine; none reconciles persisted and observed component checkpoints. Tarantool `T-U08` binds snapshots to a WAL coordinate. Materialize I/O `MIO-001` buffer residency and `MIO-002` initial source snapshots are different concerns. No exact FTS/Tantivy or Redpanda row was found; `RPD-006` publishes/retires remote objects and `RPD-019` schedules skewed partition work. Current owner is opt-in `hatPipeline.ReconcileTimelineRecovery`: it returns detached, sorted adopt/replay/quarantine decisions, does no I/O, and does not mutate a registry. A non-test search found only its definition and no caller. Focused tests cover exact adoption, replay, ahead/mixed-progress quarantine, duplicate/mismatched IDs, invalid bounds, limits, deterministic order, and detached output. At 128 components, the typed-slice planner is 30,699 ns/op, 27,184 B, 5 allocs versus a manual linear scan at 53,506 ns/op, 16,584 B, 4 allocs (1.74x faster but +10,600 B and one allocation). The earlier map-based variant used 39–46.7 us, 51,536 B, and 8 allocations; it was replaced by sorted typed slices, and do not retry it unchanged. This recovery-control-plane API has no current caller and is not an eligible optimization. See [MZ047 timeline recovery](MZ047_TIMELINE_RECOVERY.md) and [benchmark](BENCHMARK.md#mz-047-timeline-recovery). |
| `TR-05` parallel relay and applier queues with ordering fences | No exact Engine row. `TT-006` is bounded hot-standby WAL catch-up, while `CH-033`/`CH-034` fan out distributed reads; those are adjacent owners, not this live replication write path. | No exact Round 2 row. `T209` is relay/applier backpressure and was deferred because the proposed admission behavior can drop non-durable work; it does not establish a safe fanout optimization. | Current primary implements bounded HTTP target-group fanout in `hatCache.HTTPReplicator.executeReplicationTaskGroups` (`DefaultReplicationMaxInFlightTargets=4`), preserving result slots in topology order. `cmd/hatrie-cache/main.go` wires the configured value. The separate opt-in gRPC stream has a bounded per-target acknowledgement window, sequence-matched acknowledgements, and per-key replay safety; it is not a new transport-neutral change. `TestHTTPReplicatorBoundsParallelTargetGroups`, `TestHTTPReplicatorSyncAllChecksDigestTargetsConcurrently`, `TestReplicationGRPCStreamCollectFlightPreservesOrderAndCarry`, `TestExecuteCacheCommandAllowsOutOfOrderReplicationForDifferentKeys`, and `TestExecuteCacheCommandSkipsDuplicateReplicationSequence` cover bounds, ordering, and replay behavior. The saved four-target local HTTP fixture (2 ms handler delay) reports serial 9.544 ms/op, 48,172 B, 420 allocs versus bounded-four 2.618 ms/op, 55,269 B, 432 allocs: 3.65x latency reduction for this latency-bound workload, with 1.15x heap and 12 additional allocations. The separate 10,000-write/32-caller gRPC fixture completes all keys and reports 167.797 ms, 1.082 MB wire, 315.918 MB cumulative heap, and 2,818,945 allocations versus HTTP at 178.079 ms, 1.869 MB wire, 352.842 MB heap, and 3,634,481 allocations; the transport is opt-in and this is not a matched production deployment result. The zero-wait batch default also retains a 1.6% single-caller throughput cost; a 25 us wait reduces wire bytes further but is slower and allocates more, so it is not the default. Failure history: the old global source-sequence fence rejected valid out-of-order writes and delivered only 4,402/10,000 keys, so that path has no valid performance result; transport-wide direct HTTP task dispatch was removed after a 1.5% CPU regression, and a shared-constructor variant was removed after a 2.1% regression. Do not retry either reverted shape unchanged. Redpanda `RPD-003` is a direct overlap and must not be counted twice; Product `T-U37` is an adjacent applier throttle, and no exact FTS or Materialize I/O row was found. Count the existing bounded HTTP fanout once as an already-implemented path; keep the opt-in gRPC transport distinct from behavior-preserving candidates. See [TR-05 measurements](BENCHMARK.md#replication-target-fanout), [pipelined live gRPC](BENCHMARK.md#pipelined-live-grpc-replication), and the [RPD-003 crosswalk](REDPANDA_IDEAS.md). |
| `TR-17` tuple arena or slab allocation (artifact label `TR-017`) | Engine `TT-017` is run-level Bloom filtering and `TT-018` is page-index residency; both are numeric collisions, not tuple-allocation owners. No exact Engine row was found. | Round 2 `C212` avoids canonical-string allocation for numeric and boolean join probes, an adjacent key-hashing path rather than per-row SQL execution-envelope allocation. No exact row was found. | Product `T-U44` reports allocator-fragmentation diagnostics, not tuple allocation; `T-U41` is a stable ordered-index snapshot cursor. Redpanda `RPD-017` is adjacent immutable-buffer handoff, and no exact FTS/Tantivy row was found. Current primary's `hatSql.sqlExecRow` uses its existing scalar `singleAlias`/`singleRow` form in direct single-source stream operators and pre-sizes projected result maps; joins retain merge maps. `TestTR017SingleSourceExecRowUsesScalarFields` and `TestTR017IndexedOrderStreamPreservesProjectionAndPagination` cover representation and output/pagination. The saved 16,384-row, two-field ordered-stream benchmark with `LIMIT 32 OFFSET 8192` improves from 2,063,615 to 265,601 ns/op, 4,468,780 to 12,320 B/op, and 49,232 to 80 allocs/op (7.77x faster). `TR-17` and artifact/benchmark label `TR-017` are one adopted current-path optimization; count once as completed, not as open eligibility. Related C31 shared-map reuse failed its latency/resource gate, and the distinct CH-U04 external-DISTINCT single-source calibration closed before candidate timing on unstable 2,048/4,096-row controls; do not reuse either as TR-17 performance evidence or retry the closed calibration unchanged. See [TR-017 guide](TR017_SINGLE_SOURCE_ROW_FASTPATH.md), [benchmark](BENCHMARK.md#tr-017-single-source-sql-row-fast-paths), and [CH-U04 history](GOAL_PROGRESS.md#2026-11-27-continuation--ch-u04-single-source-row-context-preregistered). |
| `TR-18` zero-copy tuple field slices (artifact label `TR-018`) | Engine `TT-018` is page-index residency, a numeric collision; `TT-017` is run-level Bloom filtering. No exact tuple-field reader row was found. | Round 2 `T228` adds schema-version-compatible reads with a different compatibility contract; `C212` is join-key encoding. Neither is a borrowed RowBinary field reader. | Product `T-U41` is a stable zero-copy ordered-index cursor, not payload-field borrowing; `T-U40` negotiates tuple formats. FTS `FTS-017` concerns writing search-index segments, and Hatrie has no such segment writer. Redpanda `RPD-017` shares the broad immutable-buffer borrowing technique but owns wire/replication handoff rather than SQL RowBinary decoding. Materialize I/O `MIO-001` is buffer residency and `MIO-002` is initial-source snapshot loading; neither reads RowBinary tuple fields. Current primary's `hatSql.NewSQLRowBinaryBorrowedReader` exposes raw field ranges backed by the input and reuses one field slice; `TestTR018BorrowedRowBinaryFieldsBorrowInput`, `TestTR018BorrowedRowBinaryMatchesTypedBoundaries`, `TestTR018BorrowedRowBinarySupportsAllTypes`, `TestTR018BorrowedRowBinaryResetReusesReader`, and `TestTR018BorrowedRowBinaryRejectsMalformedInput` cover borrowing, type boundaries, reset, and invalid input. The saved same-payload 512-row/five-column benchmark reports 202,964 to 68,990 ns/op, 243,129 to 0 B/op, and 3,998 to 0 allocs/op (2.94x faster). `TR-18` and artifact/benchmark label `TR-018` are one adopted opt-in capability; fields expire on the next `Next`/`Reset`, retained values need copies, and default `DecodeSQLRowBinary` remains unchanged. Because this adds a borrowed-lifetime API contract instead of speeding an existing default path, exclude it from behavior-preserving current-path eligibility and count the idea once as implemented. No TR-18-specific failed candidate was found; RPD-017's separate wire-transfer and inbound-buffer A/A gates closed before candidate timing and remain no-retry boundaries, not TR-18 measurements. See [TR-018 guide](TR018_ZERO_COPY_ROW_BINARY.md), [benchmark](BENCHMARK.md#tr-018-zero-copy-rowbinary-reader), and [RPD-017 history](REDPANDA_IDEAS.md). |
| `TR-19` tuple field-offset cache | Engine `TT-019` is a covering secondary-index proposal, not a physical-field offset cache; no exact Engine row was found. | Round 2 `T217` proposes append-only in-memory columnar storage with different update/error semantics; no exact offset-cache row was found. | `hatSql.ColumnarBatch.PrepareFieldOffsets` records the physical representation kind and slot for repeated reads of a mixed-layout batch; `ColumnarBatch.Value` uses the prepared mapping, and the packing methods invalidate it before changing layout. `TypedTable` prepares it only when both the columnar cache and `FieldOffsetCache` are enabled. No non-test in-repository configuration enables that option, so this remains opt-in API evidence rather than an application-path result. Focused tests cover value parity, mutation invalidation, and default-off behavior. The five-run synthetic 128-row benchmark improves median lookup from 48.78 to 27.43 ns/op (1.78x), with 4 B/op and zero allocations on both paths; preparation costs 670.7 ns, 824 B, and 8 allocations once per batch. No exact Product Idea Gaps, FTS, or Redpanda row, and no TR-19-specific failed or rejected attempt, was found. `TR-19a`'s plain-only dispatch fast path is distinct. Count the existing opt-in API result once; do not claim a current-path gain or double-count TR-19a. See [TR-019 guide](TR019_TUPLE_FIELD_OFFSETS.md) and [benchmark](BENCHMARK.md#tr-019-tuple-field-offset-cache). |
| `TR-19a` plain columnar value dispatch | No exact Engine row: `TT-019` covers covering-index payloads, not physical-layout dispatch. Combined-checklist item `C168` is the same implementation, not another source-catalog row. | `C216` selects dictionary layouts and `T217` proposes append-only storage with different update/error semantics; neither is plain-value dispatch. | `ColumnarBatch.valueWithoutDecompressedCache` reads `Columns` directly only when every optional layout map is nil, preserving the existing specialized-layout precedence otherwise. Non-test callers include SQL filters/projections/aggregates, typed-table conversion, regex evaluation, and columnar merge. `TestTR019ColumnarValuePreservesPhysicalPrecedence` covers specialized-over-plain precedence, plain lookup, and missing fields. Its baseline benchmark reproduces the prior map-probe sequence on the same 1,024-value integer batch: five samples have medians 28.44 ns/op before and 12.06 ns/op after (2.36x), with 0 B/op, 0 allocs/op, and no retained memory. Product Idea Gaps `CH-U22` is direct append ingestion, not reads; no exact Product or FTS owner exists (`FTS-012` is bit-field unpacking), and Redpanda `RPD-017` is adjacent wire-buffer reuse, not column-layout dispatch. No TR-19a-specific failed or rejected attempt was found in `BENCHMARK.md` or `GOAL_PROGRESS.md`. Count this existing current-path fast path once, separately from TR-19's opt-in offset cache. See [TR-019 fast-path guide](TR019_COLUMNAR_VALUE_FASTPATH.md). |
| `TR-21` online secondary-index build / `TR-21a` `MaterializedSource` variant | Engine `TT-021` is an R-tree spatial index, and `TT-025` validates uniqueness; neither is this general equality-index build. | `T217` changes storage semantics, `T219` is a hash-index proposal, and `T220`/`T221` are R-tree/bitmap indexes; no exact online-build row was found. | `hatSchema.MaterializedSource.BuildSecondaryIndex` copies row-slice headers under a read lock, builds postings after unlocking, generation-checks before atomic publication, retries on concurrent writes, and maintains later inserts. Tests cover publication, unknown fields, concurrent inserts, and SQL resolver availability. The paired 10,000-row/64-value benchmark reports 5,079,753 vs. 1,720,430 ns/op, 4,653,758 vs. 1,291,623 build-time B/op, and 30,613 vs. 10,611 allocations (2.95x faster, 3.60x fewer build bytes, 2.89x fewer allocations); retained posting memory is not included in B/op. A non-test source search found only the method definition, not a caller, so this is API-level evidence; broader automatic builds remain open. Product `CH-U12` schedules background skip-index rebuild jobs and `T-U24` manages conditional-index catalog lifecycle; neither is this online equality builder. No exact Product Idea Gaps, FTS, or Redpanda row, and no TR-21-specific rejected attempt, was found. Count the shared `TR-21`/`TR-21a` implementation once. See [TR-21a guide](TR021_ONLINE_SECONDARY_INDEX.md) and [benchmark](BENCHMARK.md#tr-021-materializedsource-online-secondary-index-build). |
| `TR-22` online secondary-index rebuild and verification | Backlog `TR-21` covers online equality-index construction. Engine `TT-021` covers spatial indexing and `TT-041` owns SQL JSON rebuild resume checkpoints; neither supplies this post-build verification callback. | Round 2 `M219` batches background index creation and `M220` retires indexes after readers drain; both are adjacent, not rebuild verification. | Product `CH-U12` schedules background skip-index rebuilds and `T-U24` tracks conditional-index readiness; neither owns the verifier. No exact Product Idea Gaps row. FTS-017/029 segment writing and Redpanda `RPD-013` remote merging are distinct. Current owner is optional `hatSql.SQLIndexRebuildRequest.Verify`: it runs after `Run` succeeds, verifier errors leave the task failed, and requests without a verifier keep prior behavior. `TestTR022IndexRebuildVerificationMarksSuccessfulVerification`, `TestTR022IndexRebuildVerificationFailurePreventsSuccess`, and `TestTR022IndexRebuildVerificationSkipsWhenRebuildFails` cover those outcomes. The five 100 ms no-op benchmark samples report 3,209 ns/op, 819 B/op, 8 allocs without verification versus 3,005 ns/op, 844 B/op, 8 allocs with it (0.94x CPU within run-to-run noise, +25 B, same allocations). No non-test in-repository caller was found. This opt-in verification contract is not a behavior-preserving current-path optimization; count the existing API once as implemented capability, not as eligible work. No TR-22-specific failed implementation was found; TT-041's fsyncing checkpoint cost is separate. See [TR-022 guide](TR022_INDEX_REBUILD_VERIFICATION.md) and [benchmark](BENCHMARK.md#tr-022-index-rebuild-verification). |
| `TR-25` multi-column prefix range planner | Engine `TT-020` provides generic inclusive `OrderedIndex.Range`; it is an adjacent primitive owner, not the SQL resolver. | Round 2 `T218` covers the same ordered-range primitive family, but its public `OrderedIndex` API is distinct from typed SQL planning. | Product `CH-U18` prunes physical primary marks and `CH-23` advises primary-key layouts; neither owns the SQL composite resolver. FTS-004/014/015/022 cover row-ID docsets, rank, multi-valued range, and ordering, not SQL composite row selection; no exact Materialize I/O or Redpanda owner was found. Current owner is the opt-in `SQLIndexInt64` composite JSON index and `ResolveSQLCompositeIndexedRangeSource`/`BorrowSQLCompositeIndexedRangeSource`. The SQL planner uses borrowed immutable rows when supported; the public resolver still clones, and unsupported types/shapes fall back to scan. `TestSQLTypedInt64CompositeIndexAcceleratesEqualityPrefixRange` and `TestSQLCompositeRangePlannerBorrowsRowsWithoutChangingPublicCopies` cover query parity, rebuild refresh, and copy isolation. The saved five-sample 10k-row comparison reports scan 55.7–61.3 us/op, 13,328 B/op, 89 allocs versus indexed 13.0–13.7 us/op, 13,128 B/op, 62 allocs (recorded 4.31–4.70x faster). The two-field index stores 20 B per fully valid row before slice overhead and retains the shared decoded source snapshot; it is opt-in and disabled by default. Count this implemented behavior-preserving planner path once; do not double-count `TT-020`/`T218`. CP3458's related two-field composite-key allocation candidate was rejected at the allocation gate (3 allocations on both paths) before timing; do not retry that staging method unchanged. See [benchmark](BENCHMARK.md#typed-int64-composite-equality-prefix-range-index) and CP3458 in [GOAL_PROGRESS.md](GOAL_PROGRESS.md). |
| `TR-29` reverse index iterators with stable bounds | Engine `TT-020` shares `OrderedIndex` but specifies ascending bounded range scans, not reverse traversal. | Round 2 `T218` is the same ascending range API; no exact reverse-iterator row was found. | `hatDataStructure.OrderedIndex` exposes `Last`, strict/inclusive reverse seeks, and `LastSnapshotCursor`; the snapshot cursor remains stable across mutation while live iterators invalidate. Tests cover reverse traversal, snapshot survival, invalidation, and seek boundaries. On 1,024 entries, zero-copy reverse traversal is 2,255 ns/op, 0 B/op, and 0 allocations, 1.62x faster and 24,576 B lower than allocating materialization; it is slower than a caller-reused materialized slice at 862.2 ns/op, so the measured win is streaming/memory versus allocating materialization. C220's separate three-sample one/two-entry snapshot-seek fast paths improve reverse seek cases 1.16x–1.26x with no allocations. Ordinary iterator tiny-vector seeks were measured and left unchanged because setup cost dominated without a repeatable net win; do not retry that optimization unchanged. No non-test in-repository caller of the reverse-specific API was found. ClickHouse read-in-order is thematic inspiration, but no exact Product Idea Gaps, FTS, or Redpanda row or separate failed traversal implementation was found; the related C220 ordinary-iterator no-win is documented above. Count the existing reverse API and C220 snapshot-seek fast path once; do not double-count TT-020/T218. See [TR-029 guide](TR029_REVERSE_ITERATORS.md) and [benchmark history](BENCHMARK.md#tr-029-reverse-ordered-index-iterators). |
| `TR-30` materialized equality posting statistics | Engine `TT-023` accelerates equality lookup itself. | `C210` summarizes typed columns. `M218` is advisory point-lookup selection. | Product `M-U13` consumes cardinality data. FTS-002/058 order postings or scorers in a separate search path. No matching Redpanda owner found. `SQLResolverAdapter` supplies exact value counts and cached distributions to `sqlIndexedEqualityEstimate`. The TR030 schema tests check selection, nulls and functional indexes. [10k-row results](TR030_INDEX_STATS.md) show competing probes falling from 6.064 ms to 15.317 us, but single-index control rising from 8.166 to 8.230 us and 33 to 35 allocations. Count the producer as adopted and share the planner gain with TR-31. Separate generic JSON stats cache attempts regressed first-use or hot-transition costs. Keep those designs closed. |
| `TR-31` automatic equality index choice | Engine `MZ-045` caches arrangement plans separately. | `T226` and Product `T-U26` supply explicit hints. `M241` proposes rule tracing. | Same estimate consumer as TR-30. Neither FTS scorer ordering nor Redpanda scheduling owns SQL fallback. `resolveSQLIndexedSource` calls `resolveSQLMostSelectiveIndexedConjunct`. Stable estimate order preserves ties and unavailable probes fall through. See selected and rejected alternatives in `explain_optimizer_test.go`. [20k-row comparison](TR031_AUTOMATIC_INDEX_SELECTION.md) reports 2,906,745 to 586,590 ns/op against left-to-right probing. Count automatic selection once across TR-30/31. Adaptive feedback stays opt-in. Correcting its missed scan raised the stress median from 28.72 to 43.46 ms. Keep that correctness fix and exclude it from speedups. |
| `TR-32` conditional compare-and-swap update | Engine `CH-050` uses revision CAS for named settings profiles; it is the same conflict-control mechanism on a different registry owner. | No exact Round 2 row was found. | `hatCache.HatTrie.CompareAndSwapString` compares and replaces under one trie lock and preserves expiration; command dispatch exposes it through CAS aliases. Outside its partition delegation, the only non-test in-repository call is the public command dispatcher; no application call site was found. Tests cover match/mismatch, empty and missing keys, 32 concurrent contenders with exactly one winner, TTL preservation, wrong types, monitoring JSON, and atomic batch rollback. `BENCHMARK.md` reports direct CAS at 148.0 vs. 165.4 ns/op for GET+SET, and public CAS at 223.4 vs. 330.9 ns/op, all at 0 B/op and 0 allocations. GET+SET is not equivalent under concurrent writers, so these are latency measurements for the conditional primitive, not proof of a behavior-preserving performance gain. Product `M-U02` uses compare-and-swap for atomic schema-generation publication and rollback; it is adjacent but has a different state owner. No exact Product Idea Gaps, FTS, or Redpanda row, and no TR-32-specific failed implementation, was found. Count the existing API once as functionality; do not count it as a current-path optimization candidate. See [Tarantool-style CAS benchmark](BENCHMARK.md#tarantool-style-atomic-string-cas). |
| `TR-33` SQL `RETURNING` before and after rows | Engine `TT-029` supplies before triggers and after actions; `MZ-010` and `TT-040` are changefeed APIs. These are adjacent producers/consumers, not a SQL mutation result shape. | Round 2 `M207` carries before/after images in Debezium changefeed envelopes; `T230` proposes on-replace changefeed hooks with a new contract and no primary caller. Neither is SQL `RETURNING`. | `hatCache.SQLMutationResult.BeforeRows` is populated for affected mutations with `RETURNING`; `Rows` keeps its prior post-update or deleted-row meaning. Focused tests cover update, delete compatibility, insert, conflict-update, and no-`RETURNING` paths. A non-test source search found the public API definition and documentation examples but no in-repository application caller. The saved benchmark reports 7,990 ns/op, 8,656 B/op, 38 allocs before and 7,637 ns/op, 8,664 B/op, 39 allocs after; CPU is within noise, while the additive `RETURNING` field costs 8 B and one allocation in that fixture. Ordinary mutations do not capture before rows. Product `M-U27` and `T-U39` describe logical/space changefeeds, not SQL `RETURNING`; no exact Product Idea Gaps, FTS, or Redpanda row, and no TR-33-specific failed implementation, was found. Count the existing additive result API once as functionality, not as a behavior-preserving optimization candidate. See [TR-033 guide](TR033_SQL_RETURNING_BEFORE_ROWS.md) and [benchmark](BENCHMARK.md#tr-033-sql-returning-before-rows). |
| `TR-34` nested transaction savepoints | Engine `T031` (savepoints and partial rollback) and `T121` (public SQL transaction commands) directly cover the existing capability. | Round 2 `T232` proposes new nested SQL transaction scope methods; it changes the API, has no primary caller, and was rejected as a behavior-preserving optimization. Its branch-authored comparison reports +936 B/op and 3 extra allocations; the 1.3% timing difference was not claimed as a gain. | `hatCache.SQLTransaction.Savepoint`, `RollbackTo`, `ReleaseSavepoint`, and `BEGIN ATOMIC` savepoints exist, but in-repository callers are tests only. Each runtime savepoint serializes and reloads a private gzip-binary snapshot through a temporary file. The saved five-sample benchmark is 4,810,685 vs. 2,314,229 ns/op, 477,636 vs. 240,644 B/op, and 2,032 vs. 1,020 allocs/op with one savepoint; this is existing API overhead, not a performance gain. The full-clone screen later proved a 4 MiB pre-encoding copy and an isolated raw-stream candidate removed that copy, but its whole-operation resource gate remains held on two growth cells and unstable original controls; the candidate is uninstalled. The separate GzipBinary-to-Binary A/A closed before candidate timing. Do not replay either unchanged. No exact Product Idea Gaps, FTS, or Redpanda row was found. Any further work must improve the existing path with a materially revised mechanism and pass the saved correctness, resource, native, and whole-repository gates. See [TR-34 guide](TR034_SQL_SAVEPOINTS.md), [benchmark](BENCHMARK.md#tr-034-sql-savepoints), and [saved attempt history](GOAL_PROGRESS.md#savepoint-clone-baseline-completed--2026-10-17). |
| `TR-35` MVCC snapshot read views | Engine `T027` consistent read views and `T032` MVCC-style versioned reads are direct capability matches. | Round 2 `T233` adds cooperative-yield MVCC transaction semantics to an absent `Space` API; it is not this typed-table snapshot path and was rejected with an unstable control. | `TypedTableMVCCOptions{Enabled:true}` opts into per-key immutable version chains; `SnapshotAt` pins sequence-visible heads and `CompactMVCCThrough` explicitly removes older table links while already-created snapshots remain valid. Tests cover historical update/delete reads, compaction boundaries, default-off behavior, SQL/columnar resolution, and a fixed snapshot while a writer advances. The exact MVCC snapshot methods have no non-test in-repository callers. Five saved samples report plain vs. MVCC writes at 432 vs. 483 ns/op, 793 vs. 937 B/op, and 4 vs. 6 allocations; current `Rows` vs. MVCC snapshot `Rows` is 297 vs. 328 us, 462,147 vs. 462,594 B, and 4,745 vs. 4,749 allocations. These are costs of the opt-in historical-read capability, not a current-path speedup. `valuesAt` also shallow-copies immutable scalar value slices before the internal row and column materializers allocate independent outputs. CP4341 removed that copy in an isolated overlay and saved 1,001 allocations per 1,001-row snapshot. Matched timing and bytes remain pending. Product `M-U04` coordinates snapshots across multiple sources and is adjacent; no exact Product Idea Gaps, FTS, or Redpanda row exists. No TR-35-specific failed implementation was found; do not reuse rejected T233/M210/M212 logical-retention work as a performance result. See [TR-35 guide](TR035_TYPED_TABLE_MVCC.md) and [benchmark](BENCHMARK.md#opt-in-typed-table-mvcc-snapshots). |
| `TR-38` transaction and statement timeouts | Engine `C099` and `M103` directly cover query-timeout/deadline enforcement; `TR-38` also adds a transaction-wide lifetime bound. | Round 2 `T240` propagates cancellation/deadlines through the peer protocol, a different owner and boundary. | `SQLTransactionOptions.Timeout` checks transaction operation boundaries, while `SQLQueryOptions.Timeout` independently derives a statement context deadline. Zero remains disabled; a positive transaction timeout starts after snapshot capture. Tests cover default-off, negative values, expiration and serializable-lock release, and expired read-only calls. No non-test in-repository transaction-timeout option caller was found. Five saved guard samples have medians 4.227 ns/op disabled and 47.74 ns/op enabled, both 0 B/op and 0 allocs/op; the enabled cost is opt-in and the disabled path avoids `time.Now`. This is a guard-cost measurement, not a performance gain. The historical `REJ-TR038-DUPLICATE-CONFLICT-STREAM-001` entry is an unrelated T-U38 conflict-event log, not a TR-38 timeout failure. No TR-38-specific failed timeout implementation was found; preserve all deadline boundaries. No exact Product Idea Gaps, FTS, or Redpanda owner exists; Product `T-U47` is peer-call cancellation/deadline propagation and is adjacent. See [TR-038 guide](TR038_TRANSACTION_TIMEOUT.md) and [benchmark](BENCHMARK.md#tr-038-sql-transaction-timeouts). |
| `TR-43` prepared request IDs and response schemas | No exact Engine Ideas row was found. | Round 2 `T239` reuses prepared command metadata but does not add response-schema identity; `T238` batching and `T240` cancellation have different request semantics. | Response-schema IDs are an opt-in wire/API extension on `CompactRequestTemplate` and `CompactPeerSession`. Default sessions keep the legacy frame. The saved five-sample schema-17 frame median is 27.69 vs. 30.61 ns/op (1.11x slower), with zero allocations; end-to-end medians are 6,370 vs. 5,995 ns/op within `net.Pipe` variance, with identical allocations and two extra wire bytes per round trip. No non-test application caller was found. Exact branch SHA `0a676789605539437b20667da41bddab596e91d5` was deferred before candidate tests because it adds a public wire/API contract without a current caller; do not retry unchanged. This is existing opt-in functionality, not a behavior-preserving optimization. No exact Product Idea Gaps, FTS, or Redpanda schema owner exists; Product `T-U02` is the broader authenticated daemon, and Redpanda `RPD-017` is only an adjacent buffer-fragment idea. See [TR043C guide](TR043C_COMPACT_PEER_RESPONSE_SCHEMA.md), [benchmark](BENCHMARK.md#tr-043c-compact-peer-response-schemas), and [CP2122](GOAL_PROGRESS.md#checkpoint-cp2122--defer-tr043c-schema-feature--2026-11-18). |
| `TR-43a` prepared compact-peer call path | No exact Engine Ideas row was found. | Round 2 `T239` and TR-43a use the same `CompactRequestTemplate` metadata reuse; count the shared implementation once. `T238` is batching with a distinct call API. | `CompactPeerSession.CallTemplate` reuses prepared command metadata and a bounded plain-session write buffer, while compressed sessions keep the existing protocol writer. A non-test search found no application call site; the circuit-breaker wrapper is the only other code-level method reference. Five saved session samples report `Call` vs. `CallTemplate` medians of 6.053 vs. 5.912 us/op, 512 vs. 480 B/op, and 9 vs. 8 allocs/op; the CPU difference is within `net.Pipe` noise. The standalone reused-template encoder is 24.83 vs. 62.54 ns/op, 0 vs. 40 B/op, and 0 vs. 2 allocs/op. These are existing opt-in API results, not a current application-path gain; count separately from `TR-43b`. No TR-43a-specific failed implementation was found. Product `T-U02` is broader daemon integration; no exact FTS or Redpanda row exists. See [TR043A guide](TR043A_COMPACT_PEER_PREPARED_CALL.md) and [benchmark](BENCHMARK.md#tr-043a-prepared-compact-peer-calls). |
| `TR-43b` reusable compact-peer frame writer buffer | No exact Engine Ideas row was found. | Round 2 `T238` uses the same writer buffer for its batch frames, but batching is a separate API and cannot establish this path's gain. | The ordinary `CompactPeerSession.Call` path now reaches `CompactProtocol.MarshalInto` through `session.write`; `Marshal` delegates to the same encoder. Plain requests and responses reuse one session buffer, retaining at most 64 KiB; compressed sessions keep `CompactProtocol.Write`. Tests cover marshaled-byte parity, validation, and compression behavior. Saved five-sample plain protocol encoding improves from 55.99 to 21.43 ns/op (2.61x), 80 to 0 B/op, and 1 to 0 allocs; ordinary session `Call` changes from 6.053 to 6.004 us/op (1.01x), 512 to 448 B/op, and 9 to 7 allocs. The session CPU delta is within scheduler noise, while the allocation reduction is repeatable. Count this existing default-path optimization once; no TR-43b-specific failed attempt was found. Product `T-U02` is broader daemon integration and Redpanda `RPD-017` is adjacent buffer-fragment reuse; no exact FTS row exists. See [TR043B guide](TR043B_COMPACT_PEER_WRITE_BUFFER.md) and [benchmark](BENCHMARK.md#tr-043b-reusable-compact-peer-frame-buffers). |
| `TR-52` small-vector secondary-index representation | Engine `TT-020` uses the same public `OrderedIndex` owner for composite range scans; that is a different operation. `TT-021` is an online build on `MaterializedSource`, not this representation. | Round 2 `T218` exercises `OrderedIndex.Range`, not small-index ID lookup; `T219` is a separate `HashIndex`. | `hatDataStructure.OrderedIndex` keeps ID positions in the sorted slice through 32 entries, promotes to a position map at 33, and releases it after shrinking to 32. `TestOrderedIndexUsesLinearSmallRepresentation` covers threshold, replacement, iterator invalidation, copy-on-write promotion, and map release. No non-test in-repository constructor caller was found, so the measurements are public-API evidence rather than an application-path result. Baseline-to-after mutation medians improve 2.92x/2.97x/4.99x/7.24x/9.80x at 1/4/8/16/32 entries; 64 entries is 1.03x faster within variance; all after samples are 0 B/op and 0 allocs/op. Direct lookup crosses at 32 (5.79 vs. 6.44 ns/op, linear vs. map) and favors the map at 64 (16.26 vs. 6.51 ns/op). No TR-052-specific failed or rejected attempt was found. No exact Product Idea Gaps, FTS, or Redpanda row exists. Count the existing behavior-preserving API optimization once; do not double-count TT-020 or T218. See [TR-052 guide](TR052_ORDERED_INDEX_SMALL_VECTOR.md) and [benchmark](BENCHMARK.md#tr-052-small-vector-orderedindex-representation). |

### Backlog implementation details shared across catalogs

CP4219 checked these six adopted mechanisms against current code. Each
row counts one existing implementation. Historical medians below are
specific to the linked fixtures. No new implementation qualified here.

| Backlog | Canonical owner and overlap | Current use and tests | Measurement and retry boundary |
| --- | --- | --- | --- |
| TR-53 | `u64PostingList` stores one inline ID. Functional and nonunique hash indexes and string multikey indexes share it. Conditional indexes wrap functional indexes. T219, T222, T224 and T-U23/T-U24 describe index capabilities. TT-023 specializes SQL strings separately. | `compact_posting_test.go` covers zero, ordering, removal and collapse. The four consumers share one storage change. FTS token postings use Roaring instead. | [10k distinct hash keys](TR053_COMPACT_POSTING_LIST.md) fell from 10,070 to 70 allocations. At ten distinct functional keys, CPU rose 6.2% and allocations rose from 190 to 200. Keep the rejected 32-byte inline layout closed. |
| TR-54 | `CompactionScheduler.Run` executes one queued task synchronously. T216 concerns storage-space accounting. RPD-014 and RPD-032 concern concurrency and priorities. Neither owns this dispatch. | `compaction_control.go` calls the scheduler. `compaction_scheduler_fastpath_test.go` checks follow-up scheduling and retry on failure. Preserve the caller-goroutine boundary. | [One task](TR054_COMPACTION_SCHEDULER_SINGLE_TASK.md) fell from 1,083 to 278.7 ns and seven to two allocations. Four tasks were 0.4% slower. No further singleton dispatch change identified. |
| TR-55 | C143 `ExecuteParallelReplicaRead` first-success routing. T-U49 overlaps hedging through a separate API. CH-20 coordinates partitions and CH-034 distributes ranges. | No non-test call found in this checkout. `parallel_replica_read_fastpath_test.go` checks singleton success and failure. The singleton callback runs synchronously. | [One success](TR055_SINGLE_REPLICA_READ_FASTPATH.md) fell from 886.1 to 47.57 ns. Three nodes were 0.2% slower. Do not apply singleton figures to fan-out. |
| TR-56 | T058 `ExecuteReadQuorum` requires one node and quorum one for direct execution. TR-55 uses first success. CH-018, T-U10 and T201 concern writes. | No non-test call found here. `read_quorum_fastpath_test.go` checks singleton success and unsatisfied failure. Keep validation and general response grouping separate. | [One success](TR056_SINGLE_NODE_READ_QUORUM_FASTPATH.md) fell from 679.3 to 62.37 ns. Three nodes were 0.6% slower. No evidence for extending direct execution to multiple nodes. |
| TR-57 | Engine MZ-014 owns the same `UpsertBatch`. TR-57 specializes its representation. M206 envelopes, M231 sinks, TT-028 conflict handlers and FTS-046 deletion batching have separate semantics. | No non-test consumer found here. `upsert_batch_small_vector_test.go` checks promotion on the seventeenth distinct key. Capacity above 16 starts map-backed. | [16-key construction](TR057_UPSERT_BATCH_SMALL_VECTOR.md) fell from 761.5 to 464.2 ns and five allocations to one. At 32 keys it was 1.4% slower. Retain the measured threshold. |
| TR-58 | Roaring `findContainer` and `roaringLowerBound` serve TT-022/TR-26 bitmap indexes and CH-25 token postings. FTS-005 shares the seek primitive. | `roaring_lookup_fastpath_test.go` checks boundaries. Sparse add, remove and membership use lower bounds. Dense membership uses bits. | [Sparse miss](TR058_ROARING_BITMAP_LOOKUP_FASTPATH.md) fell from 28.18 to 23.52 ns at zero allocations. The separate snapshot single-decode calibration remains deferred. Lookup results cannot qualify it. |

### Engine rows without a Product Idea Gaps counterpart

| Engine Ideas row | Product Idea Gaps | Inspiration Backlog | Inspiration Round 2 | Redpanda Ideas | Current owner, caller, tests, benchmark, and failed attempts |
| --- | --- | --- | --- | --- | --- |
| `TT-026` versioned tuple format | No exact Product Idea Gaps match. `T-U40` negotiates shared physical tuple shapes using HTF1; `T-U20` migrates stored records across formats. HTV1 instead records and validates one tuple’s logical schema version at a boundary. | Backlog `TR-20` is the same opt-in versioned tuple boundary; `TR-46` advertises peer schema/DDL capabilities, a different protocol owner. | `T228` adds reads compatible with older tuple versions, a separate new read contract. Its exact branch commit was rejected at CP2066; the branch reported a 0.5% slower exact-shape read with unchanged allocations, without raw receipts. Do not retry unchanged; see [rejection record](BENCHMARK.md#rej-t228-compatibility-reader-out-of-scope-001). | No exact Redpanda or FTS owner was found. | Current owner is `hatDataStructure.VersionedTuple` with the bounded HTV1 codec. A non-test source search found definitions but no in-repository application caller. Tests cover schema-version mismatch, null/empty wire round trips, malformed envelopes, and version-preserving updates. Five-sample validation medians are 46.17 ns/op for the unversioned check and 47.61 ns/op for versioned validation (1.03x slower within benchmark noise), both zero bytes and allocations; HTV1 marshal is 115.1 ns/op, 80 B/op, 1 allocation, and unmarshal is 132.3 ns/op, 72 B/op, 4 allocations, with no previous equivalent. This is an additive opt-in API and wire contract, not a behavior-preserving optimization of an existing caller path. See [TR-20 guide](TR020_VERSIONED_TUPLE.md), [scope and retry record](BENCHMARK.md#tr-20-scope-and-retry-disposition), and [T228 rejection](BENCHMARK.md#rej-t228-compatibility-reader-out-of-scope-001). |
| `TT-027` generated columns | No exact Product Idea Gaps match. | Backlog `CH-18` covers projection refresh status, not generated-value dependency evaluation. | Round 2 `T224` covers conditional-index admission, an adjacent catalog concern. | No exact Redpanda or FTS owner was found. | `hatSchema.NewValidatedMaterializedSource` is an opt-in checked constructor; a non-test search found only its definition and no application caller. The combined Tarantool checklist `T130` and Engine `CH-010` cover generated columns under the separate `hatSql.TypedTable` owner; neither calls this `hatSchema` constructor. Tests cover dependency order, invalid/duplicate dependencies, cycles, atomic rejection, and legacy declaration-order compatibility. The saved five-sample guide reports 704.5 vs. 697.7 ns/op for legacy vs. validated materialization (1.01x, same 1,032 B and 8 allocations), while construction is 142.2 vs. 777.0 ns/op (5.46x slower, 3.97x bytes, 13x allocations). No existing caller path is improved. CP2182 deferred exact commit `25f52fa89b2a5c2302ea840918bc1ed99e1f3db4` before application; that commit is now an ancestor of `master` and the opt-in API is already present. This is a scope deferral, not a failed performance experiment; do not replay it or count it as an optimization. See [TT-027 guide](TT027_GENERATED_COLUMNS.md), [scope and retry disposition](BENCHMARK.md#tt-027-scope-and-retry-disposition), and [historical review](GOAL_PROGRESS.md#checkpoint-cp2182--defer-tt027-validated-materialized-source-constructor--2026-11-18). |
| `TT-028` upsert conflict handlers | No exact Product Idea Gaps row; `T-U22` checks several unique constraints atomically but does not merge an existing row. | Backlog `TR-06` is a multi-master replication conflict-policy registry, not local `MaterializedSource` merging. | No exact Round 2 match; `T210` is a master-master conflict hook and `T227` validates field contracts, both with different owners. | No exact Redpanda or FTS owner was found; FTS-029 batches text indexing rather than resolving row conflicts. | `hatSchema.MaterializedSource.Upsert` is an opt-in API requiring a maintained unique index and caller merge callback; the non-test search found only its method definition and no application caller. Existing tests cover successful merge/index maintenance, handler-error atomicity, covering/functional indexes, and conflict-key immutability. The five-sample, 1,024-row benchmark reports 3,801 ns/op, 2,542 B/op, and 24 allocations for indexed `Upsert`, 93.01x faster than a synthetic full-row copy/scan/merge control; this is not evidence for an existing in-repository caller path. Combined-list `T127`/`T128` implement SQL `ON CONFLICT`/`MERGE` under the separate `hatSql.ExecuteSQLMutation` owner. CP1779 deferred exact commit `86f43f3b230b2aa10de98d39905d96689184f366` before application; it is now an ancestor of `master` and the API is present, so do not replay it. This additive contract is not an eligible behavior-preserving optimization. See [TT-028 guide](TT028_UPSERT_CONFLICT_HANDLERS.md), [scope and retry disposition](BENCHMARK.md#tt-028-scope-and-retry-disposition), and [CP1779 history](GOAL_PROGRESS.md#checkpoint-cp1779--tt-028-upsert-handlers-deferred-behind-tt-025--2026-11-16). |
| `TT-029` before/after replace triggers | No exact Product Idea Gaps row; `T-U28` covers pool/session lifecycle notifications, not row replacement. | No exact row; the CH-057 automatic-trigger exclusion concerns journal-record semantics, not hook execution. | Round 2 `T229` is related but has a separate branch-only `MemtxTable` owner; its figures do not describe this API. | No exact Redpanda or FTS owner; `RPD-011` concerns cache trimming and FTS has no row here. | Existing `T108`/`T120` trigger support provides adjacent infrastructure; TT-029 adds opt-in pure BEFORE row transforms/rejections to the `hatSql.SQLTriggerRegistry` transaction path. `hatCache.executeSQLMutationWithTriggers` is the existing SQL integration, but a non-test search found no BEFORE registration/callback caller. The saved five-sample guide reports pre/post AFTER-only medians of 2,578/2,551 ns/op, 3,696/3,712 B/op, and 25 allocations both times; the opt-in BEFORE transform is 2,932 ns/op, 4,384 B/op, and 29 allocations (1.14x). This adds behavior and does not improve an existing path. Exact SHA `274510c1fd0c5324826fd5b9f5c0d4ac083b6440` was deferred before tests at CP2185 because its prerequisites were absent on that base; it is now an ancestor of `master` and the API is already present. This is a scope deferral, not a failed performance experiment; do not replay it or count TT-029 as an optimization. See [TT-029 guide](TT029_BEFORE_TRIGGERS.md), [scope and retry disposition](BENCHMARK.md#tt-029-scope-and-retry-disposition), and [CP2185](GOAL_PROGRESS.md#checkpoint-cp2185--record-ch048-adaptation-and-advance-exact-selector--2026-11-18). |
| `TT-030` transactional DDL | No exact batch-DDL row; Product `T-U15` is the shared named-space catalog owner, but does not define ordered atomic batch application. | Backlog `MZ-48` persists manifests for the same catalog, `MZ-46` coordinates dataflow schema barriers, and `TR-46` negotiates DDL capability; none executes an in-memory catalog batch. | No exact Round 2 match; `T228` versions tuple formats rather than applying catalog DDL. | No exact Redpanda or FTS row; `RPD-006` orders immutable object publication, a different storage lifecycle. | `hatSchema.SpaceCatalog.ApplyAtomic` clones current definitions, applies ordered upserts/deletes, and publishes the new map only after validation; a non-test source search found no caller. Four focused tests cover publication, invalid-batch rollback, invalid change kinds, and idempotent missing deletion. The saved eight-upsert-plus-List benchmark reports sequential 3,324 ns/op, 3,784 B/op, 31 allocations versus atomic 3,172 ns/op, 3,832 B/op, 32 allocations (1.05x CPU, +48 B, +1 allocation); this is an opt-in API comparison, not evidence of a current-path gain. Exact SHA `946a48c9e689652bda901aba0388d096a71d551e` was deferred at CP2203 before candidate tests and is now an ancestor of `master`, with the API already present. This is a scope deferral, not a failed performance attempt; do not replay it or count TT-030 as an optimization. See [TT-030 guide](TT030_TRANSACTIONAL_DDL.md), [scope and retry disposition](BENCHMARK.md#tt-030-scope-and-retry-disposition), and [CP2203](GOAL_PROGRESS.md#active-review-cp2203--defer-tt030-unwired-atomic-catalog-batch-api--2026-11-18). |
| `TT-025` online uniqueness validation | No exact Product Idea Gaps match. `T-U22` checks multiple typed unique keys atomically for an insert/upsert; TT-025 maintains one unique materialized index and does not provide cross-index admission. | Backlog `TR-23` indexes deterministic expressions and `TR-31` selects access paths; neither enforces unique values. | `T227` validates per-field nullability, types, and constraints rather than maintaining unique indexes. Its branch candidate changed accepted values and error behavior and reported 10.4% slower validation; it was rejected before tests/application. Do not retry unchanged; see [rejection record](BENCHMARK.md#rej-t227-validation-contract-and-cost-001). | No exact Redpanda or FTS owner was found. | `MaterializedSource.BuildUniqueIndex` is opt-in: it validates existing non-`NULL` keys before publication, rejects later duplicates atomically, and allows multiple `NULL` values. Focused tests cover duplicate-build rejection without publication, atomic rejection of future duplicates, and multiple `NULL` values. A non-test search found only the method definition, with no in-repository caller. Five-sample matched build medians are 2.924 ms ordinary and 2.567 ms unique; the apparent 1.14x difference is within run variance, so no speedup is claimed. Unique indexed insert is 1.11x slower, with +23 B/op and +1 allocation. This is an opt-in correctness/API feature, not an existing-path optimization. CP1768 deferred exact commit `ae30f91c3e8969ae9d617029ba3e3ec6524763a2` as a new public contract, but that commit is now an ancestor of current `master`; the API already exists, so do not replay it or count it as an optimization. See [TT-025 guide](TT025_ONLINE_UNIQUENESS.md), [benchmark and retry disposition](BENCHMARK.md#tt-025-online-uniqueness-validation), [historical scope decision](GOAL_PROGRESS.md#checkpoint-cp1768--tt-025-deferred-as-a-new-public-feature-contract--2026-11-16), and [T227 rejection](BENCHMARK.md#rej-t227-validation-contract-and-cost-001). |
| `TT-023` HASH equality index | No exact Product Idea Gaps row. ClickHouse `CH-U16` dictionary encoding and `CH-U17` query-side `IN` sets use different key representations; Tarantool `T-U23` is array-valued multikey lookup, not scalar string equality. No exact Materialize Product Idea row was found. | Backlog `TR-23` functional-expression indexes and `TR-53` shared postings are adjacent, not this scalar-field lookup path. | Round 2 `T219` is a generic exact-lookup `HashIndex` baseline; `T222` is array-valued multikey indexing. Both have different owners from the raw-string specialization. | No exact Redpanda row; `RPD-025` is a broad memory-bandwidth profiling lens without a hash-index owner. | The public opt-in `HatTrie.CreateSQLJSONFieldIndex` uses `sqlJSONFieldIndexLookupRows`; homogeneous string indexes store raw strings and avoid building the temporary `s:`-prefixed probe key. The copying and borrowed resolvers plus cardinality estimation share this helper. Mixed-type fields retain `s:` string namespacing and existing typed-key behavior. No non-test in-repository registration caller was found; this is an optimization for callers that explicitly create the existing index. Focused tests cover raw lookup, zero allocations, raw-key rebuild, and mixed string/integer separation. Five-run one-row lookup medians: before 45.20 ns/op, 8 B/op, 1 alloc; after 10.49 ns/op, 0 B/op, 0 allocs (4.31x versus the pre-change median, 3.90x versus the same-run legacy path). This is an exact-map microbenchmark, not a full SQL latency or rebuild claim. No TT-023-specific failed timing or rejected candidate was found. The nearby CP1380 CHU49 diagnostics fixture compile failure was branch-local and unrelated; it lacked this helper on that branch and later adapted to `sqlIndexValueKey`. FTS posting search uses a different term-index owner; no exact FTS counterpart was found. See [TT-023 guide](TT023_STRING_HASH_FASTPATH.md), [benchmark](BENCHMARK.md#tt-023-string-equality-index-fast-path), and [prior branch failure record](GOAL_PROGRESS.md#checkpoint-cp1380--2026-11-15). |
| `TT-022` BITSET index | No exact Product Idea Gaps row. ClickHouse `CH-U17` selects query-side `IN`-set representations; no exact Materialize or Tarantool Product Idea row for a value-to-row bitmap index was found. | Backlog `TR-26` is the same typed bitmap-index capability; Round 2 `T221` is the same low-cardinality BITSET index. Deduplicate `TT-022`/`TR-26`/`T221` as one opt-in implementation. `CH-38` covers bitmap aggregate/set operations, a different query owner. | Round 2 `T221` is the same low-cardinality BITSET index. | No exact Redpanda row; `RPD-025` is a general memory-bandwidth profiling lens without a mapped bitmap-index owner. | Current owner is opt-in `hatDataStructure.BitmapIndex[K]`, backed by `RoaringBitmap`; it is not wired into default SQL planning/storage, and a non-test search found no in-repository constructor caller. Tests cover typed lookup and updates, union/intersection, streaming visits, dense containers, numeric keys, and nil/empty inputs. On 100,000 rows and 16 values, `Visit` measured 11,663 vs. 47,272 ns/op (4.05x faster; both 0 B/op and 0 allocs); index construction cost 5.44 ms, 672,297 B/op, and 440 allocs, while retained bitmap bytes were 200,000 vs. a 100,000-byte raw column. The original Tarantool idea `T009` in `INSPIRATION.md` is broader bitmap-structures coverage. Materialize Engine `MZ-026` dictionary compression is adjacent, not row-membership indexing. FTS-003 dense intersection counting and FTS-005 posting-block seeking share bitmap machinery but have different owners; no exact FTS caller was found. `DEFER-TR026-INTERSECT-SEED-MEMBERSHIP-001` and `CANDIDATE-TR026-DENSE-CONTAINER-INTERSECTION-001` both closed at unstable unchanged-source controls before candidate timing; do not repeat either timing schedule unchanged. Keep the API opt-in for repeated read-heavy, low-cardinality workloads. See [TR-026 guide](TR026_BITMAP_INDEX.md), [benchmark](BENCHMARK.md#tr-026-typed-bitmap-index), and [failed-attempt records](BENCHMARK.md#tr-026-dense-intersection-aa-closure). |
| `TT-019` covering secondary indexes | No exact Product Idea Gaps row. `CH-U11`/`CH-U49` cover skip-index advice and strategy diagnostics; `T-U15` catalogs named-space indexes. These do not retain projected row payloads. | Backlog `TR-24` is the exact covering-index proposal. Round 2 `T225` is the same capability; deduplicate `TT-019`, `TR-24`, and `T225` as one opt-in implementation, not three optimization candidates. Materialize `MZ-32` arrangement reuse scoring, `MZ-33` dataflow recommendations, and `MZ-34` bounded index-build scheduling are adjacent lifecycle controls, not covering payloads. | Round 2 `T225` is the exact proposal. | No exact Redpanda counterpart found. | `hatSchema.MaterializedSource.BuildCoveringIndex` builds one opt-in equality index per predicate field and retains selected projected row maps; the SQL `CACHE` resolver serves covered projections and falls back for uncovered queries. Only test/benchmark call sites of the builder were found, so it is not a current-path optimization. Focused tests cover index installation, insert/upsert maintenance, projection isolation, resolver fallback, and SQL execution. Latest same-run medians: indexed full-row control 518,327 ns/op, 567,125 B/op, 1,909 allocs versus covering 156,888 ns/op, 284,132 B/op, 1,283 allocs (3.30x faster, 2.00x fewer transient bytes, 1.49x fewer allocations); retained projected-map memory is excluded, so keep it opt-in. FTS-019 term postings and FTS-030 result caching are distinct; no exact FTS owner was found. Historical docs-only SHAs `4b78ef046b6cf14bae704977775c4124409a53cf` and `44993bb13e7780dd5a722fb4019a5c8a2d60a917` were rejected/deferred before tests at CP1954/CP2063/CP2210; do not replay those unverified docs/wrappers unchanged. Current source and benchmark evidence are later work. See [TR-024 guide](TR024_COVERING_INDEX.md), [benchmark](BENCHMARK.md#tt-019-covering-secondary-indexes), and [review history](GOAL_PROGRESS.md). |
| `TT-018` page-index residency policy | No exact row. Product `T-U18` is a general volatile LRU and `CH-U30` caches whole remote parts; neither owns immutable page-index residency. | Backlog `TR-16` pins storage keys against `SpillCold`, a different guarantee from this bounded page-index LRU. `CH-08` caches whole remote parts, not indexes. | No exact row found. `T218` ordered TREE ranges and `T221` bitmap indexes are separate data structures, not residency policies. | `RPD-011` concerns headroom before remote-cache capacity and `RPD-015` concerns remote historical-read chunks; neither retains immutable page indexes. | `hatDataStructure.PageIndexResidency[K,V]` is an opt-in byte/entry-bounded LRU; callers provide the size charge and must keep values immutable. No non-test constructor/caller was found, and the API does not integrate with storage or query paths. Tests cover LRU/stats, oversized-page rejection, replacement, option validation, concurrent zero-allocation hits, and slot reuse. Five samples show a 1,024-entry raw-map hit at 7.750 ns/op versus 27.65 ns/op for the residency policy (3.57x slower); fill is 22,947 versus 54,530 ns/op (2.38x slower, 1.89x cumulative allocation), with no over-capacity retained-memory savings measured. `FTS-030`'s per-segment query-result cache is adjacent but has a different cached object and caller; no exact FTS match. CP1727 rejected exact SHA `67a1e9b3b3115f5581e7cbde49a7520c5e166121` before application; current Git confirms that same SHA is now an ancestor of master and the API is already present. Preserve the review history, do not replay/re-add the unchanged API or benchmark, and do not count it as a current-path optimization. See [TT-018 guide](TT018_PAGE_INDEX_RESIDENCY.md), [benchmark](BENCHMARK.md#tt-018-page-index-residency-policy), [CP1727](GOAL_PROGRESS.md#checkpoint-cp1727--c247-page-index-residency-rejected--2026-11-16), and [TR-16](TR016_STORAGE_PINNING.md). |
| `TT-017` run-level Bloom filters | No exact row. `T-U17` is a broader selectable Vinyl-style LSM. `CH-U13` token Bloom filtering and `CH-U14` query runtime filters operate at text/query level, not on persistent LevelDB/Pebble runs. | Backlog `TR-14` is the exact pattern and is already implemented as TT-017. `TR-15` adds filter/read-amplification telemetry, which is complementary rather than another filter owner. | Round 2 `C229` spill-join Bloom filtering is scoped to temporary query partitions; it does not add persistent LSM run filters. No exact persistent-run counterpart. | `RPD-004`/`RPD-005` concern constructing and reading durable partitioned object runs; neither owns native local-store Bloom sidecars. | The process-wide `ConfigurePersistentStoreBloomFilterBitsPerKey` setting (CLI flag `-db-storage-bloom-filter-bits-per-key`) applies to future LevelDB/Pebble opens and the replication outbox; default `0` skips the filter, and exact lookups remain authoritative after a possible Bloom hit. Tests cover entry/miss parity and reopen for both backends, bounds/default configuration, and compacted footprint; CLI parsing has focused coverage. Five warm-cache samples at 10 bits/key show LevelDB misses 1.02x faster but hits 1.05x slower, Pebble misses 1.00x slower and hits effectively neutral; compacted bytes rise 11.7% (LevelDB) and 14.4% (Pebble). Cold-disk I/O was not measured, so the filter remains opt-in and this is not a general current-path CPU win. No TT-017-specific rejected implementation was found; preserve the default-off decision unless a cold, miss-heavy production workload demonstrates a net benefit. No exact FTS match: `FTS-017` concerns segment-copy/flush work and `FTS-030` caches query-filter results per segment, different owners. Exclude TT-017 from the eligible optimization count. See [persistent-store Bloom guide](PERSISTENT_STORE_BLOOM_FILTER.md), [benchmark](BENCHMARK.md#tt-017-opt-in-persistent-store-run-level-bloom-filters), [TR-14](INSPIRATION_BACKLOG.md#L164), and [FTS catalog](FTS_PRODUCT_IDEAS.md). |
| `TT-016` disk-space reserve admission | No exact row. Product Idea `T-U17` is the broader selectable Vinyl-style LSM with caller-owned disk placement; it does not define a reserve for the existing LevelDB/Pebble stores. | Backlog `CH-19` budgets materialized-projection storage, while `CH-08` budgets whole remote-part cache storage; neither guards persistent-store filesystem headroom. | Round 2 `C226`/`C229` govern query spill and overflow; `T215` selects per-space engines. These are distinct owners and admission decisions. | `RPD-021` concerns bypassing the OS page cache through a different I/O backend, not reserving filesystem free space. No exact reserve counterpart. | `ConfigurePersistentStoreDiskReserveBytes` and CLI `-db-storage-disk-reserve-bytes` opt in a process-local, default-zero reserve for LevelDB/Pebble full, key, dirty, and generation saves; the CLI configuration is a non-test caller. Focused storage tests cover both backends, default-off, validation, key/dirty rejection, and retained dirty state; CLI config tests cover parsing and invalid values. Five samples report 6,787,756 ns/op, 373,085 B/op, 1,405 allocs disabled versus 7,011,204 ns/op, 371,397 B/op, 1,403 allocs with a one-byte reserve (1.03x slower, about 3.3%). This is a safety admission guard, not a throughput optimization; default zero skips the probe. No exact FTS counterpart or TT-016-specific rejected implementation was found. The baseline `verify-tt016-docs` failure was a missing README pointer to the existing guide; this screen adds that link. Exclude TT-016 from the eligible optimization count. See [disk-reserve guide](PERSISTENT_STORAGE_DISK_RESERVE.md), [benchmark](BENCHMARK.md#persistent-storage-disk-reserve-admission), and implementation commit `e93b0efe5`. |
| `TT-015` Vinyl read/write thread tuning | No standalone exact row. Product Idea `T-U17` is the broader selectable Vinyl-style LSM; its `LSMTable` is separate from this remote-read worker setting. | Backlog `CH-08` is the whole-part cache and `CH-16` is tier-aware remote prefetch; neither defines a cache-wide worker budget. | Round 2 `C243` implements checksum-keyed remote-part read-through caching, not global prefetch concurrency. `T216` concerns compaction scheduling and space accounting. | `RPD-024` is the closest worker-concurrency analogy and shares this bounded prefetch owner; `RPD-002`'s read-window portion is the same owner/evidence, not another candidate. Neither establishes a worker-owned scheduler here. | `RemotePartCacheOptions.MaxPrefetchConcurrency` is an opt-in cache-wide cap; zero leaves per-call concurrency unchanged. No non-test `NewRemotePartCache` caller was found. `TestTT015RemotePartCacheGlobalPrefetchConcurrency` checks two concurrent calls with per-call limit four against a global limit of two; the companion test checks invalid limits. The semaphore wraps `Get`, so it also gates cache hits and single-flight waiters, beyond actual loader calls. Five synthetic CPU-only samples report 22,430 ns/op, 5,090 B/op, 70 allocs with the cap disabled versus 22,962 ns/op, 5,189 B/op, 71 allocs at limit two; this is about 2% slower and does not establish a remote-I/O throughput gain. Exact SHA `0566e7b1155060457e0d53451cd97c0b364e0589` was deferred before tests at CP2209 as an opt-in feature with no caller; both branch benchmark arms used the candidate implementation. Do not retry that SHA or claim this guardrail as a current-path optimization. No exact FTS counterpart was found. Exclude TT-015 from the eligible optimization count. See [TT-015 guide](TT015_READ_WORKER_TUNING.md), [benchmark](BENCHMARK.md#tt-015-read-worker-tuning), and [CP2209](GOAL_PROGRESS.md#active-review-cp2209--defer-tt015-global-prefetch-worker-cap--2026-11-18). |
| `TT-014` Vinyl compaction throttling | No standalone exact row. Product Idea `T-U17` is the broader selectable Vinyl LSM and already lists Engine `T014a`'s pending-byte cap as a subfeature; `CH-U27` priority, `CH-U28` scheduler I/O pacing, and `CH-U35` operator control have distinct policies. | Backlog `TR-13` schedules caller-supplied compaction debt and retains failure debt; it does not bound admission by estimated bytes across queued and running controller jobs. | Round 2 `T216` concerns Vinyl run compaction scheduling and space accounting. Its full write-plus-compaction cycle regressed; it is not this in-memory job-admission controller. | `RPD-014` bounds background reconciliation concurrency, `RPD-031` bounds temporary compaction memory, and `RPD-032` proposes per-log dirty-ratio priority. These are adjacent limits/scheduling rules with different measured state and ordering. | `hatStorage.CompactionControllerOptions.MaxPendingBytes` is default-off; `CompactionController.Submit` admits against pending plus running `EstimatedBytes`. `NewCompactionController` has no non-test caller. TT-014 tests cover exact-bound pending/running admission, rejection without queue mutation, recovery, and default-off behavior. Five 64-job samples report 35,290 ns/op off versus 33,641 on (0.95x observed), with identical 36,120 B/op and 183 allocs; the guide treats CPU difference as short-run noise, and the control microbenchmark has no production caller or actual compaction I/O. Fixed scheduler `MaxIOBytesPerSecond` is a separate path. Exact SHA `466953ac80e3643ba9a7009d1355534bb16079c7` was deferred before tests at CP2207 because its base controller was absent on that primary and its wrappers did not isolate Go caches; do not retry unchanged. Docs SHA `fb205e20e75e0ce1ca544f5d90b7c4e45954cc02` was deferred at CP2208 because its guide conflicted while the implementation was absent; current source and guide are present independently, so do not replay that commit. No exact FTS counterpart or current-path optimization is established; exclude TT-014 from the eligible count. See [TT-014 guide](TT014_COMPACTION_BACKPRESSURE.md), [benchmark](BENCHMARK.md#tt-014-compaction-backpressure), [CP2207](GOAL_PROGRESS.md#active-review-cp2207--defer-tt014-compaction-backpressure-with-missing-base--2026-11-18), and [CP2208](GOAL_PROGRESS.md#active-review-cp2208--defer-tt014-raw-benchmark-documentation--2026-11-18). |
| `TT-013` Vinyl range tuple cache | No exact row. Product Idea `T-U18` is a generic key/value LRU and `CH-U30` caches whole remote parts; neither caches exact ordered-index range results by bounds and source version. | Backlog `CH-08` caches whole remote parts, not tuple ranges; no exact range-result cache row. | Round 2 `C207` is the same bounded SQL predicate-match cache as Engine `CH-013`, but keys row-position matches rather than generic range tuples. | `RPD-005` covers durable run range reads and `RPD-010` remote byte-range hydration; `RPD-015`/`RPD-018` cover whole-part caching and its shared budget. These are adjacent I/O/cache owners, not an ordered-index tuple cache. | `hatDataStructure.RangeTupleCache[K,V]` in `range_tuple_cache.go` is opt-in and has no non-test caller. `tt013_range_tuple_cache_test.go` covers cloned admission/version invalidation, LRU/stats, and capacity/nil handling. The guide's five-sample 16-row repeat reports `OrderedIndex.Range` at 113.5 ns/op versus a cache hit at 23.98 ns/op (4.73x; both 0 B/op and 0 allocs); this omits admission copying, version management, retained bytes, and any caller-level workload. Earlier matched 10,000-entry evidence in CP833 reports 2,390 ns/op direct scan, 753.5 ns/op hit, and 2,810 ns/op cold miss (1.18x slower, 24,576 B/op, one allocation). Exact SHA `2326e01c7c9787a423e958b547de2524bbf96f7e` was deferred before tests at CP2186 as a duplicate public cache without a caller; an earlier benchmark harness incorrectly called nonexistent `OrderedIndex.Range` and was fixed to use `Seek`/`Next`. Do not retry either unchanged. No current-path optimization is established; exclude TT-013 from the eligible count. No exact FTS counterpart: FTS-030 deduplicates to the CH-013/C207 predicate cache. See [TT-013 guide](TT013_RANGE_TUPLE_CACHE.md), [CP2186 deferral](GOAL_PROGRESS.md#L4251), and [CP833 measurements](GOAL_PROGRESS.md#L34938). |
| `TT-012` per-space storage engine choice | No exact row. `T-U15` is a named schema/source catalog; `T-U16`/`T-U17` define separate memtx/LSM data structures; `T-U34` selects WAL sync policy. None chooses the durable engine behind each space. | `TR-12` moves data between hot/cold tiers; `TR-13` schedules compaction and `TR-14` adds Bloom filters. They do not open per-space engines. | `T215` is adjacent: it selects memtx versus a snapshot-capable, caller-persisted LSM-style space. It does not persist Vinyl spaces to disk; TT-012 selects among durable Pebble/LevelDB stores. T215 is deferred for no caller and slower branch-only microbenchmarks. | No exact Redpanda row; `RPD-004`/`RPD-005` cover durable object-run layout and historical range reads, not per-space engine selection. | `PersistentSpaceStoreSet` in `hat/hatCache/space_store.go` has no non-test caller. Tests in `tt012_space_store_test.go` cover backend choice after reopen and ambiguous configuration. The five-sample benchmark is 14.48 ns/op, 0 B/op, 0 allocs for registry lookup versus 7.99 ns/op for direct-map lookup, but the direct map omits locking, trimming, and closed-state validation, so the comparison is not equivalent and the registry adds coordination cost. This API/isolation feature is not a hot-path optimization. No exact FTS product counterpart. Historical CP2212 deferred SHA `9629148104260a2ff2c846be7688e5bb742eebe6` for its additive API and missing production caller; earlier SHA `1345b8c95da78c21d81948758329f1bf01da9a00` had the same no-caller boundary. Do not retry as an optimization; see [TT-012 benchmark](BENCHMARK.md#tt-012-per-space-storage-engines) and [CP2212](GOAL_PROGRESS.md#active-review-cp2212--defer-tt012-per-space-storage-engine-registry--2026-11-18). Exclude it from the eligible optimization count. |
| `TT-011` point-in-time snapshot restore | No exact row; `T-U08` exact snapshot/WAL coordinates are adjacent metadata, not a restore cutoff. | `TR-10` shares verified atomic restore publication; `TR-11` coordinates the consistent backup file set. Neither selects a journal sequence to restore. | `T206` bootstraps a replica from snapshot/WAL state; `M228` restarts source processing from an offset. These sequence/replay workflows are adjacent but use different state and callers. | `RPD-019` routes partition restore work through bounded queues, not to a historical journal sequence. No exact restore-cutoff row. | `FTS-017` covers index-segment writes, not restore; no FTS PIT owner. `RestoreBackupBundle` applies `BackupBundleRestoreOptions.MaxJournalSequence`; the in-repository caller is CLI `runRestoreBundle` and its `--max-journal-sequence` flag. Zero retains full restore; a positive target is validated against the snapshot checkpoint and backup sequence, the staged journal tail is truncated, then the resulting snapshot is fully verified and atomically published. Tests cover JSON/binary journals, snapshot-checkpoint restore, before/after-bound errors, and CLI forwarding. The recorded fixture is only a snapshot plus two journal records: point-in-time restore is 3.714 ms/op, 422,147 B/op, 1,616 allocs versus the post-feature default at 3.100 ms/op, 435,424 B/op, 1,908 allocs. It trades extra CPU for a shorter journal tail and lower transient allocations, and changes the restored state by design; this is not equivalent-work optimization evidence. The optional branch currently materializes a temporary trie only to obtain snapshot sequence metadata, although `ReadSnapshotMetadata` exists and full verification loads the snapshot afterward; that metadata-reader substitution remains unmeasured and pending a quiet A/A gate. No TT-011-specific rejected implementation was found. The CP2897 replay/no-op fixture correction is separate journal-replay test history; do not treat it as a TT-011 performance failure. Keep TT-011 distinct from CH-064 selective key/partition restore. See [TT-011 benchmark](BENCHMARK.md#tt-011-point-in-time-snapshot-restore), [T-U08 crosswalk](#tarantool-cross-catalog-links), and [CP2897](GOAL_PROGRESS.md#cp2897--split-ch007-scheduler-delivery-targets--2026-12-06-1330-sgt). |
| `CH-028` query `max_threads` setting | None exact; Product Idea Gaps has no per-query worker-cap row. | None exact. | Round 2 `C231` workload groups bound per-class concurrency and memory budgets; related admission policy, not a per-query SQL worker setting. | None exact | `SETTINGS max_threads=N` is parsed by `parseSQLQuery` and applied by `applySQLMaxThreads` in materialized and streaming SQL paths; no-setting execution remains sequential. `ch028_max_threads_test.go` covers parsing, result/order, explicit-worker capping, streaming, and invalid bounds. The legacy eight-row benchmark reports 6,287 vs. 18,721 ns/op, 10,304 vs. 11,400 B/op, and 62 vs. 73 allocs for default vs. `max_threads=2`; this is enabled-worker overhead, not a current-path optimization gain. The separate small-source `wrapSQLSourceWorkers` threshold candidate has no candidate timing: schedules 001–002 deferred at host gates, 003 closed on an exact resource-comparator mismatch, and 004–006 closed before candidate timing on unstable controls. Schedule 006's latest paired spread was 17.55%; do not retry it unchanged. These are host, harness, and control failures, not a measured candidate regression. No exact FTS-product or Redpanda owner was found. Reopen only with a materially revised preregistered method. See `BENCHMARK.md` and `GOAL_PROGRESS.md` CP3511. |
| `TT-010` selective snapshot backup scope | None exact; the Product Idea Gaps catalog has no key-prefix backup-scope owner. | `TR-09` incremental snapshot chains, `TR-10` atomic manifest restore, and `TR-11` consistent file sets are adjacent backup capabilities, not selective key scope. | `C240` read-only attachment, `C241` chunk deduplication, and `C242` parallel restore are adjacent backup workflows, not selective snapshot creation. | `RPD-002` bounded object-store work and `RPD-019` skew-aware partition scheduling are adjacent only; neither selects keys for a snapshot. | `FTS-029` batches document indexing, not backup scope; no FTS backup owner was found. `CreateBackupBundle` accepts `BackupBundleOptions.KeyPrefixes`, validates and records them in the manifest, and filters only snapshot output; no prefixes preserves the full-snapshot path, while persistent checkpoint/incremental modes and `PartitionLocal` reject the option. Production callers are the monitoring backup and checkpoint endpoints; neither passes `KeyPrefixes`, and `backupBundleRequest` does not expose it. Tests cover JSON/binary selected restore, excluded keys, invalid/duplicate prefixes, unsupported modes, and the partition-local conflict. The five-sample 2,000-key benchmark selects half the keys: JSON is 1.30x faster and binary 1.09x faster in this smaller-output workload, with about 1.92x smaller bundles. It is not an equivalent-work speedup or a current-path optimization; see [TT-010 benchmark](BENCHMARK.md#tt-010-selective-snapshot-backups). No production implementation change was made in this screen. |
| `CH-004` `FINAL` read semantics and native pushdown | None exact | None exact; Backlog `CH-04` is retained query-log rotation | None exact | None exact | `hat/hatSql` parses explicit `FINAL` and reconciles caller-supplied replacing/collapsing rules; `SQLFinalSourceResolver` can optionally push reconciliation into the source. This feature changes results only for queries that explicitly request `FINAL`, so the semantics feature itself is outside the behavior-preserving optimization count; native pushdown is an opt-in optimization for that existing explicit query. Current tests cover replacing/collapsing results, streaming, resolver fallback, cache separation, and pushdown. The 1,024-row/512-key synthetic pushdown benchmark is 2.30x faster with 1.95x fewer bytes and 1.99x fewer allocations, but no non-test source implements the resolver, so this is not an application integration result. Explicit replacing/collapsing `FINAL` costs more than a query without `FINAL` (1.62x/3.46x CPU), which measures additional semantics, not an equivalent-path regression. The old deferred native-pushdown commit is already an ancestor of `master`; do not retry it. The separate schema-registry adapter is rejected for no existing-path gain, with branch-reported neutral/slower measurements; see [the registry rejection record](BENCHMARK.md#rej-ch004-schema-final-registry-no-existing-path-gain-001). |
| `CH-010` materialized/default columns | None exact | None exact; Backlog `CH-18` is projection refresh status (adjacent) | None exact; Round 2 `T224` is conditional index admission (adjacent) | None exact | `hat/hatSql.TypedTableColumn.GeneratedMode` provides opt-in materialized/default callbacks with schema-validated cached dependency order; no non-test in-repository caller or SQL expression/DDL integration exists. Focused tests cover explicit/default values, compatibility, dependency order, type errors, and invalid dependencies. The existing explicit-default path lazily skips cloning; the 2026-12-13 five-sample rerun measured 817 B/op and 4 allocations, equal to plain upsert, while its 553.5 ns median is descriptive only because there was no paired A/A. Generated callback copy-depth changes are held after a 72-case cost screen; do not retry copy movement or retained-buffer reuse unchanged. See [CH-010 benchmark history](BENCHMARK.md#ch-010-materialized-and-default-columns) and [the callback-copy hold](GOAL_PROGRESS.md#L8075). |
| `CH-011` general projection DDL | None exact | None exact; Backlog `CH-18`/`CH-19` cover projection refresh status and storage admission (adjacent) | None exact; Round 2 `C204` covers idempotency metadata through projections (related) | None exact | `SQLSession` has explicit source-version-guarded projection create/drop/refresh and exact-query snapshot hits. The 4,096-row synthetic hit is 562x faster with 338x fewer bytes and 359x fewer allocations than full scan/sort, excluding build/refresh cost and without an in-repository application caller. The durable-definition commit `28d2988fb` is already on `master`; its earlier deferral is historical, not a merge item. Restore remains non-atomic across multiple definitions and the file store does not sync its parent directory. The separate notification-coalescing API is held because it changes refresh semantics and slows the single-notification case; see [the CH-011 review](GOAL_PROGRESS.md#L54230). No exact Product Idea Gaps, FTS, or Redpanda counterpart exists. |
| `CH-013` query condition cache | None exact; `CH-U08`/`CH-U09` cache complete results (adjacent) | None exact | `C207` is the same bounded source-version predicate-match cache | None exact | `SQLQueryConditionCache` is opt-in, keys bounded row-position matches by source version, predicate, collation, and row count, and bypasses missing or drifting versions. Focused tests cover reuse, invalidation, streaming, LRU capacity, and exact matched rows. No non-test constructor caller was found. The 2026-12-13 screen measured 355.27 us uncached, 11.21 us warm, and 441.37 us cold; the separate C207 five-sample run is unpaired, so do not infer a regression or improvement from differing medians ([benchmark](BENCHMARK.md#versioned-columnar-condition-cache), [C207 record](C207_QUERY_CONDITION_CACHE.md)). FTS-030 deduplicates to this owner and bars another cache without an immutable segment owner and measured repeated-query caller workload. No CH-013-specific rejected implementation was found. |
| `CH-014` uncompressed hot-data cache | None exact; `CH-U08`/`CH-U09` cache complete SQL results and `CH-U30` caches whole remote parts (adjacent, different owners) | `CH-07` decompressed column block cache with admission control is the exact feature. Backlog `CH-14` and benchmark anchor `#ch-014-resumable-mutation-dependency-graph` refer to the distinct mutation dependency graph (`CH-014b`). | None exact; `C207` caches predicate-match positions, not decoded scalar blocks | None exact; RPD-008/RPD-010 concern whole remote parts and byte-range reads | `TypedTableColumnarCacheOptions.DecompressedBlockCache` is default-off and requires compressed batches; decoded values are bounded per cached layout and invalidated with its immutable layout. Focused tests cover value/NULL parity, admission, byte budget, concurrent lookups, large block sizes, default-off behavior, and uncompressed input. No non-test in-repository configuration was found. The recorded 65,536-row repeated full-range projection is 1.17x faster than the disabled path and halves allocations, at a retained cost of 1,073,152 bytes per layout; a selective equality probe is explicitly not counted as a win because pruning leaves too little repeated decode to recover cache overhead ([CH-007 benchmark](BENCHMARK.md#ch-007-decompressed-column-block-cache-with-admission), [feature notes](TYPED_TABLE_DECOMPRESSED_BLOCK_CACHE.md)). No CH-014-specific rejected implementation was found; CP1761 was only a historical ledger-row deferral, and the current primary ledger row is already present. |
| `CH-041` `GROUPING SETS`/`ROLLUP`/`CUBE` | None exact | None exact | None exact | None exact | The public SQL query path in `hat/hatSql` shares immutable grouping branch plans and selects `sqlGroupingSetsOnePassEligible` for eligible simple aggregates; joins, CTEs, `HAVING`, `ORDER BY`, limits, windows, `DISTINCT`, samples, custom functions, and configured group-memory tracking retain the established fallback. Tests compare one-pass CUBE/ROLLUP output to expanded execution and cover multi-argument `GROUPING_ID` validation/masks. Historical benchmarks report 9.03x faster branch construction, 1.05x on three-set and 16-set query cases, and 2.95x for native one-pass versus expanded branches on a four-row/four-dimension CUBE (40.5% fewer bytes, 3.03x fewer allocations); these are synthetic measurements, not an application workload. The earlier CP1853 branch review correctly deferred additive `GROUPING_ID` at the time; current primary already implements it, so do not replay that commit. No new behavior-preserving candidate is selected. See [implementation and limitations](CH041_GROUPING_PLAN_SHARING.md) and [benchmark history](BENCHMARK.md#ch-041-native-one-pass-grouping-sets). |
| `CH-018` insert quorum | No exact ClickHouse Product Idea Gaps row; `T-U10` is a related journal-wide quorum that binds sequence and fence token | Backlog `CH-11` is the matching client-facing insert-quorum proposal; `TR-02` directly overlaps the current `WriteQuorum`/`ReplicateCommandWithQuorum` path and request-level `InsertQuorum` | Round 2 `T201` reuses `JournalWriteQuorum` with per-space selection, a related policy rather than the same server/request-level owner | Redpanda `RPD-006` is a quorum/fencing gate for remote-part publication, not client insert replication; no exact FTS counterpart | Current owners are `MonitoringOptions.WriteQuorum`, `CacheGRPCOptions.WriteQuorum`, `hatCommand.Request.InsertQuorum`, and `ReplicateCommandWithQuorum`. Defaults remain off; a request can raise but not weaken the server quorum, is limited to an eligible single public mutation, and does not roll back a local write after a remote quorum failure. Batch and internal requests reject request-level quorum. Tests in `hat/hatCache/insert_quorum_test.go`, `replication_quorum_test.go`, and `hat/hatCommand/insert_quorum_wire_test.go` cover the policy and HTTP/gRPC/JSON/protobuf paths. The five-sample benchmark records feature-off at 371.6 ns/op, 0 B/op, 0 allocs versus the 367.2 ns/op parent (1.01x); enabled server quorum is 138.822 us/op, 14,686 B/op, 161 allocs versus 130.595 us/op, 14,565 B/op, 161 allocs on the parent; request quorum is 125.082 us/op, 14,481 B/op, 161 allocs. The default delta is within short-run variance, while enabled latency is intentional acknowledgment work; these measurements do not establish an optimization. No CH-11-specific failed implementation was found; CP3309 held a separate validation-order simplification because it lacks isolated evidence and could alter error precedence. This is an opt-in durability capability, not a speedup; see [CH-011 measurements](BENCHMARK.md#ch-011-client-insert-quorum), [contract](CH011_INSERT_QUORUM.md), and [CP3309](GOAL_PROGRESS.md#cp3309--screen-engine-ch-018-insert-quorum--2026-12-13). |

| `CH-019` replicated-part checks | No exact Product Idea Gaps row; `CH-U30` remote-part prefetch is adjacent | Backlog `CH-08` whole-part caching and `CH-16` tier-aware prefetch are adjacent read paths, not repair planning | Round 2 `C244` shares `PartManifest` checksum metadata and the `Equal` helper, but validates local cache reuse rather than planning replica repair; `C243` is remote read-through | Redpanda `RPD-008`/`RPD-010` concern archived metadata and byte-range reads, not replica consistency repair | `hatReplication.BuildReplicaPartRepairPlan` compares bounded verified inventories, sorts them, and emits deterministic generation-fenced copy/replace/quarantine actions; no non-test in-repository caller was found. `hat/hatReplication/ch019_replica_part_repair_test.go` covers determinism, input immutability, replacement, detached action metadata, and bounds. The component benchmark is 154,595 vs. 317,670 ns/op, 213,360 vs. 524,449 B/op, and 8 vs. 10 allocs against a map baseline; it excludes checksum I/O and has no production caller. The preregistered column-copy candidate is closed before candidate timing: equal-column and replacement-column controls spread 5.78% and 5.85%, exceeding 5%, so do not retry unchanged. No production change or candidate result exists. See [CH019 guide](CH019_REPLICA_PART_CHECKS.md), [benchmark](BENCHMARK.md#ch-019-replica-part-consistency-planning), and [CP3339](GOAL_PROGRESS.md#L59360). |
| `CH-020` zero-copy part sharing | No exact row. `CH-U30` is a bounded whole-part byte cache, not a registry for shared immutable-part metadata. | No exact row. `TR-18` zero-copy tuple field slices has a different owner and borrowed-memory lifetime. | `C243` caches whole-part bytes; `C244` validates local cache reuse. Neither is a metadata-sharing registry. | `RPD-007` partially overlaps on hot/cold segment metadata; its aging/demotion residual is not implemented by this registry. | `hatStorage.RemotePartRegistry` is opt-in, bounded, metadata-only, and has no non-test caller. Tests cover registration, fencing, bounds, and concurrent access. At 1,024 entries, lookup is ~2.6x and replacement ~3.7x slower than an unprotected map (zero allocations). The copy-on-write map experiment was rolled back after replacement reached ~103 us, 213 KB, 9 allocations vs ~20 ns, 0 B, 0 allocations. No cold metadata workload exists. | Count the registry as partial adoption, not a behavior-preserving optimization. Keep RPD-007 cold-tier work parked until an owner and matched workload exist; do not retry copy-on-write unchanged. See [CH-020](CH020_ZERO_COPY_PART_SHARING.md) and [RPD-007](REDPANDA_IDEAS.md). |
| `CH-021` object-storage tiering reader | No exact row; `CH-U29` is age-based TTL movement, not local/object read dispatch; `CH-U30` caches whole-part bytes. | No exact row. `CH-15` covers movement planning/execution; `CH-16` covers tier-aware prefetch. Neither establishes a current non-test read caller. | No exact row. `C243` provides the whole-part cache; `C245`/`C246` cover TTL deletion/recompression, not tiered reads. | `RPD-007` concerns hot/cold segment metadata, `RPD-008` partially overlaps through demand-loaded whole-part cache, and `RPD-009` requires a published layout boundary that this reader does not own. | `hatStorage.StorageTierReader.Read` dispatches between local files and `RemotePartCache.Get`; no non-test in-repo constructor caller was found. Tests cover local/object reads, cache reuse, and unsafe or incomplete inputs. The 64 KiB measurements show local tiered read at 23.10 vs 21.57 us/op (+64 B, +1 alloc) and remote-cache hit at 75.12 vs 63.14 ns/op (allocations unchanged). The reader is opt-in and adds wrapper cost on these paths. | Count as partial implementation, not an optimization. Preserve default behavior and caller-owned movement/publication/deletion semantics; keep CH-U29 and Redpanda residuals distinct and do not claim a read speedup. See [CH-021 guide](CH021_OBJECT_STORAGE_TIERING.md), [CH-U29](PRODUCT_IDEA_GAPS.md), and [RPD-007 through RPD-009](REDPANDA_IDEAS.md). |
| `CH-022` incremental part backup | No exact Product Idea Gaps row; `CH-U50` shares manifest checksums and backup boundaries, while `T-U36` adds complementary rotation policy | Backlog `TR-09` directly overlaps incremental snapshot chains; `TR-11` shares consistent file-set manifests; `MZ-06` covers adjacent retention-safe orphan-object cleanup | Round 2 `C241` shares content-addressed deduplication at chunk granularity; `C240` read-only backup attachment and `C242` bounded parallel restore are adjacent | None exact. Redpanda `RPD-002` is adjacent remote upload parallelism, not a current backup optimization | `hatBackup.ObjectStoreTarget.Backup` and optional `BackupManifestCatalog` implement this capability, but repository search found no non-test in-repository caller. The five-sample, 32-part in-memory-store benchmark is workload-dependent: unchanged content-addressed backup is 1.79x faster with 24.26x fewer bytes and no payload puts than path fallback, while all-new content-addressed backup is 1.37x slower with 1.03x more bytes; neither measures network cost or an existing application call. The distinct catalog-refresh ownership candidate is closed at its first `8/8` host gate (`27.74/40.43/42.51`, 24 runnable on 32 CPUs); no A/A sample, candidate timing, or production edit exists. `RPD-002` likewise lacks an in-repository caller/remote-latency workload, and parallel upload could change failure order. Treat CH-022 as an opt-in backup capability and workload tradeoff, not a current-path speedup or new eligible optimization; do not retry the closed schedule unchanged. See [CH022 guide](CH022_INCREMENTAL_PART_BACKUP.md), [benchmark](BENCHMARK.md#ch-022-incremental-part-backup), and [candidate history](BENCHMARK.md#candidate-ch022-catalog-refresh-ownership-001). |
| `CH-023` selective partition restore | No exact Product Idea Gaps row; `CH-U50` and `T-U08` bind backup/WAL integrity boundaries, while `M-U03`/`M-U04` cover external-source snapshots rather than key filtering | Backlog `TR-10` shares verified atomic restore publication and `TR-11` shares consistent backup file sets; neither selects key prefixes | Round 2 `C242` parallelizes independent-part restore, a related restore path but not subset filtering; `C240` read-only attachment and `C241` chunk deduplication are adjacent | Redpanda `RPD-019` has bounded partition-local restore work, but focuses on skew scheduling rather than key selection | The supplementary FTS map has no exact restore row; `FTS-017` concerns index-segment writing. `hatCache.RestoreBackupBundle` is used by the CLI and invokes `filterRestoredSnapshotByPartitionAtSequence`; the opt-in selected path loads the full snapshot into a private trie, replays eligible selected-key journal entries, then atomically rewrites selected prefixes. Focused tests cover excluded invalid bytes, duplicate active keys, journal markers/tails, and rejected modes. Existing selected-versus-full measurements produce different outputs: selected JSON is 1.10x slower and binary 1.17x slower while using 1.70x/1.29x the heap for a 2x smaller snapshot, so they are tradeoff measurements, not a like-for-like candidate result. `CANDIDATE-CH023-FILTERED-SNAPSHOT-STAGING-001` proposes retaining selected keys during the same full validation; schedule 001 closed before the runner at load1/load5/load15 `24.43/24.09/30.64` with 27 runnable tasks on 32 CPUs. No A/A samples, candidate timing, or production edit exist; do not retry unchanged. See [CH-064 measurements](BENCHMARK.md#ch-064-selective-partition-restore), [candidate history](BENCHMARK.md#candidate-ch023-filtered-snapshot-staging-001), and [CP3312](GOAL_PROGRESS.md#cp3312--screen-ch-023-selective-snapshot-restore-staging--2026-12-13). |
| `CH-029` user/key SQL quotas | No exact row; `CH-U25` limits per-query temporary spill bytes and `T-U43` reserves per-space memory (related resources, different owners) | `TR-50` admits estimated replication-job bytes, not SQL caller quotas | `C231` budgets queued/in-flight work by class (adjacent) | None identified | `hatSql.SQLQuotaRegistry` is exposed through `hatCache` and wired through `SQLQueryOptions.Quota`; the nil default retains the existing path, and no non-test in-repository caller configures it. Five focused tests cover keyed query windows, result bytes/time, streamed rows, key bounds, and bounded buckets. The synthetic `FROM VALUES` benchmark has quota-off median `6,470 ns/op`, `10,304 B/op`, `62 allocs/op`; quota-on is `8,843 ns/op`, `11,027 B/op`, `94 allocs/op` (1.37x latency, 1.07x bytes, 1.52x allocations). This measures opt-in admission cost, not a current application-path optimization. No CH-029-specific failed optimization schedule was found. Keep the new quota behavior outside the behavior-preserving optimization count; reconsider internal overhead only with an in-repository caller and a matched workload. See [SQL quota contract](SQL_QUOTAS.md) and [benchmark](BENCHMARK.md#ch-029-userkey-sql-quotas). |
| `CH-030` query complexity limits | Related, not exact: `CH-U24` table memory budgets, `CH-U25` spill-byte quotas, and `M-U23` cluster admission constrain other resources/scopes; none counts cooperative executor checks | Backlog `CH-03` soft/hard namespace profiles are an upstream admission layer, not per-query execution work | `C232` directly overlaps row/join/intermediate-result limits; `C233` uses the same cooperative SQL-control owner for a distinct CPU-time metric | None exact for SQL executor work budgets | `SQLQueryOptions.MaxExecutionSteps` counts cooperative executor checks and bypasses result caching only when positive; zero preserves the prior unbounded path. `MaxCPUTime` shares `sqlExecutionControl` but measures caller-supplied CPU time. No non-test in-repository caller configures either option. `CH030_EXECUTION_STEPS.md` reports 3.763 vs. 4.320 ns/op for the central check and 5,386 vs. 5,451 ns/op for a representative query, with unchanged bytes/allocations; the note calls the differences within normal variance and no paired A/A exists, so claim neither a regression nor a speedup. This is opt-in resource control, not a behavior-preserving optimization. The separate FTS-011 dynamic-map `JSON_EXISTS` candidate uses the same numeric suffix but another workload; its v4 A/A closed on resource mismatch before candidate timing. Do not retry that schedule unchanged; see [v4 closure](GOAL_PROGRESS.md#cp3555--fts-011-v4-one-shot-closure--2026-12-17) and [candidate history](BENCHMARK.md#candidate-fts011-dynamic-map-exists-001). See [execution-step budget](CH030_EXECUTION_STEPS.md) and [CPU-time budget](C233_CPU_TIME_BUDGET.md). |

| `CH-031` persistent SQL query log | Product Idea Gaps `M-U25` directly covers durable redacted query history; `CH-U38` shares deterministic query-log sampling/export, while the `CH-U36`/`CH-U37` system catalogs are adjacent. | Backlog `CH-04` directly covers retained query-log rotation; `CH-05` typed-table events are adjacent observability. | Round 2 `C234` query-stage profiles and `C235` task profiles are related measurement tools, not durable query history. | None exact in the current Redpanda catalog. | `hatSql.SQLQueryManagerOptions.QueryLog` optionally attaches `SQLQueryLog`; no non-test in-repository caller configures it. Tests cover sanitized records, manager append, restart reads, rotation limits, deterministic sampling, malformed records, and symlink rejection. The [persistent-query-log benchmark](BENCHMARK.md#ch-031-persistent-sql-query-log) reports default manager completion at 3,611 vs. 3,576 ns/op with identical 3,968 B/op and 29 allocs/op; buffered append costs 2,349 ns/op, 369 B, 4 allocs, while sync-on-append costs 646,927 ns/op, 374 B, 4 allocs. The default-path difference is not paired speedup evidence; the opt-in durable log is a capability with an explicit write cost, not a behavior-preserving optimization. No log-specific performance attempt was found. |

| `CH-032` query profiler samples | Product Idea Gaps `CH-U36`–`CH-U38` and `M-U25` are adjacent catalogs or durable query history, not in-memory execution profiles. | Backlog `CH-04` retained query-log rotation and `CH-05` part/merge events are adjacent observability, not per-query samples. | Round 2 `C234` directly covers stage/query profiles; `C235` table-part task aggregation is an adjacent profiler owner. | None exact in the current Redpanda catalog. | Current owner is bounded `hatSql.SQLQueryProfiler`, optionally passed through `SQLQueryOptions.QueryProfiler`; no non-test in-repository caller constructs or enables it. Tests cover bounded deterministic samples, snapshot isolation, invalid/closed use, and optional stage/allocation capture. `CH-032` component benchmarks report 27.27 ns/op for captured `Record` (0 B, 0 allocs), 13.13 ns/op sampled every 16 calls, and 715.9 ns/4,864 B/1 alloc for a 64-sample snapshot. The separate C234 default-query trial measured 7,748 vs. 8,397 ns/op (8.4% slower, same bytes and allocations); allocation capture measured 58,877 ns/op (7.60x clean default). CP2342 rejected that default-path candidate, CP2807 deferred the separate additive integration, and CP1863/CP1868 deferred profiler API expansions; do not retry those proposals unchanged or count this diagnostic feature as a behavior-preserving optimization. See [CH-032 measurements](BENCHMARK.md#ch-032-query-profiler-samples), [C234 integration measurements](BENCHMARK.md#c234-automatic-query-profiler), and the existing dispositions in `GOAL_PROGRESS.md`. |

| `CH-033` distributed SQL query fan-out | No exact query-fan-out row; Product Idea Gaps `T-U14` covers bucket migration and ownership cutover, not read execution across independent resolvers. | Backlog `CH-45` broadcasts small `GLOBAL IN`/`GLOBAL JOIN` inputs to avoid repeated remote subqueries; related distributed SQL work, but not general shard fan-out. | No exact execution row; `M240` describes exchange topology in explain output and changes diagnostics, not query execution. | `RPD-029` coalesces identical in-flight remote-part reads; adjacent fan-out concern, different cache owner and request semantics. | `hatSql.ExecuteSQLDistributedQuery` runs caller-supplied independent resolvers with bounded concurrency, deterministic shard-order concatenation, optional global merge, cancellation, and row bounds. Commits `8450f895dce34b3b20161a6f78102bbc186243dd` and the CH-035 pruning extension `d625623e432aa949ce4c07972701054bf72c8433` are already ancestors of verified `master`; no merge remains for these exact commits. Repository search found no non-test application caller. FTS-210 is an adjacent node-local batching pattern that CH-033 does not implement; it is held separately. Five focused CH-033 tests cover ordered results, concurrency bounds, custom merge/row limit, input validation, and canceled context. The existing synthetic benchmark uses eight resolvers sleeping 1 ms each and reports 8,576,363 vs. 1,180,500 ns/op (7.27x faster), while fan-out adds 4,649 B/op and 25 allocs/op. This is an opt-in capability with coordinator cost, not an optimization to an existing in-repository path. CP2200 deferred this exact SHA before candidate testing for the same missing caller and synthetic workload; no candidate timing was run, so do not retry or count this feature as a behavior-preserving optimization. See [CH-033 measurements](BENCHMARK.md#ch-033-distributed-sql-query-fan-out), [API notes](CH033_DISTRIBUTED_QUERY.md), and [CP2200](GOAL_PROGRESS.md#active-review-cp2200--defer-ch033-standalone-distributed-query-fan-out--2026-11-18). |

| `CH-034` parallel replica range reads | No exact replica-range execution row; Product Idea Gaps `T-U14` covers virtual-shard bucket migration, a separate ownership and routing problem. | Backlog `TR-04` filters replication by key range and `TR-05` pipelines relay/apply work; both concern writes, not parallel reads. | No exact read-execution row; Round 2 `T202` is leader election/failover topology. | Redpanda `RPD-010` hydrates remote-object byte ranges and caches chunks; adjacent range I/O, but the current API distributes opaque caller-supplied ranges and does not fetch byte offsets. | `hatReplication.ExecuteParallelReplicaRangeRead` is an opt-in bounded range coordinator with round-robin replica assignment, retry of failed ranges, input-order results, cancellation, and no partial result. Its exact commit `a76a3c83debeb5b0595959d0b3118c307c945e7b` is already an ancestor of verified `master`; the previously missing `normalizeParallelReplicaNodes` helper now exists in `parallel_replica_read.go`. No non-test application caller was found. Focused tests cover deterministic assignment/order, concurrency bounds, failed-range retry, exhausted-range failure, and invalid input. The five-sample synthetic benchmark uses 32 independent 1 ms reads and reports 33,901,239 vs. 4,297,946 ns/op (7.89x faster), with 5,528 more B/op and 29 more allocations (3.05x bytes, 30x allocations). This capability does not improve an existing in-repository path and remains outside the behavior-preserving optimization count. CP2201 deferred the exact branch commit before tests because the helper was absent from that review's primary and no caller existed; the helper is now present, but the missing caller and synthetic-only result remain. Do not retry the unchanged API as an optimization. See [CH-034 measurements](BENCHMARK.md#ch-034-parallel-replica-range-reads), [API notes](CH034_PARALLEL_REPLICA_RANGES.md), and [CP2201](GOAL_PROGRESS.md#active-review-cp2201--defer-ch034-parallel-replica-range-read-api--2026-11-18). |

| `CH-035` remote shard pruning | No exact remote-shard routing row; Product Idea Gaps `CH-U18` prunes local primary-key marks, while `T-U14` migrates virtual-shard ownership. Both are adjacent but operate at a different layer. | Backlog `CH-45` broadcasts small global-join inputs and `TR-55` optimizes a singleton replica read; neither selects remote SQL shards from partition predicates. | No exact execution row; `M240` explains exchange topology and `C202` binds async-insert buffers to write partitions. | Redpanda `RPD-010` fetches remote-object byte ranges; this is adjacent I/O, not metadata-based SQL shard selection. | `hatSql.SQLDistributedQueryShardPruner` is an opt-in adapter contract used by `ExecuteSQLDistributedQuery`. It parses only safe bound literal partition predicates; unavailable metadata or unsupported query shapes retain all shards, metadata errors abort before reads, and the default all-pruned path preserves empty-result columns/aggregate shape. The exact implementation `d625623e432aa949ce4c07972701054bf72c8433` and its required CH-033 base `8450f895dce34b3b20161a6f78102bbc186243dd` are already ancestors of verified `master`. Search found no non-test application adapter. Five focused tests cover binding, fallback, empty-result shape, unsafe predicates, and metadata errors. The synthetic 8-shard/1 ms benchmark reports 4,574,994 vs. 1,096,408 ns/op when seven shards are pruned (4.17x faster, 4.50x fewer bytes, 5.05x fewer allocations). Its no-pruner control moved from 1,283,275 to 1,274,169 ns/op, 37,082 to 36,842 B/op, with 152 allocs/op unchanged; the recorded note treats this as within noise, not a paired A/A. This opt-in adapter is not used by a current in-repository application path. Preserve CP2202's historical no-retry disposition: its dependency is now present on `master`, but the exact API still lacks a caller and its branch review ran no candidate test or benchmark. FTS-024's generic shard-pruning evidence is also not an integrated FTS constant-keyword path. Do not retry the unchanged feature as a behavior-preserving optimization. See [CH-035 measurements](BENCHMARK.md#ch-035-remote-shard-pruning), [API notes](CH035_REMOTE_SHARD_PRUNING.md), the FTS-024 note in `GOAL_PROGRESS.md`, and [CP2202](GOAL_PROGRESS.md#active-review-cp2202--defer-ch035-pruning-behind-deferred-ch033-api--2026-11-18). |

| `CH-037` SQL `ARRAY JOIN` and physical columnar expansion | No exact SQL expansion row; Tarantool `T-U23` covers nested-array extraction for multikey indexes, a different owner and behavior. | No exact row; Backlog `CH-37` is `argMin`/`argMax` aggregate state (numeric collision). | None exact | None exact | `hat/hatSql/array_join.go` owns `sqlArrayJoinElements` and `sqlArrayJoinNestedField`; `query.go` uses the general evaluator and `columnar_array_join.go` the admitted fast path. `SQLRow` nested lookup is direct; other string-keyed maps use reflection. Tests in `ch037_nested_array_join_test.go` and `ch037_columnar_array_join_test.go` cover traversal, NULL/empty `LEFT ARRAY JOIN`, and unsupported-shape fallback. The narrow direct-projection columnar path measures 1,649,432 ns/op, 2,822,848 B/op, and 16,400 allocs for 2,048 rows × 4 tags (8,192 outputs), versus 11,556,052 ns generic fallback (7.01x) and 10,245,141 ns pre-change evaluator (6.21x); this is existing synthetic evidence, not a new candidate or a wider-query result. A separate plain-map nested-lookup candidate has no candidate timing: default-worker and pinned controls were unstable, paired v2 stopped on resource noise, and fixed-resource schedule 003 closed before timing on same-source resource mismatch (48 B, 1 allocation). Do not retry closed schedules unchanged. See [columnar path limits](CH037_COLUMNAR_ARRAY_JOIN.md), [benchmark history](BENCHMARK.md#ch-037-columnar-array-join), and [schedule 003](BENCHMARK.md#retry-ch037-nested-map-array-join-lookup-fixed-resource-aa-003--measurement-only-preregistration--2026-12-17). |

| `CH-042` storage-aware sampling | None exact: no SQL `TABLESAMPLE` or sampled-source pushdown row. | None exact: no sampling-key execution row. | None exact: no `TABLESAMPLE` or sampling-key row. | None exact: no query-sampling row. | `hat/hatSql.SampledSourceResolver` is optional; production `hat/hatCache.HatTrie.ResolveSQLSource` still materializes the full CACHE array before applying `TABLESAMPLE`, and no production `ResolveSQLSampledSource` implementation exists. `ch042_hattrie_sampling_test.go` contains only a test prototype with parity, fallback, and `MaxRows` coverage. The 8.54x benchmark uses a synthetic sampled resolver, not HatTrie. The unchanged-source per-query A/A schedule passed resource equality but failed timing stability (A 8.11%, B 17.93%, paired 22.91% against a 5% cap); candidate timing did not run. Do not repeat CP1777 or the closed schedule unchanged; reopen only with a materially revised, preregistered stability method. No new behavior-preserving candidate is selected. See [CH-042 integration screen](BENCHMARK.md#ch-042-hattrie-sampling-integration-screen) and [CP3513](GOAL_PROGRESS.md#cp3513). |
| `CH-050` named settings collections and inheritance | No exact row; Product Idea Gaps `T-U05` covers session transaction settings (adjacent, different owner), and `CH-U26` covers query-memory profiles. | Backlog `CH-01` directly covers named settings profiles with inheritance and validation. | None exact; `C234` profiles query-stage measurements, not configuration. | None exact. | `hat/hatSql.SQLNamedSettingsRegistry` provides bounded immutable snapshots, revision compare-and-swap, caller-supplied validation, and optional parent inheritance. Tests cover inheritance, validation, and invalid parent graphs; no non-test in-repository caller was found. The saved benchmark compares a raw map lookup at 6.82 ns/op with `LookupValue` at 20.65 ns/op (3.03x slower, still 0 allocations); full-copy and publication operations allocate by design. This opt-in configuration capability has expected management/read overhead and is not a behavior-preserving optimization or current application-path gain. See [SQL named settings](SQL_NAMED_SETTINGS.md) and [benchmark history](BENCHMARK.md#ch-050-named-settings-collections). |
| `MZ-009` temporal validity filters | None exact; Product Idea Gaps `CH-U18` is adjacent primary-mark pruning, while `M-U33` leases logical frontiers rather than row-validity intervals. | None exact; Backlog `MZ-09` timestamp-domain leases share the numeric label only and do not filter row-validity intervals. | None exact; `M210`/`M211` cover logical `AS OF` and source `since`/`upper` bounds, not row validity. | None exact; `RPD-005` orders historical reads but has no row-interval predicate. | `hatSql` owns half-open `VALID_AT`, native scalar execution, and optional `TemporalValidityIndexedSourceResolver` hints; `hatCache.HatTrie.CreateSQLJSONValidityIndex` builds the optional interval index, and the executor rechecks `VALID_AT`. Focused tests cover half-open boundaries, streaming, computed arguments, malformed input, admission fallback, refresh, and partition hints. No in-tree non-test caller configures the JSON index. The 1,000-row filter benchmark reports 1.76x lower latency than an explicit half-open predicate; the earlier generic batch path was 1.25x slower with 8.9x higher bytes and allocations, so do not retry it unchanged. The separate 10,000-row JSON index is 2,173x faster warm than scan but its cold build is 1.47x slower and uses 1.57x more heap; it remains opt-in, not an application-path speedup. The 2026-11-18 missing-base deferral is superseded by the current-primary implementation; do not retry the old branch patch. `VALID_AT` is an additive SQL capability and does not count as a behavior-preserving optimization. See [filter benchmark](BENCHMARK.md#mz-009-temporal-validity-filters), [index benchmark](BENCHMARK.md#mz-009-temporal-validity-index), and [history](GOAL_PROGRESS.md). |
| `MZ-018` compute/storage separation | None exact; no Product Idea Gaps row describes bounded managed-query compute scheduling with independent storage ownership. | None exact; Backlog `MZ-18` is source-freshness wait/reject policy (same numeric label, different behavior). | `M222` replicated compute workers for maintained-index availability is adjacent, but adds worker replication/HA rather than separating managed-query execution from storage. | `RPD-019` covers skew-aware partition parallelism; its storage-workload and scheduling owner differ. | `hatSql.SQLQueryManagerWithOptions` optionally schedules managed queries on bounded `hatPipeline.WorkStealingPool` workers and queue capacity; `0` preserves caller-goroutine execution, and `Close` drains admitted work. The public API exposes this option, but no non-test in-repository caller configures it. Tests cover admission, cancellation, queue bounds, and shutdown. The saved concurrent benchmark reports legacy 3,597 ns/op, 3,506 B/op, 23 allocs versus four workers at 3,982 ns/op, 4,419 B/op, 30 allocs (1.11x slower, 1.26x bytes, 1.30x allocations); isolated worker configurations are slower still. This is an additive resource-control capability with expected scheduling overhead, not a behavior-preserving optimization. No MZ-018 compute-pool failure record was found; the similarly numbered Backlog source-frontier-wait idea is distinct. See [compute-pool measurements](BENCHMARK.md#mz-018-optional-sql-compute-pool) and [source-owner history](GOAL_PROGRESS.md). |
| `MZ-020` dynamic worker scaling | None exact; no Product Idea Gaps row covers an opt-in resizable task scheduler. | Backlog `MZ-20` is two-phase sink progress checkpoints (same numeric label, different state-machine owner); `MZ-38` resizes dataflow pipeline stages, an adjacent but distinct owner. | `M222` replicates compute workers for maintained-index availability; this scheduler has no replica policy. | `RPD-028` addresses movable workers for blocking maintenance, an adjacent latency-isolation case. | `hatPipeline.ResizableScheduler` provides bounded work queues and online worker-count changes; queued tasks remain available and running tasks finish before retirement. Focused tests cover queued work, scale-up, safe downscale, validation/error propagation, and close behavior. Repository search found the public constructor only at its definition outside tests/benchmarks, so no non-test in-repository caller uses it. The saved five-sample synthetic comparison reports fixed scheduler 66,694 ns/op, 2,951 B/op, 12 allocs versus resizable 67,594 ns/op, 2,959 B/op, 12 allocs (1.013x CPU, 8 more bytes, equal allocations); it is not a paired A/A or an existing application workload. The earlier lock-based loop was 7.6% slower than the final atomic-count/cached-wake implementation; do not revive it. This opt-in resource-control capability does not qualify as a behavior-preserving optimization. See [MZ-020 measurements](BENCHMARK.md#mz-020-resizable-scheduler) and [history](GOAL_PROGRESS.md). |
| `MZ-021` replica hot handoff | None exact; no Product Idea Gaps row covers installing and catching up a replacement replica with a generation/fencing promotion token. | Backlog `MZ-21` is sink idempotency tokens (numeric collision); `TR-03` is an adjacent replication-promotion progress barrier, but it gates stale-node promotion rather than transferring a query-state snapshot/delta. | `M222` replicates maintained-index compute workers for active refresh availability, not hot handoff of one replica. | None exact; no Redpanda row matches query-state snapshot/delta handoff with generation-fenced promotion. | Current `master` contains `hatSql.ReplicaHotHandoff` from exact commit `99093b6a6`; the public constructor has no non-test in-repository caller. Focused tests cover snapshot installation, sequence gaps, target readiness, cancellation, fencing, and promotion. The saved five-sample warm-tail median changed from 20,444 to 9,024 ns/op after redundant-copy removal (2.27x faster, 1.99x lower bytes, one fewer allocation), but this compares revisions of a new API; the direct callback control omits snapshot, validation, readiness, and promotion and is only a lower bound. This is additive HA behavior, not a behavior-preserving optimization. CP2221 deferred the exact SHA before tests because it added behavior; that commit is now an ancestor of `master`. Do not re-add it. See [MZ-021 measurements](BENCHMARK.md#mz-021-replica-hot-handoff) and [source history](GOAL_PROGRESS.md). |

| `MZ-028` adaptive arrangement compaction | No exact row; Product Idea Gaps `M-U11`/`M-U12`/`M-U45` concern arrangement scoring, annotations, and join-index advice (adjacent, different owners). | Backlog `MZ-28` is a numeric collision for temporal interval arrangements, not aggregate group-order compaction. | `M214` reuses arrangement metadata across compatible query plans; related terminology, different owner and lifecycle. | None direct. | The owner is `hatSql.TypedTableAggregate.compactOrderedGroups`, reached through public `TypedTableAggregate.Rows`; no in-repository non-test constructor caller was found, so external usage is unknown. Focused coverage checks ordered-row parity, cached reads, single and batched insertion, deletes, and full-sort fallback. The accepted current-primary comparison reports 1.79x faster one-group insertion after a read and 1.34x faster insertion of 128 groups; the latter uses one extra allocation. The initial 200 ms small-batch A/A was unstable, but the materially longer 2 s paired confirmation passed and the implementation is already on `master` (`a6ee30f66`). Do not repeat the old schedule or reapply the accepted optimization. The open memory/update-rate feedback policy has no measured current caller; do not count it as a new eligible optimization. See [MZ-028 guide](MZ028_ADAPTIVE_ARRANGEMENT.md), [benchmark](BENCHMARK.md#mz-028-adaptive-arrangement), and [CP2839–CP2869](GOAL_PROGRESS.md). |
| `MZ-030` differential join delta maintenance | No exact row; Product Idea Gaps `M-U08`/`M-U10` concern temporal-join compaction and adaptive policy (adjacent, different semantics). | Backlog `MZ-30` is lookup-join cache invalidation by source frontier, a numeric collision with a different owner. | `M215` high-churn delta-join maintenance shares `hatSql.IncrementalJoin` and `ApplyConsolidated`; count this shared implementation once. | None direct. | The exact implementation commit `e1f04b886` is already an ancestor of current `master`. Outside tests/benchmarks, the live Go search found only the `NewIncrementalJoin` and `ApplyConsolidated` definitions; no in-repository application caller exists. MZ-030's 2,444.9x benchmark compares a full 10,000-row rebuild with a two-record replacement, not a current application path. M215's 1,877.1x benchmark emits 147,456 intermediate rows in the `Apply` control and zero net rows from `ApplyConsolidated`; these are different output contracts, not equivalent-work speedup evidence. CP2346's then-current missing-base deferral is superseded by current ancestry verification (CP2145/CP2146 had already recorded the SHA as present). Do not replay the commit or count this additive API as an existing-path optimization. See [MZ-030 guide](MZ030_INCREMENTAL_JOIN.md), [benchmark and retry disposition](BENCHMARK.md#mz030-m215-retry-disposition-cp3611), and [CP3611](GOAL_PROGRESS.md#cp3611--mz-030-differential-join-owner-and-historical-disposition--2026-12-17). |
| `MZ-031` skew-aware join exchange | No exact row; Product Idea Gaps `M-U13` exposes cardinality estimates for explain output (adjacent, not hot-key routing). | Backlog `MZ-31` is incremental Top-K change diffs (numeric collision); `MZ-37` worker-local batching is an adjacent exchange primitive with a different owner and purpose. | No exact row; `M216` is incremental Top-K maintenance, not skew-aware join routing. | `RPD-019` concerns skewed storage-partition work, not join-key exchange. | `hatSql.SkewAwareJoinExchange` is an opt-in routing policy; current-source search found no non-test constructor caller. Tests cover promotion/rebalance fences, validation, cold-route stability, and synthetic worker-load reduction, but do not execute a join. The route-only 100,000-event benchmark cuts maximum worker load from 85,000 to 25,000 while increasing routing CPU from 351,651 to 4,019,681 ns (11.4x), with zero allocations in both arms. This is not end-to-end query evidence or a current-path speedup; no MZ-031-specific failed implementation was found. Do not repeat the route-only comparison as a production optimization. Reopen only with a named current join caller, exact result parity, and matched end-to-end controls showing the skew benefit repays routing and rehydration cost. See [MZ-031 benchmark and retry disposition](BENCHMARK.md#mz-031-skew-aware-join-exchange). |
| `MZ-032` late-data reclocking | Product Idea Gaps `M-U07` (late-data correction policy) and `T-U53` (logical-time progress) are adjacent, but neither maps source time to a processing timeline. | Backlog `MZ-08` antichain compaction and `MZ-11` partition offset frontiers are adjacent; Backlog `MZ-32` is the numeric-collision arrangement cost model. | No exact row; `M209` covers monotone logical frontiers for reads/subscriptions and `M245` reports progress metrics, both with different owners. | None direct. | `hatPipeline.LateDataReclock` is an opt-in bounded remap sidecar. Current-source search found no non-test constructor caller. Tests cover monotone frontiers, late/held assignment, compaction, bounded history, snapshot restore/integrity, and atomic rejection. Its five-sample 4,096-binding lookup benchmark reports 13.53x faster source-frontier and 27.59x faster processing-frontier lookup than linear scans, with zero allocations in both arms. This is a component result for an additive API, not a current SQL/connector path gain. No MZ-032-specific failed implementation or rollback was found. Do not repeat the same lookup comparison or count the sidecar as a current-path optimization; reopen only with a named caller and matched end-to-end workload/output evidence. See [MZ-032 benchmark and disposition](BENCHMARK.md#mz-032-late-data-reclock), [CP3615](GOAL_PROGRESS.md#cp3615--engine-mz-032-late-data-reclocking-owner-reconciliation--2026-12-17). |
| `MZ-033` timestamp oracle | No exact row; Product Idea Gaps `M-U09` durable frontier snapshots and `T-U53` logical-time progress are adjacent, but neither allocates globally ordered write timestamps. | Backlog `MZ-09` timestamp-domain leases concern independent source clocks; `MZ-33` is the numeric-collision dataflow index advisor. | `M209` monotone read/stream frontiers and `M245` progress metrics are adjacent, not timestamp allocation. | `RPD-026` is virtual-clock test methodology, not a runtime timestamp oracle. | Current owners are `hatReplication.TimestampOracle` and `GlobalTimestampOracle`/`GlobalTimestampLease`; repository-wide source search found no non-test caller. The related `hatSql.SQLLogicalTimestampOracle` (M033) is a separate opt-in local batch allocator with no non-test caller. Existing microbenchmarks measure components only: the global grant includes no network/consensus, and local lease cost is near the process-local allocator. Historical M033c codec/transport, M033d persistence, M033e lease-pool, and M033f durable-coordinator variants add public contracts without speeding a current path; do not retry their reviewed forms unchanged. See [MZ-033 benchmark and retry disposition](BENCHMARK.md#mz-033-timestamp-oracle), [M033b measurements](BENCHMARK.md#m033b-consensus-bound-global-timestamp-ranges), and [CP3616](GOAL_PROGRESS.md#cp3616--engine-mz-033-timestamp-oracle-owner-and-retry-reconciliation--2026-12-17). |
| `MZ-034` generic negative-diff operators | No exact Product Idea Gaps row; family-level `M-U06`, `M-U07`, `M-U28`, `M-U29`, and `M-U31` are related signed-update or incremental-maintenance concepts, not a one-to-one match for this owner. | The adjacent family mapping groups `MZ-28`, `MZ-29`, `MZ-40`, and `MZ-41`; it is thematic only and does not establish the same code owner. | `M215` overlaps only with the stateful `IncrementalJoin` owner (MZ-030), not stateless batch `JoinDifferentialRows`. | No direct Redpanda counterpart found. | The generic MZ-034 row-transform, difference, grouped-aggregate, and `DifferentialIntersect` APIs have no non-test callers in current source; `DifferentialTemporalJoin` is used only by the opt-in M250 alignment adapter, with no SQL planner path found. The recorded EXCEPT/INTERSECT results compare component algorithms and the INTERSECT path uses 1.58x more allocations; neither establishes a current-query gain. MZ-035's retained `IncrementalMultiset` remains a separate owner. See [MZ-034 benchmark and retry disposition](BENCHMARK.md#mz-034-current-path-owner-and-retry-disposition), [MZ-034 guide](MZ034_GENERIC_NEGATIVE_DIFF.md), and [CP3617](GOAL_PROGRESS.md#cp3617--engine-mz-034-generic-negative-diff-owner-and-retry-reconciliation--2026-12-17). |
| `MZ-035` multiset preservation everywhere | No exact Product Idea Gaps row; `M-U06`, `M-U07`, `M-U29`, `M-U31`, and `M-U46` cover related window, late-data, recursive, retractable-aggregate, and checkpoint semantics, not this general keyed multiset owner. | Backlog `MZ-35` is arrangement shard locality (numeric collision); `MZ-41` covers recursive reachability retractions, a related but narrower stateful operator. | `M208` directly matches differential multiplicity folding; `M213` consolidates equal updates before forwarding (adjacent net-delta emission); `M215` is stateful incremental join, not multiset state. The combined `INSPIRATION.md` `M038` row is the broadest match; `M038a`–`M038g` are narrower slices, and the combined checklist is not an additional source catalog. | None exact. | `hatSql.IncrementalMultiset` maintains exact signed counts with atomic batches and deterministic full-count snapshots. Focused and randomized differential tests cover retractions, conflicts, overflow, row cloning, and mixed-batch parity. A source search found no non-test caller under `hat` or `cmd`; external use is unverified. The existing 1,199x benchmark compares full 1,024-row consolidation with a single-key incremental update, so the work is not equivalent and does not establish a current-path gain. The current bounded mixed-key `Apply` dispatch passes parity, but candidate timing remains pending a fresh 8/8 gate. See the [historical API deferral](BENCHMARK.md#defer-mz035-incremental-multiset-new-api-001) and [same-key branch deferral](BENCHMARK.md#defer-mz035-same-key-batch-unwired-001); do not use their branch results as current measurements. The current candidate is not yet accepted as an optimization. |
| `MZ-047` session compute routing | No exact Product Idea Gaps row; `M-U23` cluster admission and `M-U24` workload classes/priorities are adjacent resource/policy controls, not per-session named-pool routing. | Backlog `MZ-47` is timeline recovery/frontier reconciliation (numeric collision), not compute routing. | `M221` isolates named-cluster resource budgets; that is admission control rather than the per-query pool selection in MZ-047. | `RPD-020` is a generic thread-per-core/message-passing model, not named SQL session routing; no exact FTS or Redpanda owner. | `hatSql.SQLQueryManagerOptions.ComputeClusters` plus `QueryOptions.ComputeCluster` implement opt-in named pools. No in-repository non-test call site sets either option. Tests cover routing/result parity, default execution, invalid/unknown clusters, and manager close. Five 500 ms samples compare the existing managed pool with one named pool: medians 8,671 vs. 8,399 ns/op (0.97x) with identical 5,800 B/op and 30 allocs/op; this is neutral within scheduler noise and measures an additive opt-in capability, not a current-path optimization. The exact C252 branch proposal was deferred before source application; its full primary package baseline failed unrelated allocation-budget and merge-join-plan assertions (CP1745/CP1748), not a MZ-047 regression. Do not retry that branch schedule unchanged. See [MZ047 guide](MZ047_SESSION_COMPUTE_ROUTING.md), [benchmark](BENCHMARK.md#mz-047-session-compute-routing), and [historical disposition](GOAL_PROGRESS.md#checkpoint-cp1748--2026-11-16). |
| `MZ-048` connector secret rotation | Product Idea Gaps `M-U20` is the direct versioned-secret handoff match; secret values, rotation policy, and external secret-manager ownership remain separate. | Backlog `MZ-19` covers durable connector pause/resume (adjacent lifecycle state, not credential rotation). | No exact Round 2 row; `M228` is source-offset restart/replay, not credential handoff. | No direct FTS or Redpanda credential-rotation owner found in those catalogs. | Current owner is opt-in `hatPipeline.ConnectorCredentialRotator` plus `ConnectorRegistry.RotateCredentials`; a non-test search found only the interface and registry method, with no in-repository integration to `hatAuth.ResourceRegistry.RotateSecret`. Tests cover running-state handoff, version/size validation, cancellation, and unsupported connectors. Five-sample benchmark medians are 150.0 ns/op for pause+resume and 29.31 ns/op for in-place rotation with 0 B/op and 0 allocs/op, but these are different operations and do not measure a matched current caller. CP1750 rejected the exact branch proposal from the behavior-preserving optimization goal because it adds an opt-in lifecycle API without an integrated current-path workload; do not retry unchanged. This is not an eligible optimization candidate. See [MZ048 guide](MZ048_CONNECTOR_SECRET_ROTATION.md), [benchmark](BENCHMARK.md#mz-048-connector-secret-rotation), and [CP1750](GOAL_PROGRESS.md#checkpoint-cp1750--mz-048-rejected-from-optimization-scope--2026-11-16). |
| `MZ-049` exactly-once snapshot export | Product Idea Gaps `M-U46` shares snapshot/delta export and atomic frontier application, but HDF1 differential transfer and full journal snapshot export have different formats and recovery boundaries. | Backlog `MZ-26` exports subscription snapshots at an exact query frontier; this is a related but separate owner. | `M202` durable subscription resume and `M227` snapshot-offset/live-frontier cutover are adjacent source-recovery boundaries, not command-journal file export. | FTS-017 concerns text-index segment copies/flushes, not command journals. Redpanda RPD-004 is a missing L0/L1 object-store run lifecycle, not resumable journal snapshot export. | `CommandJournal.WriteSnapshotWithResumableExport` is opt-in and a non-test search found only its definition, with no in-repository caller. Tests cover resuming without duplicate bytes, fresh publication/sidecar cleanup, and symlinked-partial rejection. The current benchmark compares direct atomic export (1.75 ms, 141,328 B/op, 795 allocs, 10,504 payload-I/O bytes) with resumable export (7.07 ms, 324,472 B/op, 1,957 allocs, 21,008 payload-I/O bytes); the latter deliberately adds durability/retry work and is not an equivalent-path speedup. CP1728 rejected repeat branch SHA `aeebabb24ea25f2925c0dab1b63411f6a40ba6bf` after its duplicate compile failure and loss of date/timestamp recovery; do not retry unchanged. MZ-049 is not a behavior-preserving optimization candidate. See [MZ049 guide](MZ049_SNAPSHOT_EXPORT.md), [benchmark](BENCHMARK.md#mz-049-exactly-once-snapshot-export), and [CP1728](GOAL_PROGRESS.md#checkpoint-cp1728--c248-resumable-snapshot-export-rejected--2026-11-16). |

| `MZ-050` timeline branching and replay | No exact Product Idea Gaps row; `T-U08` snapshot plus exact WAL coordinate is adjacent recovery metadata, not what-if branching. | Backlog `MZ-50` is SQL plan snapshots (numeric collision; different owner). | No exact Round 2 row; `M239` is an explain-plan temporal snapshot, and `M228` is source-offset restart/replay, not command-journal branching. | No exact FTS or Redpanda owner; `RPD-003` is live-request pipelining and `RPD-019` is partition-skew scheduling, not timeline simulation. | `hatCache.CommandJournal.BranchAt` and `CommandJournalBranch.ReplayInto` are opt-in and have no non-test caller. Tests cover source isolation, later live writes, future-sequence rejection, and closed lifecycle. In the saved 128-command comparison, `BranchAt` is 431,629 ns/op, 42,890 B/op, 664 allocs versus manual replay at 393,878 ns/op, 42,826 B/op, 663 allocs; `ReplayInto` is 364,972 ns/op, 43,050 B/op, 664 allocs versus manual branch replay plus a hypothetical command at 435,949 ns/op, 42,826 B/op, 663 allocs. These opt-in feature measurements do not optimize an existing caller path. `Execute` retains each successful request until `Close`, with no request-count cap. CP1740 accepted this additive feature. The earlier full `hat/hatCache` run had unrelated SQL cache-stat assertion failures without a pre-change package baseline (CP1739); do not repeat that suite unchanged as MZ-050 evidence. Exclude MZ-050 from the eligible optimization count. See [guide](MZ050_TIMELINE_BRANCH.md), [benchmark](BENCHMARK.md#mz-050-timeline-branching-and-replay), and [CP1740](GOAL_PROGRESS.md#checkpoint-cp1740--c250-timeline-adaptation-accepted--2026-11-16). |
| `MZ-051` base-input `UNION` arity traversal | No exact Product Idea Gaps row. | Backlog `MZ-50` is temporal SQL plan snapshots (numeric collision; different owner), with no exact arity-traversal row. | No exact Round 2 row; `M239` is timestamp/frontier EXPLAIN metadata and `M228` is source-offset replay, not logical `UNION` arity. | No exact FTS/Tantivy or Redpanda owner. | Materialize PR #41877 visits only the base input for MIR `Union` arity and removes placeholder stack entries for `Let`/`LetRec`; its added `union_arity_in_join` test reports no benchmark. Hatrie has no equivalent MIR arity pass. Its `sqlUnionAllStreamColumns` and `sqlExternalSetStreamColumns` recursively validate branch column names/order; `executeSQLUnionResult` evaluates each branch before checking columns. MZ-045 workload-plan reuse and M052 native UNION are adjacent but different stages. No exact local arity attempt exists. The closed columnar-match-ordinal UNION route is unrelated. Exclude MZ-051; no existing Hatrie mechanism is adopted.
| `MZ-052` last-key-column UPSERT feedback decode | No exact Product Idea Gaps row; T-U22 is cross-index uniqueness and T-U15 is a named-space catalog, not row-prefix decoding. | No exact Backlog owner. | Round 2 M206/M207 define upsert and Debezium changefeed envelopes; M231 defines durable sink identity. These contracts do not own feedback key decoding. | No exact FTS/Tantivy or Redpanda owner. Materialize I/O MIO-002 is parallel initial-source snapshots, not key extraction. | Materialize PR #41884 precomputes `max(key_indices)+1`, hashes a contiguous prefix directly, or selects key columns in declared order after bounded decoding. Its 16-BIGINT prefix-key microbenchmark reports 184→67 ns/row; last-column and last-plus-first keys report 185→187 and 182→185 ns/row. Hatrie's `MaterializedSource.Upsert` takes a fully materialized row map and clones/materializes it before key lookup; no in-repository non-test caller exists. `TypedTable.Upsert` takes the key separately, and RowBinary returns complete rows. TT-028's synthetic 93.01x copy/scan benchmark is a scope deferral without a matching current caller, not evidence for this decoder. No exact local attempt or matched timing. Exclude MZ-052; no existing Hatrie mechanism is adopted. |

| `TT-031` stream API | No exact Product Idea Gaps row. `T-U29` covers durable stream transaction recovery, a neighboring recovery API rather than command transport and ordered responses. | Backlog `MZ-17` groups source transaction envelopes and commit markers; related transaction boundaries, not gRPC command streaming. | Round 2 `T238` batches ordered items in a compact-peer BATCH frame, distinct from the gRPC CommandBatchStream; `T240` adds request-cancellation and deadline propagation as an adjacent stream control. | Redpanda `RPD-003` pipelines live replication requests within its ordered acknowledgement window; related gRPC transport, but a different replication owner and journal contract. No exact FTS product row. | Owner: `CacheGRPCServer.CommandStream` and `CommandBatchStream` in `hat/hatCache/grpc.go`, with nonzero-request-ID workers in `grpc_command_stream.go`. Public client aliases exist, but a non-test search found no in-repository client call. Tests cover ordered responses, native batches, authentication, write protection, error continuation, audit redaction, multiplexed response correlation, and worker normalization. The persistent-stream benchmark is 3.96x faster than unary sequential and 18.94x faster when pipelined; 16-command native batches are 2.27x faster than one request per stream message. These comparisons use an additive transport/batch contract, so exclude TT-031 itself from the behavior-preserving optimization count. Separately, primary already contains behavior-preserving ordered-stream receive-envelope reuse: serial/pipelined paired CPU medians are 1.0067x/1.0302x faster, with 1,000/1,003 fewer allocations and 1.151x/1.165x lower cumulative heap; do not count that same implementation twice. Structured and generic batch receive-envelope reuse were rolled back after slower complete-stream CPU results; do not retry those patterns unchanged. See [stream comparison](BENCHMARK.md#persistent-grpc-command-stream), [accepted receive reuse](BENCHMARK.md#reused-command-stream-receive-envelope), and the [structured](BENCHMARK.md#structured-stream-receive-envelope-rollback) and [generic batch](BENCHMARK.md#generic-batch-stream-receive-envelope-rollback) rollbacks. |

| `TT-032` IProto-style command multiplexing | No exact Product Idea Gaps row; `T-U29` is durable stream transaction recovery, not request-ID correlation or concurrent command dispatch. | Backlog `MZ-17` groups source transactions and commit markers, a distinct dataflow boundary. | Round 2 `T238` batches ordered items in one compact-peer frame without request-ID multiplexing; `T240` adds cancellation/deadline propagation as separate protocol control. | Redpanda `RPD-003` pipelines durable replication requests within an ordered acknowledgement window; it has a distinct replication owner and journal contract. No exact FTS transport row. | Owner: opt-in `CacheGRPCOptions.CommandStreamWorkers` and `CacheGRPCServer.commandStreamMultiplexed` in `hat/hatCache/grpc.go` and `grpc_command_stream.go`; nonzero request IDs enable bounded workers while zero-ID streams preserve serialized ordering. A non-test search found no in-repository client caller or configuration. Tests cover response correlation, mixed-ID rejection, worker bounds, and the existing ordered path. The saved 32-missing-key comparison reports legacy ordered at 106,548 ns/op, 40,317 B/op, 857 allocs versus four-worker multiplexing at 127,010 ns/op, 48,953 B/op, 914 allocs (1.19x slower, 1.46x bytes, 1.07x allocations). This intentionally small local workload does not measure latency hiding for long-running independent commands; it is a feature tradeoff, not a current-path regression. The request-ID/concurrency contract is additive, so exclude TT-032 from behavior-preserving optimization count. Do not retry this exact microbenchmark as evidence of throughput gain; reassess only with an in-tree caller and a representative long-running workload. See [benchmark and scope](BENCHMARK.md#tt-032-iproto-style-command-multiplexing). |

| `TT-033` fiber scheduler quotas | Product Idea Gaps `T-U30` is the same base `hatFiber.Scheduler` owner; TT-033 adds per-tenant retained-fiber and step budgets. `CH-U27` prioritizes queued maintenance work, and `T-U43` budgets declared storage bytes, different resources. | Backlog `TR-54` avoids worker startup for one compaction callback; it has no tenant quota or scheduler budget. | `T235` proposes a standalone cooperative worker pool rather than per-tenant limits on the existing scheduler. Its branch's 41.49x claim conflicts with displayed timings, which make it about 11.2x slower with more memory and allocations; no caller was found. Do not retry unchanged. | Redpanda `RPD-014` bounds background remote-maintenance concurrency and `RPD-019` addresses storage-partition skew; neither owns per-tenant cooperative tasks. No FTS scheduler-quota row. | Owner: opt-in `hatFiber.Scheduler` quotas in `hat/hatFiber/tt033_tenant_quota.go`; `SpawnForTenant` bounds retained fibers and `MaxStepsPerRun` bounds callbacks, while unconfigured `Spawn` keeps its existing path. No non-test application caller was found. Tests cover quota rejection/reuse after `Reap`, fairness under throttling, cancellation/reap, and invalid configuration. The five-sample guide comparison reports default scheduler 1,152 ns/op before and 1,170 ns/op after (1.02x, both 0 B/op and 0 allocs/op); later matched runs have overlapping ranges and zero-allocation results, with no consistent speedup. Configured quota timings include scheduler/map setup, admission, execution, and reaping, so they are not a current-path speedup. This opt-in admission/scheduling contract is not a behavior-preserving optimization and is excluded from the eligible count. Earlier quota commit `3cbae0797a72e37255d1c685d00e513395908394` failed existing close-during-callback cancellation tests and was not applied; do not retry that exact change. See [TT-033 guide](TT033_FIBER_QUOTAS.md), [scheduler benchmark](BENCHMARK.md#t-u30-cooperative-fiber-scheduler), and [recorded failure](GOAL_PROGRESS.md#L4433). |

| `TT-034` cooperative task cancellation | Product Idea Gaps `T-U30` is the same base `hatFiber.Scheduler` owner; TT-034 adds scheduler-wide cancellation and bounded drain/reap lifecycle, beyond the existing per-fiber cancellation contract. | Backlog `TR-54` runs a one-task compaction callback synchronously; it does not cancel or drain scheduler fibers. | Round 2 `T240` covers request/stream cancellation and deadlines at the transport boundary; it is adjacent, not scheduler-wide drain. `T235` proposes a separate worker-pool API and has no caller; do not retry its slower branch unchanged. | Redpanda `RPD-014` bounds background reconciliation concurrency and `RPD-019` addresses partition skew; neither defines fiber cancellation or draining. No FTS cancellation row. | Owner: `hatFiber.Scheduler.Context`, `DrainState`, and bounded `Drain` in `hat/hatFiber/tt034_task_cancellation.go`; no non-test application caller was found. Focused tests cover scheduler token/drain, waiting-fiber cancellation without callback resumption, caller cancellation/resume, and close from a callback. The existing 256-fiber/eight-step path measured 22,384 ns/op baseline and 22,620 ns/op final (1.1% slower within run spread; both zero bytes and allocations). A first implementation polling `context.Err()` after every callback measured 23,878 ns/op (6.7% slower) and was removed; do not retry that check unchanged. This is an additive lifecycle contract, not a behavior-preserving optimization of a current caller. Exact branch SHA `466aa74ae12061ed2871c60e7843a356e0477b21` was deferred before tests because no current-primary caller existed and it changed `New`, `Run`, and `Close`. See [TT-034 guide](TT034_TASK_CANCELLATION.md), [benchmark](BENCHMARK.md#tt-034-cooperative-task-cancellation), and [defer record](GOAL_PROGRESS.md#L49100). |

| `TT-035` per-request deadlines | Product Idea Gaps `T-U47` covers peer-call lifecycle context and cancellation, a related context boundary. | Backlog `TR-40` propagates cancellation and deadlines through fiber peer calls and compact sessions; the transport paths differ. | Round 2 `T240` directly covers cancellation/deadline propagation through compact-peer protocol requests; it does not own the shared HTTP/gRPC command timeout. | No exact Redpanda or FTS request-deadline row. Redpanda `RPD-003` is ordered replication pipelining, not timeout policy. | Owner: `hatCommand.WithRequestTimeout`, wired through the `hatrie-cache` `-command-request-timeout` option to HTTP/gRPC unary commands and a fresh budget per gRPC stream message. Focused tests cover disabled identity, negative values, earlier caller deadline, expiry, server configuration, and per-message refresh. The default-disabled helper is 7.063 ns/op, 0 B, 0 allocations; enabled costs 420.4 ns/op, 272 B, 4 allocations. The before/after HTTP medians (1,062,474 vs. 799,647 ns/op) are run-to-run noise with 58 allocations on each path; no current-path speedup is established. This additive timeout contract is excluded from the behavior-preserving optimization count. Exact branch commit `16142921db744536ee9fe5ad7505b10d24383580` was rejected before application because it removed nine root-package API forwarding files; do not retry it unchanged. See [TT-035 guide](TT035_REQUEST_DEADLINES.md), [benchmark](BENCHMARK.md#tt-035-request-deadlines), and [rejection record](GOAL_PROGRESS.md#checkpoint-cp1757--tt-035-exact-commit-rejected-for-api-removal--2026-11-16). |

| `TT-036` storage `box.stat` equivalent | Product Idea `CH-U36`–`CH-U38` covers system-part, system-mutation, and sampled query-log observability; `T-U45`/`T-U46` cover operation and index statistics. These are adjacent reporting surfaces, not compaction-scheduler queue/outcome stats. | Backlog `MZ-43` measures per-operator frontier lag, a different source of staleness; no exact Tarantool scheduler-statistics row was found. | Round 2 `M243` reports SQL arrangement memory by key/value/trace, and `M244` reports logical-frontier compaction debt. `M244` is adjacent maintenance visibility but neither row owns the `hatStorage.CompactionScheduler` queue and outcome counters. | Redpanda `RPD-016` considers explicit allocator size classes; that is not scheduler observability. FTS-036 covers search metric lanes, not scheduler statistics. | Owner: `hatStorage.CompactionScheduler.Stats()` in `hat/hatStorage/compaction_scheduler_stats.go`. Tests cover pending/running work, outcomes, retry state, and age; no non-test caller under `hat` or `cmd` was found. `BenchmarkCompactionSchedulerStats` reads a 64-task queue at a median 13.24 ns/op with 0 B/op and 0 allocs/op. Adding the counters changed the existing 64-task drain from 25,364 to 25,320 ns/op (within noise), with +16 B fixed scheduler state and unchanged 35 allocations. This is an opt-in observability feature, not a demonstrated behavior-preserving optimization; exclude it from the eligible count. See [TT-036 benchmark](BENCHMARK.md#tt-036-ch-027-compaction-scheduler-statistics). |

| `TT-037` audit-log metadata redaction | Product Idea `CH-U37` redacts mutation errors and `CH-U38` provides sampled query-log export; `M-U20` redacts secret-resource metadata and `M-U25` stores redacted SQL history; `T-U33` leaves authorization-audit integration caller-owned. These are privacy-adjacent owners, not general audit-event redaction. | Backlog `TR-48` is the same audit-logger family for success sampling and export sinks; `MZ-23` audits SQL sink delivery. Neither owns metadata redaction policy. | Round 2 `T242` is the same general append-only audit owner, while its exact context-hook extension remains separately deferred: the hook adds a lookup/type assertion when disabled, and its health benchmark did not exercise the audit path. Do not retry that exact extension unchanged as an optimization ([CP1970](GOAL_PROGRESS.md#cp1970--2026-11-17-t242-append-only-monitoring-audit-review)). | No exact Redpanda or FTS redaction owner was found; FTS-036 search metric lanes are unrelated. | Current owner is `hatAudit.AuditLoggerOptions.RedactSensitive` plus `NewRedactedAuditLogger`/`OpenRedactedAuditLogger` in `hat/hatAudit/audit.go`. Redaction precedes recent retention, JSONL output, and synchronous sinks. Focused tests cover redacted and default-lossless behavior, sink/writer output, input immutability, and idempotence; no non-test in-repository caller enables redaction. Five saved samples report 160.6 ns/op, 32 B, 1 alloc for the existing logger and 171.9 ns/op, 32 B, 1 alloc for the redacted logger (1.07x CPU). This is opt-in security behavior with added cost, not an optimization; exclude it from the eligible count. The older Round78 audit-log SHA `52b153bb63fcf61451794ec483ee13f3792ecc2c` was rejected before application as a new feature outside this goal, with unverified branch measurements; keep that exact rejection closed ([CP797](GOAL_PROGRESS.md#checkpoint-cp797--round78-audit-log-rejected-at-preflight-2026-11-12)). |
| `TT-038` roles and grants for commands | Product Idea `M-U21` is the direct role/namespace catalog owner; `T-U33` extends that catalog with function grants, and `M-U20` manages secret-resource ownership rather than command privileges. | Backlog `TR-47` is the direct object-grant selector owner implemented by `Policy.AuthorizeObject`. | Round 2 `T241` extends authorization to each compact-peer request and space; it is a different request-path contract. Exact SHA `b2db092a5f8ecd5665bd93802d3618a05412ff7e` was deferred as new security behavior, and its role-match/empty-callback benchmark arms do different work. Do not retry unchanged ([CP1969](GOAL_PROGRESS.md#cp1969--2026-11-17-t241-role-based-authorization-review)). | No exact Redpanda or FTS role/grant owner was found. | Current command owner is `hatAuth.Policy`/`AuthorizeRequest` and `AuthorizeObject`; `cmd/hatrie-cache --rbac-policy` loads the optional JSON policy and wires it into monitoring HTTP and gRPC commands, requiring monitoring authentication. Focused tests cover scoped policy rules, command/object grants, SQL-source grants, and fail-closed object checks. Related saved `TR-047` component medians are 97.96 vs. 81.25 ns/op for a command object rule (1.21x) and 85.66 vs. 81.25 ns/op for SQL source/object (1.05x), all zero allocations; these do not measure full TT-038 request paths. `M-U21`'s richer role catalog is 176.6 vs. 81.43 ns/op (2.17x, zero allocations), not equivalent policy work. TT-038 is an opt-in security contract, not a behavior-preserving optimization. The 2026-11-21 single-role map-bypass attempt closed before candidate timing: its disabled-policy A/A median ratio was 1.075 with 3.13% spread, and one-role authorization already allocated zero; do not rerun that harness unchanged. A separate trim-before-validation optimization was reverted after a regression accepted `alice\n` as `alice`; preserve strict validation. See the [RBAC calibration closure](GOAL_PROGRESS.md#2026-11-21--rbac-authorization-map-bypass-screen-closed) and [M-U21 benchmark](BENCHMARK.md#mu-021-role-and-namespace-catalog). |

| `TT-039` transparent credential rotation | Engine `MZ-048` is an adjacent connector-owned credential handoff; it rotates connector credentials, not monitoring/gRPC bearer-token acceptance. | Backlog `TR-28` signs SQL keyset cursor tokens, a different token purpose; `MZ-48` is a numeric collision for catalog-manifest migration. | Product `M-U20` supports versioned named-secret rotation through `hatAuth.ResourceRegistry`, but manages caller-owned secret values rather than bearer-token authorization. | Round 2 `T243` rotates server certificates for mutual TLS, not bearer tokens. No exact Redpanda or FTS credential-rotation owner was found. | `hatAuth.TokenSet.NewTokenSet`/`Matches` accept a current bearer token and an explicitly expiring previous token; CLI flags wire this to monitoring, gRPC, and replication paths. Focused tests cover expiry in `hat/hatAuth`, monitoring, gRPC, and CLI configuration. No direct bearer-token overlap benchmark exists. The original-source and later same-function A/A schedules for `GRPC-AUTH-TOKEN-SET-REUSE-001` each failed all six respective spread gates before candidate timing or production edits; do not rerun either unchanged (see the record in [GOAL_PROGRESS.md](GOAL_PROGRESS.md)). Adjacent MZ-048 connector-rotation and T243 mTLS-provider measurements exercise different operations and credential types. TT-039 adds opt-in security semantics, not a behavior-preserving optimization; exclude it from the eligible count. |

| `TT-040` space changefeed | Engine `MZ-010` provides the broader command-journal tail and SQL subscription family, but not exact-space filtering with a global journal cursor. | Backlog `TR-42` streams ordered cursors with backpressure; it is not a journal-driven per-key changefeed. | Product `T-U39` is a typed in-process space feed with schema identity and consumer checkpoints; TT-040 filters committed command-journal records for one exact key while retaining global journal sequences. | Round 2 `M230` proposes frontier-driven publish backpressure on `SpaceChangefeed`, a distinct new contract; its exact SHA has a zero-lag first-event failure and remains deferred ([M230](BENCHMARK.md#defer-m230-space-changefeed-frontier-backpressure-zero-lag-001)). `C249` is a one-shot snapshot, not a subscriber. No exact Redpanda or FTS owner was found. | Owner is `hatCache.CommandJournal.SubscribeSpace`. Focused tests cover matching replay/live records, global-sequence gaps, required space, matching-record replay limits, and buffered delivery after journal close. A non-test search found only the method declaration and no in-repository caller. The saved benchmark drains 100 unfiltered versus 50 matching records: medians are 83,259 vs. 68,699 ns/op and 69,789 vs. 49,305 B/op, both 521 allocs/op. This filters half the records, so it is not equivalent-work speedup evidence or an existing-caller gain. The earlier page-based prototype was about 1.3x slower and used 3.6x allocated bytes; do not retry it unchanged. Exact duplicate feature SHA `326186dd92761d0a09d2724cb2c46c4c004be000` was rejected before application because it repeats the standalone wrapper without a consuming integration and benchmarks `Next`+`Ack` against a bare receive; this was not a measured regression ([CP1157](GOAL_PROGRESS.md#checkpoint-cp1157--2026-11-14)). TT-040 is an opt-in capability, not an eligible behavior-preserving optimization. |

| `TT-041` crash-safe index resume | Product `CH-U12` adds a bounded background skip-index rebuild queue; it schedules work but does not persist SQL JSON rebuild requests. `CH-U11` is adjacent workload advice. | Backlog `TR-22` supports online secondary-index rebuild verification after a build; it does not resume a pending rebuild after restart. | Round 2 `M202` persists a source-bound changefeed frontier and `M247` validates expired query-subscription frontiers; both checkpoint different state and work. | No exact Redpanda or FTS index-rebuild resume owner was found. | Owner is `hatCache.FileSQLJSONIndexRebuildCheckpointStore` attached through `SetSQLJSONIndexRebuildCheckpointStore`; `WaitSQLJSONIndexReady` reaches the existing scheduler, but no in-repository non-test caller configures durable checkpointing. Focused tests cover restart recovery, cancellation retention, rollback on save failure, attaching before index configuration, and file-format/path validation. The saved single-row benchmark medians are 1,306 ns/op, 57 B, 1 alloc with persistence disabled; 2,360 ns/op, 1,037 B, 14 allocs in memory; and 2,820,546 ns/op, 12,323 B, 58 allocs with the fsyncing file store. The last is an opt-in recovery cost, not a faster path. The legacy progress path changed from 2,443 to 2,466 ns/op with identical 1,184 B and 23 allocs, within benchmark variance. No TT-041-specific failed optimization attempt was found; do not treat the legacy delta as a gain or rerun this feature benchmark as speedup evidence. TT-041 adds opt-in crash recovery, not a behavior-preserving performance optimization; exclude it from the eligible count. See [checkpoint semantics](SQL_INDEX_REBUILD_CHECKPOINT.md), [saved measurements](BENCHMARK.md#tt-041-sql-index-rebuild-checkpoints), and [source row](ENGINE_IDEAS.md#L181). |

| `TT-042` restore resume checkpoints | Product `CH-U09` restores a persisted SQL query-result cache for warm start, and `M-U09` restores frontier snapshots; neither restores a backup data directory. | Backlog `TR-10` is the direct shared restore owner: manifests, atomic publication, and staged/resumable restore are already combined there. `TR-11` validates consistent backup file sets, a separate source-side guarantee. | Round 2 `C242` adds bounded parallel copies for independent restore parts; that is a concurrency change, not checkpoint reuse. `C240` inspects backups in place; `M202` resumes a changefeed frontier. | No exact Redpanda restore-resume or FTS restore owner was found. Redpanda `RPD-002`/`RPD-023` concern object-store uploads and multipart completion, not restore. | `hatCache.RestoreBackupBundle`/`RestoreBackupRepository` pass opt-in `Resume` into deterministic sibling staging and a source/target/plan-bound phase checkpoint; `hatrie-cli restore --resume` exposes it. A bundle retry reuses files only when size and SHA-256 match, but still reads and validates the full sequential tar; repository restore remains serial at default concurrency. Focused tests cover staging reuse, bundle and repository paths, stale/unsafe entries, checkpoint persistence on failure, and plan mismatch rejection. The saved 2,048-key extraction benchmark is only 1.02x faster for resume (853,533 vs. 834,838 ns/op), with 1.44x bytes and 1.37x allocations; the complete durable-checkpoint restore is 1.74x slower (4,599,784 vs. 8,012,567 ns/op), 1.07x bytes and 1.55x allocations. Default `Resume:false` behavior stays unchanged. Engine `MZ-003` is the same broader hydration-resume family and Backlog `TR-10` already covers the restore flow, so do not double count this feature. No TT-042-specific failed optimization attempt was found; treat these measurements as a no-speedup boundary, not as a regression from an optimization candidate, and do not rerun them unchanged to claim a general win. This is recoverability, not an eligible behavior-preserving optimization. See [restore resume semantics](RESTORE_RESUME.md), [saved measurements](BENCHMARK.md#tt-042-restore-resume-checkpoints), [high-level checkpoint cost](BENCHMARK.md#mz-003-durable-restore-resume-checkpoints), and [source row](ENGINE_IDEAS.md#L182). |

| `TT-043` maintenance read-only mode | Product `T-U06` is adjacent replica-wide external-write enforcement with an internal-replication exception, operator token override, and generation fencing; TT-043 gates public cache traffic at HTTP/gRPC serving endpoints. `T-U05` protects session-local SQL mutations. | Backlog `TR-36` enforces read-only transactions inside SQL; it is not a node-wide public-command gate. | Round 2 `C240` attaches backups read-only for queries and `C249` inspects offsets without committing; neither gates public cache writes. | No exact Redpanda or FTS maintenance-mode owner was found. | `hatCache.MonitoringOptions.MaintenanceReadOnly` and `CacheGRPCOptions.MaintenanceReadOnly` are wired from `hatrie-cache --maintenance-read-only` and JSON configuration to HTTP and gRPC. When enabled, the gate rejects public journaled writes and SQL RowBinary import, including mixed batches before execution, while reads, health, snapshots, backups, backup verification/rehearsal, internal replication, replay, direct trie calls, and restore remain available. Existing tests cover HTTP/gRPC reads and writes, mixed batches, streams, SQL RowBinary import, snapshots, backup, default-off behavior, config parsing, and the metric. The saved predicate-only benchmark medians are 20.59 ns/op legacy, 20.35 ns/op flag off, and 20.11 ns/op flag on, all 0 B and 0 allocs; the default-off result is within noise, and these are not endpoint-throughput measurements. No TT-043-specific failed optimization attempt was found. The gate intentionally changes write admission when enabled, so it is a safety feature and not a behavior-preserving optimization; do not reuse its benchmark as speedup evidence. `WriteProtected` semantics and precedence remain unchanged. See [TT-043 behavior](TT043_MAINTENANCE_READ_ONLY.md), [saved predicate measurements](BENCHMARK.md#tt-043-maintenance-read-only-admission), and [source row](ENGINE_IDEAS.md#L183). |
| `TT-044` schema migration dry run | Product `T-U20` and `T-U21` are adjacent data/space migration tools with per-record conversion and plan lifecycle semantics; neither previews a `hatSchema.Migration` on an independent schema copy. No exact Product Idea row was found. | Backlog `MZ-46` gates dataflow schema cutover, `MZ-48` versions catalog manifests, and `TR-46` advertises DDL capabilities; none is a side-effect-free schema preview. | Round 2 `M229` checks typed changefeed field evolution and `T228` proposes tuple-version-compatible reads; both add different compatibility contracts. | No exact Redpanda schema dry-run or FTS schema-migration owner was found; `RPD-003` pipelines ordered live replication but does not validate a candidate schema. | Owner is `hatSchema.Preview`: validates a sequential migration, applies it to a cloned schema, and returns the candidate without publishing. `hatSchema.Apply` uses Preview then replaces the schema only after success. A non-test search found no in-repo caller of Preview or Apply outside this package's Apply-to-Preview call. Tests cover input immutability/deep independence and rejection of a skipped version without mutation. The saved initial benchmark at commit `a09cb1422` is a one-source add-column preview: median 375.6 ns/op, 880 B, 4 allocs across five one-second samples. Later schema metadata additions expanded `cloneSource`, so this is historical small-schema cost, not a current-primary comparison or a speedup. No TT-044-specific failed optimization attempt was found; do not use the sample as speedup evidence or rerun unchanged. This is a dry-run API rather than a behavior-preserving optimization of a live path; exclude it from the optimization count. See [dry-run semantics](SCHEMA_MIGRATION_DRY_RUN.md), [saved sample](BENCHMARK.md#schema-migration-dry-run), and [source row](ENGINE_IDEAS.md#L184). |

| `TT-045` tuple-level compression | Product `CH-U17` is an adaptive `IN`-set representation, a specialized membership layout rather than opaque tuple payload compression; no exact Product Idea row was found. | Backlog `TR-44` and `TR-51` apply thresholded gzip to Compact peer payloads with protocol negotiation; this is a transport contract, not a tuple-storage codec. | Round 2 `C246` is the same TTL recompression helper family; `C247` is distinct numeric delta/Gorilla compression. Both are opt-in and have no in-repo data-path consumer. | No exact Redpanda per-tuple codec or FTS tuple-compression row was found. FTS-017 covers segment-writer copies/flushes, but Hatrie has no FTS segment writer. | Owner is opt-in `hatDataStructure.TupleCompressor`, which emits self-describing `HTC1` frames with adaptive ZSTD, raw fallback, bounded decode, CRC32, and reusable scratch. Persistence and peer-wire defaults do not use it. A non-test search found no in-repo storage or transport consumer; `RecompressIfDue` is only an exported helper. Tests cover round trip and fallback, frame validation/limits, concurrent reuse, raw mode, entropy admission, and scratch reuse. The saved 96 KiB repeated-input median is 21,259 ns/op, 276 B/op, one allocation, and a 98 B frame versus raw copy at 12,854 ns/op; decompression is 43,610 ns/op (3.39x raw-copy CPU). Random fallback is 14,006 ns/op (1.09x raw copy) and adds a 20 B frame header. The scratch-buffer follow-up improved repeated compression from 31,038 ns/op, about 98.6 KiB/op, and two allocations to 21,259 ns/op, 276 B/op, and one allocation without changing the frame contract. This is a measured internal allocation-path gain in the optional API, not an existing application-path gain. The C246 rewrite helper (18,961 ns/op) is within noise of manual decode/re-encode (19,984 ns/op), with about 32.9 KiB and two allocations in both; it does not measure durable storage savings. CP1694's pre-application C246 rejection for a missing TT-045 prerequisite was superseded: TT-045 and the exact C246 commit `576430e` are now on primary. It was not a performance failure; do not replay it unchanged. No storage-owner workload currently consumes this API, so do not claim a general runtime speedup or count compression as an existing-path optimization. Revisit only with a named storage caller and matched end-to-end size, CPU, and correctness evidence. See [TT-045 API](TT045_TUPLE_COMPRESSION.md), [saved measurements](BENCHMARK.md#tt-045-tuple-level-compression), [C246 policy](C246_TTL_RECOMPRESSION.md), and the [prior C246 disposition](GOAL_PROGRESS.md). |

| `TT-046` per-structure memory accounting | Product `T-U44` reports process-wide allocator metrics and `CH-U26` aggregates caller-supplied operator memory observations; neither reports HAT-trie structure backing pools. | Backlog `TR-15` exposes persistent-store filter/read-amplification counters; `TR-17` reduces tuple allocations through a single-source row fast path. The latter changes allocation work rather than accounting. | Round 2 `M243` splits typed-table arrangement estimates by key/value/trace, while `C231` enforces per-workload admission budgets; neither reports these trie backing families. | Redpanda `RPD-016` proposes allocator size classes, which alter reuse policy rather than account memory; `RPD-025` is a generic bandwidth-profiling lens. FTS-038 targets nested aggregation parent-bucket accounting, for which Hatrie has no matching loop. No exact Redpanda or FTS owner was found. | `HatTrie.MemoryAccounting()` reports native bytes and 26 named backing rows. In-repository callers are the explicit `GET /api/memory/structures` endpoint and `MonitoringHandler.prometheusMetrics()`; cache reads, writes, and compaction do not call the report. Tests cover total consistency, local-partition aggregation, HTTP output, Prometheus fields, and OpenAPI. On the same 256-string fixture, the existing direct backing-total path measured 20.55 ns/op, 0 B, 0 alloc before the feature and 20.46 ns/op, 0 B, 0 alloc in the final implementation. The detailed on-demand report measured 5,302 ns/op, 640 B, 1 allocation. An intermediate attempt to reuse detailed row calculation in the old helper measured 26.30 ns/op versus 20.55 ns/op (+28%) and was removed; do not retry unchanged. This is a diagnostic/monitoring feature rather than an optimization of an existing cache path, so exclude it from the eligible optimization count. Reconsider report construction only if metrics-scrape profiling shows its 5.3 us and 640 B are material. See [TT-046 API](TT046_MEMORY_ACCOUNTING.md), [saved measurements and rejected attempt](BENCHMARK.md#tt-046-per-structure-memory-accounting), and [source row](ENGINE_IDEAS.md#L186). |

| `TT-047` deadline-aware expiration cleaner | Product `T-U18` provides a separate volatile cache with lazy TTL expiry; `CH-U29` plans TTL tier movement, not key cleanup scheduling. | Backlog `CH-15` plans age-based movement between storage tiers; it does not schedule key expiry. | Round 2 `C245` reads deletion masks for vertical TTL deletion and `C246` triggers payload recompression; neither schedules HAT-trie key expirations. `C215` expires external-dictionary refresh state, another owner. | No exact Redpanda expiry scheduler or FTS timing-wheel owner was found. | The existing opt-in `HatTrie.StartExpirationCleaner` keeps the indexed min-heap, sleeps until its earliest deadline, and wakes for a newly earlier deadline across root/local partitions. A non-test source search found only the API declarations and no in-repository caller. Tests cover an existing deadline, earlier-deadline wakeup, partition wakeup, cancellation, stop, destroy, and invalid intervals. The saved five-sample benchmark is not a timing-wheel comparison: TTL updates without the cleaner are 129.4 ns/op before and 123.8 after (within variance); with it, 118.0 becomes 135.5 ns/op (1.15x slower); with two partitions, 148.3 becomes 159.9 ns/op (1.08x slower), all at 0 B/op and 0 allocs/op. A separate global-registry prototype reached about 800 ns/op, roughly 6.8x the active-TTL baseline, and was replaced by per-trie wake signals; do not retry it unchanged. No mass-expiration/churn workload establishes that a hierarchical wheel beats the bounded indexed heap or justifies deadline-resolution and recovery tradeoffs. CP3284 already screened this candidate; this row fills the missing cross-catalog mapping. The wheel remains unqualified and excluded from eligible optimizations until a representative workload demonstrates an end-to-end gain with unchanged expiration semantics. See [saved cleaner screen](GOAL_PROGRESS.md), [tests](hat/hatCache/expiration_deadline_cleaner_test.go), and [benchmark](BENCHMARK.md#tt-047-deadline-aware-expiration-cleaner). |

| `TT-049` pessimistic SQL row locks | No exact Product Idea row was found. | Backlog `TR-37` is the direct wait-for-graph extension to the same `SQLRowLockManager`; it adds opt-in deadlock detection, not a separate lock manager. | No exact Round 2 row was found. `T210` conflict hooks have different serialization and policy semantics. | Redpanda `RPD-020` is a broad thread-per-core/shared-lock architecture idea, not per-row transaction leases; no exact Redpanda or FTS row-lock owner was found. | `hatSql.SQLRowLockManager` is an importable bounded process-local lease primitive; it is not wired to SQL grammar or transaction lifecycle and has no in-repository non-test caller outside its own implementation. Focused tests cover same-key serialization, try-acquire/capacity, cancellation cleanup, invalid inputs, public importability, and TR-37 deadlock behavior. The saved TT-049 benchmark is 237.9 ns/op, 176 B/op, 3 allocs for acquire/release; one uncontended `sync.Mutex` is 4.49 ns/op, 0 B, 0 alloc and is not feature-equivalent. TR-037's later opt-in owner-aware wait-graph path is 504.5 ns/op, 448 B/op, 5 allocs versus the default lease path at 345.6 ns/op, 224 B/op, 3 allocs (1.46x, +224 B, +2 allocations); its contended `TryAcquireOwned` refusal is a distinct 24.12 ns/op zero-allocation operation. These measurements are primitive/safety costs, not SQL-path speedups. No TT-049-specific failed implementation attempt was found. This opt-in concurrency primitive adds behavior when called and has no current SQL workload to optimize; exclude it from the eligible behavior-preserving optimization count. See [row-lock API](hat/hatSql/tt049_row_locks.go), [TR-037 policy](TR037_DEADLOCK_DETECTION.md), [saved measurements](BENCHMARK.md#tt-049-sql-row-lock-leases), and [TR-037 benchmark](BENCHMARK.md#tr-037-deadlock-detection). |

## Materialize cross-catalog links — first pass

The first-pass table maps 38 of the 50 Materialize entries in Product Idea Gaps
to related Engine Ideas, Backlog, and Round 2 IDs. The following table covers the
other 12. Use each source row's stated owner and evidence links where present;
an ID match does not transfer a checked status or imply that linked ideas have
identical scope.

| Product Idea Gaps row | Related Engine Ideas rows | Related Backlog rows | Related Round 2 rows | Crosswalk note |
| --- | --- | --- | --- | --- |
| `M-U01`, `M-U22`, `M-U42` | `MZ-013` | `MZ-19` | `M228` | Connector checkpoints, pause/resume, and retry state share a recovery family. Lifecycle snapshots (`M-U01`), a fenced retry journal (`M-U22`), opaque pause/resume offsets (`M-U42`), and exactly-once source restart (`M228`) have different state and replay contracts. Current primary also has MZ-016's opt-in Kafka-table checkpoint path, which couples rows, offsets, and replay markers; the command-journal M228 proposal adds a separate API and journal format rather than a current-path optimization. |
| `M-U03`, `M-U04`, `M-U05`, `M-U09`, `M-U17`, `M-U50` | `MZ-001`–`MZ-003`, `MZ-049` | `MZ-01`, `MZ-10`, `MZ-16`, `MZ-26` | `M202`, `M227` | Snapshot paging, multi-source cutover, arrangement recovery, durable frontiers, backfill handoff, and backup share snapshot/recovery machinery. They remain distinct at their source barriers, offset coupling, recovery order, and publication boundary; `MZ-049` is an exactly-once exported snapshot, while `M-U50` also specifies restore ordering and journal-gap checks. |
| `M-U19` | `MZ-013` | `MZ-17` | `M227` | Grouping relation updates under one source transaction is a direct family overlap with source transaction envelopes. `M227` couples snapshot offsets to the first live frontier, a related but different cutover boundary. |
| `M-U02`, `M-U40` | `MZ-016` | `MZ-14`, `MZ-15`, `MZ-49` | `M229` | Schema compatibility and registry admission overlap directly. Avro/Protobuf adapters and drift quarantine add format-specific decoding and failure policy; they are not duplicates of the compatibility plan or registry. Primary `hatSchema` already has rolling compatibility checks and a bounded source registry, while `SpaceChangefeed` remains exact-version. The M229 typed-changefeed branch adds a distinct subscriber contract and does not revalidate active typed subscribers on later evolution. |
| `M-U27`, `M-U34`, `M-U47` | `MZ-010` | `MZ-24`–`MZ-26` | `M201`–`M205`, `M247`, `M249` | Logical publication, acknowledged cancellation/resume, point-read/subscription fencing, and progress-only frames cover replay, consumer state, and metadata delivery. `M201`/`M202` overlap progress and durable resume; snapshot-free starts, bounded tails, and deterministic ordering remain separate subscription semantics. M247 adds opt-in expired-frontier validation after structural resume checks; focused tests cover ordinary/differential resume, nil validators, wrapped errors, and validation order. Its saved five-sample branch comparison is 1,195 vs. 1,179 ns/op with the same 1,040 B and 8 allocations; no non-test validator caller was found. M249 adds `CommandJournal.WithReadFence`, an additive consistency API with no non-test caller; its saved point-read handoff comparison is 67.59 vs. 65.47 ns/op with 0 B/op and 0 allocations on both paths, showing coordination overhead rather than a current-path gain. M247 and M249 are contract/capability additions, not behavior-preserving optimizations. See [M247](M247_RESUME_EXPIRED_FRONTIER.md) and [benchmark](BENCHMARK.md#m247-resume-errors-for-expired-frontiers), plus [M249](M249_READ_FENCE.md#compatibility-and-cost). |
| `M-U18`, `M-U43` | `MZ-011`, `MZ-012`, `TT-037` | `MZ-20`–`MZ-23`, `TR-48` | `M231`–`M234`, `T242` | Exactly-once sink checkpoints and upstream backpressure share sink lifecycle. Backlog MZ-20 is the exact owner for opt-in `SQLSinkTwoPhaseCoordinator`: a prepare/publish/durable-commit state machine with bounded partition fencing; no non-test in-repository caller was found. Its saved five-sample synthetic comparison excludes checkpoint I/O and sink work and costs 2,801 vs. 1,529 ns/op (1.83x), 729 vs. 482 B/op (1.51x), and 15 vs. 9 allocs (+6), so it is optional safety overhead rather than a current-path optimization. Backlog MZ-21 adds the opt-in `DeriveSQLSinkIdempotencyKey` helper: a versioned hash over sink, sorted progress frontiers, and exact batch bytes, excluding retry-specific transaction IDs; no non-test caller was found. It supplies a deterministic key for the explicit-key ledger from Product M-U18 and is separate from MZ-20's two-phase state machine. The saved five-sample derived-key implementation improved from 703.5 to 260.8 ns/op (2.70x), 464 to 64 B/op, and 14 to 1 allocation; the supplied-key lower bound is 0.462 ns/op with zero bytes/allocations, so derivation remains about 565x that lower bound and does not establish a current-path gain. Backlog MZ-22's adaptive sink-batch/deadline candidate was rejected and removed: on the same 100-record replay, adaptive batching measured 131,296 vs. 127,161 ns/op (1.032x slower), 122,580 vs. 114,171 B/op (1.074x more transient heap), and 540 vs. 544 allocations, while reducing writes from 7 to 4. Retained capacity and policy work outweighed the write/allocation reduction; keep this exact rollback closed and do not retry unchanged. Backlog MZ-23 adds opt-in `SQLSinkDeliveryAudit`: a bounded, payload-free ring for committed, failed, duplicate, and conflict outcomes with acknowledged source frontiers; no non-test caller supplies `SQLSinkCommitCoordinatorOptions.Audit`. Saved five-sample medians are 919 ns/op for the clean baseline, 965.5 ns/op with auditing disabled (1.05x, within run variance), and 1,179 ns/op, 485 B/op, 7 allocations for the audited path (1.28x, +58 B and +2 allocations); serializing 64 events costs 20.966 us, 30,592 B, and 195 allocations. This is an optional diagnostic capability and cost, not an existing-path optimization. Product M-U25 stores SQL query history, Engine TT-037 redacts audit metadata, Backlog TR-48 samples/exports generic audit events, and Round 2 T242 covers general append-only audit logging; these are adjacent, distinct owners. T242's exact context-hook SHA remains deferred and closed to unchanged retries. The older MZ023 cluster-placement checkpoint is a numeric collision, not sink-audit history; no MZ-23-specific sink-audit failure or rollback was found. FTS-036 is accumulator-lane aggregation, not sink delivery auditing; no exact FTS/Tantivy or Redpanda owner was found. Product M-U18 remains the bounded SQL commit-identity/frontier ledger; Engine MZ-011 is the connector/runner API and MZ-012 atomically binds output with its journal watermark in a sink-owned transaction. M-U43 is backpressure rather than transaction durability or batch scheduling. Engine MZ-020 is the unrelated resizable-scheduler numeric collision, MZ-021 is replica hot handoff, and MZ-022 is index-readiness gating. Round 2 M231 proposes per-record upsert identities, M232 caller-persisted exact progress-message checkpoints, M233 idempotency-dependent retries, and M234 a bounded pending-output queue; their stale-restore, replay-validation, retry, and queue-cost findings remain separate from MZ-20–MZ-22. Round 2 C201 is an adjacent adaptive async-insert timeout with its own 2.8–3.0x end-to-end regression, not the same sink workload or rollback; keep its no-retry history separate. FTS-017 segment-writer copies/flushes and FTS-029 bulk ingestion are adjacent, but Hatrie has no matching FTS segment writer or caller-level batch owner. Redpanda RPD-001 overlaps existing caller-owned `AsyncInsertBuffer`/`AsyncBatcher` size-or-age batching, but does not establish an adaptive sink-deadline gain; no exact FTS sink-token or Redpanda adaptive sink-flush owner was found. RPD-006 concerns remote-object publication/retirement, and RPD-022 changes acknowledgement-before-durability semantics. No MZ-20- or MZ-21-specific rejected/rolled-back attempt was found; MZ-21's first-to-optimized measurement is an implementation improvement, not a failed candidate. See the [MZ-20 measurements](BENCHMARK.md#mz-020-two-phase-sink-progress-checkpoints), [MZ-21 measurements](BENCHMARK.md#mz-021-sink-idempotency-tokens), [MZ-22 rejection](BENCHMARK.md#mz-022-adaptive-sink-batching-evaluation), [MZ-23 audit](MZ023_SINK_DELIVERY_AUDIT.md), [MZ-23 measurements](BENCHMARK.md#mz-23-sink-delivery-audit), [FTS/Tantivy rows](FTS_PRODUCT_IDEAS.md), and [Redpanda rows](REDPANDA_IDEAS.md). |
| `M-U11`, `M-U12`, `M-U45` | `MZ-024`, `MZ-025`, `MZ-045` | `MZ-32`, `MZ-33` | `C213`, `M214`, `M238` | Engine MZ-045 has one measured, behavior-preserving current-path optimization: its EXPLAIN recursion computes `SQLArrangementWorkload` once per query and reuses it for scan/join advice without changing plan shape. Five samples on a three-join plan improve 12,109 to 6,476 ns/op (1.87x), 6,864 to 4,920 B/op, and 122 to 62 allocs; count this once as already on primary via `06a065cc4`. CP1783's missing-base deferral is superseded, not a pending branch. The canonical `SQLCompiledQueryCache` and versioned `SQLArrangementPlanCache` are separate opt-in APIs; no non-test in-repository setup was found. The latest clean metadata-cache comparison in `BENCHMARK.md` is 4,697 vs. 4,261 ns/op (1.10x); M214's two-plan cross-query benchmark is a separate workload (1.55x), also opt-in. Round 2 C213 is the bounded compiled-handle cache; M214 extends arrangement metadata reuse. M-U11/M-U12/M-U45 and MZ-024/MZ-025/MZ-32/MZ-33 cover advice, explain annotations, arrangement sharing/scoring, and index selection with distinct owners; M238 adds explain metadata. ClickHouse CH-U41 persists versioned prepared templates; Redpanda RPD-007 caches segment metadata, not SQL plans. No exact FTS or Tarantool plan-cache row was found (FTS-002 orders posting intersections by estimated cost; TT-050 supplies planner statistics). Exact branch commit `4ccbc7121c66a2977155c0b2ac55c34e7170ebbe` was deferred before tests because its base was absent; its branch-only 642.5-to-197.3 ns/op hit result does not establish a current-path gain. Do not retry that SHA unchanged; revisit only with an in-repo caller and matched end-to-end workload. Automatic physical planner rewrites remain open. See [MZ-045](MZ045_ARRANGEMENT_PLAN_CACHE.md), [M214](M214_ARRANGEMENT_REUSE.md), [C213](C213_COMPILED_PLAN_CACHE.md), and [benchmark history](BENCHMARK.md#mz-045-arrangement-plan-cache). |
| `M-U13` | `MZ-024`, `MZ-044` | `MZ-32` | `C211`, `M238`, `C237` | Engine MZ-044 adds opt-in `EXPLAIN COST` CPU/memory heuristics over M-U13's cardinality estimates. Its recorded four-row fixture costs 11,226 vs. 10,090 ns/op (+11%), +978 B and +8 allocations; ordinary `EXPLAIN` retains its allocation profile and query execution is unchanged. This is a diagnostic/API capability, not a performance optimization. M-U12 arrangement annotations, MZ-024 and Backlog MZ-32 arrangement scoring, and M238 filter-pushdown/arrangement metadata are related planner output with distinct semantics. Round 2 C237 is the closest ClickHouse explain-cost analog, limited to projection/I/O estimates; C211 reorders execution joins. Tarantool TT-050 supplies planning statistics, while FTS-002 uses estimated posting cost to order execution intersections. No exact Redpanda cost-explain owner was found. Backlog MZ-44 is session snapshot tokens (numeric collision); Engine CH-045 is nested-map subcolumn pruning. CH-G45's `EXPLAIN ESTIMATE` alias was deferred at CP1788 as additive syntax without an existing-path gain; do not retry that alias unchanged. No MZ-044-specific failed performance attempt was found in the checked benchmark/progress history. Preserve unknown M-U13 estimates. See [MZ-044](MZ044_COSTED_EXPLAIN.md), [benchmark](BENCHMARK.md#mz-044-costed-sql-explain), and [C237](C237_PROJECTION_EXPLAIN.md). |
| `M-U35`, `M-U36` | `MZ-003`, `MZ-017`, `MZ-022` | `MZ-01`, `MZ-34` | `M223`, `M224`, `M237` | Snapshot readiness, arrangement hydration progress, parallel hydration, index readiness, and lazy hydration share readiness state. Wait/admission APIs, worker scheduling, durable progress, and first-reader triggering have different owners and cancellation rules. M223 is screened but remains open: current `MaterializedViewStatus` has no hydration-state field; M-U36's ready/stale/failed states belong to typed-table join arrangements, not materialized views. The branch's new serialized status field changes the existing status shape, while its initialization benchmark overlaps control timing and adds one allocation/16 B; see the [M223 benchmark screen](BENCHMARK.md#m223-materialized-view-hydration-screen). M224 is also screened but remains open: it depends on M223 and adds a serialized progress value. Its branch benchmark changes resolver row ownership and omits the legacy source-row copy; M-U36 arrangement progress does not establish an equivalent materialized-view API or a comparable speedup. M237 has no current materialized-view caller and depends on absent M235/M236 graph APIs; its lazy callback samples compare different work counts, and an in-flight invalidation can leave `Ensure` successful while the entry is still not ready. See the [M224 benchmark screen](BENCHMARK.md#m224-materialized-hydration-progress-screen) and [M237 screen](BENCHMARK.md#m237-lazy-hydration-new-first-reader-contract-and-non-equivalent-samples). |
| `M-U14`, `M-U16` | `MZ-042`, `MZ-043` | `MZ-42`, `MZ-46` | `M235`, `M236` | Object dependency catalogs describe graph state; invalidation and selective refresh act on it. Primary already has a dependency index and selective `MaterializedViews.RefreshChanged` path with session/scheduler callers. M235's parameterized-view reverse index remains test-only; M236's generic callback registry depends on a different, absent `SQLDependencyGraph`, has no current caller, and permits partial completion on callback failure. Transactional view DDL and schema barriers add atomic mutation semantics, so catalog visibility, refresh planning, and DDL commit remain separate capabilities. See the [M236 current-path and candidate screen](BENCHMARK.md#m236-on-demand-refresh-current-path-already-selects-changed-views). |
| `M-U26`, `M-U37` | `MZ-027` | `MZ-04`, `MZ-27`, `MZ-43` | `M242`–`M245` | These read-only observability families overlap without being duplicates. `mu026_unified_metrics.go` owns the generic catalog; `m242_operator_metrics.go` and `m245_progress_metrics.go` add typed multi-value updates, while M243/M244 report arrangement memory and sequence debt. M242/M245 tests cover bounds, lifecycle, and concurrent readers/writers; the M243/M244 guides record breakdown, compaction, lease, and released-lease coverage. A live-tree non-test Go search found no call sites for `UpdateMetric`, `ObserveOperator`, or `ObserveProgress`: their speedups are method-level only, not current SQL-path gains. M242 reports 137.0 vs 255.2 ns/op for one typed update vs three generic calls; M245 reports 228.6 vs 602.4 ns/op vs six generic calls, with 0 B/op and 0 allocs/op on both paths. M243's existing `Stats()` path is 0.99x CPU within noise with identical 56 B/op and 3 allocs/op; its payload-scanning prototype was 3.17x slower and was discarded—do not retry it unchanged. M244's existing stats path was 1.03x in one run; its new `CompactionStats()` call is 4.97 ns/op, 0 B/op, and 0 allocs/op but has no equivalent prior path. None demonstrates a production query optimization, so exclude these diagnostic APIs from the optimization tally. See [M242](M242_OPERATOR_METRICS.md), [M243](M243_ARRANGEMENT_MEMORY.md), [M244](M244_COMPACTION_DEBT_METRICS.md), [M245](M245_DATAFLOW_PROGRESS_METRICS.md), [M242 benchmark](BENCHMARK.md#m242-per-operator-metrics), [M243 benchmark](BENCHMARK.md#m243-arrangement-memory-metrics), [M244 benchmark](BENCHMARK.md#m244-compaction-debt-metrics), and [M245 benchmark](BENCHMARK.md#m245-dataflow-progress-metrics). |
| `M-U08`, `M-U10`, `M-U33` | `MZ-004`, `MZ-005` | `MZ-02`–`MZ-04`, `MZ-27` | `M210`–`M212`, `M246` | Temporal join compaction, adaptive recommendations, as-of leases, read holds, and logical compaction share safe-frontier constraints. Recommendation policy, lease lifetime, compaction admission, and since/upper-frontier visibility remain distinct. M246 directly overlaps M-U33 through opt-in `FrontierRetentionRegistry` age/byte policies. Focused tests cover bound rejection, policy clearing, and per-frontier state. No non-test constructor caller for the registry or its scheduler was found. The saved M246 comparison reports default acquire/release at 417 vs. 412 ns/op with the same 424 B and 3 allocations; the 213 ns configured path retains the lease map and is not an equivalent comparison. This optional policy is a feature, not a current-path optimization. See [M246](M246_HISTORY_RETENTION_POLICY.md) and [benchmark](BENCHMARK.md#m246-per-frontier-history-retention-policy). |
| `M-U23`, `M-U24` | `MZ-019` | `MZ-34` | `M221`; `C233` (adjacent) | M221 is already implemented by the opt-in `SQLClusterAdmission`: named clusters have separate serving/maintenance ledgers and CPU, memory, running, and queue budgets. The new named-cluster regression test confirms a full `analytics` budget does not block `dashboard` under its own limits. This is an existing admission feature, not a behavior-preserving hot-path optimization. The existing [M-U23 benchmark](BENCHMARK.md#m-u23-cluster-query-admission) records 144.0 ns/op, 80 B/op, and one allocation for the opt-in wrapper versus a 1.183 ns/op direct callback control; this is admission overhead, not a speedup claim. C233's opt-in `MaxCPUTime` cooperatively checks one query against a caller-supplied monotonic CPU clock; M-U23 reserves cluster serving/maintenance CPU pools, while M-U24 adds workload classes and priorities. These have distinct resource scopes and owners. C233's disabled checkpoint median (4.879 ns/op) overlaps origin (4.988 ns/op); the enabled check median is 6.753 ns/op with zero allocations, an optional budget cost rather than query acceleration. The earlier thread-local accounting attempt remains deferred because worker migration can misattribute CPU time, and no in-repo non-test caller uses this API. Build scheduling is not query admission; legacy FIFO defaults, priority fairness, and independent resource pools retain separate gates. See [C233](C233_CPU_TIME_BUDGET.md), [C233 benchmark](BENCHMARK.md#c233-cpu-time-budget), and [CPU-attribution deferral](GOAL_PROGRESS.md#checkpoint-cp1896--2026-11-17). |
| `M-U30` | `MZ-037` | `MZ-31` | `M216` | The weighted incremental Top-K operator is the shared implementation family. Its planner/arrangement wiring remains open and is not implied by the operator or the checked catalog rows. |
| `M-U06`, `M-U07`, `M-U28`, `M-U29`, `M-U31` | `MZ-034`–`MZ-036`, `MZ-039`, `MZ-040` | `MZ-28`, `MZ-29`, `MZ-40`, `MZ-41` | `M215` | Differential windows, late-data policy, monotonicity proofs, recursive maintenance, and retractable aggregates share signed-update and incremental-maintenance concepts. `M215` links only the join-maintenance portion; temporal joins, generic negative diffs, recursive fixpoints, and delta joins remain distinct operator semantics. |

Round 2 `M222`–`M237` remain source rows; `M225` is implemented, while 15 rows
remain unchecked after individual screening. CP3638 reconciled their status
notes and the remaining unchecked rows now carry explicit dispositions.
Related Product Idea Gaps or Engine Ideas entries do not close those independent
contracts. This crosswalk is not a count of eligible optimizations: the global
owner, caller, test, matched-benchmark, and failure reconciliation remains
incomplete, so the unique eligible count is still unknown.

Round 2 M222 is screened but remains unchecked: current-primary
`ReplicaHotHandoff` installs and catches up one replacement replica; it does
not fan out active maintained-view refreshes to multiple compute workers. The
separate source-branch implementation adds that opt-in availability behavior,
with branch-reported 1.97x refresh CPU and 2.00x bytes/allocations on its
256-row workload. It is an HA feature with a measured compute cost, not a
behavior-preserving optimization candidate; see the [M222 benchmark screen](BENCHMARK.md#m222-replicated-compute-workers-screen).

### Engine owner detail: MZ-036 recursive fixpoint scheduler

Product Idea Gaps `M-U29` is the direct general recursive-dataflow match. Backlog `MZ-41` covers mutable recursive-reachability retractions, a related operator rather than a generic scheduler. Round 2 `M215` covers stateful incremental joins, not fixpoint execution. No exact FTS or Redpanda owner was found; `RPD-019` concerns partition-work skew, not recursive semantics.

Current primary implements opt-in `hatPipeline.RunFixpoint` as a serial bounded FIFO worklist with duplicate pending-key coalescing, cancellation, and `MaxSteps`/`MaxPending` limits. The non-test Go search found only its definition; call sites appear only in tests and benchmarks, so no in-repository production consumer exists. Focused tests cover deterministic work order, coalescing, explicit limits, cancellation, callback errors, and bounded termination. Five 200 ms samples on a 2,048-node reverse chain report full-scan at 3,506,413 ns/op, 2,048 B/op, 1 allocation and the scheduler at 73,230 ns/op, 392 B/op, 6 allocations (47.89x for this sparse-frontier algorithm). This is an opt-in algorithm comparison without a current caller, not a behavior-preserving optimization to an existing path; exclude it from the eligible optimization count.

Do not conflate this API with M064's earlier SQL-wide fixpoint experiment: that candidate was rolled back after measuring 1.05x slower execution, 1.27x bytes, and 1.12x allocations on its graph workload. The exact standalone branch SHA `f7ec598cd906a2bc3792c15d9904ca1565fa391a` was separately deferred at CP2199 before candidate tests; do not retry that proposal unchanged. See [MZ-036 scheduler contract and measurements](MZ036_FIXPOINT_SCHEDULER.md), [benchmark history](BENCHMARK.md#mz-036-bounded-fixpoint-scheduler), [M064 rollback](BENCHMARK.md#m064-recursive-fixpoint-evaluation-rejected), and [CP2199](GOAL_PROGRESS.md#active-review-cp2199--defer-mz036-standalone-fixpoint-api--2026-11-18).

### Engine owner detail: MZ-037 incremental Top-K selection scratch

Product Idea Gaps `M-U30`, Backlog `MZ-31`, and Round 2 `M216` directly describe the same bounded incremental Top-K maintenance family. FTS-001's WAND work is adjacent ranked retrieval: it prunes static postings for search scores rather than maintaining signed row retractions. No Redpanda row for this query-ranking operator was found.

Current primary contains the exact scratch-reuse commit `e73092b89fad63008f7f7afd863296d90ec5f83c` in `hat/hatSql/c213_incremental_top_k.go`. `Apply` reuses two private selection buffers, and the buffers retain at most 4,096 entries each; transition rows and rank changes remain detached from the scratch. Focused tests cover signed updates, atomic errors, randomized rebuild parity, returned-result ownership, and the retention bound. A non-test Go search found no in-repository caller of `NewIncrementalTopK`, so the API is opt-in and is not wired into the default SQL planner or arrangement path.

The same-path five-sample before/after measurement reports 2,575 to 2,033 ns/op (1.27x faster), 1,222 to 579 transient B/op (2.11x lower), and 7 to 5 allocations (1.40x fewer). The bounded scratch retains up to about 128 KiB on a 64-bit process. This is an implemented API-level optimization; it does not establish a gain on a current SQL query path. Historical CP1833/CP2118 deferrals recorded that this API was absent before it landed; they are superseded by its presence on primary. Do not replay the same SHA or count it as an open merge candidate. See [implementation and contracts](MZ037_INCREMENTAL_TOP_K.md), [scratch retention and matched results](MZ037_TOPK_SCRATCH_REUSE.md), [benchmark history](BENCHMARK.md#mz-037-incremental-top-k-selection-scratch), and [historical deferrals](GOAL_PROGRESS.md#checkpoint-cp1833--smallest-refs-retired-mz037-held-for-missing-primary-path).

### Engine owner detail: MZ-038 incremental order arrangement

No exact Product Idea Gaps row was found: `M-U11` is reuse advice, `M-U12` is arrangement metadata in `EXPLAIN`, and `M-U36` is hydration progress. Round 2 `M214` is cross-plan metadata reuse (adjacent); `C212` is a numeric collision for precomputed join-probe keys. Backlog `MZ-38` is dynamic dataflow worker scaling, not this sorted-order owner. FTS-022's source-order constraint applies to text-document rows, not typed-table SQL order. Redpanda `RPD-005` partially overlaps the in-memory sorted range index, but durable partition-local runs remain part of the parked RPD-004 storage lifecycle.

Current primary has two distinct MZ-038 implementations. The opt-in `TypedTableColumnarCacheOptions.SortedOrderCache` builds a bounded four-byte-per-row ordinal projection after eight compatible order requests; `hatSql/query.go` consumes it in the SQL `ORDER BY ... LIMIT` path, while disabled, cold, unsupported, or over-budget cases retain the existing top-N fallback. Focused tests cover admission, stable ties, composite and mixed-direction order, write invalidation, and byte limits. The saved 20,000-row/50-row-page benchmark reports 66.3x faster single-field execution with 7.9x fewer transient bytes and 144.5x fewer allocations; the composite sample reports 164.0x faster with 44.9x fewer bytes and 478.5x fewer allocations. The vectors retain 80,000 bytes for one 20,000-row order and are charged to `MaxBytes`; measurements are synthetic and the option is off by default. This is an implemented behavior-preserving SQL-path optimization, not an unimplemented candidate. See [sorted-order cache notes](C212_TYPED_TABLE_ORDER_CACHE.md) and [benchmark history](BENCHMARK.md#mz-038-typed-table-sorted-ordinal-projection).

The separate `TypedTableSortedArrangement.RowsRange` and stable cursor APIs have no in-repository non-test constructor caller. Their 325x full-snapshot-filter and 1.22x repeated-page comparisons are API-level measurements, not gains on the SQL path or durable object placement. Both registered page-local packed-copy schedules closed before candidate timing: the original controls spread by 13.64%, 16.01%, 14.81%, and 13.21%; the separately preregistered 1,024-row target spread by 8.71%, with seven of eight retained controls above 5%. The order-preserving `applyBulk` rebuild-skip proposal also closed before candidate timing: both its direct controls and its paired A/A were unstable. Do not repeat those recorded schedules unchanged; neither closure is a measured production regression. See [range API notes](MZ038_SORTED_ARRANGEMENT_RANGE.md), [range benchmarks](BENCHMARK.md#mz-038-sorted-arrangement-range-reads), [original packed-page closure](BENCHMARK.md#defer-mz038-packed-page-snapshot-001), [large-page closure](BENCHMARK.md#defer-mz038-packed-page-snapshot-large-001), and [bulk-update closure](BENCHMARK.md#defer-sql-sorted-arrangement-order-preserving-bulk-update-paired-001).

### Engine owner detail: MZ-039 incremental distinct

Primary contains `hatSql.IncrementalDistinct`, which retains signed multiplicities and cloned row payloads and emits only set-entry/set-exit transitions. Focused tests cover cross-batch state, atomic rejection, row ownership, overflow, and randomized reference parity. A non-test search found no in-repository caller of `NewIncrementalDistinct`; it is an importable API without automatic SQL planner wiring. Its saved 10,000-key benchmark reports 5.98x lower CPU than scanning and materializing the full distinct relation for each update, but transient bytes rise from 343 to 722 B/op and allocations from two to five. This API-level result does not measure an existing SQL path or establish a behavior-preserving production optimization. See [operator contract](MZ039_INCREMENTAL_DISTINCT.md) and [benchmark history](BENCHMARK.md#mz-039-incremental-distinct).

No exact source-row match was found across the catalogs. ClickHouse CH-U04 spills external-source `DISTINCT` work, a different I/O path; CH-U42 changes to approximate distinct semantics. Materialize M-U31 covers retractable aggregates, while M-U06/M-U07/M-U28/M-U29 share differential-update context but own windows, late-data policy, monotonicity, and recursion. Round 2 C223 is mergeable approximate aggregate state and M215 is join-only. Backlog MZ-39 is an operator fuel/yield budget, a numeric collision. FTS-031 deduplicates repeated query-AST clauses, not result rows; Redpanda RPD-029 coalesces identical in-flight reads, not relational membership.

Historical exact branch SHA `87be0aff4ab22579dab07d5b859e66b4e9026a5e` was deferred when the operator was absent from primary; its branch result was unverified and did not establish a performance regression. The current API now exists, but the SHA remains closed and has no caller to wire. Later grouped COUNT(DISTINCT) SHAs `69d6715190fcdfb5c455469b26fc80bcd13ab513` and `b3cf4daad3cab64f42cead66dc17cf10fcab93d2` add a separate API or SQL semantics and compare small deltas with full rebuilds; SHA `82fa1314a424e2966f2c7c51669420ac16c98d80` duplicates the existing API with another unmatched warm-delta/full-rebuild ratio. Do not retry these SHAs or use their ratios as current-path evidence. Their dispositions remain in [the historical goal log](GOAL_PROGRESS.md).

### Engine owner detail: MZ-040 incremental percentile

Primary contains the exact weighted `hatSql.IncrementalPercentile` treap with nearest-rank reads and signed updates. Focused tests cover weighted rank, SQL tie order, cloned-row ownership, replacement multiplicity, atomic failure, and randomized reference parity. A non-test search found no `NewIncrementalPercentile` caller; the API is not wired into the existing SQL `APPROX_PERCENTILE` dispatcher. Two measured fast paths preserve the importable API: delete-plus-insert replacement improved from 874.9 to 639.3 ns/op (1.37x, 1.33x fewer transient bytes, two fewer allocations), and a single existing-key update improved from 474.4 to 333.2 ns/op (1.42x, 1.19x fewer bytes, one fewer allocation). The full-sort control is reported in the benchmark record and remains within normal variance. The operator retains one treap node and cloned row payload per active key; its final sample uses about 6.5x the transient bytes of one-shot sorting, so this is a repeated-update API optimization, not an automatic SQL-path gain. See [operator guide](MZ040_INCREMENTAL_PERCENTILE.md), [replacement benchmark](BENCHMARK.md#mz-040-incremental-percentile), and [single-update fast path](BENCHMARK.md#mz-040-single-update-fast-path).

Cross-catalog links are adjacent, not interchangeable: CH-039 and Product Idea CH-U43 plus Backlog CH-40 and Round 2 C223 cover approximate/mergeable quantile sketches, not this exact weighted nearest-rank state. Materialize M-U31 offers generic retractable aggregate capabilities without this order-statistics contract; Backlog MZ-40 is a numeric collision for recursive convergence diagnostics. FTS-018's `select_nth` term-bucket work has no term-facet layer here, and no exact Tarantool or Redpanda percentile owner was found.

The exact branch SHA `733fa7afa529f86d8b84cd3babb74b584a04449e` was deferred in CP1834 and reviewed again in CP2120 while the current primary lacked the operator and any caller. It ran no candidate tests or measurements and was not a measured regression. The exact SHA remains closed; primary now has a separately documented API and its two internal fast paths, but still has no in-tree caller. Do not retry the SHA or use the 111.5x API-versus-sort result as a current SQL-path speedup. See the [historical deferral and retry decision](GOAL_PROGRESS.md#checkpoint-cp1834--mz040-deferred-for-no-current-primary-caller--2026-11-16).

### Engine owner detail: MZ-041 view freshness SLA

Primary implements the Materialize-style view freshness SLA as optional `ManagedRefreshTaskOptions.MaxStaleness` with `ManagedRefreshScheduler.Status`, `StatusAt`, and `StatusesAt`. The zero value keeps stale reporting disabled; it does not change refresh scheduling or query admission. Focused tests cover stale-before-first-success, the exact threshold boundary, and retention of the last successful time after a failed refresh. A non-test search found only the API definitions and no in-repository scheduler or status caller.

The saved `make benchmark-mz041-refresh-freshness` sample reports 129.4 ns/op, 144 B/op, and one allocation for `StatusesAt` with one registered task. This is a new control-plane status-read cost, with no before/after scheduler comparison; it is not an optimization to the existing refresh or SQL paths. The feature is documented in [MANAGED_REFRESH_FRESHNESS.md](MANAGED_REFRESH_FRESHNESS.md), benchmarked in [BENCHMARK.md](BENCHMARK.md#managed-refresh-freshness-status), and was introduced on primary by `f9da29abab189ef123762a89e221be1ed868de30`.

The closest catalog links are adjacent: Product Idea M-U15 reports source lifecycle/frontier status, not a materialized-view freshness SLA; Backlog CH-18 reports incremental-projection refresh lag/failure state, while MZ-18 adds source-frontier query rejection/wait and MZ-43 covers per-operator frontier-lag metrics. Round 2 C204 tracks idempotency metadata through refreshed-view status, not a scheduler freshness threshold. Backlog MZ-41 is a numeric collision for recursive negative differential propagation. No exact FTS or Redpanda owner was found. No MZ-041-specific failed or rolled-back performance attempt was found in the benchmark or goal history; the single saved benchmark measures the new API only.

### Engine owner detail: MZ-042 materialized-view dependency invalidation

Primary implements Engine MZ-042 in the existing `MaterializedViews.RefreshChanged` path. `MaterializedViews.dependents` is a reverse map from normalized source key to dependent view names. `Create` updates it while publishing a view under the registry lock; `Drop` removes the view's entries. `RefreshChanged` and `RefreshChangedWithMetadata` normalize changed keys, collect only indexed dependents, deduplicate overlapping changes, sort candidates by name, and retain the existing evaluate-before-publish atomic refresh behavior. This is a current-path optimization, not a new opt-in API. Non-test callers include the session refresh path, managed refresh scheduler, incremental projection runner, and frontier backfill.

Focused tests assert index construction and one refresh when multiple changed sources overlap. Existing materialized-view tests cover refresh failure atomicity. Five-sample `-benchmem` comparisons against the former full-registry scan show, for one matching view, 1.17x faster at 8 registered views, 20.89x at 1,024, and 82.11x at 4,096; with no matching view the respective gains are 5.05x, 677x, and 2,844x. At 4,096 views, the no-match refresh falls from 1,114,136 B/op and two allocations to 24 B/op and one allocation; the one-match case falls from 1,117,788 B/op to 3,960 B/op with 27 allocations on both paths. See the [full benchmark samples](BENCHMARK.md#mz-042-materialized-view-dependency-invalidation) and [implementation notes](MATERIALIZED_VIEW_DEPENDENCY_GRAPH.md).

The refresh benchmark does not charge retained index memory or `Create`/`Drop` maintenance. The registry retains one map entry per distinct source key and one slice element per dependency edge; `Drop` currently scans all dependency buckets to remove a view. This is a bounded memory and lifecycle-cost tradeoff, so the recorded speedups establish the refresh-path improvement rather than a universal end-to-end gain.

Cross-catalog neighbors have different owners: ClickHouse CH-U08/CH-U09 validate or persist SQL result-cache entries, while Product Idea Gaps M-U14 exposes an object dependency catalog and M-U16 provides transactional view DDL. Round 2 M235's `ParameterizedViews` reverse-index candidate is separate; its unchanged-source control closed at 7.26% and 6.45% spreads above the 5% limit before candidate timing, so do not retry that schedule unchanged. M236 proposes a generic callback registry over the absent `SQLDependencyGraph`, has no current caller, and may leave partial effects after callback failure; it is deferred. Backlog MZ-42 and the other MZ-042 benchmark section describe the opt-in `hatPipeline.DataflowGraph`, a numeric collision rather than this SQL invalidation index. FTS-008 and FTS-028 concern text-index paths, not SQL materialized views; no exact FTS, Tarantool, or Redpanda owner was found.

No MZ-042-specific failed or rolled-back performance attempt was found in the current benchmark or goal history. M217's separate unguarded point-index maintenance attempt made no-index refresh 2.3% slower; its empty-index guard belongs to a different index and was adopted later. Keep that failure distinct from the MZ-042 reverse source-to-view index. Count MZ-042 as one measured current-path refresh optimization, with its retained-index and lifecycle costs still unmeasured.

### Engine owner detail: MZ-043 transactional DDL dependencies

Engine MZ-043 remains open: its proposed unit would atomically create or alter a source, view, index, and dependent sink plan. Primary has no SQL catalog transaction spanning those object types. The nearest Materialize owner is M-U16's `SQLSession.ApplyViewChanges`, which atomically publishes session-local views only; the batch API has no in-repository non-test caller, and durable catalogs, source/index DDL, sink plans, and cross-session query isolation remain caller-owned. Existing SQL `CREATE VIEW` continues through the compatible one-view `CreateView` path. M-U14's `information_schema.objects` and `information_schema.dependencies` report dependency state but do not publish DDL mutations atomically.

Tarantool TT-030's `hatSchema.SpaceCatalog.ApplyAtomic` publishes named-space upserts and deletes as one validated in-memory catalog state, but row mutation, physical index work, persistence, and distributed coordination remain caller-owned; TT-044 validates a schema copy without publishing it. Backlog MZ-46 is a prepare/acknowledge/commit dataflow schema barrier, a separate coordination contract. Neither supplies MZ-043's cross-object SQL DDL transaction.

The closest measured work is M-U16, not an MZ-043 candidate. Its five-sample one-view `CreateView` median is 2,174 ns/op before to 2,121 ns/op after (1.02x, 12 allocations unchanged, +16 B/session); the sample ranges overlap, so this does not establish a repeatable hot-path gain. Two-view batch and replacement medians are 5,317 ns/op / 5,320 B / 22 allocations and 8,910 ns/op / 10,432 B / 41 allocations respectively; these are new operations with no equivalent baseline. The separate `MZ-043` benchmark heading measures Backlog MZ-43 per-operator frontier-lag metrics, not transactional DDL.

Cross-catalog analogues remain distinct: ClickHouse CH-U08/CH-U09 own query-result caches, Round 2 M235/M236 cover dependency invalidation and selective refresh, and Redpanda RPD-006 orders immutable object publication. None defines atomic SQL source/view/index/sink mutation; no exact FTS or Redpanda owner was found. Backlog MZ-43's frontier-lag metrics are a numeric collision, not DDL. No MZ-043 transactional-DDL performance rejection or rollback was found in the benchmark or goal history; do not treat M-U16's near-parity single-view sample or the unrelated MZ-43 metrics benchmark as evidence for it. Because implementing the proposed multi-object transaction changes the DDL contract and the existing-path sample shows no robust gain, leave MZ-043 open and exclude it from the behavior-preserving optimization tally.

## Materialize cross-catalog links — remaining rows

This second pass covers the other 12 Product Idea Gaps Materialize rows. These
are direct or adjacent links only; where the catalogs have no exact counterpart,
the note preserves the distinction rather than treating a related row as a
replacement.

### Engine owner detail: MZ-046 frontier-aware cancellation

Engine MZ-046 is implemented on primary as `hatPipeline.NewFrontierCancellation`,
an opt-in context canceled when one named `FrontierRegistry` lower frontier
reaches a target. A repository-wide non-test caller search found no production
construction or use; query and pipeline wiring remain caller-owned. The matched
current-primary sample is 6.7% slower than manual cause-aware `WaitUntil`, so
this is a control capability rather than a measured current-path optimization.
See the [API notes](MZ046_FRONTIER_CANCELLATION.md) and
[benchmark reconciliation](BENCHMARK.md#mz-046-frontier-aware-cancellation).

The nearest cross-catalog rows are Materialize M-U17 (backfill/frontier
handoff), M-U43 (sink backpressure with cancellable waits), and M-U48
(source-health retry/backoff/cancellation); Tarantool T-U53 provides a
separate scalar logical frontier with cancellation-aware waits; Round 2 M209
covers monotone logical frontiers, while M230 proposes a different source
backpressure publish contract. These are adjacent capabilities with distinct
owners and caller contracts. There is no exact FTS or Redpanda counterpart.
Backlog MZ-46 is a schema migration barrier and is a numeric collision, not a
frontier-cancellation equivalent.

Retry history: exact branch commit
`5b83eb6e4a4654875ff45a74b83aadc3bb996511` was rolled back because it added an
uncalled API without measured end-to-end work saved; do not retry that SHA
unchanged. The later adaptation is already on primary as
`1a990f0a20a706619aceffbb51c7317cdf5797de`, but still has no in-tree caller or
qualified current-path gain. The first baseline overlay benchmark failed to
compile after including candidate-only benchmark code; the dedicated baseline
fixture passed, so do not repeat that overlay unchanged.

| Product Idea Gaps row | Related Engine Ideas rows | Related Backlog rows | Related Round 2 rows | Crosswalk note |
| --- | --- | --- | --- | --- |
| `M-U15` | `MZ-007`, `MZ-010` | `MZ-18`, `MZ-25`, `MZ-43` | `M201`, `M202`, `M242`, `M245` | The source-status catalog reports readiness, frontier, lag, and bounded error state. Freshness rejection, subscription progress, and operator metrics consume or expose related state but do not provide the same one-call source-status contract. |
| `M-U20` | `MZ-048` | `MZ-19` | — | Secret/connection metadata and connector credential rotation overlap directly at versioned secret handoff. Connector pause/resume is adjacent lifecycle state; values, rotation policy, and external secret-manager ownership remain distinct. |
| `M-U21` | `TT-038` | `TR-47` | `T241` | Role hierarchy, namespace ownership, and inherited membership are related to object-grant authorization and per-space RBAC. The scoped object grants do not replace parent-role inheritance or namespace lifecycle. |
| `M-U25` | `CH-031` | `CH-04` | `C234`, `C235` | Durable redacted query history directly overlaps retained query-log rows. Stage and task profilers are adjacent observability, not persistent query-history storage. |
| `M-U32` | — | — | `C214` | UDF purity metadata is adjacent to resource-bounded WebAssembly UDF execution. Determinism/purity eligibility and sandbox resource limits are independent safety properties. |
| `M-U38` | `MZ-001`, `CH-024` | `MZ-01`, `MZ-05` | `M225`, `M226` | Engine `CH-024` and `M-U38` share the current `hatMerkle.PartCatalog` owner: CH-024 covers verified attach/detach/quarantine lifecycle, while M-U38 covers persisted immutable-part catalog state. These are overlapping capabilities with distinct scope. No non-test in-repository application caller invokes the PartCatalog API. `VerifyImmutablePartFile` streams checksum reads; its 1 MiB component benchmark is about 2x faster and 67x lower in transient bytes than the read-all helper, but is not a current application-path gain. The six-transition catalog lifecycle is about 2.4x slower than a plain map because it adds bounded state, verification, locking, and generation tracking; do not count that as a hot-path optimization. M-U38's redundant catalog proposal remains closed at CP1802/CP2101. Durable persist shards, persisted collections, sealed runs, shard leases, consensus, and run lookup share adjacent storage themes but have separate ownership and recovery requirements. M225 is already implemented by `hatStorage.PersistentShardLease`; its only non-test internal use is the node-epoch wrapper, with no direct data-plane caller, so it is not a current-path speedup. `SpillableArrangement` likewise has no non-test caller; these are capability matches rather than current-path speedups. See [CH-024](CH024_DETACH_ATTACH_PARTS.md) and [its benchmark](BENCHMARK.md#ch-024-detach-and-attach-parts). |
| `M-U39` | `MZ-024`, `MZ-025` | `MZ-32`, `MZ-33` | `M238` | Partition/order declarations inform source-side pruning and explain output. Arrangement key scoring, sharing, and index recommendations are related physical-planning advice, not source adapter declarations or automatic pruning. |
| `M-U41` | `MZ-013`, `MZ-014`, `MZ-015`, `MZ-016` | `CH-10`, `MZ-16` | `C204`, `M228` | Webhook payload-fingerprint deduplication is related to mutation tokens, source offsets, and idempotency-token propagation. TTL conflict detection and payload privacy differ from transaction offset checkpoints and downstream token propagation. |
| `M-U44` | `MZ-012`, `MZ-043` | `MZ-45` | `M231`, `M232` | A common visibility version across dataflows is related to sink transactions and transactional DDL dependencies. Cross-dataflow read visibility is not the same as atomic source-to-sink publication or catalog mutation. |
| `M-U46` | `MZ-049` | `MZ-26` | `M202`, `M227` | Differential HDF1 export/import and atomic frontier application are related to resumable snapshot export and exact-frontier subscription snapshots. Delta transfer, immutable full-snapshot publication, and source-offset/live-frontier cutover retain different formats and recovery contracts. |
| `M-U48` | `MZ-007`, `MZ-013`, `MZ-046` | `MZ-07`, `MZ-19`, `MZ-49` | `M228`, `M230` | Bounded retry/backoff and quarantine are adjacent to stale-read rejection, source checkpoints, frontier cancellation, backpressure, lifecycle pause/resume, drift quarantine, and exactly-once restart. The current MZ-007 gate is generic and caller-wired; it is not connected to `SpaceChangefeed`. M230 adds a changefeed publish contract with its own acknowledgement and zero-lag semantics. These existing controls do not implement the source-health remediation policy or its retry-storm acceptance gate. |
| `M-U49` | `MZ-043` | `MZ-48` | — | The dependency-aware validate/dry-run/apply/rollback runner is related to versioned catalog-manifest migration and transactional DDL dependencies. A procedural migration runner does not itself supply durable manifest history, locks, or mixed-version rollout policy. |

Together the two tables classify all 50 Materialize Product Idea Gaps rows against
at least one exact or adjacent catalog row. This does not complete the global
crosswalk: remaining Engine Ideas and Backlog rows still need owner, test,
benchmark, failure, and overlap reconciliation, and Round 2 `M222`–`M237` remain
open. No unique eligible-optimization count is claimed.

### Backlog owner detail: MZ-01 durable persisted collections

The Backlog `MZ-01` owner is the opt-in local
`hatDataStructure.SpillableArrangement`. `Flush` syncs a checksummed segment;
`OpenSpillableArrangement` validates record headers, lengths, reserved bytes,
and CRCs before publishing recovered entries. Reopen keeps the latest key and
file offset in memory while values remain cold until `Get` or `Snapshot`.
Configured key, value, and disk limits are checked during recovery. The API
does not provide blob garbage collection, consensus handles, replication,
manifest publication, or automatic backup coordination. A non-test Go search
found only the constructor definitions, with no in-repository production
caller.

Existing coverage includes durable reopen and compaction, latest-record-wins
recovery, cold-value statistics, and generic spill limit/corruption/close
checks. The saved five-sample 256-key recovery comparison is 338,574 ns/op,
68,757 B/op, and 561 allocations when rebuilding from decoded rows versus
78,797 ns/op, 75,288 B/op, and 538 allocations when opening the durable
segment (4.30x faster, 9.5% more transient bytes, 4.1% fewer allocations).
This is a synthetic recovery/API comparison. Separately, a cold point read is
10.4x slower than the in-memory control (975 versus 94.06 ns/op); do not mix
that post-open read cost with the recovery comparison.

Engine `MZ-029` is the same mutable `SpillableArrangement` owner as Backlog
`MZ-01`; count the spill tier and persisted advisory reopen index once under
that shared API. The current-primary five-sample reopen index result is 2.06x
faster than scanning 4,096 entries with 29.2% fewer heap bytes, but no
non-test in-repository caller uses this optional storage capability. It is an
API-level recovery improvement, not a gain on a current application path. A
separate disk-resident arrangement-index proposal measured 15.1x slower
repeated reads and was deferred before candidate tests because its required
base was missing on that review; do not retry that proposal unchanged.

Backlog `MZ-05` sealed immutable upsert runs and Round 2 `C226`–`C229` SQL
operator spill paths have different record and lifecycle owners. Product
`M-U05` is a typed-table arrangement-recovery bundle; `M-U38` is an immutable
part catalog. Redpanda `RPD-004`/`RPD-005` concern remote immutable object runs
and historical range reads. Materialize I/O `MIO-001` is an adjacent buffer
residency design with new caller semantics, and no exact FTS row exists. These
are not additional implementations of the local mutable spill owner. See the
[MZ-029 guide](MZ029_SPILLABLE_ARRANGEMENT.md), [persisted reopen-index
measurements](BENCHMARK.md#mz-029-spillable-arrangement), and [closed
disk-resident index history](GOAL_PROGRESS.md#L59696).

Product `M-U05` is the closest arrangement-recovery overlap. `M-U03`, `M-U04`,
`M-U09`, `M-U17`, and `M-U50` cover neighboring snapshot, cutover, frontier,
backfill, and backup lifecycles with distinct boundaries. Engine `MZ-001`
(`hatPipeline.DurablePersistShard`) is a numeric collision: it persists a
bounded versioned payload with generation/frontier fencing, not the local
spillable key/offset index. Engine `MZ-003` hydration progress and `MZ-049`
exactly-once snapshot export are adjacent. Round 2 `M202` durable changefeed
checkpoints and `M227` snapshot-offset/live-frontier cutover have different
replay contracts. Materialize I/O `MIO-001`'s application-managed buffer pool
is adjacent to cold/hot residency, not durable reopen; `MIO-002` concerns
parallel source snapshots. Redpanda `RPD-004`/`RPD-013` require remote object
writer/reconciliation lifecycles; no exact FTS owner was found.

No MZ-01-specific failed implementation candidate was found. The opt-in API
has no current application caller, so its recovery result is not evidence of
a current-path optimization; exclude it from the eligible optimization count.
Preserve the `Flush` durability boundary, full record validation before
publication, cold-value behavior, and reopen/compaction semantics. See the
[MZ-01 guide](MZ001_DURABLE_PERSISTED_ARRANGEMENT.md), [saved benchmark](BENCHMARK.md#mz-001-durable-persisted-spillable-arrangement), and the separate
[Engine MZ-001 shard guide](MZ001_DURABLE_PERSIST_SHARDS.md).

### Backlog owner detail: MZ-02 TypedTable change read holds

Backlog `MZ-02` is owned by opt-in `hatSql.TypedTable.AcquireChangeReadHold`.
Acquisition pins an inclusive `since` sequence and the table's current tail as
`Upper`; `ChangesAfter` pages only within that fixed upper bound. `Advance`
moves the lower frontier monotonically and extends the upper bound to the
current tail. An active hold blocks `CompactChangesThrough` from discarding
history the reader may still request, and `Release` removes the hold. The hold
set is allocated only on first acquisition; ordinary tables retain the nil
hold-set path. Holds are process-local and do not survive restart. A non-test
search found no caller of `AcquireChangeReadHold` beyond its definition.

Focused tests cover fixed since/upper bounds, paged reads, rejected compaction
while pinned, advancing and then compacting consumed history, release followed
by normal compaction, and out-of-range reads/advances. The saved paired
pre-integration/post-integration comparison reports no-hold
`CompactChangesThrough(0)` at 8.57 versus 8.02 ns/op, both with zero
allocations (1.07x, within noise). Explicit acquire/release costs 100.5 ns/op,
48 B/op, and two allocations. This is an opt-in retention-correctness API,
not a throughput gain on the ordinary path.

Product `M-U33`'s historical-read retention leases and `M-U04`'s multi-source
snapshot views are adjacent lifecycle controls with broader query/source
scope. Engine `MZ-002` (`SnapshotFrontierGate`) is a numeric collision: it
waits for a fixed set of source frontiers and does not pin a TypedTable's
change history. Round 2 `M209` logical frontiers, `M210` historical `AS OF`
query execution, and `M211` frontier bounds are adjacent consistency
contracts, not this per-table hold lifetime. No exact ClickHouse, Tarantool,
Redpanda, or FTS owner was identified. No MZ-02-specific failed candidate was
found in the checked benchmark and progress history. Exclude MZ-02 from the
eligible optimization count; preserve fixed upper bounds, monotone advance,
compaction protection, release semantics, and the allocation-free no-hold
path. See the [read-hold guide](MZ002_TYPED_TABLE_READ_HOLDS.md) and [paired
benchmark](BENCHMARK.md#mz-002-typedtable-change-read-holds).

### Backlog owner detail: MZ-03 frontier-aware compaction admission

Backlog `MZ-03` is the opt-in `hatPipeline.FrontierCompactionScheduler` and
`FrontierRetentionRegistry.WaitUntilSafe`. A submission waits for the named
frontier to reach its requested removal boundary and for active read leases to
stop requiring older history before it enters the bounded worker queue; the
blocked wait does not occupy a worker. Context cancellation, scheduler cancel,
close/drain, callback errors, and per-frontier task policies are caller-visible
parts of this control-plane API. The compactor still owns the actual rewrite
and must use the same boundary. No existing compaction path changes unless a
caller explicitly constructs and uses the scheduler; a non-test search found
no such caller.

Focused tests cover frontier lag, active read-lease blocking, cancellation,
missing frontiers, callback execution after admission, and cancel-unblocks-wait.
The saved five-sample safe-boundary comparison measures only non-blocking
admission: existing `CanCompactBefore` is 38.43 ns/op and
`WaitUntilSafe` is 46.40 ns/op (1.21x slower), with zero allocations on both
paths. This is about 8 ns/21% more for the optional safety check; the benchmark
does not measure blocked wait time or end-to-end worker scheduling. Treat the
result as a correctness/coordination tradeoff, not a speedup or a default-path
regression.

Product `M-U33` shares the `FrontierRetentionRegistry` as-of lease and safe
boundary owner; MZ-03 adds worker admission. Product `M-U08` is operator-local
temporal-join state compaction with different same-side and counterpart-match
proofs. Engine `MZ-004` is the direct logical-compaction-control row, while
Engine `MZ-003` hydration progress is a numeric collision. Round 2 `M209`
logical frontiers, `M210` historical `AS OF` reads, and `M211` since/upper
read rejection are adjacent consistency contracts. Materialize I/O
`MIO-001`/`MIO-002` concern buffer residency and source snapshots, not logical
compaction admission. No exact ClickHouse, Tarantool, FTS, or Redpanda owner was
identified. No MZ-03-specific failed implementation was found in the checked
history; keep the slower optional check opt-in and do not count this API as a
behavior-preserving optimization. Preserve safe-boundary inclusivity, lease
blocking, wait/cancel behavior, and the unchanged default path. See the
[scheduler guide](MZ003_FRONTIER_COMPACTION_SCHEDULER.md) and
[admission benchmark](BENCHMARK.md#mz-003-frontier-aware-compaction-admission).

### Backlog owner detail: MZ-04 frontier compaction debt metrics

Backlog `MZ-04` adds read-only fields to
`FrontierRetentionRegistry.Snapshot`: current lower/upper, safe-compaction
boundary, logical sequence-distance debt, lease-blocked state, and the number
of leases at the blocking minimum. Debt is not a byte or row estimate. The
metrics neither schedule nor change compaction. Maintaining the minimum-lease
count keeps snapshots O(1); releasing the last lease at the minimum can scan
the remaining leases once. A live non-test search found no caller of
`Snapshot`/`SnapshotAll` outside their internal definitions/aggregation path.

`TestMZ04FrontierRetentionSnapshotReportsCompactionDebt` covers two leases at
the same minimum, frontier advancement from 100 to 120/130, debt 20 and a
blocking count of two, decrement after one release, and zero debt/blockers
after the last release. The saved five-sample snapshot comparison is 57.45
ns/op before versus 61.53 ns/op after (1.07x CPU, +4.08 ns/+7.1%), with 0 B/op
and 0 allocations on both paths. This is a small read-only observability cost,
not a compaction-throughput result or a current-path optimization.

Failed attempts/no-retry: the first MZ-04 prototype scanned active leases on
every snapshot and was about 1.7x slower; it was replaced by the incremental
minimum-count representation. Do not restore that scan. A separate
`FrontierReadHoldSet.SafeSince` minimum-cache proposal never reached candidate
timing: its direct unchanged-source calibration failed four of six 5% spread
controls and its paired calibration failed all five. Do not repeat either
schedule unchanged. The later duplicate-minimum counter and sparse-sentinel
release candidates also stopped at unstable A/A controls (34.28%/18.66% and
10.18%/15.04% arm spreads); neither changed production. These release-path
experiments are distinct from the MZ-04 snapshot measurement. Their history
and retry limits remain in [the benchmark record](BENCHMARK.md) and
[goal progress](GOAL_PROGRESS.md).

Product `M-U33` shares the frontier-retention safe-boundary owner; `M-U08`
compacts temporal-join state under operator-specific match proofs. Engine
`MZ-004` is logical compaction control and `MZ-043` reports per-operator lag;
neither is the same snapshot metric. Round 2 `M244` directly reports
arrangement compaction-debt statistics through another owner. Tarantool
`TR-15` and Product `T-U45` report filter/operation telemetry, not logical
frontier debt; Materialize I/O MIO-001/002 cover buffer residency and source
snapshots. No exact ClickHouse, FTS, or Redpanda compaction-debt owner was
identified. Exclude MZ-04 from the eligible optimization count; preserve the
read-only fields, debt units, minimum-lease semantics, and unchanged compaction
behavior. See the [MZ-04 guide](MZ04_FRONTIER_COMPACTION_METRICS.md),
[benchmark](BENCHMARK.md#mz-04-frontier-compaction-debt-metrics), [M244
benchmark](BENCHMARK.md#m244-compaction-debt-metrics), and the [SafeSince
closure](BENCHMARK.md#safesince-minimum-cache-candidate--closed-at-unstable-aa--2026-12-05).

### Backlog owner detail: MZ-05 immutable sealed upsert runs

Backlog `MZ-05` is owned by `hatDataStructure.SealedUpsertRun`, an immutable,
bounded binary run for keyed updates. Construction consolidates duplicate keys
with last-write-wins semantics, sorts records, front-codes keys, stores sparse
restart points, preserves tombstones, and seals the payload with a CRC.
Unmarshal copies and validates the complete encoding before returning a run.
The format is separate from Engine `MZ-029`'s mutable local
`SpillableArrangement`: the latter owns an append-only spill tier and local
reopen/compaction behavior, while a sealed run is a standalone sorted artifact.

`LSMTable` uses sealed runs internally during flush, compaction, and snapshot
restore. A source search found no non-test application call to `NewLSMTable`,
so this remains an importable opt-in storage capability rather than a measured
gain on a current application path. Focused tests cover duplicate
consolidation and value ownership, binary round-trip and malformed encodings,
nil/zero-value behavior, long front-coded keys, record limits, LSM tombstones,
compaction, snapshots, and rejected writes preserving state.

The saved 4,096-key component benchmark reports 355.4 ns/op for sealed lookup
versus 51.57 ns/op for the copy-on-read map baseline (6.89x slower); sealed
build is 1,568,152 ns/op versus 211,471 ns/op (7.42x slower), with 2.25x the
allocated bytes and seven more allocations. For serialization, sealed marshal
is 16,126 ns/op and 90,022 wire bytes versus JSON at 614,412 ns/op and 299,009
bytes (38.1x faster and 69.9% smaller). Sealed unmarshal/validation is 213,065
ns/op, 107,840 B/op, and 259 allocations versus JSON at 3,529,767 ns/op,
876,114 B/op, and 8,213 allocations (16.6x faster, 8.13x fewer bytes, and
31.7x fewer allocations). These are saved format/component comparisons, not
end-to-end storage I/O or current-caller measurements. The lookup and build
costs rule out treating the format as a hot-map replacement; no default path
was changed.

Product `T-U17` is the closest direct owner match: its opt-in local `LSMTable`
uses this run format as one primitive, while T-U17 also owns memtable flush,
newest-first run reads, compaction, and snapshots. Product `M-U38` and Engine
`CH-024` cover persisted immutable-part catalog state and verified
attach/detach/quarantine lifecycle, not a sorted upsert-run codec. Engine
`MZ-005` is a numeric collision for TypedTable since/upper-frontier
introspection. Round 2 `T216` is the separate deferred compaction scheduler
policy around `LSMTable`; `M225` shard leases and `M226` durable consensus
metadata do not own run encoding. FTS `FTS-017` covers segment copy/flush
work, but this repository has no FTS segment writer. ClickHouse's remote-part
cache/catalog work is adjacent immutable-byte handling rather than local
sorted-run construction. Materialize I/O `MIO-001` concerns hot/cold residency
and batched reads; it does not own sealed-run serialization. Redpanda
`RPD-004`/`RPD-005` concern durable partitioned object fragments, reconciliation,
and historical read layout; the local run format has no such writer, manifest,
or recovery lifecycle.

The checked history contains one related historical prerequisite failure:
T-U17 SHA `cb8cf7d83c090a7eb00c9972a05d04430cda6ba0` failed to compile on its
then-current base because the sealed-run API symbols it referenced were
absent; a later race compile stopped for the same missing symbols before test
bodies ran. This was not candidate timing or a measured MZ-05 regression. The
symbols exist on current primary, but do not retry that exact SHA unchanged.
No MZ-05-specific production optimization attempt against the current owner
was found. Exclude this opt-in format from the behavior-preserving optimization
count until a named current caller and a matched lifecycle workload establish
a gain without changing run, tombstone, validation, or snapshot semantics. See
the [run guide](MZ005_IMMUTABLE_SEALED_UPSERT_RUN.md), [saved benchmark](BENCHMARK.md#mz-005-immutable-sealed-upsert-runs),
[T-U17 mapping](INSPIRATION_CROSSWALK.md#tarantool-cross-catalog-links--first-pass),
and [historical prerequisite record](GOAL_PROGRESS.md#branch-reconciliation-checkpoint--2026-11-10-t-u17-prerequisite-blocker).

### Backlog owner detail: MZ-06 verified object-store garbage collection

Backlog `MZ-06` is the opt-in `hatBackup.ObjectStoreTarget` garbage collector
for content-addressed incremental backup objects. It revalidates the complete
backup chain and the retained suffix, lists physical keys beneath the target's
`objects/` prefix, derives the keep set from retained manifests, and returns
deterministic keep/delete/skip lists. Planning refuses non-content-addressed
chains and refuses to produce a deletion plan when any retained object is
missing. Noncanonical or unknown listed keys are reported and preserved.
Apply validates the target prefix and canonical keys, rejects duplicate keys
and keep/delete overlap, then executes only the reviewed `DeleteObjectKeys`
list. Object listing and deletion use optional interfaces; the base store API
and backup/restore defaults are unchanged.

The backlog's “verified safe frontier” wording overstates the current
coordination: the implementation retains a validated backup suffix by count;
it does not acquire a distributed logical-frontier lease or coordinate with
concurrent backup writers. A delete batch is not atomic, so a backend error or
cancellation can leave a partial deletion and the caller must plan again.
Missing-object delete idempotence also depends on backend behavior. No
non-test in-repository caller of `PlanGarbageCollection` or
`ApplyGarbageCollection` was found. Tests cover orphan-only deletion, retained
and unknown-object preservation, unsafe layouts and keys, cancellation,
missing retained objects, and stores without list/delete capabilities.

The saved benchmark is a safety-cost comparison, not a like-for-like speedup:
`PlanBackupRetention` validates one manifest without listing objects at 2,648
ns/op, 1,952 B/op, and 17 allocations. `PlanGarbageCollection` validates and
scans an in-memory listing of 513 objects (512 orphan candidates) at 516,004
ns/op, 277,552 B/op, and 3,125 allocations. This measures no remote I/O and
does not show a faster existing path. Keep the explicit plan/apply boundary,
chain revalidation, missing-keep refusal, unknown-key preservation, and
partial-progress behavior; do not count this opt-in recovery capability as a
behavior-preserving performance optimization.

Product `CH-U32` is the closest direct catalog overlap: it plans and executes
remote-part GC from caller-supplied reachability and age retention, while
MZ-06 derives reachability from the retained incremental-backup chain. These
are separate owners and retention inputs, not duplicate implementations.
Product `M-U38`/Engine `CH-024` manage immutable-part catalog state and leave
remote GC execution caller-owned. Backlog `TR-09` owns incremental backup
chains and `TR-11` consistent file sets; Tarantool `T-U36` adds a separate
rotation policy. Round 2 `C241` deduplicates chunks, while `C240` and `C242`
cover attachment and restore. Redpanda `RPD-006` has adjacent publication and
source-retirement safety through CH-U33/CH-U32, but no current composition or
object-store rewrite owner; `RPD-013` is a separate parked remote-segment
merge lifecycle. No exact FTS owner or Materialize I/O match was found.

No MZ-06-specific failed implementation or rejected candidate timing was
found in the checked benchmark/progress history. Do not confuse Engine
`MZ-006` Antichain history with Backlog MZ-06 object-store GC. The adjacent
2026-11-13 RPD-006 test-only integration failure was a pre-test missing-CH-U32
dependency on its then-current base, not an MZ-06 performance result; its
retry boundary remains recorded in the RPD-006 crosswalk. See the [MZ-06
guide](MZ006_OBJECT_STORE_GARBAGE_COLLECTION.md), [saved benchmark](BENCHMARK.md#mz-006-verified-object-store-garbage-collection),
[CH-U32 guide](CHU32_REMOTE_PART_GC.md), and [RPD-006 crosswalk](INSPIRATION_CROSSWALK.md#redpanda-cross-catalog-links--first-pass).

### Backlog owner detail: MZ-07 frontier-aware source backpressure

Backlog `MZ-07` is the opt-in `hatPipeline.FrontierBackpressure` admission
gate. A producer may advance only within the configured distance of the
consumer frontier; `TryAdmit` rejects beyond the limit, while `Wait` blocks
with context cancellation. `AdvanceConsumed` is monotone, saturating frontier
arithmetic avoids overflow, and idempotent `Close` wakes blocked waiters.
`Stats` reports frontier, lag, admission, blocked-attempt, and closed state.
`MaxLag: 0` selects the 1,024-unit default only after explicit construction.
The gate stores frontier counters only: it does not retain records or cap
records already queued. Callers must place it before their own bounded queue
and choose a meaningful frontier domain.

A repository-wide non-test search found only the constructor definition and
no application call to `NewFrontierBackpressure`/`TryAdmit`. The focused tests
cover admission bounds and consumed-frontier monotonicity, wake/cancel
behavior, nil context and zero-value defaults, saturation near `MaxUint64`,
and close waking a blocked wait. The saved five-sample lower-bound control
uses only frontier arithmetic at 1.683 ns/op; admitted `TryAdmit` is 6.371
ns/op, admitted `Wait` is 5.373 ns/op, and rejected `TryAdmit` is 6.360 ns/op,
all with 0 B/op and 0 allocations. The control omits the gate's mutex and
state update, and the benchmark is not an end-to-end source throughput test.
This optional coordination capability pays about 4 ns for admission safety
and intentionally reduces producer throughput when the consumer lags; it is
not an optimization to an existing application path. No default changes.

Product `M-U03` already has page/row backpressure for atomic external snapshot
ingestion, while MZ-07 gates admission in a caller-owned source pipeline.
Product `M-U27` handles slow publication subscribers, `M-U43` gates sink
output by acknowledged frontier, and `M-U48` retries/quarantines unhealthy
connectors; these are adjacent lifecycle boundaries, not the same source
admission point. Engine `MZ-007` stale-read rejection is a numeric collision.
Round 2 `M230` is the closest proposed `SpaceChangefeed` integration, but its
exact SHA `d10337583cf226dbf24261438a079dbbf3feed50` changes the publish
contract and its accepted `MaxLag: 0` rejects the first event for a fresh
subscriber. Do not retry it unchanged; the generic MZ-07 gate remains
unwired. Backlog `TR-05` orders relay/applier queues and `TR-50` budgets
replication bytes rather than source frontiers. Redpanda `RPD-014` bounds
maintenance concurrency, not source lag. No exact ClickHouse, FTS, or
Materialize I/O owner was found. Exclude MZ-07 from the behavior-preserving
optimization count until an existing source caller and matched end-to-end
workload show net benefit without changing its admission contract. See the
[MZ-07 guide](MZ007_FRONTIER_SOURCE_BACKPRESSURE.md), [saved benchmark](BENCHMARK.md#mz-07-frontier-aware-source-backpressure),
and [M230 failure record](BENCHMARK.md#defer-m230-space-changefeed-frontier-backpressure-zero-lag-001).

### Backlog owner detail: MZ-08 compact frontier antichain

Backlog `MZ-08` is the opt-in `hatPipeline.FrontierAntichain`, a bounded flat
`[]uint64` representation for fixed-width multidimensional frontiers. It
retains only minimal points under component-wise ordering, rejects an
incomparable insert atomically when the point cap is full, and returns
detached snapshots. `Covers` is allocation-free. The type is not internally
synchronized, so callers must serialize mutation and reads. Its default cap
is 1,024 points; initial capacity remains zero unless explicitly requested.

This is related to Engine `MZ-006`'s generic `hatPipeline.Antichain[T]`, but
the APIs have different owners and contracts: the generic version accepts a
caller comparator and is synchronized, while MZ-08 is a fixed-`uint64`,
caller-synchronized flat representation. Engine `MZ-008` is the unrelated
SQL `AS OF` execution row (numeric collision). A non-test repository search
found no constructor caller for `FrontierAntichain` or the generic antichain.
MZ-08 tests cover minimal-point retention, dominated inserts, component
dimensions, limit rejection without state mutation, and detached snapshot
ownership.

The saved 256-incomparable-point, four-dimensional comparison reports
presized flat insertion at 127,779 ns/op, 8,192 B/op, and one allocation
versus the nested-slice reference at 132,264 ns/op, 14,720 B/op, and 257
allocations. That is 1.04x CPU, 44% fewer allocated bytes, and 256x fewer
allocations. Lazy flat growth is 135,320 ns/op, 25,184 B/op, and 10
allocations, so it is not a memory win over the reference. `Covers` measures
3.445 ns/op with no allocation, and `Snapshot` measures 1,493 ns/op,
8,192 B/op, and one allocation. These are standalone microbenchmarks; no
current application path uses the type, so the presized result is not an
end-to-end optimization. Do not count this capability as a current-path win.

The related U64 antichain fusion history is a separate implementation: its
candidate passed exact-state tests but the completed public-`Add` cost matrix
recorded stable timing regressions, and the candidate was not installed. Do
not retry that fused-dominance mechanism unchanged or transfer its source-loop
count reduction into a runtime claim for MZ-08. The older Engine MZ-006 branch
comparison against append-only history omitted dominance work and was deferred
as semantically non-equivalent; do not reuse it as antichain speedup evidence.
No MZ-08-specific failed implementation was found.

Product M-U09 durable frontier snapshots and M-U33 history-retention leases
are adjacent state-lifetime owners, not multidimensional antichain storage.
Round 2 M209 tracks logical frontier progress; M210 and M211 cover historical
reads and source bounds. Product T-U53 is a scalar source-progress frontier,
not a multidimensional antichain. No exact ClickHouse or FTS owner was found;
Redpanda RPD-019 treats snapshot consistency as an invariant while scheduling
partition skew. No Materialize I/O row describes this in-memory representation.
Keep the default application paths unchanged and exclude MZ-08 from the
eligible optimization count until a named caller and matched end-to-end
frontier workload establish a behavior-preserving gain. See the
[MZ-08 guide](MZ008_FRONTIER_ANTICHAIN.md), [saved benchmark](BENCHMARK.md#mz-08-compact-frontier-antichain),
and [antichain failure history](GOAL_PROGRESS.md).

### Backlog owner detail: MZ-09 timestamp-domain leases

Backlog `MZ-09` is the opt-in `hatPipeline.TimestampDomainLeaseRegistry`.
Each named source clock has one active owner and a monotonically increasing
fencing epoch. Lease expiry or release preserves that domain's timestamp
watermark, and `Next` and `Observe` reject stale ownership or regressions.
Domains, names, TTLs, and registry capacity are bounded; snapshots are sorted
and detached. No non-test in-repository constructor or method caller was
found, so this registry does not change any existing source timestamp or query
path.

Focused tests cover competing owners, fencing after release, monotone `Next`
and `Observe`, expiry, capacity, and forgetting an inactive domain. The saved
five-sample fixed-clock microbenchmark measures `Next` at 27.80 ns/op, 0 B/op,
and zero allocations versus a mutex-counter control at 3.906 ns/op: the lease
cost is 7.12x the mutex control, or about 23.9 ns/op more, for its fencing,
expiry, and watermark checks. The 0.2765 ns/op raw counter is unsynchronized
and is not an equivalent baseline. This is bounded opt-in coordination cost,
not a speedup on a current application path; exclude MZ-09 from the eligible
optimization count until a named caller and matched workload justify it.

Product `M-U04` multi-source snapshot views, `M-U09` durable frontier state,
and `M-U33` historical-read retention leases are adjacent but do not allocate
per-domain source timestamps. Round 2 `M209` tracks logical frontiers, while
`M210`/`M211` define historical-read and since/upper bounds. Tarantool
`T-U53` exposes logical-time progress, not ownership leases. Engine `MZ-033`
allocates globally ordered write timestamps; Backlog `MZ-012` fences consumer
ownership and `TR-01` fences leader ownership. These share pieces of the
coordination pattern but have different owners and ordering contracts. No
exact ClickHouse or FTS row, or Materialize I/O owner, was found. Redpanda
`RPD-026` is a virtual-clock test method; `RPD-019` schedules partition work
and `RPD-005` organizes historical reads, neither owns timestamp-domain leases.

No MZ-09-specific failed implementation or rejected candidate was found. The
historical `MZ009` fixture failure in the cleanup ledger is for the separate
Engine `MZ-009` `VALID_AT` SQL path (`unknown SQL function "VALID_AT"`), not
this timestamp-domain lease; do not attribute it to MZ-09 or repeat that
fixture unchanged. See the [MZ-09 API and saved measurements](MZ009_TIMESTAMP_DOMAIN_LEASE.md),
[benchmark history](BENCHMARK.md#mz-009-timestamp-domain-lease), and
[failure-history clarification](GOAL_PROGRESS.md).

### Backlog owner detail: MZ-10 cross-source snapshot cutover

Backlog `MZ-10` is the opt-in `hatPipeline.SnapshotCutoverCoordinator`. A
caller prepares a bounded plan for one target timestamp and expected source
generations, accepts monotone lower/upper frontier acknowledgements, and may
commit only after every source's lower frontier covers the target. Source
generation fencing rejects stale connector instances; commit/abort are
terminal, and the caller must connect commit to an actual publication or
query-snapshot boundary. The coordinator itself does not start workers or
perform source I/O. A repository-wide non-test search found no constructor or
method caller, so it is not installed in a current application path. The
separately named `MZ010` SQL subscription APIs under `hatSql` are different
owners and are not counted here.

Focused tests cover deterministic source order, missing and unknown sources,
generation fencing, readiness, frontier regression, terminal lifecycle,
capacity, detached status, and the compact progress result. The saved
16-source microbenchmark reports 75.44 ns/op and zero allocations for
`AcknowledgeProgress` versus 15.61 ns/op for the manual source-coverage loop
(4.83x slower); detached `Acknowledge` status costs 503.1 ns/op, 1,088 B, and
two allocations (32.23x). These are control-plane bookkeeping costs, not
query or source throughput. The manual loop omits coordinator state lookup,
per-source expected-generation reconciliation, lifecycle transitions, and
detached result copies, so it is a lightweight control rather than evidence
of a candidate speedup. Keep the compact API for callers that
need its safety contract, but exclude this uncalled capability from the
eligible optimization count.

Product `M-U04` multi-source snapshot views is the closest snapshot owner;
`M-U03` paging, `M-U09` durable frontier snapshots, and `M-U46` snapshot
export/frontier application are adjacent. None supplies this caller-owned
multi-source cutover decision. Round 2 `M209` covers monotone frontiers and
`M227` couples source offsets to the first live frontier, but M227 changes
checkpoint recovery semantics and has no consistent speedup; do not retry its
rollback-prone `Restore` variant unchanged. Tarantool `T-U53` reports scalar
logical-time progress, not cross-source cutover. Materialize I/O `MIO-002`
parallelizes initial-source snapshot work but does not coordinate one
multi-source timestamp; no exact ClickHouse, FTS, or Redpanda owner was
found. Redpanda `RPD-005` organizes historical ranges and `RPD-019` schedules
partition work, rather than publishing a common snapshot.

No MZ-10-specific failed implementation was found on primary. The related
exact SHA `07f91ccdb09bcf44a73b8ff6df6011c78f902c42` was rejected before
application because it adds `SnapshotCutoverCoordinator.Wait` and per-cutover
channels as a new public waiting contract without a demonstrated improvement;
its branch-only ready-state timings do not measure live waits or update cost.
Do not retry that SHA unchanged. It was not applied or rolled back, and is not
a measured regression of the current coordinator. See [MZ-10 API and saved
measurements](MZ010_SNAPSHOT_CUTOVER.md), [benchmark history](BENCHMARK.md#mz-010-cross-source-snapshot-cutover),
and [CP1592 no-retry record](GOAL_PROGRESS.md#checkpoint-cp1592--m-u35-snapshot-cutover-wait-api-preflight-rejection--2026-11-15).

### Backlog owner detail: MZ-11 partition offset frontiers

Backlog `MZ-11` is the opt-in, adapter-agnostic
`hatPipeline.PartitionOffsetFrontier`. A caller registers a bounded set of
partition IDs and advances each partition's completed offset and monotone
event-time watermark. Readiness requires an update from every registered
partition; `Common` returns the component-wise minimum, and `Snapshot` returns
a detached, sorted view. Contiguous `0..N-1` IDs use a direct slice index;
sparse IDs retain a lookup map. The type is caller-synchronized. No
non-test in-repository caller was found, and it is not a Kafka consumer,
checkpoint store, broker commit protocol, or exactly-once transaction.

Focused tests cover incomplete and complete frontiers, common minima,
idempotent updates, both regression checks, unknown/invalid partitions,
bounds, detached snapshots, and dense indexing. The saved five-sample
64-partition component benchmark reports 3.702 ns/op for dense advance and
readiness versus 16.13 for a map control (4.36x faster), and 30.75 ns/op for
dense common-frontier calculation versus 530.3 (17.24x faster). Dense
construction is 881.7 ns/op and 2,408 B versus 1,700 ns/op and 3,240 B for
the map, but uses five allocations versus three. Sparse IDs use the map
fallback and are not covered by the dense speedup. These are primitive
comparisons without an in-repo caller, not a current source-throughput gain;
exclude the additive API from the eligible optimization count until a named
caller and matched end-to-end source/checkpoint workload exist.

Product `M-U15` reports source readiness and frontiers but not this
per-partition offset/watermark contract; `M-U04` coordinates multi-source
snapshots and `M-U09` persists frontier state. Round 2 `M211` defines since /
upper read bounds, `M202` resumes subscription frontiers, and `M227` couples
snapshot offsets to a first-live frontier but changes recovery semantics and
has no consistent speedup; do not retry its rollback-prone `Restore` variant
unchanged. Tarantool `T-U53` is scalar logical-time progress. Backlog `CH-46`
is the closest Kafka integration, with durable per-partition checkpoints and
atomic batch application; MZ-11 supplies neither persistence nor those
transaction semantics. MZ-16 is the separate exactly-once offset/checkpoint
owner. Materialize I/O `MIO-002` parallelizes initial snapshots, not ongoing
offset frontiers. No exact ClickHouse product, FTS, or Redpanda owner was
found; Redpanda `RPD-019` schedules skewed partition work rather than tracking
source completeness.

No MZ-11 partition-frontier-specific failed candidate was found. The
historical MZ011 file-command-journal sink review (CP2433) is a separate
durable sink owner, not an offset-frontier failure. See the
[MZ-11 API and saved measurements](MZ011_PARTITION_OFFSET_FRONTIERS.md),
[benchmark history](BENCHMARK.md#mz-011-kafka-style-partition-offset-frontiers),
and [owner history](GOAL_PROGRESS.md).

### Backlog owner detail: MZ-12 Kafka consumer-group fencing

Backlog `MZ-12` is the opt-in `hatPipeline.ConsumerGroupFence`. An external
assignment authority submits a complete rebalance; the fence validates it and
atomically publishes a new immutable generation. Workers obtain group,
partition, member, and generation leases, and `Validate` rejects stale
generations, wrong owners, removed partitions, and the wrong group. Dense
contiguous assignments use a direct owner slice; sparse assignments use a
bounded map. Rebalance, heartbeat, membership, persistence, consensus, and the
side effect itself remain outside this local helper. A standalone validation
can still race with a later rebalance before an external side effect; a real
consumer must carry the generation into an atomic sink/checkpoint boundary if
it needs that side effect fenced too. No non-test in-repository constructor or
method caller was found.

Focused tests cover stale leases across rebalances, wrong owners, removed and
invalid partitions, rejected-assignment atomicity, input and snapshot
ownership, sparse IDs, concurrent rebalance/validation, and nil/configuration
errors. The saved five-sample benchmark uses 64 already-sorted contiguous
assignments. Validation is 7.997 ns/op versus 7.686 for a map control (1.04x
slower, both zero-allocation); dense rebalance is 1,066 ns/op and 3,008 B
versus 1,767 ns/op and 3,496 B for the map (1.66x faster, 1.16x fewer bytes,
three allocations in both). Detached snapshot costs 462.7 ns/op, 1,792 B,
and one allocation; sparse four-partition rebalance costs 522.5 ns/op, 608 B,
and eight allocations. These control-plane component results do not establish
a current consumer-path gain; keep the new API out of the eligible
optimization count until a real rebalance and side-effect caller has matched
correctness and end-to-end measurements.

Product `M-U15` exposes source health/frontier status, while `M-U20` handles
connection/secret metadata and `M-U48` handles retry/backoff; none owns
consumer assignment generations. Round 2 `M225` leases local state shards
and `M226` concerns durable consensus ownership; T-U13 membership journals,
T-U14 VShard migration, and T203 leader-write fencing have different
ownership and persistence boundaries. Backlog `CH-46` is a Kafka source with
offset checkpoints, and MZ-11 tracks partition offsets; neither is the
consumer-group generation fence. Engine `MZ-012` and its benchmark are a
numeric collision for exactly-once sink checkpoints. FTS-025 replica locality
and Redpanda RPD-019 partition scheduling are adjacent placement/work
decisions, not consumer ownership. No exact ClickHouse product, FTS, or
Materialize I/O owner was found.

No MZ-12 consumer-group-fence-specific failed candidate was found. The
`MZ012` exactly-once sink measurements are a separate owner and must not be
used as rebalance-fence evidence. See the [MZ-12 API and saved measurements](MZ012_CONSUMER_GROUP_FENCING.md),
[benchmark history](BENCHMARK.md#mz-012-kafka-style-consumer-group-fencing),
and [cross-catalog owner history](GOAL_PROGRESS.md).

### Backlog owner detail: MZ-13 Debezium envelope normalization

Backlog `MZ-13` is the opt-in `hatSql.DebeziumKafkaTableDecoder`. It accepts
the compact Debezium JSON envelope and Kafka Connect's `payload` shape, maps
create/read/update to keyed upserts and delete/tombstone to deletes, and
canonicalizes structured JSON keys. Payload/key limits and malformed or
unsupported-operation rejection stay explicit. It returns the existing
`KafkaTableChange` contract for CH-46's caller-driven Kafka table source; it
does not own Kafka polling, schema-registry access, transaction offsets, or
broker commits. No non-test in-repository decoder constructor or convenience
function caller was found.

Focused tests cover all supported operations, schema/payload wrapping,
tombstones, invalid and over-limit input, structured-key canonicalization,
and integration with `KafkaTableSource`. The saved five-sample update-event
comparison has a 2,853 ns/op direct-parse median (1,112 B, 26 allocations)
and a 2,964 ns/op decoder median (1,144 B, 26 allocations): about 3.9% more
CPU and 2.9% more bytes, with no extra allocation. The added work buys shape
and operation validation, key normalization, and tombstone handling; it is
not a speedup. These samples are recorded in the MZ-13 guide. The `MZ-013`
section in `BENCHMARK.md` is for a different source-checkpoint coordinator,
not this decoder. Exclude the uncalled additive decoder from the eligible
optimization count.

Engine `MZ-015`'s generic CDC envelope normalizer covers operation aliases,
sequence, and before/after rows; MZ-13 specializes Debezium JSON to
`KafkaTableChange`, so these are related decoder layers rather than identical
owners. Engine `MZ-014` consolidates keyed updates/tombstones. Round 2 `M207`
is the closest Debezium changefeed, with before/after images, declared unique
keys, and frontier metadata; `M206`'s current-row upsert envelope carries a
narrower contract. Product `M-U03` handles external-source snapshot ingestion
but does not define the live Debezium envelope. Backlog CH-46 owns the
caller-driven Kafka table source, while MZ-16 owns transactional offset
checkpoints. Tarantool `T-U39` is a local space changefeed, not a CDC decoder.
Materialize I/O `MIO-002` covers initial snapshot parallelism; no exact
ClickHouse, FTS, Materialize I/O, or Redpanda owner was found.

No MZ-13 Debezium-decoder-specific failed candidate was found. The historical
`MZ-013 Source Connector Checkpoints` review and its benchmark concern a
different persistence API; do not transfer that missing-base rejection or
its timings to the decoder. See the [MZ-13 API and saved measurements](MZ013_DEBEZIUM_KAFKA_DECODER.md),
[MZ-015 CDC owner](ENGINE_IDEAS.md#L100), [M207 changefeed](M207_DEBEZIUM_CHANGEFEED.md),
and [separate M228 checkpoint disposition](GOAL_PROGRESS.md#checkpoint-cp2502--2026-11-29--m228-source-restart-deferred).

### Backlog owner detail: MZ-14 Avro schema registry source integration

Backlog `MZ-14` provides an opt-in, bounded `hatSql.AvroSchemaRegistry` and
Confluent-framed Kafka decoder boundary. The application injects schema fetch
and Avro datum decoding; Hatrie validates the five-byte frame, coalesces
concurrent misses, copies bytes before retention, exposes borrowed immutable
bytes or an owned copy, and bounds cache and schema size. Tombstones bypass
schema resolution. Its local compatibility checker covers primitive record
fields and numeric promotion; the remote registry remains authoritative.
`NewAvroKafkaTableDecoder` has no non-test caller. The opt-in `MZ-15`
Protobuf registry reuses this bounded cache helper, but no in-repository
application caller of either adapter was found.

Focused tests cover cache bounds and ownership, concurrent single-flight,
Confluent framing, Kafka-source decoding, malformed inputs, tombstones, and
primitive schema compatibility. The saved 10,000-record, one-schema-ID
benchmark compares a fetch-and-copy baseline at 480,615 ns/op, 800,137 B,
and 10,004 allocations with a warmed bounded cache at 163,314 ns/op, zero
bytes, and zero allocations (2.94x faster). This isolates repeated schema
lookup and byte-copy cost; network latency and Avro datum decoding are not
included, and the API is not wired into an application source. Treat it as a
component result, not a current Kafka throughput gain.

Product `M-U02`/`M-U40` source-schema compatibility and registry admission are
the closest schema owners; Engine `MZ-016` checks compatibility policy, while
MZ-14 handles Avro framing/cache and the distinct Backlog MZ-15 handles
Protobuf. Engine `MZ-014` keyed update consolidation is a numeric collision.
Round 2 `M229` proposes typed changefeed evolution, but its exact SHA
`a326cb63a4cebe5a311f65ae458af24ea9a5ea02` permits a later incompatible field
to reach an active subscriber and was deferred; do not retry it unchanged.
Backlog MZ-13 normalizes Debezium JSON envelopes, a neighboring source layer.
No exact ClickHouse, FTS, or Redpanda schema-registry owner was found;
Tarantool and Materialize I/O rows do not supply Avro registry admission or
datum decoding.

No MZ-14 Avro-specific failed candidate or rollback was found. Do not attach
Engine MZ-014 `UpsertBatch` results or Round 2 M229's subscriber-contract
failure to this adapter. See [MZ-14 API and measurements](MZ014_AVRO_SCHEMA_REGISTRY.md),
[saved benchmark](BENCHMARK.md#mz-014-avro-schema-registry), and [M229
no-retry history](BENCHMARK.md#defer-m229-changefeed-schema-evolution-subscriber-check-001).

### Backlog owner detail: MZ-15 Protobuf schema registry integration

Backlog `MZ-15` is the opt-in `hatSql.ProtobufSchemaRegistry` and Confluent
Kafka decoder boundary. The caller injects descriptor-set fetching and
protobuf-to-row conversion. The adapter handles zigzag message-index framing,
the deprecated unsigned-index form, bounded descriptor and message-path
caches, nested dynamic-message resolution, tombstones, and conservative
compatibility checks. Tests cover framing, nested paths, Kafka-source decode,
tombstones, compatibility, and configured bounds. A non-test search found only
the registry and decoder constructor definitions, with no in-repository
application caller; this is an available capability, not a current-path gain.

The saved five-sample benchmark processes 10,000 records with one schema ID
and message path. Fetching and reparsing every descriptor measures 77,755,539
ns/op, 59,303,443 B/op, and 660,683 allocations; the warmed cache measures
827,796 ns/op, 3 B/op, and zero allocations (93.9x faster). Network access and
protobuf datum decoding are excluded, so these component numbers do not
establish end-to-end Kafka throughput.

Product `M-U02` and `M-U40` are the nearest schema-evolution and registry
admission owners. Engine `MZ-016` owns source compatibility policy; Engine
`MZ-015` is generic CDC envelope normalization and is a numeric collision.
Backlog MZ-14 is the Avro adapter and MZ-13 the Debezium JSON envelope.
Round 2 `M229` proposes typed changefeed schema evolution, which is a separate
subscriber contract: exact SHA
`a326cb63a4cebe5a311f65ae458af24ea9a5ea02` let a later incompatible field
reach an active subscriber, and an earlier per-event check was about 17%
slower. Do not retry that branch unchanged or transfer its failure to MZ-15.
No exact ClickHouse, FTS, Materialize I/O, Redpanda, or Tarantool Protobuf
registry owner was found. No MZ-15-specific failed optimization or rollback
was found. See [MZ-15 API and measurements](MZ015_PROTOBUF_SCHEMA_REGISTRY.md),
[saved benchmark](BENCHMARK.md#mz-015-protobuf-schema-registry), and [M229
no-retry history](BENCHMARK.md#defer-m229-changefeed-schema-evolution-subscriber-check-001).

### Backlog owner detail: MZ-16 durable Kafka source checkpoints

Backlog `MZ-16` is the optional durable-checkpoint extension to the same
`hatSql.KafkaTableSource` adapter described under Backlog `CH-46`; count the
source adapter and checkpoint operations as one implementation family. Its
`KafkaTableSourceCheckpointStore` atomically replaces one complete snapshot
containing rows, per-partition offsets, and replay markers. `ApplyBatchWithCheckpoint`
and `ConsumeOnceWithCheckpoint` persist that snapshot before a consumer offset
is committed, while a failed store commit rolls the in-memory source back.
`RestoreCheckpoint` restores the coupled state before consumption. A non-test
search found the source constructor only at its definition and no caller
outside the checkpoint implementation; there is no in-repository application
caller.

Focused tests cover coupled-state restore and replay, store-failure rollback,
consumer-commit ordering, and invalid store/context inputs. The saved one-row
benchmark uses a no-op store: normal `ApplyBatch` is 4,796 ns/op, 2,800 B/op,
and 36 allocations; `ApplyBatchWithCheckpoint` is 5,992 ns/op, 3,728 B/op,
and 49 allocations (1.25x CPU, 1.33x bytes, and 13 extra allocations). This
is an opt-in durability cost and excludes durable-store I/O; it is not a
current-caller speedup.

Engine `MZ-013` persists command-journal source offsets with an applied journal
sequence, a related but different owner; Engine `MZ-016` is source-schema
evolution, an unrelated numeric collision. Product `M-U41` fingerprints
webhook payloads rather than checkpointing Kafka offsets; Tarantool product
row `T-U39` is a local-space changefeed, not a Kafka source adapter. Round 2
`M228` is the closest restart proposal, but adds a separate command-journal
API and checkpoint format; `C249` inspects offsets without committing a
consumer position. Materialize I/O `MIO-002` concerns parallel initial
snapshots, not ongoing source consumption. Redpanda `RPD-003` pipelines live
gRPC replication, and FTS has no exact source-consumer owner (`FTS-029` batches
text-index mutations instead).

No MZ-16-specific failed implementation or rejected performance candidate was
found. Keep M228's non-equivalent branch comparison and its stale-restore
failure separate: exact SHA `2ff050bb4d73400c4d88b61a3b95863765c49509` can
make `ChangefeedExactlyOnceConsumer.Restore` replace newer committed
offset/frontier state, so do not retry that implementation unchanged. MZ-16
is an additive, opt-in durability feature, not a behavior-preserving
optimization of a current caller path. See [MZ-16 checkpoint semantics](MZ016_KAFKA_SOURCE_CHECKPOINT.md),
[MZ-16 measurements](BENCHMARK.md#mz-016-durable-kafka-source-checkpoints),
and the [separate M228 review](BENCHMARK.md#defer-m228-exactly-once-source-restart-new-api-contract-001).

### Backlog owner detail: MZ-17 source transaction grouping

Backlog `MZ-17` and Product Idea `M-U19` describe the same additive
cross-relation source transaction envelope. The current owner is
`hatSql.SQLSourceTransactionEnvelope` over
`SQLSourceIngestionCoordinator.IngestEnvelope`: it normalizes source offsets
and relation names, rejects conflicting reuse of a transaction ID, coalesces
concurrent duplicates, and retains the commit marker only after the apply
callback succeeds. Envelope snapshots preserve relation membership. The
callback still owns atomic application and crash-safe idempotency in the
external destination; the coordinator cannot roll back arbitrary external
side effects.

The shared `IngestEnvelope` primitive is used by
`KafkaTableSource.applyKafkaTableBatchLocked` with a single table relation.
The descriptive envelope constructor has only its definition and a test
reference, and no non-test application caller submits a multi-relation
envelope. Backlog `MZ-16` and `CH-46` therefore reuse the one-relation source
primitive, but do not establish a multi-relation production workload. Count
the shared implementation once and keep the multi-relation API's distinct
behavior visible.

Focused tests cover grouping and restore, conflicting IDs and retry after
callback failure, malformed input atomicity, defensive copies, and concurrent
single-flight commit. The saved five-sample comparison is 649.4 ns/op,
649 B/op, and 8 allocations for relation-free ingestion versus 717.9 ns/op,
713 B/op, and 10 allocations for a two-relation envelope (1.11x latency,
1.10x bytes, and two extra allocations). This measures the bounded metadata
cost of added transaction semantics; it is not a behavior-preserving
optimization or evidence of a current multi-relation caller. See the
[M-U19 benchmark](BENCHMARK.md#mu-019-source-transaction-envelopes) and
[envelope contract](MU019_SOURCE_TRANSACTION_ENVELOPE.md).

Engine `MZ-013` checkpoints source offsets with a command-journal sequence,
an adjacent recovery owner. Engine `MZ-017` is the numeric collision for
parallel source hydration/partition restore workers; Materialize I/O `MIO-002`
concerns parallel initial snapshots, not transaction grouping. Round 2 `M227`
coordinates snapshot offsets with the first live frontier, a related but
different cutover boundary. No exact FTS/Tantivy source transaction owner was
found; `FTS-029` batches text-index mutations. No exact Redpanda owner was
found; `RPD-001` batches writes generally, `RPD-003` pipelines ordered live
replication, and `RPD-004` reconciles durable remote fragments.

No MZ-17-specific failed implementation or rolled-back optimization was
found. The unstable restore-worker calibration recorded for Engine `MZ-017`
is a numeric collision and must not be attributed to this row. MZ-17/M-U19 is
an additive transaction contract and is excluded from the eligible
behavior-preserving optimization count.

### Backlog owner detail: MZ-18 source freshness wait

Backlog `MZ-18` extends the stale-source rejection already owned by Engine
`MZ-007` with an explicit, opt-in wait policy in
`hatSql.SQLQueryOptions`. With `RequireSourceFrontier` enabled and a
non-positive wait timeout, the existing one-check reject path remains in
place. A positive timeout polls only `NotReady` and `Behind` results until the
required frontier arrives, the context is cancelled, or the deadline expires;
missing frontier support and other resolver errors still return immediately.
The option is applied to materialized execution, row streaming, offset
pagination, and keyset pagination. No non-test in-repository caller configures
the wait option.

Focused tests cover progress from stale to fresh and from unready to ready,
timeout, context cancellation, the unchanged one-check default, and keyset
pagination. The saved ready-path five-sample medians are 4,749 ns/op for the
default check and 4,628 ns/op with waiting enabled, with identical 4,912 B/op
and 29 allocations. This difference is within benchmark noise; the benchmark
does not include a real wait. Actual stale-source polling intentionally adds
latency. The feature is an additive availability policy, not a
behavior-preserving speedup. See the [MZ-18 benchmark](BENCHMARK.md#mz-018-source-frontier-wait)
and [wait contract](MZ018_SOURCE_FRONTIER_WAIT.md).

Product `M-U15` reports one-call source lifecycle/frontier status and `M-U04`
publishes multi-source snapshots; both are adjacent, not query-level waiting.
Backlog `CH-18` reports projection refresh lag/failure, while `MZ-43` reports
per-operator lag metrics. Round 2 `M209` exposes monotone logical frontiers;
`M210` and `M211` define historical or bounded reads, and `C204` carries
idempotency metadata through refresh. None implements this wait policy.
Engine `MZ-002` gates a fixed-source snapshot, while Engine `MZ-018` is the
unrelated compute/storage separation row and a numeric collision. Materialize
I/O `MIO-002` parallelizes initial snapshots, not live query freshness.
No exact FTS/Tantivy or Redpanda freshness-wait owner was found; Redpanda
`RPD-019` schedules skewed partition work rather than delaying a query for a
source frontier.

No MZ-18-specific failed or rolled-back optimization attempt was found. Keep
the Engine `MZ-018` compute-pool measurements and failure history attached to
that different owner. Exclude MZ-18's opt-in wait behavior from the eligible
behavior-preserving optimization count.

### Backlog owner detail: MZ-19 Kafka source pause/resume lifecycle

Backlog `MZ-19` adds explicit pause/resume state to the same opt-in
`hatSql.KafkaTableSource` and `KafkaTableSourceCheckpointStore` family as
Backlog `CH-46` and `MZ-16`. A source starts running; `Pause` gates new batch
ingestion, and `Resume` reopens it. Successful transitions advance a
generation, repeated pauses preserve the first reason, and the lifecycle is
part of the checkpoint snapshot. Durable pause/resume commits the lifecycle
and the full source snapshot together and restores the prior lifecycle when
the store commit fails. Old snapshots without lifecycle state restore as
running. Count the shared Kafka source/checkpoint implementation once while
keeping this source-specific lifecycle contract distinct.

The public `Pause` and `PauseWithCheckpoint` methods have definitions and
test/benchmark references but no non-test in-repository application caller.
Focused tests cover pause/resume ingestion gating, idempotent repeated pause,
snapshot restore and validation, failed durable checkpoint rollback, and
unsafe reason rejection. The saved in-memory Pause+Resume median is
84.92 ns/op with zero bytes and allocations. It measures an explicit operator
transition, not the default running path; durable transitions pay the full
MZ-16 checkpoint-copy cost. This additive lifecycle feature has no matched
current-path optimization result. See the [MZ-19 measurements](BENCHMARK.md#mz-019-durable-kafka-source-lifecycle-state)
and [lifecycle contract](MZ019_KAFKA_SOURCE_LIFECYCLE.md).

Product `M-U01` persists generic connector lifecycle snapshots and `M-U42`
stores opaque connector pause/resume offsets with callback ordering. They are
related lifecycle capabilities with separate `ConnectorRegistry` ownership;
MZ-19 stores Kafka table rows, offsets, replay markers, and its local running
state. Product `M-U22` is the separate retry journal. Round 2 `M228` adds a
command-journal restart API, and `M230` adds changefeed backpressure with a
different acknowledgement contract. Engine `MZ-013` owns command-journal
source checkpoints; Engine `MZ-019` is a numeric collision for per-cluster
resource isolation. Materialize I/O `MIO-002` covers initial snapshots, not
live connector lifecycle. No exact FTS/Tantivy or Redpanda pause/resume
owner was found; Redpanda `RPD-002`/`RPD-012` concern remote-work windows and
partition fairness, not pausing a Kafka table source.

No MZ-19-specific failed or rolled-back optimization attempt was found. Keep
M228's separate stale-restore no-retry finding attached to M228, not to the
Kafka lifecycle state. MZ-19 is an opt-in behavior capability, not an eligible
behavior-preserving optimization.

## Round 2 M217/M218 — point-lookup arrangement and planner

These two Round 2 rows form one opt-in SQL point-lookup family: M217 maintains
complete result rows by point key, and M218 supplies an advisory choice between
that arrangement and a scan. Keep the index and planner responsibilities
distinct, but do not count the planner's timed lookup as a second independent
production-path optimization.

| Round 2 row | Engine Ideas | Inspiration Backlog | Product Idea Gaps | FTS/Tantivy and Redpanda | Current primary, evidence, and deduplication |
| --- | --- | --- | --- | --- | --- |
| `M217` complete-row point-lookup arrangement | No exact Engine row. `MZ-032` is an arrangement cost model and `MZ-045` reuses plan metadata; neither owns the retained differential-view rows. | `TR-21`/`TR-21a` build online `MaterializedSource` equality indexes and `TR-22` verifies rebuilds. These share index lifecycle work, but not M217's differential view-result arrangement. | No exact row. `T-U15` catalogs named-space index declarations, `T-U16` is a typed row engine with ID-to-slot lookup, and `T-U24` tracks conditional-index readiness; all leave distinct ownership or SQL integration boundaries. | No exact FTS/Tantivy row: `FTS-002` and `FTS-039` concern token-posting intersection/union choices, not complete SQL result rows. Redpanda `RPD-010` concerns byte ranges in remote SST objects, not row-key lookup. | Current `master` contains `hatSql.IncrementalPointLookup` in exact commit `a44555abb89144eced4f7f962a163a80100e77f9`; no non-test constructor caller was found. The saved 10,000-row/156-match lookup median is 283,819 ns/op for full scan and 100,450 ns/op for the maintained arrangement (2.83x lower latency), with 14.8% more bytes and one extra allocation; building the index costs 13,572,911 ns/op and 7,467,850 B/op. This is an opt-in component comparison, not an existing SQL-path gain. See [M217 benchmark](BENCHMARK.md#m217-complete-row-point-lookup). |
| `M218` point-lookup planner selection | `MZ-032` supplies the shared arrangement-cost-model substrate; `MZ-045` caches/reuses arrangement plan metadata. Neither wires this point-lookup advisory into execution. | `TR-30`/`TR-31` own the current SQL equality-index estimates, choices, and explainable fallback path. M218 is a separate caller-driven point-arrangement advisory and has no executor caller; do not count the same lookup workload twice. | `M-U11` advises on arrangement reuse and `M-U12` adds arrangement annotations to EXPLAIN. They are adjacent advisory/diagnostic owners, not this point-lookup-versus-scan execution choice. | No exact FTS/Tantivy owner. `FTS-002` and `FTS-039` explicitly separate M218's planner choice from posting intersection order and Boolean-union shape. Redpanda `RPD-010` remains remote-object byte-range I/O, not a SQL row planner. | Current `master` contains `hatSql.PlanSQLPointLookup` in exact commit `795ad4aaefc46e21b0749f05f0770fe0a5672e39`, which depends on M217; no non-test planner caller was found. The saved 10,000-row benchmark is 272,724 ns/op for always-scan and 94,425 ns/op for plan-plus-M217-lookup (2.89x lower latency), with 15.3% more bytes and three extra allocations; planner-only over 32 candidates costs 7,431 ns/op, 9,832 B/op, and four allocations. These are opt-in component results, not a current SQL-query gain. See [M218 benchmark](BENCHMARK.md#m218-point-lookup-planner-selection). |

The exact M217/M218 SHAs reviewed in CP1990/CP1993 (`75ace91bc722abc7552092c5b236476a8e44f2c3` and `cb457f4ad0c16ba39333a25a89a67149875ae42b`) are not ancestors of current `master`; do not retry those proposals unchanged. The distinct M094 source SHAs listed in the table are first-parent ancestors and already published. CP2347/CP2348 describe those M094 SHAs as rejected during branch review, so preserve those entries as historical review notes while treating the verified current ancestry as publication state. No implementation, code test, or benchmark was run for this reconciliation.

## Materialize I/O — supplementary out-of-core screen

### MIO-001 — application-managed buffer pool for out-of-core arrangement data

The [Materialize out-of-core design article](https://materialize.com/blog/materialize-out-of-core/), dated 2026-09-29, describes moving from kernel paging to an application-managed buffer pool. Its proposed layout uses relocatable, pointer-free column data, keeps the latency-sensitive trie spine resident, and batches cold bulk-data reads through a completion-based interface. The article describes work in progress and planned system changes, not a drop-in optimization to an existing Hatrie call path.

The closest existing owners are Engine MZ-029 and MZ-017. `SpillableArrangement` already provides an opt-in hot-payload limit, cold point reads, explicit compaction, and a checksummed spill segment, but repository search found no non-test caller. The recorded 4,096-key comparison measured cold reads at 975 ns/op versus 94.06 ns/op in memory (10.4x slower) and 288 versus 256 B/op. That demonstrates a memory-capacity tradeoff, not a current-path latency gain. MZ-017 covers partitioned snapshot and Pebble hydration workers; it does not provide managed live-data residency or batched arrangement lookups.

The later [Materialize v26.55.0 release notes](https://materialize.com/docs/releases/#v26-55-0), published to Cloud on 2026-12-17 and Self-Managed on 2026-12-18, report the buffer pool for materialized views that spill to disk. The Cloud-only TPC-H `lineitem` scale-factor-150 workload is about 900 million rows; the release reports first-hydration time reductions of 35–58% and rehydration reductions of 62–75%, while in-memory views hydrate at about the same speed. The pool also adapts its memory budget to cluster pressure; a well-compressing upsert source used 5–14% more peak memory in the reported tests. These are Materialize measurements, not Hatrie results. They strengthen the source evidence for MIO-001 and expose a memory tradeoff, but do not create a second row or make Hatrie's opt-in `SpillableArrangement` a current-path optimization.

Adding a general buffer pool or completion-based lookup interface would introduce new residency and caller semantics. It is therefore ineligible for the current behavior-preserving optimization scope. Keep MIO-001 as one supplementary source idea for a future explicit out-of-core feature; do not count it among the five primary catalogs, the 668 core source rows, or eligible current-path optimizations. Do not retry the existing disk-resident MZ-029 index branch unchanged; its missing-base and 15.1x slower repeated-read disposition is recorded in `GOAL_PROGRESS.md` and `BENCHMARK.md`.

### MIO-002 — parallel initial-source snapshots across independent partitions

The current [Materialize ingestion documentation](https://materialize.com/docs/ingest-data/) describes initial snapshots as an atomic write to storage at one ingestion timestamp. It parallelizes PostgreSQL and MySQL snapshots by table, further partitioning eligible tables, and Kafka snapshots by topic partition; SQL Server snapshots remain single-worker. This is a distinct I/O pattern from MIO-001's managed hot/cold residency.

Hatrie already has the nearest behavior in `HatTrie.applyPartitionedSnapshotFile` and its partitioned persistence restore path: records are routed by deterministic local partition through a bounded worker pool, and a failed load rolls back before the staged generation is published. `SnapshotRestoreWorkers` defaults to automatic sizing from `GOMAXPROCS`, clamped to the partition count. Coverage includes worker configuration, snapshot atomicity, and rejected-stage rollback in [`snapshot_restore_workers_test.go`](hat/hatCache/snapshot_restore_workers_test.go) and [`snapshot_test.go`](hat/hatCache/snapshot_test.go); the representative benchmark is [`BenchmarkLocalPartitionRestore100k`](hat/hatCache/local_partition_restore_benchmark_test.go) with results recorded under [MZ-017](BENCHMARK.md#mz-017-bounded-partition-restore-workers).

The 100,000-value, 16-partition benchmark's three unpaired samples have medians of 112.64 ms for automatic sizing and 100.52 ms for one worker; two workers measured 125.25 ms, four 113.20 ms, eight 118.87 ms, and sixteen 114.83 ms. The results are storage- and host-dependent and do not establish a stable default change. Because the bounded partitioned restore path already exists, MIO-002 is deduplicated under MZ-017 and adds no new implementation candidate or eligible optimization. Keep the current default and exact rollback/publication behavior; do not infer a gain from Materialize's external-source snapshot topology.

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
| `T-U08` snapshot plus exact WAL coordinate | Engine `TT-007`; `TT-011` (adjacent restore cutoff); Backlog `TR-10`; Round 2 `T206` (adjacent) | T-U08 and TT-007 share exact snapshot/journal-coordinate metadata. TT-011 consumes a requested upper sequence to restore an earlier point; it is adjacent restore scope, not snapshot/WAL joining. T-U08's online manifest and verifier do not perform the join; catch-up, transfer, and topology activation belong to T-U09/TT-007. |
| `T-U09` snapshot-plus-WAL join bootstrap | Engine `TT-006`, `TT-007`; Backlog `TR-03`, `TR-10`; Round 2 `T206`, `T214` (adjacent direct stream API) | Direct snapshot/bootstrap overlap with TT-007 and T206. Current primary already serves and pulls remote snapshots; the serving path syncs a temporary file, while the receiver stages, validates, and atomically renames its temporary file before WAL catch-up. T214's `HatTrie` reader/writer API is absent from current primary and is not used by those callers. Keep continuous hot-standby replay (`TT-006`) and the promotion catch-up barrier (`TR-03`) distinct from T-U09's bounded join state machine, restart checkpoint, and caller-owned transfer/publication. See the [T214 reassessment](#round-2-t214--streamed-snapshot-transfer). |
| `T-U10` journal-wide synchronous write quorum | Engine `TT-004`; Backlog `TR-02`; Round 2 `T201` | These share `JournalWriteQuorum`; T201 adds a per-space policy selector and TR-02 covers public write-quorum integration. Count the quorum primitive once while preserving the distinct per-space selection, transport, durability, and caller-integration gates. |
| `T-U11` per-space conflict policy | Engine `T056`; Backlog `TR-06`; Round 2 `T210`, `T229` (open) | `TR-06` is the same bounded `ConflictPolicyRegistry` and `T056` supplies deterministic conflict ordering, so count the registry once. It is not wired into the current replication write path; its default/priority medians are 17.02/22.10 ns versus 2.624 ns for the direct LWW resolver, all with zero allocations. Open `T210` master-master context and `T229` before-replace hooks are additional integration contracts, not present optimizations. See [benchmark history](BENCHMARK.md#t-u11-per-space-conflict-policy) and [caller audit](GOAL_PROGRESS.md#L16108). |
| `T-U12` automatic failover workflow | Engine `T057`, `T059`, `T067`; `TT-003` (adjacent route cache); Backlog `TR-01`, `TR-03`; Round 2 `T202`–`T204` | These cover complementary stages of failover safety: leader election, lease/fencing, caught-up promotion, supervised override, and read-only admission. T-U12 validates observations/quorum and proposes a deterministic candidate; consensus transport, old-source fencing, and topology publication remain caller-owned. TT-003 separately caches stable-key routes and suppresses reported failures, but does not elect or publish leaders, dial/retry, or infer health. The non-test Go search found the constructor only at its definition; no in-repository callsite was found. Five-sample lookup median is 12.35 ns/op versus 7.868 ns/op for a static scan (1.57x slower; zero allocations on both), so it is not a current-path optimization. Earlier exact commit `b22f5c5dba9af4c6f1f8347a0680dd86041f21fc` was rejected before application for lacking a production route caller; an older `PeerRouteCache` candidate was rolled back for unbounded key state and ~225x raw-selection CPU. Do not retry either route-cache candidate unchanged. T-U12's default-off policy evaluation is 84.53 ns against a 0.482 ns eligibility lower-bound control, not an end-to-end speedup. See [TT-003 guide](TT003_FAILOVER_ROUTE_CACHE.md), [TT-003 benchmark](BENCHMARK.md#tt-003-failover-route-cache), [CP1752](GOAL_PROGRESS.md#checkpoint-cp1752--tt-003-route-cache-rejected-from-optimization-scope--2026-11-16), [CP784](GOAL_PROGRESS.md#checkpoint-cp784--round67-route-cache-rejected-and-rolled-back-2026-11-12), and [T-U12 benchmark history](BENCHMARK.md#tu12-automatic-failover). |
| `T-U13` durable cluster membership | Engine `T053`–`T055`; Backlog `TR-01`, `TR-03`; Round 2 `T206`, `T207` (same journal), `M225` (implemented local lease), `M226` (open, adjacent) | T-U13 and T207 share `hatTopology.MembershipJournal`; T207 adds fenced eviction/rejoin records to that membership history. Bootstrap and catch-up rows describe surrounding recovery stages. M225's local shard lease is a separate ownership primitive; M226 concerns durable consensus metadata. Neither provides this journal API. Consensus authorization, cross-node quorum, and retention beyond the configured window remain outside the journal. See [benchmark history](BENCHMARK.md#t-u13-durable-cluster-membership) and [duplicate-journal rejection](GOAL_PROGRESS.md#L34368). |
| `T-U14` VShard bucket map and migration | Engine `TT-001` automatic target balancing feeds this same migration owner; `T072`–`T075` are earlier/deferred variants. Backlog `TR-49` is adjacent; Round 2 `M225` (implemented local lease, adjacent), `M226` (open, adjacent); Redpanda `RPD-019` (adjacent) | `hatTopology.PlanAutomaticBucketRebalance` deterministically balances shard primaries and emits the existing `PlanBucketMigrations` plans; it does not transfer data or publish ownership. A non-test search found only its definition, no caller. `tt001_automatic_rebalance_test.go` covers balancing, move/maintenance limits, invalid topology, and no-op fencing. The five-run guide benchmark reports precomputed-target planning at 2.519–2.693 ms, 3,295,986–3,296,086 B/op, 21,994–21,995 allocs/op, versus automatic target generation plus planning at 2.169–2.294 ms, 3,350,463–3,350,612 B/op, and 22,399–22,400 allocs/op. Since these cases do different work, the lower time is not a comparable speedup; this remains an opt-in control-plane capability without a current-path optimization result. M225 provides local shard exclusion/fencing, M226 concerns durable consensus metadata, TR-49 migrates queue partitions, and RPD-019 schedules work across skewed partitions; none owns this topology planner. FTS-025's replica preference is cache locality, not bucket placement. The separate T-U14 planner costs 2.02x CPU, 1.34x bytes, and 2.81x allocations versus a bare bucket diff; its duplicate coordinator proposal was rejected and must not be retried unchanged. No TT-001-specific failed candidate attempt was found. See [TT-001 measurements](TT001_AUTOMATIC_BUCKET_REBALANCE.md#benchmark), [T-U14 benchmark history](BENCHMARK.md#t-u14-vshard-bucket-migration), and [T-U14 disposition](GOAL_PROGRESS.md#L42730). |
| `T-U15` named space catalog | Engine `C154b`; Backlog `MZ-48`, `TR-46`; Round 2 `T228` (open) | `C154b` applies validated named-space DDL atomically, and MZ-48 persists migrations of the same `SpaceCatalog` metadata. TR-46 negotiates schema/DDL capabilities and T228 proposes compatible tuple versions; neither supplies T-U15's named definitions, constraints, or index declarations. SQL/index construction and row-format migration remain caller-owned. See [catalog measurements](BENCHMARK.md#t-u15-named-space-catalog). |
| `T-U16` selectable memtx-style row engine | Engine `T002`; Backlog `TR-12`; Round 2 `T215` (adjacent per-space selector); Redpanda `RPD-005` (adjacent) | T-U16 is the typed slot/index row table; T215 instead adds an immutable per-space selector over a byte-value map and an LSM-style table. The T215 `Space` API is absent from current primary, and its Vinyl-style snapshot persistence remains caller-owned; it does not select an on-disk durability engine. TR-12 plans movement of storage parts and does not provide row-engine selection. RPD-005's sorted historical ranges are not a mutable in-memory row engine. The opt-in T-U16 Memtx table scans 6.49x faster than the locked-map control but point lookup is 1.50x slower; construction is 2.10x slower and allocates 1.78x the bytes and 21 versus 17 allocations. This is workload-specific, not a general speedup. T215's wrapper point put/get is 1.11x slower than a locked/copying map; see the [T215 reassessment](#round-2-t215--per-space-storage-policy) and [T-U16 benchmark history](BENCHMARK.md#t-u16-selectable-memtx-style-row-table). |
| `T-U17` selectable vinyl-style LSM engine | Engine `T002`, `T014a`, `T015a`; Backlog `TR-12`–`TR-14`; Round 2 `T215` (adjacent per-space selector), `T216` (deferred); Redpanda `RPD-004`, `RPD-005` (adjacent) | T002 supplies the existing Pebble-backed durable LSM path. T014a caps queued compaction bytes and T015a caps remote-part loaders; neither provides an embedded LSM. TR-13 schedules caller-supplied compaction debt and TR-14 adds optional Bloom filters, also distinct from T-U17's per-space Vinyl engine. T215 selects between memtx and this LSM-style primitive but its `Space` wrapper is absent from primary and leaves snapshot persistence with callers. RPD-004/005 concern remote object-run layout, not embedded sorted runs. Current opt-in `LSMTable` benchmarks show 36.8x slower point reads and 1.30x slower hot upserts than map controls; do not present it as a general cache optimization. T216's separate deferred scheduler has no current caller and its full write-plus-compaction cycle is 1.19x slower; see the [T216 review](#round-2-t216--vinyl-style-run-compaction-scheduling) and [exact-SHA record](BENCHMARK.md#defer-t216-deferred-compaction-no-end-to-end-gain-001). The sealed-run branch candidate is separately rejected for missing prerequisites and read cost; do not retry unchanged. See the [T215 reassessment](#round-2-t215--per-space-storage-policy), [T-U17 benchmark history](BENCHMARK.md#t-u17-selectable-vinyl-style-lsm-table), and [rejection](GOAL_PROGRESS.md#L42641). |
| `T-U18` explicit volatile cache engine | Backlog `CH-08`; Redpanda `RPD-015`, `RPD-018` (adjacent) | T-U18 is a generic bounded key/value LRU with lazy TTL. CH-08 and RPD-015 cache whole remote parts and do not provide its key/value semantics; RPD-018 shares a per-instance remote-cache budget rather than a generic volatile engine. Current hot `Get`/`Set` are 2.25x/1.64x slower than a plain map, with zero timed allocations; keep this as an opt-in capability, not a speedup. See [benchmark history](BENCHMARK.md#t-u18-volatile-cache) and [matched-control correction](GOAL_PROGRESS.md#L33388). |
| `T-U19` durable tuple field-operation journal | Engine `C036`, `T033`, `T042`, `T055`; Backlog `CH-10`, `MZ-20`; Round 2 `T206` (adjacent) | These share durable replay, idempotency, or checkpoint concerns, but T-U19 records bounded tuple `SET`/`SPLICE`/`ADD` operations and applies them atomically; command journals, SQL mutation tokens, sink checkpoints, and replica bootstrap use different owners and recovery identities. Its in-memory append is 7.2x slower than direct tuple mutation and adds 678 B/6 allocations; file-backed durability is an explicit recovery cost, not a default-path optimization. A second stateful-journal candidate was rejected as duplicate; do not retry unchanged. See [benchmark history](BENCHMARK.md#t-u19-durable-tuple-field-operation-journal) and [duplicate disposition](GOAL_PROGRESS.md#L33759). |
| `T-U20` online space upgrade | Engine `C154`, `C155`; Backlog `MZ-46`, `MZ-48`, `TR-46`; Round 2 `T228` (open) | T-U20 converts per-record formats with dual-format reads and bounded batches. C154/MZ-46 coordinate replica or dataflow schema rollout, MZ-48 migrates catalog manifests, C155/TR-46 gate protocol compatibility, and T228 covers tuple schema versions; these are related migration boundaries, not the row-conversion engine. Current hot `Get`/`Set` are 1.77x/2.16x slower than map controls. A prior conversion benchmark compared unlike setup paths and is not valid evidence; see [current benchmark](BENCHMARK.md#t-u20-online-space-upgrade) and [comparison warning](GOAL_PROGRESS.md#L37477). |
| `T-U31` fiber channels and conditions | `TR-40` cancellation propagation into fibers | Related, not duplicate: T-U31 supplies scheduler-owned bounded channels and park/wake coordination; TR-40's adopted portion propagates caller or pool-shutdown cancellation/deadlines through peer-pool and compact-session calls. The coordination primitive and request-lifecycle propagation have separate owners and costs. See [T-U31](TU31_FIBER_CHANNELS_AND_CONDITIONS.md), [peer-pool cancellation](PEER_CALL_CANCELLATION.md), and [compact-session cancellation](T240_COMPACT_REQUEST_CANCELLATION.md). |
| `T-U32` fiber-local storage | `TR-39` fiber-local allocation pools and context | Direct overlap on fiber-local context: `T-U32` already implements opt-in, generation-safe `hatFiber.Local[T]`. Its repeated Set/Get benchmark is 1.27x faster than a preallocated map with zero allocations, while setup at 64 slots is 1.48x slower. This does not measure replacing `sync.Pool`; there is no non-test `NewLocal` caller or matched pool workload. Keep only the allocation-pool residual parked until a named production hot path and lifecycle/memory gate are identified. See [T-U32](TU32_FIBER_LOCAL_STORAGE.md), [TR-39 source table](INSPIRATION_BACKLOG.md#tarantool-58-candidates), and [benchmark history](BENCHMARK.md#t-u32-fiber-local-storage). |
| `T-U33` function grants | `TR-47` role and object-grant authorization | Adjacent, not duplicate: T-U33 adds an optional function-identity selector to `RoleCatalog`; TR-47 adds an optional cache-object/SQL-source selector to `Policy.AuthorizeObject`. These constrain different authorization dimensions and expose separate APIs. The recorded selector benchmarks measure security-feature overhead, not optimization wins. See [T-U33](TU33_FUNCTION_GRANTS.md), [TR-47](TR047_OBJECT_GRANTS.md), and [TR-47 benchmark history](BENCHMARK.md#tr-047-object-scoped-rbac-grants). |
| `T-U34` per-space WAL sync policy | Backlog `TR-07`; Round 2 `T211` (overlapping WAL sync-policy surface) | Related, not duplicate: TR-07 changes the group-commit collection window under queued-writer pressure; T211 proposes configurable sync modes and reporting, overlapping T-U34's named-space periodic/immediate/disabled policy surface. Current primary's opt-in `SpaceSyncPolicyRegistry` has no non-test writer caller and does not wire into append/`fsync`; its lookup benchmark is 1.80x slower than a direct-map control and the clean end-to-end baseline could not compile. T211's exact branch SHA `0ae8e6aa7d4a10b2f4315bd0a9698763b529d86e` was rejected before tests because disabled sync changes the crash-loss window. Its branch benchmark used a no-op sync hook; prior current-primary sync-policy workloads had 2.57%, 6.26%, and 5.35% regressions, which are retry gates rather than measurements of that SHA. Engine `TT-004`/Product `T-U10` cover journal write quorum, not sync-mode selection; Redpanda `RPD-022` is an adjacent durability-timing exclusion, and no exact FTS counterpart was found. Count T-U34 and T211 as one policy surface, not a behavior-preserving speedup. See [TR-07 benchmark history](BENCHMARK.md#tr-007-adaptive-wal-group-commit), [T-U34 benchmark history](BENCHMARK.md#t-u34-per-space-wal-sync-policy-registry), and [T211 rejection record](BENCHMARK.md#rej-t211-configurable-wal-sync-repeats-durability-tradeoff-001). |
| `T-U35` WAL encryption and key rotation | `TR-08` WAL encryption and key-rotation metadata | Exact overlap: both rows refer to the same opt-in authenticated AES-GCM journal-frame implementation, key IDs, mixed legacy compatibility, keyring rotation, and encrypted checkpoint installation in [TR-08](TR008_WAL_ENCRYPTION.md). Count this implementation once; its crypto cost is a security tradeoff, not a behavior-preserving speed optimization. See [TR-08 benchmark history](BENCHMARK.md#tr-08-wal-encryption-and-key-rotation). |
| `T-U36` snapshot rotation policy | `TR-09` incremental snapshot chains; Round 2 `T213` (adjacent periodic snapshot worker) | Related, not duplicate: TR-09/TT-008 provide content-addressed chain creation and safe chain/count-retention planning; T-U36 adds optional time/journal-delta cadence and unique-byte retention around the existing repository writer. T213 adds a background snapshot worker and checksum-manifest publication. Current `BackupRotationPolicy` and `CreateIncrementalBackupRepositoryIfDue` have no non-test caller; no T213 scheduler API is present on primary. T213's branch-only three-sample comparison reports 1.19x time, 1.05x bytes, and +22 allocations while doing extra manifest work; it is not a current-path optimization result. See the [T213 crosswalk](#round-2-t213--scheduled-snapshot-checkpoints), [T-U36](TU36_SNAPSHOT_ROTATION.md), [TR-09 source table](INSPIRATION_BACKLOG.md#tarantool-58-candidates), [T-G22 chain planner](T22_INCREMENTAL_BACKUP_CHAIN.md), [TT-008](TT008_INCREMENTAL_SNAPSHOT_CHAINS.md), and [T-U36 benchmark history](BENCHMARK.md#t-u36-snapshot-rotation-policy). |
| `T-U37` replica applier throttling | `TR-50` rate-aware WAL and replication backpressure; Round 2 `T212` (adjacent WAL segment retention) | Related, not duplicate: T-U37 paces ordered replica apply batches by entry rate; TR-50 admits asynchronous replication jobs by estimated resident bytes and retains durable jobs in the outbox when the byte budget is full. T212's per-replica acknowledged WAL cursor is a separate segment-retention contract; it does not provide apply pacing or outbox byte admission. See the [T212 retention crosswalk](#round-2-t212--replica-ack-wal-retention), [T-U37](TU37_REPLICA_APPLIER_THROTTLE.md), and [TR-50](TR050_REPLICATION_BYTE_BACKPRESSURE.md). |
| `T-U38` conflict introspection stream | `TR-06` conflict-resolution hooks; `TR-48` audit sampling/export | Related, not duplicate: TR-06 selects conflict outcomes and TR-48 samples or exports audit events; T-U38 keeps bounded, digest-only conflict decision history with replay and snapshots, without changing resolution policy or providing audit export. CIF1 snapshot encode/decode is 6.36x/21.0x faster and 2.47x smaller/26% fewer allocations than JSON, but explicit recording costs 13.1x direct resolution and is paid only when diagnostics are requested. This is a diagnostic codec result, not a replication throughput win; no in-repo production caller was found. The separate T-U38 owned-string-arena v1/v2 A/A was closed for unstable controls; do not retry it unchanged ([closure](GOAL_PROGRESS.md#L49545)). See [T-U38](TU38_CONFLICT_INTROSPECTION.md), [TR-06](CONFLICT_POLICY.md), [TR-48 source table](INSPIRATION_BACKLOG.md#tarantool-58-candidates), and [benchmark history](BENCHMARK.md#t-u38-conflict-introspection-stream). |
| `T-U39` space-level changefeed | Backlog `TR-42` streaming cursors with backpressure; Round 2 `C249` (adjacent) | Related, not duplicate: T-U39 is a typed in-process feed with schema identity, payload-copy isolation, bounded event replay, and consumer checkpoints. TT-040 instead streams committed journal records for an exact key with global journal sequences; MZ-010 adds journal-tail and SQL subscriptions, while TR-42 covers ordered cursors. C249 adds a bounded one-shot snapshot over this feed but creates no subscriber or checkpoint and cannot replace subscription replay. Its 1.51x timing compares unlike operations, and the API has no in-tree non-test caller; this is not evidence that an existing path became faster. The T-U39 benchmark costs 110.6 ns/op, 32 B, and two allocations to publish without subscribers versus a 1.019 ns direct-append control; one subscriber costs 230.3 ns/op, 64 B, and four allocations. This optional feature does not make the append path faster, and no in-repo production caller was found. See [T-U39](TU39_SPACE_CHANGEFEED.md), [C249](C249_OFFSET_INSPECTION.md), [TT-040](TT040_SPACE_CHANGEFEED.md), [MZ-010 source row](ENGINE_IDEAS.md#L95), [TR-42 source table](INSPIRATION_BACKLOG.md#tarantool-58-candidates), and [benchmark history](BENCHMARK.md#t-u39-named-space-changefeed), [C249](BENCHMARK.md#c249-kafka-style-offset-inspection). |
| `T-U40` tuple format version negotiation | `TR-20` versioned tuple boundaries; `TR-46` schema and DDL discovery protocol | Related, not duplicate: T-U40's HTF1 advertises tuple name, version, and physical-shape fingerprints and chooses an exact common format; TR-20's HTV1 validates a tuple's logical schema version at a boundary, while TR-46's HSD1 advertises protocol, schema, and DDL capabilities. HTF1 marshal/unmarshal measured 4.5x/24.6x faster than JSON for the same values, but this is a codec/control-plane comparison, not an end-to-end or existing tuple-path speedup; no non-test caller of the capability exchange was found in current-primary source. The API remains opt-in and does not alter existing tuple validation or peer sessions. See [T-U40](TUPLE_FORMAT_NEGOTIATION.md), [TR-20](TR020_VERSIONED_TUPLE.md), [TR-46](TR046_SCHEMA_DDL_DISCOVERY.md), [TR-20 benchmark history](BENCHMARK.md#tr-20-versioned-tuple-boundaries), and [TR-46 benchmark history](BENCHMARK.md#tr-46-schema-and-ddl-discovery-protocol). |
| `T-U41` snapshot-consistent iterator cursors | `TR-42` streaming cursors with backpressure | Direct implementation overlap: T-U41 names the existing zero-copy `OrderedIndex.SnapshotCursor`, which TR-42 already lists among its adopted cursor primitives; count this implementation once. The generic net.box cursor protocol remains unimplemented. The snapshot cursor's small-vector seek fast paths measured 1.06x–1.29x faster for one- and two-entry cursors with zero allocations before and after; larger vectors retain `sort.Search`. See the [cursor implementation](hat/hatDataStructure/ordered_snapshot_cursor.go), [cursor tests](hat/hatDataStructure/ordered_snapshot_cursor_test.go), [TR-42 source table](INSPIRATION_BACKLOG.md#tarantool-58-candidates), and [seek benchmark history](BENCHMARK.md#ordered-snapshot-cursor-seek-fast-paths). |
| `T-U42` cursor `after` pagination contract | `TR-28` SQL keyset resume tokens; `MZ-24` resumable TAIL cursor tokens; `TR-42` streaming cursors with backpressure | Direct existing-capability overlap with TR-42: its adopted portion already includes signed cursor pagination, while the generic net.box cursor protocol remains open. T-U42's HPT1 codec binds an opaque key to caller-supplied namespace/schema and expiry; TR-28 signs a SQL cursor carrying query/partition state, and MZ-24's HCT1 journal cursor binds a sequence to journal identity and uses compaction/secret rotation for invalidation without its own expiry. MZ-24 uses `hatDataStructure.CursorTokenCodec` in the monitoring caller; the separate `hatPagination.Codec` has no current-primary non-test caller, but preserve both public APIs because their token payloads and expiry contracts differ. T-U42's binary encode/decode medians are 307/313 ns with five allocations; URL-safe forms are 445/405 ns with seven/six allocations. Its 272 ns unsigned JSON encoder baseline is not comparable for authentication, expiry, or pagination correctness. Prior HMAC-state pooling already reduced binary encode/decode from about 750/698 ns and 11/10 allocations to 307/313 ns and five/five allocations. The older T-U42 benchmark's approximately 673 ns, nine-allocation results measure the separate HCT1 `hatDataStructure.CursorTokenCodec`, not a baseline for the later HPT1 `hatPagination.Codec` results. The separate streamed `EncodeText` candidate failed its allocation gate (8 versus 7 allocations), and the stack `DecodeText` candidate failed (9 versus 6); do not retry either unchanged ([encode closure](GOAL_PROGRESS.md#L3272), [decode closure](GOAL_PROGRESS.md#L3249)). The caller still owns strict ordering and applying the decoded key. See [T-U42](TU42_CURSOR_TOKENS.md), [TR-28](TR028_AUTHENTICATED_KEYSET_TOKENS.md), [MZ-24](MZ024_JOURNAL_CURSOR.md), [journal cursor implementation](hat/hatCache/journal_cursor.go), [TR-28 benchmark history](BENCHMARK.md#tr-028-authenticated-sql-keyset-cursor-tokens), [MZ-24 benchmark history](BENCHMARK.md#mz-024-signed-journal-tail-cursors), [the earlier HCT1 benchmark](BENCHMARK.md#t-u42-cursor-pagination-token), and [the HPT1 benchmark](BENCHMARK.md#t-u42-cursor-continuation-tokens). |
| `T-U43` per-space memory quotas | Engine `CH-029` (related); Backlog `TR-50` rate-aware WAL and replication backpressure | Related, not duplicate: T-U43 reserves caller-declared logical bytes for one named storage space; [CH-U24](PRODUCT_IDEA_GAPS.md#L46) charges typed-table rows during mutations, [C231](C231_MEMORY_ADMISSION.md) budgets queued/in-flight work by workload class, and TR-50 admits estimated replication-job bytes. [TT-033](TT033_FIBER_QUOTAS.md) limits retained fibers and cooperative steps, while CH-029's `SQLQuotaRegistry` limits query count, result bytes, and elapsed time; these are different resources and owners. `SpaceMemoryQuota` has no current-primary non-test caller, so no storage integration or production speedup is evidenced. Its feature-doc microbenchmark measures direct reserve/release at 4.33 ns and registry lookup plus reserve/release at 29.08 ns, both zero allocation; these are API costs, not a before/after win. The declared-byte estimate does not account for all heap/RSS, and the default path does no work because existing code does not use the API. The namespace-policy API in [QUERY_QUOTA.md](QUERY_QUOTA.md) is separate from the caller-keyed sliding-window registry in [SQL_QUOTAS.md](SQL_QUOTAS.md). See [T-U43](SPACE_MEMORY_QUOTA.md), [CH-U24 design](CHU24_TYPED_TABLE_MEMORY_BUDGET.md), [TR-50 design](TR050_REPLICATION_BYTE_BACKPRESSURE.md), [C231 benchmark history](BENCHMARK.md#c231-workload-memory-admission), [CH-U24 benchmark history](BENCHMARK.md#ch-u24-typed-table-memory-budget), and [TR-50 benchmark history](BENCHMARK.md#tr-050-rate-aware-replication-byte-backpressure). |

| `T-U44` slab fragmentation diagnostics | `RPD-016` explicit buffer size classes | Related, not duplicate: T-U44 reports process-wide heap reuse and allocator counters; RPD-016 changes allocation reuse for a measured buffer-size distribution. The older `hatMetrics.ReadHeapFragmentationReport` reads `runtime.MemStats`, including allocator metadata; the newer `hatMemoryStats` API uses `runtime/metrics` and bounded ratios. These are overlapping diagnostic APIs with different fields, and no in-repo non-test caller was found for either. The direct `MemStats` report medians (19.614/19.116 us) overlap with zero allocations and are not a speedup. `hatMemoryStats.Compute` and `Snapshot` cost 12.21 ns/0 B/0 alloc and 596.7 ns/208 B/1 alloc; these are API costs, not before/after improvements or size-class evidence. The recorded T-U44 failures concern runner/setup/allowlist regressions, not a rejected production-performance candidate. Keep RPD-016 size classes conditional on a named owner and measured size distribution; process-wide heap totals cannot establish per-class fragmentation. See [T-U44 source row](PRODUCT_IDEA_GAPS.md#L179), [RPD-016](REDPANDA_IDEAS.md#L55), [MemStats implementation](hat/hatMetrics/t044_heap_fragmentation.go), [runtime-metrics implementation](hat/hatMemoryStats/report.go), [MemStats benchmark history](BENCHMARK.md#t-u44-heap-fragmentation-diagnostics), [runtime-metrics benchmark history](BENCHMARK.md#t-u44-memory-fragmentation-diagnostics), and [runner history](GOAL_PROGRESS.md#L30337). |

| `T-U45` per-space operation statistics | `TR-15` persistent filter and read-amplification telemetry; `MZ-43` per-operator frontier lag metrics | Related, not duplicate: T-U45 records caller-supplied read/write/delete/scan operations, outcomes, bytes, and summed latency for bounded space/index names. TR-15 exposes Pebble filter/read counters, while MZ-43 exposes operator frontier progress; Round 2 M242 reports SQL operator updates/batches/frontiers and T205 reports replication LSN lag/throughput. Sibling T-U46 also counts exact index operations/hits/misses, but adds approximate cardinality and sampled posting/hot-key data; count shared counters once. Current-primary searches found no in-repo non-test caller for `SpaceOperationStatsRegistry`, matching the earlier owner screen. `SPACE_OPERATION_STATS.md` reports five-run medians of 11.42 ns/0 B/0 alloc for direct `Record` and 17.17 ns/0 B/0 alloc through registry `Record` (1.50x, 5.75 ns added for name lookup); `BENCHMARK.md` has no T-U45 section, and these package-only figures do not measure a caller or query-path effect. No failed T-U45 production-performance candidate was found. Keep the API opt-in until a bounded production owner is identified; its cost measurements are not a performance improvement. See [T-U45](SPACE_OPERATION_STATS.md), [T-U46 source row](PRODUCT_IDEA_GAPS.md#L181), [T-U46](TU46_INDEX_STATS.md), [TR-15](TR015_PERSISTENT_FILTER_TELEMETRY.md), [MZ-43](MZ043_OPERATOR_FRONTIER_LAG.md), [M242](M242_OPERATOR_METRICS.md), [T205](T205_REPLICATION_LAG_METRICS.md), [TR-15 benchmark](BENCHMARK.md#tr-015-persistent-filter-and-read-amplification-telemetry), [MZ-43 benchmark](BENCHMARK.md#mz-043-operator-frontier-lag), [M242 benchmark](BENCHMARK.md#m242-per-operator-metrics), [T205 benchmark](BENCHMARK.md#t205-replication-lag-and-apply-throughput), and [the earlier no-caller screen](GOAL_PROGRESS.md#L2438). |

| `T-U46` index cardinality/hot-key statistics | Engine `TT-050` SQL planner statistics; Round 2 `C209` exact typed-column statistics; Round 2 `C210` numeric histograms; `T-U45` per-space operation statistics; `MZ-35` arrangement locality hints | Related, not duplicate: C209's exact row/null/min/max `TypedTable.Stats()` snapshot is already implemented and covers the shared typed-table-statistics portion of partially adopted TT-050; C210 adds a separate bounded numeric histogram snapshot, also named under TT-050. TT-050's full cost model remains open. The 10,000-row C209 warm-snapshot median is 132.2 ns/op versus 825,310 ns/op for an uncached scan, with 640 B/op and one allocation on both paths; C210's warm histogram median is 622.1 ns/op versus 90,188 ns/op uncached, with 3,456 B/op and one allocation on both paths. Both are method-level repeat-call results, not query-path gains. T-U46 independently adds a 64-register approximate-distinct estimate, sampled posting totals, maximum posting length, and bounded heavy hitters. Current-primary searches found no non-test caller of `hatIndexStats.Tracker`, `TypedTable.Stats()`, or `TypedTable.Histogram()`. The live SQL planner separately consumes exact `HatTrie.SQLJSONIndexStats` rows/distinct-count/frequency data through `JSONIndexStatsResolver`; that is distinct from the typed-table snapshots and from the `hatIndexStats.Tracker`. MZ-35 remains related, not duplicate: T-U46 observes sampled index keys, while MZ-35 consumes caller-supplied arrangement-locality hints for advisory `EXPLAIN` selection; there is no connected producer/consumer path. T-U46's five-run package medians are 1.81 ns for a direct atomic counter reference, 9.34 ns for sampled `Observe`, 14.07 ns for every-key `Observe`, and 1.03 us/648 B/12 allocs for `Snapshot`; these are diagnostic API costs, not a behavior-equivalent comparison or production speedup. MZ-35's locality-hint benchmark was 507.5 ns/80 B/4 allocs versus 464.9 ns/56 B/3 allocs without a hint (1.09x slower); it measures a distinct advisory selector path, not T-U46. The historical branch-only SHA `7ea19f5e4796fabac23a9eeaac75cc5e2cd08e0a` was rejected as superseded docs/build/runner work, not as a failed performance candidate; the distinct fused `hatDataStructure.IndexStats` scan remains closed under its measured regression. No T-U46 production change or query-path benefit is selected. See [TT-050 source row](ENGINE_IDEAS.md#L190), [C209 guide](C209_TYPED_TABLE_STATS.md), [C209 benchmark](BENCHMARK.md#typedtable-exact-stats-cache), [C210 guide](C210_TYPED_TABLE_HISTOGRAM.md), [C210 benchmark](BENCHMARK.md#typedtable-exact-stats-cache), [T-U46 source row](PRODUCT_IDEA_GAPS.md#L181), [T-U46 guide](TU46_INDEX_STATS.md), [T-U45](SPACE_OPERATION_STATS.md), [MZ-35](MZ035_ARRANGEMENT_LOCALITY.md), [MZ-35 benchmark](BENCHMARK.md#mz-035-arrangement-locality-hints), [exact SQL statistics producer](hat/hatCache/sql_query.go#L1706), [SQL planner consumer](hat/hatSql/query.go#L8574), [T-U46 benchmark and rejection history](BENCHMARK.md#t-u46-index-cardinality-and-hot-key-statistics), [branch disposition](GOAL_PROGRESS.md#L46388), and [separate fused-scan failure](GOAL_PROGRESS.md#L25675). |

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

### Round 2 T212 — replica-ack WAL retention

T212 is adjacent to Product Idea Gaps T-U37 and Backlog TR-50, which cover
replica apply pacing and asynchronous outbox backpressure. Current primary has
an integrated durable outbox completion watermark when `HTTPReplicator` is
configured with a durable store: `HTTPReplicator` attaches
`ReplicationOutboxStore` to `CommandJournal`, completed journal-backed jobs
advance the watermark, and segment pruning retains records until that outbox
cursor passes them. This is one outbox cursor, not T212's independent
per-replica cursor registry. The exact T212 SHA
`b2fd6989c4c6b726d268002486220559c2742456` adds a separate process-local
registry with no current-primary production caller. Its branch benchmark
reports +56% bytes and 28 more allocations while lagging, and +26% bytes and
27 more allocations while caught up; timing is filesystem noise. T-U36's
snapshot rotation is a separate backup-retention owner. T212 remains an
unimplemented retention feature, not a behavior-preserving optimization; do
not retry unchanged. See the [failed-attempt record](BENCHMARK.md#defer-t212-replica-ack-retention-repeats-unintegrated-cursor-contract-001),
[CP1938](GOAL_PROGRESS.md#cp1938--2026-11-17-t212-replica-ack-retention-review),
and [CP2050](GOAL_PROGRESS.md#cp2050--defer-repeated-t212-replica-ack-retention--2026-11-18).

### Round 2 T213 — scheduled snapshot checkpoints

T213 adds `ScheduledSnapshotScheduler`, a periodic worker that writes a
snapshot and publishes a checksum-bearing checkpoint manifest. The nearest
current-primary capability is T-U36's opt-in `BackupRotationPolicy` and
`CreateIncrementalBackupRepositoryIfDue`: it decides when an incremental
repository backup is due, but it does not own a background worker or the T213
manifest publication path. A non-test search found no caller of the T-U36
helper, and no T213 scheduler API exists on current primary. The exact T213
SHA `4d872860e0d381b08316c596c6e6a3a42d3fd502` was deferred before tests as a
new durability/scheduling contract without an existing caller. Its branch-only
three-sample comparison reports 4.472 ms, 135,607 B/op, and 81 allocs/op for
scheduled publication versus 3.750 ms, 129,403 B/op, and 59 allocs/op for the
existing snapshot row; the paths do different work, so this is not a
current-primary optimization result. Do not retry unchanged. See the
[failed-attempt record](BENCHMARK.md#defer-t213-scheduled-snapshot-repeats-unintegrated-worker-contract-001),
[CP1939](GOAL_PROGRESS.md#cp1939--2026-11-17-t213-scheduled-snapshot-review),
and [CP2051](GOAL_PROGRESS.md#cp2051--defer-repeated-t213-scheduled-snapshot-contract--2026-11-18).

### Round 2 T214 — streamed snapshot transfer

Current primary already transfers snapshots between replicas over HTTP. The
`/api/journal/snapshot` handler writes a point-in-time snapshot to a temporary
file, syncs it, then copies it to the response. `PullCommandJournalSnapshot`
streams the response into a same-directory temporary file, syncs it, reads and
checks the snapshot metadata and minimum journal sequence, atomically renames
the validated file, and syncs the directory. `JoinCommandJournalSnapshot` and
the CLI full-sync fallback are production callers. This is remote streaming
with local staging to preserve the existing publication and restore flow.

The exact T214 SHA
`0fbf71f63df20e8429ce643cc8a13fc735d28b23` adds public
`HatTrie.WriteSnapshotTo` and `HatTrie.LoadSnapshotFrom` APIs. Those methods
are absent on current primary and have no current-primary caller. Therefore,
CP2052's “no current caller” reason applies to the proposed direct API, not to
remote snapshot transfer as a whole. The branch's 15.8x headline compares an
in-memory pipe round trip with filesystem save/load. Its filesystem samples
were 1.781 s, 282 ms, and 2.226 ms while stream samples were 137–149 µs. This
does not compare the existing HTTP path with the same sequence checks,
durability, validation, and atomic replacement costs, and is not evidence of
an optimization on current primary.

Do not reapply the SHA or reuse that headline unchanged. Reopen only as a
test-first candidate on the actual T-U09/TT-007 remote transfer path, with
truncation, invalid snapshot, sequence-regression, and unchanged-live-state
coverage. Require an unchanged-source stability gate and a matched comparison
that includes the current sync, validation, and atomic-publication guarantees.
No current-primary test or benchmark ran for this reassessment, and no
production code changed. See the [failed-attempt record](BENCHMARK.md#defer-t214-snapshot-stream-api-no-current-caller-001),
[CP1940](GOAL_PROGRESS.md#cp1940--2026-11-17-t214-streaming-snapshot-review),
[CP2052](GOAL_PROGRESS.md#cp2052--defer-t214-streaming-snapshot-api--2026-11-18),
and [CP3937](GOAL_PROGRESS.md#cp3937-t214-reassessment-and-t215-follow-up-2026-12-23-0138-sgt).

### Round 2 T215 — per-space storage policy

The exact T215 SHA
`7a8844c5669221001ba12d0266a996aa64e4ae91` adds a new `hatDataStructure.Space`
and immutable `SpaceEngine` selector. Current primary already has separate
`MemtxTable` and `LSMTable` primitives, but has no `Space`, `SpaceEngine`, or
`SpaceOptions` API. A non-test call-site search found only the two primitive
constructor definitions and no `NewMemtxTable` or `NewLSMTable` consumer. The
T215 selector itself has no current-primary caller. Its Vinyl-style space
provides an in-memory LSM and caller-managed snapshots; it does not provide
on-disk persistence, fsync, or backup scheduling. Keep that scope distinct
from the process-level LevelDB/Pebble backend used by `hatCache`.

T215 is adjacent to Product Idea Gaps T-U16 and T-U17, which describe the
typed Memtx table and LSM table separately. T215's `Space` uses its own
copied-value byte map for memtx and the existing `LSMTable` for Vinyl; it does
not use the typed T-U16 `MemtxTable`, optimize either existing API, or serve an
in-repository production caller. Its three-sample branch put/get results
are 109.9 ns/op for memtx versus a 99.19 ns/op locked/copying map control
(1.11x slower), and 106.3 ns/op for Vinyl versus 105.2 ns/op for direct
`LSMTable` (1.01x slower). Both candidate and controls use 24 B/op and 3
allocs/op. An earlier Vinyl wrapper measured 124.5 ns/op with an extra wrapper
lock; removing that lock improved the branch result to 106.3 ns/op, still with
no demonstrated existing-path gain. The T-U16 scan gain and T-U17 LSM costs
are separate workloads and do not establish a T215 optimization.

Do not reapply the SHA as a behavior-preserving optimization. Reconsider only
for an explicit product requirement with a named caller and a matched
end-to-end workload covering engine construction, CRUD, snapshots, storage,
recovery, and retained memory while preserving caller-visible semantics. No
current-primary tests or benchmarks ran for this reassessment; no production
source changed. See the [exact-SHA benchmark record](BENCHMARK.md#defer-t215-per-space-engine-policy-new-api-no-gain-001),
[T-U16/T-U17 crosswalk rows](#tarantool-cross-catalog-links--first-pass),
and [Round 2 T215 review](GOAL_PROGRESS.md#round-2-t215-review-tasks).

### Round 2 T216 — Vinyl-style run compaction scheduling

The exact T216 SHA
`dd2c315bedf91b83e612a42e84e81b582e22f4a8` adds deferred compaction policy,
debt counters, and a caller-owned largest-debt-first scheduler directly to
`hatDataStructure.LSMTable`. The branch scheduler does not depend on T215's
`Space` API. Current primary has only the base opt-in LSM table with immediate
compaction; a non-test call-site search found no `NewLSMTable` consumer and no
T216 scheduler or deferred-policy symbols. T216 therefore adds policy around an
unused primitive rather than improving a current application path.

`SpillableArrangement` is a separate opt-in owner with its own explicit
`Compact` operation and no non-test constructor caller. Its current `Stats`
returns entry, cold-entry, hot-byte, disk-byte, and spill-record counters; it
does not expose T216's immutable-run debt. It is not evidence for T216's
candidate or a replacement owner. The earlier CP2046 note claiming current
`SpillableArrangement.Stats()` exposes O(1) `StaleDiskBytes` and
`CompactionDebtBytes` is corrected in the current progress record.

The branch-authored three-sample benchmark shows default immediate writes at
334,231 ns/op, 233,418 B/op, and 2,644 allocs/op, effectively unchanged from
its 336,161 ns/op pre-change control. Deferred writes alone report 238,063
ns/op, but omit maintenance. The full write-plus-compaction cycle is 399,061
ns/op (1.19x slower), 320,794 B/op (1.37x), and 2,788 allocs/op (1.05x). Before
the scheduled pass, structural accounting retains four runs and 176 immutable
wire bytes, including 132 bytes of older-run debt; compaction reduces this to
one 80-byte run. These measurements are from the exact branch, not a current-
primary caller workload.

Defer T216 under the behavior-preserving optimization objective. Do not retry
its write-only comparison unchanged. Reconsider only after a named non-test
caller adopts this path and a matched workload shows an end-to-end gain across
writes, reads, scheduled maintenance, read amplification, and retained space,
while preserving existing behavior. See the [exact-SHA benchmark record](BENCHMARK.md#defer-t216-deferred-compaction-no-end-to-end-gain-001),
[Round 2 source row](INSPIRATION_ROUND2.md), and [T216 checkpoint](GOAL_PROGRESS.md#active-checkpoint--cp3939-t216-lsm-compaction-scheduling-reassessment--2026-12-23-0206-sgt).

### Round 2 T217 — in-memory columnar space

The exact T217 SHA
`93ab19193f8371dfaa0028740a45215db269de52` adds an opt-in, volatile,
append-only `hatDataStructure.ColumnarSpace` with fixed typed buffers. Current
primary has no `ColumnarSpace` or `NewColumnarSpace` symbol and no caller. The
earlier T217 SHA `4f8d713571e1d3c73ca7b66845a0040fa79d62f2` instead adds
`TypedTable.AppendColumnar`; its definition exists in primary but has no
non-test caller. The earlier commit's 1.28x insertion result and append-versus-
upsert contract are separate evidence and do not describe the `ColumnarSpace`
benchmark.

The later branch compares a 4,096-row, three-field `ColumnarSpace` build with
`[]map[string]interface{}` construction: about 2.3x faster, 5.3x fewer
allocated bytes, and 5.9x fewer allocations. Its 32x `int64` projection loop
constructs the `Column()` snapshot before timing; the branch implementation
copies the column's typed buffer and metadata into that detached snapshot, so
the reported loop excludes that cost. Its retained-buffer comparison is also
not total memory: the map side counts only a 102,400-byte scalar payload and
omits map headers, interface words, and allocator overhead.

Source relationships are adjacent, not evidence of a current caller. CH-U22's
`TypedTable.AppendColumnar` is the closest ingestion API. C216 chooses among
dictionary encodings rather than adding a row store. Materialize MIO-001
concerns hot/cold buffer residency for out-of-core arrangements, not a
volatile append-only columnar space. FTS-012 is bit-field decoding, and
Redpanda RPD-017 is wire-buffer lifetime reuse; neither owns this storage
contract.

Defer T217 under the behavior-preserving optimization objective. Do not reuse
the branch's build or projection ratios as a current-path result. Reconsider
only with a named existing workload and matched lifecycle measurements that
include setup, append, detached projection copies, total retained memory, and
the required existing update/error behavior. See the [exact-SHA record](BENCHMARK.md#defer-t217-columnar-append-new-api-no-current-caller-001),
[Round 2 source row](INSPIRATION_ROUND2.md), [CP1944](GOAL_PROGRESS.md#cp1944--2026-11-17-t217-columnar-batch-ingest-review),
and the [CP3940 checkpoint](GOAL_PROGRESS.md#active-checkpoint--cp3940-t217-columnar-space-reassessment--2026-12-23-0231-sgt).

## Tarantool cross-catalog links — T-U21 through T-U30

This extension records the current owners, closest source rows, measured costs,
and known failed or superseded attempts before selecting any new optimization.
At the end of this first pass, 48 of 53 Tarantool rows were represented; the
remaining `T-U50` and `T-U52`–`T-U55` rows are mapped in the later section
below. This remains a semantic crosswalk, not a unique eligible-optimization
count.

| Product Idea Gaps row | Related rows in other catalogs | Crosswalk note |
| --- | --- | --- |
| `T-U21` versioned space migration manager | Engine `TT-030`, `TT-044`; Backlog `MZ-48`, `TR-49`; Round 2 `M225` (implemented lease, adjacent), `M226` (open, adjacent); Redpanda `RPD-006` (adjacent) | `TT-030` atomically publishes catalog DDL and `TT-044` validates a schema copy; `MZ-48` versions persisted catalog manifests, `TR-49` migrates queue ownership, and M225 provides local shard leases while M226 covers consensus metadata. Neither supplies T-U21's named-plan dependency, client-compatibility, pause/resume, and rollback state; `RPD-006` orders immutable object publication, a separate storage lifecycle. Five-sample lifecycle medians are 46.33 ns `Status` and 14.06 ns `Advance`, both allocation-free; snapshot decode is 4.261 us, 1,952 B, and 25 allocations. The earlier branch first failed date/timestamp checks (fixed during review), then failed to compile against missing current schema APIs; it was rolled back before candidate benchmarking. Do not retry unchanged. See [migration guide](TU21_VERSIONED_MIGRATION_MANAGER.md), [benchmark](BENCHMARK.md#t-u21-versioned-migration-manager), and [rollback record](GOAL_PROGRESS.md#L29631). |
| `T-U22` cross-index unique constraints | Engine `TT-025`; Round 2 `T227` (adjacent); Backlog `TR-23`, `TR-31` (adjacent) | `TT-025` validates and maintains one unique materialized index; T-U22 atomically checks several typed unique keys before a row mutation. `T227` is broader field validation, while `TR-23` builds expression indexes and `TR-31` selects access paths; none replaces cross-index admission. The registry costs 12.39 vs. 7.267 ns for ID lookup and 122.5 vs. 43.6 us for a 256-row build, using 113,416 vs. 58,440 B. A separate 9–64-constraint candidate panicked by slicing an eight-entry stack array too early, and a standalone string-key registry duplicated the existing generic API; neither should be retried unchanged. See [uniqueness guide](TU22_CROSS_INDEX_UNIQUENESS.md), [benchmark](BENCHMARK.md#t-u22-cross-index-unique-constraints), [correctness rejection](GOAL_PROGRESS.md#L39558), and [duplicate API rejection](GOAL_PROGRESS.md#L41319). |
| `T-U23` automatic multikey tuple indexes | Round 2 `T222` (same capability); Backlog `TR-53` (related posting storage), `TR-23` (adjacent); Engine `TT-023` (adjacent equality index) | `T222` proposes array-valued multikey indexes. `TR-53` reduces posting-list costs for functional, hash, conditional, and string multikey indexes; it does not establish that the typed tuple index uses that storage or supply its tuple extraction policy. The typed 100,000-item benchmark reports string lookup at 146.3 ns, 16 B, 1 allocation versus 88.95 ns and zero allocations for the string-index control; build is 4.078 ms, 2.437 MB, and 31,347 allocations versus 3.360 ms, 2.197 MB, and 21,347. The SQL JSON multikey query's 230.5x scan comparison is a different implementation and workload, not evidence for this typed API. The earlier branch review added only benchmark fixtures and compile evidence. See [typed multikey guide](TU23_TYPED_MULTIKEY_INDEX.md), [benchmark](BENCHMARK.md#t-u23-typed-tuple-multikey-index), and [baseline review](GOAL_PROGRESS.md#L55518). |
| `T-U24` conditional space indexes | Round 2 `T224` (same partial-index capability); Backlog `TR-23`, `TR-53` (shared expression/posting primitives); Engine `TT-027` (adjacent generated-column dependencies) | `T224` restricts an index by a validated predicate; `TR-23` indexes deterministic expressions and `TR-53` supplies shared posting storage, while `TT-027` orders generated-column evaluation. They do not provide the conditional catalog's readiness, generation fencing, and atomic replacement rebuild. Catalog `Upsert` and `LookupIDs` are 1.53x and 1.52x slower than direct-index controls, with the same allocations. The older SQL/materialized-source branch was rejected because it depends on absent parent-only APIs; keep that rejection separate from the current standalone catalog and do not retry the branch unchanged. See [catalog guide](TU24_CONDITIONAL_INDEX_CATALOG.md), [benchmark](BENCHMARK.md#t-u24-conditional-index-catalog), and [prerequisite rejection](GOAL_PROGRESS.md#L29980). |
| `T-U25` R-tree space integration | Engine `TT-021`; Backlog `TR-27`; Round 2 `T220` (same spatial capability) | These rows share R-tree spatial candidate search, so count the underlying search idea once while keeping the primitive `PackedRTree`, `MaterializedSource.BuildSpatialIndex`, and `RTreeSpatialSource` adapters and their workloads distinct. T-U25 adds named definitions, automatic membership updates, planner metadata, and fenced atomic rebuild around the tree. The T220 10,000-entry primitive benchmark and TR-27 50,000-row SQL-source benchmark are different workloads; do not combine their ratios. At 1,024 points, catalog upsert/search cost 1.02x/1.04x direct R-tree operations with equal steady-state allocations; rebuild costs 1.240 ms, 336,536 B, and 314 allocations. This is a separate lifecycle capability, not a tree-throughput gain. No exact FTS/Tantivy or Redpanda spatial owner was found. T220 docs-only SHA `721a8176bcdff3007dea9b05f896f290c2473132` was rejected at CP2058 before tests; do not retry it unchanged. See [catalog guide](TU25_RTREE_SPACE_CATALOG.md), [benchmark](BENCHMARK.md#t-u25-r-tree-space-catalog), [TT-021](ENGINE_IDEAS.md#L161), [TR-27](INSPIRATION_BACKLOG.md#L179), and [CP2058](GOAL_PROGRESS.md). |
| `T-U26` index hints and strategy inspection | Round 2 `T226` (same explicit-hint feature); Backlog `TR-31` (automatic selection, adjacent); Engine `MZ-023` (placement/explain, adjacent) | `T226` is the matching explicit hint/diagnostic proposal. `TR-31` ranks candidate indexes and explains fallback rather than honoring a caller-selected strategy; `MZ-023` reports cluster placement. The explicit `ExplainSQLIndexStrategy` path costs 518.3 ns, 600 B, and 4 allocations versus an 8.46 ns allocation-free selector control; ordinary selection does not pay this report-only cost. Current focused tests passed, while the full race baseline and candidate share pre-existing SUMROWS and merge-join failures. A separate exact branch commit with missing scripts and an unsafe push helper was rejected before application; do not treat its measurements as current evidence. See [hint guide](TU26_INDEX_STRATEGY_INSPECTION.md), [benchmark](BENCHMARK.md#t-u26-index-strategy-hints-and-inspection), [feature result](GOAL_PROGRESS.md#L31158), and [branch rejection](GOAL_PROGRESS.md#L45969). |
| `T-U27` prefix/config watchers over peer connections | `T-U50` (same `ConfigWatchLog` owner); Engine `MZ-010` (query/command subscriptions, adjacent); Backlog `TR-40`, Round 2 `T240` (cancellation, adjacent) | T-U27 adds prefix filtering to `ConfigWatchLog.Read`/`Wait`; T-U50's whole-stream cursor path shares the same bounded versioned log, but prefix filtering and cursor seeking are distinct operations. MZ-010 streams command/SQL changes rather than authenticated configuration versions. Reading 16 matches from 128 retained events costs 653.1 vs. 526.7 ns for whole-stream reading (1.24x), with identical 1,280 B and one allocation. A prior peer-watch candidate advanced the cursor before the caller applied events, allowing reconnect to skip unapplied changes; no acknowledgement cursor exists. Do not retry that protocol unchanged. See the [current prefix benchmark](BENCHMARK.md#t-u27-prefix-filtered-configuration-watch-replay), [cursor-ack rejection](BENCHMARK.md#rej-round34-tu27-config-watch-cursor-ack-001), [duplicate reconnect rejection](BENCHMARK.md#rej-tu27-peer-config-watch-reconnect-001), and the [T-U50 screen](GOAL_PROGRESS.md#L57564). The branch failures have no candidate timing result. |
| `T-U28` connection/schema lifecycle triggers | Engine `TT-003` route-cache cooldown and `TT-035` request deadlines are adjacent; `TT-029` is a separate row-mutation trigger owner. Backlog `TR-40` cancellation and `TR-45` adaptive breaker are adjacent; Round 2 `T237` shares the pool family, while `T240` covers protocol cancellation. | T-U28 adds bounded connected/disconnected/post-drain events to the pool and compact sessions; T-U47's lifecycle context cancels calls and does not emit those events. T237 adds pool health checks, reconnect backoff, and stale-idle recovery, which are distinct policies and new behavior; no exact FTS or Redpanda owner was found. The current primary has no health-check API or caller. Its branch-only enabled sample is 58.92 ns/op versus 54.62 ns/op before (1.08x); the disabled-after sample is 53.27 ns/op (within noise). These results were not reproduced and do not establish a current-path gain. Do not retry exact SHA `71c1568f7aeb5d759fb72abb824cfdd9a2cda02a` unchanged. Explicit event production costs about 1.23x on dial/close with 240 B and 5 allocations unchanged; reused idle connections remain allocation-free at 0.98x. A duplicate `NotifySchemaReloaded` wrapper was rejected because the existing public lifecycle registry already emits that event and no schema owner called the wrapper. See [lifecycle guide](TU28_CONNECTION_POOL_LIFECYCLE.md), [T-U28 benchmark](BENCHMARK.md#t-u28-connection-pool-lifecycle), [T237 disposition](BENCHMARK.md#t237-connection-pool-health-checks-deferred), and [redundant-wrapper review](GOAL_PROGRESS.md#L33263). |
| `T-U29` stream transaction API | Engine `TT-031`, `TT-032` (transport streaming/multiplexing, adjacent); Backlog `MZ-17` (source transaction envelope, related); Round 2 `T240` (cancellation, adjacent) | The recovery ledger is separate from streaming command transport, request-ID multiplexing, and source transaction grouping; existing peer stream endpoints are unchanged unless callers opt into it. `LookupInto` costs 15.05 ns with no allocation versus defensive `Lookup` at 52.45 ns, 80 B, and one allocation. A persisted sync-on-commit transaction costs 1.656 ms, 3,224 B, and 44 allocations; the initial sync-every-mutation design cost 6.726 ms, 6,740 B, and 95 allocations. This is opt-in durability/recovery, not a faster stream path. See [recovery guide](TU29_DURABLE_STREAM_TRANSACTION_RECOVERY.md) and [benchmark](BENCHMARK.md#t-u29-durable-stream-transaction-recovery). |
| `T-U30` cooperative fiber scheduler | Engine `TT-033`, `TT-034` (same `hatFiber.Scheduler` owner, quotas/cancellation); Backlog `TR-54` and Redpanda `RPD-014`, `RPD-019` (different scheduling owners, adjacent); Round 2 `T235` standalone worker pool and `T236` inter-worker mailbox are adjacent, separate APIs | T-U30's stackless scheduler is a shared base for later fiber quota/cancellation APIs; TR-54 runs one compaction callback synchronously, while RPD-014/019 concern remote-maintenance concurrency and partition skew. T236 proposes worker-to-worker mailbox communication, which the current scheduler and its T-U31 typed channels do not provide; its exact branch commit retains benchmark code but no candidate implementation, and no primary consumer or correctness fixture was found. Branch-reported try/block medians are 225.4/227.1 ns/op with 0 B/op and 0 allocs/op, but are unverified; the separate batch fixture changes consumer work and uses more bytes and allocations. Do not retry exact T236 SHA `57c1791225d0642ccf6b8d4f7c727c75d221a792` unchanged. The 256-task/eight-step scheduler benchmark is 22,508 ns, 0 B, and zero allocations versus 1.400 ms, 7,269 B, and 266 allocations for goroutines plus `Gosched`; this synthetic cooperative workload does not replace blocking goroutines, and defaults remain unchanged. A later duplicate Scheduler proposal broke T-U31/T-U32 compatibility and was rejected; the original close/requeue defect was fixed and its focused/race tests passed. Do not retry the duplicate scheduler. See [scheduler guide](TU30_COOPERATIVE_FIBER_SCHEDULER.md), [scheduler benchmark](BENCHMARK.md#t-u30-cooperative-fiber-scheduler), [T236 disposition](BENCHMARK.md#t236-mailbox-channels-deferred), [correctness history](GOAL_PROGRESS.md#L3557), and [duplicate API rejection](GOAL_PROGRESS.md#L33308). |

The initial Tarantool pass covered 48 of 53 rows; the following section adds
the remaining five (`T-U50`, `T-U52`–`T-U55`). All 53 now have semantic row
coverage, while full owner, caller, test, benchmark, failure, and overlap
reconciliation across the five catalogs remains open.

## Tarantool cross-catalog links — T-U50 and T-U52 through T-U55

This completes the semantic row map for all 53 Tarantool ideas. It does not
deduplicate the five source catalogs or establish a fresh count of eligible
production optimizations.

| Product Idea Gaps row | Related rows in other catalogs | Crosswalk note |
| --- | --- | --- |
| `T-U50` cluster-wide configuration watch | `T-U27` (same `ConfigWatchLog` owner); Engine `MZ-010` (query/command subscription, adjacent); Backlog `TR-40` and Round 2 `T240` (cancellation, adjacent); no direct Redpanda match | `hatTopology.ConfigWatchLog` already provides an authenticated bounded version log, but has no non-test constructor caller and still scans retained events from the ring start. Prefix filtering from T-U27 and whole-stream cursor seeking are distinct read operations on the same owner. The prior indexed cursor object `bb59a7a3b740ee32d9c0b0a2da8c36161f2ba7e3` is absent from current primary, predates prefix reads, and is not safe to apply unchanged. `benchmark-t-u50` remains the broad ungated benchmark. New `benchmark-t-u50-aa` adds the `8/8` host gate and focused cursor controls, but its first `1s × 5` A/A failed stability in 11 of 18 workloads, so candidate timing remains closed. See [T-U50 history](BENCHMARK.md) and [T-U50 progress](GOAL_PROGRESS.md). |
| `T-U52` per-peer adaptive breaker policy | Engine `TT-003` (route-cache cooldown, adjacent); Backlog `TR-45` (related breaker with different compact-session/replication owners); no matching Round 2 or Redpanda row | Current primary already has opt-in adaptive cooldown in `hatPeer.ConnectionPool`, but no non-test constructor caller was found. Its synthetic failing-dial benchmark reports 430.1 vs. 452.7 ns/op for adaptive versus fixed cooldown, with 224 B/op and 4 allocations in both; reduced probes trade off slower recovery detection. A different rejected `hatReplication` branch policy cost 6.20x for admission and 1.70x for failure recording, without allocation savings; do not reoffer it. See [current breaker measurements](BENCHMARK.md#adaptive-peer-circuit-breaker), [rejected branch policy](BENCHMARK.md#rej-tu52-adaptive-breaker-hot-path-cost-001), and [review history](GOAL_PROGRESS.md#L32317). |
| `T-U53` logical-time progress frontiers | Round 2 `M209` (same broad monotone logical-frontier idea, query/subscription owner); Engine `MZ-006` and `MZ-046` (adjacent frontier/cancellation controls) and Backlog `MZ-08` (multidimensional antichains); no direct Redpanda match | `hatDataStructure.LogicalFrontier` already exists on primary, but has no non-test caller. MZ-046 is a separate context-cancellation helper over `FrontierRegistry`, also without a non-test caller; its matched active-path sample is 6.7% slower. The T-U53 64-source advance comparison is 26.33 vs. 33.45 ns/op and allocation-free; a deterministic 64-source snapshot is 6,994 ns/op, 1,888 B, and 4 allocations. These primitive measurements do not establish a caller-level gain. The old exact T-U53 source commit is already on primary; do not reapply it. See [MZ-046 disposition](GOAL_PROGRESS.md), [T-U53 benchmark and disposition](BENCHMARK.md#rej-tu53-logical-frontier-new-api-001), and [T-U53 history reconciliation](GOAL_PROGRESS.md). |
| `T-U54` sparse primary-key marks | Engine `CH-002` (existing sparse mark/range pruning, direct capability overlap but different owner); Backlog `CH-06` (mark metadata cache, adjacent); no matching Round 2 or Redpanda row | The generic `SparsePrimaryIndex` API is already on primary but has no non-test caller; SQL's typed-columnar sparse marks use a separate implementation. Its historical index build was 2.06x slower than full-key copying for 32x less memory, while the 1.17x block-location result omitted row scanning. A test-first local correction now makes lower-bound windows include the first duplicate block across anchors; its performance comparison remains gated, and no production speedup is claimed. Do not reapply the old source commit or treat its stage-only result as end-to-end evidence. See [T-U54 result and pending correctness fix](BENCHMARK.md#rej-tu54-sparse-window-cross-anchor-duplicates-001) and [history reconciliation](GOAL_PROGRESS.md). |
| `T-U55` min/max zone-map data skipping | Engine `CH-002` (physical sparse-mark/part pruning, adjacent); Backlog `CH-06` (sparse-mark cache, adjacent); no matching Round 2 or Redpanda row | The generic `ZoneMapIndex` source is already on primary, but has no non-test caller. SQL numeric `ColumnarNumericSegments` already uses segment minima and maxima for production range pruning, so the generic index is not integrated with that path. Historical generic API measurements range from 10.7x faster for clustered equality to 4.13x slower for raw-value-copy build; candidates still require row verification. Do not reapply the old source commit or count these microbenchmarks as an end-to-end production gain. See [benchmark and disposition](BENCHMARK.md#rej-tu55-zone-map-unintegrated-new-api-001) and [history reconciliation](GOAL_PROGRESS.md). |

The row map now covers **53 of 53** Tarantool entries. The five catalogs contain
768 primary rows (769 audit IDs when supplementary Engine `CH-014b` is included).
The adoption ledger separates these overlapping IDs from distinct
mechanisms. Run `make verify-catalog-adoption` to check the
current eligible count.

### Backlog owner detail: TR-04 replication key-prefix filter

Backlog row `TR-04` is implemented as the opt-in
`hatCache.HTTPReplicatorOptions.ReplicationKeyPrefixes` filter. The default is
empty/disabled. `cmd/hatrie-cache/main.go` wires the explicit
`-replication-key-prefixes` option into the production replicator. Configured
prefixes are literal, case-sensitive, copied and normalized, and bounded to 64
entries and 4,096 bytes. They scope live command replication and digest
anti-entropy; journal-only replication, local storage, snapshots, backups, and
restores keep their existing behavior.

There is no exact Product Idea Gaps row: TR-04 remains a reverse-reference gap
in that separate audit. Engine `CH-034` distributes reads across replicas,
whereas TR-04 filters replicated writes. Product `T-U14` concerns virtual-shard
bucket migration, and Round 2 `T202` concerns leader election. Redpanda
`RPD-010` is read-side remote-object range I/O; no exact FTS or Redpanda
replication-scope counterpart was found.

`hat/hatCache/tr004_replication_key_filter_test.go` covers copied literal
prefixes, the disabled default, live planning, wire round trips, malformed
metadata, live/digest synchronization, and compatibility with older peers.
`cmd/hatrie-cache/tr004_replication_key_filter_config_test.go` covers CLI
parsing. The saved predicate-only benchmark reports 0.476 ns/op when disabled,
3.381 ns/op for one matching prefix, 11.20 ns/op for a four-prefix late match,
and 11.79 ns/op for a four-prefix miss; all cases use 0 B/op and 0 allocations.
The benchmark excludes network work and trie scans, so it does not establish
end-to-end savings. No TR-04-specific failed or rolled-back optimization
attempt was found in the current benchmark and progress records.

Disposition: this is an existing opt-in replication-scope feature, not a
behavior-preserving optimization of the existing default path. Enabling it
intentionally changes which keys and digest entries are replicated, so exclude
it from the eligible behavior-preserving optimization count. Do not merge it
with `CH-034` or Redpanda's remote-object range read.

## SQL 100-candidate crosswalk to original C/M/T and reconstructed RP/FT — 2026-12-25

The ordinals below are the source addresses in
[`SQL_IMPROVEMENTS_100.md`](SQL_IMPROVEMENTS_100.md), preserved with current
implementation and evidence state in
[`GOAL_SQL_CANDIDATE_STATE.md`](GOAL_SQL_CANDIDATE_STATE.md). `C`, `M`, and `T`
mean Product Idea Gaps `CH-U`, `M-U`, and `T-U`; `RP` and `FT` mean the
reconstructed Redpanda and supplementary FTS catalogs. `~` marks partial
mechanism overlap, `→` marks a technique analogy with a distinct owner or
contract, and `—` means no relevant row was identified in the named catalogs.
These relations do not change a candidate's implementation status. In
particular, a technique analogy is not a semantic duplicate.

Each SQL ordinal has its tests, current-primary source evidence, saved
measurements, and failed-attempt/no-retry notes in the candidate-state row.
The C/M/T source rows record their own scope and residuals in
[`PRODUCT_IDEA_GAPS.md`](PRODUCT_IDEA_GAPS.md); the detailed supplementary
candidate, caller, and calibration dispositions remain in the FTS and
Redpanda sections above and in [`FTS_PRODUCT_IDEAS.md`](FTS_PRODUCT_IDEAS.md)
and [`REDPANDA_IDEAS.md`](REDPANDA_IDEAS.md).

| SQL ordinal | C/M/T mechanism | RP/FT mechanism | Reconciliation and unresolved boundary |
| ---: | --- | --- | --- |
| 1 | `CH-U15~`, `CH-U19→`, `T-U55→` | `FTS-013→`, `FTS-015→` | Numeric SQL predicate kernels are not decimal-only kernels or storage-range pruning. |
| 2 | `CH-U17~` | `FTS-003→`, `FTS-039→` | Typed SQL membership representation is adjacent to posting-set intersection and union choice. |
| 3 | `CH-U15→` | `FTS-012~`, `FTS-013→` | SQL null validity masks overlap packed-bit access; the FTS paths have different column and query owners. |
| 4 | `CH-U15→`, `CH-U19→` | `FTS-002→`, `FTS-022→` | SQL predicate fusion/pushdown is not posting-scorer ordering or index-sorted conjunction pruning. |
| 5 | `CH-U19~`, `CH-U20~` | `FTS-001→`, `FTS-028→` | Late materialization overlaps selected-field work; scored document top-K and configured searchable fields are separate contracts. |
| 6 | `CH-U44~`, `M-U31→` | `FTS-036~` | SQL COUNT accumulation is adjacent to aggregate-state and FTS accumulator work, not a shared collector owner. |
| 7 | `CH-U16~`, `CH-U44~` | `FTS-018→`, `FTS-036~` | Dictionary-grouped SQL SUM/AVG overlaps representation and accumulation; term-bucket collection is a distinct query. |
| 8 | `CH-U16~`, `CH-U44~` | `FTS-018→`, `FTS-036~` | The same representation/accumulator boundary applies to grouped MIN/MAX; no shared FTS owner. |
| 9 | `CH-U16~`, `CH-U17~` | `FTS-019→` | SQL dictionary membership and full-text term postings both avoid row materialization but return different match semantics. |
| 10 | `CH-U16~`, `CH-U47→` | `FTS-021~` | SQL dictionary prefix filtering partially overlaps bounded prefix indexing; dictionary lookup functions remain a separate SQL surface. |
| 11 | `CH-U15~` | `FTS-013→` | Numeric projection and decimal kernels share vector execution only; architecture-specific FTS SIMD is not SQL evidence. |
| 12 | `CH-U15~`, `CH-U19→` | `FTS-002→` | Searched CASE projection is distinct from predicate ordering and text scorer scheduling. |
| 13 | `CH-U16~` | `FTS-012~`, `FTS-013→`, `RPD-016→` | Boolean packing, fast-field bit unpacking, vector filters, and allocator size classes are different representation layers. |
| 14 | `CH-U15~`, `CH-U22→`, `M-U38→`, `T-U17→` | `FTS-012~`, `RPD-025→` | In-memory numeric vectors are not persisted parts, a Vinyl engine, or a general memory-bandwidth result. |
| 15 | `CH-U15→` | `FTS-012~`, `FTS-013→` | Nullable-vector layout is only adjacent to packed fast-field access and vector filtering. |
| 16 | `CH-U19~` | `FTS-003→`, `FTS-011→` | SQL selection vectors and FTS document bitsets share filtering machinery, not the same query owner. |
| 17 | `CH-U11~`, `M-U13~`, `T-U46~` | `FTS-002~`, `FTS-022→`, `FTS-039~` | Selectivity-guided SQL predicate order overlaps cost estimates and FTS density ordering; these are not one planner. |
| 18 | `CH-U20~`, `CH-U19→` | `FTS-016~`, `FTS-023→`, `FTS-028→` | SQL projection-aware decoding overlaps late materialization; FTS key streaming and field settings have different data paths. |
| 19 | `CH-U02~`, `CH-U45→`, `M-U30→`, `T-U42→` | `FTS-001~`, `RPD-005→` | Ordered SQL OFFSET/LIMIT is only adjacent to scored top-K, frontier Top-N, cursor pagination, and sorted historical reads. |
| 20 | `CH-U15~` | `FTS-013~`, `RPD-025→` | Generic SQL SIMD is wider than ARM FTS filter kernels; the memory-bandwidth principle is not a candidate result. |
| 21 | `CH-U22→`, `M-U38→`, `T-U41→` | `FTS-017~`, `RPD-017~` | Borrowing immutable source bytes is related to zero-copy segment/buffer handling; ownership and lifetime contracts differ. |
| 22 | `T-U41→` | `FTS-017~`, `RPD-017~` | Borrowed resolver lifetime is adjacent to snapshot cursors and immutable fragments, not the same public API. |
| 23 | `CH-U20~` | `FTS-016~`, `FTS-023→`, `FTS-028→`, `RPD-010→` | Query-field JSON decoding overlaps late materialization; remote byte ranges and search-field configuration do not implement it. |
| 24 | `CH-U40~`, `CH-U41~` | `FTS-030→`, `RPD-007→`, `RPD-008→` | Generation-scoped schema reuse overlaps invalidation/cache discipline, not segment query-result caching or archived metadata. |
| 25 | — | `FTS-017~`, `RPD-016→` | Decoder scratch reuse has no direct C/M/T, RP, or FT owner; write-buffer reuse and size classes are only analogies. |
| 26 | `CH-U22~`, `M-U38~`, `T-U17→` | `FTS-017→`, `RPD-004~`, `RPD-017→` | A persisted SQL columnar source format is distinct from append APIs, immutable parts, and Redpanda ingest/reconcile layout. |
| 27 | `CH-U22~`, `M-U38→`, `T-U16→`, `T-U17→`, `T-U18→` | `RPD-004→` | Selectable SQL persistence encoding has no matching compatibility/fallback owner in these rows. |
| 28 | `CH-U16~`, `M-U38→`, `T-U17→` | `FTS-012→`, `FTS-018→`, `RPD-004→` | Persisted SQL dictionaries are not fast-field unpacking, term buckets, or ingest-fragment layout. |
| 29 | `CH-U15→`, `T-U54→` | `FTS-012~`, `FTS-015~`, `RPD-025→` | Delta coding for SQL vectors has no exact source row; range/bit-unpack and data-movement ideas are analogies. |
| 30 | `CH-U16~`, `CH-U17→` | `FTS-012~`, `RPD-025→` | Packed SQL booleans/integers partially overlap dictionary and bit-unpack representation, not the same workload. |
| 31 | `CH-U24→`, `CH-U26→`, `T-U44→` | `RPD-016~`, `RPD-027~` | A query arena is not a memory budget/profile; allocator paths and fragmentation diagnostics are only adjacent. |
| 32 | `CH-U21→` | `RPD-017→` | Streaming input and immutable-fragment transfer do not define safe reuse of caller-visible SQL result maps. |
| 33 | `T-U44→` | `RPD-016~`, `RPD-027~` | Schema-width map sizing has no direct owner; fragmentation diagnostics and allocator paths are only adjacent. |
| 34 | `CH-U41~` | `FTS-030→`, `FTS-031→` | Plan-name interning is not plan caching, filter-result caching, or duplicate-term AST normalization. |
| 35 | `CH-U40~`, `CH-U41~` | `FTS-030→`, `RPD-007~`, `RPD-008~` | Generation-keyed field maps overlap invalidation/cache patterns; the cached objects and owners differ. |
| 36 | `CH-U24→`, `T-U44→` | `RPD-016~`, `RPD-027~` | Capped scan-buffer pooling has no direct source owner; fragmentation diagnostics and allocator paths are analogies. |
| 37 | `CH-U26~` | `FTS-038→`, `RPD-025→` | SQL operator allocation telemetry partially overlaps operator memory profiles; nested FTS accounting is not the same metric. |
| 38 | `CH-U26~` | `RPD-025→`, `RPD-027→` | GC/retained-heap measurement is adjacent to memory profiling and allocation design, not a current optimization owner. |
| 39 | `CH-U10→`, `CH-U16~` | `FTS-039→`, `RPD-018→` | Row/column thresholding is not projection advice, dictionary adaptation, Boolean-union density, or cache sizing. |
| 40 | `CH-U16→`, `T-U54→`, `T-U55→` | `FTS-012~`, `FTS-014→`, `FTS-015→`, `RPD-025→` | Sparse SQL column offsets are only adjacent to fast-field rank/range access and data-movement work. |
| 41 | `CH-U18~`, `T-U54~`, `T-U55~` | `FTS-004→`, `FTS-015→` | Typed SQL range probes overlap storage marks; FTS range docsets use row IDs, not SQL key encodings. |
| 42 | `CH-U18~`, `M-U39~`, `T-U55~` | `FTS-004→`, `FTS-022~`, `RPD-005~` | Composite SQL probe pushdown overlaps ordered/range pruning, but the index and result contracts remain distinct. |
| 43 | `CH-U11~`, `M-U13~`, `T-U46~` | `FTS-002~`, `FTS-039~` | Index-versus-scan costing overlaps estimates/density choice; no source row owns this SQL cost comparison. |
| 44 | `M-U45→`, `T-U24→`, `T-U26→`, `T-U46→` | `RPD-010→` | No exact covering-index owner was found; conditional indexes, join selection, hints, stats, and remote range reads are adjacent only. |
| 45 | `CH-U02~`, `CH-U45→`, `M-U30~`, `T-U42→` | `FTS-001~`, `RPD-005→` | SQL ordered-index LIMIT is not full-text block-max top-K or a cursor/partition Top-N contract. |
| 46 | `CH-U08~`, `M-U11~` | `FTS-030~`, `RPD-029~` | Repeated join-probe reuse is not SQL result caching, arrangement advice, segment filter caching, or remote read coalescing. |
| 47 | `CH-U11~`, `M-U13~`, `T-U46~` | `FTS-002~`, `FTS-039~` | Per-key SQL estimates overlap cardinality/cost signals; FTS scoring and Boolean-union density use different statistics. |
| 48 | `M-U13~`, `T-U46~`, `T-U55~` | `FTS-015→` | SQL range histograms have no exact owner; existing per-key stats and zone maps are not numeric histograms. |
| 49 | `CH-U11~`, `M-U13~`, `T-U46~` | `FTS-002~`, `FTS-039~` | Skew/top-value statistics are related to index and scorer costing, not the same maintained histogram. |
| 50 | `CH-U17→` | `FTS-003~`, `FTS-019~` | SQL bitmap-index intersection has no exact C/M/T owner; FTS bitmap/posting intersection is the closest different query family. |
| 51 | `CH-U13~`, `CH-U48~`, `T-U23→` | `FTS-019~`, `FTS-039~` | SQL OR-index union is adjacent to text postings and estimated Boolean union, not ranked/phrase search. |
| 52 | `CH-U16~`, `CH-U17~`, `T-U23→` | `FTS-003~`, `FTS-019~` | Dictionary-ID SQL bitmaps partially overlap set/posting representations; no shared index owner was found. |
| 53 | `CH-U44~`, `T-U46→` | `FTS-003~`, `FTS-018→`, `FTS-036~` | Index-only COUNT is only adjacent to aggregate combinators, exact index stats, and FTS count/facet collectors. |
| 54 | `CH-U44~`, `M-U31→`, `M-U39~` | `FTS-018→`, `FTS-036~` | SQL ordered aggregation overlaps aggregate/ordering mechanisms; retractable dataflow and term buckets differ. |
| 55 | `CH-U02~`, `CH-U04~`, `M-U30~` | `FTS-018→`, `FTS-033→`, `RPD-005→` | Ordered SQL DISTINCT is distinct from term-bucket top selection and sorted historical layout. |
| 56 | `CH-U11~`, `CH-U18~`, `M-U39~`, `T-U55~` | `FTS-022~`, `RPD-009→` | SQL partition pruning partially overlaps filter-sorted ranges; Redpanda's layout boundary routes reads, not SQL partitions. |
| 57 | `CH-U18~`, `T-U55~` | `FTS-004~`, `FTS-015~`, `RPD-005→` | Timestamp predicate normalization is an SQL type rule; range-skip mechanisms are only adjacent. |
| 58 | `CH-U40~`, `M-U39~`, `T-U54→` | `RPD-007~`, `RPD-008~` | SQL boundary metadata invalidation overlaps metadata residency/cache patterns; no same generation owner. |
| 59 | `CH-U23~`, `M-U19~`, `T-U34→` | `RPD-001~`, `FTS-029→` | Commit-group index batching overlaps write batching; the source rows do not define SQL index maintenance. |
| 60 | `CH-U12~`, `CH-U39→`, `M-U36~` | `RPD-012→`, `RPD-014~`, `RPD-028→` | Index-build throttling/progress is adjacent to rebuild queues, hydration, and background scheduling. |
| 61 | `M-U13~`, `M-U45~` | `FTS-002→` | Join-side selection has no exact source owner; cardinality and posting-cost ordering are different planners. |
| 62 | `M-U13~` | `FTS-002~` | Exact source counts partially inform cardinality/cost estimates; no source row specifies this join choice. |
| 63 | `T-U23→` | `RPD-025~` | Compact SQL hash-key encoding has no direct C/M/T, RP, or FT mechanism; typed-index and bandwidth ideas are analogies. |
| 64 | `CH-U08~`, `CH-U09→`, `M-U11~` | `FTS-030~`, `RPD-029~` | Reusing SQL build state is not result persistence, arrangement advice, query-filter caching, or remote read coalescing. |
| 65 | `CH-U14~`, `CH-U19~`, `CH-U20→` | `FTS-002→` | Join predicate pushdown overlaps runtime filtering/late materialization; FTS conjunction ordering is not join planning. |
| 66 | `CH-U14~`, `CH-U19→` | — | Outer-join NULL-preserving pushdown has no exact source row; inner/stream predicate ideas do not prove its semantics. |
| 67 | `CH-U11~`, `M-U45~`, `T-U26~`, `T-U46~` | `FTS-002~` | Costed index nested loops overlap statistics and index advice, not a shared join executor. |
| 68 | `CH-U17→`, `M-U45~` | `FTS-002→`, `RPD-029~` | Batching SQL index probes is not set encoding, term scoring, or remote in-flight read coalescing. |
| 69 | `M-U39~`, `T-U54→` | `FTS-004→`, `RPD-005~` | Merge join needs two ordered SQL inputs; source range seeking and sorted historical records are adjacent only. |
| 70 | `CH-U14~` | `FTS-024→` | SQL Bloom runtime filters partially overlap join-derived filter propagation; shard-constant skipping has different placement. |
| 71 | `CH-U24→`, `CH-U25~`, `M-U13~`, `T-U46~` | `FTS-039→`, `RPD-031~` | Spill partition sizing overlaps budgets/cardinality and bounded memory, but no source row supplies these SQL hash histograms. |
| 72 | `CH-U25~` | `RPD-019~`, `RPD-031~` | Oversized spill partition splitting is adjacent to skew scheduling and compaction memory bounds, not the same partition lifecycle. |
| 73 | `CH-U17→` | `FTS-003~`, `RPD-025→` | Join match bitsets are a representation analogy to bitmap intersection and memory-bandwidth work. |
| 74 | — | `RPD-016~`, `RPD-027~` | Empty alias-map avoidance has no direct catalog owner; allocator fragmentation/thread-local allocation are analogies. |
| 75 | `M-U45→` | — | Scalar-subquery decorrelation has no exact C/M/T, RP, or FT mechanism; join selection is only an adjacent destination. |
| 76 | `CH-U08~`, `CH-U09→`, `M-U11→` | `FTS-030~`, `RPD-029~` | Query-local scalar caching is not persisted results, segment filter caching, or remote in-flight read sharing. |
| 77 | `CH-U14~`, `CH-U17→`, `M-U45~` | `FTS-002→`, `RPD-029→` | Batched lateral evaluation has no exact owner; filter/set and shared-read mechanisms are analogies. |
| 78 | `M-U13~`, `M-U45~`, `T-U26→` | `FTS-002→` | Capped join-order search is adjacent to estimates and index advice; no catalog row specifies SQL join DP. |
| 79 | `CH-U26→`, `CH-U49→`, `M-U12→`, `M-U13~`, `M-U37→` | `FTS-030→`, `FTS-038→` | Existing EXPLAIN measurements overlap profile/estimate catalogs; query feedback attribution remains unresolved. |
| 80 | `CH-U10→`, `CH-U40→`, `M-U13~`, `T-U46→` | `FTS-030→` | Persisted cardinality feedback lacks a source owner; projection advice, invalidation, estimates, and cache telemetry are analogies. |
| 81 | `CH-U25~`, `M-U38→`, `T-U17→` | `FTS-017→`, `RPD-031~` | Typed spill byte accounting is not quota policy, persistent-part storage, or compaction memory accounting. |
| 82 | `CH-U02~` | `FTS-017~`, `RPD-016~`, `RPD-017~` | Spill sort-key reuse overlaps buffer/copy reduction but no source row shares the SQL record contract. |
| 83 | `CH-U45→`, `M-U30~` | `FTS-001~`, `RPD-005→` | SQL bounded heap top-N is only partially similar to scored-document pruning and historical sorting. |
| 84 | `CH-U45→`, `M-U30~` | `FTS-001~`, `RPD-005→` | OFFSET changes the retained prefix; top-K and ordered-read analogies do not establish same semantics. |
| 85 | `CH-U04~`, `M-U38→` | `FTS-034→`, `RPD-013~`, `RPD-014~`, `RPD-019~` | Parallel SQL set merge overlaps segment merge/concurrency ideas; output-order and spill-budget constraints remain unique. |
| 86 | `CH-U14→`, `CH-U25~` | `RPD-014~`, `RPD-019~` | SQL spill hash encoding has no direct source row; partition concurrency/skew ideas are adjacent and do not remove stateful codec limits. |
| 87 | `CH-U03~`, `CH-U25~`, `T-U40→` | `FTS-017→`, `RPD-017~`, `RPD-023→` | Typed aggregate spill encoding is not the versioned wire-state API, tuple negotiation, or multipart upload. |
| 88 | `CH-U25~`, `CH-U28→` | `RPD-002→`, `RPD-010→` | Entropy-aware SQL spill compression has no direct owner; remote I/O windows/ranges are distinct. |
| 89 | — | `FTS-017~`, `RPD-016~`, `RPD-027→` | Spill compressor-buffer reuse has no direct C/M/T, RP, or FT owner; write-buffer and allocator ideas are analogies. |
| 90 | `CH-U02~`, `CH-U04~` | `FTS-033→`, `RPD-005→` | SQL set output order constrains sort removal; FTS bucket pruning and sorted storage have different outputs. |
| 91 | `CH-U44~`, `M-U31~` | `FTS-018→`, `FTS-036~`, `RPD-004→` | Incremental SQL spill aggregation overlaps aggregate lanes/states; term aggregation and ingest reconciliation are separate owners. |
| 92 | `CH-U16~`, `CH-U44~`, `T-U16→` | `FTS-018~`, `RPD-025→` | Dictionary group keys overlap dictionary/term-bucket representation, not a shared SQL aggregation implementation. |
| 93 | `CH-U44~`, `M-U31→` | `FTS-037→`, `FTS-038→`, `RPD-019→` | Partitioned SQL aggregation has no same owner; nested FTS maps and partition scheduling are analogies only. |
| 94 | `CH-U03~`, `CH-U25~` | `FTS-036→`, `RPD-017→` | The standalone aggregate wire codec does not mean SQL spill uses typed states; accumulator and fragment mechanisms differ. |
| 95 | `CH-U05~`, `M-U06~`, `T-U54→` | `FTS-015→`, `RPD-005→` | Ordered SQL window input overlaps window/range ideas, but index partition/order semantics remain open. |
| 96 | `CH-U05~`, `M-U06~` | `FTS-036→` | Bounded SQL window ring state is not arbitrary differential frames or FTS accumulator lanes. |
| 97 | `CH-U02→`, `M-U06→` | `FTS-001→`, `RPD-005→` | Shared SQL sort reuse has no exact source owner; top-K and sorted-read analogies do not resolve tie/order behavior. |
| 98 | — | `FTS-005→`, `RPD-005~`, `RPD-025→` | Stable signed-int64 radix sorting has no direct C/M/T, RP, or FT owner; search seeking and layout sorting are different operations. |
| 99 | `CH-U28~`, `CH-U35~`, `M-U10→`, `T-U17→` | `FTS-034→`, `RPD-013~`, `RPD-014~`, `RPD-032~` | SQL merge fan-in tuning overlaps merge scheduling, not segment aggregation merge or compaction policy. |
| 100 | `CH-U26~`, `CH-U49→`, `M-U12→`, `M-U13~`, `M-U37→` | `FTS-030→`, `FTS-038→`, `RPD-025→` | Existing elapsed/row/byte EXPLAIN fields and caller-fed profiles are partial; automatic per-node attribution remains open. |

### Backlog owner detail: MZ-48 through MZ-50 — persistence, quarantine, and plan snapshots

These three checked Backlog rows are existing opt-in capabilities. Their
presence in related catalogs does not make them behavior-preserving hot-path
optimizations or clear the separate historical retry closures below.

| Backlog row | Cross-catalog reconciliation | Current-primary owner, evidence, and disposition |
| --- | --- | --- |
| `MZ-48` persisted catalog manifest migrations | Product `T-U15` shares the named-space catalog metadata; `T-U20`/`T-U21` own record conversion and migration-plan lifecycles, while `M-U49` owns a procedural validate/apply/rollback runner. Engine `TT-030` atomically applies in-memory catalog DDL and `TT-044` previews a schema copy; neither owns durable manifest migration. Round 2 `C154` and `T228` address rollout and tuple-version compatibility. Redpanda `RPD-006` orders publication and retirement of immutable data objects, not schema manifests. Engine `MZ-048` is a numeric collision for connector-secret rotation. No exact FTS/Tantivy owner was found. | `hatSchema.SpaceCatalogManifestStore` validates, checksums, normalizes, migrates, and atomically publishes persisted catalog metadata. Focused tests cover load/publication, legacy migration, registered migrations, tampering, failure preservation, and symlink rejection; no non-test in-repository constructor caller was found. For 64 spaces, saved encoding is 18,401 vs. 13,992 ns/op (1.32x slower), and decoding is 188,596 vs. 86,731 ns/op (2.17x slower), with more bytes and allocations. These costs buy persistence safety and compatibility, not a current-path speedup. No MZ-48 manifest-specific failed optimization was found; CP1750's rejected Engine MZ-048 credential-rotation branch is unrelated. Exclude this additive persistence capability from the eligible optimization count. |
| `MZ-49` connector schema-drift quarantine | Product `M-U02`/`M-U40` cover schema compatibility and registry admission; `M-U48` is adjacent source-health remediation. Engine `MZ-016` checks source-schema compatibility and `TT-044` previews schema migrations; neither routes bad rows to quarantine. Round 2 `M229` is a typed-changefeed contract with its own incompatible-field history, not this ingestion boundary. No exact FTS/Tantivy or Redpanda schema-drift owner was found. Engine `MZ-049` resumable export is a numeric collision and its failure history is separate. | `hatSql.QuarantineExternalRows` and `QuarantineExternalJSONEachRow` validate against caller-supplied columns, preserve JSON number classes, and route invalid rows through bounded callbacks. Four focused tests cover continuation, nullable/numeric promotion, JSONEachRow, and invalid-input/bound handling; no non-test in-repository caller was found. The practical 256-row JSON reader benchmark is 930,623 vs. 678,334 ns/op (1.37x CPU), +60.8% bytes and +18.1% allocations. It is an opt-in continuity feature with no default-path cost, not a performance improvement. No MZ-49-specific failed optimization attempt was found; keep M229's failure and Engine MZ-049 export history attached to their distinct owners. |
| `MZ-50` temporal SQL plan snapshots | Round 2 `M239` is the direct temporal-plan counterpart. Product `M-U12` supplies arrangement annotations and `M-U13` supplies estimates, both adjacent metadata rather than timestamp/frontier requirements. Engine `MZ-050` is an unrelated command-journal timeline-branch API. FTS-030 cache telemetry and Redpanda RPD-025 profiling do not own temporal EXPLAIN snapshots; no exact FTS/Tantivy or Redpanda owner was found. | `hatSql.SQLPlanSnapshot` adds opt-in query-start, required-source-frontier, and AS OF metadata to materialized EXPLAIN results; six focused tests cover temporal values, offset pages, cache isolation, explicit zero, and defensive copies. No non-test in-repository caller enabling the option was found. The saved median is 3,604 vs. 3,302 ns/op (1.09x CPU), +594 B/op and six allocations; the option stays disabled by default. Keep exact older M239 proposal `17eea223` closed because it missed scanless plans and its benchmark runner lacked a pinned parent and isolated Go caches. The current related API does not clear that exact failure. This is diagnostic behavior, not an eligible current-path optimization. |

### Unresolved mappings and count boundary

Rows 25, 63, 74, 89, and 98 have no relevant C/M/T, RP, or FT mechanism
row; the listed allocator or memory-bandwidth analogies do not resolve that
gap. Row 33 has only Tarantool fragmentation diagnostics as adjacent context,
not a map-sizing owner. No row is marked as an exact cross-source duplicate:
`~` means partial overlap, while `→` is a technique analogy. This boundary is
especially important for SQL join planning, typed spill formats, SQL operator
telemetry, and FTS-only document scoring/aggregation.

The supplementary Materialize I/O screen is not silently folded into these
IDs: MIO-001's managed out-of-core residency is only a broad analogy to SQL
buffer/borrow candidates 21, 22, and 36, while MIO-002's partitioned initial
snapshot is a restore path, not a SQL candidate owner. Neither establishes an
additional behavior-preserving SQL optimization. This pass changes no SQL row
state, benchmark schedule, or source-catalog count and does not claim a global
unique or eligible optimization total.

### Round 2 rows without a Product Idea Gaps link — CP4182

The current reverse-reference audit leaves 34 of 154 Round 2 IDs without a
direct Product Idea Gaps reference. Their source-local states are 25 `[x]` and
nine `[ ]`, with no deferred marker:

`C217`, `C218`, `C219`, `M206`, `M207`, `M208`, `M213`, `M217`, `M218`,
`M219`, `M220`, `M222`, `M239`, `M240`, `M241`, `M248`, `T208`, `T209`,
`T218`, `T219`, `T223`, `T225`, `T230`, `T231`, `T233`, `T234`, `T243`,
`T244`, `T245`, `T246`, `T247`, `T248`, `T249`, and `T250`.

None of these 34 is a remaining eligible behavior-preserving optimization on
an existing in-repository production path. The 25 checked rows describe
capabilities already represented on primary; their documented opt-in APIs,
added query or lifecycle behavior, absent callers, and the already-landed
T089b queue fast path do not create another eligible candidate. The nine open
rows are `M222`, `M240`, `M248`, `T208`, `T209`, `T219`, `T230`, `T231`, and
`T233`; their existing records identify additive replication, diagnostic,
cache, quorum, backpressure, index, feed, audit, or transaction behavior, with
missing callers and/or closed adverse or invalid evidence. Preserve the
specific no-retry notes in the Round 2 entries and `BENCHMARK.md`.

This closes only the Round 2 source-local eligibility screen at `0/34`. It
does not assert that every one of these IDs has an exact semantic counterpart
in another catalog, and it does not reduce the 34-row Product-reference gap.
The global deduplicated eligible count remains unknown until all source-row
identity edges and adoption states are reconciled.

### Engine CH-004/CH-010/CH-011/CH-013/CH-014 source reconciliation — CP4183

These are the first five primary Engine IDs in the current no-direct-Product-
reference list. Their exact overlap and eligibility state is:

| Engine row | Cross-catalog identity | Current-primary evidence and disposition |
| --- | --- | --- |
| `CH-004` | No exact Product or Round 2 row. Backlog `CH-04` is query-log rotation, not `FINAL`. | Explicit `FINAL` semantics add query behavior. Native pushdown is opt-in, and no non-test source implements `SQLFinalSourceResolver`; the synthetic speedup does not establish an application path. Exclude. |
| `CH-010` | No exact Product row. Backlog `CH-18` is projection refresh status; Round 2 `T224` is conditional-index admission. | `GeneratedMode` is opt-in and has no non-test application caller or SQL DDL integration. The current explicit-default path is neutral in bytes/allocations; the proposed copy-depth change remains held. Exclude. |
| `CH-011` | No exact Product row. Backlog `CH-18`/`CH-19` and Round 2 `C204` are related projection concerns, not this owner. | Projection create/drop/refresh adds SQL-session behavior and has no in-repository application caller. The synthetic snapshot hit does not measure build/refresh or an existing application path; notification coalescing remains held for semantic and single-notification cost. Exclude. |
| `CH-013` | Round 2 `C207` and FTS `FTS-030` are the same bounded source-version predicate-match cache owner. | The opt-in cache has no non-test constructor caller. Existing cold/warm samples are not a paired A/A; preserve the source-version bypass rules. Deduplicate once under `CH-013`/`C207`; exclude from current-path eligibility. |
| `CH-014` | Backlog `CH-07` is the exact decompressed-column cache owner. It is distinct from Engine `CH-014b` and Backlog `CH-14`. | The decompressed-block cache is default-off, requires compressed batches, and has no non-test in-repository configuration. The repeated full-range result includes a retained 1,073,152-byte layout cost; the selective probe was not a win. Deduplicate with `CH-07`; exclude. |

Supplementary Engine `CH-014b` is outside the 668 primary-row sum but is part
of the 151 Engine audit IDs. It is the same mutation-dependency-graph owner as
Backlog `CH-14`, not the decompressed-block cache in `CH-014`. The ready-heap
path has a large empty-poll microbenchmark win, but the queue is opt-in and a
search found no non-test `NewSQLMutationDependencyQueue` caller. Deduplicate
the two IDs to one represented capability and exclude it from remaining
current-path eligibility.

This batch has `0/5` eligible primary Engine rows and `0/1` supplementary
Engine audit rows. It does not change direct Product-reference totals (Engine
remains 88/151), and it does not close the remaining Engine, Backlog, Redpanda,
or FTS identity edges or establish the global eligible count.

### Unlinked Engine owner index — CP4226

At efdcae55f, 55 of the 63 Engine IDs without a direct Product reference
already had an Engine-led evidence row or owner section. The remaining
eight have the following owners. The audit counts distinct IDs with
records, regardless of how many tables describe them. It does not infer
adoption or eligibility from a mention in another row.

| Engine ID | Canonical owner and adoption | Evidence and exclusion |
| --- | --- | --- |
| `CH-014b` | Backlog CH-14 mutation dependency queue, distinct from CH-014 decompression. | CP4183 found no application constructor caller. The ready-heap gain is already represented. |
| `CH-043` | C217 gap generation and C218 optional interpolation share the SQL fill executor. | CP3250/3251 cover both features. CP4225 rejected the shallow map clone after sparse allocations tripled. CH-43 ASOF JOIN is separate. |
| `MZ-008` | M210 historical SQL reads use AsOfFrontier. MZ-44 adds a separate session token. | CP3596 and the M210 row cover live versus historical reads at 2,768 versus 2,770 ns, excluding snapshot construction. Keep CP1888's additive patch closed. |
| `MZ-029` | MZ-01 mutable SpillableArrangement and its advisory reopen index. | CP3657 found no application caller. Count the existing 2.06× reopen gain once. The disk-resident alternative cost 15.1× on repeated reads. |
| `TT-002` | C153 partition ownership vote collection. Durable automatic topology publication remains open. | The C153 row records the synthetic latency and allocation tradeoff and CP678 rollback. Adding the metadata log changes behavior. |
| `TT-005` | RaftConfigurationState manages voter and learner membership independently of TT-002 partition votes and TR-01 leader leases. | See the membership evidence below. No production caller or equivalent operation to accelerate. |
| `TT-020` | T218 inclusive composite OrderedIndex.Range. TR-25 is a separate SQL resolver. | T218 records the existing 44,680 versus 56,991 ns middle scan and no application constructor caller. |
| `TT-048` | T245 visibility leases and T246 optional fairness share PriorityVisibilityQueue. | T245 already landed. T246 changes order and costs 1.37× for ready items. AckToken fusion failed unchanged controls. |

CP1858 and CP2219 deferred two historical TT-005 patches. Primary now
contains the [membership state machine](hat/hatTopology/tt005_raft_configuration.go).
No other non-test Go file references RaftConfiguration or the proposal
methods. [Tests](hat/hatTopology/tt005_raft_configuration_test.go) cover
joint majorities, learner changes, stale entries and snapshot isolation.
The [five-sample measurements](TT005_RAFT_CONFIGURATION.md#benchmark)
compare stable quorum at 283.4–286.5 ns with joint quorum at 634.8–644.6 ns.
These operations enforce different guarantees. Keep both patches closed.

This batch yields zero new candidates across eight rows. The 63/63 owner
record check is structural. Direct Product references remain 88/151 for
Engine. Neither count resolves global eligibility.

### Backlog owner reconciliation — CP4227

The previous audit missed reference cells or segments starting with
bare catalog IDs. Counting these within Product rows recovered TT-011,
TT-029, MZ-35, TR-08, TR-15, TR-20, TR-28, TR-39, TR-41 and TR-55.
Six of the 14 apparent Backlog owner gaps already had Product links.
The eight other rows below now have individual records. Count shared
implementations once, even where a single Product row cites several.

| Backlog | Implementation and relationship | Evidence and disposition |
| --- | --- | --- |
| CH-01 | CH-050 named settings registry | CP3595 found no application caller. Inherited lookup has management overhead. |
| CH-07 | CH-014 decompressed block cache | CP4183 records the repeat-read benefit, retained layout and selective miss. Default off without a confirmed caller. |
| CH-11 | CH-018 request insert quorum | CP3309 records durability latency and the closed error-precedence change. |
| TR-16 | Storage key pins prevent SpillCold eviction. TT-018 manages page-index residency separately. | TR016_STORAGE_PINNING.md reports 16.74 versus 11.48 ns with an unrelated pin. Matching pins change admission. |
| TR-21a | TR-21 MaterializedSource.BuildSecondaryIndex | TR021_ONLINE_SECONDARY_INDEX.md records an existing 2.95× build gain. No non-test method call found. |
| TR-24 | TT-019 and T225 covering equality index | The projected-read gain is already represented. Preserve the CP1954/2063/2210 deferrals for earlier wrappers. |
| TR-26 | TT-022 and T221 typed bitmap index | Seed membership and dense intersection both failed unchanged controls. Do not repeat those schedules. |
| TR-37 | TT-049 optional SQLRowLockManager wait-for graph | TR-037 records 504.5 versus 345.6 ns acquire/release and two extra allocations for deadlock detection. |
| TR-08 | T-U35 encrypted WAL and key rotation | Same optional journal format and checkpoint path. Count once under T-U35. |
| TR-15 | T-U45 is adjacent operation telemetry | Pebble inspection copies existing counters. TR-015 measured 0.18% higher median time on an empty store. |
| TR-20 | TT-026 versioned tuples | T-U40 negotiation is separate. Keep the T228 compatibility reader closed per the TR-20 retry record. |
| TR-28 | T-U42 cursor contract, signed SQL keyset tokens | TR-028 reports 1.71× encode time and higher bytes in both directions. Signing changes the contract. |
| TR-39 | T-U32 implements generation-safe fiber-local context | The pool proposal stays open. No non-test NewLocal caller or matched pool baseline. CP3160/3162 record the setup cost and cleanup guarantees. |
| TR-41 | TT-032 multiplexed streams | T-U48 retry policy is separate. Four workers cost 127,010 versus 106,548 ns for 32 missing-key reads. Preserve ordered defaults. |

No new candidate qualified in these 14 rows. The audit verifies explicit
records for all 61 unlinked Engine and 56 unlinked Backlog IDs. CP4182
covers the 34 unlinked Round 2 IDs. These counts do not establish the
global number of eligible optimizations.

### Delete bitmap ownership — CP4234

Four linked rows describe two representations with four separate operations.
No new candidate qualified. Preserve the following evidence boundaries.

- Backlog CH-12 packs the opt-in SQL patch mask in `typedTableDeleteBitmap`.
  The existing compaction scheduler consumes that mask. At 100,000 rows
  CH012_DELETE_BITMAP.md reports 13,568 versus 106,496 B/op for storage
  construction. The earlier November 22 control v5 failed sibling load
  (100% p95 against 25%). Keep that timing schedule closed.
- Engine CH-005 saves this SQL state with an ordered key fingerprint.
  `MarshalPatchStateWithManifest` binds the snapshot on request. No
  automatic manifest caller was found. CH005_COMPACT_DELETE_BITMAP.md
  records 2.19× slower cold marshal and 3.41× slower cold restore despite
  the smaller snapshot. Preserve v1 reads and atomic mismatch rejection.
- Product CH-U06 owns `hatDataStructure.PersistentDeleteBitmap`. The
  adaptive codec in CH005_ADAPTIVE_DELETE_BITMAP.md belongs here despite
  the filename. Its sparse round trip went from 114,148 to 47,658 ns.
  Preserve legacy dense decoding. Keep the separate hatStorage run codec
  closed per CHU06-LARGE-RUN-ENCODING-BOUND-001 in GOAL_PROGRESS.md.
  It rejected 16,385 adjacent deletes under its own 64 MiB limit.
- Round 2 C245 scans keys and expiry times against that standalone mask.
  `ApplyVerticalTTLDeletesInto` took 114,738 ns with caller-owned storage
  versus 2,155,322 ns reading full rows in BENCHMARK.md. No application
  caller was found for this API or the standalone constructor. The
  `BenchmarkC245RemotePartCacheCold` name instead identifies Engine
  CH-015 admission, which has no TTL deletion dependency.

### CSV import ownership — CP4237

- Product CH-U21 uses bounded readers with caller-visible callbacks.
  BENCHMARK.md compares CSV reader import at 8.73 ms to an older
  whole-buffer baseline at 14.96 ms. Keep the byte API independent of
  reader limits. CP4235's export comparison covers the opposite direction.
- Engine CH-047 owns opt-in parallel parsing of supplied data. Despite
  CP1770's historical deferral, 5d030acdf is an ancestor of 4af991a17.
  The parallel CSV API is already present. Its historical import result
  cost 1.28× the bytes. Parallel NDJSON (2b5904fb5) spent nine extra
  allocations. No in-tree application caller was found for either API.
  Preserve the stale parallel API rejection. The CH-U47 code in its
  rejection ID does not identify the Product dictionary lookup row.
- Backlog CH-47 fetches remote inputs and decodes them separately.
  CH-48 infers schemas. Neither is the automatic RowBinary decoder
  described under another CH-047 benchmark heading.
- The November record reuse and private registration optimizations for
  byte ImportCSV were missing from 4af991a17. Treat the combined recovery
  as one pending candidate until current performance gates pass. The
  two historical comparisons in BENCHMARK.md use different controls.

### Query spill ownership — CP4247

- Product CH-U25 has one SQL owner. A positive MaxQuerySpillBytes
  creates sqlSpillQuota. Writers charge live bytes by file. Tests cover
  sort, DISTINCT, grouping, hash join, short writes and concurrent use.
  The 128-row sort in BENCHMARK.md reports 12,983,863 ns enabled versus
  13,752,939 disabled, within storage noise. No new speedup qualifies.
- The separate hatSpill.Budget has no in-tree production caller. Its
  FIFO reservation can wait, whereas SQL rejects excess immediately.
  Do not count it as a second adoption of the SQL path. CH-029 limits
  query usage by identity. T-U43, C230 and C231 bound memory.
- RPD-058 cannot withhold unused block tails from sibling writers.
  TestSQLSpillQuotaPartialWriteLeavesExactSiblingCapacity checks exact
  admission and operator error precedence. RPD-059 cannot reclaim live
  runs. Neither supplies a new eligible owner. Keep the cumulative
  context allowance separate and held under HOLD-CHU25-DEFAULT-MEMORY-TIMING-001.
  Its earlier error wrapping lost identity (REJ-CHU25-SHARED-ERROR-001).

### Typed histogram dispatch — CP5223

- Tantivy PR #3410 moves the column-type match out of the per-value
  terms-by-histogram loop. Hatrie's C210 TypedTable.Histogram has the
  corresponding kind check in its first valid-row scan; the second bin-fill
  pass already dispatches by kind outside the loop. Its current benchmark
  measures warm-cache calls, and no in-repository non-test caller exists.
- This is adjacent to FTS-244's typed block aggregation, but does not add the
  upstream block accessor or change its API. FTS-054 interval pruning and
  FTS-069 bulk collection are different stages. The old histogram-planner
  regression is not evidence against this method. No new canonical ID or
  adoption edge is justified before an uncached matched benchmark and exact
  C210 parity; global eligible count remains zero.

### Current-term offset-validation fast path — CP5225

- Open, non-draft Redpanda PR #31395 adds a ready-result path when the node is
  leader and `log_eviction_stm` is already synced in the current Raft term.
  The partition path retains the slow sync for read replicas, missing STM,
  unsynced terms, and archival state that has not yet been synchronized.
- The PR body reports an estimated historical increase from about 0.9% to
  4.6% reactor utilization at roughly 30k partition reads per second. These
  are source-author claims, not a paired benchmark result. The PR adds two
  microbenchmarks; its two visible completed checks are clang-format and
  triage, not a reported test suite. The PR remains open at head
  `143a79ccb351d1cf37db93280966c8bb034c88e2` and the repository is archived
  read-only since 2026-11-12.
- Hatrie has no Seastar/Raft log-eviction STM, Kafka fetch-offset validation,
  or equivalent per-partition current-term sync owner. `HTTPReplicator` is an
  application replication transport; RPD-211 concerns queued memory-credit
  lifetime after timeout, a different mechanism. Exact source-name searches
  found no local attempt or failure, and no matched Hatrie benchmark exists.
- CP5225 adds excluded RPD-217. The primary catalogs now reconcile to 838 IDs
  including CH-014b, plus 263 supplementary FTS IDs: 1,101 total, zero
  unmapped, 1,381 adoption edges, 1,105 mechanisms (590 represented, 272
  excluded, 243 held), and zero eligible. No Hatrie implementation or
  behavior changed.

### Numeric JSON fast-field bound conversion — CP5226

- Open, non-draft [Tantivy PR #3405](https://github.com/quickwit-oss/tantivy/pull/3405)
  at head `cdae4c6a4eb5a111218fb9c52b592aa869804484` fixes out-of-range,
  fractional, NaN, and precision-losing conversions between JSON f64 bounds
  and i64/u64/f64 fast-field values. Its body reports regression reproduction,
  37 passing range-query tests, and rustfmt; it reports no comparative timing.
- Hatrie's packed numeric predicate kernel converts stored int64 values to
  float64 and compares them with the SQL float64 bound. It has no Tantivy JSON
  fast-field transform or u64 column. FTS-226 is the separate min-relative
  bitpacked bound-normalization issue; FTS-211 is direct min/max segment
  pruning. The closed CH-048 numeric OR A/A measured a different query method
  and is not conversion evidence. No exact conversion attempt or failure was
  found.
- Add excluded FTS-264 for this distinct correctness conversion. A direct
  type-exact port changes current predicate results at conversion boundaries
  and has no matched Hatrie performance result, so it is outside the
  behavior-preserving optimization scope. The catalogs now reconcile to 838
  IDs including CH-014b plus 264 supplementary FTS IDs: 1,102 total, zero
  unmapped, 1,382 adoption edges, 1,106 mechanisms (590 represented, 273
  excluded, 243 held), and zero eligible. No Hatrie implementation changed.

### Bulk histogram collection — CP5235

- Merged Tantivy PR #3407 batches histogram value reads for terms buckets by
  splitting mixed document batches into sorted runs. Its source benchmark
  reports large gains on selected 1,000-term histogram cases but -1.1% over
  the complete suite; these are upstream results.
- Hatrie's vector and dictionary group executors already update aggregate
  states directly in 1,024-row blocks. They have no per-bucket virtual
  collector call to batch. FTS-032 fused collection and FTS-036 accumulator
  lanes are adjacent but distinct.
- CH-042's resource-mismatched and unstable A/A schedules are separate closed
  methods and remain closed. No matching local attempt or measured Hatrie
  caller exists. CP5235 refreshes FTS-069; no source ID or adoption edge is
  added, and global eligibility remains zero.

### Materialize UNION arity — CP5236

- Materialize PR #41877 visits only the base child for MIR `Union` arity and
  removes placeholder arity-stack entries for `Let`/`LetRec`. Its added test
  checks union arity in a join; the PR supplies no comparative benchmark.
- Hatrie's `sqlUnionAllStreamColumns` and `sqlExternalSetStreamColumns`
  recursively validate every branch's projected names and order before
  streaming. `executeSQLUnionResult` evaluates right branches and checks
  their actual result columns. Skipping these walks would not preserve that
  validation contract.
- No exact owner exists in Product Idea Gaps, Backlog, Round 2, FTS, or
  Redpanda. Backlog MZ-50 and Round 2 M239 concern temporal plan metadata;
  Engine MZ-045 is workload-plan reuse. Add Engine MZ-051 as an excluded
  mechanism; it adopts no existing Hatrie owner and has no local timing. The
  closed columnar-match-ordinal UNION route is a separate harness failure and
  remains closed. Global eligibility remains zero.
