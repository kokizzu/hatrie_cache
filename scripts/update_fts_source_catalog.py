#!/usr/bin/env python3
"""Plan and apply reviewed FTS source-inventory documentation updates."""

from __future__ import annotations

import argparse
import difflib
import os
import re
import stat
import tempfile
from dataclasses import dataclass
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
OLD_CP4810 = """- [ ] Select the next distinct open Redpanda or leading FTS/Tantivy source
  mechanism from current source listings. Screen transferability, local owner
  and caller, performance evidence, and failed-attempt history before adding
  a source row or proposing implementation; keep closed calibrations
  unchanged."""
PENDING_CP4810 = """- [ ] CP4810 source row prepared: Lucene PR #17191 adds FTS-228 as a held
  internal Roaring container candidate. Hatrie's public snapshot and visitor
  views expose only arrays and bitsets; the PR has no comparative benchmark
  figures, and no matched Hatrie run-container workload exists. No production
  code or candidate timing ran. Baseline Roaring transition/range tests and
  the 227-row catalog gates passed, with zero owned temporary files. Keep the
  item open until the source commit is published and verified."""
OLD_CP4811 = "- [ ] Select the next distinct open Redpanda or leading FTS/Tantivy mechanism; check current source status, local owner/caller, overlap, performance evidence, and failed-attempt history before proposing implementation."
PENDING_CP4811 = """- [ ] CP4811 source row prepared: Open Lucene PR #17219 adds FTS-229 for
  demand-driven multi-valued SortedSetDocValues ordinal reads. Hatrie has no
  persistent DocValues writer or segment-merge consumer; its in-memory tuple
  and column offsets are distinct. The PR reports upstream merge/flush gains,
  but no matched Hatrie owner or workload exists. No local attempt or timing
  ran. Keep this item open until catalog gates and publication pass."""
OLD_CP4812 = "- [ ] Select one unreviewed mechanism from current Redpanda or leading FTS/Tantivy sources; check source status, local owner/caller, overlap, evidence, and prior failures before proposing an implementation."
PENDING_CP4812 = """- [ ] CP4812 source screen prepared under existing FTS-017: open Tantivy PR #3283 copies stored positional deltas directly during term-postings segment merges. It reports 6.7–13.0% faster low-cardinality merge cases on an Apple M1, with unique-term cases at noise. Hatrie's TT-024 stores absolute positions in memory and emits deltas into one deterministic HTI1 snapshot; it has no segment-merge writer or in-repository non-test BuildTextIndex caller. Deduplicate under FTS-017 and add no ID. No Hatrie candidate timing or production edit ran. Keep open until catalog gates and publication pass."""
OLD_CP4813 = "- [ ] Screen one distinct mechanism from current Redpanda or leading FTS/Tantivy sources; check source status, local owner/caller, overlap, performance evidence, and prior failures before proposing implementation."
PENDING_CP4813 = """- [ ] CP4813 source screen prepared under existing FTS-057: open draft Tantivy PR #3395 generalizes generated segment tie-breakers to opt-in 32/128-bit SequentialId fields. It depends on open PR #3392's U128 substrate and PR #3391's LinearRuns codec; their source rows are already FTS-224 and FTS-223. PR #3395 reports no comparative performance result. Hatrie has no segment-backed FTS fast-field owner or non-test ranked-index caller; MatchRankedInto preserves descending score then ascending row-ID ties. SQLDecimal128 is signed decimal arithmetic/RowBinary, not a generic U128 fast field. Exclude direct transfer because ranking order and schema/query behavior would change; keep the closed WAND failures separate. Add no ID; no Hatrie code or candidate timing ran. Keep open until catalog gates and publication pass."""
OLD_CP4814 = "- [ ] Screen the next distinct mechanism from current Redpanda or leading FTS/Tantivy sources; check current source status, local owner/caller, overlap, performance evidence, and failed-attempt history before proposing implementation."
PENDING_CP4814 = """- [ ] CP4814 source screen prepared as FTS-230: open OpenSearch PR #24161 unwraps `BoostQuery` around a date range so the existing date-histogram points-index rewrite also handles `bool.filter`; it skips the fast path when `min_score > 0` or subaggregations need scores. The PR reports 53x hourly and 18x minute bool-filter gains on its 10M `big5` workload, but top-level range was already fast, one minute aggregation was 5% slower in one comparison, and `avg` showed no consistent gain. Hatrie has no point-index date aggregation or SQL date-histogram caller; its `TypedTable.Histogram` is an independent snapshot API. This is distinct from FTS-054 doc-value interval skipping and FTS-069 bulk collection. Exclude direct transfer; no exact local attempt or candidate timing exists, and the prior range-histogram planner regression is a different method. Keep open until catalog gates and publication pass."""
OLD_CP4815 = "- [ ] Screen one distinct current source mechanism; verify source status, local owner/caller, overlap, performance evidence, and failed-attempt history before proposing implementation."
PENDING_CP4815 = """- [ ] CP4815 source screen prepared as FTS-231: Lucene PR #17140 for issue #17129 caches each `DictionaryColumn` ordinal's term ID (or analyzed token IDs) during `addBatch` and appends later postings by ID. As checked 2026-12-29, the PR is open; GitHub shows one commit, no reviews, and no labels. The issue reports 2.1–3.1x reuse-only gains at 3–50,000 cardinality without flush, but 0.97x on all-unique values; flush cases range from 1.6–2.0x at repeated cardinality and are within error at unique. Hatrie's `TokenPostingsIndex.Upsert` accepts strings, not dictionary ordinals, and `MaterializedSource.BuildTextIndex` reads generic rows; no non-test in-repository caller for the latter exists. SQL `DictionaryColumn` is used for query/grouping, not inverted-index writes. FTS-216 caches expression results and FTS-219 already has direct term-ID array access; both are different stages. Exclude direct transfer for lack of a matching current writer/caller; no exact local attempt or timing exists. Keep open until catalog gates and publication pass."""


FTS_231_PRODUCT_ROW_CP4815 = """| FTS-231 | Open Lucene PR [#17140](https://github.com/apache/lucene/pull/17140), for issue [#17129](https://github.com/apache/lucene/issues/17129), adds a column-wise inverted-index pass to `addBatch`. For eligible DOCS-only fields, it hashes each `DictionaryColumn` value once per batch and caches its term ID; later ordinals append postings by ID. Tokenized dictionaries cache each entry's analyzed token IDs. A 1,048,576-document JMH issue report gives reuse-only gains of 3.1x at cardinalities 3/40, 2.9x at 1,000, and 2.1x at 50,000 without flush, but 0.97x (3.6% slower) at all-unique cardinality. With flush, repeated-cardinality cases range from 1.6x to 2.0x; the all-unique 0.96x result is within error. These are Lucene issue results, not Hatrie measurements. As checked 2026-12-29, GitHub shows the PR open with one commit, no reviews, and no labels. | Hatrie's `TokenPostingsIndex.Upsert` accepts raw text, tokenizes it, and resolves term strings through a map; it has no dictionary-ordinal batch writer. `MaterializedSource.BuildTextIndex` reads generic rows and tokenizes each value; repository search found no non-test caller. SQL `DictionaryColumn` codes feed query and grouping paths, not inverted-index writing. | Exclude direct transfer because the compatible columnar inverted-index writer and caller are absent; adding `addBatch` would introduce a new API/contract. FTS-216 caches expression results by dictionary code, while FTS-219 directly indexes existing term-ID arrays; both are adjacent, distinct stages. No FTS-231-specific Hatrie attempt or matched timing exists. Existing TT-024 build measurements do not isolate ordinal-to-term-ID reuse, and the FTS-216 stability failure concerns query-result caching. |"""
CROSSWALK_231_ROW_CP4815 = """| FTS-231 | No exact Product row; CH-U16/CH-25 dictionary and token-posting owners do not add a batched ordinal-to-term-ID inverted-index writer. | Engine CH-25 owns token postings and term IDs, but `TokenPostingsIndex.Upsert` takes raw text rather than column dictionary ordinals. | Backlog CH-25 postings and CH-51 dictionary encoding are separate owners; neither defines dictionary-backed FTS ingestion. | Round 2 C216 covers dictionary layout selection, not inversion of DictionaryColumn ordinals into postings. | None: no Redpanda dictionary-column inverted-index batch writer. | Open Lucene PR #17140 adds a per-batch dictionary-ordinal-to-term-ID cache while indexing DOCS-only `addBatch` columns. Hatrie has no matching writer or caller. `MaterializedSource.BuildTextIndex` reads generic rows and has no non-test in-repository caller; current TT-024 build benchmarks do not measure ordinal reuse. FTS-216 caches expression outputs and FTS-219 uses direct term-ID arrays, distinct mechanisms. The Lucene issue's repeated-cardinality speedups and unique-value neutral/slower controls are upstream only. No exact Hatrie implementation attempt or candidate timing exists. | Exclude direct transfer because the compatible indexed-column writer is absent and adding one would change the API surface. Do not infer a Hatrie gain from the upstream JMH report. |"""
ADOPTION_DICTIONARY_TERM_IDS_CP4815 = """| dictionary-ordinal-inversion-term-id | FTS-231 | excluded | CP4815 | Lucene #17140 caches dictionary ordinals as term IDs during batched DOCS-only indexing. Hatrie has no matching columnar inverted-index writer; `TokenPostingsIndex.Upsert` takes raw text, and `MaterializedSource.BuildTextIndex` reads generic rows without a non-test caller. FTS-216 expression-result memoization and FTS-219 direct term-ID array access are distinct. |"""
BENCHMARK_SECTION_CP4815 = """## CP4815 source screen: Lucene PR #17140 dictionary-ordinal term-ID reuse — 2026-12-29

Open [Lucene PR #17140](https://github.com/apache/lucene/pull/17140)
implements [issue #17129](https://github.com/apache/lucene/issues/17129).
For eligible DOCS-only fields, `addBatch` inverts dictionary columns column
by column. Each `DictionaryColumn` ordinal hashes its bytes once per batch,
stores the resulting term ID, and appends later document postings directly by
ID. For tokenized dictionaries, it caches each entry's analyzed token IDs.
Binary columns skip per-document framing; all other fields retain the row pass.
The PR adds private writer hooks and keeps postings, frequencies, and
positions equivalent to `addDocument`. As checked on December 29, 2026, it
remains open; GitHub shows one commit, no reviews, and no labels.

The issue reports JMH on an EC2 c7a.8xlarge with 1,048,576 synthetic documents
in batches of 2,048. The reuse-only comparisons without flush report 3.1x at
cardinalities 3 and 40, 2.9x at 1,000, and 2.1x at 50,000; the all-unique
case is 0.97x (3.6% slower). With flush, repeated-cardinality cases range
from 1.6x to 2.0x; the all-unique 0.96x result is within error. The issue
also reports larger combined gains when stacked with an earlier column pass;
those totals do not isolate ordinal-to-term-ID reuse. These are upstream
measurements and no Hatrie workload has been timed.

Hatrie's `TokenPostingsIndex.Upsert` accepts a string, tokenizes it, then
resolves token strings through `termIDs`; it has no dictionary-ordinal batch
writer. `MaterializedSource.BuildTextIndex` walks generic source rows and
tokenizes each string, but no non-test in-repository caller exists. SQL
`DictionaryColumn` values feed query and grouping paths, not inverted-index
writes. FTS-216 caches expression results by dictionary code, and FTS-219
indexes term IDs directly once available; neither performs this indexing
step. The TT-024 full-build benchmark measures different work.

No FTS-231-specific local implementation attempt or candidate timing was
found. The FTS-216 unchanged-source stability failure concerns query-result
caching; TT-024 cursor and sparse-union failures concern query lookup. Those
failures are not retries of this writer mechanism. Exclude direct transfer
because Hatrie has no compatible current writer or caller; adding a batch
indexing surface would introduce new API behavior. No Hatrie code changed.
"""
OLD_CP4816 = "- [ ] Screen a distinct current source mechanism; check source status, local owner/caller, catalog overlap, performance evidence, and failed-attempt history before proposing implementation."
PENDING_CP4816 = """- [ ] CP4816 source screen prepared as FTS-232: open Tantivy PR #3190 reuses `LoadedPostings.doc_ids()` when filling the bitset for a sparse regex-phrase term, avoiding a second decode of the same postings. As checked 2026-12-29, the non-draft PR remains open and was last updated 2026-10-26; it changes two files (+35/-1). Its description reports parity tests but no quantified benchmark. Hatrie's `TokenPostingsIndex.MatchPhraseInto` uses exact tokens, selects a rarest bigram posting, then verifies stored token sequences; it has no regex-phrase expansion or separate `LoadedPostings`-to-bitset path. SQL regex filtering operates on string values, not regex-expanded phrase postings. FTS-149 deduplicates writes to pair bitmaps, while FTS-147/148 cover other posting-union methods; these are distinct stages. Exclude direct transfer for lack of a matching owner/caller. No exact FTS-232 attempt or local timing exists; the held FTS-147/148/149 controls concern different methods and remain closed or deferred. Keep open until catalog gates and publication pass."""
FTS_232_PRODUCT_ROW_CP4816 = """| FTS-232 | Open Tantivy PR [#3190](https://github.com/quickwit-oss/tantivy/pull/3190) avoids decoding sparse regex-phrase postings twice: `RegexPhraseWeight` now fills the bucket bitset from doc IDs already loaded by `LoadedPostings::load`, via a small `doc_ids()` accessor. Non-sparse terms keep their lazy `SegmentPostings` path and are still read separately. The PR's description gives two focused parity tests and no quantified performance or allocation results. As checked 2026-12-29, the non-draft PR remains open; it was last updated 2026-10-26 and changes two files (+35/-1). These are upstream source facts, not Hatrie measurements. | Hatrie's opt-in phrase index stores exact token sequences and bigram `RoaringBitmap`s. `MatchPhraseInto` chooses a rarest pair bitmap, visits those rows, then verifies each stored sequence. Hatrie has no regex-phrase term expansion or separate loaded-postings/bitset path. SQL regex filters evaluate string values, not regex-expanded phrase postings. | Exclude direct transfer because the compatible regex-phrase query owner and caller are absent. FTS-149 deduplicates writes to phrase-pair bitmaps; FTS-147 and FTS-148 cover different posting-union approaches. No FTS-232-specific Hatrie attempt or candidate timing exists; their prior blocked/closed schedules do not measure this method. |"""
CROSSWALK_232_ROW_CP4816 = """| FTS-232 | CH-U13 owns exact contiguous phrases and CH-U48 owns ranked term postings; neither expands regex phrase terms into a sparse bucket bitset. | CH-25 token postings, CH-26 phrase matching, and TT-024 positional postings are exact-token paths; no regex-phrase loaded-postings bitset owner. | CH-25/26 describe exact postings and phrase matching, not regex-expanded phrase queries. | None: no matching regex-phrase postings/bitset mechanism. | None: no Redpanda regex-phrase postings owner. | Tantivy PR #3190 reuses already-loaded doc IDs when filling a bitset for sparse terms in `RegexPhraseWeight`; its description reports correctness tests but no quantified benchmark. Hatrie's `MatchPhraseInto` selects a rarest exact bigram bitmap, then verifies stored token sequences. SQL regex filters operate on values, not regex-expanded postings. FTS-149 is write-side pair-posting deduplication; FTS-147/148 are distinct union methods. No exact local attempt or candidate timing exists. | Exclude direct transfer because Hatrie has no matching regex-phrase query owner or caller. Do not infer a Hatrie gain from the upstream description. |"""
ADOPTION_SPARSE_REGEX_PHRASE_CP4816 = """| sparse-regex-phrase-postings-reuse | FTS-232 | excluded | CP4816 | Tantivy #3190 reuses loaded sparse regex-phrase doc IDs while filling a bitset. Hatrie's phrase index handles exact token sequences through pair bitmaps and row verification; SQL regex works on values. FTS-147/148/149 are adjacent but distinct. |"""
BENCHMARK_SECTION_CP4816 = """## CP4816 source screen: Tantivy PR #3190 sparse regex-phrase postings reuse — 2026-12-29

Open, non-draft [Tantivy PR #3190](https://github.com/quickwit-oss/tantivy/pull/3190)
changes sparse regex-phrase handling. For a term with fewer than 100 matching
documents, the current path reads postings once to fill a bucket bitset and
again in `LoadedPostings::load`. The PR adds a small `doc_ids()` accessor and
fills the bitset from the already-loaded document IDs. Non-sparse terms keep a
lazy `SegmentPostings` and the separate doc-only read. The PR changes two
files (+35/-1), was last updated 2026-10-26, and remains open as checked on
2026-12-29. Its description reports focused parity tests but no quantified
performance or allocation benchmark.

Hatrie's opt-in `TokenPostingsIndex` phrase path is different: it tokenizes an
exact phrase, selects the least-populated bigram `RoaringBitmap`, and verifies
the stored token sequence for each candidate row. It has no regex phrase term
expansion, `LoadedPostings` abstraction, or separate postings-to-bitset pass.
SQL regex filtering evaluates string values and does not enumerate phrase
terms into postings. FTS-149 skips redundant writes to the same pair bitmap;
FTS-147 and FTS-148 cover separate dense and ranked posting unions.

No FTS-232-specific Hatrie attempt or candidate timing exists. FTS-147's
unchanged-window controls, FTS-148's sparse ranked-union controls, and
FTS-149's interrupted pair-write controls concern different methods. Exclude
direct transfer because there is no matching regex-phrase owner or caller.
No Hatrie code or behavior changed.
"""
FTS_228_ROW = """| FTS-228 | Open Lucene PR [#17191](https://github.com/apache/lucene/pull/17191) adds `RunDocIdSet` per 65,536-document block to store clustered document IDs as range endpoints, alongside sparse short arrays and dense bitsets. It also adds bulk `DocIdStream` construction and a specialized `NotDocIdSet`-to-`FixedBitSet` path. The PR claims lower memory and faster build/output for clustered data but gives no comparative benchmark figures. | Hatrie `RoaringBitmap` is a current shared owner used by `TokenPostingsIndex`, `BitmapIndex`, and SQL bitmaps. Its 16-bit containers use sorted `[]uint16` arrays through 4,096 values and 1,024-word bitsets above that, shrinking at 2,048. Public `RoaringBitmapSnapshot` and `VisitContainers` expose only `array` and `bits` representations. Existing Roaring/bitmap benchmarks do not isolate clustered multi-run containers. | Hold an internal run-container candidate only if test-first parity preserves Add/Remove, duplicate, clone/restore, snapshot, and visitor semantics without adding hot-path materialization. Require stable same-source clustered, fragmented, and random controls before candidate timing. No FTS-228 Hatrie attempt or timing exists. Distinguish FTS-101's array/bitset thresholds and FTS-103's single continuous range. Map the PR's bulk builder to FTS-104/108 and complement-to-bitset path to FTS-105/109; keep their prior dispositions and failed schedules unchanged. |"""
CROSSWALK_228_ROW = """| FTS-228 | No exact Product Idea row; CH-U17 is query-side membership encoding, not clustered posting storage. | TT-022 is the typed Roaring bitmap-index owner, not a run-container layout. | TR-58 optimizes sorted array membership and mutation, not container encoding. | T221 is the same opt-in BITSET membership index, not run storage. | RPD-205/207/208 optimize packed delta bits, not Roaring membership sets. | Open Lucene PR #17191 adds a per-65,536-document-block run representation, plus bulk DocIdStream construction and specialized complement-to-bitset materialization. Its description gives no comparative performance numbers. Hatrie uses `RoaringBitmap` in token postings, `BitmapIndex`, and SQL bitmaps; its public snapshot and visitor contracts expose array/bitset payloads only. Existing tests cover array/bitset transitions and range insertion; current benchmarks do not isolate clustered multiple runs. FTS-101/103/104/105/108 are related but distinct; the PR bulk builder maps to FTS-104/108, and complement materialization to FTS-105/109. No FTS-228 attempt or candidate timing exists. | Hold only a private container candidate after exact behavior/view parity and stable same-source clustered, fragmented, and random controls; no implementation timing yet. |"""
BENCHMARK_SECTION = """## CP4810 source screen: Lucene PR #17191 RoaringDocIdSet run containers — 2026-12-29

Open [Lucene PR #17191](https://github.com/apache/lucene/pull/17191) adds a
`RunDocIdSet` representation for each 65,536-document block. It stores
clustered document IDs as range endpoints, alongside sorted-short arrays and
fixed bitsets. The same PR adds bulk construction from `DocIdStream` and a
specialized `NotDocIdSet.intoBitSet` path. The source description claims lower
memory use and faster build/output for clustered data, but reports no
comparative benchmark numbers. These claims are not Hatrie measurements.

Hatrie has a direct current owner in `hat/hatDataStructure/roaring.go`:
`RoaringBitmap` uses sorted `[]uint16` containers through 4,096 values and
1,024-word dense bitsets above that, shrinking back at 2,048. Token postings,
`BitmapIndex`, and SQL bitmaps use this representation. The public
`RoaringBitmapSnapshot` kind and `VisitContainers` callback expose only array
and bitset payloads. A third exposed representation would change those
contracts; a private run container would need to preserve their exact views
without introducing per-visit materialization on hot paths.

`TestRoaringBitmapFixedBitmapBackingPreservesTransitions` and
`TestFTS104DenseRange` cover existing array/bitset transitions and range
insertion. `BenchmarkRoaringBitmapFixedBitmapBacking`,
`BenchmarkRoaringBitmapContainerRetained50k`, `BenchmarkTR026BitmapBuild`,
and `BenchmarkCH025TokenPostings` do not isolate clustered multi-run
containers. The focused baseline tests passed, but no Hatrie run-container
candidate or benchmark ran.

Keep the run representation held for test-first exact Add/Remove, duplicate,
Clone, snapshot/restore, and visitor parity; then require stable same-source
clustered, fragmented, and random controls before candidate timing. The PR's
bulk builder maps to FTS-104/108, and complement materialization is adjacent
to FTS-105/109. FTS-101's array/bitset thresholds and FTS-103's single
continuous range remain separate. Preserve the FTS-103 snapshot constraint
and FTS-108 failed append calibrations. No FTS-228-specific Hatrie attempt or
candidate timing exists.
"""
FTS_229_ROW = """| FTS-229 | Open Lucene PR [#17219](https://github.com/apache/lucene/pull/17219) avoids eagerly buffering every ordinal in the multi-valued `SortedSetDocValues` adapter: it delegates `docValueCount()` and requests `nextOrd()` as values are consumed, avoiding unnecessary ordinal reads and global-ordinal mapping during flush/merge while leaving the on-disk format unchanged. On a Wikipedia index with 33.3M documents across 27 segments and four values per document, four interleaved JDK 25 rounds reported `Date.sortedset` merge CPU 15.42→11.78 s (23.6% lower), flush 8.20→6.75 s (17.7%), and all 24 DocValues fields merge 100.47→96.10 s (4.4%). These are upstream PR results, not Hatrie measurements. | Hatrie has no persistent multi-valued SortedSetDocValues writer, index-segment merge consumer, or equivalent ordinal adapter. `TupleFieldOffsetCache` and `ColumnarBatch.PrepareFieldOffsets` hold in-memory field offsets/slots, not persisted DocValues ordinals. `TokenPostingsIndex` maps terms to Roaring row membership rather than feeding a DocValues consumer. | Exclude as non-transferable: no compatible current writer/merge owner or matched Hatrie workload exists. FTS-221's empty stored-document checkpoints, FTS-223/224's U128 codec/type, and FTS-014's optional-column rank/select are adjacent but distinct stages. No FTS-229 Hatrie attempt or timing exists; no prior local failure applies. Preserve existing behavior and storage contracts. |"""
CROSSWALK_229_ROW = """| FTS-229 | None: no Product Idea row describes a multi-valued sorted-set DocValues writer. | None: no persistent DocValues ordinal writer or segment-merge consumer. | None: no equivalent sorted-set ordinal adapter. | None: no matching Round 2 DocValues write path. | None: no Redpanda multi-valued DocValues writer/merge owner. | Open Lucene PR #17219 delegates `docValueCount()` and lazy `nextOrd()` instead of eagerly buffering per-document ordinals in the sorted-set DocValues adapter. It leaves the disk format unchanged and reports upstream CPU reductions for one multi-valued field's merge (23.6%), its flush (17.7%), and all 24 DocValues fields' merge (4.4%) on a 33.3M-document Wikipedia index. Hatrie has no persistent DocValues writer or index merge consumer; its tuple and column offsets are in-memory structures. FTS-221, FTS-223/224, and FTS-014 have distinct owners. No exact Hatrie attempt or timing exists. | Exclude: no compatible current owner or matched workload; keep persistence and query behavior unchanged. |"""
BENCHMARK_SECTION_CP4811 = """## CP4811 source screen: Lucene PR #17219 multi-valued DocValues ordinal buffering — 2026-12-29

Open [Lucene PR #17219](https://github.com/apache/lucene/pull/17219) changes
the `SortedSetDocValues` adapter used by `Lucene90DocValuesConsumer`. The
writer needs the per-document value count for its address table, but the old
adapter read every ordinal into an array in `nextDoc()`. The PR delegates
`docValueCount()` and obtains `nextOrd()` on demand, avoiding eager ordinal
decoding and global-ordinal mapping during flush and merge. It reports no
on-disk format change.

The source reports four interleaved JDK 25 rounds on a Wikipedia index with
33.3M documents across 27 segments and four `Date.sortedset` values per
document. CPU time for that field's merge fell from 15.42 s to 11.78 s
(23.6%); flush fell from 8.20 s to 6.75 s (17.7%). Merging all 24 DocValues
fields fell from 100.47 s to 96.10 s (4.4%). These are upstream results only.

Hatrie has no persistent multi-valued DocValues writer or segment merge
consumer. `TupleFieldOffsetCache` stores in-memory positional field offsets,
and `ColumnarBatch.PrepareFieldOffsets` caches in-memory column slots; neither
materializes persisted per-document ordinal arrays. `TokenPostingsIndex`
stores term-to-row Roaring postings rather than sorted-set DocValues. FTS-221
covers empty stored-document checkpoints; FTS-223/224 cover a U128 codec and
type; FTS-014 covers optional-column rank/select. Those owners and stages are
distinct. No FTS-229 local attempt or matched benchmark exists.

Exclude this source mechanism because Hatrie has no compatible writer, merge
consumer, or representative workload. Do not add a persistent DocValues path
or use the unrelated tuple, bitmap, or nullable-column measurements as
evidence for this change.
"""
BENCHMARK_SECTION_CP4812 = """## CP4812 source screen: Tantivy PR #3283 positional-delta merge reuse — 2026-12-29

Open [Tantivy PR #3283](https://github.com/quickwit-oss/tantivy/pull/3283)
adds crate-private access to already delta-encoded term positions and reuses
those deltas while merging both plain and sorted postings. The previous merge
path decoded each position to an absolute integer and rebuilt its delta, even
though a zero offset makes that round trip the identity. The PR says merged
files are byte-identical to main.

The PR's merge_segments benchmark alternated six baseline and five PR runs
from clean checkouts on Apple M1 with rustc 1.99.0. Median times were
216.7→190.7 ms (-12.0%), 438.8→381.6 ms (-13.0%), and 870.6→766.7 ms
(-11.9%) for three low-cardinality unsorted workloads. Sorted workloads were
394.3→366.9 ms (-7.0%), 808.1→753.6 ms (-6.7%), and 1,620.7→1,511.6 ms
(-6.7%). Unique-term controls were 3,754→3,762 ms unsorted and 4,239→4,150 ms
sorted, both described as noise. These are upstream results only.

Hatrie has no corresponding segment-merge path. TT-024's
materializedTextPosting stores each row and its absolute []int positions in
memory. MarshalTextIndex sorts tokens and writes row and position deltas
directly into one deterministic, bounded HTI1 snapshot; restore reconstructs
the in-memory postings. No function merges positional HTI1 segments. The
existing 20,000-row index-build, marshal, and restore measurements include
different whole-index work and are not comparable to Tantivy's merge
benchmark. A search found no non-test in-repository BuildTextIndex caller.

Deduplicate #3283 under existing FTS-017, alongside the segment-writer-copy
pattern; do not add a new source ID. FTS-019 records positional-postings
capability, FTS-229 is a distinct sorted-set DocValues ordinal adapter, and
FTS-056 is block-local plain string/byte fast-field storage. None supplies a
local merge owner. The TT-024 cursor A/A failure measures lookup, while its
token-update candidate covers incremental maintenance; neither tested a
segment writer. No #3283-specific Hatrie failure, implementation, parity run,
or candidate timing exists. Exclude direct transfer because the optimized
decode/re-encode merge is absent; keep HTI1 bytes and validation unchanged.
"""
FTS_017_PRODUCT_ROW_CP4812 = """| FTS-017 | Tantivy's segment writers avoid redundant copies and unnecessary flushes. Open PR [#3283](https://github.com/quickwit-oss/tantivy/pull/3283) reuses already delta-encoded term positions during plain and sorted postings merges instead of decoding them to absolute positions and rebuilding deltas. On Apple M1, alternating six baseline and five PR merge_segments runs report 6.7–13.0% lower medians for low-cardinality terms; unique-term controls are at noise. These are Tantivy measurements, not Hatrie results. | Hatrie has no FTS segment writer. \x60TT-024\x60 stores absolute positions in memory and exports one bounded deterministic \x60HTI1\x60 snapshot, writing row and position deltas directly. No positional-segment merge writer or non-test in-repository \x60BuildTextIndex\x60 caller exists. Existing build/marshal/restore measurements cover whole-index work, not segment copying. | Exclude direct transfer because Hatrie has no decode/re-encode merge path. Deduplicate under this existing FTS-017 row; preserve exact \x60HTI1\x60 bytes and validation. No matching merge attempt or candidate timing exists; \x60TT-024\x60 cursor A/A failures concern query lookup. |"""
CROSSWALK_017_ROW_CP4812 = """| FTS-017 | \x60CH-U09\x60 persists versioned SQL cache snapshots, not FTS segments; \x60CH-U13\x60/\x60CH-U48\x60 are in-memory FTS owners. | \x60TT-024\x60 exports one deterministic \x60HTI1\x60 text-index frame; it has no segment writer or merge pipeline. | \x60CH-25\x60/\x60CH-26\x60 cover postings and phrase behavior; \x60TR-21a\x60 builds a secondary index online, not FTS segments. | \x60C216\x60 selects dictionary layouts, not segment output. | \x60RPD-017\x60 covers lifetime-bounded buffer borrowing in wire/replication, while \x60RPD-031\x60/\x60RPD-032\x60 cover compaction memory/scheduling; neither owns an FTS segment writer. | Open Tantivy PR #3283 reuses stored position deltas in plain and sorted term-postings segment merges. Hatrie's \x60materializedTextPosting\x60 keeps absolute position integers in memory, and \x60MarshalTextIndex\x60 emits deltas once into a whole-index \x60HTI1\x60 frame; no merge of positional segments exists. Existing \x60TT-024\x60 build/marshal/restore timings do not isolate merge work. No non-test in-repository \x60BuildTextIndex\x60 caller, exact merge attempt, or local candidate timing was found. The \x60TT-024\x60 cursor A/A closure concerns query lookup, not this writer path. | Deduplicate #3283 under FTS-017 and exclude direct transfer because Hatrie has no segment-merge writer or caller. Preserve snapshot bytes and validation. |"""
FTS_057_PRODUCT_ROW_CP4813 = """| FTS-057 | Tantivy 0.27 generates per-segment tie-breaker fast fields with consecutive values from a random offset, preserved across merges. Open draft PR [#3395](https://github.com/quickwit-oss/tantivy/pull/3395) generalizes the 32-bit tie-breaker to opt-in 32/128-bit SequentialId fields. It is stacked on open PR [#3392](https://github.com/quickwit-oss/tantivy/pull/3392) for U128 columns and relies on open PR [#3391](https://github.com/quickwit-oss/tantivy/pull/3391) for LinearRuns compression. PR #3395 reports no comparative performance result; PR #3391's separate codec measurements remain under FTS-223. | Hatrie's \x60TokenPostingsIndex.MatchRankedInto\x60 orders by descending score and then ascending row ID. There is no segment-backed FTS fast-field or sort owner and no non-test ranked-index caller. The only local 128-bit type is signed \x60SQLDecimal128\x60 for decimal arithmetic and RowBinary; it is not a generic U128 fast field. FTS-223 and FTS-224 already cover the separate U128 codec and column-type dependencies. | Exclude direct transfer from the behavior-preserving goal: using a generated ID for ranking ties would replace the existing row-ID tie order, and the opt-in SequentialId adds schema/query behavior. No FTS-057-specific local implementation or timing exists; the closed WAND A/A attempts are a different pruning method. Do not treat FTS-223's codec benchmark as a PR #3395 result; add no new source ID. |"""
CROSSWALK_230_ROW_CP4814 = """| FTS-230 | No exact Product row; `CH-U11`/`CH-U49` discuss skip-index selection, not query-wrapper recognition for a date-histogram points-index fast path. | `CH-002` and `CH-048` use numeric segment min/max for SQL predicate pruning, not point-index aggregation rewrites. | `CH-24` covers skip-index diagnostics and `CH-38` aggregate state; neither rewrites point queries. | `C210` exposes an exact `TypedTable.Histogram` snapshot, with no SQL executor caller. | None: no Redpanda point-index date-aggregation or query-rewrite owner. | OpenSearch PR #24161 unwraps `BoostQuery` so a date range inside `bool.filter` reaches an existing points-index date-histogram rewrite. It also skips that path for positive `min_score` and score-dependent subaggregations. Hatrie has no point index, SQL `date_histogram`, or compatible aggregation rewrite owner; its on-demand `TypedTable.Histogram` is separate. Upstream bool-filter gains do not measure Hatrie. No exact local attempt or candidate timing exists. | Exclude direct transfer because the compatible point-index/date-aggregation path is absent. FTS-054 doc-value interval skipping and FTS-069 bulk collection are related to histograms but use different mechanisms. The recorded range-histogram planner regression is also a different method. |"""
FTS_230_PRODUCT_ROW_CP4814 = """| FTS-230 | OpenSearch PR [#24161](https://github.com/opensearch-project/OpenSearch/pull/24161) unwraps `BoostQuery` so a range inside `bool.filter` reaches the existing date-histogram points-index fast path; it also applies to auto-date and composite histograms. It skips the rewrite when `min_score > 0` or a subaggregation needs scores. On the first 10M `big5` documents, alternating two-run p50 service times report 53x for hourly and 18x for minute bool-filter ranges; top-level range was already optimized. One minute aggregation is 5% slower in one comparison (level in two others), and `avg` showed no consistent gain. These are OpenSearch results, not Hatrie measurements. | Hatrie has no points index or SQL date-histogram aggregation/rewrite. `TypedTable.Histogram` computes an on-demand exact snapshot and has no SQL executor caller. `ColumnarNumericSegments` prune SQL predicates by min/max, not by rewriting a range query into bucket collection. | Exclude direct transfer because Hatrie lacks the compatible point-index date-aggregation owner and caller. FTS-054 doc-value interval skipping and FTS-069 bulk collection are adjacent but distinct. No FTS-230-specific local attempt or timing exists; the earlier range-histogram planner regression is a different method. Keep query, score, and aggregation behavior unchanged. |"""
CROSSWALK_057_ROW_CP4813 = """| FTS-057 | \x60CH-U48\x60 owns ranked FTS but has no segment-generated tie-breaker; \x60CH-U18\x60 is primary-key mark pruning, not a sort key. | \x60CH-048\x60 has typed predicate kernels, not per-segment FTS sort fields. | \x60CH-25\x60/\x60CH-26\x60 own token postings; neither adds a generated sort field. | \x60T218\x60 is an ordered TREE index, not a generated per-segment FTS tie-breaker. | None: Hatrie has no local FTS segment-sort owner. | Tantivy 0.27 generates consecutive per-segment tie-breaker fields from random offsets and preserves them across merges. Open draft PR #3395 generalizes the 32-bit field to opt-in 32/128-bit SequentialId; open #3392 supplies U128 columns and open #3391 supplies LinearRuns. Hatrie's \x60TokenPostingsIndex.MatchRankedInto\x60 keeps descending-score/ascending-row-ID order and has no non-test ranked-index caller. \x60SQLDecimal128\x60 is signed decimal arithmetic/RowBinary, not a U128 fast field. FTS-223/224 already cover the dependencies. PR #3395 has no comparative performance result; the #3391 codec result is separate. No direct local attempt was found. | Exclude from the behavior-preserving scope because generated tie IDs change existing ranking tie order and SequentialId adds schema/query behavior. Keep the closed CH-U48 WAND calibrations separate; no Hatrie candidate timing ran and no new FTS ID is needed. |"""
CROSSWALK_230_ROW_CP4814 = """| FTS-230 | No exact Product row; `CH-U11`/`CH-U49` discuss skip-index selection, not query-wrapper recognition for a date-histogram points-index fast path. | `CH-002` and `CH-048` use numeric segment min/max for SQL predicate pruning, not point-index aggregation rewrites. | `CH-24` covers skip-index diagnostics and `CH-38` aggregate state; neither rewrites point queries. | `C210` exposes an exact `TypedTable.Histogram` snapshot, with no SQL executor caller. | None: no Redpanda point-index date-aggregation or query-rewrite owner. | OpenSearch PR #24161 unwraps `BoostQuery` so a date range inside `bool.filter` reaches an existing points-index date-histogram rewrite. It also skips that path for positive `min_score` and score-dependent subaggregations. Hatrie has no point index, SQL `date_histogram`, or compatible aggregation rewrite owner; its on-demand `TypedTable.Histogram` is separate. Upstream bool-filter gains do not measure Hatrie. No exact local attempt or candidate timing exists. | Exclude direct transfer because the compatible point-index/date-aggregation path is absent. FTS-054 doc-value interval skipping and FTS-069 bulk collection are related to histograms but use different mechanisms. The recorded range-histogram planner regression is also a different method. |"""
ADOPTION_DATE_HISTOGRAM_FILTER_CP4814 = """| date-histogram-bool-filter-rewrite | FTS-230 | excluded | CP4814 | OpenSearch #24161 recognizes a date range under `bool.filter` for an existing points-index histogram fast path, with `min_score` and score-dependent subaggregation guards. Hatrie has no points index or SQL date-histogram caller; `TypedTable.Histogram` is a separate snapshot API. FTS-054 interval skipping and FTS-069 collection batching are distinct. |"""
BENCHMARK_SECTION_CP4814 = """## CP4814 source screen: OpenSearch PR #24161 date histograms under bool filters — 2026-12-29

Open [OpenSearch PR #24161](https://github.com/opensearch-project/OpenSearch/pull/24161)
unwraps a `BoostQuery` around a filter-only bool query so a date range inside
`bool.filter` can use the existing points-index date-histogram rewrite. The
path also covers auto-date and composite histogram sources. The PR skips this
path when `min_score` is positive or a subaggregation needs scores, addressing
cases where bypassing per-document collection would count below-threshold
documents or leave score-dependent aggregations without a scorer.

On the first 10M `big5` documents on Apple Silicon, the PR reports alternating
two-run p50 service times of 66.9/64.8 ms to 1.25/1.23 ms for hourly buckets
and 103.7/72.0 ms to 4.71/4.77 ms for minute buckets with the range in
`bool.filter`. The same minute range as a top-level query was already fast
(4.48/4.50 to 4.23/4.11 ms). One `date_histogram_minute_agg` comparison was
5% slower (5.35/5.13 to 5.54/5.53 ms), but two other comparisons were level;
`avg` subaggregation showed no consistent gain. The PR reports identical
responses across 114 benchmark operations and passing integration, cluster,
and precommit checks. These are source-author OpenSearch results; they are
not verified Hatrie measurements.

Hatrie has no points index, query-wrapper rewrite for date aggregation, or
SQL `date_histogram` caller. `ColumnarNumericSegments` use min/max summaries
to reject disjoint SQL predicate segments, not to bulk-collect matching rows
into histogram buckets. `TypedTable.Histogram` is an independent exact
snapshot API with no SQL executor caller. FTS-054 covers doc-value interval
skipping during histogram collection; FTS-069 covers bulk aggregation
collection. Both are adjacent to this PR but use distinct mechanisms.

No exact FTS-230 local attempt or candidate timing was found. The earlier
range-histogram planner regression (+59.3% broad and +17.0% selective latency)
is a different planner method; the closed CH-U48 WAND schedules concern
ranked-postings pruning and do not apply. Exclude direct transfer because the
compatible owner and caller are absent. No Hatrie code or behavior changed.
"""
CROSSWALK_057_ROW_CP4813 = """| FTS-057 | \x60CH-U48\x60 owns ranked FTS but has no segment-generated tie-breaker; \x60CH-U18\x60 is primary-key mark pruning, not a sort key. | \x60CH-048\x60 has typed predicate kernels, not per-segment FTS sort fields. | \x60CH-25\x60/\x60CH-26\x60 own token postings; neither adds a generated sort field. | \x60T218\x60 is an ordered TREE index, not a generated per-segment FTS tie-breaker. | None: Hatrie has no local FTS segment-sort owner. | Tantivy 0.27 generates consecutive per-segment tie-breaker fields from random offsets and preserves them across merges. Open draft PR #3395 generalizes the 32-bit field to opt-in 32/128-bit SequentialId; open #3392 supplies U128 columns and open #3391 supplies LinearRuns. Hatrie's \x60TokenPostingsIndex.MatchRankedInto\x60 keeps descending-score/ascending-row-ID order and has no non-test ranked-index caller. \x60SQLDecimal128\x60 is signed decimal arithmetic/RowBinary, not a U128 fast field. FTS-223/224 already cover the dependencies. PR #3395 has no comparative performance result; the #3391 codec result is separate. No direct local attempt was found. | Exclude from the behavior-preserving scope because generated tie IDs change existing ranking tie order and SequentialId adds schema/query behavior. Keep the closed CH-U48 WAND calibrations separate; no Hatrie candidate timing ran and no new FTS ID is needed. |"""
ADOPTION_RANK_TIES_OLD_CP4813 = """| generated-ranking-ties | FTS-057 | excluded | CP4162 | Generated segment order could replace deterministic row-ID ties. |"""
ADOPTION_RANK_TIES_CP4813 = """| generated-ranking-ties | FTS-057 | excluded | CP4813 | CP4162 established Hatrie's deterministic row-ID tie order. Draft Tantivy #3395 adds 32/128-bit SequentialId fields; FTS-223/224 already cover its U128 dependencies. Hatrie has no segment-backed FTS fast-field owner or non-test ranked caller. Using generated IDs would change ranking ties and add schema/query behavior; #3391 codec results are not #3395 performance evidence. |"""
BENCHMARK_SECTION_CP4813 = """## CP4813 source screen: Tantivy PR #3395 generated SequentialId fast fields — 2026-12-29

Open draft [Tantivy PR #3395](https://github.com/quickwit-oss/tantivy/pull/3395)
generalizes the existing 32-bit generated tie-breaker into opt-in 32/128-bit
SequentialId fields. Generated values are consecutive within each segment,
begin at a random offset, and remain stable through segment merges. The PR
keeps the old 32-bit Rust aliases and JSON representation for rolling
compatibility. Its 128-bit writer uses the U128 column substrate from open
PR [#3392](https://github.com/quickwit-oss/tantivy/pull/3392) and the
LinearRuns codec from open PR
[#3391](https://github.com/quickwit-oss/tantivy/pull/3391).

PR #3395 supplies tests but no comparative performance measurements. PR
#3391 separately reports large synthetic codec gains for 600,000 sequential
u128 values in 60 runs; those numbers remain under FTS-223 and do not measure
the SequentialId schema or ranking path. FTS-224 already records the U128
type/query/aggregation substrate. This screen adds no FTS ID.

Hatrie's \x60TokenPostingsIndex.MatchRankedInto\x60 sorts by descending score and
then ascending row ID. It has no segment-backed FTS fast-field or sort owner,
and there is no non-test ranked-index caller. Hatrie's \x60SQLDecimal128\x60 is a
signed decimal coefficient for arithmetic and RowBinary, not an unsigned
128-bit fast field. Using generated sequential values for ranking ties would
replace the existing row-ID order; adding a SequentialId field also introduces
schema and query behavior outside the behavior-preserving optimization goal.

No FTS-057-specific local implementation or timing attempt was found. The
closed CH-U48 WAND A/A attempts cover pruning and are not tie-breaker evidence.
Exclude direct transfer under FTS-057; keep FTS-223 and FTS-224 as separate
dependency rows. No Hatrie code, correctness test, or candidate timing ran.
"""
ADOPTION_SEGMENT_COPY_OLD = """| segment-writer-copy | FTS-017 | excluded | CP3240 CP4812 | Tantivy #3283 reuses stored positional deltas during segment merges. Hatrie TT-024 stores absolute positions in memory and writes one whole-index HTI1 snapshot; no positional-segment merge writer or caller exists. |"""
ADOPTION_SEGMENT_COPY_CP4812 = """| segment-writer-copy | FTS-017 | excluded | CP4812 | CP3240 initially excluded caller-owned snapshots without a comparable segment flush path. Tantivy #3283 reuses stored positional deltas during segment merges. Hatrie TT-024 stores absolute positions in memory and writes one whole-index HTI1 snapshot; no positional-segment merge writer or caller exists. |"""
CLEANUP_FAILURE_OLD = """The first CP4812 idempotent source verification failed because line replacements retained old anchor text and proposed duplicate evidence in FTS_PRODUCT_IDEAS.md and INSPIRATION_CROSSWALK.md; catalog gates did not run, and the immediate owned-temp audit was 0. After those anchors were corrected, the first full catalog chain reached verify-catalog-adoption and failed because segment-writer-copy named two checkpoints, which the audit does not accept. Earlier gates in that chain passed; benchmark Markdown validation and diff check were skipped. Its immediate owned-temp audit was 0. The evidence row now uses CP4812 alone and names CP3240 in its prose."""
CLEANUP_FAILURE_CP4812 = """The first idempotent verification kept proposing duplicate source text because its substring replacement retained the matched anchor; no catalog gates ran and the temp audit was 0. The first full catalog chain later stopped at verify-catalog-adoption because its evidence row contained two checkpoint IDs; earlier stages passed, later benchmark and diff checks were skipped, and the temp audit was 0. After fixing the checkpoint field, the complete validator sequence passed. Final diff review then found duplicated #3283 details in the FTS-017 rows because the source verifier accepted partial substring updates. No Hatrie code changed. The helper now replaces each complete FTS-017 row canonically and its line-set idempotence check passed; the source verifier and full catalog gate rerun also passed."""
CP4812_CLEANUP_PENDING = "- CP4812 is deduplicated under existing FTS-017, so the supplementary FTS denominator and global mechanism counts do not increase. Post-edit catalog validation pending."
CP4812_CLEANUP_VALIDATED = "- CP4812 is deduplicated under existing FTS-017; no source ID or mechanism was added. Post-edit gates passed: FTS 229/229; 1,061 IDs, zero unmapped, 1,340 edges, 1,066 mechanisms (586 represented, 246 excluded, 234 held), global eligible 0; FTS self-test 15, inspiration self-test 12, adoption tests 8, source-updater self-test, benchmark Markdown validation, and diff check. No Go candidate test or timing ran because Hatrie has no matching segment-merge owner. Every immediate owned-temp audit returned total 0, remaining: []. Source publication pending."
CLEANUP_RECEIPT_OLD = CP4812_CLEANUP_VALIDATED
CP4813_CLEANUP_PENDING = "- CP4813 deduplicates Tantivy PR #3395 under existing FTS-057; no source ID or mechanism was added. Post-edit catalog validation pending."
CP4813_CLEANUP_GIT_INVENTORY = "- Git inventory review found eight task-owned modified paths, no staged changes, and no nonignored untracked paths. The 27 ignored entries match the prior inventory: 18 local branch-recovery helpers with no current callers, seven explicitly ignored recovery-evidence paths, and two generated Svelte build/dependency directories. Preserve recovery evidence; no extra ignore rule or cleanup is needed."
CP4813_CLEANUP_PLAN_FAILURE = "- The first follow-up plan returned already applied because insert-before treats an existing heading as complete and missed the Git inventory note; no files changed, and the owned-temp audit was 0. A plain replace then duplicated the note and idempotence verification caught it; no catalog validation was affected, and the owned-temp audit remained 0. The updater now replaces the exact CP4813 section bounded by the CP4812 heading; idempotent verification passed, and the full catalog gates and Markdown validation passed again."


@dataclass(frozen=True)
class Edit:
    path: str
    operation: str
    anchor: str
    replacement: str
    old: str = ""
    end_marker: str = ""


def apply_edit(text: str, edit: Edit) -> str:
    if edit.operation == "replace":
        if edit.anchor not in text:
            if edit.replacement in text:
                return text
            raise ValueError(f"missing replacement anchor in {edit.path}: {edit.anchor!r}")
        if text.count(edit.anchor) != 1:
            raise ValueError(f"replacement anchor is not unique in {edit.path}: {edit.anchor!r}")
        return text.replace(edit.anchor, edit.replacement, 1)

    if edit.operation in {"insert-after", "insert-before"}:
        if edit.replacement.rstrip("\n") in text:
            return text
        first_line = edit.replacement.splitlines()[0] if edit.replacement.splitlines() else ""
        if edit.operation == "insert-before" and first_line.startswith("## ") and text.count(first_line) == 1:
            return text
        lines = text.splitlines(keepends=True)
        matches = [idx for idx, line in enumerate(lines) if line.startswith(edit.anchor)]
        if len(matches) != 1:
            raise ValueError(f"line anchor is not unique in {edit.path}: {edit.anchor!r}")
        index = matches[0] + (1 if edit.operation == "insert-after" else 0)
        if index and not lines[index - 1].endswith("\n"):
            lines[index - 1] += "\n"
        lines.insert(index, edit.replacement.rstrip("\n") + "\n")
        return "".join(lines)

    if edit.operation == "line-replace":
        lines = text.splitlines(keepends=True)
        matches = [idx for idx, line in enumerate(lines) if line.startswith(edit.anchor)]
        if len(matches) != 1:
            raise ValueError(f"line anchor is not unique in {edit.path}: {edit.anchor!r}")
        index = matches[0]
        if edit.replacement in lines[index]:
            return text
        if edit.old not in lines[index]:
            raise ValueError(f"line text missing in {edit.path}: {edit.old!r}")
        if lines[index].count(edit.old) != 1:
            raise ValueError(f"line text is not unique in {edit.path}: {edit.old!r}")
        lines[index] = lines[index].replace(edit.old, edit.replacement, 1)
        return "".join(lines)

    if edit.operation == "line-set":
        lines = text.splitlines(keepends=True)
        matches = [idx for idx, line in enumerate(lines) if line.startswith(edit.anchor)]
        if len(matches) != 1:
            raise ValueError(f"line anchor is not unique in {edit.path}: {edit.anchor!r}")
        index = matches[0]
        if lines[index].rstrip("\r\n") == edit.replacement.rstrip("\r\n"):
            return text
        ending = "\n" if lines[index].endswith("\n") else ""
        lines[index] = edit.replacement.rstrip("\r\n") + ending
        return "".join(lines)

    if edit.operation == "section-replace":
        start = text.find(edit.anchor)
        if start < 0:
            if edit.replacement in text:
                return text
            raise ValueError(f"section start missing in {edit.path}: {edit.anchor!r}")
        if text.count(edit.anchor) != 1:
            raise ValueError(f"section start is not unique in {edit.path}: {edit.anchor!r}")
        end = text.find(edit.end_marker, start)
        if end < 0:
            raise ValueError(f"section end missing in {edit.path}: {edit.end_marker!r}")
        return text[:start] + edit.replacement.rstrip() + "\n\n" + text[end:]

    if edit.operation == "append":
        if edit.anchor in text:
            return text
        return text.rstrip() + "\n\n" + edit.replacement.rstrip() + "\n"

    raise ValueError(f"unknown edit operation {edit.operation!r}")


def adoption_snapshot(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,060 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 211/211, and supplementary FTS 228/228. It found zero unmapped
IDs, 1,339 source-to-mechanism edges, and 1,065 distinct mechanisms:
586 represented, 245 excluded, 234 held, zero unresolved, and zero
eligible. CP4810 adds FTS-228 for Lucene's clustered Roaring run containers.
Hatrie's current `RoaringBitmap` owner is relevant, but its public snapshot
and visitor APIs expose only array and bitset views, and no matched local
benchmark exists. Keep the mechanism held pending private-representation
parity and stable same-source controls. The ledger-derived eligible count
remains zero. Held rows still require their recorded evidence, controls,
or caller conditions.
See CP4810 in `GOAL_PROGRESS.md`. A complete ID map does not convert a
held mechanism into an eligible optimization."""


def adoption_snapshot_cp4811(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,061 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 211/211, and supplementary FTS 229/229. It found zero unmapped
IDs, 1,340 source-to-mechanism edges, and 1,066 distinct mechanisms:
586 represented, 246 excluded, 234 held, zero unresolved, and zero
eligible. CP4811 adds FTS-229 for Lucene's multi-valued sorted-set DocValues
ordinal adapter. Hatrie has no persistent DocValues writer or merge consumer,
so the direct transfer is excluded. The ledger-derived eligible count remains
zero. See CP4811 in `GOAL_PROGRESS.md`. A complete ID map does not convert an
excluded or held mechanism into an eligible optimization."""


def adoption_snapshot_cp4812(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

\x60make -s verify-catalog-adoption\x60 reconciled 1,061 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 211/211, and supplementary FTS 229/229. It found zero unmapped
IDs, 1,340 source-to-mechanism edges, and 1,066 distinct mechanisms:
586 represented, 246 excluded, 234 held, zero unresolved, and zero
eligible. CP4812 screened open Tantivy PR #3283 and deduplicated its
positional-delta merge reuse under existing FTS-017. Hatrie has no
segment-merge writer or caller; no new source ID or mechanism was added.
The ledger-derived eligible count remains zero. See CP4812 in
\x60GOAL_PROGRESS.md\x60. A complete ID map does not convert an excluded or held
mechanism into an eligible optimization."""


def adoption_snapshot_cp4813(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,061 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 211/211, and supplementary FTS 229/229. It found zero unmapped
IDs, 1,340 source-to-mechanism edges, and 1,066 distinct mechanisms:
586 represented, 246 excluded, 234 held, zero unresolved, and zero
eligible. CP4813 screened draft Tantivy PR #3395 under existing FTS-057;
no source ID or mechanism was added. The direct transfer is excluded because
generated ranking IDs would change Hatrie's deterministic row-ID tie order
and SequentialId adds schema/query behavior. FTS-223/224 already cover the
separate codec and U128 dependencies. The ledger-derived eligible count
remains zero. See CP4813 in `GOAL_PROGRESS.md`. A complete ID map does not
convert an excluded or held mechanism into an eligible optimization."""


def source_edits(snapshot_at: str) -> list[Edit]:
    fts_map_row = "| FTS-228 | " + FTS_228_ROW.split("| FTS-228 | ", 1)[1]
    crosswalk_row = "| FTS-228 | " + CROSSWALK_228_ROW.split("| FTS-228 | ", 1)[1]
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 220 patterns reconciled on 2026-12-29.", "Supplementary seed map with 228 patterns reconciled on 2026-12-29."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-227 |", fts_map_row),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "| 228 |", "| 227 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "CP4809 screens PR #3352 under FTS-227; CP4810 screens Lucene PR #17191 run containers under FTS-228.", "CP4809 screens PR #3352 under FTS-227."),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "maps 228/228", "maps 227/227"),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 227 supplementary FTS IDs gives 1059 audited IDs.", "Adding 228 supplementary FTS IDs gives 1060 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-227)", "## FTS primary-catalog deduplication (FTS-001 through FTS-228)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-227 |", crosswalk_row),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| boolean-intersection-scorer-retention | FTS-227 |", "| roaring-run-container | FTS-228 | held | CP4810 | Lucene's per-block RunDocIdSet may fit Hatrie's internal RoaringBitmap owner, but public snapshot/visitor views expose array and bitset payloads only. Hold for exact Add/Remove/clone/restore/view parity and stable clustered, fragmented, and random controls; no local candidate timing exists. |"),
        Edit("BENCHMARK.md", "append", "## CP4810 source screen:", BENCHMARK_SECTION),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4810, PENDING_CP4810),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4808 source-inventory validation —", """## CP4810 source-inventory validation — 2026-12-29

- Baseline catalog validators passed before source-document edits: FTS self-test 15, FTS map/crosswalk 227/227, inspiration self-test 12, adoption tests 8, 1,059 IDs, zero unmapped, 1,338 edges, and 1,064 mechanisms (586 represented, 245 excluded, 233 held, zero unresolved, zero eligible). The immediate owned-temp audit returned total 0, `remaining: []`.
- Baseline `make -s -f /home/kyz/.local/opt/agent-tools/Makefile test PKG=./hat/hatDataStructure RUN='^(TestRoaringBitmapFixedBitmapBackingPreservesTransitions|TestFTS104DenseRange)$'` passed; the runner reported 11 tests in 0.73 s. Its immediate owned-temp audit returned total 0, `remaining: []`.
- Post-edit catalog validation pending.
- Lucene PR #17191 is source-only evidence and reports no comparative benchmark figures. No Hatrie run-container code or candidate timing ran; the candidate remains held pending public-view parity and stable matched controls."""),
    ]


def source_edits_cp4811(snapshot_at: str) -> list[Edit]:
    fts_map_row = "| FTS-229 | " + FTS_229_ROW.split("| FTS-229 | ", 1)[1]
    crosswalk_row = "| FTS-229 | " + CROSSWALK_229_ROW.split("| FTS-229 | ", 1)[1]
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 228 patterns reconciled on 2026-12-29.", "Supplementary seed map with 229 patterns reconciled on 2026-12-29."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-228 |", fts_map_row),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "| 229 |", "| 227 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "CP4809 screens PR #3352 under FTS-227; CP4810 screens Lucene PR #17191 run containers under FTS-228; CP4811 screens Lucene PR #17219 multi-valued DocValues ordinal buffering under FTS-229.", "CP4809 screens PR #3352 under FTS-227."),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "maps 229/229", "maps 227/227"),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 228 supplementary FTS IDs gives 1060 audited IDs.", "Adding 229 supplementary FTS IDs gives 1061 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-228)", "## FTS primary-catalog deduplication (FTS-001 through FTS-229)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-228 |", crosswalk_row),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4811(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| roaring-run-container | FTS-228 |", "| sortedset-ordinal-write-buffer | FTS-229 | excluded | CP4811 | Lucene avoids eager ordinal staging in its multi-valued DocValues writer. Hatrie has no persistent DocValues writer or segment merge consumer; in-memory tuple/column offsets are separate. |"),
        Edit("BENCHMARK.md", "append", "## CP4811 source screen:", BENCHMARK_SECTION_CP4811),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4811, PENDING_CP4811),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4810 source-inventory validation —", """## CP4811 source-inventory validation — 2026-12-29

- Baseline catalog validators passed before source-document edits: FTS self-test 15, FTS map/crosswalk 228/228, inspiration self-test 12, adoption tests 8, 1,060 IDs, zero unmapped, 1,339 edges, and 1,065 mechanisms (586 represented, 245 excluded, 234 held, zero unresolved, zero eligible). The immediate owned-temp audit returned total 0, `remaining: []`.
- Three read-only CP4811 plans exposed missed update anchors: reversed line-replacement arguments left the displayed FTS count at 227 after CP4810 and omitted its history entry, then the pending checklist sentence differed by the word `open`. No plan changed files. The source update now writes the reconciled final 229 count with the full CP4810/CP4811 history and uses the exact current progress sentence.
- The first post-apply source-update verification failed because it replayed intermediate 227→228→229 edits against the already-final 229 row. The next verification failed because a blank-line normalization edit matched its own replacement and planned a second blank; that edit was removed, preserving the one-empty-line Markdown separator. Catalog gates were skipped by both stopped commands; each immediate owned-temp audit returned total 0. The source plan now writes directly to final counts/history and verifies idempotently.
- Open Lucene PR #17219 reports upstream CPU reductions of 23.6% for one multi-valued field merge, 17.7% for that field's flush, and 4.4% for merging all 24 DocValues fields on a 33.3M-document index. These results do not measure Hatrie.
- No Hatrie production code, parity test, candidate timing, or persistent DocValues writer change ran; the direct transfer is excluded for lack of a current owner and matched workload.
- Post-edit catalog validation pending."""),
        Edit("TMP_TEST_CLEANUP_20261010.md", "line-replace", "- Three read-only CP4811 plans exposed missed update anchors:", "- Three read-only CP4811 plans exposed missed update anchors: reversed line-replacement arguments left the displayed FTS count at 227 after CP4810 and omitted its history entry, then the pending checklist sentence differed by the word `open`. No plan changed files. The updater now sets the final 229 display and full CP4810/CP4811 history and matches the current progress sentence.", "- Three read-only CP4811 plans exposed missed update anchors: reversed line-replacement arguments left the displayed FTS count at 227 after CP4810 and omitted its history entry, then the pending checklist sentence differed by the word `open`. No plan changed files. The updater now restores the 227→228 row/count and CP4810 history before applying CP4811's 228→229 update, and uses the exact current progress sentence; rerun the full gates."),
        Edit("TMP_TEST_CLEANUP_20261010.md", "line-replace", "- The first post-apply source-update verification failed because it replayed intermediate 227→228→229 edits against the already-final 229 row.", "- The first post-apply source-update verification failed because it replayed intermediate 227→228→229 edits against the already-final 229 row. The next verification failed because a blank-line normalization edit matched its own replacement and planned a second blank; that edit was removed, preserving the one-empty-line Markdown separator. Catalog gates were skipped by both stopped commands; each immediate owned-temp audit returned total 0. The source plan now writes directly to final counts/history and verifies idempotently.", "- The first post-apply source-update verification failed because it replayed intermediate 227→228→229 edits against the already-final 229 row. Catalog gates were skipped by that stopped command; the immediate owned-temp audit still returned total 0. The plan now writes directly to the reconciled final count and history and must verify idempotently before the catalog suite runs."),
    ]


def source_edits_cp4812(snapshot_at: str) -> list[Edit]:
    progress = """- [ ] CP4812 source screen prepared under existing FTS-017: open Tantivy PR #3283 copies stored positional deltas directly during term-postings segment merges. It reports 6.7–13.0% faster low-cardinality merge cases on an Apple M1, with unique-term cases at noise. Hatrie's TT-024 stores absolute positions in memory and emits deltas into one deterministic HTI1 snapshot; it has no segment-merge writer or in-repository non-test BuildTextIndex caller. Deduplicate under FTS-017 and add no ID. No Hatrie candidate timing or production edit ran. Keep open until catalog gates and publication pass."""
    cleanup_section = """## CP4812 source-inventory validation — 2026-12-29

- Baseline catalog validators passed before source-document edits: FTS self-test 15, FTS map/crosswalk 229/229, inspiration self-test 12, adoption tests 8, 1,061 IDs, zero unmapped, 1,340 edges, and 1,066 mechanisms (586 represented, 246 excluded, 234 held, zero unresolved, zero eligible). The immediate owned-temp audit returned total 0, remaining: [].
- Tantivy PR #3283 is open and reports upstream-only merge-time improvements. Hatrie's positional index stores absolute positions and emits deltas directly into one HTI1 snapshot; it has no segment-merge writer or non-test BuildTextIndex caller. No Hatrie implementation or candidate timing ran.
- The first CP4812 idempotent source verification failed because line replacements retained old anchor text and proposed duplicate evidence in FTS_PRODUCT_IDEAS.md and INSPIRATION_CROSSWALK.md; catalog gates did not run, and the immediate owned-temp audit was 0. After those anchors were corrected, the first full catalog chain reached verify-catalog-adoption and failed because segment-writer-copy named two checkpoints, which the audit does not accept. Earlier gates in that chain passed; benchmark Markdown validation and diff check were skipped. Its immediate owned-temp audit was 0. The evidence row now uses CP4812 alone and names CP3240 in its prose.
- CP4812 is deduplicated under existing FTS-017; no source ID or mechanism was added. Post-edit gates passed: FTS 229/229; 1,061 IDs, zero unmapped, 1,340 edges, 1,066 mechanisms (586 represented, 246 excluded, 234 held), global eligible 0; FTS self-test 15, inspiration self-test 12, adoption tests 8, source-updater self-test, benchmark Markdown validation, and diff check. No Go candidate test or timing ran because Hatrie has no matching segment-merge owner. Every immediate owned-temp audit returned total 0, remaining: []. Source publication pending."""
    summary_old = "CP4811 screens Lucene PR #17219 multi-valued DocValues ordinal buffering under FTS-229. \x60verify-fts-catalog-crosswalk\x60 maps 229/229"
    summary_new = "CP4811 screens Lucene PR #17219 multi-valued DocValues ordinal buffering under FTS-229; CP4812 screens Tantivy PR #3283 under existing FTS-017 and adds no ID. \x60verify-fts-catalog-crosswalk\x60 maps 229/229"
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "line-set", "| FTS-017 |", FTS_017_PRODUCT_ROW_CP4812),
        Edit("INSPIRATION_CROSSWALK.md", "line-set", "| FTS-017 |", CROSSWALK_017_ROW_CP4812),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", summary_new, old=summary_old),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4812(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "replace", ADOPTION_SEGMENT_COPY_OLD, ADOPTION_SEGMENT_COPY_CP4812),
        Edit("BENCHMARK.md", "append", "## CP4812 source screen:", BENCHMARK_SECTION_CP4812),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4812, progress),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4811 source-inventory validation —", cleanup_section),
        Edit("TMP_TEST_CLEANUP_20261010.md", "replace", CLEANUP_FAILURE_OLD, CLEANUP_FAILURE_CP4812),
        Edit("TMP_TEST_CLEANUP_20261010.md", "replace", CP4812_CLEANUP_PENDING, CP4812_CLEANUP_VALIDATED),
    ]


def source_edits_cp4813(snapshot_at: str) -> list[Edit]:
    cleanup_section = """## CP4813 source-inventory validation — 2026-12-29

- Baseline catalog validators passed before source-document edits: FTS self-test 15, FTS map/crosswalk 229/229, inspiration self-test 12, adoption tests 8, 1,061 IDs, zero unmapped, 1,340 edges, and 1,066 mechanisms (586 represented, 246 excluded, 234 held, zero unresolved, zero eligible). The immediate owned-temp audit returned total 0, `remaining: []`.
- Open draft Tantivy PR #3395 generalizes generated segment tie-breakers to opt-in 32/128-bit SequentialId fields. It depends on open #3392 U128 columns and #3391 LinearRuns; FTS-224 and FTS-223 already cover those dependencies. PR #3395 has tests but no comparative performance result; #3391's separate codec measurements are not evidence for #3395.
- Hatrie `TokenPostingsIndex.MatchRankedInto` preserves descending-score then ascending-row-ID order, with no segment-backed FTS fast-field owner or non-test ranked caller. `SQLDecimal128` is signed decimal arithmetic/RowBinary, not a generic U128 fast field. Generated IDs would change ranking ties, and SequentialId adds schema/query behavior. No matching local implementation or attempt was found; closed CH-U48 WAND A/A attempts cover a different pruning method.
- No Hatrie code, candidate parity test, or candidate timing ran because direct transfer fails the behavior-preservation and owner checks.
- CP4813 deduplicates Tantivy PR #3395 under existing FTS-057; no source ID or mechanism was added. Post-edit catalog validation pending."""
    cleanup_section += "\n" + CP4813_CLEANUP_GIT_INVENTORY + "\n" + CP4813_CLEANUP_PLAN_FAILURE
    summary_old = "CP4811 screens Lucene PR #17219 multi-valued DocValues ordinal buffering under FTS-229; CP4812 screens Tantivy PR #3283 under existing FTS-017 and adds no ID. `verify-fts-catalog-crosswalk` maps 229/229"
    summary_new = "CP4811 screens Lucene PR #17219 multi-valued DocValues ordinal buffering under FTS-229; CP4812 screens Tantivy PR #3283 under existing FTS-017 and adds no ID; CP4813 screens draft Tantivy PR #3395 under existing FTS-057 and adds no ID. `verify-fts-catalog-crosswalk` maps 229/229"
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "line-set", "| FTS-057 |", FTS_057_PRODUCT_ROW_CP4813),
        Edit("INSPIRATION_CROSSWALK.md", "line-set", "| FTS-057 |", CROSSWALK_057_ROW_CP4813),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", summary_new, old=summary_old),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4813(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "replace", ADOPTION_RANK_TIES_OLD_CP4813, ADOPTION_RANK_TIES_CP4813),
        Edit("BENCHMARK.md", "append", "## CP4813 source screen:", BENCHMARK_SECTION_CP4813),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4813, PENDING_CP4813),
        Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4813 source-inventory validation — 2026-12-29", cleanup_section, end_marker="## CP4812 source-inventory validation — 2026-12-29"),
    ]


CP4814_CLEANUP_PENDING = """## CP4814 source-inventory validation — 2026-12-29

- Baseline catalog gates passed before edits: FTS source map 229/229, crosswalk 229/229, 1,061 IDs, zero unmapped, 1,340 edges, 1,066 mechanisms (586 represented, 246 excluded, 234 held), and zero eligible. The immediate owned-temp audit returned total 0, `remaining: []`.
- OpenSearch PR #24161 is open and non-draft. It unwraps `BoostQuery` around a date range under `bool.filter`, and guards the existing points-index histogram rewrite for positive `min_score` and score-dependent subaggregations. Its `big5` figures are source-product measurements.
- Hatrie has no points index, SQL date-histogram caller, or compatible aggregation rewrite. `TypedTable.Histogram` is a separate exact snapshot with no SQL executor caller. FTS-054 interval skipping and FTS-069 bulk collection are adjacent but distinct; the prior range-histogram planner regression is a different method.
- No FTS-230-specific Hatrie attempt or candidate timing was found. No production code or behavior changed. The source row is excluded for lack of a compatible owner and caller.
- The first post-apply updater verification stopped at `INSPIRATION_CROSSWALK.md`: a line-replace edit matched its old prefix even though the full appended replacement was already present. No later catalog checks ran. The helper now checks the complete replacement first, and its self-test covers this overlapping idempotence case.
- The pre-edit Git inventory had no staged, modified, or nonignored untracked paths. Twenty-seven existing ignored paths remain classified and preserved: 18 local branch-review/recovery helpers, seven recovery-evidence paths, and two generated Svelte output/dependency directories. No task-owned temporary paths remain.
- CP4814 source and receipt publication are pending catalog gates and the primary-branch push."""


def source_edits_cp4814(snapshot_at: str) -> list[Edit]:
    adoption_snapshot = f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,062 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 211/211, and supplementary FTS 230/230. It found zero unmapped
IDs, 1,341 source-to-mechanism edges, and 1,067 distinct mechanisms:
586 represented, 247 excluded, 234 held, zero unresolved, and zero
eligible. CP4814 adds FTS-230 for OpenSearch PR #24161's `bool.filter`
date-range recognition in the existing points-index histogram rewrite.
Hatrie has no compatible point-index/date-aggregation owner or SQL caller;
`TypedTable.Histogram` is an independent exact snapshot API. FTS-054 interval
skipping and FTS-069 bulk collection are distinct adjacent methods. The
ledger-derived eligible count remains zero. See CP4814 in `GOAL_PROGRESS.md`.
A complete ID map does not convert an excluded or held mechanism into an
eligible optimization."""


    crosswalk_summary_old = "CP4813 screens draft Tantivy PR #3395 under existing FTS-057 and adds no ID."
    crosswalk_summary_new = crosswalk_summary_old + " CP4814 adds FTS-230 for OpenSearch PR #24161's date-histogram bool-filter rewrite."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 229 patterns reconciled on 2026-12-29.", "Supplementary seed map with 230 patterns reconciled on 2026-12-29."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-229 |", FTS_230_PRODUCT_ROW_CP4814),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "| 230 |", "| 229 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", crosswalk_summary_new, old=crosswalk_summary_old),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "maps 230/230", "maps 229/229"),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 229 supplementary FTS IDs gives 1061 audited IDs.", "Adding 230 supplementary FTS IDs gives 1062 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-229)", "## FTS primary-catalog deduplication (FTS-001 through FTS-230)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-229 |", CROSSWALK_230_ROW_CP4814),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot, end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "append", "| date-histogram-bool-filter-rewrite |", ADOPTION_DATE_HISTOGRAM_FILTER_CP4814),
        Edit("BENCHMARK.md", "append", "## CP4814 source screen:", BENCHMARK_SECTION_CP4814),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4814, PENDING_CP4814),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4813 source-inventory validation — 2026-12-29", CP4814_CLEANUP_PENDING),
    ]


def adoption_snapshot_cp4819(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,065 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 211/211, and supplementary FTS 233/233. It found zero unmapped
IDs, 1,344 source-to-mechanism edges, and 1,070 distinct mechanisms:
587 represented, 249 excluded, 234 held, zero unresolved, and zero
eligible. CP4819 adds FTS-233 for Tantivy PR #3378's bounded decode
preallocation and checked VInt/offset handling. Hatrie's binary readers
already reject malformed varints and impossible collection counts before
allocation, so the source is represented by existing safeguards. The
ledger-derived eligible count remains zero. See CP4819 in
`GOAL_PROGRESS.md`. A complete ID map does not convert an excluded or held
mechanism into an eligible optimization."""


def adoption_snapshot_cp4820(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,065 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 211/211, and supplementary FTS 233/233. It found zero unmapped
IDs, 1,344 source-to-mechanism edges, and 1,070 distinct mechanisms:
587 represented, 249 excluded, 234 held, zero unresolved, and zero
eligible. CP4820 screens Tantivy issue #3389 under existing FTS-001. It
reports a correctness failure in segment-local BM25 block bounds when
segment and searcher-wide average field lengths differ; Hatrie has no
segmented ranked index or segment-local bound cache. No source ID or
eligible mechanism was added. The ledger-derived eligible count remains
zero. See CP4820 in `GOAL_PROGRESS.md`. A complete ID map does not convert
an excluded or held mechanism into an eligible optimization."""


def adoption_snapshot_cp4821(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,065 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 211/211, and supplementary FTS 233/233. It found zero unmapped
IDs, 1,344 source-to-mechanism edges, and 1,070 distinct mechanisms:
587 represented, 249 excluded, 234 held, zero unresolved, and zero
eligible. CP4821 screens Lucene PR #17173 under existing FTS-030, already
deduplicated with CH-013/C207. Lucene's per-segment admission and per-query
partition budget have no matching Hatrie segment owner. Hatrie's existing
predicate cache remains source-version scoped, opt-in, and unchanged. The
ledger-derived eligible count remains zero. See CP4821 in
`GOAL_PROGRESS.md`. A complete ID map does not convert an excluded or held
mechanism into an eligible optimization."""


def adoption_snapshot_cp4823(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,067 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 212/212, and supplementary FTS 234/234. It found zero unmapped
IDs, 1,346 source-to-mechanism edges, and 1,072 distinct mechanisms:
587 represented, 250 excluded, 235 held, zero unresolved, and zero
eligible. CP4823 adds held FTS-234 for per-segment plain/dictionary string
codec selection. Hatrie has whole-column dictionary encoding and segment
membership masks over one global dictionary, not mixed segment codecs.
Existing C216/CH-051 measurements show adverse memory/build/read tradeoffs
but do not measure this candidate. Keep it held pending exact parity and
stable same-source controls. The ledger-derived eligible count remains zero.
See CP4823 in `GOAL_PROGRESS.md`. A complete ID map does not convert an
excluded or held mechanism into an eligible optimization."""


def adoption_snapshot_cp4824(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,067 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 212/212, and supplementary FTS 234/234. It found zero unmapped
IDs, 1,346 source-to-mechanism edges, and 1,072 distinct mechanisms:
587 represented, 250 excluded, 235 held, zero unresolved, and zero
eligible. CP4824 refreshes existing FTS-221 with issue #3245 and two
unresolved review findings on PR #3393; it adds no source ID. Hatrie has no
persistent full-text document store or matched workload, and the review
findings are upstream risks rather than Hatrie measurements. Keep FTS-221
excluded. The ledger-derived eligible count remains zero. See CP4824 in
`GOAL_PROGRESS.md`. A complete ID map does not convert an excluded or held
mechanism into an eligible optimization."""


def adoption_snapshot_cp4825(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,068 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 212/212, and supplementary FTS 235/235. It found zero unmapped
IDs, 1,347 source-to-mechanism edges, and 1,073 distinct mechanisms:
587 represented, 251 excluded, 235 held, zero unresolved, and zero
eligible. CP4825 adds excluded FTS-235 for Tantivy's scored/unscored
sloppy-phrase matching correction. Hatrie has exact phrase and adjacent-gap
proximity predicates but no accumulated slop or scored/unscored phrase path;
transferring the proposal would change query behavior. Keep it excluded and
do not reuse unrelated FTS-020 timing history. The ledger-derived eligible
count remains zero. See CP4825 in `GOAL_PROGRESS.md`. A complete ID map does
not convert an excluded or held mechanism into an eligible optimization."""


def adoption_snapshot_cp4827(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,069 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 212/212, and supplementary FTS 236/236. It found zero unmapped
IDs, 1,348 source-to-mechanism edges, and 1,074 distinct mechanisms:
588 represented, 251 excluded, 235 held, zero unresolved, and zero
eligible. CP4827 adds represented FTS-236 for Tantivy's reopened-writer
opstamp high-water invariant. Hatrie's command journal scans the maximum
persisted sequence on open and starts at the next sequence, but has no
per-segment delete opstamp or index-merge path. No production or behavior
change is needed. The ledger-derived eligible count remains zero. See CP4827
in `GOAL_PROGRESS.md`. A complete ID map does not convert an excluded or held
mechanism into an eligible optimization."""


def adoption_snapshot_cp4828(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,070 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 212/212, and supplementary FTS 237/237. It found zero unmapped
IDs, 1,349 source-to-mechanism edges, and 1,075 distinct mechanisms:
588 represented, 252 excluded, 235 held, zero unresolved, and zero
eligible. CP4828 adds excluded FTS-237 for Tantivy PR #3371's distinction
between NULL and empty arrays in typed fast fields. Hatrie has no matching
FTS fast-field or `ExistsQuery` owner; its LEFT ARRAY JOIN intentionally
returns NULL for both empty and NULL arrays. The upstream change would alter
observable semantics and has unresolved compatibility findings plus reported
`ExistsQuery` regressions. The ledger-derived eligible count remains zero.
See CP4828 in `GOAL_PROGRESS.md`. A complete ID map does not make a source
mechanism behavior-preserving or eligible."""


def adoption_snapshot_cp4829(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,071 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 212/212, and supplementary FTS 238/238. It found zero unmapped
IDs, 1,350 source-to-mechanism edges, and 1,076 distinct mechanisms:
588 represented, 253 excluded, 235 held, zero unresolved, and zero
eligible. CP4829 adds excluded FTS-238 for Tantivy PR #3367's recovery of
an orphan segment-delete file after interrupted metadata publication.
Hatrie's Pebble generation save already stages rows before a synced active
generation pointer and removes an unactivated orphan on reopen. That is an
adjacent generation-recovery path, not a segment/opstamp delete-file owner.
The Tantivy PR has no comparative performance result and its latest review
still flags syncing an adopted file before metadata publication. The
ledger-derived eligible count remains zero. See CP4829 in `GOAL_PROGRESS.md`.
A complete ID map does not make a source mechanism an eligible optimization."""


CP4815_CLEANUP_PENDING = """## CP4815 source-inventory validation — 2026-12-29

- Baseline gates passed before edits: FTS 230/230, 1,062 IDs, zero unmapped, 1,341 edges, 1,067 mechanisms (586 represented, 247 excluded, 234 held), zero eligible; owned-temp inventory was empty.
- Open Lucene issue #17129 and PR #17140 were checked on 2026-12-29. The PR is open; GitHub shows one commit, no reviews, and no labels. It adds per-batch `DictionaryColumn` ordinal-to-term-ID caching for eligible `addBatch` fields. The issue reports repeated-cardinality gains and an all-unique no-gain/slower control; all timings are upstream.
- Hatrie's `TokenPostingsIndex.Upsert` accepts raw text and has no dictionary-ordinal batch writer. `MaterializedSource.BuildTextIndex` uses generic rows and has no non-test repository caller. SQL dictionary columns feed query/grouping paths only. FTS-216 caches expression results, FTS-219 indexes existing term IDs, and TT-024 build measurements concern distinct work.
- No FTS-231-specific local attempt or candidate timing was found. FTS-216's failed A/A concerns query-result caching and is not the same method. No Hatrie code or behavior changed; direct transfer is excluded because a matching writer/caller is absent.
- The pre-edit Git inventory had no staged, modified, or nonignored untracked paths. The ignored inventory is classified and preserved: 18 local review/recovery helper files, eight recovery-evidence files across seven directories, and two generated Svelte output/dependency directories (28 `git status --ignored=matching` entries). The earlier compact count of 27 counted the two MZ-025 log files as one directory; no path was added or deleted during CP4815."""
CP4816_CLEANUP_PENDING = """## CP4816 source-inventory validation — 2026-12-29

- Baseline catalog gates passed before edits at FTS 231/231, 1,063 IDs, zero unmapped, 1,342 edges, 1,068 mechanisms (586 represented, 248 excluded, 234 held), and zero eligible. The owned-temp inventory was empty.
- Tantivy PR #3190 was checked on 2026-12-29: open, non-draft, last updated 2026-10-26, two files (+35/-1). Its description reports parity tests but no quantified performance or allocation benchmark.
- Hatrie's exact phrase index uses pair bitmaps plus sequence verification; it has no regex phrase expansion or separate loaded-postings bitset path. SQL regex filters evaluate values. FTS-147/148/149 are adjacent but distinct. No candidate test or Hatrie timing ran; no production behavior changed.
- No FTS-232-specific local failed attempt exists. Earlier FTS-147/148/149 controls concern different methods and were not retried.
- Pre-edit Git inventory was clean on synchronized `master`; no staged or nonignored untracked paths. The 28 intentionally ignored status entries remain classified and preserved: 18 local review/recovery helper files, eight recovery-evidence files across seven directories, and two generated Svelte output/dependency directories. `.gitignore` rules were verified for each class."""
OLD_CP4817 = """## CP4817 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen another current source mechanism; compare its exact owner and caller with existing catalogs, benchmark evidence, and failed-attempt history before proposing implementation."""
PENDING_CP4817 = """## CP4817 — Tantivy PR #3228 union follow-up

- [ ] Reconciled open Tantivy PR #3228 under existing FTS-039. It replaces TermSetQuery with Boolean union and uses a whole-segment bitset for wider sparse-to-moderate unions during Count and unscored bulk collection. The upstream 53-term sparse Count improved from 250 to 92 microseconds on one 5M-document Apple M4 Max index, while peak allocation rose from 276 to 544 KB; two/four-term unions were comparable and broader runs included slower cases. Thresholds remain unvalidated on x86/other segment sizes; active-segment bitsets add max_doc/8 bytes. The upstream review summary retains two correctness findings on sole-MustNot Count and consumed BitSetDocSet counts. Hatrie already owns related posting union in MatchAnyInto, but has no scorer/segment Count path. Existing local FTS-039 controls failed before candidate timing; no new ID or local candidate is justified. Post-edit catalog and updater gates passed; publication is pending."""
CP4817_CLEANUP_PENDING = """## CP4817 source-inventory validation — 2026-12-29

- Baseline gates passed before edits: FTS 232/232, 1,064 IDs, zero unmapped, 1,343 edges, 1,069 mechanisms (586 represented, 249 excluded, 234 held), and zero eligible. The owned-temp inventory was empty.
- The first updater self-test found a receipt-fixture format mismatch: it supplied `00:10` but expected the formatter to normalize it to `0:10`. No repository document changed and the immediate owned-temp audit was empty. The fixture now supplies the required `0:10`; the rerun result is recorded in the final receipt.
- The first CP4817 plan stopped because its crosswalk replacement anchor included more surrounding wording than the exact row contained. No file was written and the immediate temp audit was empty. The replacement now uses the verified unique prefix from the row.
- The first post-apply verifier found that the crosswalk planner replayed CP4817 by preserving its CP4792 anchor and appending the same paragraph twice. The immediate temp audit was empty. The planner now uses an idempotent insertion after the unique CP4792 closing line; plan and source verification pass.
- A later source-verifier rerun found that the pending checklist sentence had changed after validation but its exact planner anchor had not. The immediate temp audit was empty. The updater anchor now matches the verified pending sentence; no catalog content was changed by the failed verification.
- Open, non-draft Tantivy PR #3228 replaces TermSetQuery with Boolean union and uses whole-segment bitsets for wider sparse-to-moderate all-term unions in Count and unscored bulk collection. Its 5M-document Apple M4 Max fixture reports 53-term sparse Count at 250 to 92 microseconds, with peak allocation 276 to 544 KB. Two- and four-term cases were comparable; broader runs include slower cases. Thresholds are not validated on x86 or other segment sizes, and each active segment adds max_doc/8 bytes.
- The latest upstream review summary still identifies two correctness concerns: Count should preserve the sole-MustNot short circuit, and BitSetDocSet count should consume only remaining documents. Hatrie has no scorer union or segment Count owner; FTS-039 already covers estimated-density posting union through MatchAnyInto. Its test-first parity passed, but unchanged-source A/A controls failed before candidate timing. No prior local test or timing of Tantivy's exact segment-bitset method was found.
- No source ID, local candidate test, benchmark, or production code was added. The source is reconciled under FTS-039. Post-edit updater self-test and source verification, FTS map/crosswalk, inspiration audit, adoption audit, benchmark Markdown, and `git diff --check` passed; all immediate owned-temp audits returned total 0, `remaining: []`. Publication is pending.
- Pre-edit Git inventory was clean on synchronized master with no staged, modified, or nonignored untracked paths. The 28 ignored entries remain classified and preserved: 18 local review/recovery helpers, eight recovery-evidence files across seven directories, and two generated Svelte output/dependency directories."""

OLD_CP4818 = """## CP4818 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen one distinct current source mechanism; inspect source status, Hatrie owner/caller, overlap, performance evidence, and failed-attempt history before proposing implementation."""
PENDING_CP4818 = """## CP4818 — Tantivy PR #3368 dictionary-block decode and term-ordinal memoization

- [ ] Screened open draft Tantivy PR #3368 under existing FTS-016 and FTS-216; no new source ID or Hatrie candidate was added. The PR adds whole-SSTable-dictionary-block decoding, a bounded FIFO decoded-byte cache, eager block evaluation after 16 distinct ordinals, and compact Bool memo pages. It reports unit tests, clippy, and formatting passes but no comparable performance measurements; full workspace CI and live high-cardinality-output validation remain in progress. Hatrie stores string dictionaries in memory and delegates SSTable internals to Pebble, so it has no matching block-decoder owner. FTS-216's local regex-by-code test passed parity but its unchanged-source controls failed at 28.17% paired spread; that failure is adjacent, not a measurement of the SSTable block cache. Post-edit catalog gates and publication are pending."""
CP4818_CLEANUP_PENDING = """## CP4818 source-inventory validation — 2026-12-29

- Baseline validators passed before edits: FTS map 232/232, 1,064 IDs, zero unmapped, 1,343 edges, 1,069 mechanisms (586 represented, 249 excluded, 234 held), and zero globally eligible. Every immediate owned-temp audit returned total 0, `remaining: []`.
- The first CP4818 receipt self-test failed because its assertion expected capitalized `Source commit`, while the receipt writes lowercase `source commit`. The temp fixture verified no project document changed and the immediate owned-temp audit returned total 0. The assertion now matches the receipt text.
- A follow-up self-test exposed that the capitalization fix initially matched the older CP4815 fixture instead of CP4818, making CP4815's assertion fail. No project document changed and the immediate owned-temp audit was empty. The CP4815 uppercase assertion and CP4818 lowercase assertion are now scoped to their respective fixtures.
- The first CP4818 source plan stopped because the FTS-216 product row has no standalone `These are upstream results only.` sentence; that wording belongs to its crosswalk row. No document was written and the immediate temp audit was empty. The updater now uses the exact product-row ceiling sentence and a separate crosswalk anchor.
- Review caught that the first applied FTS-016 crosswalk edit inserted PR #3368 between the PR #3291 introduction and its evidence, leaving a broken sentence. The row was restored and the PR #3368 note now appends after the complete sentence. No source IDs or counts changed; the immediate owned-temp audit was empty.
- Review found that the initial FTS-216 crosswalk plan left a duplicate PR #3368 summary after its timing note. The duplicate was removed, leaving one mechanism description and one no-comparable-timing note; no source IDs or counts changed.
- The first post-edit adoption audit rejected comma-separated evidence checkpoints (`CP4788, CP4818`) as one unknown checkpoint value. No temp files remained. The evidence column now names the current CP4818 screen; prior checkpoint history stays in the row text.
- Open draft Tantivy PR #3368 was fetched on 2026-12-29. It changes 17 files (+2,887/-265) and adds block-location/iteration APIs to `tantivy-sstable` dictionaries. For one-text-input JIT expressions, it switches to eager full-block evaluation after more than 16 distinct ordinals and adds 2-bit Bool memo pages; for multi-field/unmemoized expressions it uses a FIFO raw block cache capped at 16 MB with lazy UTF-8 validation. The description says query results and the on-disk format are unchanged.
- The PR description reports sstable unit/doc tests, 83 JIT expression/doc-predicate tests, clippy, and rustfmt passing. Full workspace CI and live high-cardinality string-output aggregation validation were still in progress; no comparative latency/allocation measurements were reported. No GitHub review threads, review submissions, or comments were returned at this screen.
- Hatrie's `DictionaryColumn` and `LowCardinalityStringColumn` expose in-memory full strings or one packed byte blob plus offsets; they are not compressed SSTable term blocks. `hatCache` uses Pebble's public `DB.Get`/`NewIter` and `sstable.Writer`, so Hatrie does not own Pebble's block dictionary/decompressor. Deduplicate the block-reader portion under FTS-016; the per-term-ordinal expression result portion is adjacent to FTS-216. FTS-056 and FTS-063 cover distinct block-local storage and random-access fast-field questions.
- Failure history: CP4790's test-only direct binary REGEXP/NOT REGEXP result-by-code candidate passed exact parity, but its unchanged-source A/A failed with 28.17% paired spread before candidate timing; do not retry that schedule. This is not a test of PR #3368's SSTable block cache. CH-051's 20,000-unique whole-column dictionary build was 9.65x slower and used 6.8x more bytes/op; C216 generic dictionary reads were about 1.8x slower. Those are adverse adjacent dictionary measurements, not results for this block decoder. No exact Hatrie SSTable dictionary block-cache attempt or matched performance measurement exists.
- Disposition: no new ID and no implementation candidate. Keep FTS-016 excluded because Hatrie delegates SSTable internals; keep FTS-216 held with its existing parity/control gate unchanged. No Hatrie code, test, or benchmark was changed or run for this upstream-only screen.
- Git inventory at start: verified synchronized `master` at `93beb7d44`, no staged/modified/nonignored untracked paths. The 28 classified ignored assets remain preserved (18 branch-review helper files, eight recovery-evidence files, and two generated Svelte roots). Full-file status expands to 16,522 ignored paths, including 16,496 under `svelte-mpa/dist` and `svelte-mpa/node_modules`; no nonignored untracked files remain."""

OLD_CP4819 = """## CP4819 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen one distinct current source mechanism; inspect source status, Hatrie owner/caller, overlap, performance evidence, and failed-attempt history before proposing implementation."""
PENDING_CP4819 = """## CP4819 — Tantivy PR #3378 bounded deserialization and VInt checks

- [ ] Screened open Tantivy PR #3378 as FTS-233 and mapped it to existing Hatrie decoder safeguards. The PR caps initial Vec/String/Cow allocation, rejects truncated strings and malformed SSTable VInts, and checks offset arithmetic; it reports correctness tests but no comparative performance results. Hatrie `binaryFieldReader` already rejects truncated/overflowing Go Uvarints and bounds byte lengths to the remaining payload; snapshot collection capacity checks both representability and available encoded bytes before applying its cap. `TestSnapshotValueBinaryRejectsImpossibleCollectionCountsBeforeAllocation` passed four checks. A prior CP4209 snapshot shortcut was rejected because it changed corruption-error precedence; no exact local preallocation attempt or candidate timing exists. No implementation is selected. Post-edit catalog gates and publication are pending."""
FTS_233_PRODUCT_ROW_CP4819 = """| FTS-233 | Tantivy PR [#3378](https://github.com/quickwit-oss/tantivy/pull/3378) caps initial allocation for `Vec<T>`, `String`, and `Cow` deserialization, rejects truncated strings and malformed/truncated SSTable VInts, and uses checked addition for decoded offsets. The PR adds corrupted-length tests and reports no comparative performance results. It remains open and non-draft as checked 2026-12-29. An upstream review caught that the original `2^48` test length narrowed to zero on 32-bit; the PR author changed the conversion to reject values above `usize::MAX`. | Hatrie `binaryFieldReader.readUvarint` already reports truncated and overflowing varints; `readBytes` checks the declared length against bytes remaining before conversion or allocation. `snapshotValueBinaryInitialCapacity` rejects counts above `MaxInt`, rejects counts that cannot fit the remaining minimum encoded bytes, then caps initial capacity. The tuple-operation journal also validates its 64 MiB/65,536-record/1,024-update bounds before preallocation. `TestSnapshotValueBinaryRejectsImpossibleCollectionCountsBeforeAllocation` covers huge short array, top-K, and reservoir counts. | Represented by existing Hatrie decode safeguards. No Hatrie code change, candidate timing, or performance claim is justified; the PR supplies correctness evidence only. CP4209 rejected a metadata-only snapshot shortcut because it changed corruption-error precedence. No exact local attempt to copy PR #3378's generic `Vec`/string changes exists. |"""
CROSSWALK_233_ROW_CP4819 = """| FTS-233 | No exact Product Idea Gaps row for corrupted-length decode allocation; the existing codec rows cover other formats. | No exact generic deserialization-preallocation row; typed snapshot and storage validation are separate owners. | TR-58 covers Roaring snapshot decode and remains held for matched controls; it does not cover generic length prefixes. | No exact Round 2 row for malformed VInt preallocation; T228's versioned tuple format contract is adjacent. | RPD-147/148 cover varint width and group decoding, not corrupt-length allocation or checked SSTable offsets. | Tantivy PR #3378 adds capped `Vec`/`String`/`Cow` initial capacity, truncation errors, and checked VInt/offset decoding, with no comparative performance result. Hatrie's `binaryFieldReader` rejects truncated/overflowing Go Uvarints and bounds reads to remaining bytes; `snapshotValueBinaryInitialCapacity` bounds and caps collection reservation, and TJF1 validates configured limits before allocation. The focused impossible-count test passed four checks. The upstream 32-bit test concern was fixed; no exact Hatrie attempt or performance timing exists. | Represented by the current decoder safeguards. Do not add generic decoding behavior or change malformed-input error precedence without a distinct bug and compatibility tests. |"""
ADOPTION_BOUNDED_BINARY_DECODE_CP4819 = """| bounded-binary-decode-preallocation | FTS-233 | represented | CP4819 | Hatrie binary readers reject truncated/overflowing Uvarints and lengths beyond remaining payload; snapshot collection preallocation validates representability and minimum encoded bytes before applying its cap. The focused impossible-count test passes; no new performance candidate is selected. |"""
BENCHMARK_SECTION_CP4819 = """## CP4819 source screen: Tantivy PR #3378 bounded deserialization — 2026-12-29

Tantivy PR #3378 caps initial capacity for generic vectors, strings, and
borrowed string/byte wrappers; reports errors for truncated string/VInt
inputs; and checks decoded offset additions. Its description provides
correctness tests but no latency, throughput, allocation, or size comparison.
An upstream review found the original `2^48` corruption fixture failed to
exercise 32-bit narrowing; the author changed the decoder to reject lengths
that do not fit `usize`.

Hatrie already has the matching bounds at its own format boundary:
`binaryFieldReader.readUvarint` detects truncated and overflowing varints,
`readBytes` requires the decoded size to fit the remaining payload, and
`snapshotValueBinaryInitialCapacity` rejects impossible counts before
allocation and caps the initial reservation. TJF1 also bounds input bytes,
records, and per-record updates before preallocating. The focused
`TestSnapshotValueBinaryRejectsImpossibleCollectionCountsBeforeAllocation`
check passed four cases. These are correctness safeguards, not a new speedup.

No Hatrie implementation or candidate timing ran. CP4209 rejected a
metadata-only snapshot shortcut because it changed corruption-error
precedence; preserve that lesson. No exact local implementation attempt for
PR #3378's generic serializer exists. Map the source as represented under
FTS-233; leave the global eligible count at zero."""
CP4819_CLEANUP_PENDING = """## CP4819 source-inventory validation — 2026-12-29

- Baseline catalog gates passed before edits: FTS map/crosswalk 232/232, 1,064 IDs, zero unmapped, 1,343 edges, 1,069 mechanisms (586 represented, 249 excluded, 234 held), and global eligible 0. Immediate owned-temp audits returned total 0, `remaining: []`.
- The first updater self-test failed because the CP4819 receipt recognized detailed pending and completed forms but not the original generic pending heading used by its fixture. Only the isolated temporary fixture was touched; the immediate owned-temp audit returned total 0. The receipt now handles all three checkpoint forms.
- The next updater self-test found that its cleanup fixture expected capitalized `Source commit` while the CP4819 receipt writes lowercase `source commit`; no project document changed and the immediate owned-temp audit returned total 0. The assertion now matches the receipt text.
- While correcting that assertion, a broad patch also changed the older CP4816 fixture's capitalization check. The next self-test caught it before project-document writes; the immediate owned-temp audit returned total 0. CP4816's assertion is restored and CP4819's check is scoped to its own lowercase receipt.
- The first post-edit gate chain passed the updater self-test and 233-row product-map audit, then the crosswalk validator failed because the update left the heading and summary at FTS-232/232. Later gates in that chain did not run. The immediate owned-temp audit was empty; the updater now advances the summary count, global total, and crosswalk range together before validation is retried.
- Open, non-draft Tantivy PR #3378 caps initial capacity in `Vec`, `String`, `Cow<str>`, and `Cow<[u8]>` deserialization; errors on truncated strings and malformed/truncated SSTable VInts; and checks additions in decoded ranges/offsets. The PR reports correctness tests but no comparative performance measurements. Its initial `2^48` corruption test failed to detect narrowing on 32-bit; an upstream review found this, and the author switched to a checked `usize` conversion.
- Local overlap: Hatrie `binaryFieldReader` uses `binary.Uvarint` and checks malformed encodings; `readBytes` bounds declared sizes to remaining payload bytes. Snapshot collections use `snapshotValueBinaryInitialCapacity`, which validates `MaxInt` and available minimum encoded bytes before capping initial capacity. TJF1 also checks max file bytes, record count, and update count before allocation. `TestSnapshotValueBinaryRejectsImpossibleCollectionCountsBeforeAllocation` passed four checks in 2.95s; the immediate owned-temp audit was empty.
- Prior history: CP4209 removed a metadata-only snapshot scan because it changed corruption-error precedence. No exact Hatrie attempt at the PR #3378 generic serializer or checked-offset change exists. No Hatrie candidate timing ran because the current paths already have the relevant safeguards and the upstream PR gives no speed measurements.
- CP4819 adds FTS-233 as represented by existing code; no Hatrie source behavior changed. Post-edit catalog validation and publication are pending.
- Git inventory before source edits: master was synchronized with origin/master; no staged, modified, or nonignored untracked paths. The ignored helper, recovery-evidence, and Svelte generated paths remain classified and preserved. No task-owned `/tmp` artifacts remain."""
OLD_CP4820 = """## CP4820 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen one distinct current source mechanism; inspect source status, Hatrie owner/caller, overlap, performance evidence, and failed-attempt history before proposing implementation."""
PENDING_CP4820 = """## CP4820 — Tantivy issue #3389 segment statistics and Block-WAND bounds

- [ ] Screened open Tantivy issue #3389 under existing FTS-001. Its two-segment reproducer reports an exhaustive winner at document 129 (score 1.2761093), while pruning selects document 0 (1.2479262) when one segment's average field length is about 1.09 and the searcher's global average is about 100. This is a correctness report, not comparative performance evidence. Hatrie ranks one flat `TokenPostingsIndex` with a single global average; its test-only WAND prototype uses a length-independent per-term upper bound and has no segment-local maxima or cache. The relevant `TestCHU48WANDCandidate*` tests passed 12 cases. No direct transfer, source ID, Hatrie code change, or candidate timing is justified. Both prior unchanged-source WAND A/A schedules remain closed before candidate timing and must not be retried. The Redpanda repository is archived; this screen uses current Tantivy issue evidence. The global eligible count remains zero. Catalog and publication receipt are pending."""
FTS_001_ISSUE_3389_SOURCE_CP4820 = """Open Tantivy issue [#3389](https://github.com/quickwit-oss/tantivy/issues/3389) reports that a single-term Block-WAND query can skip the true top hit when two segments have different average field lengths. Its no-merge reproducer reports an exhaustive winner at document 129 (1.2761093), but pruning returns document 0 (1.2479262); only the first segment matches. The local first-segment average is about 1.09 while searcher-wide average is about 100. The issue proposes using the searcher's actual statistics for block maxima or a more conservative bound; it gives no comparative performance result. It remained open when checked 2026-12-29."""
FTS_001_ISSUE_3389_LOCAL_CP4820 = """Hatrie `TokenPostingsIndex.MatchRankedInto` owns one flat in-memory index and computes a single corpus-wide average length. There are no ranked segments or segment-local block maxima. The test-only WAND candidate uses row-ordered cursors and a per-term bound `idf * queryWeight * (k1 + 1)` with outward rounding, independent of document length and average length; accepted rows go through the exact scorer in stored-term order. `TestCHU48WANDCandidate` passed 12 parity/lifecycle cases. The source reproducer does not map to a current Hatrie production path."""
FTS_001_ISSUE_3389_DISPOSITION_CP4820 = """Keep issue #3389 under existing FTS-001 with no new source ID. It is an upstream correctness failure in segment-local bound construction, not a Hatrie speedup. Do not add segment-local statistics or change ranking behavior without a matching owner and exact parity tests. Both prior CHU48 unchanged-source A/A schedules failed stability before candidate timing; leave them closed and do not retry unchanged. No Hatrie candidate timing exists."""
CROSSWALK_001_ISSUE_3389_CP4820 = """| FTS-001 | `CH-U48` is the ranked owner; `CH-U13` is the separate phrase path. | None: no ranked token-search row. | `CH-25` covers postings and `CH-26` phrase/proximity, not ranked top-K. | `C222` aggregate top-K and `M216` incremental arrangement top-K have different owners and result contracts. | None: no full-text ranking pattern. | Owner: `TokenPostingsIndex.MatchRankedInto`. Hatrie computes one corpus-wide average length and has no segment-local Block-WAND maxima. Its test-only WAND candidate uses row-ordered cursors and a length-independent per-term upper bound, then delegates accepted scores to the exact scorer. Tantivy issue #3389 reports a correctness miss when segment-local and searcher-wide averages differ. `TestCHU48WANDCandidate` passed 12 parity/lifecycle cases. The [ranked baseline](BENCHMARK.md#chu48-ranked-full-text) exists; both unchanged-source WAND A/A schedules closed on unstable controls before candidate timing ([original](BENCHMARK.md#defer-chu48-bm25-wand-exact-topk-001), [expanded](BENCHMARK.md#defer-chu48-bm25-wand-expanded-aa-001)). Tantivy PR #3390's cache and #3388's clause-order change remain recorded in their [source screens](BENCHMARK.md#fts-001-source-screen-tantivy-pr-3390-global-stat-block-maxima-2026-12-29) and [here](BENCHMARK.md#fts-001-004-source-screen-tantivy-pr-3388-clause-order-block-wand-2026-12-29). No non-test Hatrie FTS caller was found. | Nested under CH-U48; #3390 is a cache variant and #3388 is a WAND scoring/range variant, not a second ranked-search feature. Issue #3389 is a correctness finding in segment-local bound construction, not evidence of a transferable Hatrie speedup. Hatrie has no equivalent segment/range owner. Keep both closed A/A schedules closed; no candidate timing exists. |"""
ADOPTION_BLOCK_MAX_CP4820 = """| block-max-pruning | FTS-001 | held | CP4820 | Tantivy issue #3389 reports a segment/global BM25 average mismatch that can skip the exhaustive top hit; it gives no comparative performance result. Hatrie has one flat ranked index, one global average, and a test-only WAND bound independent of document length, so no corresponding segment-local mechanism exists. The 12-case parity/lifecycle test passed. Keep the issue under FTS-001 with no new ID. Prior CHU48 unchanged-source A/A schedules failed stability before candidate timing; leave closed and do not retry unchanged. |"""
BENCHMARK_SECTION_CP4820 = """## CP4820 source screen: Tantivy issue #3389 segment/global BM25 bounds — 2026-12-29

Open Tantivy issue #3389 reports a Block-WAND correctness failure. Its
no-merge reproducer has two segments with different average document lengths.
Only the first segment contains matches. Exhaustive scoring selects document
129 at 1.2761093, while pruning returns document 0 at 1.2479262. The first
segment's average is about 1.09; the searcher-wide average is about 100. The
issue attributes the miss to segment-local block maxima computed with local
statistics even though scoring uses searcher-wide statistics. It proposes
using the actual searcher statistics for maxima or a more conservative bound.
The report contains no comparative performance measurement.

Hatrie's `TokenPostingsIndex.MatchRankedInto` is one flat in-memory derived
index. It computes one global average length and has no segment-local posting
blocks or maximum-score cache. The test-only CHU48 WAND prototype computes a
per-term upper bound `idf * queryWeight * (k1 + 1)` with outward rounding; the
bound does not depend on document length or the average. Accepted candidates
go through Hatrie's exact scorer in stored-term order. `make -s -f /home/kyz/.local/opt/agent-tools/Makefile test PKG=./hat/hatDataStructure RUN=TestCHU48WANDCandidate` passed 12 parity/lifecycle cases. This validates
the existing flat-index prototype, not the Tantivy two-segment reproducer.

CP4806/CP4807 already record Tantivy's block-max cache and clause-order
changes under FTS-001/004. The two preregistered CHU48 unchanged-source A/A
schedules both closed on unstable controls before candidate timing. They are
not evidence about issue #3389 and remain closed; do not retry them unchanged.
Keep issue #3389 under existing FTS-001 with no new ID. No Hatrie code,
behavior, or candidate timing changed. Global eligible remains zero."""
CP4820_CLEANUP_PENDING = """## CP4820 source-inventory validation — 2026-12-29

- Baseline gates passed at FTS 233/233; 1,065 IDs, zero unmapped, 1,344 edges, 1,070 mechanisms (587 represented, 249 excluded, 234 held), and zero eligible. The owned-temp audit returned total 0.
- GitHub checked Tantivy issue #3389 as open on 2026-12-29; it was updated 2026-12-27. Its two-segment reproduction reports exhaustive document 129 at 1.2761093 versus pruned document 0 at 1.2479262, with local average field length about 1.09 and global average about 100. It reports a correctness bug, not comparative performance data.
- A read-only `rg` call was stopped by the pre-execution parser because a double-quoted pattern contained a literal backtick and was interpreted as shell substitution. No process ran. The same search was reissued with single quotes and succeeded; no hook or policy changed.
- Hatrie's ranked owner is one flat `TokenPostingsIndex`; it has no segment-local BM25 bounds. The test-only WAND candidate uses one global average for exact scoring and a length-independent `idf * queryWeight * (k1 + 1)` term bound. `TestCHU48WANDCandidate` passed 12 cases in 3.42s; immediate owned-temp audit total 0.
- CP4806/CP4807 already cover adjacent Tantivy #3390/#3388 under FTS-001/004. Both prior CHU48 unchanged-source A/A schedules failed stability before candidate timing and remain closed; no candidate timing is authorized or needed. Issue #3389 adds no ID and no Hatrie implementation. The Redpanda repository is archived; no new live Redpanda PR was selected.
- Catalog validation and publication are pending. Preserve existing ignored helper, recovery, and generated Svelte paths; no uncommitted nonignored paths or task-owned `/tmp` artifacts were present at baseline."""

OLD_CP4821 = """## CP4821 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen one distinct current source mechanism; inspect source status, Hatrie owner/caller, overlap, performance evidence, and failed-attempt history before proposing implementation."""
PENDING_CP4821 = """## CP4821 — Lucene PR #17173 partitioned LRU query-cache accounting

- [ ] Screened open, non-draft Lucene PR #17173 under existing FTS-030. It fixes large-segment admission checks by using segment `maxDoc`, and caps one query's entries at 20% of its cache partition's RAM, checking estimates before build and actual bytes before retention. The patch adds admission/accounting tests but reports no performance measurements; no combined status checks were returned. It also makes `get` and `putIfAbsent` final and copies `SpanPayloadCheckQuery`'s payload list, so the PR includes a source-level API/immutability change. Hatrie's `SQLQueryConditionCache` is opt-in, source-version scoped, bounded by entry count and matched rows, and has no segment/partition owner or non-test constructor caller. Its recent focused normal/race evidence and C207 benchmark are already recorded. CP4291's reader-isolation mismatch and race are fixed and binding; no exact per-query byte-cap attempt exists. Keep this as FTS-030/CH-013/C207 overlap with no new ID or Hatrie change. No candidate timing; global eligible remains zero. Catalog and publication receipt are pending."""
LUCENE_17173_SOURCE_CP4821 = """Lucene [PR #17173](https://github.com/apache/lucene/pull/17173) is open and non-draft (updated 2026-12-28). Its partitioned `LRUQueryCache` changes eligibility sizing from whole-index `maxDoc` to per-segment `maxDoc`, since each entry stores one segment's docs; it caps each query's accumulated entries at 20% of its partition RAM and checks the estimate before building a DocIdSet. Its patch adds dense/sparse estimates, per-query cap, accounting, and cache-hit tests, but the PR body includes no performance measurements and the head commit has no combined status entries. The patch also makes `get`/`putIfAbsent` final and snapshots `SpanPayloadCheckQuery`'s payload list."""
LUCENE_17173_LOCAL_CP4821 = """Hatrie's `SQLQueryConditionCache` is opt-in and caches immutable row-position selections by source/version/predicate/collation/row count. It is bounded by total entry count and a per-entry matched-row limit, not segment or query-partition RAM; no non-test constructor caller exists. `ResultCache` stores whole query results under caller-provided epochs and a global entry-count LRU, a distinct owner. CP4291 reused seven focused cache tests normally and under race after fixing an earlier reader-isolation mismatch (`[1 2]` versus `[0 2]`) and a `slicecopy` race; C207's saved benchmark is warm 31.69x and cold 0.80x, but does not measure Lucene's per-query partition cap."""
LUCENE_17173_DISPOSITION_CP4821 = """Keep PR #17173 under existing FTS-030, deduplicated with CH-013/C207; do not add an ID. A per-segment DocIdSet admission rule has no Hatrie segment owner. A per-query byte share is only an architectural analogy to Hatrie's global entry-count caches; changing admission or eviction would change cache hits, evictions, and visible counters, without a matched current caller workload. Preserve the C207 reader-isolation fix and M248 stale-publication no-retry boundary. No Hatrie implementation or candidate timing."""
CROSSWALK_030_CP4821 = """| FTS-030 | `CH-U09` persists complete SQL results, not intermediate filter matches. | `CH-013` is the same bounded, source-versioned SQL predicate-match cache. | `CH-25` exposes term postings but no reusable query-filter cache. | `C207` is the same condition-cache owner; M248's retired full-result coalescing changed resolver-call behavior. | None: remote-part cache/prefetch owners are unrelated. | Lucene PR #17173 uses per-segment `maxDoc` for cache-entry admission and caps one query to 20% of partition RAM. Its patch adds dense/sparse estimate, actual-size, and per-query-cap tests, but has no reported performance numbers or combined status entries. Hatrie's `SQLQueryConditionCache` is opt-in and keyed by source version, predicate, collation, and row count; it has an entry-count cap and a per-entry row limit, with no segment partition or non-test constructor caller. Existing C207 evidence is a 31.69x warm hit and 0.80x cold cost, not a per-query byte-budget measurement. CP4291 fixed an earlier `[1 2]`/`[0 2]` reader mismatch and a race from rewriting a published slice. M248's separate stale-result publication race remains deferred ([C207](C207_QUERY_CONDITION_CACHE.md), [benchmark](BENCHMARK.md#versioned-columnar-condition-cache), [M248 disposition](BENCHMARK.md#m248-maintained-result-sharing-deferred)). | Deduplicate under `CH-013`/`C207`; the current cache is source-version scoped, not segment scoped. A query-share byte cap has no matching owner or measured repeated-filter caller, and would change cache admission/eviction counters. Do not add it. M248 remains deferred for correctness and strict behavior-preservation reasons. |"""
ADOPTION_PREDICATE_CACHE_CP4821 = """| predicate-cache | CH-013 C207 FTS-030 | represented | CP4821 | One versioned SQLQueryConditionCache, already deduplicated under CH-013/C207/FTS-030. Lucene #17173's per-segment maxDoc admission and 20%-per-query partition cap have no matching segment owner; no Hatrie behavior or admission policy changed. Preserve CP4291 reader-isolation and race fixes. |"""
OLD_CP4823 = """## CP4823 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen a distinct current source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
PENDING_CP4823 = """## CP4823 — Tantivy per-segment string codec selection

- [ ] Screened open Tantivy issue #3375 and draft ParadeDB PR #8171; added held FTS-234. The proposal chooses plain or dictionary string encoding per segment. Hatrie has whole-column dictionaries and per-segment masks over one global dictionary, not mixed per-segment codecs. C216 shows only a small retained-memory reduction with higher construction cost and slower generic reads; CH-051 high-cardinality dictionary build is 9.65x slower. No exact local attempt or Hatrie candidate timing exists. Keep held pending exact parity and stable same-source controls; catalog validation and publication are pending."""
OLD_CP4824 = """## CP4824 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen a distinct current source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
PENDING_CP4824 = """## CP4824 — Tantivy FTS-221 empty-document store offsets

- [ ] Refreshed existing FTS-221 with Tantivy issue #3245 and PR #3393. The issue reports about 4.02 bytes per document and 471 MB at 117M documents; open non-draft PR #3393 removes empty-document offsets but has no comparative latency result. Two unresolved reviews report mixed stored/empty block fragmentation (5,000 one-document payload blocks plus 5,000 empty checkpoints versus 9 payload blocks) and 10,000 retained checkpoints (~28 KiB) after merging one-document segments. These are upstream figures, not Hatrie measurements. Hatrie has no persistent document store or compatible caller; the tuple/column offset caches are in-memory. No exact local attempt or candidate timing exists. Keep FTS-221 excluded, add no source ID, and make no production change. Catalog validation and publication are pending."""
OLD_CP4825 = """## CP4825 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
PENDING_CP4825 = """## CP4825 — Tantivy PR #3215 sloppy-phrase matching

- [ ] Screened open, non-draft Tantivy PR #3215, adding FTS-235 for scored/unscored slop-match consistency. Hatrie exposes exact `CONTAINS_PHRASE` and a per-adjacent-token max-gap `CONTAINS_PROXIMITY`; it has no accumulated-slop scorer, scored/unscored phrase split, or `delete_query` path. Existing CH-U13 exact phrases and TT-024 positional proximity are adjacent, different semantics. Earlier review iterations reported large isolated slowdowns; authors state later fixes, but the latest long-phrase performance thread remains unresolved and the PR has no final comparative benchmark. These are upstream reports, not Hatrie measurements. No exact Hatrie attempt or candidate timing exists. Keep FTS-235 excluded because transferring its query semantics changes behavior; no production change. Catalog validation and publication are pending."""
FTS_234_PRODUCT_ROW_CP4823 = """| FTS-234 | Open Tantivy issue [#3375](https://github.com/quickwit-oss/tantivy/issues/3375) proposes `StrColumnCodec::Auto`, selecting plain or dictionary encoding per segment using rows per distinct value; it uses 16-byte keys and suggests threshold 12, with reconsideration during merge under a memory budget. Open draft ParadeDB PR [#8171](https://github.com/paradedb/paradedb/pull/8171) applies an analogous UUID codec. Its source-reported p50 ratios at threshold 12 (100k/1m/20m rows) are BM25 .77/.63/.88, vector-by-join-key .85/.90/.77, vector-by-embedding .80/.86/.63, and unpartitioned .74/.77/.62. `badges_idx` grows from 1,240 to 1,359 MB at 20m. Plain-segment query costs regress: top-K 1.4x slower, keyset 1.7–1.85x, broad ranges 1.8–3.7x, and full range 17x; some CI builds are over 5% slower. These are upstream results, not Hatrie measurements. | Hatrie's `DictionaryColumn` stores one dictionary and row codes; `ColumnarBatch` chooses plain or dictionary storage for a whole field. `TypedTable.columnarBatchLocked` encodes the complete batch, while `ColumnarNumericSegments.DictionaryCodeSets` stores per-row-segment presence masks over that same global dictionary, not mixed segment codecs. C216 covers whole-column lookup-shape selection; CH-051 covers whole-column low-cardinality encoding. | Hold a distinct test-only per-segment codec candidate only after exact parity for NULLs, Unicode, value order, equality/grouping/ordering, rebuild/merge, and memory limits; require stable same-source controls and include broad-range regressions in the gate. Do not copy the upstream threshold or infer a Hatrie gain. C216 measured only 1.05x smaller retained layout while dictionary construction used 1,152 more B/op and one more allocation; generic dictionary reads were about 1.8x slower. CH-051's 20k/20k high-cardinality build was 9.65x slower, retained 560→600 KB, and 6.8x more B/op. No exact Hatrie per-segment attempt or candidate timing exists. |"""
FTS_221_PRODUCT_ROW_CP4824 = """| FTS-221 | Tantivy issue [#3245](https://github.com/quickwit-oss/tantivy/issues/3245) reports about 4.02 `.store` bytes per document with no `STORED` fields: 4,024,031 bytes at 1M docs (62.8% of the index), 40,239,942 at 10M (63.5%), and 471 MB at 117M in production. Open, non-draft PR [#3393](https://github.com/quickwit-oss/tantivy/pull/3393) omits empty-document offsets and uses zero-length checkpoints; its tests report under 500 bytes for a 10M no-stored-field segment and cover merge and mixed stored/empty round trips, but no comparative latency result. Two unresolved reviews report that alternating stored/empty docs create 5,000 one-document payload blocks plus 5,000 empty checkpoints instead of 9 payload blocks, and that merging 10,000 one-document segments preserves 10,000 checkpoints (~28 KiB) instead of one. These are upstream reports, not Hatrie measurements. | Hatrie has no persistent full-text document store or per-document stored-payload offset table. `TupleFieldOffsetCache` and `ColumnarBatch.PrepareFieldOffsets` keep in-memory tuple boundaries and column slots, not stored-document checkpoints. | Excluded as non-transferable: no compatible Hatrie owner or caller exists, and there is no matched workload. The two unresolved upstream review findings are indexing/merge risks, not local performance evidence. No FTS-221-specific Hatrie attempt or timing exists. FTS-217/218 are adjacent storage paths with different owners. Do not add a document-store format or change persistence behavior under the behavior-preserving optimization goal. |"""
CROSSWALK_FTS_221_CP4824 = """| FTS-221 | None: no stored-document search index or empty-payload checkpoint row. | None: the primary engine catalog has no per-document stored-field offset writer. | None: no matching stored-document format optimization. | None: no matching document-store checkpoint mechanism. | None: transport memory-credit lifetimes are a different owner. | Tantivy issue #3245 reports 4.02 `.store` bytes per no-STORED document and 471 MB at 117M docs. Open, non-draft PR #3393 omits empty-doc offsets and reports under 500 bytes for 10M empty docs, plus merge and mixed round-trip tests; it has no comparative latency result. Two unresolved reviews identify 5,000 one-document payload blocks plus 5,000 empty checkpoints for alternating stored/empty docs (versus 9 payload blocks), and 10,000 retained checkpoints (~28 KiB) after stacking 10,000 one-document segments. These are upstream findings. Hatrie has no persistent full-text document store; its tuple/column offset caches are in-memory. No exact local attempt or matched workload exists. | Excluded: no compatible current path or Hatrie workload; retain the FTS-221 disposition and do not add persistent document-store behavior. |"""
ADOPTION_EMPTY_DOCSTORE_CP4824 = """| empty-docstore-offset-suppression | FTS-221 | excluded | CP4824 | Issue #3245 reports 4.02 `.store` bytes per no-STORED document and 471 MB at 117M docs. Open PR #3393 has two unresolved review findings: alternating stored/empty docs fragment payload blocks (5,000 one-doc blocks plus 5,000 checkpoints versus 9 payload blocks), and 10,000 single-doc segments retain 10,000 checkpoints (~28 KiB) after merge. Hatrie has no persistent document-store owner or caller; tuple/column field offsets are in-memory. No local attempt or candidate timing exists. |"""
FTS_235_PRODUCT_ROW_CP4825 = """| FTS-235 | Open, non-draft Tantivy PR [#3215](https://github.com/quickwit-oss/tantivy/pull/3215) fixes 3+-term sloppy phrases matching different documents when scoring is disabled: the old unscored path ignored slop already spent and could make `Count`/`DocSetCollector` disagree with `TopDocs` or delete extra documents in `delete_query`. The PR switches both paths to exact positional match checks and keeps the greedy count for scoring. Its author reports a 1,347-pass library test run and a randomized brute-force cross-check; these are upstream tests, not Hatrie evidence. Review iterations reported about 25 ms versus 4 µs for 100 impossible-candidate checks, 93 ms versus 0.5 ms for five long-prefix checks, and 26 ms versus 1.7 ms for 1,000 checks on a 128-term exact phrase. Authors later describe fixes in #7aef7ce, #7b3d0ac, and #585846e; the latest long-phrase performance review thread remains unresolved, and the PR has no final comparative benchmark. | Hatrie's `CONTAINS_PHRASE` is exact contiguous matching; `CONTAINS_PROXIMITY` limits gaps between adjacent query tokens. It has no accumulated phrase-slop scorer, scored/unscored phrase paths, or `delete_query` search path. CH-U13 owns exact phrase-pair postings and TT-024 owns SQL positional proximity; neither has Tantivy's scoring-mode split. | Exclude for semantic mismatch and no behavior-preserving candidate. The upstream review timings are intermediate revisions, not a final benchmark or Hatrie measurements. The FTS-020/CH-U13 two-token direct-emission attempt passed parity but its six unchanged-source A/A spreads were 23.09%–104.56%; that failed schedule is unrelated and remains closed. No FTS-235-specific Hatrie attempt or timing exists. Do not reuse the FTS-020 schedule or add sloppy-search semantics. |"""
CROSSWALK_FTS_235_CP4825 = """| FTS-235 | No exact Product Idea Gaps row; this PR fixes accumulated sloppy-phrase matching semantics. | Engine CH-025/CH-026 own exact phrase and positional SQL checks, without a scored/unscored phrase-scorer split. | Backlog CH-25/CH-26 map the same token/phrase owners; no accumulated-slop scorer. | FTS-020 covers exact two-token phrase postings, not total-window slop semantics. | None: no Redpanda sloppy-phrase scorer or delete-query path. | Open Tantivy PR #3215 aligns scored and unscored 3+-term sloppy PhraseQuery membership after the unscored path could ignore carried slop. Hatrie's `CONTAINS_PHRASE` is contiguous exact match and `CONTAINS_PROXIMITY` bounds gaps between adjacent tokens; there is no accumulated slop or scored/unscored split. The PR's review iterations reported large isolated slowdowns; the latest long-phrase review thread remains unresolved although the author reports a fix. Those figures are upstream and no final comparative benchmark is supplied. No exact Hatrie attempt or candidate timing exists. | Exclude: adopting the total-slop matching and scoring path would add query semantics and behavior; no behavior-preserving optimization candidate is established. |"""
ADOPTION_SLOPPY_PHRASE_CP4825 = """| scored-unscored-sloppy-phrase-parity | FTS-235 | excluded | CP4825 | Tantivy #3215 changes 3+-term sloppy phrase membership so scoring and unscored collectors agree. Hatrie has exact phrase and adjacent-token max-gap proximity predicates, no accumulated slop or scored/unscored phrase path, and no DeleteQuery FTS owner. Upstream review iterations reported large isolated slowdowns; the latest long-phrase thread remains unresolved and no final comparative benchmark is provided. Do not change Hatrie query behavior. |"""
OLD_CP4827 = """## CP4827 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
PENDING_CP4827 = """## CP4827 — Tantivy PR #3383 reopened-writer opstamp high-water

- [ ] Screened open, non-draft Tantivy PR #3383, adding FTS-236 for the invariant that a reopened writer must allocate an opstamp above the last committed one. Tantivy's old writer could reuse the committed opstamp for a delete; a concurrent segment merge could then skip that delete and leave the replaced document. The PR adds an eight-segment reopen/delete/add/merge regression, but its author could not run full Cargo tests because of a package-cache lock and missing offline `alloca`; it reports formatting and diff checks, no comparative timing. Hatrie's `OpenCommandJournalWithOptions` scans the maximum persisted sequence and `advanceSequenceLocked` starts at max+1, with explicit max-uint64 exhaustion handling. `TestCommandJournalReplayScansLargeHistory` covers the restored high-water value. Hatrie has no Tantivy-style segment delete metadata or concurrent index merge, so only the monotonic-sequence invariant is represented. No FTS-236-specific Hatrie attempt or timing exists. No production code or contract changed. Catalog validation and publication are pending."""
FTS_236_PRODUCT_ROW_CP4827 = """| FTS-236 | Open, non-draft Tantivy PR [#3383](https://github.com/quickwit-oss/tantivy/pull/3383) fixes issue #3186: reopening `IndexWriter` initialized its stamper at the last committed opstamp, so the first delete in a delete/add upsert could reuse that stamp. A concurrent segment merge could regard the delete as already applied and skip it, leaving the old document beside its replacement. The fix starts at last opstamp + 1 and adds an eight-segment reopen/delete/add/merge regression. The PR body reports formatting and diff checks; full Cargo tests could not run because a package-cache lock and missing offline `alloca` blocked dependency setup. It reports no comparative timing. | Hatrie's `OpenCommandJournalWithOptions` scans the maximum persisted `CommandJournal` sequence and `advanceSequenceLocked` sets the next append to max + 1, with explicit max-uint64 exhaustion behavior. `TestCommandJournalReplayScansLargeHistory` checks the restored sequence; `TestOpenCommandJournalAtMaxSequenceReplaysButRejectsAppend` covers the boundary. Hatrie has no per-segment delete opstamp or concurrent index-merge path. | Represented only at the monotonic high-water invariant: Hatrie's command journal does not implement Tantivy's segment delete advancement. No new local owner or optimization candidate is established. No FTS-236-specific Hatrie attempt, failure, or candidate timing exists. |"""
CROSSWALK_FTS_236_CP4827 = """| FTS-236 | No exact Product Idea Gaps row for an index-writer delete opstamp. | No exact Engine row for per-segment delete advancement during index merge. | No exact Backlog row for a Tantivy writer opstamp. | None: no matching search-index segment delete sequence. | None: no matching Redpanda index-writer opstamp owner. | Open, non-draft Tantivy PR #3383 fixes reuse of the last committed opstamp after reopening `IndexWriter`, which could let a concurrent merge skip a new delete. Hatrie's `CommandJournal` scans the maximum persisted sequence at open and starts its next append at max+1; its tests cover loaded high-water and max-sequence exhaustion. The local journal has no segment delete opstamp or concurrent search-index merge. The upstream regression test is reported, but full Cargo tests could not run because the package cache was locked and `alloca` was unavailable offline. No comparative performance result or exact Hatrie attempt exists. | Represent the general non-reuse invariant through the existing command-journal high-water sequence; do not add a Tantivy segment-delete or merge mechanism. |"""
ADOPTION_OPSTAMP_CP4827 = """| monotonic-journal-sequence-after-reopen | FTS-236 | represented | CP4827 | Tantivy #3383 advances a reopened IndexWriter opstamp to last committed + 1 so concurrent segment merges do not skip a new delete. Hatrie's `OpenCommandJournalWithOptions` scans the maximum persisted sequence and `advanceSequenceLocked` starts the next append at max + 1, with explicit maximum-sequence exhaustion handling. The journal has no Tantivy-style segment delete advancement or index merge. No local FTS-236 attempt or performance timing exists. |"""
BENCHMARK_SECTION_CP4827 = """## CP4827 source screen: Tantivy #3383 reopened-writer opstamp — 2026-12-29

Open, non-draft Tantivy [PR #3383](https://github.com/quickwit-oss/tantivy/pull/3383)
fixes #3186. A reopened `IndexWriter` previously started its stamper at the
last committed opstamp. If its first operation was a delete followed by an
add, a concurrent segment merge could treat that delete as already applied
and skip it, leaving the old document beside its replacement. The proposed
fix starts at last + 1 and adds a regression with eight committed segments,
writer reopen, delete/add, commit and merge. The PR body reports formatting
and diff checks but says the full Cargo suite could not run because concurrent
jobs held the cache lock and the offline cache lacked `alloca`. No comparative
performance data is reported.

Hatrie has no Tantivy `IndexWriter`, segment delete opstamp or search-index
merge. Its persistent `CommandJournal` has the related high-water invariant:
`OpenCommandJournalWithOptions` scans the maximum persisted sequence and
`advanceSequenceLocked` sets the next append to max + 1. The journal handles
`MaxUint64` exhaustion explicitly. `TestCommandJournalReplayScansLargeHistory`
checks the recovered sequence; `TestOpenCommandJournalAtMaxSequenceReplaysButRejectsAppend`
covers the terminal boundary. No Hatrie source change or test was needed for
this screen. No exact local attempt, failure, or candidate timing was found.
Record FTS-236 as represented at the invariant level; do not add an
index-segment delete or merge path. The prior FTS-220 and Block-WAND A/A
closures concern different posting-query methods and remain closed."""
CP4827_CLEANUP_PENDING = """## CP4827 source-inventory validation — 2026-12-29

- Baseline catalog gates passed before edits: FTS 235/235; 1,068 unique IDs, zero unmapped, 1,347 source-to-mechanism edges, 1,073 mechanisms (587 represented, 251 excluded, 235 held), and zero eligible. The owned-temp inventory returned total 0.
- Open, non-draft Tantivy PR #3383 was updated 2026-12-26. It fixes a reopened-writer opstamp reuse bug that could let a concurrent segment merge skip a delete. The PR adds a regression test, but its body reports the full Cargo suite could not run because of a cache lock and missing offline `alloca`; it gives no comparative performance result.
- Test-first source-updater self-test initially failed at the new `source_edits_cp4827` call because the handler had not yet been added. This was the expected red step; the immediate owned-temp audit returned total 0, remaining empty.
- Local review found `OpenCommandJournalWithOptions` scans the highest persisted journal sequence and `advanceSequenceLocked` sets next append to max + 1; maximum-sequence exhaustion is explicit. `TestCommandJournalReplayScansLargeHistory` and `TestOpenCommandJournalAtMaxSequenceReplaysButRejectsAppend` cover restored and terminal sequence states. There is no local segment delete opstamp/index merge path. FTS-236 is represented at the monotonic-sequence invariant only; no code, contract or behavior changed. No exact local attempt or candidate timing exists.
- Pre-edit Git inventory was clean on synchronized `master`; the 27 classified ignored local entries remained preserved. Publication and final catalog gates are pending."""
OLD_CP4828 = """## CP4828 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
PENDING_CP4828 = """## CP4828 — Tantivy PR #3371 empty-array fast-field distinction

- [ ] Screened open, non-draft PR #3371, adding excluded FTS-237 for distinguishing an empty array from NULL in typed fast fields. This is a storage/API semantic correction, not a behavior-preserving Hatrie optimization. Tantivy reports `ExistsQuery` slowdowns from 0.116 to 0.131 ms at 0.1% population, 10.5 to 13.9 ms at 10%, and 22.4 to 50.2 ms at 90%, with combined queries up to about 2x slower. Unresolved review findings cover old-reader panics without a format version, deleted-only numeric inference rounding U64 values through F64, and JSON ingestion still dropping empty arrays. Hatrie has no typed FTS fast-field or `ExistsQuery` owner; its row and columnar LEFT ARRAY JOIN paths map both empty and NULL arrays to NULL, covered by existing parity tests. Related CH037 nested-map ARRAY JOIN A/A attempts failed unchanged-source stability gates; those lookup experiments are distinct and remain closed. No FTS-237-specific local attempt or candidate timing exists. No production code or contract changed. Catalog validation and publication are pending."""
FTS_237_PRODUCT_ROW_CP4828 = """| FTS-237 | Open, non-draft Tantivy PR [#3371](https://github.com/quickwit-oss/tantivy/pull/3371), part of issue #3235, preserves an empty array as a zero-length multivalue range so typed fast fields can distinguish `[]` from NULL. Its body says JSON parsing still drops empty arrays, `[null]` becomes `[]`, and indexed multivalue fields remain unsupported. A PR review reports a release-mode panic and incorrect `ExistsQuery` results in older readers unless the new encoding is versioned; other unresolved findings identify deleted-only numerical inputs forcing U64 values through F64 and the standard JSON parser failing to preserve empty arrays. The author reports `ExistsQuery` best-median regressions of 0.116→0.131 ms at 0.1% population, 10.5→13.9 ms at 10%, and 22.4→50.2 ms at 90%; combined queries are slower by up to about 2x. These are upstream measurements, not Hatrie results. | Hatrie has no typed FTS fast-field column index or `ExistsQuery`. `sqlArrayJoinElements` and `executeSQLColumnarArrayJoin` implement SQL array expansion, where LEFT ARRAY JOIN intentionally produces NULL for both nil and empty arrays. `TestSQLLeftArrayJoinPreservesRowsForEmptyArrays` and `TestCH037ColumnarLeftArrayJoinPreservesEmptyAndNullArrays` cover the behavior. | Exclude for lack of a compatible fast-field owner and because preserving an empty-versus-NULL distinction would change observable behavior. Upstream query regressions and unresolved reader-format/numeric-inference findings reinforce the exclusion. The related CH037 nested-map ARRAY JOIN A/A failures concern lookup timing stability, not this representation; do not retry those schedules unchanged. No FTS-237-specific local attempt or candidate timing exists. |"""
CROSSWALK_FTS_237_CP4828 = """| FTS-237 | No exact Product Idea Gaps row for a typed fast-field empty-array marker. | No exact Engine row for typed FTS fast fields; CH-037 owns SQL ARRAY JOIN execution, not stored presence bits. | No exact Backlog row; CH-37 is an aggregate-state row with an unrelated ID collision. | None: no typed fast-field presence or `ExistsQuery` owner. | None: no Redpanda typed search fast-field owner. | Open, non-draft Tantivy PR #3371 distinguishes empty arrays from NULL in typed fast fields. Hatrie has no corresponding FTS column index; its LEFT ARRAY JOIN preserves SQL behavior by returning NULL for both nil and empty arrays, covered in row and columnar tests. Tantivy reports `ExistsQuery` regressions up to about 2x. Unresolved upstream review findings identify an old-reader panic unless the encoding is versioned, numeric precision loss after deleted-only values, and a JSON-parser path that still drops empty arrays. | Exclude: there is no compatible Hatrie fast-field owner, and adopting the distinction would change query behavior. Do not infer a performance gain from the upstream representation. |"""
ADOPTION_EMPTY_ARRAY_FTS_CP4828 = """| typed-fast-field-empty-array-distinction | FTS-237 | excluded | CP4828 | Tantivy #3371 preserves typed fast-field empty arrays separately from NULL; Hatrie has no matching fast-field or `ExistsQuery` owner. SQL LEFT ARRAY JOIN intentionally returns NULL for both empty and NULL arrays. The source reports `ExistsQuery` regressions and has unresolved old-reader format, deleted-only numeric inference, and JSON-parser findings. No behavior-preserving candidate or local timing exists. |"""
BENCHMARK_SECTION_CP4828 = """## CP4828 source screen: Tantivy #3371 empty-array fast-field distinction — 2026-12-29

Open, non-draft Tantivy [PR #3371](https://github.com/quickwit-oss/tantivy/pull/3371),
part of issue #3235, stores a typed fast-field empty array as an empty
multivalue range instead of representing it as NULL. It says the on-disk
format is unchanged. The PR body notes that the standard JSON document parser
still drops empty arrays, `[null]` is read as `[]`, and arrays on indexed
typed fields remain unsupported.

The author reports `ExistsQuery` best medians of 0.116→0.131 ms when 0.1% of
docs are populated, 10.5→13.9 ms at 10%, and 22.4→50.2 ms at 90%; combined
term/exists or multi-column queries are reported slower by up to about 2x.
These are upstream timings, based on two medians, not Hatrie results. The PR's
review still has unresolved findings: old readers can panic or mis-handle
`ExistsQuery` on the new representation unless the format is versioned;
deleted-only numeric inputs can make type inference convert a surviving U64
through F64 and round it; and the standard JSON parser does not preserve the
empty-array marker.

Hatrie has no typed FTS fast-field index or `ExistsQuery`. The distinct local
owner is SQL ARRAY JOIN: `sqlArrayJoinElements` recognizes nil and empty
slices, and `executeSQLColumnarArrayJoin` intentionally emits a NULL element
for either in LEFT ARRAY JOIN while ordinary ARRAY JOIN emits no rows.
`make -s test-ch037-columnar-array-join test-array-join` passed on unchanged
production. `TestSQLLeftArrayJoinPreservesRowsForEmptyArrays` and
`TestCH037ColumnarLeftArrayJoinPreservesEmptyAndNullArrays` cover the
observable behavior. This SQL contract is not Tantivy's stored fast-field
presence representation. Exclude the source transfer: there is no compatible
owner and preserving the distinction would change behavior. The unrelated
CH037 nested-map ARRAY JOIN A/A schedules failed unchanged-source stability
gates and remain closed; they are not evidence for this mechanism. No
FTS-237-specific local attempt or candidate timing exists. No Hatrie code
changed."""
CP4828_CLEANUP_PENDING = """## CP4828 source-inventory validation — 2026-12-29

- Baseline catalog gates passed before edits at FTS 236/236, 1,069 unique IDs, zero unmapped, 1,348 edges, 1,074 mechanisms (588 represented, 251 excluded, 235 held), zero unresolved, and zero eligible.
- Open, non-draft Tantivy PR #3371 is part of issue #3235. It stores empty typed fast-field arrays as zero-length multivalue ranges while leaving the on-disk format unchanged. The PR body reports `ExistsQuery` slowdowns of 0.116→0.131 ms, 10.5→13.9 ms, and 22.4→50.2 ms at 0.1%, 10%, and 90% populated docs, with combined queries up to about 2x slower.
- The PR still has unresolved review findings for old-reader panics/incorrect `ExistsQuery` results without format versioning, deleted-only inputs causing U64→F64 rounding, and ordinary JSON parsing dropping empty arrays.
- Test-first unchanged-source baseline: `make -s test-ch037-columnar-array-join test-array-join` passed. Row and columnar LEFT ARRAY JOIN tests confirm Hatrie returns NULL for both empty and nil arrays. Immediate owned-temp audit returned total 0, remaining empty.
- Hatrie has no typed FTS fast-field or `ExistsQuery` owner. The SQL ARRAY JOIN behavior is distinct; adopting the empty-array marker would alter observable semantics. Related CH037 nested-map A/A attempts failed unchanged-source stability gates and remain closed; no exact FTS-237 attempt or candidate timing exists. No production code or contract changed. Publication and full catalog gates are pending."""
OLD_CP4829 = """## CP4829 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
PENDING_CP4829 = """## CP4829 — Tantivy PR #3367 orphan delete-file recovery

- [ ] Screened open, non-draft Tantivy PR #3367 and added excluded FTS-238 for recovering an orphan `.del` file after an interrupted commit. Tantivy retries can collide with the same segment/opstamp path after the delete file is written but before `meta.json`; the PR only adopts a committed-live or exact footer-validated match and never unlinks a collision. Earlier review rejected unsafe unlinking and raw footer-insensitive comparison; the latest unresolved P1 review requires syncing the adopted file before metadata publication. The author reports four focused local tests but could not run full Cargo tests without a Rust toolchain; no comparative timing is supplied. Hatrie's Pebble generation writer already ingests a new generation before committing the active pointer with `pebble.Sync`, and reopen cleans unactivated generation rows. Focused crash-before/after-activation tests passed, but this is adjacent recovery rather than a Tantivy segment-delete owner. No exact FTS-238 local attempt or recovery-path benchmark exists. No production behavior or contract changed. Catalog validation and publication are pending."""
FTS_238_PRODUCT_ROW_CP4829 = """| FTS-238 | Open, non-draft Tantivy PR [#3367](https://github.com/quickwit-oss/tantivy/pull/3367) addresses issue #3366: commit writes `<segment>.<opstamp>.del` before `meta.json`, so interruption between them leaves an orphan whose name collides when replay reaches the same opstamp. It adopts the file only when committed metadata already references it or a footer-aware read matches the exact expected alive bitset; mismatched, partial, or unreadable collisions keep `FileAlreadyExists`, and the file is never unlinked. Earlier review rejected unlinking an in-flight merge file and raw footer-insensitive comparison; the latest unresolved P1 finding requires syncing an adopted file before metadata publication to protect against power loss. The author reported four focused local delete-file tests passing, but could not run full Cargo tests without a Rust toolchain; no comparative performance result is reported. | Hatrie's `PebbleStore.saveGenerationLockedWithJournalSequence` ingests generation rows before committing the active-generation pointer with `pebble.Sync`; reopening scans generation IDs and removes unactivated rows. `TestPebbleStoreGenerationSaveCrashBeforeActivationKeepsOldState` and `TestPebbleStoreGenerationSaveCrashAfterActivationKeepsNewState` cover the crash boundaries. This is adjacent generation recovery, not a segment-delete/opstamp retry path; no non-test `OpenPebbleStore` caller was found in this repository. | Exclude as correctness/recovery work with no performance evidence and no matching Hatrie segment-delete owner. Existing Pebble generation recovery is a different mechanism. No FTS-238-specific local attempt or recovery-path benchmark exists; the upstream sync-before-adoption review finding remains unresolved. |"""
CROSSWALK_FTS_238_CP4829 = """| FTS-238 | No exact Product Idea Gaps row for adopting an orphan segment-delete file after replay. | No exact Engine row for a segment/opstamp delete-file recovery path. | No exact Backlog row for an FTS writer's orphan delete-file adoption. | None: no search-index segment delete-file or commit-opstamp owner. | None: no Redpanda segment-delete writer with the same deterministic collision path. | Open, non-draft Tantivy PR #3367 recovers an orphan `.del` left between delete-file writing and `meta.json` publication by adopting only a committed-live or exact footer-validated match and never unlinking collisions. Hatrie's Pebble generation save already stages rows and commits a synced active pointer; reopen cleans unactivated generations, with focused crash-boundary tests. This is adjacent recovery, not the same segment-delete path, and the repository has no non-test `OpenPebbleStore` caller. The author reports four local delete-file tests but no full Cargo run or comparative performance result; the latest review still requires syncing an adopted file before metadata publication. | Exclude: this is correctness/recovery work without a measured speedup or a matching Hatrie FTS owner. Keep the unresolved durability finding visible; do not infer performance from the existing Pebble generation tests. |"""
ADOPTION_ORPHAN_DELETE_FTS_CP4829 = """| orphan-segment-delete-file-recovery | FTS-238 | excluded | CP4829 | Tantivy #3367 adopts only a committed-live or exact footer-validated orphan `.del` file and never unlinks collisions; its latest review still requires syncing the adopted file before metadata publication. Hatrie already stages Pebble generation rows before a synced active pointer and removes unactivated generations on reopen, but that is a distinct owner and no recovery-path performance result exists. |"""
BENCHMARK_SECTION_CP4829 = """## CP4829 source screen: Tantivy #3367 orphan delete-file recovery — 2026-12-29

Open, non-draft Tantivy [PR #3367](https://github.com/quickwit-oss/tantivy/pull/3367)
addresses [issue #3366](https://github.com/quickwit-oss/tantivy/issues/3366).
The commit path writes a segment delete file before `meta.json`; an
interruption can leave an orphan that collides when replay reaches the same
segment/opstamp. The PR adopts a file only when committed metadata references
it or a footer-aware read matches the exact expected alive bitset. It never
unlinks a collision, and mismatched, partial, or unreadable files keep the
original `FileAlreadyExists` error.

The upstream review history found two earlier correctness defects: unlinking
could race with an in-flight merge, and comparing raw bytes could reject a
valid footer-bearing file while accepting a footerless one. The author says
both were corrected and reports four focused local delete-file tests passing;
the author could not run full Cargo tests without a Rust toolchain. The latest
unresolved P1 review finding says an adopted file must be synced before
metadata publication, or a power loss could leave committed metadata pointing
to a truncated file. The PR reports no latency, allocation, or throughput
comparison.

Hatrie's `PebbleStore.saveGenerationLockedWithJournalSequence` ingests new
generation rows before committing the active-generation pointer with
`pebble.Sync`. On reopen, `loadPebbleGenerationState` scans the maximum
generation and `cleanupPebbleGenerations` removes unactivated rows. The
focused `TestPebbleStoreGenerationSaveCrashBeforeActivationKeepsOldState`
and `TestPebbleStoreGenerationSaveCrashAfterActivationKeepsNewState` tests
passed. This is adjacent recovery, not a segment-delete/opstamp path; no
non-test `OpenPebbleStore` caller or recovery-path benchmark was found in the
repository. No FTS-238-specific attempt exists. Exclude the source from
implementation: it is correctness/recovery work, has no measured speedup,
and carries an unresolved durability finding. No Hatrie code or behavior
changed.

"""
CP4829_CLEANUP_PENDING = """## CP4829 source-inventory validation — 2026-12-29

- Baseline full-catalog gates passed at FTS 237/237, 1,070 unique IDs, zero unmapped, 1,349 edges, and 1,075 mechanisms (588 represented, 252 excluded, 235 held), with zero unresolved and zero eligible. The updater self-test and FTS, crosswalk, adoption, and temporary-file audits passed before edits.
- The source is open, non-draft Tantivy PR #3367 for recovering an orphan segment-delete file after interruption between `.del` creation and `meta.json` publication. The author reports four focused local tests passing but could not run full Cargo tests without a Rust toolchain. No comparative latency, allocation, or throughput result is supplied. The latest review still flags missing sync of the adopted file before metadata publication.
- Review history: an earlier unlink approach could race with an in-flight merge; raw footer-insensitive comparison could accept a footerless file and reject a valid footer-bearing one. Both were revised. The unresolved sync requirement is a durability blocker, not a local Hatrie failed optimization attempt.
- Hatrie's Pebble generation save stages rows before a synced active-generation pointer; reopen scans generations and removes unactivated rows. `TestPebbleStoreGenerationSaveCrashBeforeActivationKeepsOldState` and `TestPebbleStoreGenerationSaveCrashAfterActivationKeepsNewState` passed in 2.40 seconds including helper overhead. This is adjacent recovery, not the same segment/opstamp delete-file path. No non-test `OpenPebbleStore` caller or recovery-path benchmark was found in the repository.
- Expected-red test-first check: the updater self-test failed at the new CP4829 assertion because `source_edits_cp4829` had not yet been implemented. The failure was expected; `optimization-tmp-current-status` returned total 0 and a targeted `/tmp` check found no `hatrie-fts-source-*` test directories.
- The pre-edit Git worktree and index were clean on synchronized `master`. The 27 previously classified ignored local entries (review/recovery helpers, recovery evidence, and generated Svelte paths) remain preserved; none was staged or removed. No production code or contract changed. Post-edit validation and publication are pending."""

CROSSWALK_FTS_234_CP4823 = """| FTS-234 | No exact Product Idea row; C216 is whole-column layout selection, not per-segment codec mixing. | `CH-U16`/CH-051 cover whole-column dictionary storage; neither selects segment-local codecs. | CH-51 covers low-cardinality dictionary encoding for a whole column; no per-segment codec selector. | C216 selects whole-column layout from lookup shape and cardinality; it is adjacent, not the same representation. | None: no Redpanda string-column segment codec owner. | Open Tantivy issue #3375 proposes per-segment plain/dictionary choice, while draft ParadeDB PR #8171 reports UUID-oriented upstream ratios with severe query regressions for some plain segments. Hatrie's `DictionaryColumn` has one global dictionary and row codes; `DictionaryCodeSets` are per-segment masks over that dictionary. C216 and CH-051 supply adverse adjacent whole-column measurements, not this candidate's result. | Hold pending exact mixed-segment parity, stable same-source controls, representative read/build workloads, and a bounded-memory rule. Do not copy threshold 12 or infer local performance from upstream numbers. |"""
ADOPTION_SEGMENT_CODEC_CP4823 = """| per-segment-string-codec | FTS-234 | held | CP4823 | Tantivy #3375 proposes plain/dictionary selection per segment; Hatrie has whole-column `DictionaryColumn` encoding and per-segment masks over one global dictionary. C216's 1.05x retained-memory reduction came with 1,152 more B/op, one more allocation, and about 1.8x slower generic reads; CH-051's 20k/20k dictionary build was 9.65x slower. Keep held until exact mixed-segment parity and stable same-source controls pass, including broad-range reads and memory limits. No candidate timing exists. |"""
BENCHMARK_SECTION_CP4823 = """## CP4823 source screen: Tantivy #3375 per-segment string codec — 2026-12-29

Open Tantivy issue [#3375](https://github.com/quickwit-oss/tantivy/issues/3375)
proposes `StrColumnCodec::Auto`: choose plain or dictionary string encoding
independently per segment using rows per distinct value. Its example uses
16-byte keys and suggests a threshold of 12, then revisiting the choice during
merge with a memory budget. It asks whether threshold and value size should
change the decision. Draft ParadeDB
[PR #8171](https://github.com/paradedb/paradedb/pull/8171) implements an
analogous UUID codec on a fork; it was still open and draft when checked
2026-12-29.

At threshold 12, the PR reports p50 ratios for 100k/1m/20m rows: BM25
.77/.63/.88, vector-by-join-key .85/.90/.77, vector-by-embedding .80/.86/.63,
and unpartitioned .74/.77/.62. Its `badges_idx` grows from 1,240 to 1,359 MB
at 20m. The same PR reports plain-segment query regressions: top-K is 1.4x
slower, keyset pages 1.7–1.85x slower, broad ranges 1.8–3.7x slower, and full
range 17x slower; some CI builds are over 5% slower. These are upstream
results on that fork, not Hatrie measurements, and the report does not
establish merge-time behavior under the proposed memory budget.

Hatrie's `DictionaryColumn` contains one dictionary plus row-aligned codes;
`ColumnarBatch` chooses a representation for a complete field. The production
`TypedTable.columnarBatchLocked` builds the full batch before automatic
whole-column encoding. `ColumnarNumericSegments.DictionaryCodeSets` records
which global dictionary codes occur in each row segment; it does not store a
mixed plain/dictionary representation per segment. The exported columnar
shapes and generic `Value` access make exact representation and read parity
part of any candidate's test burden. C216's lookup-shape selector and CH-051's
low-cardinality dictionary are adjacent whole-column owners; FTS-056's
block-local PlainStr/PlainBytes writer is a different write-stage mechanism.

Hatrie's existing C216 fixture has 1,024 rows and 768 unique four-byte strings.
Dictionary admission reduces estimated retained bytes from 20,480 to 19,456
(1.05x smaller), but construction uses 113,464 versus 112,312 B/op and 32
versus 31 allocations; generic `ColumnarBatch.Value` reads are about 1.8x
slower. CH-051's 20k/20k high-cardinality dictionary build is 9.65x slower
(0.196 versus 1.888 ms), retains 560 versus 600 KB, and reports 6.8x more
B/op. These adverse adjacent results are not measurements of per-segment
codec selection. No exact Hatrie per-segment attempt or failure was found.

Keep FTS-234 held. Any test-only representation must first preserve NULL,
Unicode, value ordering, equality, grouping, ordering, rebuild/merge, and
memory-budget behavior. Then require stable same-source controls and matched
build, random lookup, equality/grouping, and broad-range workloads before
candidate timing. Do not reuse threshold 12, infer a local gain from the
upstream ratios, or change production column contracts. No Hatrie code,
candidate test, or candidate timing ran; global eligible remains zero."""
BENCHMARK_SECTION_CP4824 = """## CP4824 source evidence refresh: Tantivy issue #3245 / PR #3393 review findings — 2026-12-29

Tantivy issue [#3245](https://github.com/quickwit-oss/tantivy/issues/3245)
remains open and was updated 2026-12-28. It reports that a schema with no
`STORED` fields still writes about 4.02 bytes per document into `.store`:
4,024,031 bytes for 1M documents (62.8% of the index), 40,239,942 bytes for
10M (63.5%), and 471 MB in a 117M-document production index. Those are source
and reporter figures, not Hatrie measurements.

The linked Tantivy [PR #3393](https://github.com/quickwit-oss/tantivy/pull/3393)
was open and non-draft when checked 2026-12-29. It skips empty-document
offsets, groups contiguous empty documents in zero-length checkpoints, and
keeps store format V2 for all-payload segments while using V3 when an empty
checkpoint is written. Its tests cover a 10M-document no-stored-field segment
under 500 bytes, merging empty-store segments, and mixed empty/stored
round-trips. The PR gives no comparative latency result.

Two inline review threads remain unresolved. One reports that alternating
stored and empty documents with the default 16 KiB block size flushes every
payload: 10,000 documents produce 5,000 one-document payload blocks plus
5,000 empty checkpoints, compared with 9 payload blocks before the change.
The reviewer identifies lost cross-document compression and more compression
operations and compressor-thread messages. The other reports that stacking
10,000 one-document no-store segments preserves 10,000 checkpoints (about
28 KiB) instead of coalescing to one; subsequent merges preserve them. These
review figures describe risks in the upstream patch, not measured Hatrie
performance.

Hatrie has no persistent full-text document store or per-document stored
payload-offset writer. `TupleFieldOffsetCache` and
`ColumnarBatch.PrepareFieldOffsets` cache in-memory tuple boundaries and
column slots; they do not persist document-store checkpoints. CP4799 already
checked this owner boundary, and FTS-217/218 cover different storage paths.
No FTS-221-specific Hatrie attempt, failure, matched workload, or candidate
timing exists. Keep FTS-221 excluded and do not add a source ID, document-store
format, or persistence behavior. The six-catalog totals remain 1,067 unique
IDs, 1,346 edges, 1,072 mechanisms, and zero eligible. No production code or
contract changed."""
BENCHMARK_SECTION_CP4825 = """## CP4825 source screen: Tantivy PR #3215 sloppy-phrase matching — 2026-12-29

Open, non-draft Tantivy [PR #3215](https://github.com/quickwit-oss/tantivy/pull/3215)
was updated 2026-12-28. It fixes a correctness bug for `PhraseQuery` with
three or more terms and slop: the scored path counted slop accumulated across
the phrase, while the unscored `phrase_exists` path checked only the last
term and could accept a document outside the limit. Its examples show
`TopDocs` disagreeing with `Count`/`DocSetCollector`, and `delete_query`
deleting an extra document. The PR uses an exact positional check to decide
membership in both paths and retains greedy phrase counts for scoring. The
PR body reports a 1,347-pass library test run and randomized comparisons with
a brute-force reference. These are upstream correctness checks, not Hatrie
measurements; it gives no final comparative benchmark.

Review history records significant intermediate performance concerns and
subsequent author fixes. Reviewers measured about 25 ms versus 4 µs for 100
impossible-candidate checks in an early revision, about 93 ms versus 0.5 ms
for five long-prefix checks, and about 26 ms versus 1.7 ms for 1,000 checks
on a 128-term exact phrase after cursor-preserving changes. The author
reported follow-up commits `7aef7ce`, `7b3d0ac`, and `585846e` addressing
those cases. The latest long-phrase performance review thread is still
unresolved even though the author says the revised work checks after the two
rarest terms and at the end. Treat the intermediate figures as review
evidence, not a final PR benchmark or a Hatrie result.

Hatrie's SQL `CONTAINS_PHRASE` is exact contiguous matching;
`CONTAINS_PROXIMITY` bounds intervening tokens separately between adjacent
query terms. `textContainsPhrase` calls the same bool matcher with zero gap.
Hatrie has no accumulated phrase-slop scoring API, scored/unscored FTS
execution split, or `delete_query` search owner. CH-U13 stores opt-in exact
phrase-pair candidates and CH-26/TT-024 cover SQL positional matching; these
are adjacent but distinct semantics. No FTS-235-specific Hatrie attempt or
candidate timing exists.

Keep FTS-235 excluded because adopting accumulated slop or Tantivy's scoring
behavior would add/change query semantics. The separate FTS-020 two-token
direct-emission trial passed parity but failed its unchanged-source A/A gate
with spreads from 23.09% to 104.56%; it is not evidence for this method and
must not be replayed unchanged. No Hatrie code or behavior changed. The
catalog eligibility gate remains zero."""
CP4823_CLEANUP_PENDING = """## CP4823 source-inventory validation — 2026-12-29

- Baseline source/catalog gates passed before edits: FTS 233/233, 1,066 unique IDs, zero unmapped, 1,345 edges, 1,071 mechanisms (587 represented, 250 excluded, 234 held), and zero eligible. The Make target returned exit 0; its immediate owned-temp audit returned total 0.
- The first CP4823 updater self-test failed only in its isolated receipt fixture: the assertion expected lowercase `source commit`, but the receipt writes `Source commit`. No project document changed; the immediate owned-temp audit returned total 0. The assertion now checks the emitted capitalization.
- The first post-edit full catalog chain stopped at `verify-fts-catalog-crosswalk`: the new row was present, but its section heading still ended at FTS-233. Earlier Redpanda and FTS map checks passed; later gates were skipped. The immediate owned-temp audit returned total 0. The updater now advances that heading to FTS-234.
- Tantivy issue #3375 was open, updated 2026-12-26; draft ParadeDB PR #8171 remained open as checked 2026-12-29. Their per-segment plain/dictionary proposal, threshold-12 upstream ratios, 20m `badges_idx` size increase, and plain-segment query regressions are recorded in `BENCHMARK.md` as source-reported evidence only.
- Local code lookup confirmed that production `TypedTable.columnarBatchLocked` encodes a whole field, `DictionaryColumn` has one global dictionary, and `DictionaryCodeSets` are segment membership masks. The code-lookup index status first reported no built index; its first build was denied at the sandbox cache lock. Retrying the exact build with host access succeeded in 73.21 seconds over 3,624 tracked source files (one vendored C parse warning and 22 files with no symbols). No watcher or process remains; this persistent index is retained. Lookup queries confirmed the source paths. This indexing run created no test-owned `/tmp` files.
- Adjacent existing results are adverse: C216's 1,024-row/768-unique fixture retains 20,480 versus 19,456 bytes, but dictionary construction uses 113,464 versus 112,312 B/op, 32 versus 31 allocations, and generic reads are about 1.8x slower. CH-051's 20k/20k high-cardinality dictionary build is 9.65x slower and retains 560 versus 600 KB. No exact Hatrie per-segment attempt or candidate timing exists.
- Post-edit catalog validation and publication are pending. No production code or behavior changed. Preserve the already classified ignored helper, recovery-evidence, and generated Svelte paths; no nonignored untracked paths were present."""
CP4824_CLEANUP_PENDING = """## CP4824 source-inventory validation — 2026-12-29

- Baseline source/catalog gates passed before edits: FTS 234/234, 1,067 unique IDs, zero unmapped, 1,346 source-to-mechanism edges, and 1,072 mechanisms (587 represented, 250 excluded, 235 held), with zero eligible. The source-updater self-test, FTS map/crosswalk, product/inspiration crosswalk, adoption ledger, and benchmark Markdown checks passed. Each immediate owned-temp audit returned total 0.
- The first CP4824 helper self-test failed because an assertion expected `zero eligible` on one line while the snapshot wraps it across lines. No project documents changed; the immediate owned-temp audit returned total 0. The assertion now checks the CP4824 snapshot anchor, and the self-test passed.
- The first CP4824 plan invocation failed before editing because the argparse screen choices omitted `cp4824`. The immediate owned-temp audit returned total 0. The CLI choice is now included; a fresh plan is required before applying.
- Tantivy issue #3245 remained open, updated 2026-12-28; linked PR #3393 was open and non-draft as checked 2026-12-29. The issue's storage figures, PR's correctness tests, and two unresolved inline review findings are recorded as upstream evidence only. No comparable PR latency benchmark is reported.
- Reused CP4799's local-owner review: Hatrie has no persistent full-text document store; tuple and column offsets are in-memory. No FTS-221-specific Hatrie attempt or candidate timing exists. Keep FTS-221 excluded; do not add an ID or change production code, persistence, contract, or behavior.
- Pre-edit Git inventory is clean on synchronized `master`: no staged, modified, or nonignored untracked paths. Preserve existing classified ignored helper, recovery-evidence, and generated Svelte paths; no ignore rule or deletion is needed for this item. Publication receipt and final verification are pending."""
CP4825_CLEANUP_PENDING = """## CP4825 source-inventory validation — 2026-12-29

- Baseline source/catalog gates passed before edits: FTS 234/234, 1,067 unique IDs, zero unmapped, 1,346 edges, 1,072 mechanisms (587 represented, 250 excluded, 235 held), and zero eligible. The source-updater self-test, FTS map/crosswalk, product/inspiration crosswalk, adoption ledger, and benchmark Markdown checks passed. Each immediate owned-temp audit returned total 0.
- Open, non-draft Tantivy PR #3215 was updated 2026-12-28. It fixes scored/unscored 3+-term sloppy phrase membership and reports upstream parity tests; no final comparative performance benchmark is included.
- Reviewers reported large slowdowns on intermediate PR revisions (25 ms versus 4 µs for 100 impossible checks; 93 ms versus 0.5 ms for five long-prefix checks; 26 ms versus 1.7 ms for 1,000 long-phrase checks). The author reports later fixes in #7aef7ce, #7b3d0ac, and #585846e, but the latest long-phrase performance thread remains unresolved. Do not treat intermediate figures as current Hatrie measurements.
- Local source review found exact `CONTAINS_PHRASE`, adjacent-token-gap `CONTAINS_PROXIMITY`, and conservative index candidate rechecks. Hatrie has no accumulated-slop phrase scorer, scored/unscored search paths, or DeleteQuery FTS owner. FTS-020/CH-U13's closed pair-emission A/A is a different method and remains closed. No FTS-235-specific Hatrie attempt or candidate timing exists. Keep FTS-235 excluded; no code or behavior changed.
- Pre-edit Git inventory is clean on synchronized `master`; no staged, modified, or nonignored untracked paths. Preserve the existing classified ignored paths; no ignore rule or deletion is needed. Publication receipt and final verification are pending."""
BENCHMARK_SECTION_CP4821 = """## CP4821 source screen: Lucene PR #17173 partitioned LRU query-cache accounting — 2026-12-29

Lucene PR #17173 is open, non-draft, and was updated 2026-12-28. It fixes two
partitioned `LRUQueryCache` issues: large indexes can be rejected because an
entry is sized from whole-index `maxDoc` even though each cache entry holds one
segment, and entries from one query can flush their shared partition. The PR
uses the segment's `maxDoc` for admission and caps a query's accumulated cache
entries at 20% of its partition's RAM. It checks an estimated entry size before
building and actual retained bytes afterward. The patch adds dense/sparse
estimate, too-large entry, per-query cap, and cache-correctness tests. The PR
description reports no comparative performance measurements, and no combined
status entries were returned for its head commit.

The same updated-PR scan returned Tantivy PR #3396, but CP4795 already records
its full optional-index-block path under FTS-014. It was not counted again. The
matching search for open Redpanda PRs updated since 2026-12-28 returned no
results.

The patch also makes `get` and `putIfAbsent` final so subclasses cannot bypass
accounting, and snapshots `SpanPayloadCheckQuery`'s payload list. That is an
additional API/immutability change beyond cache sizing.

Hatrie's `SQLQueryConditionCache` stores versioned predicate-match row
positions, uses a total entry-count limit plus a per-entry matched-row limit,
and has no immutable segment or partition owner. No non-test constructor caller
was found. The separate `ResultCache` caches whole SQL query results under a
caller-provided epoch with one global entry-count LRU; it is not an intermediate
filter DocIdSet cache. The existing C207 benchmark reports 355.27 us uncached,
11.21 us warm (31.69x faster), and 441.37 us cold (0.80x); these data do not
measure a per-query RAM budget.

Reuse CP4291's seven focused `SQLQueryConditionCache` tests in normal and race
modes; the source has not changed since that verification. Earlier reader
coverage caught a `[1 2]` versus `[0 2]` mismatch, and race detection found
`slicecopy` against a live reader. The fix copies differing values into fresh
storage and never rewrites a published slice. M248's distinct check-to-
publication stale-result race remains deferred. No exact local per-query cap
attempt exists.

Keep PR #17173 under FTS-030 and its CH-013/C207 owner; add no ID. The
per-segment mechanism has no Hatrie owner. Applying a per-query byte share to
the existing global entry-count caches would change admission, eviction and
observable cache counters without a matched current caller workload. No Hatrie
code or behavior changed, no candidate timing ran, and global eligible remains
zero."""
CP4821_CLEANUP_PENDING = """## CP4821 source-inventory validation — 2026-12-29

- Baseline gates passed at FTS 233/233; 1,065 IDs, zero unmapped, 1,344 edges, 1,070 mechanisms (587 represented, 249 excluded, 234 held), and zero eligible. Task-owned temp inventory was empty.
- First updater self-test failed because the CP4821 receipt fixture expected lowercase `source commit`, while the receipt writes `Source commit`. The fixture ran only in an isolated temporary directory; no catalog file was changed, and the immediate owned-temp audit returned total 0. The assertion now matches the receipt capitalization.
- First CP4821 source plan failed because the FTS-030 source anchor omitted the Markdown link around Lucene's `LRUQueryCache`; no file was written and the immediate owned-temp audit returned total 0. The updater now uses the exact linked source text.
- Lucene PR #17173 was verified open, non-draft, updated 2026-12-28. It switches admission sizing to segment `maxDoc` and caps each query's accumulated entries at 20% of one partition's RAM. Its patch adds tests for dense/sparse cost estimates, actual versus estimated size, and per-query retention. No comparative performance numbers are reported; GitHub returned no combined status entries for the head commit.
- The concurrent updated-PR inventory found Tantivy #3396, already mapped by CP4795 under FTS-014, so it was not counted again. The same search for open Redpanda PRs updated since 2026-12-28 returned no results.
- The PR also makes two cache methods final and copies a payload-check query's payload list. Record this API/immutability scope change; it is not a behavior-preserving Hatrie optimization.
- Hatrie's SQLQueryConditionCache is bounded by entry count and matched rows, version-scoped, opt-in, and lacks a segment/partition owner or non-test constructor caller. Reused CP4291's seven normal and race tests because the local cache file has not changed since that evidence. Reused the C207 warm/cold benchmark only as existing cache evidence, not as a measurement of Lucene's byte cap.
- Failure history: CP4291 fixed an earlier `[1 2]` vs `[0 2]` reader mismatch and a race from rewriting a published slice; no exact local per-query RAM cap attempt exists. M248's separate stale-result publication race remains deferred. No implementation or candidate timing ran.
- Catalog validation and publication are pending. Preserve existing ignored helper, recovery-evidence, and generated Svelte paths. No task-owned `/tmp` artifacts remain."""

FTS_016_PR3368_OLD = "These are Tantivy results, not Hatrie measurements."
FTS_016_PR3368_NEW = "These are Tantivy results, not Hatrie measurements. Open draft PR #3368 adds whole-dictionary-block decode and a bounded raw-byte cache with lazy UTF-8 validation, but reports no comparative performance result; its full workspace and live high-cardinality validation were still in progress."
FTS_016_LOCAL_PR3368_OLD = "or Zstd decompressor lifecycle."
FTS_016_LOCAL_PR3368_NEW = "or Zstd decompressor lifecycle. Draft PR #3368 also depends on internal compressed term-block iteration and cache ownership that Hatrie delegates to Pebble."
FTS_216_PR3368_OLD = "These are upstream results only."
FTS_216_PR3368_NEW = "These are upstream results only. PR #3368 reports no comparable benchmark."
FTS_216_PRODUCT_PR3368_OLD = "The PR body says the ceiling is 65,536 terms; the merged diff sets `TERM_ORD_RESULTS_MAX_NUM_TERMS` to 5,000,000."
FTS_216_PRODUCT_PR3368_NEW = FTS_216_PRODUCT_PR3368_OLD + " Open draft PR #3368 adds eager full-block evaluation after 16 distinct ordinals and 2-bit Bool memo pages, but reports no comparable performance measurement."
FTS_216_LOCAL_PR3368_OLD = "CH-051 prepares literal patterns but does not memoize results by dictionary code."
FTS_216_LOCAL_PR3368_NEW = "CH-051 prepares literal patterns but does not memoize results by dictionary code. Hatrie's dictionaries are in-memory strings or packed bytes with offsets; it has no compressed SSTable dictionary-block owner."
FTS_216_DISPOSITION_PR3368_OLD = "The Tantivy benchmark is not a Hatrie result."
FTS_216_DISPOSITION_PR3368_NEW = "The Tantivy benchmark is not a Hatrie result. PR #3368's block cache has no matched Hatrie path; CP4790's failed A/A is only adjacent result-memo evidence and does not measure block decoding."

ADOPTION_FTS016_CP4818 = "| lazy-automaton-stream | FTS-016 | excluded | CP4818 | Merged PR #3291's FST/lazy-value/zero-copy/decompressor methods and draft PR #3368's dictionary-block iteration/cache are internal SSTable-reader work; Hatrie delegates that layer to Pebble. Its sorted prefix sidecar is a separate owner. No direct Hatrie block-decoder caller or matched performance workload exists. |"
ADOPTION_FTS216_CP4818 = "| sql-regex-dictionary-result-memo | FTS-216 | held | CP4818 | PR #3368 extends Tantivy's per-term-ordinal JIT memo with block-eager evaluation and compact Bool pages, but has no comparable benchmark and no Hatrie segment/JIT owner. CP4790's direct regex-by-code parity passed; its unchanged-source A/A failed at 28.17% paired spread before candidate timing. Keep that schedule closed and the result-memo candidate held; do not treat the A/A failure as a block-cache measurement. |"

BENCHMARK_SECTION_CP4818 = """## CP4818 source screen: Tantivy PR #3368 dictionary blocks and term-ordinal memoization — 2026-12-29

Open draft [Tantivy PR #3368](https://github.com/quickwit-oss/tantivy/pull/3368)
changes 17 files (+2,887/-265). It adds dictionary block-location and iteration
methods to `tantivy-sstable`, decodes each touched term block sequentially, and
adds a bounded 16 MB raw-block cache with lazy UTF-8 validation. Its JIT
expression path switches to eager whole-block evaluation after more than 16
distinct input ordinals; Bool memo results use two-bit pages. The PR says query
results and on-disk format remain unchanged.

The PR description reports passing `tantivy-sstable` unit/doc tests, 83 core
JIT/doc-predicate tests, clippy, and rustfmt. Full workspace CI and live
high-cardinality string-output aggregation validation were still in progress
when fetched. It reports no comparative latency, allocation, or throughput
measurements, and no review threads or review comments were returned. The 16 MB
cache and eager threshold therefore have no published Hatrie-equivalent
resource/performance validation.

Hatrie keeps `DictionaryColumn` and `LowCardinalityStringColumn` values in
memory, as full strings or packed bytes with offsets. `hatCache` writes SSTables
through Pebble's writer and reads through public `DB.Get`/`NewIter`; it does not
own Pebble's compressed dictionary blocks or decompressor lifecycle. Deduplicate
the reader/block-cache portion under FTS-016. The per-term-ordinal JIT result
memo overlaps FTS-216; FTS-056's block-local writer and FTS-063's random-value
decode are adjacent but distinct. CP4790's test-only binary-regex-by-code
candidate passed exact parity, but unchanged-source controls failed at 28.17%
paired spread before candidate timing. That failure is not a measurement of
PR #3368's block cache. CH-051 and C216's adverse whole-column dictionary
results are also adjacent and not measurements of this source. No exact
Hatrie block-cache attempt or matched workload exists. Add no source ID or
implementation candidate; keep FTS-016 excluded and FTS-216 held."""

CP4818_CROSSWALK = """CP4818 screens open draft Tantivy PR #3368 under existing FTS-016/216, with
no new source ID. Its SSTable dictionary-block reader/cache is not owned by
Hatrie, which delegates that layer to Pebble. Its JIT term-ordinal memo is
adjacent to FTS-216, whose local direct-regex candidate still has a failed
unchanged-source control; that failure is not block-cache evidence. The PR has
no comparable performance result and full workspace/live validation remains
in progress. FTS-056/063 are neighboring but distinct string-storage methods."""

FTS_039_UPSTREAM_3228_OLD = """Current Tantivy main's `scorer_union` has no density estimator or eight-clause dispatch from the PR. PR #3224 closed after folding into open PR #3304, which adds adaptive buffering and direct posting-block bitset fill. #3304 reports zero mismatches and cross-architecture gains, but two review threads remain unresolved: near-sentinel nontermination and about 5x slower wide sparse unions; a resolved thread had reported about 10% slower dense two-clause traversal. These are upstream findings only."""
FTS_039_UPSTREAM_3228_NEW = """Current Tantivy main's `scorer_union` has no density estimator or eight-clause dispatch from the PR. PR #3224 closed after folding into open PR #3304, which adds adaptive buffering and direct posting-block bitset fill. #3304 reports zero mismatches and cross-architecture gains, but two review threads remain unresolved: near-sentinel nontermination and about 5x slower wide sparse unions; a resolved thread had reported about 10% slower dense two-clause traversal. Open, non-draft PR #3228 separately replaces `TermSetQuery` with `BooleanQuery::union` and uses a whole-segment bitset for wider sparse-to-moderate all-term unions during Count and unscored bulk collection. Its 5M-document Apple M4 Max fixture reports 53-term sparse Count improving from 250 to 92 microseconds while peak allocation rises from 276 to 544 KB; two/four-term cases are comparable, broader runs include slower cases, and x86/other segment sizes remain unvalidated. The PR adds about `max_doc / 8` bytes per active segment. Its latest upstream review summary still has correctness findings on preserving the sole-MustNot Count short-circuit and consuming only remaining BitSetDocSet documents. These are upstream findings only."""
CP4817_CROSSWALK = """CP4817 reconciles open Tantivy PR #3228 into existing FTS-039, with no new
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
"""
ADOPTION_DENSITY_UNION_CP4817 = """| density-aware-union | FTS-039 | held | CP4792 | PR #3224 closed and folded into open PR #3304, which adds adaptive buffering and posting-block bitset fill. Open PR #3228 separately uses whole-segment bitsets for wider sparse-to-moderate term unions in Count and unscored bulk collection; its upstream 53-term sparse Count improves 250 to 92 microseconds while peak allocation rises 276 to 544 KB, with broader slower cases and x86/segment validation pending. Its review summary still flags Count short-circuit and consumed-bitset correctness. These upstream results are not Hatrie evidence. Hatrie has no scorer or segment Count path; local unchanged-source controls failed before candidate timing. No non-test caller or matched local workload exists. |"""
BENCHMARK_SECTION_CP4817 = """## CP4817 source screen: Tantivy PR #3228 union and segment bitset — 2026-12-29

Open, non-draft [Tantivy PR #3228](https://github.com/quickwit-oss/tantivy/pull/3228)
removes the public TermSetQuery helper in favor of BooleanQuery union and
changes the unscored scorer path. For wider sparse-to-moderate all-term
unions, Count and bulk unscored collection materialize a whole-segment bitset;
other traversal retains buffered unions. Its 5M-document Apple M4 Max result
for a 53-term sparse Count is 250 to 92 microseconds. Peak allocation rises
from 276 to 544 KB; two/four-term unions remain comparable, while broader
benchmarks include slower cases. Tantivy notes the threshold needs x86 and
other-segment validation and the bitset costs about max_doc/8 bytes per active
segment. These are upstream results, not Hatrie measurements.

The latest upstream review summary still has two correctness findings: a
Count path should preserve the sole-MustNot short circuit, and bitset counting
should consume only remaining documents after seek/advance or a prior count.
No upstream result is accepted as parity or performance evidence for Hatrie.

Hatrie's related owner is FTS-039, TokenPostingsIndex.MatchAnyInto. It unions
in-memory Roaring postings and returns ordered unique row IDs; it has no
segment scorer, BooleanQuery, or specialized Count/bulk-collector path. FTS-147
and FTS-214 are neighboring dense-window and bitset-posting owners. The
existing FTS-039 test-only density candidate passed parity, but its registered
unchanged-source controls failed their stability gate before candidate timing.
Do not retry that schedule unchanged. No new source ID, Hatrie implementation,
candidate test, or timing was added for this overlapping source.
"""


def source_edits_cp4815(snapshot_at: str) -> list[Edit]:
    adoption_snapshot = f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,063 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 211/211, and supplementary FTS 231/231. It found zero unmapped
IDs, 1,342 source-to-mechanism edges, and 1,068 distinct mechanisms:
586 represented, 248 excluded, 234 held, zero unresolved, and zero
eligible. CP4815 adds FTS-231 for Lucene PR #17140's per-batch mapping from
dictionary ordinals to inverted-index term IDs. Hatrie has no matching
columnar inverted-index writer; `TokenPostingsIndex.Upsert` takes raw text,
and `MaterializedSource.BuildTextIndex` has no non-test in-repository caller.
The ledger-derived eligible count remains zero. See CP4815 in
`GOAL_PROGRESS.md`. A complete ID map does not convert an excluded or held
mechanism into an eligible optimization."""
    summary_old = "CP4814 adds FTS-230 for OpenSearch PR #24161's date-histogram bool-filter rewrite."
    summary_new = summary_old + " CP4815 adds FTS-231 for Lucene PR #17140's dictionary-ordinal term-ID reuse."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 230 patterns reconciled on 2026-12-29.", "Supplementary seed map with 231 patterns reconciled on 2026-12-29."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-230 |", FTS_231_PRODUCT_ROW_CP4815),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "| 231 |", "| 230 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", summary_new, old=summary_old),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "maps 231/231", "maps 230/230"),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 230 supplementary FTS IDs gives 1062 audited IDs.", "Adding 231 supplementary FTS IDs gives 1063 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-230)", "## FTS primary-catalog deduplication (FTS-001 through FTS-231)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-230 |", CROSSWALK_231_ROW_CP4815),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot, end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "append", "| dictionary-ordinal-inversion-term-id |", ADOPTION_DICTIONARY_TERM_IDS_CP4815),
        Edit("BENCHMARK.md", "append", "## CP4815 source screen:", BENCHMARK_SECTION_CP4815),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4815, PENDING_CP4815),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4814 source-inventory validation — 2026-12-29", CP4815_CLEANUP_PENDING),
    ]


def source_edits_cp4816(snapshot_at: str) -> list[Edit]:
    adoption_snapshot = f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,064 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 211/211, and supplementary FTS 232/232. It found zero unmapped
IDs, 1,343 source-to-mechanism edges, and 1,069 distinct mechanisms:
586 represented, 249 excluded, 234 held, zero unresolved, and zero
eligible. CP4816 adds FTS-232 for Tantivy PR #3190's reuse of already-loaded
doc IDs when filling a sparse regex-phrase bitset. Hatrie has no regex-phrase
query owner or caller; its exact-token phrase index uses pair bitmaps and
sequence verification. The ledger-derived eligible count remains zero. See
CP4816 in `GOAL_PROGRESS.md`. A complete ID map does not convert an excluded
or held mechanism into an eligible optimization."""
    summary_old = "CP4814 adds FTS-230 for OpenSearch PR #24161's date-histogram bool-filter rewrite. CP4815 adds FTS-231 for Lucene PR #17140's dictionary-ordinal term-ID reuse."
    summary_new = summary_old + " CP4816 screens Tantivy PR #3190's sparse regex-phrase postings reuse."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 231 patterns reconciled on 2026-12-29.", "Supplementary seed map with 232 patterns reconciled on 2026-12-29."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-231 |", FTS_232_PRODUCT_ROW_CP4816),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "| 232 |", "| 231 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", summary_new, old=summary_old),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "maps 232/232", "maps 231/231"),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 231 supplementary FTS IDs gives 1063 audited IDs.", "Adding 232 supplementary FTS IDs gives 1064 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-231)", "## FTS primary-catalog deduplication (FTS-001 through FTS-232)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-231 |", CROSSWALK_232_ROW_CP4816),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot, end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "append", "| sparse-regex-phrase-postings-reuse |", ADOPTION_SPARSE_REGEX_PHRASE_CP4816),
        Edit("BENCHMARK.md", "append", "## CP4816 source screen:", BENCHMARK_SECTION_CP4816),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4816, PENDING_CP4816),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4815 source-inventory validation — 2026-12-29", CP4816_CLEANUP_PENDING),
    ]


def source_edits_cp4817(snapshot_at: str) -> list[Edit]:
    del snapshot_at
    crosswalk_density_old = "Current main lacks this dispatch; open PR #3304 folds in #3224 and adds adaptive buffering and posting-block bitset fill."
    crosswalk_density_new = "Current main lacks this dispatch; open PR #3304 folds in #3224 and adds adaptive buffering and posting-block bitset fill. Open PR #3228 separately replaces TermSetQuery with Boolean union and uses whole-segment bitsets for wider sparse-to-moderate Count and unscored bulk collection; its M4 Max 53-term Count is 250 to 92 microseconds with peak allocation 276 to 544 KB, while broader runs include slower cases and x86/segment thresholds remain unvalidated. Its current upstream review summary still flags sole-MustNot Count short-circuit and consumed-bitset correctness."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "line-replace", "| FTS-039 |", FTS_039_UPSTREAM_3228_NEW, old=FTS_039_UPSTREAM_3228_OLD),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "CP4817 screens open Tantivy PR #3228 under existing FTS-039 without adding an ID.", old="CP4816 screens Tantivy PR #3190's sparse regex-phrase postings reuse."),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "overlaps FTS-039, FTS-147, and FTS-214; no new row or candidate is added.", CP4817_CROSSWALK),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| FTS-039 |", crosswalk_density_new, old=crosswalk_density_old),
        Edit("CATALOG_ADOPTION.md", "line-set", "| density-aware-union |", ADOPTION_DENSITY_UNION_CP4817),
        Edit("BENCHMARK.md", "append", "## CP4817 source screen:", BENCHMARK_SECTION_CP4817),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4817, PENDING_CP4817),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4816 source-inventory validation — 2026-12-29", CP4817_CLEANUP_PENDING),
    ]


def source_edits_cp4818(snapshot_at: str) -> list[Edit]:
    del snapshot_at
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "line-replace", "| FTS-016 |", FTS_016_PR3368_NEW, old=FTS_016_PR3368_OLD),
        Edit("FTS_PRODUCT_IDEAS.md", "line-replace", "| FTS-016 |", FTS_016_LOCAL_PR3368_NEW, old=FTS_016_LOCAL_PR3368_OLD),
        Edit("FTS_PRODUCT_IDEAS.md", "line-replace", "| FTS-016 |", "Keep the merged source methods screened out until Hatrie owns the relevant reader or a caller workload isolates a transferable layer; do not claim the upstream speedups locally. Keep PR #3368 parked under the same owner; do not claim its block-cache performance without a matched Hatrie reader.", old="Keep the merged source methods screened out until Hatrie owns the relevant reader or a caller workload isolates a transferable layer; do not claim the upstream speedups locally."),
        Edit("FTS_PRODUCT_IDEAS.md", "line-replace", "| FTS-216 |", FTS_216_PRODUCT_PR3368_NEW, old=FTS_216_PRODUCT_PR3368_OLD),
        Edit("FTS_PRODUCT_IDEAS.md", "line-replace", "| FTS-216 |", FTS_216_LOCAL_PR3368_NEW, old=FTS_216_LOCAL_PR3368_OLD),
        Edit("FTS_PRODUCT_IDEAS.md", "line-replace", "| FTS-216 |", FTS_216_DISPOSITION_PR3368_NEW, old=FTS_216_DISPOSITION_PR3368_OLD),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "CP4818 screens open draft Tantivy PR #3368 under existing FTS-016/216 without adding an ID.", old="CP4817 screens open Tantivy PR #3228 under existing FTS-039 without adding an ID."),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| FTS-016 |", "these are not Hatrie results. Open draft PR #3368 adds SSTable dictionary-block iteration and a bounded decoded-byte cache with lazy UTF-8 validation, without a comparative benchmark.", old="these are not Hatrie results."),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| FTS-016 |", "it does not own the block-index FST, value reader, decompressor, or term-block dictionary/cache internals.", old="it does not own the block-index FST, value reader, or decompressor internals."),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| FTS-016 |", "Keep the merged reader cluster and open draft #3368 screened under FTS-016; do not add a duplicate row or claim their upstream results as Hatrie evidence.", old="Keep the merged source cluster screened out; do not add a duplicate row or claim its speedups as Hatrie evidence."),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| FTS-216 |", "Tantivy PR #3225 memoizes one-text-input JIT expression results by term ordinal; open draft PR #3368 adds eager block evaluation after 16 distinct ordinals and compact Bool memo pages, with no comparative timing.", old="Tantivy PR #3225 memoizes one-text-input JIT expression results by term ordinal."),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| FTS-216 |", FTS_216_PR3368_NEW, old=FTS_216_PR3368_OLD),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| FTS-216 |", "CP4790's test-only direct binary REGEXP/NOT REGEXP-by-code candidate passed parity, but its unchanged-source A/A failed at 28.17% paired spread before candidate timing; this is adjacent evidence and not a test of PR #3368's SSTable-block cache.", old="no exact per-code result-cache attempt was found."),
        Edit("CATALOG_ADOPTION.md", "line-set", "| lazy-automaton-stream |", ADOPTION_FTS016_CP4818),
        Edit("CATALOG_ADOPTION.md", "line-set", "| sql-regex-dictionary-result-memo |", ADOPTION_FTS216_CP4818),
        Edit("BENCHMARK.md", "append", "## CP4818 source screen:", BENCHMARK_SECTION_CP4818),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4818, PENDING_CP4818),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4817 source-inventory validation — 2026-12-29", CP4818_CLEANUP_PENDING),
    ]


def source_edits_cp4819(snapshot_at: str) -> list[Edit]:
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 232 patterns reconciled on 2026-12-29.", "Supplementary seed map with 233 patterns reconciled on 2026-12-29."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-232 |", FTS_233_PRODUCT_ROW_CP4819),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "| 233 | Tantivy,", old="| 232 | Tantivy,"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "maps 233/233", old="maps 232/232"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "CP4818 screens open draft Tantivy PR #3368 under existing FTS-016/216 without adding an ID; CP4819 adds FTS-233 for PR #3378's bounds, already represented in Hatrie.", old="CP4818 screens open draft Tantivy PR #3368 under existing FTS-016/216 without adding an ID."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 232 supplementary FTS IDs gives 1064 audited IDs.", "Adding 233 supplementary FTS IDs gives 1065 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-232)", "## FTS primary-catalog deduplication (FTS-001 through FTS-233)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-232 |", CROSSWALK_233_ROW_CP4819),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4819(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| sparse-regex-phrase-postings-reuse |", ADOPTION_BOUNDED_BINARY_DECODE_CP4819),
        Edit("BENCHMARK.md", "append", "## CP4819 source screen:", BENCHMARK_SECTION_CP4819),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4819, PENDING_CP4819),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4818 source-inventory validation — 2026-12-29", CP4819_CLEANUP_PENDING),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4819", old="FTS_SOURCE_SCREEN ?= cp4818"),
    ]


def source_edits_cp4820(snapshot_at: str) -> list[Edit]:
    source_old = "PR [#3388](https://github.com/quickwit-oss/tantivy/pull/3388) changes multi-term Block-WAND union accumulation to clause order and seeks across disjoint ranges; it explicitly allows low score bits and top-K tie membership to change."
    source_new = source_old + " " + FTS_001_ISSUE_3389_SOURCE_CP4820
    local_old = "Its exact BM25 scorer sums terms in each row's stored-term order; the test-only WAND candidate uses row-ordered cursors for conservative pivot bounds, then delegates accepted scores to that exact scorer."
    local_new = local_old + " It computes one global average length; the candidate's term bound is independent of document and average length, so it has no segment-local maximum cache."
    disposition_old = "Keep #3390 and #3388 within existing FTS-001/004 owners; do not add an ID."
    disposition_new = "Keep #3390 and #3388 within existing FTS-001/004 owners, and issue #3389 within existing FTS-001; do not add an ID."
    crosswalk_summary_old = "CP4819 adds FTS-233 for PR #3378's bounds, already represented in Hatrie."
    crosswalk_summary_new = crosswalk_summary_old + " CP4820 screens Tantivy issue #3389 under existing FTS-001; no ID."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "line-replace", "| FTS-001 |", source_new, old=source_old),
        Edit("FTS_PRODUCT_IDEAS.md", "line-replace", "| FTS-001 |", local_new, old=local_old),
        Edit("FTS_PRODUCT_IDEAS.md", "line-replace", "| FTS-001 |", disposition_new, old=disposition_old),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", crosswalk_summary_new, old=crosswalk_summary_old),
        Edit("INSPIRATION_CROSSWALK.md", "line-set", "| FTS-001 |", CROSSWALK_001_ISSUE_3389_CP4820),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4820(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "line-set", "| block-max-pruning |", ADOPTION_BLOCK_MAX_CP4820),
        Edit("BENCHMARK.md", "append", "## CP4820 source screen:", BENCHMARK_SECTION_CP4820),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4820, PENDING_CP4820),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4819 source-inventory validation — 2026-12-29", CP4820_CLEANUP_PENDING),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4820", old="FTS_SOURCE_SCREEN ?= cp4819"),
    ]


def source_edits_cp4821(snapshot_at: str) -> list[Edit]:
    source_old = "[Lucene's `LRUQueryCache`](https://lucene.apache.org/core/9_12_2/core/org/apache/lucene/search/LRUQueryCache.html) exposes hit, miss, and eviction accounting."
    local_old = "no non-test constructor caller was found."
    disposition_old = "Deduplicate under Engine `CH-013` and Round 2 `C207`; the existing cache is not per-segment. Do not add another cache without an immutable segment owner and a measured repeated-query caller workload."
    crosswalk_summary_old = "CP4820 screens Tantivy issue #3389 under existing FTS-001; no ID."
    crosswalk_summary_new = crosswalk_summary_old + " CP4821 screens Lucene PR #17173 under existing FTS-030; no ID."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "line-replace", "| FTS-030 |", source_old + " " + LUCENE_17173_SOURCE_CP4821, old=source_old),
        Edit("FTS_PRODUCT_IDEAS.md", "line-replace", "| FTS-030 |", local_old + " Lucene #17173 adds a segment-size admission check and a per-query 20% partition-RAM cap, which has no matching Hatrie segment/partition owner.", old=local_old),
        Edit("FTS_PRODUCT_IDEAS.md", "line-replace", "| FTS-030 |", LUCENE_17173_DISPOSITION_CP4821, old=disposition_old),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", crosswalk_summary_new, old=crosswalk_summary_old),
        Edit("INSPIRATION_CROSSWALK.md", "line-set", "| FTS-030 |", CROSSWALK_030_CP4821),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4821(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "line-set", "| predicate-cache |", ADOPTION_PREDICATE_CACHE_CP4821),
        Edit("BENCHMARK.md", "append", "## CP4821 source screen:", BENCHMARK_SECTION_CP4821),
        Edit("BENCHMARK.md", "insert-after", "## CP4821 source screen:", "The same updated-PR scan returned Tantivy PR #3396, but CP4795 already records its full optional-index-block path under FTS-014. It was not counted again. The matching search for open Redpanda PRs updated since 2026-12-28 returned no results.\n"),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4821, PENDING_CP4821),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4820 source-inventory validation — 2026-12-29", CP4821_CLEANUP_PENDING),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "- The PR also makes two cache methods final", "- The concurrent updated-PR inventory found Tantivy #3396, already mapped by CP4795 under FTS-014, so it was not counted again. The same search for open Redpanda PRs updated since 2026-12-28 returned no results.\n"),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4821", old="FTS_SOURCE_SCREEN ?= cp4820"),
    ]


def source_edits_cp4823(snapshot_at: str) -> list[Edit]:
    crosswalk_old = "CP4821 screens Lucene PR #17173 under existing FTS-030; no ID. `verify-fts-catalog-crosswalk` maps 233/233"
    crosswalk_new = "CP4821 screens Lucene PR #17173 under existing FTS-030; no ID. CP4823 adds held FTS-234 for Tantivy issue #3375; `verify-fts-catalog-crosswalk` maps 234/234"
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 233 patterns reconciled on 2026-12-29.", "Supplementary seed map with 234 patterns reconciled on 2026-12-29."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-233 |", FTS_234_PRODUCT_ROW_CP4823),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "(supplementary) | 234 |", old="(supplementary) | 233 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", crosswalk_new, old=crosswalk_old),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 233 supplementary FTS IDs gives 1066 audited IDs.", "Adding 234 supplementary FTS IDs gives 1067 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-233)", "## FTS primary-catalog deduplication (FTS-001 through FTS-234)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-233 |", CROSSWALK_FTS_234_CP4823),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4823(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| bounded-binary-decode-preallocation |", ADOPTION_SEGMENT_CODEC_CP4823),
        Edit("BENCHMARK.md", "append", "## CP4823 source screen:", BENCHMARK_SECTION_CP4823),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4823, PENDING_CP4823),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4822 exact temporary cleanup helper — 2026-12-29", CP4823_CLEANUP_PENDING),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4823", old="FTS_SOURCE_SCREEN ?= cp4821"),
    ]


def source_edits_cp4824(snapshot_at: str) -> list[Edit]:
    crosswalk_old = "CP4823 adds held FTS-234 for Tantivy issue #3375; `verify-fts-catalog-crosswalk` maps 234/234 across the four core catalogs and Redpanda."
    crosswalk_new = "CP4823 adds held FTS-234 for Tantivy issue #3375; CP4824 refreshes existing FTS-221 with issue #3245 and two unresolved PR #3393 review findings, without adding an ID; `verify-fts-catalog-crosswalk` maps 234/234 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "line-set", "| FTS-221 |", FTS_221_PRODUCT_ROW_CP4824),
        Edit("INSPIRATION_CROSSWALK.md", "line-set", "| FTS-221 |", CROSSWALK_FTS_221_CP4824),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", crosswalk_new, old=crosswalk_old),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4824(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "line-set", "| empty-docstore-offset-suppression |", ADOPTION_EMPTY_DOCSTORE_CP4824),
        Edit("BENCHMARK.md", "append", "## CP4824 source evidence refresh:", BENCHMARK_SECTION_CP4824),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4824, PENDING_CP4824),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4823 source-inventory validation — 2026-12-29", CP4824_CLEANUP_PENDING),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4824", old="FTS_SOURCE_SCREEN ?= cp4823"),
    ]


def source_edits_cp4825(snapshot_at: str) -> list[Edit]:
    crosswalk_old = "CP4823 adds held FTS-234 for Tantivy issue #3375; CP4824 refreshes existing FTS-221 with issue #3245 and two unresolved PR #3393 review findings, without adding an ID; `verify-fts-catalog-crosswalk` maps 234/234 across the four core catalogs and Redpanda."
    crosswalk_new = "CP4823 adds held FTS-234 for Tantivy issue #3375; CP4824 refreshes existing FTS-221 with issue #3245 and two unresolved PR #3393 review findings, without adding an ID; CP4825 adds excluded FTS-235 for Tantivy PR #3215's scored/unscored sloppy-phrase correction; `verify-fts-catalog-crosswalk` maps 235/235 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 234 patterns reconciled on 2026-12-29.", "Supplementary seed map with 235 patterns reconciled on 2026-12-29."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-234 |", FTS_235_PRODUCT_ROW_CP4825),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "(supplementary) | 235 |", old="(supplementary) | 234 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", crosswalk_new, old=crosswalk_old),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 234 supplementary FTS IDs gives 1067 audited IDs.", "Adding 235 supplementary FTS IDs gives 1068 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-234)", "## FTS primary-catalog deduplication (FTS-001 through FTS-235)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-234 |", CROSSWALK_FTS_235_CP4825),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4825(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| empty-docstore-offset-suppression |", ADOPTION_SLOPPY_PHRASE_CP4825),
        Edit("BENCHMARK.md", "append", "## CP4825 source screen:", BENCHMARK_SECTION_CP4825),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4825, PENDING_CP4825),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4824 source-inventory validation — 2026-12-29", CP4825_CLEANUP_PENDING),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4825", old="FTS_SOURCE_SCREEN ?= cp4824"),
    ]


def source_edits_cp4827(snapshot_at: str) -> list[Edit]:
    crosswalk_old = "CP4823 adds held FTS-234 for Tantivy issue #3375; CP4824 refreshes existing FTS-221 with issue #3245 and two unresolved PR #3393 review findings, without adding an ID; CP4825 adds excluded FTS-235 for Tantivy PR #3215's scored/unscored sloppy-phrase correction; `verify-fts-catalog-crosswalk` maps 235/235 across the four core catalogs and Redpanda."
    crosswalk_new = "CP4823 adds held FTS-234 for Tantivy issue #3375; CP4824 refreshes existing FTS-221 with issue #3245 and two unresolved PR #3393 review findings, without adding an ID; CP4825 adds excluded FTS-235 for Tantivy PR #3215's scored/unscored sloppy-phrase correction; CP4827 adds represented FTS-236 for Tantivy PR #3383's reopened-writer opstamp high-water invariant; `verify-fts-catalog-crosswalk` maps 236/236 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 235 patterns reconciled on 2026-12-29.", "Supplementary seed map with 236 patterns reconciled on 2026-12-29."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-235 |", FTS_236_PRODUCT_ROW_CP4827),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "(supplementary) | 236 |", old="(supplementary) | 235 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", crosswalk_new, old=crosswalk_old),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 235 supplementary FTS IDs gives 1068 audited IDs.", "Adding 236 supplementary FTS IDs gives 1069 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-235)", "## FTS primary-catalog deduplication (FTS-001 through FTS-236)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-235 |", CROSSWALK_FTS_236_CP4827),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4827(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| scored-unscored-sloppy-phrase-parity |", ADOPTION_OPSTAMP_CP4827),
        Edit("BENCHMARK.md", "append", "## CP4827 source screen:", BENCHMARK_SECTION_CP4827),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4827, PENDING_CP4827),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4825 source-inventory validation — 2026-12-29", CP4827_CLEANUP_PENDING),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4827", old="FTS_SOURCE_SCREEN ?= cp4825"),
    ]


def source_edits_cp4828(snapshot_at: str) -> list[Edit]:
    crosswalk_old = "CP4823 adds held FTS-234 for Tantivy issue #3375; CP4824 refreshes existing FTS-221 with issue #3245 and two unresolved PR #3393 review findings, without adding an ID; CP4825 adds excluded FTS-235 for Tantivy PR #3215's scored/unscored sloppy-phrase correction; CP4827 adds represented FTS-236 for Tantivy PR #3383's reopened-writer opstamp high-water invariant; `verify-fts-catalog-crosswalk` maps 236/236 across the four core catalogs and Redpanda."
    crosswalk_new = "CP4823 adds held FTS-234 for Tantivy issue #3375; CP4824 refreshes existing FTS-221 with issue #3245 and two unresolved PR #3393 review findings, without adding an ID; CP4825 adds excluded FTS-235 for Tantivy PR #3215's scored/unscored sloppy-phrase correction; CP4827 adds represented FTS-236 for Tantivy PR #3383's reopened-writer opstamp high-water invariant; CP4828 adds excluded FTS-237 for Tantivy PR #3371's empty-array fast-field distinction; `verify-fts-catalog-crosswalk` maps 237/237 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 236 patterns reconciled on 2026-12-29.", "Supplementary seed map with 237 patterns reconciled on 2026-12-29."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-236 |", FTS_237_PRODUCT_ROW_CP4828),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "(supplementary) | 237 |", old="(supplementary) | 236 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", crosswalk_new, old=crosswalk_old),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 236 supplementary FTS IDs gives 1069 audited IDs.", "Adding 237 supplementary FTS IDs gives 1070 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-236)", "## FTS primary-catalog deduplication (FTS-001 through FTS-237)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-236 |", CROSSWALK_FTS_237_CP4828),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4828(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| monotonic-journal-sequence-after-reopen |", ADOPTION_EMPTY_ARRAY_FTS_CP4828),
        Edit("BENCHMARK.md", "append", "## CP4828 source screen:", BENCHMARK_SECTION_CP4828),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4828, PENDING_CP4828),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4827 source-inventory validation — 2026-12-29", CP4828_CLEANUP_PENDING),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4828", old="FTS_SOURCE_SCREEN ?= cp4827"),
    ]


def source_edits_cp4829(snapshot_at: str) -> list[Edit]:
    crosswalk_old = "CP4823 adds held FTS-234 for Tantivy issue #3375; CP4824 refreshes existing FTS-221 with issue #3245 and two unresolved PR #3393 review findings, without adding an ID; CP4825 adds excluded FTS-235 for Tantivy PR #3215's scored/unscored sloppy-phrase correction; CP4827 adds represented FTS-236 for Tantivy PR #3383's reopened-writer opstamp high-water invariant; CP4828 adds excluded FTS-237 for Tantivy PR #3371's empty-array fast-field distinction; `verify-fts-catalog-crosswalk` maps 237/237 across the four core catalogs and Redpanda."
    crosswalk_new = "CP4823 adds held FTS-234 for Tantivy issue #3375; CP4824 refreshes existing FTS-221 with issue #3245 and two unresolved PR #3393 review findings, without adding an ID; CP4825 adds excluded FTS-235 for Tantivy PR #3215's scored/unscored sloppy-phrase correction; CP4827 adds represented FTS-236 for Tantivy PR #3383's reopened-writer opstamp high-water invariant; CP4828 adds excluded FTS-237 for Tantivy PR #3371's empty-array fast-field distinction; CP4829 adds excluded FTS-238 for Tantivy PR #3367's orphan segment-delete recovery; `verify-fts-catalog-crosswalk` maps 238/238 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 237 patterns reconciled on 2026-12-29.", "Supplementary seed map with 238 patterns reconciled on 2026-12-29."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-237 |", FTS_238_PRODUCT_ROW_CP4829),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "(supplementary) | 238 |", old="(supplementary) | 237 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", crosswalk_new, old=crosswalk_old),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 237 supplementary FTS IDs gives 1070 audited IDs.", "Adding 238 supplementary FTS IDs gives 1071 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-237)", "## FTS primary-catalog deduplication (FTS-001 through FTS-238)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-237 |", CROSSWALK_FTS_238_CP4829),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4829(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| typed-fast-field-empty-array-distinction |", ADOPTION_ORPHAN_DELETE_FTS_CP4829),
        Edit("BENCHMARK.md", "append", "## CP4829 source screen:", BENCHMARK_SECTION_CP4829),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4829, PENDING_CP4829),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4828 source-inventory validation — 2026-12-29", CP4829_CLEANUP_PENDING),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4829", old="FTS_SOURCE_SCREEN ?= cp4828"),
    ]


OLD_CP4830 = """## CP4830 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
PENDING_CP4830 = """## CP4830 — Tantivy PR #3336 SIMD bit-unpacking screen

- [ ] Screened draft Tantivy PR #3336 under existing FTS-012; no new source ID is needed. The PR specializes byte-aligned widths and constant-width 1–56 unpacking and adds runtime AVX2 dispatch for `BitUnpacker::get_range`, but reports no comparative timing and retains an unresolved review question about AVX2 dispatch. Hatrie's `DecodeBitPackedUint64` decodes an entire validated numeric block and exposes no fast-field range reader or FTS column owner. Its adjacent RPD-205 decode work has its own pending stable-control schedule: indexed and advancing read variants were rejected before timing for 16/8-byte stack growth; fixed-shift parity passed, but timing remains gated on FTS-205 and host recovery. No #3336-specific Hatrie attempt or matched timing exists. Keep FTS-012 held; no Hatrie code or behavior changed. Catalog validation and publication are pending."""
FTS_012_PRODUCT_ROW_CP4830 = """| FTS-012 | Tantivy batches bit unpacking for fast-field column access. Draft PR [#3336](https://github.com/quickwit-oss/tantivy/pull/3336) specializes byte-aligned widths and constant-width 1–56 unpacking in `BitUnpacker::get_range`, with runtime AVX2 dispatch on x86_64; it reports tests but no comparative timings. | Hatrie's `DecodeBitPackedUint64` validates and decodes a whole numeric block; it has no ranged search fast-field reader or FTS column owner. Its closest code overlap is the separate RPD-205 compact uint64 codec, not an FTS fast field. | Keep held under this existing ID. Do not add a range-unpack path without a compatible Hatrie search column, caller, and measured decode bottleneck. No #3336-specific local attempt or matched performance result exists. |"""
CROSSWALK_FTS_012_CP4830 = """| FTS-012 | `CH-U15` writes packed decimal predicate results to caller-owned bitmap words; `CH-U22` is columnar ingestion, not an FTS decoder. | `CH-048` has packed numeric and dictionary predicate kernels; `MZ-026` consumes dictionary codes for grouping. Neither owns FTS fast-field range decoding. | `TR-19a` dispatches existing column layouts; `CH-51` encodes low-cardinality strings. Neither is an FTS bit-unpack path. | `T217` proposes columnar storage and `C216` chooses dictionary layouts; neither supplies an FTS range decoder. | `RPD-205` owns Hatrie's whole-block bit-packed uint64 decode, not a search fast-field range reader. | Draft Tantivy PR #3336 specializes `BitUnpacker::get_range` for aligned and constant bit widths and adds runtime AVX2 dispatch. It has no comparative timing and an unresolved review question about dispatch. Hatrie's `DecodeBitPackedUint64` validates then materializes a full `[]uint64`; no Hatrie FTS fast-field/range caller exists. RPD-205's existing decode schedule is adjacent and still gated; earlier indexed/advancing variants were rejected before timing for stack-frame growth. No exact PR #3336 local attempt or matched timing exists. | Keep held under existing FTS-012; require a matching search-column range caller and measured decode cost. Do not count the unrelated full-block codec or decimal result masks as an FTS owner. |"""
ADOPTION_PACKED_FIELD_CP4830 = """| packed-field-unpacking | FTS-012 | held | CP3239 | CP4830: Tantivy #3336 has no comparative timings and optimizes fast-field range access. Hatrie's RPD-205 codec decodes whole numeric blocks and has a separate pending timing gate; no matching FTS range owner or caller exists. |"""
BENCHMARK_SECTION_CP4830 = """## CP4830 source screen: Tantivy PR #3336 SIMD bit unpacking — 2026-12-29

Open draft [Tantivy PR #3336](https://github.com/quickwit-oss/tantivy/pull/3336)
reworks `BitUnpacker::get_range`. Its description adds byte-aligned unpackers
for widths 8, 16, 32, and 64; const-generic unpacking for widths 1–56; shared
unaligned-head/tail handling; and runtime AVX2 dispatch on x86_64. It also
adds tests spanning widths, alignments, lengths, and exact buffer tails. The
PR page shows one commit and an unresolved reviewer question about placing
AVX2 targeting in `target_feature` versus the runtime check. The PR is still
draft and supplies no comparative performance figures. These are upstream
source facts, not Hatrie measurements.

Hatrie's `hat/hatCodec/bitpacked_numeric.go` validates the header, count,
width, exact payload length, and padding, then materializes the entire
`[]uint64` block. `DecodeCompactUint64` delegates to that full-block decoder
for its bit-packed representation. There is no `get_range` equivalent,
segment-backed search fast field, or non-test FTS range caller. The closest
local code overlap is the separate Redpanda RPD-205 numeric codec. FTS-218
covers Tantivy's block-recorded fast-field format and range access; it is a
different storage/open path and also has no Hatrie persistent search-column
owner.

RPD-205 already has direct-word and fixed-shift decode work. CP4473's indexed
layout and CP4474's advancing layout were rejected before timing for 16 B and
8 B of frame growth. CP4476 and CP4677 retained fixed-shift parity, but the
paired timing schedule remains gated on FTS-205 and host recovery; do not
retry its unchanged controls here. No Hatrie implementation, parity run, or
matched candidate timing specific to PR #3336 exists. No upstream or local
performance result supports adopting this range-unpack method now.

Keep the mechanism under existing FTS-012 and add no FTS ID. Leave FTS-012
held: the Hatrie full-block codec is not a search fast-field range owner, and
RPD-205's pending decode measurement is a separate workload. No Hatrie
production code or behavior changed.
"""
CP4830_CLEANUP_PENDING = """## CP4830 source-inventory validation — 2026-12-29

- Baseline `make -s test-fts-source-catalog-update` passed before the new CP4830 assertion. The expected-red test then failed because `source_edits_cp4830` was not implemented. Immediate `make -s optimization-tmp-current-status` returned total 0; a targeted check found no `hatrie-fts-source-*` directories.
- The first post-edit `verify-catalog-adoption` attempt rejected two checkpoint IDs in one row. Keep CP3239 as the single checkpoint value and place CP4830 in the evidence cell; rerun the adoption audit after correction.
- Git preflight was clean on `master` and synchronized with `origin/master` at `6df29642391c01e1c9f03222216f11abceba5436` (zero ahead/behind). No staged, modified, or nonignored untracked paths exist. A fresh ignored-path inventory shows 28 paths: 17 local branch-review/recovery helper scripts, eight recovery-artifact files, one ignored local Makefile, and generated Svelte `dist/` plus `node_modules/`. The earlier 27-path note was one short; all 28 are ignored and preserved, with no deletion or broad staging.
- Tantivy PR #3336 remains a draft and has no comparative timings. Hatrie's bit-packed codec reads whole numeric blocks, while RPD-205 owns separate full-block decode work with parity established but a pending timing gate. Keep the source under FTS-012 and do not start another candidate timing run.
- Catalog gates passed; publication is pending."""
OLD_CP4831 = """## CP4831 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
PENDING_CP4831 = """## CP4831 — Tantivy PR #3397 overlapping range-bucket screen

- [ ] Screened open, non-draft Tantivy PR #3397 and added excluded FTS-239 for overlapping range-bucket aggregation. The PR uses prefix-max upper bounds to skip expired ranges, keeps one binary search for disjoint ranges, and counts each document once in each matching bucket, including child aggregations. Its reported 1,364 passing library tests (8 ignored) and 18 range tests establish upstream correctness coverage; it supplies no comparative timing. Hatrie has no matching arbitrary-range aggregation owner or non-test caller: `TypedTable.Histogram` creates equal-width snapshots and `BucketTimeSeries` creates contiguous fixed-duration buckets. FTS-054 interval summaries, FTS-069 collection batching, FTS-230 date-histogram rewriting, and FTS-015 multi-valued search ranges are adjacent but distinct. The previous histogram-guided SQL planner failed its selective-range and BETWEEN-control gates and was rolled back; that is a different closed method, not a retry. No FTS-239-specific local attempt or candidate timing exists. Adding the upstream request semantics would change behavior, so no Hatrie code changed. Catalog validation and publication are pending."""
FTS_239_PRODUCT_ROW_CP4831 = """| FTS-239 | Open, non-draft Tantivy PR [#3397](https://github.com/quickwit-oss/tantivy/pull/3397), updated 2026-12-29 12:21 UTC, allows requested range buckets to overlap. A document contributes once to every matching bucket, and each child aggregation sees it once per bucket. Disjoint ranges keep one binary search; overlapping ranges use prefix maxima of upper bounds to skip expired ranges, and gap filling tracks the furthest covered end. The author reports 1,364 passing `tantivy` library tests (8 ignored), 18 range tests without default features, clippy, and rustfmt; no comparative performance result is reported. | Hatrie has no arbitrary-range FTS aggregation owner or non-test caller. `TypedTable.Histogram` builds equal-width snapshot bins over numeric columns; `BucketTimeSeries` builds contiguous fixed-duration buckets. Neither accepts overlapping ranges or runs as a query collector. FTS-054's aggregate interval skipping, FTS-069's collection batching, FTS-230's date-histogram rewrite, and FTS-015's multi-valued search ranges are separate paths. | Exclude because supporting overlapping request buckets would add observable aggregation semantics and no matching Hatrie owner exists. No upstream comparative timing or FTS-239-specific local attempt/candidate timing exists. Hatrie's older histogram-guided SQL planner was rejected for selective-range and `BETWEEN`-control regressions; it is a distinct planner method and must not be retried unchanged. |"""
CROSSWALK_FTS_239_CP4831 = """| FTS-239 | No exact Product Idea Gaps row for overlapping user-specified range aggregation buckets. | `CH-048` prunes disjoint numeric predicate segments but does not assign rows into overlapping aggregation buckets; `MZ-026` is flat dictionary `GROUP BY`. | No exact Backlog row for per-document overlapping range-bucket collection. | `C210` exposes an equal-width `TypedTable.Histogram` snapshot and `C236` reports pruning decisions; neither is a query aggregation collector. | None: no Redpanda range-bucket aggregation collector or matching interval ownership. | Open, non-draft Tantivy PR #3397 uses prefix maxima of range ends to skip expired ranges while assigning each document once to each matching bucket, including child aggregations. Hatrie's `TypedTable.Histogram` creates equal-width numeric snapshots and has no non-test caller; `BucketTimeSeries` emits contiguous fixed-duration buckets. FTS-054, FTS-069, FTS-230, and FTS-015 are adjacent but distinct. Tantivy reports correctness tests but no comparative timing. The old Hatrie histogram-guided SQL planner failed its selective-range and `BETWEEN`-control gates; that planner is not this collector and remains rolled back. No exact local attempt or candidate timing exists. | Exclude: this requires adding overlapping range-aggregation behavior, with no compatible Hatrie owner or source-backed speedup. Keep the old planner failure closed; do not retry it as this mechanism. |"""
ADOPTION_OVERLAPPING_RANGE_BUCKETS_CP4831 = """| overlapping-range-bucket-aggregation | FTS-239 | excluded | CP4831 | Tantivy #3397 introduces overlapping range-bucket semantics and prefix-max skipping but reports no comparative timing. Hatrie has only equal-width histogram snapshots and contiguous time buckets, with no matching collector or caller; adding this API would change behavior. The older histogram-guided SQL planner is a separate rejected method. |"""
BENCHMARK_SECTION_CP4831 = """## CP4831 source screen: Tantivy PR #3397 overlapping range buckets — 2026-12-29

Open, non-draft [Tantivy PR #3397](https://github.com/quickwit-oss/tantivy/pull/3397)
allows requested range-aggregation buckets to overlap. The collector counts a
document once in every matching bucket, including child aggregations. It keeps
one binary search for disjoint ranges; for overlaps it builds prefix maxima of
upper bounds to skip expired ranges and fills gaps from the furthest covered
end. The PR was updated at 2026-12-29 12:21 UTC and reports 1,364 passing
library tests (8 ignored), 18 range tests without default features, clippy,
and rustfmt. It provides no comparative timing. These results describe
Tantivy, not Hatrie.

Hatrie has no arbitrary-range FTS aggregation collector or non-test caller.
`TypedTable.Histogram` scans an int64 or float64 column into equal-width
snapshot bins; `BucketTimeSeries` emits contiguous fixed-duration buckets.
Neither assigns query documents to overlapping user-specified ranges. FTS-054
interval summaries, FTS-069 bulk collection, FTS-230 date-histogram rewriting,
and FTS-015 multi-valued range search are adjacent but distinct.

The older `SQL-RANGE-HISTOGRAM-PLAN-001` Hatrie attempt used histogram
estimates to select a broad numeric query plan. Its broad case improved 59.3%,
but selective latency regressed 17.0%, bytes 15.5%, allocations 5.6%, and the
unaffected `BETWEEN` control exceeded its 3% drift gate at +3.50%; the planner
was rolled back. That is query-plan selection, not overlapping bucket
collection. Keep it closed and do not reuse its candidate or controls here.

No exact FTS-239 Hatrie attempt or candidate timing exists. Exclude direct
transfer because it would add observable request semantics without a matching
owner or a measured speedup. No Hatrie code or behavior changed.
"""
CP4831_CLEANUP_PENDING = """## CP4831 source-inventory validation — 2026-12-29

- Baseline `make -s test-fts-source-catalog-update` passed. After adding the CP4831 test-first assertions, the expected-red run failed because `source_edits_cp4831` was not implemented. The immediate `optimization-tmp-current-status` audit returned total 0, and no `/tmp/hatrie-fts-source-*` directory remained.
- The first post-implementation updater self-test failed because the benchmark assertion searched for `overlapping buckets`, while the heading says `overlapping range buckets`; no catalog documents had been applied. The assertion was corrected to match the complete phrase, and the passing rerun is recorded below.
- Tantivy PR #3397 is open and non-draft, updated 2026-12-29 12:21 UTC. It adds overlapping range-bucket request semantics and a prefix-max scan; its body reports correctness tests but no comparative timings.
- Hatrie has equal-width `TypedTable.Histogram` snapshots and contiguous `BucketTimeSeries` buckets, with no matching non-test aggregation caller. FTS-054, FTS-069, FTS-230, and FTS-015 remain distinct. The histogram-guided SQL planner's selective/control failure is documented and rolled back; do not retry that method.
- Catalog validation and publication are pending. Existing ignored local helpers, recovery evidence, and generated Svelte paths remain preserved under their verified ignore rules. No tracked or nonignored untracked paths were present at preflight."""


OLD_CP4833 = """## CP4833 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
PENDING_CP4833 = """## CP4833 — Lucene PR #16843 Binary Fuse filter screen

- [ ] Screened open, non-draft Lucene PR #16843 and added excluded FTS-240 for Binary Fuse term-membership filtering. The PR reports about 2.5x faster absent lookup than Bloom on its JDK 27 Apple Silicon microbenchmark, but about 1.8x slower construction; its build arms hash differently, so the build comparison is not apples-to-apples. Hatrie has no immutable segment term dictionary or postings-format writer. `TokenPostingsIndex` is mutable and resolves terms through an in-memory map; existing Bloom and n-gram filters own different paths. No exact FTS-240 attempt or matched local timing exists. The prior fused-FNV Bloom A/A was unstable in five of six cells before candidate timing; it is a distinct closed schedule and must not be retried unchanged or used as Binary Fuse evidence. No Hatrie behavior changed. Catalog validation and publication are pending."""
FTS_240_PRODUCT_ROW_CP4833 = """| FTS-240 | Open, non-draft Lucene PR [#16843](https://github.com/apache/lucene/pull/16843), updated 2026-12-29 10:54 UTC, adds Binary Fuse 8/16 filters to a new postings format so absent terms can fail before term-dictionary lookup on immutable segments. It reports about 2.5x faster absent lookup than Bloom at 1K and 1M terms, but about 1.8x slower construction; the build arms use different hashing implementations, so those construction figures are not apples-to-apples. These are Lucene results, not Hatrie measurements. | Hatrie has no immutable term dictionary, persisted postings segments, or postings-format writer. `TokenPostingsIndex` supports Upsert/Delete and resolves token strings through an in-memory `termIDs` map before accessing Roaring postings. `TokenBloomFilter`, SQL JSON path skips, spill/runtime Bloom filters, and persistent-store filters have different owners and update/query paths. | Exclude direct transfer because a static Fuse filter cannot follow the current mutable term/posting lifecycle without rebuilding, and an extra membership check before Hatrie's map lookup has no matched workload. The PR introduces a new postings format and reports transient construction memory around 33 bytes per unique term. No exact FTS-240 Hatrie attempt or matched timing exists. CP2940's fused-FNV Bloom unchanged-source control failed stability in five of six cells before candidate timing; it tested a different hash-pair method and is not Binary Fuse evidence. Do not retry that closed schedule unchanged. |"""
CROSSWALK_FTS_240_CP4833 = """| FTS-240 | No exact Product row for a static term-membership filter ahead of an immutable segment dictionary. | CH-25 owns a mutable token-to-Roaring-postings index, not a persisted term dictionary or postings-format writer. | No exact Backlog row for a static Fuse filter in an immutable FTS term dictionary. | No exact Round 2 row for a static Fuse filter in a postings format. | No Redpanda immutable FTS segment term-dictionary owner. | Open Lucene PR #16843 adds Binary Fuse 8/16 membership filters to a new postings format. The PR reports about 2.5x faster absent lookups and about 1.8x slower construction on its microbenchmark; its build arms use different hashing code, so construction is not a matched comparison. Hatrie's `TokenPostingsIndex` supports Upsert/Delete and checks an in-memory `termIDs` map; current token Bloom, SQL JSON path, spill/runtime, and persistent-store filters are different owners. No exact Hatrie attempt or comparable timing exists. CP2940's fused-FNV Bloom A/A failed its stability gate in five of six cells before candidate timing; it is a distinct hash-combination experiment, not Binary Fuse evidence. | Exclude: no immutable segment dictionary owner or matched workload exists, and adding a new postings format would expand Hatrie's API/storage surface. Keep the CP2940 schedule closed and do not infer local performance from Lucene. |"""
ADOPTION_BINARY_FUSE_CP4833 = """| binary-fuse-term-membership-filter | FTS-240 | excluded | CP4833 | Lucene #16843 places a static Binary Fuse filter ahead of absent term-dictionary lookups in an immutable postings format. Hatrie has no matching segment writer: `TokenPostingsIndex` supports mutations and uses an in-memory term map; existing Bloom filters own different paths. The upstream build comparison hashes differently and no local matched timing exists. CP2940's unstable fused-FNV control is a distinct method; do not retry it unchanged. |"""
BENCHMARK_SECTION_CP4833 = """## CP4833 source screen: Lucene PR #16843 Binary Fuse membership filters — 2026-12-29

Open, non-draft [Lucene PR #16843](https://github.com/apache/lucene/pull/16843),
updated at 2026-12-29 10:54 UTC, adds Binary Fuse 8/16 membership filters and
a new postings format. For immutable Lucene segments, the filter can reject
an absent term before touching the term dictionary. The PR reports about
2.5x faster absent lookup than a Bloom filter at 1,000 and 1,000,000 terms.
Construction is reported about 1.8x slower, but the benchmark's build path
uses allocating `StringHelper` hashing while the production format uses an
allocation-free `FuseHash`; the construction numbers are therefore not an
apples-to-apples comparison. Filter memory is about 1.1 or 2.2 bytes per key,
while construction temporarily buffers about 33 bytes per unique term. These
are Lucene PR results, not Hatrie measurements.

Hatrie has no immutable FTS segment term dictionary or postings-format writer.
`hat/hatDataStructure/ch025_token_postings_index.go` stores term IDs in an
in-memory map and supports row `Upsert` and `Delete`; a static Fuse filter would
need rebuilds to track that lifecycle, and Hatrie's absent-term check is already
a map lookup. `TokenBloomFilter` is a separately mutable token sidecar, while
SQL JSON path, spill/runtime, and persistent-store Bloom filters serve other
owners. No matching FTS-240 workload or non-test call supports an extra static
membership check.

No exact FTS-240 Hatrie attempt or matched candidate timing exists. CP2940's
fused-FNV Bloom experiment is a distinct method: its unchanged-source A/A
failed the 5% stability gate in five of six cells before candidate timing.
Keep that schedule closed and do not reuse its numbers for Binary Fuse.
Exclude direct transfer because the immutable segment writer is absent and
adding a postings format would expand Hatrie's API/storage surface. No Hatrie
code or behavior changed.
"""
CP4833_CLEANUP_PENDING = """## CP4833 source-inventory validation — 2026-12-29

- Baseline source updater, FTS map/self-test, adoption, crosswalk, inspiration, and benchmark Markdown gates passed before edits. The test-first CP4833 updater assertion failed as expected because `source_edits_cp4833` was not defined; immediate owned-temp audit returned total 0 and no `/tmp/hatrie-fts-source-*` directory remained. The first dry-run plan stopped before writes because its crosswalk count anchor used 1,072 where the file says 1,073. The second stopped before writes because an incomplete adoption summary duplicated the ledger-row insertion anchor. Both preview defects were corrected before apply. After apply, the owned-temp status remained zero; a broad `/tmp` traversal raced with an unrelated disappearing scratch directory, and a targeted repeat with `-ignore_readdir_race` found no `hatrie-fts-source-*` directories.
- Lucene PR #16843 is open and non-draft, last updated 2026-12-29 10:54 UTC. Its JDK 27 Apple Silicon benchmark reports about 2.5x faster absent lookup and about 1.8x slower construction, with a hashing mismatch between build arms. Hatrie lacks an immutable segment term dictionary; the mutable `TokenPostingsIndex` map is not a matching owner. CP2940's five-of-six unstable fused-FNV A/A cells are recorded as a distinct no-retry boundary.
- After apply, updater self-test, source-update verification, FTS map (240 rows), FTS crosswalk (240 rows), global adoption (1,074 IDs, 1,353 edges, 1,079 mechanisms; zero unresolved or eligible), inspiration crosswalk (652 primary IDs), and benchmark Markdown verification passed. Each immediate owned-temp audit returned total 0. Publication is pending. Existing ignored local helpers, recovery evidence, and generated Svelte paths remain preserved. No tracked or nonignored untracked paths were present at preflight."""


OLD_CP4834 = """## CP4834 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
PENDING_CP4834 = """## CP4834 — Lucene PR #17127 facet partition reduction screen

- [ ] Screened open, non-draft Lucene PR #17127 and added excluded FTS-241 for one-pass facet partition reduction. The source reports large 5-partition reductions in time and allocation, with neutral two-partition no-score results; these are Lucene results. Hatrie has no FacetsCollector, segment-local MatchingDocs document sets, or facet score-array owner. Its SQL group aggregation already merges worker-local aggregate states by group key in one pass; that is a different representation and operation. FTS-069 concerns per-row bulk collector dispatch. Its CH-042 resource and instability closures are distinct and remain closed; no exact FTS-241 attempt or matched Hatrie timing exists. No Hatrie behavior changed. Catalog validation and publication are pending."""
FTS_241_PRODUCT_ROW_CP4834 = """| FTS-241 | Open, non-draft Lucene PR [#17127](https://github.com/apache/lucene/pull/17127), updated 2026-12-29 09:12 UTC, groups `FacetsCollector.MatchingDocs` partitions by `LeafReaderContext` and builds one document-ID set and merged score array per leaf instead of rebuilding them pairwise. Its 4-segment, 1M-document, all-match benchmark reports for five partitions per segment: without scores, 89.4 µs/2.0 MB to 47.9 µs/502.5 kB; with scores, 3,505 µs/48.6 MB to 1,144 µs/16.7 MB. At two partitions, unscored time stays 21.9 µs while allocation rises 501.5 to 502.3 kB; scored time is 1,447 to 626 µs with 16.7 MB in both arms. These are Lucene measurements, not Hatrie results. | Hatrie has no Lucene-style facet collector, segment-local `MatchingDocs`, per-leaf document-ID sets, or collected score arrays. `executeSQLColumnarVectorGroupAggregateBatch` and `executeSQLColumnarDictionaryGroupStates` merge worker-local aggregate states by group key; `MergeSQLPartialAggregateState` is a separate public utility with no production caller. These merge aggregate summaries, not repeated document-set builders. | Exclude direct transfer because the repeated per-leaf document-set/score-array builder that the PR removes is absent. FTS-069 covers per-row bulk collection and virtual dispatch, a different stage. No exact FTS-241 Hatrie attempt or matched timing exists. FTS-069's CH-042 resource mismatch (CP3491) and unstable per-query controls (CP3513) remain closed and must not be retried as evidence for this method. No Hatrie code or behavior changed. |"""
CROSSWALK_FTS_241_CP4834 = """| FTS-241 | No exact Product row for reducing Lucene facet partitions by segment. | No exact Engine row for merging per-leaf facet document sets and score arrays; current SQL group-state reduction is a different representation. | No exact Backlog row for Lucene-style facet collector reduction. | No exact Round 2 row for segment-local FacetsCollector reduction. | No Redpanda facet collector or segment-local document-set owner. | Open Lucene PR #17127 groups `MatchingDocs` partitions by `LeafReaderContext` and builds one document-ID set/score array per leaf. Its 5-partition benchmark reports unscored reduction 89.4 µs/2.0 MB to 47.9 µs/502.5 kB and scored reduction 3,505 µs/48.6 MB to 1,144 µs/16.7 MB; its 2-partition unscored time is unchanged and allocation is slightly higher. Hatrie's `executeSQLColumnarVectorGroupAggregateBatch` and `executeSQLColumnarDictionaryGroupStates` merge worker-local aggregate values by key, not facet document sets. `MergeSQLPartialAggregateState` has no production caller. FTS-069 is per-row bulk collection and uses distinct closed CH-042 controls. No exact local attempt or matched timing exists. | Exclude: Hatrie has no matching facet collector or repeated per-leaf document-set builder, and the Lucene benchmark does not measure Hatrie's aggregate-state merge. |"""
ADOPTION_FACET_PARTITION_REDUCTION_CP4834 = """| facets-partition-reduction | FTS-241 | excluded | CP4834 | Lucene #17127 reduces repeated per-leaf facet document-set and score-array construction. Hatrie has no FacetsCollector or segment-local MatchingDocs; its SQL group aggregation merges worker-local aggregate states by key. FTS-069 per-row collection is different; its CH-042 closures are not evidence for this method. No matched local timing exists. |"""
BENCHMARK_SECTION_CP4834 = """## CP4834 source screen: Lucene PR #17127 facet partition reduction — 2026-12-29

Open, non-draft [Lucene PR #17127](https://github.com/apache/lucene/pull/17127),
updated at 2026-12-29 09:12 UTC, changes
`FacetsCollectorManager.reduceMatchingDocs` to collect partitions by
`LeafReaderContext` and merge once per leaf. The old path repeatedly rebuilt a
document-ID set and copied score arrays as each same-leaf partition was
merged. The PR adds a randomized partition-parity test; the fetched PR body
does not state a test-run result.

Its benchmark uses four 1M-document segments with all documents matching.
At five partitions per segment, unscored reduction fell from 89.4 µs and
2.0 MB allocated to 47.9 µs and 502.5 kB. With scores, it fell from 3,505 µs
and 48.6 MB to 1,144 µs and 16.7 MB. At two partitions, unscored time stayed
21.9 µs while allocation increased from 501.5 to 502.3 kB; scored time fell
from 1,447 to 626 µs with 16.7 MB in both arms. One-partition cases also
improved slightly. These are Lucene results, not Hatrie measurements.

Hatrie has no `FacetsCollector`, segment-local `MatchingDocs`, per-leaf
document-ID set, or facet score-array owner. Its
`executeSQLColumnarVectorGroupAggregateBatch` and
`executeSQLColumnarDictionaryGroupStates` merge worker-local SQL aggregate
states by group key in a single pass. `MergeSQLPartialAggregateState` is a
separate public utility with no production caller. Those paths combine
aggregate summaries rather than repeatedly rebuilding one document set from
pairwise inputs, so there is no matched Hatrie workload for this change.

FTS-069 covers per-row bulk collection to reduce virtual dispatch. The
FTS-069 CH-042 resource mismatch and unstable per-query A/A closures (CP3491
and CP3513) are different methods and remain no-retry boundaries. No exact
FTS-241 attempt or matched Hatrie timing exists. Exclude direct transfer;
no Hatrie code or behavior changed.
"""
CP4834_CLEANUP_PENDING = """## CP4834 source-inventory validation — 2026-12-29

- Baseline FTS updater, source-map, crosswalk, adoption, inspiration, and benchmark Markdown checks passed before edits. The test-first updater assertion failed as expected because `source_edits_cp4834` was not defined; the immediate owned-temp audit returned total 0 and no `hatrie-fts-source-*` directories remained.
- Open, non-draft Lucene PR #17127 groups facet `MatchingDocs` by segment and merges document-ID sets/scores once. It reports five-partition time/allocation reductions but no Hatrie measurement; two-partition unscored time is unchanged and allocation is slightly higher.
- Hatrie's SQL worker group-aggregation code merges aggregate summaries by key, not per-leaf facet document sets. FTS-069 is a different per-row collection stage. Its resource mismatch and unstable A/A closures remain closed; no exact FTS-241 attempt or local timing exists.
- Catalog validation and publication are pending. No Hatrie code or behavior changed. Preserve existing ignored local helpers, recovery evidence, and generated Svelte output."""

OLD_CP4835 = """## CP4835 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
PENDING_CP4835 = """## CP4835 — Lucene PR #17150 excluded-run scoring screen

- [ ] Screened open, non-draft Lucene PR #17150 and added excluded FTS-242 for skipping long runs rejected by a MUST_NOT clause. Its Lucene benchmark improves the 65,536-document run case but is slightly slower at interval 128; dense results stay within 1%. Hatrie's ranked token postings form a union of positive-term rows and expose no negative-clause or segment-window scorer. FTS-001 score-bound pruning and FTS-004 positive DocId ranges are adjacent but distinct; their closed WAND controls remain closed. No exact FTS-242 attempt or matched Hatrie timing exists. No Hatrie code or behavior changed. Catalog validation and publication are pending."""
FTS_242_PRODUCT_ROW_CP4835 = """| FTS-242 | Open, non-draft Lucene PR [#17150](https://github.com/apache/lucene/pull/17150), updated 2026-12-25 00:23 UTC, skips long excluded runs in `ReqExclBulkScorer`: when the current prohibited doc starts a run at least one 4,096-doc scoring window long, it advances to `docIDRunEnd()` (including a two-phase iterator's run end). Short runs remain window-scored. Lucene reports 2M docs/3 terms, `runs` interval 65,536 throughput 12,590 ± 788 to 31,972 ± 1,187 ops/s; interval 128 is 9,231 ± 591 to 9,121 ± 512 ops/s. Dense runs on 10M docs stay within 1% for 3, 7, and 11 terms. These are Lucene results, not Hatrie measurements. | Hatrie's `TokenPostingsIndex.MatchRankedInto` unions postings for positive query terms and ranks those candidates. It has no MUST_NOT clause, segment-window `BulkScorer`, or `docIDRunEnd` exclusion owner. `RoaringBitmap` traversal is positive candidate collection, not a rejected-run scorer. | Exclude direct transfer because it would require a negative-query/scorer path absent from Hatrie and would expand query behavior. FTS-001's top-K score-bound pruning and FTS-004's positive DocId-range seeking are adjacent but different; FTS-005 bitmap seeking and FTS-069 aggregation collection are also distinct. No exact FTS-242 attempt or matched local timing exists. Existing FTS-001/005 WAND A/A closures remain closed and must not be retried unchanged. No Hatrie code or behavior changed. |"""
CROSSWALK_FTS_242_CP4835 = """| FTS-242 | No exact Product row for skipping long runs excluded by a Boolean MUST_NOT scorer. | No exact Engine row for `ReqExclBulkScorer` run-end skipping. | No exact Backlog row for score-window skipping across long prohibited DocId runs. | No exact Round 2 row for two-phase prohibited-run scoring. | No Redpanda required/excluded document scorer or segment-window owner. | Open Lucene PR #17150 skips a prohibited run when `docIDRunEnd()` covers at least one 4,096-doc score window, including two-phase runs. Lucene reports 12,590 ± 788 to 31,972 ± 1,187 ops/s at 65,536-doc intervals, 9,231 ± 591 to 9,121 ± 512 at interval 128, and dense cases within 1%. Hatrie's `MatchRankedInto` unions positive-term postings and has no negative-clause scoring path. FTS-001 score-bound pruning and FTS-004 positive range seeking are adjacent but distinct. No exact attempt or local timing exists. | Exclude: there is no Hatrie `MUST_NOT` scorer or matched long-run workload, and adopting it would add query behavior. |"""
ADOPTION_EXCLUDED_RUN_SKIP_CP4835 = """| long-excluded-run-score-skip | FTS-242 | excluded | CP4835 | Lucene #17150 jumps over long `MUST_NOT` runs before scoring required docs and retains window scoring for short runs. Hatrie's `MatchRankedInto` only unions positive-term postings; it has no negative-clause or segment-window scorer. FTS-001/004/005 are adjacent but distinct; the closed WAND A/A schedules remain closed. No matched local timing exists. |"""
BENCHMARK_SECTION_CP4835 = """## CP4835 source screen: Lucene PR #17150 excluded-run scoring — 2026-12-29

Open, non-draft [Lucene PR #17150](https://github.com/apache/lucene/pull/17150),
updated 2026-12-25 00:23 UTC and carrying a stale label when checked, changes
`ReqExclBulkScorer` so an exclusion iterator can skip a run that covers at
least one 4,096-document score window. It gets the run end from
`DocIdSetIterator.docIDRunEnd()` or the two-phase iterator's run end. Short
excluded runs keep the existing window path because testing them one by one
can be slower. The PR adds long-run, short-run, random-run, and two-phase
coverage; fetched metadata has no review submissions or inline threads and
the PR description does not report a passing test run.

In the upstream JMH comparison on 2M docs and 3 terms, the `runs` distribution
at 65,536-doc intervals rises from 12,590 ± 788 to 31,972 ± 1,187 ops/s. At
interval 128 it moves from 9,231 ± 591 to 9,121 ± 512 ops/s. Dense results
stay within 1% for 3, 7, and 11 terms on 10M docs. These are Lucene results;
there is no Hatrie measurement.

Hatrie's `TokenPostingsIndex.MatchRankedInto` builds candidates by unioning
postings for positive query terms and then computes exact BM25-like scores.
It exposes no negative query clause, required/excluded scorer, segment-window
bulk-scoring path, or `docIDRunEnd` equivalent. Roaring traversal collects
positive candidates. FTS-001 top-K score-bound pruning, FTS-004 positive
DocId-range seeking, FTS-005 bitmap seeking, and FTS-069 SQL aggregation
collection are adjacent but distinct paths. No FTS-242-specific Hatrie attempt
or matched timing exists. Existing FTS-001/005 WAND A/A closures remain closed;
do not retry those schedules unchanged. Exclude direct transfer because it
would add unsupported negative-query behavior. No Hatrie code changed.
"""
CP4835_CLEANUP_PENDING = """## CP4835 source-inventory validation — 2026-12-29

- Baseline updater, FTS map/self-test, FTS crosswalk, inspiration audit, catalog adoption, global catalog, and benchmark Markdown checks passed before edits. The test-first CP4835 updater assertion failed as expected while `source_edits_cp4835` was undefined; its immediate owned-temp audit returned total 0 and no `hatrie-fts-source-*` paths.
- The first dry run failed before catalog writes with `ValueError: unknown source screen 'cp4835'` because `planned_files` lacked the new dispatch. Added the explicit CP4835 dispatch, reran the dry-run plan, and reviewed all planned paths. The failed plan produced no source-document changes.
- Open, non-draft Lucene PR #17150 is labeled stale and was updated 2026-12-25 00:23 UTC. It skips a `MUST_NOT` run only when its end covers a 4,096-doc scoring window; short runs stay on the existing path. Its 2M-doc, 3-term `runs` benchmark improves at interval 65,536 and is slightly slower at interval 128; dense cases stay within 1%. The PR adds parity and two-phase run tests but reports no test execution result.
- Hatrie's `TokenPostingsIndex.MatchRankedInto` unions positive-term postings and has no negative clause or segment-window scorer. FTS-001 top-K bounds, FTS-004 positive ranges, FTS-005 bitmap seeking, and FTS-069 SQL collection are adjacent but distinct. No exact FTS-242 attempt or matched Hatrie timing exists; closed WAND A/A schedules remain no-retry boundaries.
- Catalog validation and publication are pending. No Hatrie code or behavior changed. Preserve the existing ignored local helpers, recovery evidence, and generated Svelte output."""

OLD_CP4836 = """## CP4836 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
PENDING_CP4836 = """## CP4836 — Lucene PR #17210 adaptive vector exact-scan screen

- [ ] Screened open, non-draft Lucene PR #17210 and added excluded FTS-243 for sampling match density before switching unfiltered vector-similarity queries from HNSW graph search to exact segment scans. The Lucene benchmark is substantially faster at 20–50% match rates and slightly slower at the most selective case; its recall improves at dense thresholds. Hatrie's `VectorIndex.Search` already scores every admitted vector exactly and has no ANN graph or threshold-query path. FTS-184 covers exact filtered-vector scoring; FTS-185/186 preserve exhaustive admission and complete ordered results. No exact FTS-243 attempt or matched local timing exists. No Hatrie code or behavior changed. Catalog validation and publication are pending."""
FTS_243_PRODUCT_ROW_CP4836 = """| FTS-243 | Open, non-draft Lucene PR [#17210](https://github.com/apache/lucene/pull/17210), updated 2026-12-29 13:26 UTC, samples 128 evenly spaced vectors per segment for unfiltered similarity queries. If at least 5% meet the threshold it switches from approximate HNSW graph search to an exact scan; otherwise it keeps graph search. The 200K-vector, 128-dimension, one-segment synthetic benchmark reports 0.024 to 0.028 ms at 0.01% match (recall 0.78 to 0.78), 0.141 to 0.135 ms at 0.1% (0.76 to 0.76), 2.31 to 2.33 ms at 1% (0.86 to 0.86), 10.7 to 9.68 ms at 5% (0.94 to 0.96), 32.0 to 7.69 ms at 20% (0.98 to 1.00), and 58.5 to 8.42 ms at 50% (0.99 to 1.00). Sampling adds about 4 µs per segment. These are Lucene synthetic results, not Hatrie measurements. | Hatrie's `VectorIndex.Search` already computes cosine scores for every filter-admitted entry, sorts all exact matches, and truncates afterward. It has no HNSW graph or similarity-threshold query. `SearchSQLVectorHybrid` applies SQL admission before exact vector ranking. | Exclude direct transfer because the scan fallback already is Hatrie's only vector path; sampling adds overhead without an approximate graph to bypass. Adding approximate search or threshold behavior would change the current exact contract. FTS-184 exact filtered-vector scoring and FTS-185/186 exhaustive admission and full ordered-result semantics are adjacent but distinct. No exact FTS-243 attempt or matched Hatrie timing exists. No Hatrie code or behavior changed. |"""
CROSSWALK_FTS_243_CP4836 = """| FTS-243 | No exact Product row for switching a dense unfiltered vector threshold query from HNSW to a segment scan. | No matching Engine adaptive ANN/scan query owner. | No matching Backlog mechanism for sampling vector match density. | No exact Round 2 row for ANN-to-exact scanning by estimated vector match fraction. | No Redpanda vector-similarity query owner. | Open Lucene PR #17210 samples 128 vectors per segment and switches unfiltered threshold queries to exact scanning at an estimated 5% match fraction. On its synthetic 200K-vector benchmark, latency changes 32.0 to 7.69 ms at 20% matches and 58.5 to 8.42 ms at 50%; at 0.01% it changes 0.024 to 0.028 ms. Recall rises at dense thresholds. Hatrie's `VectorIndex.Search` already exhaustively scores all admitted entries and exposes no ANN graph or threshold query. FTS-184 exact filtered-vector scoring and FTS-185/186 result-completeness constraints are adjacent, not this strategy. | Exclude: Hatrie already uses the exact scan and has no graph path for the sample to bypass; changing to approximate retrieval or adding a threshold query changes behavior. |"""
ADOPTION_EXCLUDED_ADAPTIVE_VECTOR_SCAN_CP4836 = """| adaptive-vector-threshold-exact-scan | FTS-243 | excluded | CP4836 | Lucene #17210 samples match density, then switches dense unfiltered HNSW similarity queries to exact scanning. Hatrie's `VectorIndex.Search` already scores every filter-admitted entry exactly and has no ANN graph or threshold query. FTS-184's filtered exact ranking and FTS-185/186 completeness rules are adjacent. No matched local timing exists. |"""
BENCHMARK_SECTION_CP4836 = """## CP4836 source screen: Lucene PR #17210 adaptive vector exact scan — 2026-12-29

Open, non-draft [Lucene PR #17210](https://github.com/apache/lucene/pull/17210),
updated 2026-12-29 13:26 UTC, changes Lucene's `FloatVectorSimilarityQuery`.
It samples 128 evenly spaced vectors per segment for unfiltered similarity
queries. If the estimated threshold match fraction
is at least 5%, it scans the segment exactly instead of searching the HNSW
graph. The PR says its similarity-query tests passed 100 iterations and the
full core suite passed; fetched metadata has no submitted review or inline
review threads.

The included synthetic benchmark uses 200K vectors, 128 dimensions, Euclidean
similarity, one segment, and clustered Gaussian data. At 0.01% matches,
latency goes from 0.024 to 0.028 ms with recall unchanged at 0.78. At 0.1%,
0.141 to 0.135 ms and recall 0.76; at 1%, 2.31 to 2.33 ms and recall 0.86;
at 5%, 10.7 to 9.68 ms and recall 0.94 to 0.96; at 20%, 32.0 to 7.69 ms and
recall 0.98 to 1.00; at 50%, 58.5 to 8.42 ms and recall 0.99 to 1.00. The PR
reports about 4 µs sampling overhead per segment and notes its 128/5% choices
come from one synthetic dataset. These are Lucene results, not Hatrie
measurements.

Hatrie's `VectorIndex.Search` already scores every filter-admitted entry with
cosine similarity, sorts the exact result set, and truncates afterward.
`SearchSQLVectorHybrid` filters SQL rows before exact vector ranking. Hatrie
has no HNSW graph or similarity-threshold query to switch away from. FTS-184
covers exact filtered-vector scoring; FTS-185/186 guard exhaustive admission
and complete ordered results. The prior bounded-result sorter candidate is
held under its recursive-stack/API gate and is not this graph-to-scan method.
No exact FTS-243 attempt or matched local timing exists. Exclude direct
transfer: the exact scan is already the only local vector path, and importing
approximate or threshold behavior would change the contract. No Hatrie code
or behavior changed.
"""
CP4836_CLEANUP_PENDING = """## CP4836 source-inventory validation — 2026-12-29

- Baseline FTS source-updater self-test passed before edits, and its immediate owned-temp audit returned total 0. A test-first CP4836 assertion then failed as expected with `NameError: source_edits_cp4836 not defined`; its immediate audit again found no owned test paths.
- The first post-implementation self-test failed because its expected adoption key did not match the chosen `adaptive-vector-threshold-exact-scan` row key. Corrected the assertion; the failure occurred before catalog writes and its immediate temp audit was empty.
- A second self-test failed because its benchmark assertion expected `FloatVectorSimilarityQuery`, which the evidence section had not named. Added the exact upstream query type to the section; no catalog writes occurred and the immediate temp audit was empty.
- Open, non-draft Lucene PR #17210 was updated 2026-12-29 13:26 UTC. It samples 128 evenly spaced vectors and switches unfiltered similarity queries to an exact scan at an estimated 5% match fraction. The synthetic 200K-vector benchmark improves 32.0 to 7.69 ms at 20% matches and 58.5 to 8.42 ms at 50%; at 0.01% it regresses 0.024 to 0.028 ms. Recall improves at dense thresholds. The PR body reports 100 similarity-test iterations and a passing core suite; no review submissions or inline threads were found.
- Hatrie's `VectorIndex.Search` already scores all filter-admitted vectors exactly; no HNSW graph or threshold query exists. FTS-184 covers exact filtered scoring, and FTS-185/186 guard exhaustive admission and complete ordering. The prior bounded-result sorter candidate has a different owner and remains held under its recursive-stack/API gate. No exact FTS-243 attempt or matched local timing exists. No Hatrie code or contract changed.
- Catalog validation and publication are pending. Preserve the existing 27 ignored local helpers, recovery evidence, and generated Svelte paths; no nonignored untracked paths were present at preflight."""


def adoption_snapshot_cp4834(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,075 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 213/213, and supplementary FTS 241/241. It found zero unmapped
IDs, 1,354 source-to-mechanism edges, and 1,080 distinct mechanisms:
588 represented, 257 excluded, 235 held, zero unresolved, and zero
eligible. CP4834 adds excluded FTS-241 for Lucene PR #17127's one-pass facet
partition reduction. Hatrie has no Lucene-style facet collector or
segment-local document-set/score-array owner; current SQL worker aggregation
merges aggregate summaries by key. FTS-069's per-row bulk collection is a
different method. Its CH-042 control closures remain closed. No FTS-241
Hatrie attempt or matched timing exists. The ledger-derived eligible count
remains zero. See CP4834 in `GOAL_PROGRESS.md`. A complete ID map does not
make this source mechanism behavior-preserving or eligible."""


def adoption_snapshot_cp4835(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,076 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 213/213, and supplementary FTS 242/242. It found zero unmapped
IDs, 1,355 source-to-mechanism edges, and 1,081 distinct mechanisms:
588 represented, 258 excluded, 235 held, zero unresolved, and zero
eligible. CP4835 adds excluded FTS-242 for Lucene PR #17150's long
`MUST_NOT`-run scoring skip. Hatrie's ranked token-postings path unions
positive terms and has no negative-clause or segment-window scorer. FTS-001
score-bound pruning, FTS-004 positive range seeking, and FTS-005 bitmap
seeking are adjacent but distinct; their closed WAND A/A schedules remain
closed. No exact FTS-242 Hatrie attempt or matched timing exists. The
ledger-derived eligible count remains zero. See CP4835 in `GOAL_PROGRESS.md`.
A complete ID map does not make this source mechanism behavior-preserving or
eligible."""


def adoption_snapshot_cp4836(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,077 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 213/213, and supplementary FTS 243/243. It found zero unmapped
IDs, 1,356 source-to-mechanism edges, and 1,082 distinct mechanisms:
588 represented, 259 excluded, 235 held, zero unresolved, and zero
eligible. CP4836 adds excluded FTS-243 for Lucene PR #17210's adaptive exact
scan for dense vector-similarity thresholds. Hatrie's `VectorIndex.Search`
already scores all admitted vectors exactly and has no ANN graph or threshold
query. FTS-184's exact filtered-vector scoring and FTS-185/186 result
completeness constraints are adjacent but distinct. The ledger-derived
eligible count remains zero. See CP4836 in `GOAL_PROGRESS.md`. A complete ID
map does not make this source mechanism behavior-preserving or eligible."""


def adoption_snapshot_cp4837(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,077 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 213/213, and supplementary FTS 243/243. It found zero unmapped
IDs, 1,356 source-to-mechanism edges, and 1,082 distinct mechanisms:
588 represented, 259 excluded, 235 held, zero unresolved, and zero
eligible. CP4837 refreshes represented FTS-184 with Lucene PR #16811's
selective exhaustive-KNN bulk-scorer evidence; it adds no source ID or
mechanism. Hatrie's SQL hybrid path passes a membership predicate to an exact
full-map vector scan, not a candidate iterator. The Lucene path would require
an expanded vector API to lead scoring from selective SQL candidates. The
global eligible count remains zero. See CP4837 in `GOAL_PROGRESS.md`. A
complete ID map does not make this source method transferable under the
no-contract-change requirement."""


def adoption_snapshot_cp4838(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,078 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 213/213, and supplementary FTS 244/244. It found zero unmapped
IDs, 1,357 source-to-mechanism edges, and 1,083 distinct mechanisms:
588 represented, 259 excluded, 236 held, zero unresolved, and zero
eligible. CP4838 adds held FTS-244 for draft Tantivy PR #3402's borrowed
column-block value result. Hatrie has per-row `ColumnarBatch.Value` and an
optional decompressed-block cache, but no stateful fetch-then-get accessor.
The source benchmark shows a 0.9% aggregate geometric-mean improvement
against #3394 with mixed per-group results; it is not a Hatrie measurement.
Keep the candidate held pending a named hot caller, exact parity, and stable
matched local controls. The global eligible count remains zero. See CP4838
in `GOAL_PROGRESS.md`."""


def adoption_snapshot_cp4839(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,078 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 213/213, and supplementary FTS 244/244. It found zero unmapped
IDs, 1,357 source-to-mechanism edges, and 1,083 distinct mechanisms:
588 represented, 259 excluded, 236 held, zero unresolved, and zero
eligible. CP4839 refreshes excluded FTS-057 with Tantivy PR #3401's DenseUuid
generated document-ID evidence; it adds no source ID or mechanism. The PR
introduces a generated 128-bit field and new query, sort, document-store,
and merge behavior. Hatrie has no generated segment ID or generic U128
fast-field owner; ranked FTS keeps score-descending, row-ID-ascending ties.
FTS-223 and FTS-224 cover separate U128 codec and column dependencies. The
global eligible count remains zero. See CP4839 in `GOAL_PROGRESS.md`."""


def adoption_snapshot_cp4840(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,079 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 213/213, and supplementary FTS 245/245. It found zero unmapped
IDs, 1,358 source-to-mechanism edges, and 1,084 distinct mechanisms:
588 represented, 260 excluded, 236 held, zero unresolved, and zero
eligible. CP4840 adds excluded FTS-245 for draft Tantivy PR #3400's direct
UniqueId fast-field TermQuery/TermSetQuery lookup. The PR reports full
Tantivy library tests passing but no comparative performance measurements.
Hatrie supports UUID values as SQL strings, but has no generated unique-ID
field or dedicated fast-field term lookup. FTS-057's generated ID records
and FTS-223/224's codec/type dependencies are adjacent, distinct mechanisms.
The global eligible count remains zero. See CP4840 in `GOAL_PROGRESS.md`."""


def adoption_snapshot_cp4841(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,080 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 213/213, and supplementary FTS 246/246. It found zero unmapped
IDs, 1,359 source-to-mechanism edges, and 1,085 distinct mechanisms:
588 represented, 261 excluded, 236 held, zero unresolved, and zero
eligible. CP4841 adds excluded FTS-246 for Tantivy PR #3303's full-range
short-circuit and chunked fast-field range-ID scan. Hatrie stores numeric
columns as fixed-width 64-bit values and has segment min/max pruning, but no
compressed fast-field range-to-ID reader. FTS-012 and RPD-205 cover adjacent
low-level packed decoding, not this high-level range selection. The global
eligible count remains zero. See CP4841 in `GOAL_PROGRESS.md`."""


def adoption_snapshot_cp4846(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,081 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 213/213, and supplementary FTS 247/247. It found zero unmapped
IDs, 1,360 source-to-mechanism edges, and 1,086 distinct mechanisms:
588 represented, 262 excluded, 236 held, zero unresolved, and zero
eligible. CP4846 adds excluded FTS-247 for OpenSearch PR #23768's sizing of
nested term-result structures by each parent bucket's observed term count.
The OpenSearch reproduction reports identical response hashes and 4,800 MB
of outside-TLAB allocation events before versus none after for 1,000 parents
and 50,000 returned terms. Hatrie's columnar SQL group paths create state only
when a matched key first appears and have no nested per-parent terms collector
or global-ordinal result array. MZ-026's code-keyed group benchmark is related
context, not a matched measurement. The global eligible count remains zero.
See CP4846 in `GOAL_PROGRESS.md`."""


def adoption_snapshot_cp4847(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,082 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 213/213, and supplementary FTS 248/248. It found zero unmapped
IDs, 1,361 source-to-mechanism edges, and 1,087 distinct mechanisms:
588 represented, 262 excluded, 237 held, zero unresolved, and zero
eligible. CP4847 adds held FTS-248 for Tantivy PR #3403's AVX-512
`filter_vec_in_place` backend. Tantivy reports 17.5–19.7% faster end-to-end
filtering and 2.06–2.43x isolated filtering versus AVX2 on a Ryzen 9 7950X3D;
these are upstream measurements. Hatrie's closest owner is C015's AVX2
`MatchInt64SIMD`, which writes an int64 equality/inequality selection mask,
not compacted IDs from an inclusive u32 range. The current Ryzen 9 5950X host
does not expose AVX-512 and no non-test in-repository caller exists. The
candidate remains held for exact parity and matched timing on capable hardware;
global eligible count remains zero. See CP4847 in `GOAL_PROGRESS.md`."""


def adoption_snapshot_cp4848(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,083 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 213/213, and supplementary FTS 249/249. It found zero unmapped
IDs, 1,362 source-to-mechanism edges, and 1,088 distinct mechanisms:
588 represented, 263 excluded, 237 held, zero unresolved, and zero
eligible. CP4848 adds excluded FTS-249 for OpenSearch PR #24147's sharing
of an existing counted parent search permit with nested rewrite searches.
The upstream change fixes same-scope self-throttling but alters admission
behavior and reports no comparative performance result. Hatrie's C231
`AdmissionController` is an opt-in library path with no nested rewrite/task
parent caller; SQL memory reservations are a separate query-level path. No
local nested rewrite/search parent owner exists. The global eligible count
remains zero. See CP4848 in
`GOAL_PROGRESS.md`."""


def adoption_snapshot_cp4833(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,074 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 213/213, and supplementary FTS 240/240. It found zero unmapped
IDs, 1,353 source-to-mechanism edges, and 1,079 distinct mechanisms:
588 represented, 256 excluded, 235 held, zero unresolved, and zero
eligible. CP4833 adds excluded FTS-240 for Lucene PR #16843's Binary Fuse
membership prefilter. Hatrie has no immutable segment term dictionary or
postings-format writer; the mutable token postings map and existing Bloom
filters own different paths. The upstream absent-lookup result is not matched
to a Hatrie workload, and its construction comparison uses different hashing
implementations. CP2940's fused-FNV control is a separate unstable schedule
and remains closed. The ledger-derived eligible count remains zero. See CP4833
in `GOAL_PROGRESS.md`. A complete ID map does not make this source mechanism
behavior-preserving or eligible."""


def adoption_snapshot_cp4831(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,072 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 212/212, and supplementary FTS 239/239. It found zero unmapped
IDs, 1,351 source-to-mechanism edges, and 1,077 distinct mechanisms:
588 represented, 254 excluded, 235 held, zero unresolved, and zero
eligible. CP4831 adds excluded FTS-239 for Tantivy PR #3397's overlapping
range-bucket collection. Hatrie has no matching aggregation collector:
`TypedTable.Histogram` creates equal-width snapshots and `BucketTimeSeries`
creates contiguous fixed-duration buckets. The source adds observable request
semantics and has no comparative performance result. The earlier
histogram-guided SQL planner is a different method, failed its selective and
control gates, and remains rolled back. The ledger-derived eligible count
remains zero. See CP4831 in `GOAL_PROGRESS.md`. A complete ID map does not
make a source mechanism behavior-preserving or eligible."""


def source_edits_cp4830(snapshot_at: str) -> list[Edit]:
    crosswalk_old = "CP4829 adds excluded FTS-238 for Tantivy PR #3367's orphan segment-delete recovery; `verify-fts-catalog-crosswalk` maps 238/238 across the four core catalogs and Redpanda."
    crosswalk_new = "CP4829 adds excluded FTS-238 for Tantivy PR #3367's orphan segment-delete recovery; CP4830 refreshes existing FTS-012 with draft Tantivy PR #3336 range-unpacking evidence without adding an ID; `verify-fts-catalog-crosswalk` maps 238/238 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "line-set", "| FTS-012 |", FTS_012_PRODUCT_ROW_CP4830),
        Edit("INSPIRATION_CROSSWALK.md", "line-set", "| FTS-012 |", CROSSWALK_FTS_012_CP4830),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", crosswalk_new, old=crosswalk_old),
        Edit("CATALOG_ADOPTION.md", "line-set", "| packed-field-unpacking |", ADOPTION_PACKED_FIELD_CP4830),
        Edit("BENCHMARK.md", "append", "## CP4830 source screen:", BENCHMARK_SECTION_CP4830),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4830, PENDING_CP4830),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4829 source-inventory validation — 2026-12-29", CP4830_CLEANUP_PENDING),
        Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4830 source-inventory validation — 2026-12-29", CP4830_CLEANUP_PENDING, end_marker="## CP4829 source-inventory validation — 2026-12-29"),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4830", old="FTS_SOURCE_SCREEN ?= cp4829"),
    ]


def source_edits_cp4831(snapshot_at: str) -> list[Edit]:
    crosswalk_old = "CP4823 adds held FTS-234 for Tantivy issue #3375; CP4824 refreshes existing FTS-221 with issue #3245 and two unresolved PR #3393 review findings, without adding an ID; CP4825 adds excluded FTS-235 for Tantivy PR #3215's scored/unscored sloppy-phrase correction; CP4827 adds represented FTS-236 for Tantivy PR #3383's reopened-writer opstamp high-water invariant; CP4828 adds excluded FTS-237 for Tantivy PR #3371's empty-array fast-field distinction; CP4829 adds excluded FTS-238 for Tantivy PR #3367's orphan segment-delete recovery; CP4830 refreshes existing FTS-012 with draft Tantivy PR #3336 range-unpacking evidence without adding an ID; `verify-fts-catalog-crosswalk` maps 238/238 across the four core catalogs and Redpanda."
    crosswalk_new = "CP4823 adds held FTS-234 for Tantivy issue #3375; CP4824 refreshes existing FTS-221 with issue #3245 and two unresolved PR #3393 review findings, without adding an ID; CP4825 adds excluded FTS-235 for Tantivy PR #3215's scored/unscored sloppy-phrase correction; CP4827 adds represented FTS-236 for Tantivy PR #3383's reopened-writer opstamp high-water invariant; CP4828 adds excluded FTS-237 for Tantivy PR #3371's empty-array fast-field distinction; CP4829 adds excluded FTS-238 for Tantivy PR #3367's orphan segment-delete recovery; CP4830 refreshes existing FTS-012 with draft Tantivy PR #3336 range-unpacking evidence without adding an ID; CP4831 adds excluded FTS-239 for Tantivy PR #3397's overlapping range-bucket request semantics; `verify-fts-catalog-crosswalk` maps 239/239 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 238 patterns reconciled on 2026-12-29.", "Supplementary seed map with 239 patterns reconciled on 2026-12-29."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-238 |", FTS_239_PRODUCT_ROW_CP4831),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "(supplementary) | 239 |", old="(supplementary) | 238 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", crosswalk_new, old=crosswalk_old),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 238 supplementary FTS IDs gives 1071 audited IDs.", "Adding 239 supplementary FTS IDs gives 1072 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-238)", "## FTS primary-catalog deduplication (FTS-001 through FTS-239)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-238 |", CROSSWALK_FTS_239_CP4831),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4831(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| orphan-segment-delete-file-recovery |", ADOPTION_OVERLAPPING_RANGE_BUCKETS_CP4831),
        Edit("BENCHMARK.md", "append", "## CP4831 source screen:", BENCHMARK_SECTION_CP4831),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4831, PENDING_CP4831),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4830 source-inventory validation — 2026-12-29", CP4831_CLEANUP_PENDING),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4831", old="FTS_SOURCE_SCREEN ?= cp4830"),
    ]


def source_edits_cp4833(snapshot_at: str) -> list[Edit]:
    crosswalk_old = "CP4823 adds held FTS-234 for Tantivy issue #3375; CP4824 refreshes existing FTS-221 with issue #3245 and two unresolved PR #3393 review findings, without adding an ID; CP4825 adds excluded FTS-235 for Tantivy PR #3215's scored/unscored sloppy-phrase correction; CP4827 adds represented FTS-236 for Tantivy PR #3383's reopened-writer opstamp high-water invariant; CP4828 adds excluded FTS-237 for Tantivy PR #3371's empty-array fast-field distinction; CP4829 adds excluded FTS-238 for Tantivy PR #3367's orphan segment-delete recovery; CP4830 refreshes existing FTS-012 with draft Tantivy PR #3336 range-unpacking evidence without adding an ID; CP4831 adds excluded FTS-239 for Tantivy PR #3397's overlapping range-bucket request semantics; `verify-fts-catalog-crosswalk` maps 239/239 across the four core catalogs and Redpanda."
    crosswalk_new = "CP4823 adds held FTS-234 for Tantivy issue #3375; CP4824 refreshes existing FTS-221 with issue #3245 and two unresolved PR #3393 review findings, without adding an ID; CP4825 adds excluded FTS-235 for Tantivy PR #3215's scored/unscored sloppy-phrase correction; CP4827 adds represented FTS-236 for Tantivy PR #3383's reopened-writer opstamp high-water invariant; CP4828 adds excluded FTS-237 for Tantivy PR #3371's empty-array fast-field distinction; CP4829 adds excluded FTS-238 for Tantivy PR #3367's orphan segment-delete recovery; CP4830 refreshes existing FTS-012 with draft Tantivy PR #3336 range-unpacking evidence without adding an ID; CP4831 adds excluded FTS-239 for Tantivy PR #3397's overlapping range-bucket request semantics; CP4833 adds excluded FTS-240 for Lucene PR #16843's Binary Fuse membership prefilter; `verify-fts-catalog-crosswalk` maps 240/240 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 239 patterns reconciled on 2026-12-29.", "Supplementary seed map with 240 patterns reconciled on 2026-12-29."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-239 |", FTS_240_PRODUCT_ROW_CP4833),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "(supplementary) | 240 |", old="(supplementary) | 239 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", crosswalk_new, old=crosswalk_old),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 239 supplementary FTS IDs gives 1073 audited IDs.", "Adding 240 supplementary FTS IDs gives 1074 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-239)", "## FTS primary-catalog deduplication (FTS-001 through FTS-240)"),
        Edit("INSPIRATION_CROSSWALK.md", "line-set", "| FTS-240 |", CROSSWALK_FTS_240_CP4833),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4833(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| overlapping-range-bucket-aggregation |", ADOPTION_BINARY_FUSE_CP4833),
        Edit("BENCHMARK.md", "append", "## CP4833 source screen:", BENCHMARK_SECTION_CP4833),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4833, PENDING_CP4833),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4832 source-inventory validation — 2026-12-29", CP4833_CLEANUP_PENDING),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4833", old="FTS_SOURCE_SCREEN ?= cp4831"),
    ]


def source_edits_cp4834(snapshot_at: str) -> list[Edit]:
    crosswalk_old = "CP4823 adds held FTS-234 for Tantivy issue #3375; CP4824 refreshes existing FTS-221 with issue #3245 and two unresolved PR #3393 review findings, without adding an ID; CP4825 adds excluded FTS-235 for Tantivy PR #3215's scored/unscored sloppy-phrase correction; CP4827 adds represented FTS-236 for Tantivy PR #3383's reopened-writer opstamp high-water invariant; CP4828 adds excluded FTS-237 for Tantivy PR #3371's empty-array fast-field distinction; CP4829 adds excluded FTS-238 for Tantivy PR #3367's orphan segment-delete recovery; CP4830 refreshes existing FTS-012 with draft Tantivy PR #3336 range-unpacking evidence without adding an ID; CP4831 adds excluded FTS-239 for Tantivy PR #3397's overlapping range-bucket request semantics; CP4833 adds excluded FTS-240 for Lucene PR #16843's Binary Fuse membership prefilter; `verify-fts-catalog-crosswalk` maps 240/240 across the four core catalogs and Redpanda."
    crosswalk_new = "CP4823 adds held FTS-234 for Tantivy issue #3375; CP4824 refreshes existing FTS-221 with issue #3245 and two unresolved PR #3393 review findings, without adding an ID; CP4825 adds excluded FTS-235 for Tantivy PR #3215's scored/unscored sloppy-phrase correction; CP4827 adds represented FTS-236 for Tantivy PR #3383's reopened-writer opstamp high-water invariant; CP4828 adds excluded FTS-237 for Tantivy PR #3371's empty-array fast-field distinction; CP4829 adds excluded FTS-238 for Tantivy PR #3367's orphan segment-delete recovery; CP4830 refreshes existing FTS-012 with draft Tantivy PR #3336 range-unpacking evidence without adding an ID; CP4831 adds excluded FTS-239 for Tantivy PR #3397's overlapping range-bucket request semantics; CP4833 adds excluded FTS-240 for Lucene PR #16843's Binary Fuse membership prefilter; CP4834 adds excluded FTS-241 for Lucene PR #17127's one-pass facet partition reduction; `verify-fts-catalog-crosswalk` maps 241/241 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 240 patterns reconciled on 2026-12-29.", "Supplementary seed map with 241 patterns reconciled on 2026-12-29."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-240 |", FTS_241_PRODUCT_ROW_CP4834),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "(supplementary) | 241 |", old="(supplementary) | 240 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", crosswalk_new, old=crosswalk_old),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 240 supplementary FTS IDs gives 1074 audited IDs.", "Adding 241 supplementary FTS IDs gives 1075 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-240)", "## FTS primary-catalog deduplication (FTS-001 through FTS-241)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-240 |", CROSSWALK_FTS_241_CP4834),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4834(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| binary-fuse-term-membership-filter |", ADOPTION_FACET_PARTITION_REDUCTION_CP4834),
        Edit("BENCHMARK.md", "append", "## CP4834 source screen:", BENCHMARK_SECTION_CP4834),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4834, PENDING_CP4834),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4833 source-inventory validation — 2026-12-29", CP4834_CLEANUP_PENDING),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4834", old="FTS_SOURCE_SCREEN ?= cp4833"),
    ]


def source_edits_cp4835(snapshot_at: str) -> list[Edit]:
    crosswalk_old = "maps 241/241 across the four core catalogs and Redpanda."
    crosswalk_new = "CP4835 adds excluded FTS-242 for Lucene PR #17150's long excluded-run skip; `verify-fts-catalog-crosswalk` maps 242/242 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 241 patterns reconciled on 2026-12-29.", "Supplementary seed map with 242 patterns reconciled on 2026-12-29."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-241 |", FTS_242_PRODUCT_ROW_CP4835),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "| 242 |", old="| 241 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", crosswalk_new, old=crosswalk_old),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 241 supplementary FTS IDs gives 1075 audited IDs.", "Adding 242 supplementary FTS IDs gives 1076 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-241)", "## FTS primary-catalog deduplication (FTS-001 through FTS-242)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-241 |", CROSSWALK_FTS_242_CP4835),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4835(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| facets-partition-reduction | FTS-241 |", ADOPTION_EXCLUDED_RUN_SKIP_CP4835),
        Edit("BENCHMARK.md", "append", "## CP4835 source screen:", BENCHMARK_SECTION_CP4835),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4835, PENDING_CP4835),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4834 source-inventory validation — 2026-12-29", CP4835_CLEANUP_PENDING),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4835", old="FTS_SOURCE_SCREEN ?= cp4834"),
    ]


def source_edits_cp4836(snapshot_at: str) -> list[Edit]:
    crosswalk_old = "CP4835 adds excluded FTS-242 for Lucene PR #17150's long excluded-run skip; `verify-fts-catalog-crosswalk` maps 242/242 across the four core catalogs and Redpanda."
    crosswalk_new = "CP4835 adds excluded FTS-242 for Lucene PR #17150's long excluded-run skip; CP4836 adds excluded FTS-243 for Lucene PR #17210's adaptive vector exact-scan threshold; `verify-fts-catalog-crosswalk` maps 243/243 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 242 patterns reconciled on 2026-12-29.", "Supplementary seed map with 243 patterns reconciled on 2026-12-29."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-242 |", FTS_243_PRODUCT_ROW_CP4836),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "| 243 |", old="| 242 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", crosswalk_new, old=crosswalk_old),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 242 supplementary FTS IDs gives 1076 audited IDs.", "Adding 243 supplementary FTS IDs gives 1077 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-242)", "## FTS primary-catalog deduplication (FTS-001 through FTS-243)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-242 |", CROSSWALK_FTS_243_CP4836),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4836(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| long-excluded-run-score-skip | FTS-242 |", ADOPTION_EXCLUDED_ADAPTIVE_VECTOR_SCAN_CP4836),
        Edit("BENCHMARK.md", "append", "## CP4836 source screen:", BENCHMARK_SECTION_CP4836),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4836, PENDING_CP4836),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4835 source-inventory validation — 2026-12-29", CP4836_CLEANUP_PENDING),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4836", old="FTS_SOURCE_SCREEN ?= cp4835"),
    ]


def source_edits_cp4837(snapshot_at: str) -> list[Edit]:
    fts_source_old = "[Score filtered vectors exactly](https://raw.githubusercontent.com/apache/lucene/main/lucene/core/src/java/org/apache/lucene/search/AbstractKnnVectorQuery.java)"
    fts_local_old = "SearchVectorHybrid admits SQL row IDs before scoring. VectorIndex.Search checks the filter before the dot product."
    fts_state_old = "Represented. TestSearchSQLVectorHybridFiltersBeforeRanking covers SQL admission."
    crosswalk_local_old = "TestVectorIndexExactCosineAndTruncatedOrder checks the public results. SearchVectorHybrid admits SQL row IDs before scoring. VectorIndex.Search checks the filter before the dot product."
    crosswalk_state_old = "Represented. TestSearchSQLVectorHybridFiltersBeforeRanking covers SQL admission."
    summary_old = "CP4836 adds excluded FTS-243 for Lucene PR #17210's adaptive vector exact-scan threshold; `verify-fts-catalog-crosswalk` maps 243/243 across the four core catalogs and Redpanda."
    summary_new = "CP4836 adds excluded FTS-243 for Lucene PR #17210's adaptive vector exact-scan threshold; CP4837 refreshes represented FTS-184 with Lucene PR #16811 selective exhaustive-KNN evidence without adding an ID; `verify-fts-catalog-crosswalk` maps 243/243 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "line-replace", "| FTS-184 |", FTS_184_SOURCE_CP4837, old=fts_source_old),
        Edit("FTS_PRODUCT_IDEAS.md", "line-replace", "| FTS-184 |", FTS_184_IMPLEMENTATION_CP4837, old=fts_local_old),
        Edit("FTS_PRODUCT_IDEAS.md", "line-replace", "| FTS-184 |", FTS_184_DISPOSITION_CP4837, old=fts_state_old),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", summary_new, old=summary_old),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| FTS-184 |", FTS_184_CROSSWALK_IMPL_CP4837, old=crosswalk_local_old),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| FTS-184 |", FTS_184_CROSSWALK_STATE_CP4837, old=crosswalk_state_old),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4837(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "line-set", "| vector-exact-filter |", ADOPTION_VECTOR_EXACT_FILTER_CP4837),
        Edit("BENCHMARK.md", "append", "## CP4837 source screen:", BENCHMARK_SECTION_CP4837),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4837, PENDING_CP4837),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4836 source-inventory validation — 2026-12-29", CP4837_CLEANUP_PENDING),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4837", old="FTS_SOURCE_SCREEN ?= cp4836"),
    ]


def source_edits_cp4838(snapshot_at: str) -> list[Edit]:
    summary_old = "CP4836 adds excluded FTS-243 for Lucene PR #17210's adaptive vector exact-scan threshold; CP4837 refreshes represented FTS-184 with Lucene PR #16811 selective exhaustive-KNN evidence without adding an ID; `verify-fts-catalog-crosswalk` maps 243/243 across the four core catalogs and Redpanda."
    summary_new = "CP4836 adds excluded FTS-243 for Lucene PR #17210's adaptive vector exact-scan threshold; CP4837 refreshes represented FTS-184 with Lucene PR #16811 selective exhaustive-KNN evidence without adding an ID; CP4838 adds held FTS-244 for draft Tantivy PR #3402's fetched column-block values; `verify-fts-catalog-crosswalk` maps 244/244 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-243 |", FTS_244_PRODUCT_ROW_CP4838),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "## FTS primary-catalog deduplication", "## FTS primary-catalog deduplication (FTS-001 through FTS-244)", old="## FTS primary-catalog deduplication (FTS-001 through FTS-243)"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "| 244 |", "| 243 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", summary_new, old=summary_old),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 243 supplementary FTS IDs gives 1077 audited IDs.", "Adding 244 supplementary FTS IDs gives 1078 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-243 |", FTS_244_CROSSWALK_ROW_CP4838),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4838(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| adaptive-vector-threshold-exact-scan |", ADOPTION_COLUMN_BLOCK_BORROWED_VALUES_CP4838),
        Edit("BENCHMARK.md", "append", "## CP4838 source screen:", BENCHMARK_SECTION_CP4838),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4838, PENDING_CP4838),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4837 source-inventory validation — 2026-12-29", CP4838_CLEANUP_PENDING),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4838", old="FTS_SOURCE_SCREEN ?= cp4837"),
    ]


def source_edits_cp4839(snapshot_at: str) -> list[Edit]:
    summary_old = "CP4838 adds held FTS-244 for draft Tantivy PR #3402's fetched column-block values; `verify-fts-catalog-crosswalk` maps 244/244 across the four core catalogs and Redpanda."
    summary_new = "CP4838 adds held FTS-244 for draft Tantivy PR #3402's fetched column-block values; CP4839 refreshes excluded FTS-057 with Tantivy PR #3401 DenseUuid generated document-ID evidence without adding an ID; `verify-fts-catalog-crosswalk` maps 244/244 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "line-set", "| FTS-057 |", FTS_057_DENSE_UUID_CP4839),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", summary_new, old=summary_old),
        Edit("INSPIRATION_CROSSWALK.md", "line-set", "| FTS-057 |", FTS_057_CROSSWALK_DENSE_UUID_CP4839),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4839(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "line-set", "| generated-ranking-ties |", ADOPTION_GENERATED_RANKING_TIES_CP4839),
        Edit("BENCHMARK.md", "append", "## CP4839 source screen:", BENCHMARK_SECTION_CP4839),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4839, PENDING_CP4839),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4838 source-inventory validation — 2026-12-29", CP4839_CLEANUP_PENDING),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4839", old="FTS_SOURCE_SCREEN ?= cp4838"),
    ]


def source_edits_cp4840(snapshot_at: str) -> list[Edit]:
    summary_old = "CP4839 refreshes excluded FTS-057 with Tantivy PR #3401 DenseUuid generated document-ID evidence without adding an ID; `verify-fts-catalog-crosswalk` maps 244/244 across the four core catalogs and Redpanda."
    summary_new = "CP4839 refreshes excluded FTS-057 with Tantivy PR #3401 DenseUuid generated document-ID evidence without adding an ID; CP4840 adds excluded FTS-245 for Tantivy PR #3400's direct UniqueId fast-field term/set lookup; `verify-fts-catalog-crosswalk` maps 245/245 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 243 patterns reconciled on 2026-12-29.", "Supplementary seed map with 245 patterns reconciled on 2026-12-29."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-244 |", FTS_245_UNIQUE_ID_LOOKUP_CP4840),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "| 245 |", "| 244 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", summary_new, old=summary_old),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 244 supplementary FTS IDs gives 1078 audited IDs.", "Adding 245 supplementary FTS IDs gives 1079 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-244)", "## FTS primary-catalog deduplication (FTS-001 through FTS-245)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-244 |", FTS_245_CROSSWALK_ROW_CP4840),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4840(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| first-class-u128-column-api |", ADOPTION_UNIQUE_ID_FASTFIELD_LOOKUP_CP4840),
        Edit("BENCHMARK.md", "append", "## CP4840 source screen:", BENCHMARK_SECTION_CP4840),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4840, PENDING_CP4840),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4839 source-inventory validation — 2026-12-29", CP4840_CLEANUP_PENDING),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4840", old="FTS_SOURCE_SCREEN ?= cp4839"),
    ]


def source_edits_cp4841(snapshot_at: str) -> list[Edit]:
    summary_old = "CP4839 refreshes excluded FTS-057 with Tantivy PR #3401 DenseUuid generated document-ID evidence without adding an ID; CP4840 adds excluded FTS-245 for Tantivy PR #3400's direct UniqueId fast-field term/set lookup; `verify-fts-catalog-crosswalk` maps 245/245 across the four core catalogs and Redpanda."
    summary_new = "CP4839 refreshes excluded FTS-057 with Tantivy PR #3401 DenseUuid generated document-ID evidence without adding an ID; CP4840 adds excluded FTS-245 for Tantivy PR #3400's direct UniqueId fast-field term/set lookup; CP4841 adds excluded FTS-246 for Tantivy PR #3303's full-range short-circuit and chunked fast-field range-ID scan; `verify-fts-catalog-crosswalk` maps 246/246 across the four core catalogs and Redpanda."
    goal_text = read_text(ROOT / "GOAL_PROGRESS.md")
    goal_start = goal_text.find("## CP4841 — ")
    if goal_start < 0:
        raise ValueError("missing CP4841 progress section")
    goal_end = goal_text.find("\n## ", goal_start + 1)
    if goal_end < 0:
        goal_end = len(goal_text)
    current_goal_section = goal_text[goal_start:goal_end].rstrip()
    goal_replacement = current_goal_section if "- [x] " in current_goal_section else PENDING_CP4841
    progress_edit = Edit("GOAL_PROGRESS.md", "replace", current_goal_section, goal_replacement)

    cleanup_text = read_text(ROOT / "TMP_TEST_CLEANUP_20261010.md")
    cleanup_heading = "## CP4841 source-inventory validation — 2026-12-30"
    cleanup_start = cleanup_text.find(cleanup_heading)
    if cleanup_start < 0:
        cleanup_edit = Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4840 source-inventory validation — 2026-12-29", CP4841_CLEANUP_PENDING)
    else:
        cleanup_end = cleanup_text.find("\n## CP4840 source-inventory validation — 2026-12-29", cleanup_start + 1)
        if cleanup_end < 0:
            raise ValueError("missing CP4840 cleanup section after CP4841")
        current_cleanup_section = cleanup_text[cleanup_start:cleanup_end].rstrip()
        cleanup_replacement = current_cleanup_section if "Source commit " in current_cleanup_section else CP4841_CLEANUP_PENDING.rstrip()
        cleanup_edit = Edit("TMP_TEST_CLEANUP_20261010.md", "replace", current_cleanup_section, cleanup_replacement)
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 245 patterns reconciled on 2026-12-29.", "Supplementary seed map with 246 patterns reconciled on 2026-12-30."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-245 |", FTS_246_PACKED_RANGE_ID_SCAN_CP4841),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "| 246 |", "| 245 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", summary_new, old=summary_old),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 245 supplementary FTS IDs gives 1079 audited IDs.", "Adding 246 supplementary FTS IDs gives 1080 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-245)", "## FTS primary-catalog deduplication (FTS-001 through FTS-246)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-245 |", FTS_246_CROSSWALK_ROW_CP4841),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4841(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| unique-id-fastfield-term-lookup |", ADOPTION_PACKED_FASTFIELD_RANGE_ID_SCAN_CP4841),
        Edit("BENCHMARK.md", "append", "## CP4841 source screen:", BENCHMARK_SECTION_CP4841),
        progress_edit,
        cleanup_edit,
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4841", old="FTS_SOURCE_SCREEN ?= cp4840"),
    ]


def source_edits_cp4845(snapshot_at: str) -> list[Edit]:
    summary_old = "CP4844 screens PR #3236 fieldnorm-aware Block-WAND corrections under existing FTS-001 without adding an ID; `verify-fts-catalog-crosswalk` maps 246/246 across the four core catalogs and Redpanda."
    summary_new = "CP4844 screens PR #3236 fieldnorm-aware Block-WAND corrections under existing FTS-001 without adding an ID; CP4845 screens Tantivy PR #3231 conjunction score and pruning-bound corrections under existing FTS-001 without adding an ID; `verify-fts-catalog-crosswalk` maps 246/246 across the four core catalogs and Redpanda."
    fts_source_old = "Open [PR #3236](https://github.com/quickwit-oss/tantivy/pull/3236) fixes Block-WAND bounds for normless/implicit-frequency cases and segment-statistic drift, adds lazy per-field fieldnorm minima, and fixes a JSON conjunction panic. The author reports 1,409/1,391/1,308 passing library tests across three feature matrices, clippy, formatting, builds, doctests, and exact TopDocs parity on 27 fixtures; no GitHub commit status checks are available. Its source timings are mixed, and the old upstream path is incorrect in 11 of 12 normless WithFreqs cases, so those comparisons are not correctness-equivalent."
    fts_source_new = "Open [PR #3236](https://github.com/quickwit-oss/tantivy/pull/3236) fixes Block-WAND bounds for normless/implicit-frequency cases and segment-statistic drift, adds lazy per-field fieldnorm minima, and fixes a JSON conjunction panic. Open [PR #3231](https://github.com/quickwit-oss/tantivy/pull/3231) fixes conjunction score/bound alignment, serializer-stat drift, and quantized-frequency underestimates while preserving canonical score order. Its 27 upstream fixtures match canonical top-10 results across three runs, with mixed speedups and regressions; several old-main comparisons are not correctness-equivalent."
    fts_owner_old = "Hatrie has a flat in-memory derived index and no segment posting blocks, fieldnorm metadata, or range collector. Its exact BM25 scorer sums terms in each row's stored-term order; the test-only WAND candidate uses row-ordered cursors for conservative pivot bounds, then delegates accepted scores to that exact scorer."
    fts_owner_new = "Hatrie has a flat in-memory derived index and no segment posting blocks, fieldnorm metadata, range collector, or ranked conjunction scorer. Its exact BM25 scorer sums terms in each row's stored-term order; the test-only WAND candidate handles a posting union with row-ordered cursor bounds, then recomputes accepted scores through that exact scorer; see the [PR #3231 source screen](BENCHMARK.md#fts-001-source-screen-tantivy-pr-3231-conjunction-score-and-pruning-bounds-2026-12-30)."
    fts_disposition_old = "Keep #3357 and #3236 nested under existing FTS-001 with no new source ID. Their stored block-bound and fieldnorm-cache paths have no production Hatrie counterpart; the test-only candidate uses one global bound and exact score computation. Both unchanged-source WAND A/A schedules remain closed at instability before candidate timing; do not retry them unchanged. No exact #3236 Hatrie attempt or timing exists."
    fts_disposition_new = "Keep #3357, #3236, and #3231 nested under existing FTS-001 with no new source ID. Their stored block-bound, fieldnorm-cache, and conjunction-intersection scoring paths have no production Hatrie counterpart; the test-only union candidate uses one global per-term bound and exact score recomputation. Both unchanged-source WAND A/A schedules remain closed at instability before candidate timing; do not retry them unchanged. No exact #3231 Hatrie attempt or matched timing exists."
    crosswalk_owner_old = "Hatrie computes one corpus-wide average length and has no segment-local Block-WAND maxima, fieldnorm metadata, or encoded skip-metadata owner."
    crosswalk_owner_new = "Hatrie computes one corpus-wide average length and has no segment-local Block-WAND maxima, fieldnorm metadata, encoded skip-metadata owner, or ranked conjunction scorer."
    crosswalk_source_old = "Tantivy issue #3389 reports a correctness miss when segment-local and searcher-wide averages differ; open PR #3357 fixes a separate full-block bound under disabled fieldnorms, and open PR #3236 adds fieldnorm-aware bounds/cache corrections for normless and drifting-stat cases."
    crosswalk_source_new = "Tantivy issue #3389 reports a correctness miss when segment-local and searcher-wide averages differ; open PR #3357 fixes a full-block bound under disabled fieldnorms, PR #3236 adds fieldnorm-aware bounds/cache corrections, and PR #3231 fixes conjunction score and pruning-bound alignment with canonical intersection scoring."
    crosswalk_links_old = "and [here](BENCHMARK.md#fts-001-source-screen-tantivy-pr-3236-fieldnorm-aware-block-wand-2026-12-30). No non-test Hatrie FTS caller was found."
    crosswalk_links_new = "and [here](BENCHMARK.md#fts-001-source-screen-tantivy-pr-3236-fieldnorm-aware-block-wand-2026-12-30), plus the [PR #3231 screen](BENCHMARK.md#fts-001-source-screen-tantivy-pr-3231-conjunction-score-and-pruning-bounds-2026-12-30). No non-test Hatrie FTS caller was found."
    crosswalk_disposition_old = "#3357/#3236 are stored block-bound correctness fixes, not second ranked-search features."
    crosswalk_disposition_new = "#3357/#3236 are stored-bound corrections, and #3231 is a conjunction-specific score/bound correction; none has a matching production Hatrie owner."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "line-replace", "| FTS-001 |", fts_source_new, old=fts_source_old),
        Edit("FTS_PRODUCT_IDEAS.md", "line-replace", "| FTS-001 |", fts_owner_new, old=fts_owner_old),
        Edit("FTS_PRODUCT_IDEAS.md", "line-replace", "| FTS-001 |", fts_disposition_new, old=fts_disposition_old),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", summary_new, old=summary_old),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| FTS-001 |", crosswalk_owner_new, old=crosswalk_owner_old),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| FTS-001 |", crosswalk_source_new, old=crosswalk_source_old),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| FTS-001 |", crosswalk_links_new, old=crosswalk_links_old),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| FTS-001 |", crosswalk_disposition_new, old=crosswalk_disposition_old),
        Edit("BENCHMARK.md", "append", "## FTS-001 source screen: Tantivy PR #3231 conjunction score and pruning bounds — 2026-12-30", BENCHMARK_SECTION_CP4845),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4844 source screen — 2026-12-30", CP4845_CLEANUP_PENDING),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4845", old="FTS_SOURCE_SCREEN ?= cp4841"),
    ]


def source_edits_cp4846(snapshot_at: str) -> list[Edit]:
    summary_old = "CP4845 screens Tantivy PR #3231 conjunction score and pruning-bound corrections under existing FTS-001 without adding an ID; `verify-fts-catalog-crosswalk` maps 246/246 across the four core catalogs and Redpanda."
    summary_new = "CP4845 screens Tantivy PR #3231 conjunction score and pruning-bound corrections under existing FTS-001 without adding an ID; CP4846 adds excluded FTS-247 for OpenSearch PR #23768's per-parent terms-result sizing; `verify-fts-catalog-crosswalk` maps 247/247 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 246 patterns reconciled on 2026-12-30.", "Supplementary seed map with 247 patterns reconciled on 2026-12-30."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-246 |", FTS_247_PARENT_BUCKET_TERM_RESULT_SIZING_CP4846),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "| 247 |", "| 246 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", summary_new, old=summary_old),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 246 supplementary FTS IDs gives 1080 audited IDs.", "Adding 247 supplementary FTS IDs gives 1081 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-246)", "## FTS primary-catalog deduplication (FTS-001 through FTS-247)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-246 |", FTS_247_CROSSWALK_ROW_CP4846),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4846(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| packed-fastfield-range-id-scan |", ADOPTION_PARENT_BUCKET_TERM_RESULT_SIZING_CP4846),
        Edit("BENCHMARK.md", "append", "## CP4846 source screen:", BENCHMARK_SECTION_CP4846),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4845 source-inventory validation — 2026-12-30", CP4846_CLEANUP_PENDING),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4846", old="FTS_SOURCE_SCREEN ?= cp4845"),
    ]


def source_edits_cp4847(snapshot_at: str) -> list[Edit]:
    summary_old = "CP4845 screens Tantivy PR #3231 conjunction score and pruning-bound corrections under existing FTS-001 without adding an ID; CP4846 adds excluded FTS-247 for OpenSearch PR #23768's per-parent terms-result sizing; `verify-fts-catalog-crosswalk` maps 247/247 across the four core catalogs and Redpanda."
    summary_new = "CP4845 screens Tantivy PR #3231 conjunction score and pruning-bound corrections under existing FTS-001 without adding an ID; CP4846 adds excluded FTS-247 for OpenSearch PR #23768's per-parent terms-result sizing; CP4847 adds held FTS-248 for Tantivy PR #3403's AVX-512 filter-vector backend pending capable-host parity and timing; `verify-fts-catalog-crosswalk` maps 248/248 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 247 patterns reconciled on 2026-12-30.", "Supplementary seed map with 248 patterns reconciled on 2026-12-30."),
        Edit("FTS_PRODUCT_IDEAS.md", "line-set", "| FTS-248 |", FTS_248_AVX512_FILTER_CP4847),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "| 248 |", "| 247 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", summary_new, old=summary_old),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 247 supplementary FTS IDs gives 1081 audited IDs.", "Adding 248 supplementary FTS IDs gives 1082 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-247)", "## FTS primary-catalog deduplication (FTS-001 through FTS-248)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-247 |", FTS_248_CROSSWALK_ROW_CP4847),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4847(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| parent-bucket-term-result-sizing |", ADOPTION_AVX512_FILTER_CP4847),
        Edit("BENCHMARK.md", "replace", "passing. Hatrie's checkpoint CP3403 is an unrelated M235 host-gate deferral dated 2026-12-14; the matching digits do not indicate a prior attempt at Tantivy PR #3403.", "passing. Hatrie's checkpoint CP3403 is an unrelated M235 host-gate deferral\ndated 2026-12-14; the matching digits do not indicate a prior attempt at\nTantivy PR #3403."),
        Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4847 source-inventory validation — 2026-12-30", CP4847_CLEANUP_PENDING, end_marker="## CP4846 source-inventory validation — 2026-12-30"),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4847", old="FTS_SOURCE_SCREEN ?= cp4846"),
    ]


def source_edits_cp4848(snapshot_at: str) -> list[Edit]:
    summary_old = "CP4845 screens Tantivy PR #3231 conjunction score and pruning-bound corrections under existing FTS-001 without adding an ID; CP4846 adds excluded FTS-247 for OpenSearch PR #23768's per-parent terms-result sizing; CP4847 adds held FTS-248 for Tantivy PR #3403's AVX-512 filter-vector backend pending capable-host parity and timing; `verify-fts-catalog-crosswalk` maps 248/248 across the four core catalogs and Redpanda."
    summary_new = "CP4845 screens Tantivy PR #3231 conjunction score and pruning-bound corrections under existing FTS-001 without adding an ID; CP4846 adds excluded FTS-247 for OpenSearch PR #23768's per-parent terms-result sizing; CP4847 adds held FTS-248 for Tantivy PR #3403's AVX-512 filter-vector backend pending capable-host parity and timing; CP4848 adds excluded FTS-249 for OpenSearch PR #24147's nested rewrite permit sharing; `verify-fts-catalog-crosswalk` maps 249/249 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 248 patterns reconciled on 2026-12-30.", "Supplementary seed map with 249 patterns reconciled on 2026-12-30."),
        Edit("FTS_PRODUCT_IDEAS.md", "line-set", "| FTS-249 |", FTS_249_NESTED_REWRITE_PERMIT_CP4848),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "| 249 |", "| 248 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", summary_new, old=summary_old),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 248 supplementary FTS IDs gives 1082 audited IDs.", "Adding 249 supplementary FTS IDs gives 1083 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-248)", "## FTS primary-catalog deduplication (FTS-001 through FTS-249)"),
        Edit("INSPIRATION_CROSSWALK.md", "line-set", "| FTS-249 |", FTS_249_CROSSWALK_ROW_CP4848),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4848(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "line-set", "| nested-rewrite-permit-sharing |", ADOPTION_NESTED_REWRITE_PERMIT_CP4848),
        Edit("BENCHMARK.md", "append", "## CP4848 source screen:", BENCHMARK_SECTION_CP4848),
        Edit("BENCHMARK.md", "replace", "there is no non-test in-repo consumer. `SQLQueryOptions.MemoryAdmission` is a", "no caller wires these APIs to a nested rewrite owner.\n`SQLQueryOptions.MemoryAdmission` is a"),
        Edit("BENCHMARK.md", "replace", "`SQLQueryOptions.MemoryAdmission` is a\nseparate caller-supplied query-level memory reservation, not a parent-search\npermit. Hatrie has no plugin query-rewrite callback, OpenSearch-style task tree,", "`SQLQueryOptions.MemoryAdmission` is a separate caller-supplied\nquery-level memory reservation, not a parent-search permit. Hatrie has no\nplugin query-rewrite callback, OpenSearch-style task tree,"),
        Edit("BENCHMARK.md", "replace", "No\nHatrie code, test, or candidate benchmark ran.", "No\nHatrie implementation, candidate parity test, or candidate benchmark ran."),
        Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4848 source-inventory validation — 2026-12-30", CP4848_CLEANUP_PENDING, end_marker="## CP4847 source-inventory validation — 2026-12-30"),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4848", old="FTS_SOURCE_SCREEN ?= cp4847"),
    ]


def adoption_snapshot_cp4849(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,084 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 213/213, and supplementary FTS 250/250. It found zero unmapped
IDs, 1,363 source-to-mechanism edges, and 1,089 distinct mechanisms:
588 represented, 263 excluded, 238 held, zero unresolved, and zero
eligible. CP4849 adds held FTS-250 for Lucene PR #17215's live-document
word-rank remapping. Hatrie's `CompactMemory` already maps reusable-index
bitmaps to dense backing slots through per-slot remap arrays, but the earlier
same-owner known-live remap A/A failed its stability gate in five of six
cells. Do not replay that schedule; a materially different stable control
or controlled runtime is required before candidate timing. No local candidate
timing exists. See CP4849 in `GOAL_PROGRESS.md`."""


def source_edits_cp4849(snapshot_at: str) -> list[Edit]:
    summary_old = "CP4845 screens Tantivy PR #3231 conjunction score and pruning-bound corrections under existing FTS-001 without adding an ID; CP4846 adds excluded FTS-247 for OpenSearch PR #23768's per-parent terms-result sizing; CP4847 adds held FTS-248 for Tantivy PR #3403's AVX-512 filter-vector backend pending capable-host parity and timing; CP4848 adds excluded FTS-249 for OpenSearch PR #24147's nested rewrite permit sharing; `verify-fts-catalog-crosswalk` maps 249/249 across the four core catalogs and Redpanda."
    summary_new = "CP4845 screens Tantivy PR #3231 conjunction score and pruning-bound corrections under existing FTS-001 without adding an ID; CP4846 adds excluded FTS-247 for OpenSearch PR #23768's per-parent terms-result sizing; CP4847 adds held FTS-248 for Tantivy PR #3403's AVX-512 filter-vector backend pending capable-host parity and timing; CP4848 adds excluded FTS-249 for OpenSearch PR #24147's nested rewrite permit sharing; CP4849 adds held FTS-250 for Lucene PR #17215's live-document word-rank remapping pending distinct stable controls; `verify-fts-catalog-crosswalk` maps 250/250 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 249 patterns reconciled on 2026-12-30.", "Supplementary seed map with 250 patterns reconciled on 2026-12-30."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-249 |", FTS_250_LIVE_DOC_RANK_REMAP_CP4849),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "| 250 |", "| 249 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", summary_new, old=summary_old),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 249 supplementary FTS IDs gives 1083 audited IDs.", "Adding 250 supplementary FTS IDs gives 1084 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-249)", "## FTS primary-catalog deduplication (FTS-001 through FTS-250)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-249 |", FTS_250_CROSSWALK_ROW_CP4849),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4849(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| nested-rewrite-permit-sharing |", ADOPTION_LIVE_DOC_RANK_REMAP_CP4849),
        Edit("BENCHMARK.md", "append", "## CP4849 source screen:", BENCHMARK_SECTION_CP4849),
        Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4848 source-inventory validation — 2026-12-30", CP4849_CLEANUP_PENDING, end_marker="## CP4847 source-inventory validation — 2026-12-30"),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4849", old="FTS_SOURCE_SCREEN ?= cp4848"),
    ]


def adoption_snapshot_cp4850(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,085 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 213/213, and supplementary FTS 251/251. It found zero unmapped
IDs, 1,364 source-to-mechanism edges, and 1,090 distinct mechanisms:
588 represented, 264 excluded, 238 held, zero unresolved, and zero
eligible. CP4850 adds excluded FTS-251 for Tantivy PR #3205's computed-text
aggregation dictionary memory accounting. Hatrie has caller-supplied memory
reservations and narrower table/spill budgets, but no per-source dynamic
dictionary accounting path; direct enforcement would add resource-limit
behavior rather than a behavior-preserving optimization. The PR reports no
comparative performance result. See CP4850 in `GOAL_PROGRESS.md`."""


def source_edits_cp4850(snapshot_at: str) -> list[Edit]:
    summary_old = "CP4845 screens Tantivy PR #3231 conjunction score and pruning-bound corrections under existing FTS-001 without adding an ID; CP4846 adds excluded FTS-247 for OpenSearch PR #23768's per-parent terms-result sizing; CP4847 adds held FTS-248 for Tantivy PR #3403's AVX-512 filter-vector backend pending capable-host parity and timing; CP4848 adds excluded FTS-249 for OpenSearch PR #24147's nested rewrite permit sharing; CP4849 adds held FTS-250 for Lucene PR #17215's live-document word-rank remapping pending distinct stable controls; `verify-fts-catalog-crosswalk` maps 250/250 across the four core catalogs and Redpanda."
    summary_new = "CP4845 screens Tantivy PR #3231 conjunction score and pruning-bound corrections under existing FTS-001 without adding an ID; CP4846 adds excluded FTS-247 for OpenSearch PR #23768's per-parent terms-result sizing; CP4847 adds held FTS-248 for Tantivy PR #3403's AVX-512 filter-vector backend pending capable-host parity and timing; CP4848 adds excluded FTS-249 for OpenSearch PR #24147's nested rewrite permit sharing; CP4849 adds held FTS-250 for Lucene PR #17215's live-document word-rank remapping pending distinct stable controls; CP4850 adds excluded FTS-251 for Tantivy PR #3205's computed-text aggregation memory accounting; `verify-fts-catalog-crosswalk` maps 251/251 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 250 patterns reconciled on 2026-12-30.", "Supplementary seed map with 251 patterns reconciled on 2026-12-30."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-250 |", FTS_251_COMPUTED_TEXT_MEMORY_ACCOUNTING_CP4850),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "| 251 |", "| 250 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", summary_new, old=summary_old),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 250 supplementary FTS IDs gives 1084 audited IDs.", "Adding 251 supplementary FTS IDs gives 1085 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-250)", "## FTS primary-catalog deduplication (FTS-001 through FTS-251)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-250 |", FTS_251_CROSSWALK_ROW_CP4850),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4850(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| nested-memory-accounting |", ADOPTION_COMPUTED_TEXT_MEMORY_ACCOUNTING_CP4850),
        Edit("BENCHMARK.md", "append", "## CP4850 source screen:", BENCHMARK_SECTION_CP4850),
        Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4849 source-inventory validation — 2026-12-30", CP4850_CLEANUP_PENDING, end_marker="## CP4847 source-inventory validation — 2026-12-30"),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4850", old="FTS_SOURCE_SCREEN ?= cp4849"),
    ]


PENDING_CP4851 = """## CP4851 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""

FTS_252_BLOCKWISE_U64_ENCODING_CP4851 = """| FTS-252 | Open, non-draft Tantivy PR [#3331](https://github.com/quickwit-oss/tantivy/pull/3331), checked 2026-12-30 at head `5042a68822fd0139b657b9355f8183c7f4fed0ca` (one commit, 14 files; last updated 2026-12-06 UTC), adds block iteration for u64 column stats, line and blockwise-linear codec fitting, and bitpacking. Merged columns decode stacked and shuffled row ranges in blocks; bitpacking uses `write_batch`, and stats use a portable eight-lane min/max kernel. Upstream fixed/property tests compare serialized bytes with scalar reference implementations across codecs, boundary lengths, row remaps and merges. Its interleaved five-round Ryzen 9 8945HX results report 2.4–5.4x faster codec serialization/merges with identical merged sizes; end-to-end index build is 3% faster only for fast-field-only builds and within noise for other builds. The PR says bytes remain unchanged on ordinary 64-bit paths; it notes a 32-bit bit-cursor overflow fixed separately in #3328 can make the corrected merged output differ from the old incorrect scalar result. | Hatrie's adjacent `ColumnarBatch.PackNumericColumns` validates homogeneous `[]interface{}` values, then writes each non-null `int64`/`float64` once with `binary.LittleEndian.PutUint64` into transient in-memory data plus an optional validity bitmap. It has no multi-pass u64 codec fitting, persistent fast-field serializer, or columnar merge writer corresponding to Tantivy's block pipeline. | Exclude direct transfer from the current behavior-preserving optimization catalog: the main source owner and repeated codec/merge passes do not exist in Hatrie. A separate block-oriented `PackNumericColumns` candidate would require its own exact parity and representative benchmark; no such candidate is preregistered or measured here. FTS-056's block-backed string columns, FTS-223's `u128` LinearRuns, FTS-012 unpacking, and RPD-204/205 packed-value codec paths are adjacent but distinct. No FTS-252-specific Hatrie attempt or matched timing exists. Historical CH-U61/U62/U64 numeric-column prerequisite failures concern different candidates and are not evidence about this encoding method. No production change or local candidate timing is justified. |"""

FTS_252_CROSSWALK_ROW_CP4851 = """| FTS-252 | CH-U15 decimal kernels and Backlog CH-32 fixed-width decimal RowBinary codecs are typed numeric work with different owners and representations; neither supplies a u64 fast-field writer. | CH-048 owns numeric predicate kernels, not serialized column encoding or merge. | No exact Backlog owner for block-wise u64 fast-field codec fitting and columnar merge. | C247's numeric stream codec is adjacent but encodes a different persistent stream contract. | RPD-204 packs values and RPD-205 decodes full blocks in a wire codec; neither owns Tantivy's multi-pass u64 column statistics, codec fitting, and merge writer. | Tantivy #3331 batches u64 column statistics, codec fitting, bitpacking, and stacked/shuffled column merges. Hatrie's `PackNumericColumns` has one validation pass and one scalar fixed-width in-memory conversion pass, not that serializer/merge pipeline. Upstream microbenchmarks report 2.4–5.4x faster serialization/merges, but only 3% on fast-field-only index builds and noise elsewhere; no matched Hatrie timing exists. | Exclude direct transfer because Hatrie has no matching codec writer or columnar merge owner. Any separate batch-conversion candidate must pass its own parity and benchmark gates; preserve current packed bytes, null bitmap, and SQL results. |"""

ADOPTION_BLOCKWISE_U64_ENCODING_CP4851 = """| blockwise-u64-column-encoding | FTS-252 | excluded | CP4851 | Tantivy #3331 batches stats, codec fitting, bitpacking and columnar merges; Hatrie's optional `PackNumericColumns` only converts homogeneous SQL values to transient fixed-width bytes and a validity bitmap. No matching fast-field codec writer or merge owner exists. Upstream codec gains are 2.4–5.4x, while end-to-end index builds are mostly within noise; there is no matched Hatrie timing or exact local attempt. |"""

def adoption_snapshot_cp4851(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,086 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 213/213, and supplementary FTS 252/252. It found zero unmapped
IDs, 1,365 source-to-mechanism edges, and 1,091 distinct mechanisms:
588 represented, 265 excluded, 238 held, zero unresolved, and zero
eligible. CP4851 adds excluded FTS-252 for Tantivy PR #3331's block-wise u64
column encoding. Hatrie has no matching fast-field codec writer or columnar
merge owner; its optional numeric batch conversion has a distinct one-pass
writer after type validation. The upstream microbenchmarks do not establish
a local gain, and end-to-end index builds are mostly within noise. See CP4851
in `GOAL_PROGRESS.md`."""


BENCHMARK_SECTION_CP4851 = """<a id="cp4851-source-screen-tantivy-pr-3331-block-wise-u64-column-encoding-2026-12-30"></a>
## CP4851 source screen: Tantivy PR #3331 block-wise u64 column encoding — 2026-12-30

As checked 2026-12-30, [Tantivy PR #3331](https://github.com/quickwit-oss/tantivy/pull/3331)
is open, non-draft, and mergeable at head
`5042a68822fd0139b657b9355f8183c7f4fed0ca`; it has one commit and 14 changed
files. Its `Iterable::try_for_each_block` feeds bounded value blocks to stats
collection, line and blockwise-linear fitting, and `BitPacker::write_batch`.
Merged columns use range decoding for stacked columns and shuffled rows, while
the default stages at most 1,024 values and 16 KiB. A portable eight-lane
min/max kernel handles stats. Upstream parity tests compare codecs and merged
bytes with scalar references across codec choices, block boundaries, row
remaps, stacked/shuffled merges, and bit widths 0 through 64. The PR also
tests error stopping and bounded stack staging.

On a Ryzen 9 8945HX, five interleaved rounds per arm pinned to one core report
2.4–5.4x faster serialization and merges across the listed u64/i64 cases,
with identical merged column sizes. End-to-end index builds improve 3% for a
fast-field-only build; the other index builds are within noise. An AVX-512
variant was measured but not proposed because gains were small or within noise.
The PR states serialized bytes remain unchanged on ordinary 64-bit paths. It
also identifies a 32-bit bit-cursor overflow fixed separately by #3328; after
that fix, merged output can differ from the prior incorrect scalar result for
large bitpacked columns. These are upstream results, not Hatrie measurements.

Hatrie's adjacent `hat/hatSql/contracts.go` owner is
`ColumnarBatch.PackNumericColumns`: it checks that each source `[]interface{}`
contains one numeric type plus optional NULLs, allocates fixed-width little-
endian bytes and an optional validity bitmap, then writes each non-null word
once with `binary.LittleEndian.PutUint64`. This is explicit opt-in transient
SQL batch storage. Hatrie has no matching fast-field codec writer or
columnar merge writer, nor a repeated stats/codec-fitting pipeline. `FTS-056`'s
block-backed string columns and `FTS-223`'s `u128` run codec are different
representations; FTS-012 and RPD-204/205 cover other decoder/wire-codec paths.
No exact Product, Engine, Backlog, Round 2, or Redpanda row owns this source
pipeline. CH-U15/CH-32, CH-048 and C247 are adjacent numeric mechanisms with
different contracts.

No FTS-252-specific Hatrie attempt, failure, or matched timing exists.
Historical CH-U61/U62/U64 numeric-column prerequisite failures concern
different candidates; they are not a failed blockwise-encoding attempt.
`FTS-252` excludes direct transfer because Hatrie lacks the codec writer and
merge owner that benefit upstream. A separate `PackNumericColumns` block candidate
would need its own preregistered parity and representative performance test;
none was proposed or measured here. No Hatrie code, API, or behavior changed,
and no local candidate test or benchmark ran.
"""


CP4851_CLEANUP_PENDING = """## CP4851 source-inventory validation — 2026-12-30

- On resume, standalone `git fetch origin master` succeeded. Verified checkout is the only local branch `master`, `HEAD == FETCH_HEAD == origin/master` at `381475397e1583c8acef5ca649e86e110abbe8f8`, with zero ahead/behind and no staged, modified, or nonignored untracked paths.
- The baseline `make -s test-fts-source-catalog-update` passed in 0.62 seconds. Its immediate `make -s optimization-tmp-current-status` audit returned total 0 and remaining [].
- The CP4851 test-first assertions were added before `source_edits_cp4851`. The first `make -s test-fts-source-catalog-update` then failed as expected with `NameError: source_edits_cp4851 not defined`, before catalog writes. The immediate owned-temp audit returned total 0 and remaining [].
- The first updater run after implementation failed in the self-test because its expected phrase omitted `fast-field` from the source row's `no matching fast-field codec writer` evidence. The next run still failed because the assertion checked the benchmark section, which used a different phrase. Both failures happened before catalog writes; each immediate owned-temp audit returned total 0 and remaining []. The benchmark wording and assertion now use the same transferability phrase.
- After the CP4851 source update, the updater self-test replayed the completed CP4850 full-plan fixture against the now-252-row catalog. It failed before repository writes because the old 250-row seed anchor no longer exists; the immediate owned-temp audit returned total 0. The obsolete CP4850 replay fixture was removed; CP4851 now has the active full apply/receipt/verify fixture.
- The first post-apply source verification failed because the planner looked for the replaced CP4850 cleanup heading even though the new CP4851 pending section was already present. A first fix checked the newly generated full section, but the live cleanup entry came from the earlier apply and had different pending notes; verification therefore failed once more before writes. Each immediate owned-temp audit returned total 0. `planned_files` now skips the cleanup path only when the active screen's heading and pending marker are present; the CP4851 fixture verifies both pre-receipt and post-receipt states.
- Tantivy PR #3331 is open, non-draft, and mergeable at head `5042a68822fd0139b657b9355f8183c7f4fed0ca`, with one commit and 14 files. Upstream reports 2.4–5.4x faster codec serialization/merges over five interleaved rounds on a Ryzen 9 8945HX, identical merged sizes, and 3% improvement only for fast-field-only index builds; other end-to-end builds are within noise. Extensive upstream scalar parity/property tests are reported. The PR notes the separate #3328 32-bit bit-cursor correction can change large-column merge output from the old incorrect result.
- Hatrie's nearby `PackNumericColumns` validates `[]interface{}` values and writes transient fixed-width SQL batch bytes once per numeric value. It has no repeated codec fitting, fast-field serializer, or columnar merge owner. FTS-056, FTS-223, FTS-012, RPD-204/205, and CH-U15/CH-32/CH-048/C247 are adjacent or different representations. No exact Hatrie attempt or matched timing exists; historical CH-U61/U62/U64 prerequisite failures concern different candidates. FTS-252 excludes direct transfer, and no code or candidate timing ran.
- Final catalog and benchmark-Markdown validation, exact temp cleanup, publication, and completion receipt remain pending."""


def source_edits_cp4851(snapshot_at: str) -> list[Edit]:
    old_summary = "CP4850 adds excluded FTS-251 for Tantivy PR #3205's computed-text aggregation memory accounting; `verify-fts-catalog-crosswalk` maps 251/251 across the four core catalogs and Redpanda."
    new_summary = "CP4850 adds excluded FTS-251 for Tantivy PR #3205's computed-text aggregation memory accounting; CP4851 adds excluded FTS-252 for Tantivy PR #3331's block-wise u64 column encoding, which has no matching Hatrie codec writer or columnar merge owner; `verify-fts-catalog-crosswalk` maps 252/252 across the four core catalogs and Redpanda."
    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_anchor = (
        "## CP4851 source-inventory validation — 2026-12-30"
        if "## CP4851 source-inventory validation — 2026-12-30" in cleanup_text
        else "## CP4850 source-inventory validation — 2026-12-30"
    )
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 251 patterns reconciled on 2026-12-30.", "Supplementary seed map with 252 patterns reconciled on 2026-12-30."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-251 |", FTS_252_BLOCKWISE_U64_ENCODING_CP4851),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "| 252 |", "| 251 |"),
        Edit("INSPIRATION_CROSSWALK.md", "replace", old_summary, new_summary),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 251 supplementary FTS IDs gives 1085 audited IDs.", "Adding 252 supplementary FTS IDs gives 1086 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-251)", "## FTS primary-catalog deduplication (FTS-001 through FTS-252)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-251 |", FTS_252_CROSSWALK_ROW_CP4851),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4851(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| computed-text-aggregation-memory-accounting |", ADOPTION_BLOCKWISE_U64_ENCODING_CP4851),
        Edit("BENCHMARK.md", "append", "## CP4851 source screen:", BENCHMARK_SECTION_CP4851),
        Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", cleanup_anchor, CP4851_CLEANUP_PENDING, end_marker="## CP4847 source-inventory validation — 2026-12-30"),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4851", old="FTS_SOURCE_SCREEN ?= cp4850"),
    ]


PENDING_CP4852 = """## CP4852 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""

FTS_253_AGGREGATE_METADATA_CP4852 = """| FTS-253 | Open draft Tantivy PR [#3077](https://github.com/quickwit-oss/tantivy/pull/3077), checked 2026-12-30 at head `3851e1cf2e4776b41e0f0dc850805bc6fa05d5bf` (two commits, four files; last updated 2026-09-06 UTC), proposes using whole-column statistics to avoid scanning for `min`, `max`, and `count` aggregations. The PR body gives no comparative performance result and GitHub marks it non-mergeable. Upstream review flags an `f64` NaN min/max mismatch (encoded metadata can select NaN where the prior collector ignores it) and a probe that constructs aggregation scorers twice, including for filtered queries that cannot use the metadata path. | Hatrie's existing `executeSQLColumnarNumericAggregate` in `hat/hatSql/query.go` calls `sqlColumnarMetadataAggregates` and applies complete `ColumnarNumericSegments` to unfiltered `COUNT(*)`, `MIN`, and `MAX`. Unsupported shapes, filtered queries, incomplete bounds, and NaN/Inf metadata fall back to row scanning; the segment producer marks NaN-containing ranges invalid. Focused tests cover NULLs, incomplete and non-finite metadata, filtered queries, empty input, and `LIMIT 0`. | Represented by the existing Hatrie metadata aggregate fast path; no new implementation candidate is needed. FTS-211 and Engine CH-002 cover adjacent numeric segment pruning for predicates, while C209 caches a separate `TypedTable.Stats()` snapshot. No FTS-253-specific failed Hatrie attempt exists. `BenchmarkSQLColumnarMinMaxMetadata` compares a 100,000-row scan with segment metadata: five-sample medians were 4,133,465 ns/op and 11,477 ns/op (~360.2x), with 23 allocations per operation in both arms. However, max/min timing spreads were 14.8% and 12.5%, above the 5% stable-control gate; treat these as descriptive only. This benchmark measures MIN/MAX, not COUNT. No Hatrie code, contract, or behavior changed. |"""

FTS_253_CROSSWALK_ROW_CP4852 = """| FTS-253 | FTS-211 covers the same numeric segment metadata for predicate pruning, not whole-column aggregate evaluation; FTS-054's histogram bucket counting is also a different consumer. | Engine CH-002 uses segment min/max to skip predicate ranges; the aggregate consumer is the existing SQL fast path. | CH-06's sparse-mark caching is a different metadata owner and consumer. | C209 caches a separate typed-table statistics snapshot; its API is adjacent, not the SQL aggregate route. | RPD-043 Parquet page indexes can carry file/page bounds, but Hatrie has no matching remote columnar reader or file-level aggregate path. | Tantivy #3077 proposes using whole-column min/max/count metadata to avoid an aggregate scan, but its draft has no comparative timings and review flags NaN correctness and duplicate scorer construction. Hatrie's `executeSQLColumnarNumericAggregate` already uses complete segment metadata for unfiltered `COUNT(*)`, `MIN`, and `MAX`; `sqlColumnarMetadataAggregates` limits this to the supported exact shape. The five-sample 100,000-row MIN/MAX benchmark measured medians of 4,133,465 ns/op for row scanning and 11,477 ns/op for metadata, with 23 allocs/op each; timing spreads exceeded 5%, so this is descriptive, not a stable acceptance result. Existing parity tests cover NULLs, invalid/non-finite metadata fallback, filters, and empty/limit behavior. | Represented by current Hatrie SQL aggregate metadata execution. Do not duplicate the method or accept the unstable benchmark as a fresh candidate gate; retain exact fallback behavior for unsupported and ambiguous metadata. |"""

ADOPTION_AGGREGATE_METADATA_CP4852 = """| whole-column-aggregate-metadata | FTS-253 | represented | CP4852 | Existing `executeSQLColumnarNumericAggregate` reconstructs unfiltered `COUNT(*)`, `MIN`, and `MAX` from complete `ColumnarNumericSegments`; unsupported, filtered, incomplete, NaN, and infinite metadata retain the row-scan fallback. Eleven focused parity tests passed. The existing five-sample MIN/MAX benchmark's 360.2x median ratio is descriptive because arm spreads were 14.8% and 12.5%, above the 5% stability gate; COUNT was not benchmarked. No source-specific Hatrie implementation attempt or behavior change exists. |"""


def adoption_snapshot_cp4852(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,087 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 213/213, and supplementary FTS 253/253. It found zero unmapped
IDs, 1,366 source-to-mechanism edges, and 1,092 distinct mechanisms:
589 represented, 265 excluded, 238 held, zero unresolved, and zero
eligible. CP4852 adds represented FTS-253 for Tantivy PR #3077's whole-column
min/max/count metadata fast path. Hatrie's compatible SQL metadata aggregate
route already exists and has focused parity coverage; its latest descriptive
MIN/MAX benchmark exceeded the 5% sample-spread gate, so it is not candidate
acceptance evidence. See CP4852 in `GOAL_PROGRESS.md`."""


BENCHMARK_SECTION_CP4852 = """<a id="cp4852-source-screen-tantivy-pr-3077-whole-column-aggregate-metadata-2026-12-30"></a>
## CP4852 source screen: Tantivy PR #3077 whole-column aggregate metadata — 2026-12-30

As checked 2026-12-30, [Tantivy PR #3077](https://github.com/quickwit-oss/tantivy/pull/3077)
is open, draft, and marked non-mergeable at head
`3851e1cf2e4776b41e0f0dc850805bc6fa05d5bf`; it has two commits and four
changed files. The proposal uses whole-column statistics to answer `min`,
`max`, and `count` aggregations without scanning each document. Its PR body
reports no comparative performance result. Upstream review flags two issues:
the metadata's encoded float ordering can include a NaN in min/max where the
prior collector ignores it, and probing a scorer constructs it a second time
for all aggregate searches, including filtered queries that cannot use this
fast path. These are upstream review findings, not Hatrie failures.

Hatrie's existing owner is `executeSQLColumnarNumericAggregate` in
`hat/hatSql/query.go`. For unfiltered `COUNT(*)`, `MIN`, and `MAX`,
`sqlColumnarMetadataAggregates` accepts only complete segment bounds and
`sqlColumnarApplyMetadataAggregates` combines their row counts and extrema.
Filtered or unsupported shapes and incomplete/non-finite metadata keep the
row-scan path; `typed_table.go` marks a NaN-containing segment invalid. The
11 focused tests passed for complete metadata, NULLs, incomplete and invalid
segments, NaN and infinity fallback, filtered queries, empty input, and
`LIMIT 0`. FTS-211/Engine CH-002 cover numeric segment predicate pruning;
C209's cached `TypedTable.Stats()` is a separate snapshot API.

The existing `BenchmarkSQLColumnarMinMaxMetadata` compares the same
100,000-row MIN/MAX query with row scanning and segment metadata. The five
row-scan samples were 4,629,200, 4,031,631, 4,133,465, 4,231,270, and
4,078,463 ns/op; metadata samples were 10,733, 10,976, 12,076, 11,477, and
12,046 ns/op. Their medians are 4,133,465 and 11,477 ns/op (~360.2x), with
23 allocs/op for both and 7,091 versus 7,072 B/op. The row-scan max/min
spread was 14.8%, and the metadata spread was 12.5%; both exceed the 5%
stability gate, so the ratio is descriptive and not acceptance evidence.
This benchmark does not measure COUNT. No Hatrie source implementation,
candidate timing, contract, or behavior changed. FTS-253 records this method
as represented; no implementation candidate is selected.
"""


CP4852_CLEANUP_PENDING = """## CP4852 source-inventory validation — 2026-12-30

- Resume preflight succeeded on verified `master`: `HEAD == FETCH_HEAD == origin/master` with zero ahead/behind. There are zero staged, modified, or nonignored untracked paths. The 27 ignored entries remain classified as local branch-recovery helpers/evidence and generated Svelte output; no deletion or ignore-rule change is needed. `recovery-artifacts` is 6.1 MiB.
- Focused `TestSQLColumnar(MinMax|Metadata)` parity passed 11 cases; the immediate owned-temp audit returned total 0 and `remaining: []`.
- The existing five-sample `benchmark-c209` target passed in 31.07 seconds. For the 100,000-row MIN/MAX query, row-scan samples were 4,629,200, 4,031,631, 4,133,465, 4,231,270, and 4,078,463 ns/op; segment-metadata samples were 10,733, 10,976, 12,076, 11,477, and 12,046 ns/op. Medians were 4,133,465 and 11,477 ns/op (~360.2x); both arms used 23 allocs/op. Max/min spreads (14.8% and 12.5%) exceed the 5% stability gate, so the result is descriptive only. The immediate owned-temp audit returned total 0 and `remaining: []`.
- The baseline source-updater self-test passed before edits. The first test-first updater run failed as expected because `source_edits_cp4852` was not implemented; it stopped before catalog writes, and its immediate owned-temp audit returned total 0 and `remaining: []`.
- The first post-implementation updater self-test failed because its crosswalk assertion expected the `sqlColumnarMetadataAggregates` gate name, which the row had not included. No repository catalog files were written; the immediate owned-temp audit returned total 0 and `remaining: []`. The row now names the exact eligibility function.
- The first post-apply source-updater self-test failed because its cleanup-anchor assertion allowed only the CP4851 prior state, although CP4852's pending cleanup section was already present. No repository files were written by the failed check; owned-temp and exact source-prefix audits were empty. The assertion now accepts both valid idempotent states.
- A subsequent post-apply updater self-test replayed the obsolete CP4851 full-plan fixture against the current 253-row source map and failed because its old 251-row seed anchor was absent. The failed check made no repository writes; owned-temp and exact source-prefix audits were empty. Replaced that stale replay with an apply/verify/receipt fixture for active CP4852.
- Tantivy PR #3077 is an open draft marked non-mergeable at head `3851e1cf2e4776b41e0f0dc850805bc6fa05d5bf`. Its body has no comparative timing; review flags NaN extrema behavior and duplicate scorer construction. Hatrie's existing SQL aggregate metadata path handles only exact unfiltered `COUNT(*)`, `MIN`, and `MAX` from complete segment metadata and retains row-scan fallback for ambiguous cases. Add FTS-253 as represented; no Hatrie code or behavior changed and no new candidate is selected.
- Final source/crosswalk/adoption and benchmark-Markdown validation, exact temp cleanup, publication, and completion receipt remain pending."""


PENDING_CP4854 = """## CP4854 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""

FTS_254_LAZY_POSTINGS_ENUM_CP4854 = """| FTS-254 | Open, non-draft Lucene PR [#17024](https://github.com/apache/lucene/pull/17024), checked 2026-12-30 at head `4a9b2bfa03f9bb8e8d4252d5fd8ade0a37d9827a`, lazily allocates a `FixedBitSet` only when a postings block uses bitset encoding and shares a read-only all-ones frequency buffer when frequencies are not requested. Its posted JMH results report 30.9–45.9% lower keyword-sort latency and 8.2–28.9% lower latency for a 64-ID disjunction across one or 20 segments; a dense single-term control is 1.9–3.8% slower. Allocations fall 14.1–56.6% on selected workloads. A later two-run luceneutil check reports 9.4% and 11.7% more `HighTermTitleSort` QPS; other task results are noisy. These are Lucene measurements, not Hatrie results. | Hatrie's `TokenPostingsIndex` stores one in-memory `RoaringBitmap` per token. `MatchAnyInto` reads those bitmaps and only builds one query-level union for multiple terms; it has no segment `BlockPostingsEnum`, block `FixedBitSet`, per-enum frequency buffer, or keyword-sort collector. The only non-test in-repository call constructs an index from `NewTokenPostingsIndexWithPhrases`; no higher-level application call site was found. | Exclude direct transfer because the Lucene per-enum codec buffers have no matching Hatrie owner. FTS-039's union-strategy candidate and FTS-214's dense posting iteration are adjacent query methods, not this allocation lifetime. FTS-039's unchanged-source control failure is not evidence about this method. No exact FTS-254 attempt or matched Hatrie timing exists; do not claim the Lucene gains locally."""

FTS_254_CROSSWALK_ROW_CP4854 = """| FTS-254 | No exact Product Idea Gap owner for Lucene's per-enum postings buffers. | No exact Engine owner: Hatrie stores token postings as Roaring bitmaps, not codec-backed posting blocks. | No exact Backlog owner for a Lucene `BlockPostingsEnum` buffer lifecycle. | CH-U13 and CH-U48 cover token-posting union and ranking, but not lazy per-enum bitset/frequency storage. | No matching Redpanda segment-postings or keyword-sort collector. | Lucene #17024 lazily creates the block-postings `FixedBitSet` and shares an immutable all-ones frequency array for no-frequency reads. Its JMH results show lower latency and allocations for keyword sorting and multi-term disjunctions, with a small dense single-term regression. Hatrie's in-memory `TokenPostingsIndex` has no corresponding block enum or frequency buffer. The sole non-test in-repository constructor call is inside `NewTokenPostingsIndexWithPhrases`; no higher-level application call site, exact local attempt, or matched Hatrie measurement was found. | Exclude direct transfer; the storage and allocation owner is absent. FTS-039 and FTS-214 are adjacent but distinct, and the closed FTS-039 control is not a result for this mechanism. |"""

ADOPTION_LAZY_POSTINGS_ENUM_CP4854 = """| lazy-postings-enum-buffers | FTS-254 | excluded | CP4854 | Lucene #17024 removes unconditional per-`BlockPostingsEnum` allocation of the dense block bitset and shares the all-ones frequency array when frequencies are unused. Hatrie's mutable in-memory Roaring postings have no matching block enum or frequency buffer; the only non-test in-repository call constructs an index from `NewTokenPostingsIndexWithPhrases`, with no higher-level application call site found. FTS-039 and FTS-214 are adjacent but different. Lucene's JMH and luceneutil results are not Hatrie evidence; no exact local attempt or matched timing exists. |"""

PENDING_CP4855 = """## CP4855 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""

CP4855_CLEANUP_PENDING = """## CP4855 source-inventory validation — 2026-12-30

- Resume preflight verified only local `master`, tracking `origin/master`; no staged, modified, or nonignored untracked paths remain. The 27 ignored paths are the already classified branch-review helpers, recovery evidence, and generated Svelte output/dependencies. Preserve those paths; no cleanup or ignore-rule change is warranted.
- Baseline `make -s test-fts-source-catalog-update` passed. Its immediate `make -s optimization-tmp-current-status` audit returned total 0 and `remaining: []`.
- Saved Meilisearch PR #6807 metadata records the query-cache patch at head `4cce3b26c525778d0638451e36306947620b0c7b`, with 41 changed files and broader `MaxMemory` typing changes. A fresh `gh pr view` failed to connect to `api.github.com`, and the direct PR page was inaccessible; the saved status/head were not refreshed, so no claim is made about later PR state. The PR body provides no numeric benchmark result; its six benchmark links point to `bench.meilisearch.dev`, which was inaccessible. Review asks whether the entry is used and whether a wrapper can avoid an extra clone; those threads were unresolved in the saved review.
- The test-first updater run failed as expected with `NameError: source_edits_cp4855 not defined`, before catalog writes. Immediate `optimization-tmp-current-status` returned total 0 and `find /tmp -maxdepth 1 -name 'hatrie-fts-source-*' -print` returned no paths.
- Six post-implementation updater self-tests failed before repository catalog writes. The first two FTS-255 source-row assertions searched for lowercase `held` while the row's disposition was capitalized; the third benchmark assertion expected the phrase `no Hatrie timing`, while the evidence says no result would count as a Hatrie measurement. The next two receipt checks found no source-commit text because the pending-cleanup sentence was embedded in the preceding bullet and did not match the receipt replacement anchor. After applying CP4855, a rerun hit the historical CP4854 full-plan fixture against the now-255-row source map and failed on its obsolete 253-row anchor. Each immediate owned-temp audit returned total 0 and each exact source-prefix scan was empty. The current CP4855 fixture verifies apply/receipt/verify; the stale CP4854 full-plan replay is replaced with receipt-recognition checks.
- Local owner review found query-local `SQLQueryConditionCache` stores bounded versioned row-position selections (FTS-030/CH-013/C207), not serialized database values. Separately, snapshot and LevelDB restore decode Roaring snapshots and `applySnapshotEntryLocked` calls `newRoaringBitmapDataFromSnapshot`, producing mutable resident bitmaps. This restore-time owner is adjacent but not Meilisearch's repeated query-cache materialization path. No exact PR #6807 Hatrie attempt, matched workload, or local timing exists. Keep the restore adaptation held pending usage and cost evidence; any future candidate must retain load-time corruption validation and exact bitmap behavior.
- No Hatrie implementation, contract, behavior, parity test, or candidate benchmark changed.
- Final catalog and benchmark-Markdown validation, exact temp cleanup, publication, and completion receipt remain pending."""

FTS_255_LAZY_ROARING_MATERIALIZATION_CP4855 = """| FTS-255 | Saved 2026-12-30 metadata for Meilisearch PR [#6807](https://github.com/meilisearch/meilisearch/pull/6807) records an open, non-draft change at head `4cce3b26c525778d0638451e36306947620b0c7b` (41 files, +522/-470; updated 2026-12-17). The `db_cache` change stores entries as borrowed serialized bytes or decoded Roaring bitmaps, avoids full materialization for cardinality, and can intersect serialized bytes when a universe is supplied. The bundled PR also changes `MaxMemory` typing and other call sites. A fresh API refresh failed to connect, so the saved head/status were not revalidated. | Hatrie's `SQLQueryConditionCache` stores bounded, source-versioned row-position selections under FTS-030/CH-013/C207; that is adjacent, not a serialized database-value cache. HatCache snapshot and LevelDB restore paths decode Roaring snapshots, and `applySnapshotEntryLocked` calls `newRoaringBitmapDataFromSnapshot` to create mutable resident bitmaps. This is a cold-restore lifecycle, not a query-local Meilisearch cache. | Held for a distinct restore-time lazy-materialization follow-up. First establish that representative restores contain many bitmaps that remain unused and measure their restore cost. Preserve the current load-time rejection of malformed snapshots and exact mutable bitmap behavior. No exact FTS-255 Hatrie attempt or matched timing exists. The PR body gives no numeric comparison; its six linked benchmark reports were inaccessible, and saved review threads question entry use and clone overhead. No upstream figure is Hatrie evidence."""

FTS_255_CROSSWALK_ROW_CP4855 = """| FTS-255 | No exact Product Idea Gap owner; SQL predicate-selection caching is adjacent but stores row positions. | No exact Engine owner for Meilisearch's query-local serialized-value cache. | No exact Backlog owner for deferred materialization of a cached bitmap value. | C242 concerns parallel selective restore work, not lazy per-value decode; no exact Round 2 owner. | No exact Redpanda query-cache owner. | Meilisearch #6807 keeps query-cache entries as bytes until an operation needs a materialized bitmap, and uses encoded cardinality when possible. Hatrie has a different local path: snapshot and LevelDB restore materialize each Roaring value through `applySnapshotEntryLocked` and `newRoaringBitmapDataFromSnapshot`. FTS-030/CH-013/C207 caches versioned predicate row positions, not serialized values; FTS-254 is per-postings-enum buffer allocation. The current PR page/API refresh failed, and its linked benchmark report was inaccessible. | Hold a separate cold-restore adaptation until a representative use-rate/cost profile and a parity-preserving load-time validation design exist. No exact local attempt or Hatrie measurement exists. |"""

ADOPTION_LAZY_ROARING_MATERIALIZATION_CP4855 = """| cold-roaring-restore-materialization | FTS-255 | held | CP4855 | Meilisearch #6807 keeps serialized query-cache values unmaterialized until needed. Hatrie's distinct adjacent owner is snapshot/LevelDB restore through `applySnapshotEntryLocked` and `newRoaringBitmapDataFromSnapshot`; SQLQueryConditionCache is a separate row-position cache. Hold a restore-time adaptation until usage/cost evidence and a design preserving eager corruption rejection and exact mutable bitmap behavior are available. No exact local attempt or matched timing exists; the linked upstream report was inaccessible. |"""


def adoption_snapshot_cp4855(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,089 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 213/213, and supplementary FTS 255/255. It found zero unmapped
IDs, 1,368 source-to-mechanism edges, and 1,094 distinct mechanisms:
589 represented, 266 excluded, 239 held, zero unresolved, and zero
eligible. CP4855 adds held FTS-255 for Meilisearch PR #6807's lazy query-cache
bitmap materialization. Hatrie's adjacent path is eager Roaring snapshot and
LevelDB restore into mutable bitmaps, a different lifecycle. Preserve that
candidate as a restore-time follow-up pending usage/cost and parity evidence.
See CP4855 in `GOAL_PROGRESS.md`."""

BENCHMARK_SECTION_CP4855 = """<a id="cp4855-source-screen-meilisearch-pr-6807-lazy-roaring-materialization-2026-12-30"></a>
## CP4855 source screen: Meilisearch PR #6807 lazy Roaring materialization — 2026-12-30

Saved 2026-12-30 PR metadata records [Meilisearch #6807](https://github.com/meilisearch/meilisearch/pull/6807) as open and non-draft at head `4cce3b26c525778d0638451e36306947620b0c7b`, with 41 files (+522/-470), updated 2026-12-17. The focused `crates/milli/src/search/new/db_cache.rs` change keeps entries as borrowed serialized bytes or materialized Roaring bitmaps. It avoids full decode for cardinality and can intersect serialized bytes when a universe is supplied; other accesses materialize as needed. The broader PR also changes `MaxMemory` typing and several call sites. One saved review was approved subject to satisfactory benchmarks, while two database-cache review threads remain unresolved and discuss whether the entry is used and whether a wrapper can avoid an extra clone. The combined status list was empty in the saved metadata. A fresh GitHub API read failed to connect, so the PR status and head were not refreshed.

The PR body reports no numeric comparison. A benchmark bot lists six workloads (movie subsets with embeddings, filterable movies, geosort 1M, hackernews 1M, movies, and sortable movies) with links to `bench.meilisearch.dev`; that report was inaccessible during this screen. No upstream numeric gain is recorded here, and none would count as a Hatrie result.

Hatrie's `SQLQueryConditionCache` caches bounded, source-versioned row-position selections, mapped to FTS-030/CH-013/C207; it does not cache serialized database values. A separate adjacent path exists in HatCache snapshot and LevelDB restoration: the decoder produces a `roaringBitmapSnapshot`, and `applySnapshotEntryLocked` calls `newRoaringBitmapDataFromSnapshot` to create each mutable resident bitmap. Meilisearch's repeatedly used query-local cache and Hatrie's cold restore therefore have different owners and lifetimes. FTS-254 concerns postings-enum scratch buffers and is distinct.

Hold only a separately scoped cold-restore study. It needs evidence that a representative workload restores many bitmap values that remain unused, a matched baseline, and exact parity including unchanged load-time rejection of malformed snapshots. There is no exact FTS-255 attempt, candidate test, or matched local timing; no Hatrie implementation or behavior changed. Do not reuse FTS-030, FTS-039, or upstream Meilisearch benchmark numbers as evidence for this path.
"""

PENDING_CP4857 = """## CP4857 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""

PENDING_CP4858 = """## CP4858 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record current source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""

PENDING_CP4859 = """## CP4859 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record current source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""

PENDING_CP4860 = """## CP4860 — next distinct Redpanda or leading FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record current source status, Hatrie owner/caller, overlap, prior attempts, performance evidence, and exclusions before considering implementation."""

FTS_258_TERMS_TIEBREAK_CP4860 = """| FTS-258 | Open, non-draft Tantivy PR [#3292](https://github.com/quickwit-oss/tantivy/pull/3292), checked 2026-12-30 at head `e739e52c3aaa0be04ad50f33f8493ddd88149530` and last updated 2026-12-26, breaks equal-count or equal-metric terms-bucket ties by ascending bucket key before segment/shard pruning so merge order cannot change selected results. Regression tests cover reversed shard merges, tight cutoffs, missing values, signed zero, and empty buckets. The PR reports no comparative performance measurement. | Hatrie has flat SQL grouping and row-set token postings, but no terms-facet collector, nested bucket map, or per-segment terms top-k that applies this tie-break. `TokenPostingsIndex` returns membership sets; its row IDs do not stand in for query bucket keys. | Exclude direct transfer because the tie-break changes observable results for tied buckets and Hatrie has no matching terms-aggregation owner. FTS-018's small-cardinality/top-k storage and FTS-033's nested-bucket pruning are adjacent but distinct; FTS-066/222 concern composite collectors and duplicate documents. No exact FTS-258 Hatrie attempt or matched timing exists. |"""

FTS_258_CROSSWALK_CP4860 = """| FTS-258 | FTS-018 has terms-bucket storage/top-k ideas but no Hatrie term-facet owner; FTS-033 prunes nested buckets by sub-aggregation, not equal-key tie order. CH-U46's ASOF duplicate-key rules are temporal-join semantics, not terms buckets. | MZ-026 owns flat dictionary-key SQL grouping; it has no shard/segment terms top-k collector or bucket-key tie-break. | No exact owner for distributed terms-aggregation tie ordering. | No exact owner; C223 mergeable aggregate states do not define truncated terms-bucket ordering. | No matching Redpanda terms-facet aggregation or distributed bucket-pruning path. | Tantivy #3292 orders equal-count/equal-metric terms buckets by ascending key before pruning, preventing shard merge order from changing the selected results. It adds regression tests but reports no comparative performance result. Hatrie has flat SQL grouping and row-set postings, with no matching terms-facet or nested bucket collector. FTS-066/222 cover composite-aggregation collection and duplicate-document handling, not this tie-break. | Exclude because the rule changes observable tie ordering and no compatible Hatrie owner or benchmark exists. No exact local attempt or matched timing exists. |"""

ADOPTION_TERMS_TIEBREAK_CP4860 = """| terms-bucket-key-tiebreak | FTS-258 | excluded | CP4860 | Tantivy #3292 breaks equal-count/equal-metric bucket ties by ascending key before pruning so shard merge order cannot change terms-aggregation results. Hatrie has flat SQL GROUP BY and row-set token postings, but no terms-facet or nested bucket collector. This tie-break changes observable result ordering. FTS-018/033 are adjacent; FTS-066/222 cover composite aggregation. The PR adds correctness tests but no comparative benchmark. No exact local attempt or matched timing exists. |"""

CP4860_CLEANUP_PENDING = """## CP4860 source-inventory validation — 2026-12-30

- Resume preflight fetched verified `origin/master` at `b574e30d2d42e3f81cf9f857185ecdaf5630f187`; `HEAD == FETCH_HEAD == origin/master`, zero ahead/behind, only local `master`, and no staged, modified, or non-ignored untracked paths. The 27 previously classified ignored roots remain preserved.
- Baseline `make -s test-ch025-token-postings` passed (package time 0.086s, command wall time 0.8s); its immediate owned-temp audit returned total 0 and `remaining: []`.
- Baseline `make -s test-ch042-columnar-dictionary-group` passed (`hatrie_cache/hat/hatSql`, package time 0.032s, command wall time 3.5s); its immediate owned-temp audit returned total 0 and `remaining: []`. This covers adjacent flat SQL grouping, not a Tantivy terms-facet contract.
- Test-first updater gate: `make -s test-fts-source-catalog-update` failed with the expected `NameError: source_edits_cp4860 not defined` before catalog writes. The immediate owned-temp audit returned total 0 and `remaining: []`.
- The first implemented CP4860 updater self-test stopped before catalog writes because its cleanup assertion expected `no exact FTS-258 Hatrie attempt`, while the pending note said `no exact FTS-258 local attempt`. The immediate owned-temp audit returned total 0 and `remaining: []`; the cleanup wording now matches the asserted Hatrie-specific scope.
- After correcting that assertion, `make -s test-fts-source-catalog-update` passed in 10.7s wall time, including the full CP4860 apply/verify/receipt fixture. Its immediate owned-temp audit returned total 0 and `remaining: []`.
- Current GitHub metadata records open, non-draft Tantivy PR #3292 at head `e739e52c3aaa0be04ad50f33f8493ddd88149530`, created 2026-11-26 and last updated 2026-12-26. Its body breaks equal-count/metric terms bucket ties by ascending key before pruning to keep results stable under reversed shard merges; it adds tests for reversed merges, cutoffs, missing values, signed zero, and empty buckets. The PR has no comparative benchmark or formal review submissions; one automated review summary reports no findings, plus two short discussion comments.
- Hatrie's FTS path has row-set postings and no terms-facet collector or nested bucket map. Flat SQL GROUP BY is adjacent; it preserves user-specified ordering and does not implement distributed terms top-k. FTS-018/033 are adjacent but distinct, FTS-066/222 cover composite collection and duplicate-doc counts, and CH-U46 covers ASOF join ties. No exact FTS-258 Hatrie attempt or matched timing exists.
- Exclude direct transfer because it changes observable result ordering for tied terms buckets and there is no compatible Hatrie owner. No Hatrie code, contract, or behavior changed.
- After apply, the updater self-test passed in 1.3s; the 15-case FTS audit and eight adoption tests passed. The source updater, FTS map, crosswalk, adoption, inspiration, and benchmark-Markdown validators passed at FTS 258/258, 1,093 IDs, 1,372 edges, 1,097 mechanisms (589 represented, 269 excluded, 239 held), zero unmapped or eligible. Every immediate owned-temp audit returned total 0 and `remaining: []`.
- Final catalog validation and publication receipt remain pending."""

BENCHMARK_SECTION_CP4860 = """<a id="cp4860-source-screen-tantivy-pr-3292-terms-bucket-key-tiebreak-2026-12-30"></a>
## CP4860 source screen: Tantivy PR #3292 terms-bucket key tie-break — 2026-12-30

As checked on 2026-12-30, [Tantivy PR #3292](https://github.com/quickwit-oss/tantivy/pull/3292) is open and non-draft at head `e739e52c3aaa0be04ad50f33f8493ddd88149530`, created 2026-11-26 and last updated 2026-12-26. It orders equal-count or equal-metric terms buckets by ascending key before segment/shard pruning so reversing shard merge order cannot change selected results. For IP terms it compares displayed strings. It adds regression tests for reversed shard merges and cutoffs with missing values, signed zero, and empty buckets. The PR reports no comparative performance measurement. Its reviews collection is empty; one automated review summary says no findings and two discussion comments are present.

Hatrie's FTS implementation has row-set token postings, not a terms-facet or nested bucket collector. Flat SQL GROUP BY allocates group states for actual keys and honors the SQL query's explicit ordering; it does not implement distributed terms top-k. `TokenPostingsIndex` membership rows do not define bucket-key tie order. The adjacent focused target `test-ch042-columnar-dictionary-group` passed in 3.5 seconds wall time and `test-ch025-token-postings` passed in 0.8 seconds wall time, but neither exercises Tantivy terms aggregation. No equivalent Hatrie parity case, matching production caller, or candidate benchmark exists.

The five-catalog crosswalk found no exact Product, Engine, Backlog, Round 2, or Redpanda owner. FTS-018 concerns terms-bucket storage/top-k, FTS-033 nested sub-aggregation pruning, FTS-066/222 composite aggregation, and CH-U46 ASOF duplicate-key semantics; these are adjacent and distinct.

Exclude direct transfer because it changes visible tie ordering and Hatrie has no compatible owner. No Hatrie code, API, contract, or behavior changed.
"""

FTS_244_CP4857 = """| FTS-244 | Draft Tantivy PR [#3402](https://github.com/quickwit-oss/tantivy/pull/3402), updated 2026-12-29 21:04 UTC at head `379b02949773a0d53691fb16b1d84d17618e8047`, remains stacked on #3394. It replaces mutable fetch-then-get column access with typed `DocValueBlock` results (`Full`, `Optional`, `Multivalued`) and `LoadedValues`; reusable buffers may hold stale data, and clearing them in the caller is reported 10–16% slower on full columns. For stats, extended_stats, and percentiles with missing values it counts missing once per block; string cardinality tracks missing presence without a fake term ordinal. The PR marks `sorted_ords_to_term_cb` inline after the other changes caused small multi_terms to run up to 20% slower. The upstream `ValueSource::load_block` signature changes; results are intended to remain the same except last-digit rounding in stats/extended_stats with missing. | Hatrie's `ColumnarBatch.Value` is stateless and returns one logical value per row across plain, dictionary, packed, boolean, numeric, list, nested, and map columns. SQL columnar group paths scan 1,024-row blocks but fetch selected group and aggregate values per row; `sqlColumnarNumericAggregate.add` also fetches each matched field per row and skips NULLs. There is no matching mutable block accessor or typed block-result API. FTS-253's exact whole-column COUNT/MIN/MAX metadata path is already implemented and is not this block-local missing-value method. | Keep FTS-244 held as a possible private SQL block-aggregation optimization only if a profiled hot caller exists. The PR's 336-benchmark, best-of-three alternating Apple-silicon comparison against stacked #3394 reports -3.7% overall, metrics -12.6%, terms -0.3%, multi_terms -2.3%, range/histogram -1.8%, filter -3.2%, and full/dense/sparse/multivalue -1.0%/-5.0%/-7.6%/-2.0%. It also reports confirmed terms-with-histogram regressions of about +7% full and +4% multivalue in five follow-up alternating runs; filter_agg varied by build, and a one-run composite_histogram slowdown was not reproduced. These are source results, not Hatrie measurements. No exact FTS-244 Hatrie attempt or matched timing exists. Require a named local caller, exact NULL/count/aggregate parity, and stable same-workload controls before candidate timing. No API, behavior, or contract change is accepted for Hatrie."""

PENDING_CP5217 = "- [ ] CP5217 — Refresh existing FTS-244 after Tantivy PR #3402 moved from draft to open and added new commits and benchmark evidence. Inspect the current PR diff/head, local block-aggregate owner, contract/parity risks, and prior FTS-244 attempt history; update only existing FTS-244 if the new evidence materially changes the disposition. Add no duplicate ID and do not time an unqualified local candidate."

FTS_244_CP5217 = """| FTS-244 | Open, non-draft Tantivy PR [#3402](https://github.com/quickwit-oss/tantivy/pull/3402), updated 2026-12-31 07:43 UTC at head `b425012048f577b4bef60ec9c70182c242e6011c` (four commits, 29 files, +1,848/-1,541; based on main `c945bc11bdc5784e73a7f00a4d1f7516b4e2c116` and benchmark commit `5ab89d2ac`). It replaces `ColumnBlockAccessor` with typed `DocValueBlock` (`Full`, `Optional`, `Multivalued`) and `LoadedValues`; reusable buffers are cleared on borrow, avoiding caller-side clearing reported 10–16% slower on full columns. `load_values` exposes present values plus missing-doc count; metrics count missing once per block, and string cardinality tracks missing presence without a fake ordinal. `sorted_ords_to_term_cb` is marked inline after small multi_terms requests regressed by up to 20%. Upstream compatibility changes include a new `ValueSource::load_block` signature and removal of `to_f64`. The PR explicitly changes `value_count` with `missing` for Text/IP fields, which now counts missing docs, and may change last-digit rounding for `stats`/`extended_stats` with missing. | Hatrie's `ColumnarBatch.Value` is stateless and returns one logical value per row across plain, dictionary, packed, boolean, numeric, list, nested, and map columns. SQL columnar group paths process row ranges in blocks but fetch selected group and aggregate values per row; `sqlColumnarNumericAggregate.add` calls `batch.Value` and skips NULLs per row. There is no mutable fetch-then-get accessor or typed block-result API. FTS-253's exact whole-column COUNT/MIN/MAX metadata path is already implemented and is not this block-local missing-value method. | Keep FTS-244 held as a possible private SQL block-aggregation optimization only if a profiled hot caller exists. The updated PR's 364-benchmark, best-of-three alternating Apple-silicon comparison reports -4.6% overall (-4.3% by medians): metrics -12.6%, terms -3.9%, multi_terms vs nested -2.8%, multi_terms with a 1% term query -0.3%, range/histogram -1.1%, filter -5.4%, and full/dense/sparse/multivalue -2.0%/-8.8%/-6.9%/-1.2%. Five or more follow-up alternating runs confirmed full `extendedstats_f64` with and without `missing` at +8% and full `nested_terms_zipf_1000_and_status_with_histogram` at +4%; other apparent slowdowns were within about 4% noise and filter results vary by build placement. No full test-suite result is supplied. These are source results, not Hatrie measurements. No exact FTS-244 Hatrie attempt, failure, or matched timing exists. Require a named local caller, exact NULL/count/aggregate parity, and stable same-workload controls before candidate timing. Preserve Hatrie's public API and SQL behavior; do not port the upstream contract or infer a local gain."""

FTS_244_CROSSWALK_CP5217 = """| FTS-244 | CH-U44 covers aggregate functions and CH-U16 dictionary representation, not query-local typed block results or block-scoped missing counts. | MZ-026 owns columnar grouping and CH-042 is an adjacent SQL execution path; neither replaces per-row access with a typed block-result API. | CH-38 covers bitmap aggregation/set operations, not field-block reads in aggregation. | C216 covers column-layout selection and C223 mergeable aggregate states; neither owns a borrowed block accessor or per-block missing-value reduction. | None: no matching Redpanda query-column accessor. | CP5217 refreshes FTS-244 from open, non-draft Tantivy #3402 at head `b425012048f577b4bef60ec9c70182c242e6011c`, which returns typed full/optional/multivalued blocks and `LoadedValues`; missing-value aggregation is reduced per block. Its updated 364-case upstream benchmark reports -4.6% overall but confirms +8% full extended-stats and +4% full terms-with-histogram medians. Hatrie still has stateless per-row `ColumnarBatch.Value`; FTS-253's whole-column metadata path is distinct. FTS-014/036/069/222 remain adjacent but different. | Hold pending a profiled Hatrie caller, exact NULL/count/aggregate parity, and stable matched local controls. Upstream signature and `value_count` behavior changes violate Hatrie's compatibility constraint; no exact local attempt or matched timing exists. |"""

ADOPTION_COLUMN_BLOCK_CP5217 = """| column-block-borrowed-values | FTS-244 | held | CP5217 | Refreshed from open, non-draft Tantivy #3402 at head `b425012048f577b4bef60ec9c70182c242e6011c`. Its typed block results and per-block missing counts report -4.6% over 364 upstream benchmarks, with confirmed +8% full extended-stats and +4% full terms-with-histogram medians. The PR changes the `load_block` signature and changes `value_count` with missing for Text/IP; those changes are unacceptable as Hatrie behavior or API changes. Hatrie's SQL numeric/group aggregates still use stateless per-row `ColumnarBatch.Value`; FTS-253 is the separate whole-column metadata path. Keep held for a profiled caller, exact NULL/count/aggregate parity, and stable matched controls; no exact local attempt or timing exists. |"""

CP5217_CLEANUP_PENDING = """## CP5217 source-inventory validation — 2026-12-31

- Resume preflight fetched verified `origin/master` at `774ffd9257680c8efaf50fa88f563b1cb8a31004`; `HEAD == FETCH_HEAD == origin/master`, zero ahead/behind, only local `master`. One intentional pending CP5217 line remains in `GOAL_PROGRESS.md`; 27 explicitly ignored local paths remain classified and preserved, with zero other non-ignored untracked paths.
- The first baseline `make -s test-fts-source-catalog-update` failed before catalog writes because its historical CP4860 integration fixture expected 257 FTS rows while the current crosswalk has 262. The immediate owned-temp audit returned total 0 and `remaining: []`. Do not rerun unchanged; the obsolete full CP4860 replay is replaced with a CP5217 integration fixture while retaining CP4860 source and receipt recognition checks.
- A first post-edit updater self-test failed before catalog writes because its CP5217 crosswalk assertion required the new row to name CP5217. The immediate owned-temp audit returned total 0 and `remaining: []`; the row now records the checkpoint explicitly.
- A second post-edit updater self-test failed before catalog writes because its totals assertion required the phrase `zero eligible` to be contiguous across a line break in the generated snapshot. The immediate owned-temp audit returned total 0 and `remaining: []`; the assertion now permits intervening whitespace.
- A third post-edit updater self-test failed before catalog writes because its cleanup-history assertion expected `completion receipt remain pending`, while the pending record correctly says `publication receipt remain pending`. The immediate owned-temp audit returned total 0 and `remaining: []`; the assertion now checks the recorded wording.
- The first post-apply catalog validation stopped because `CATALOG_ADOPTION.md` referenced CP5217 while the pending progress row had no `## CP5217` heading. No catalog edits were made by the validator and the immediate owned-temp audit returned total 0 and `remaining: []`. CP5217 now has its own pending heading so the adoption ledger can validate its evidence checkpoint before publication.
- The first focused receipt-test run stopped immediately because its fixture helper reassigned the module-level `ROOT` without declaring it global. No test temp files were created; the immediate owned-temp audit returned total 0 and `remaining: []`. The helper now declares the module root explicitly.
- The first Jan 1 receipt self-test stopped before file writes because the completion-date guard only accepted 2026-12-31. The immediate owned-temp audit returned total 0 and `remaining: []`; the guard now accepts 2027-01-01 and the focused test exercises that date.
- Current GitHub metadata confirms open, non-draft Tantivy PR #3402 at head `b425012048f577b4bef60ec9c70182c242e6011c`, updated 2026-12-31 07:43 UTC, with four commits and 29 files. The new `DocValueBlock`/`LoadedValues` API and `ClearOnBorrow` buffers reduce missing-value metric work per block; the upstream 364-case benchmark reports -4.6% overall (-4.3% by medians). Follow-up alternating runs confirm +8% full extended-stats and +4% full terms-with-histogram medians. The PR body documents changed `value_count` results for Text/IP missing values and possible final-digit rounding changes; no full test-suite result is supplied.
- Hatrie has no matching typed block accessor. SQL group aggregation scans row ranges but reads each selected value through stateless `ColumnarBatch.Value`; `sqlColumnarNumericAggregate.add` handles NULL per row. FTS-253 is already implemented whole-column metadata aggregation, a distinct method. FTS-244 stays held; no exact local attempt, failure, or matched timing exists. No Hatrie code, contract, behavior, parity test, or candidate benchmark changed.
- FTS source helper self-test passed in 0.83s before apply. The focused receipt self-test passed in 0.18s after the checkpoint-heading correction. Baseline and final catalog validators passed with FTS 262/262, 1,099 IDs, zero unmapped, 1,379 edges, 1,103 mechanisms, and zero eligible; source-update verification passed. Every immediate owned-temp audit returned total 0 and `remaining: []`. Only the publication receipt remains pending."""

BENCHMARK_SECTION_CP5217 = """<a id="cp5217-source-screen-tantivy-pr-3402-current-column-block-results-2026-12-31"></a>
## CP5217 source screen: current Tantivy PR #3402 column-block results — 2026-12-31

GitHub metadata checked on 2026-12-31 records [Tantivy PR #3402](https://github.com/quickwit-oss/tantivy/pull/3402) as open and non-draft, updated 07:43:33 UTC at head `b425012048f577b4bef60ec9c70182c242e6011c`. It has four commits, 29 changed files (+1,848/-1,541), and is based on main `c945bc11bdc5784e73a7f00a4d1f7516b4e2c116`; its benchmark comparison includes commit `5ab89d2ac`. This is a refresh of existing FTS-244, not a new source mechanism.

The PR removes `ColumnBlockAccessor` in favor of typed `DocValueBlock` results (`Full`, `Optional`, `Multivalued`) and `LoadedValues`. Buffers are cleared when borrowed so callers need not clear them; `load_values` gives present values and the missing-doc count. Metrics count missing values once per block, and string cardinality records missing presence without a fake term ordinal. `sorted_ords_to_term_cb` is marked inline after the surrounding changes made small multi_terms requests up to 20% slower. The PR changes the `ValueSource::load_block` signature and removes `to_f64`. It documents two result differences: `value_count` with `missing` now counts missing Text/IP documents, and last-digit rounding may change in `stats`/`extended_stats` with missing values. No full test-suite result is supplied.

On 364 `agg_bench` cases, best of three alternating runs per binary on Apple silicon, the PR reports -4.6% overall geometric mean (-4.3% by medians): metrics -12.6%, terms -3.9%, multi_terms vs nested -2.8%, the 1% term-query case -0.3%, range/histogram -1.1%, filter -5.4%, and full/dense/sparse/multivalue -2.0%/-8.8%/-6.9%/-1.2%. Repeated alternating follow-ups confirm full `extendedstats_f64` with and without `missing` at +8%, and full `nested_terms_zipf_1000_and_status_with_histogram` at +4%. Other apparent slowdowns were within about 4% noise; filter varies with build placement. These are Tantivy results, not Hatrie measurements.

Hatrie's SQL numeric/group aggregates use stateless per-row `ColumnarBatch.Value` and handle NULLs per row. Group paths may process row ranges in blocks, but do not expose typed block results or a mutable fetch-then-get accessor. FTS-253's whole-column COUNT/MIN/MAX metadata path is already represented and is not the same block-local missing-value method. No exact FTS-244 local attempt, failure, or matched timing exists.

Keep FTS-244 held for a possible private SQL adaptation only if a named profiled caller emerges. Require exact NULL/count/aggregate parity and stable matched controls across full, sparse, multivalue, and missing-value workloads before timing. Preserve Hatrie's current public API and SQL behavior; the upstream contract and result changes are not acceptable. No Hatrie implementation or candidate benchmark ran."""

PENDING_CP5218 = "- [ ] CP5218 — Screen the next distinct current Redpanda or FTS/Tantivy production mechanism; reconcile source status, local ownership, overlap, prior failures, and evidence before considering implementation."
CP5218_HEADING = "## CP5218 — Tantivy PR #3406 refresh of existing FTS-061 — 2027-01-01"

FTS_061_CP5218 = """| FTS-061 | Tantivy issue [#3309](https://github.com/quickwit-oss/tantivy/issues/3309) is now implemented by open, non-draft PR [#3406](https://github.com/quickwit-oss/tantivy/pull/3406), updated 2026-12-30 08:23 UTC at head `b923a4feef6b52caf87405c02b277d27a6f3990c` (two commits, 11 files, +610/-96; based on main `472077abd060cb38b266de61a5aa7cafc793617e`). SSTable v4 stores a shared prefix per term-key block and encodes `doc_freq`, postings length, and positions length as `min + bitwidth` columns, with zero-bit constant columns; readers keep v2/v3 compatibility and thread the version through dictionary, merge, and automaton scans. The PR lists SSTable, compressed-SSTable, and Quickwit term-dictionary tests as passed, while CI remains unchecked. It gives no comparative performance benchmark. The issue's earlier 109.31-to-59.39 MiB raw and 29.91-to-28.36 MiB Zstd L3 figures are issue evidence, not PR measurements or Hatrie results. | Hatrie's `TokenPostingsIndex` is an in-memory term-to-Roaring map with no serialized term dictionary or per-term `TermInfo`. `LowCardinalityStringColumn` is whole-column. `hatCache/pebble_generation.go` delegates SSTable encoding to Pebble's `sstable.Writer`; Hatrie has no owned term-block prefix codec, `TermInfo` columns, or local caller for these internals. | CP5218 refreshed this existing mechanism from its design issue to the implementation PR. No exact Hatrie block-prefix or `TermInfo` attempt, failure, or matched timing was found. CH-051's whole-column high-cardinality dictionary build was 9.65x slower and used 6.8x more bytes/op; C216 generic dictionary reads were about 1.8x slower. Those are adjacent results and do not test this block codec. Keep FTS-061 excluded with no local candidate because Hatrie delegates the block format to Pebble and has no matching term-block owner. Do not retry whole-column high-cardinality dictionary encoding. Reconsider only with an owned block-term caller, exact key/order/metadata parity, stable size/read controls, and a compatible format plan. No Hatrie code, contract, or behavior changed. |"""

FTS_061_CROSSWALK_CP5218 = """| FTS-061 | `CH-U16` and `CH-051` use whole-column dictionaries, not SSTable term blocks; `CH-U18` skips primary-key marks, not per-term metadata. | `CH-046` encodes row-value dictionaries and `CH-048` consumes SQL dictionary columns; neither owns an FTS `.term` file codec. | `CH-51` is the local low-cardinality column owner, not a sorted posting-term dictionary. | `C216` selects in-memory column layout by cardinality and lookup shape; it does not pack per-block posting metadata. | None: no Redpanda FTS term-dictionary owner. | CP5218 refreshed existing FTS-061 from open, non-draft Tantivy PR #3406 at head `b923a4feef6b52caf87405c02b277d27a6f3990c`. The PR implements v4 common-prefix term blocks and min-plus-bitwidth `TermInfo` columns with v2/v3 read compatibility, but reports no comparative benchmark and leaves CI unchecked. The older issue #3309 file-size figures remain source-reported, not Hatrie results. Hatrie's token postings are in-memory and `pebble_generation.go` delegates SSTable encoding to Pebble. CH-051/C216 whole-column dictionary results are adjacent, not tests of this block codec. | Keep both FTS-061 mechanisms excluded: no Hatrie-owned term-block format, caller, local attempt, failure, or matched timing exists. Do not retry whole-column encoding. Reconsider only with an owned caller, exact key/order/metadata parity, stable size/read controls, and a compatible format plan. No source ID or mechanism was added. |"""

ADOPTION_TERM_BLOCK_PREFIX_CP5218 = """| term-block-prefix | FTS-061 | excluded | CP5218 | Open, non-draft Tantivy PR #3406 implements SSTable v4 shared term-key prefixes with v2/v3 read compatibility, but Hatrie delegates SSTable encoding to Pebble and has no owned term-block codec or caller. The PR reports no comparative benchmark; no exact Hatrie attempt, failure, or timing exists. Keep excluded until a local owner and matched parity/size/read evidence exist. |"""

ADOPTION_POSTING_METADATA_PACKING_CP5218 = """| posting-metadata-packing | FTS-061 | excluded | CP5218 | Open, non-draft Tantivy PR #3406 encodes `TermInfo` columns as per-block min plus bitwidth. Hatrie has no serialized term dictionary or per-term `TermInfo`; the prior whole-column dictionary failures are adjacent, not trials of this format. No exact Hatrie attempt, failure, or matched timing exists. Keep excluded until an owned caller and matched metadata/parity evidence exist. |"""

CP5218_CLEANUP_PENDING = """## CP5218 source-inventory validation — 2027-01-01

- Resume preflight fetched verified `origin/master` at `86c14809e`; `HEAD == FETCH_HEAD == origin/master`, zero ahead/behind, only local `master`, and a clean index/worktree. The 27 previously classified ignored local paths remain preserved.
- Baseline `make -s test-fts-source-catalog-update` passed in 0.73s; the immediate owned-temp audit returned total 0 and `remaining: []`.
- Baseline FTS self-test (15 cases), crosswalk self-test (12 cases), adoption tests (9 tests), FTS map/crosswalk validators, and global adoption reconciliation passed at FTS 262/262, 1,099 IDs, zero unmapped, 1,379 edges, 1,103 mechanisms (590 represented, 270 excluded, 243 held), zero eligible. The immediate owned-temp audit returned total 0 and `remaining: []`.
- Current GitHub metadata records open, non-draft Tantivy PR #3406 at head `b923a4feef6b52caf87405c02b277d27a6f3990c`, updated 2026-12-30 08:23 UTC, with two commits and 11 changed files (+610/-96). It implements issue #3309's SSTable v4 common-prefix term blocks and min-plus-bitwidth `TermInfo` columns, preserving v2/v3 reads. The PR lists three focused test commands as passed, leaves CI unchecked, and reports no comparative performance benchmark. The issue's older file-size figures are not PR measurements.
- Patch inspection confirmed prefix buffering/decoding and versioned `TermInfo` loading. Hatrie's `TokenPostingsIndex` is in-memory; `pebble_generation.go` calls Pebble's `sstable.NewWriter`. No Hatrie-owned term-block format, production caller, exact attempt/failure, or matched timing exists. FTS-061 is the exact existing mechanism and remains excluded; FTS-056 block-local fast-field values are adjacent but distinct. CH-051 and C216 whole-column dictionary regressions are not tests of this method.
- The first post-change updater self-test stopped before catalog writes because the CP5218 adoption snapshot check expected a single-line substring while the reused CP5217 snapshot split it across a line break. The immediate owned-temp audit returned total 0 and `remaining: []`; the CP5218 snapshot replacement now matches the exact two-line source text.
- The second post-change updater self-test stopped before catalog writes because a benchmark assertion expected lowercase `no comparative performance benchmark is reported`, while the source record starts with `No`. The immediate owned-temp audit again returned total 0 and `remaining: []`; the assertion now matches the recorded capitalization.
- The third post-change updater self-test stopped before catalog writes because its prior-attempt assertion expected a different wording from the cleanup record's equivalent `exact attempt/failure` evidence. The immediate owned-temp audit returned total 0 and `remaining: []`; the assertion now checks the cleanup record's actual wording.
- The fourth post-change updater self-test applied the CP5218 edits only in its fixture, then found the crosswalk summary replacement was not idempotent because it retained the old summary as a prefix. The immediate owned-temp audit returned total 0 and `remaining: []`; the replacement now fully supersedes that old anchor so verification can recognize it.
- The fifth post-change updater self-test applied the CP5218 edits and receipt in its fixture, then found the source-update verifier still expected a pending GOAL_PROGRESS section after receipt. The immediate owned-temp audit returned total 0 and `remaining: []`; CP5218 will now leave its checklist item pending until the receipt replaces it with the completed entry.
- The post-apply updater self-test stopped in the already-completed CP5217 fixture because it copied current files after CP5218 had replaced CP5217's historical crosswalk and Makefile anchors. Its immediate owned-temp audit returned total 0 and `remaining: []`; the CP5217 regression fixture now seeds those two historical inputs explicitly.
- The post-edit adoption gate rejected CP5218 because the pending queue line had no `## CP5218` heading for the ledger's checkpoint-reference validator. The owned-temp audit returned total 0 and `remaining: []`; CP5218 now inserts a heading before the still-open queue item, and publication receipt marks that same item complete.
- The reviewed heading-insertion plan placed the new heading directly after the prior paragraph. No apply occurred; the insertion now supplies the blank line required for readable Markdown structure.
- A follow-up updater self-test showed that replacing the pending queue line with publication-only text made post-receipt verification non-idempotent. The item remains open through publication, so the source update now leaves the original pending line for the receipt to complete.
- Final post-edit validation at 2027-01-01 10:03 SGT passed in 15.9s for snapshot 10:00: updater self-test, FTS and inspiration self-tests, adoption tests, and FTS/product/crosswalk/adoption validators. Totals remained 262/262 FTS rows, 1,099 IDs, zero unmapped, 1,379 edges, 1,103 mechanisms, and zero eligible; owned-temp audit returned zero.
- Baseline is complete. Post-edit updater and catalog checks, publication receipt, and final Git verification remain pending. No Hatrie code, test, benchmark, contract, or behavior was changed."""

BENCHMARK_SECTION_CP5218 = """<a id="cp5218-source-screen-tantivy-pr-3406-fts-061-term-block-encoding-2027-01-01"></a>
## CP5218 source screen: Tantivy PR #3406 implementation of FTS-061 — 2027-01-01

GitHub metadata checked on 2027-01-01 records [Tantivy PR #3406](https://github.com/quickwit-oss/tantivy/pull/3406) as open and non-draft, updated 2026-12-30 08:23:52 UTC at head `b923a4feef6b52caf87405c02b277d27a6f3990c`. It has two commits and 11 changed files (+610/-96), based on main `472077abd060cb38b266de61a5aa7cafc793617e`. This PR implements the existing FTS-061 mechanism from issue #3309; it does not add an ID.

The patch bumps SSTable writing to v4. Each term-key block stores a shared prefix so adjacent JSON/high-cardinality keys can encode shorter `(keep, add)` deltas. `TermInfo` stores `doc_freq`, postings lengths, and positions lengths as min-plus-bitwidth columns, with constant columns using zero bits. The version is threaded through dictionary, merge, and automaton scans; v2/v3 files remain readable. The PR body marks `cargo test -p tantivy-sstable`, compressed-SSTable tests, and Quickwit term-dictionary tests passed. CI is unchecked. No comparative performance benchmark is reported. The older issue #3309 reports 109.31 to 59.39 MiB raw payload and 29.91 to 28.36 MiB under Zstd L3 on its 17.97M-term index; those figures are issue evidence, not a PR measurement or Hatrie result.

Hatrie's `TokenPostingsIndex` is an in-memory term-to-Roaring map. `LowCardinalityStringColumn` is whole-column, and `hatCache/pebble_generation.go` passes cache records to Pebble's `sstable.Writer`. Hatrie does not own Pebble's SSTable block/key format, term dictionary, or per-term `TermInfo`; no matching production caller exists. FTS-056's block-local fast-field values are a different stored structure. CH-051's whole-column dictionary build and C216's generic dictionary reads were slower, but those are adjacent results and do not test FTS-061.

No exact Hatrie term-block prefix or `TermInfo` encoding attempt, failure, or matched timing was found. Keep both FTS-061 mechanism rows excluded and do not retry whole-column high-cardinality dictionary encoding. Reconsider only if Hatrie gains an owned block-term caller with exact key/order/metadata parity, stable size/read controls, and a compatible format plan. No Hatrie implementation, parity test, API, contract, or behavior changed; no local benchmark ran."""

FTS_244_CROSSWALK_CP4857 = """| FTS-244 | CH-U44 covers aggregate functions and CH-U16 dictionary representation, not query-local typed block results or block-scoped missing counts. | MZ-026 owns columnar grouping and CH-042 is an adjacent SQL execution path; neither replaces per-row access with a typed block-result API. | CH-38 covers bitmap aggregation/set operations, not field-block reads in aggregation. | C216 covers column-layout selection and C223 mergeable aggregate states; neither owns a borrowed block accessor or per-block missing-value reduction. | None: no matching Redpanda query-column accessor. | Updated draft Tantivy #3402 at head `379b02949773a0d53691fb16b1d84d17618e8047` returns typed full/optional/multivalued blocks, avoids caller buffer clearing, and counts missing once per block for selected metrics. Its 336-benchmark upstream comparison reports -3.7% overall but confirms +7%/+4% terms-with-histogram regressions in five follow-up runs; filter results vary by build. Hatrie has stateless `ColumnarBatch.Value`, per-row nullable aggregation, and no matching block accessor. FTS-253 is the existing whole-column metadata fast path; FTS-014/036/069/222 are adjacent but distinct. | Hold pending a profiled hot Hatrie caller, exact NULL and aggregate parity, and stable matched local controls. Do not port the upstream API or treat its mixed aggregate results as local performance evidence. No exact Hatrie attempt or matched timing exists. |"""

ADOPTION_COLUMN_BLOCK_CP4857 = """| column-block-borrowed-values | FTS-244 | held | CP4857 | Updated draft Tantivy #3402 returns typed column blocks and `LoadedValues`, reuses stale block buffers without caller clearing, and counts missing values once per block for selected metrics. Hatrie's SQL aggregate paths still read selected values through stateless `ColumnarBatch.Value` per row; FTS-253 is the separate whole-column metadata path. The upstream 336-benchmark comparison reports -3.7% overall with repeatable +7%/+4% terms-with-histogram regressions. Hold for a profiled local caller, exact NULL/aggregate parity, and stable controls; no exact Hatrie attempt or matched timing exists. |"""

CP4857_CLEANUP_PENDING = """## CP4857 source-inventory validation — 2026-12-30

- Resume preflight fetched the verified `origin/master`: `HEAD == FETCH_HEAD == origin/master` at `177550045522c18cb52b5a631fcc5c2fca544c28`, zero ahead/behind, only local `master`. The worktree and index were clean; 27 previously classified ignored roots remain preserved. No non-ignored stray files were present.
- The first baseline `make -s test-fts-source-catalog-update` failed before source edits because its completed CP4855 full-plan fixture replayed against the later crosswalk total and could not find the historical `Adding 254 supplementary FTS IDs...` anchor. Immediate `optimization-tmp-current-status` returned total 0; the worktree remained clean. Removed that obsolete replay while retaining CP4855 receipt-recognition checks. The rerun passed, and its immediate temp audit returned total 0 and `remaining: []`.
- One post-edit updater self-test failed before catalog writes because a new CP4857 crosswalk assertion expected a phrase absent from the evidence text. The immediate owned-temp audit returned total 0; the assertion now checks the recorded per-block missing-value wording.
- A following updater self-test also stopped before catalog writes because its benchmark assertion expected `+7% full`, while the detailed source text records the five-run confirmation as `about +7% and +4%`. Immediate owned-temp status again returned total 0; the assertion now checks that exact confirmed-regression phrase.
- A third assertion stopped the updater self-test because the cleanup check expected the word `stale`, while the note calls the replay obsolete. The immediate owned-temp audit was total 0; the assertion now matches the documented obsolete-replay wording.
- The first read-only CP4857 plan exposed a malformed Makefile replacement that duplicated `FTS_SOURCE_SCREEN`; it was not applied. The updater now replaces only the old `cp4855` token, and the plan is being rechecked before apply.
- Baseline FTS parser tests passed 15 cases; FTS map and crosswalk passed 255/255; catalog-adoption tests passed 8 cases; the full ledger reconciled 1,090 IDs, zero unmapped, 1,369 edges, and 1,094 mechanisms (589 represented, 266 excluded, 239 held), zero unresolved and zero eligible; the inspiration audit passed 652 primary IDs; benchmark Markdown validation passed. Each target's immediate owned-temp audit returned total 0 and `remaining: []`.
- Current GitHub metadata confirms Tantivy PR #3402 is open and draft, updated 2026-12-29 21:04 UTC, head `379b02949773a0d53691fb16b1d84d17618e8047`, based on `paul.masurel/sorted-docs` and stacked on #3394. The source returns typed full/optional/multivalued block results and loaded values, avoids caller-side buffer clears (reported 10–16% slower on full columns), and adds block-level missing-value handling for selected metrics. Its signature changes and last-digit rounding exception remain upstream compatibility notes, not an acceptable Hatrie contract change.
- The updated 336-benchmark, best-of-three alternating Apple-silicon comparison reports -3.7% overall, metrics -12.6%, terms -0.3%, multi_terms -2.3%, range/histogram -1.8%, and filter -3.2%. Follow-up alternating runs confirmed terms-with-histogram regressions around +7% full and +4% multivalue. A dense composite_histogram outlier did not reproduce; filter_agg changed with build placement. No Hatrie result is inferred.
- Local owners are `ColumnarBatch.Value`, `sqlColumnarNumericAggregate.add`, and the columnar group aggregation loops. They use per-row nullable reads; no matching mutable fetch-then-get accessor or typed block result exists. FTS-253's whole-column metadata aggregation is adjacent but different. No exact FTS-244 Hatrie attempt, failed candidate, or matched timing exists. Keep FTS-244 held pending a profiled hot caller, exact NULL/aggregate parity, and stable matched controls. No Hatrie code, contract, behavior, parity test, or candidate benchmark changed.
- Final post-edit validation passed: updater self-test; FTS map and crosswalk 255/255; adoption tests 8/8; 1,090 IDs, zero unmapped, 1,369 edges, 1,094 mechanisms (589 represented, 266 excluded, 239 held), zero unresolved, zero eligible; inspiration 652 primary IDs; and benchmark Markdown validation. Every immediate owned-temp audit returned total 0 and `remaining: []`.
- Source commit publication and completion receipt remain pending."""

PENDING_CP5219 = "- [ ] Screen the next unreviewed production mechanism; reconcile current source status, Hatrie ownership and callers, cross-catalog overlap, prior failures, and performance evidence before considering implementation."
CP5219_PREVIOUS_HEADING = "## CP5219 — next distinct current Redpanda or FTS/Tantivy source screen"
CP5219_HEADING = "## CP5219 — Tantivy PR #3408 interleaved DenseUuid sort screen — 2027-01-01"

FTS_057_CP5219 = """| FTS-057 | Tantivy 0.27 generates per-segment tie-breaker fast fields with consecutive values from a random offset, preserved across merges. Open draft PR [#3395](https://github.com/quickwit-oss/tantivy/pull/3395) generalizes the tie-breaker to opt-in 32/128-bit SequentialId fields. Open draft PR [#3401](https://github.com/quickwit-oss/tantivy/pull/3401) adds generated 128-bit DenseUuid document IDs stored as per-field `(id_start, num_docs)` ranges. Open draft PR [#3408](https://github.com/quickwit-oss/tantivy/pull/3408), updated 2026-12-31 10:46 UTC at head `9d3b883b41c5291893b48f858b50415955cac0f8` (two commits, 41 files, +2,202/-61; based on main `9a9b7e4510e9729c704e8127f9bb4c645fc1f173`), builds on #3401 and adds interleaved `sort_by_field` support with `group_starts: Vec<u128>` and RLE `DenseUuidRun { group_id, is_alive, run_len }`. Stacked merges use an O(runs) path; deleted and shuffled mappings are re-encoded in one pass, with per-group range rejection and a `DenseUuidCursor` for sorted/batch reads. The PR body reports eight focused and 1,369 library tests passing, but current-head GitHub run #52950654528 failed `test-all` and stable compilation with E0308 at `src/query/term_query/term_weight.rs:129:26`; `test-none` and `test-quickwit` were cancelled. No comparative performance benchmark is reported. | Hatrie's `TokenPostingsIndex.MatchRankedInto` orders by descending score and then ascending row ID. There is no segment-backed FTS fast field, generated segment ID, interleaved field-sort/merge owner, or non-test ranked-index caller. `SQLDecimal128` is signed decimal arithmetic/RowBinary, not generic U128 fast-field storage. | CP5219 refreshes the existing FTS-057 generated-ID mechanism with #3408's RLE representation and interleaved sorting. No exact Hatrie implementation, failed candidate, or matched timing exists; the closed CH-U48 WAND A/A schedule is a different owner and was not reused. The current upstream compile/test failure is recorded as source-side evidence, not a Hatrie result. Direct transfer adds schema, query, sort, and merge behavior and generated ranking ties would replace Hatrie's established row-ID tie order. Keep excluded; no source ID or mechanism is added. No Hatrie code, API, contract, or behavior changed. |"""

FTS_057_CROSSWALK_CP5219 = """| FTS-057 | `CH-U48` owns ranked FTS but has no segment-generated tie-breaker; `CH-U18` is primary-key mark pruning, not a sort key. | `CH-048` has typed predicate kernels, not per-segment FTS sort fields. | `CH-25`/`CH-26` own token postings; neither adds a generated sort field or segment merge. | `T218` is an ordered TREE index, not a generated per-segment FTS tie-breaker. | None: Hatrie has no local FTS segment-sort owner. | CP5219 refreshes FTS-057 from open draft Tantivy #3408 at head `9d3b883b41c5291893b48f858b50415955cac0f8`. The follow-up adds an RLE group/run representation for interleaved DenseUuid sorting and merge remapping; its PR body reports tests, but current-head CI fails stable compilation and `test-all` with E0308 in `term_weight.rs:129`, while two other jobs are cancelled. It supplies no comparative performance benchmark. Hatrie has no generated segment ID or interleaved segment-sort owner; `MatchRankedInto` preserves score-descending and row-ID-ascending order. No exact local attempt or timing exists; the CH-U48 WAND A/A closure is unrelated. | Keep FTS-057 excluded: the feature introduces schema/query/sort/merge behavior and generated ranking ties change current ordering. FTS-223/224 and the closed WAND schedule remain separate. No source ID or mechanism is added. |"""

ADOPTION_GENERATED_RANKING_CP5219 = """| generated-ranking-ties | FTS-057 | excluded | CP5219 | Tantivy #3408 adds RLE interleaved DenseUuid sorting and merge remapping, stacked on generated-ID work. Current-head CI run #52950654528 fails stable compilation and `test-all` with E0308 in `term_weight.rs:129`; other test jobs were cancelled. No comparative benchmark is reported. Hatrie has no segment-backed generated-ID owner, and generated tie values would change its row-ID tie order. No exact local attempt or timing; keep excluded without adding an ID. |"""

CP5219_CLEANUP_PENDING = """## CP5219 source-inventory validation — 2027-01-01

- Resume preflight fetched `origin/master` at `54db8d51d51007242b56d250bdbba69b96738196`; `HEAD == FETCH_HEAD == origin/master`, zero ahead/behind, only local `master`, and a clean index/worktree. The previously classified ignored local paths remain preserved.
- Baseline updater/receipt self-tests, FTS map, crosswalk and inspiration tests, adoption tests, global reconciliation, and benchmark Markdown validation passed in 5.46 seconds total at FTS 262/262, 1,099 IDs, zero unmapped, 1,379 edges, 1,103 mechanisms (590 represented, 270 excluded, 243 held), zero eligible. Every immediate owned-temp audit returned total 0 and `remaining: []`.
- Test-first CP5219 updater self-test failed before catalog writes as expected because `source_edits_cp5219` was not implemented yet (`NameError`); the immediate temp audit returned total 0 and `remaining: []`.
- The first implementation self-test stopped before fixture writes because several evidence assertions expected wording or line breaks that did not match the source cells, and the adoption summary omitted the current CI run ID. The assertions and row evidence were reconciled to the fetched source; the immediate temp audit returned total 0 and `remaining: []`.
- The next self-test stopped in the temporary fixture with `UnboundLocalError` because `ROOT` was not declared global in the CP5219 fixture test. The declaration was added; the rerun passed and its immediate temp audit returned total 0 and `remaining: []`.
- The first live read-only plan stopped before writes because the pending-line anchor used by the initial updater draft was absent from current `GOAL_PROGRESS.md`. It now replaces the existing CP5219 heading directly; the immediate temp audit returned total 0 and `remaining: []`.
- The next read-only plan exposed an extra blank line from inserting a second heading above the existing section. No apply occurred; the updater now replaces the existing heading, and the immediate temp audit returned total 0 and `remaining: []`.
- The first post-edit full updater gate stopped in the historical CP5218 fixture because the newer CP5219 crosswalk summary had replaced CP5218's prior anchor. No catalog file was written by the self-test; its immediate temp audit returned total 0 and `remaining: []`. The fixture now seeds CP5217-era crosswalk and Makefile inputs before replaying CP5218.
- Current GitHub metadata records open draft Tantivy PR #3408, updated 2026-12-31 10:46:37 UTC at head `9d3b883b41c5291893b48f858b50415955cac0f8` (two commits, 41 files, +2,202/-61). It builds on #3401 and adds an RLE DenseUuid group/run layout, interleaved sort support, merge remapping, range rejection, and cursor-based batch reads. No comparative benchmark is reported.
- Current-head workflow run #52950654528 failed stable compilation and `test-all` at `src/query/term_query/term_weight.rs:129:26`: `callback(&[scorer.doc()])` supplied `&[u32; 1]` where `StrictlySortedU32Slice<'_>` was expected. `test-none` and `test-quickwit` were cancelled. The PR body reports focused and library test passes, which do not resolve the current failed run.
- Hatrie's `TokenPostingsIndex.MatchRankedInto` orders scores descending and row IDs ascending. No non-test ranked caller, segment-backed fast field, generated segment ID, or interleaved segment-sort/merge owner exists. No exact Hatrie attempt, failure, or matched timing was found; closed CH-U48 WAND A/A evidence is unrelated and was not reused. Keep FTS-057 excluded; do not infer a Hatrie gain or alter ordering/schema/query behavior. No Hatrie code, test, contract, or behavior changed; no local candidate timing ran.
- Post-edit updater and full catalog gates passed at 2027-01-01 10:41 SGT in 6.99 seconds; immediate owned-temp audits after each target returned total 0 and `remaining: []`. Source publication and completion receipt remain pending."""


def adoption_snapshot_cp5219(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,099 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 216/216, and supplementary FTS 262/262. It found zero unmapped
IDs, 1,379 source-to-mechanism edges, and 1,103 distinct mechanisms:
590 represented, 270 excluded, 243 held, zero unresolved, and zero
eligible. CP5219 refreshes existing FTS-057 from current draft Tantivy
#3408 evidence; it adds no ID or mechanism and leaves the global eligible
count at zero. Keep generated-ID sorting excluded because Hatrie has no
matching segment owner and the feature changes ordering/schema behavior.
See CP5219 in `GOAL_PROGRESS.md`."""


BENCHMARK_SECTION_CP5219 = """<a id="cp5219-source-screen-tantivy-pr-3408-interleaved-denseuuid-sort-2027-01-01"></a>
## CP5219 source screen: Tantivy PR #3408 interleaved DenseUuid sorting — 2027-01-01

Current GitHub metadata records [Tantivy PR #3408](https://github.com/quickwit-oss/tantivy/pull/3408) as open and draft, updated 2026-12-31 10:46:37 UTC at head `9d3b883b41c5291893b48f858b50415955cac0f8`, based on main `9a9b7e4510e9729c704e8127f9bb4c645fc1f173`. It is stacked on #3401. Its second commit adds interleaved `sort_by_field` support using `group_starts: Vec<u128>` and RLE `DenseUuidRun { group_id: u16, is_alive: bool, run_len: u32 }`. Stacked merges use an O(runs) fast path; deleted and shuffled mappings use one-pass remapping. Reads reject groups by ID range and use `DenseUuidCursor` for sorted/batch access. Sort keys use a packed group-rank/offset with exact fallback for overlapping groups, and `.uuid` deserialization checks capacity/arithmetic. The PR body reports eight focused tests and 1,369 library tests passed, but that is not the current CI result.

Current-head workflow run [#52950654528](https://github.com/quickwit-oss/tantivy/actions/runs/52950654528), created 2026-12-31 10:46:42 UTC, concluded failure. `test-all` and stable compilation failed with Rust E0308 at `src/query/term_query/term_weight.rs:129:26`: `callback(&[scorer.doc()])` passed `&[u32; 1]` where `StrictlySortedU32Slice<'_>` was expected. `test-none` and `test-quickwit` were cancelled. This is a source-side failure; no Hatrie candidate was built or tested. The PR gives no comparative performance benchmark.

Hatrie's closest ranked owner is `TokenPostingsIndex.MatchRankedInto`, which orders by descending score and then ascending row ID. There is no segment-backed FTS fast field, generated segment ID, interleaved sort/merge owner, or non-test ranked caller. `SQLDecimal128` is signed decimal arithmetic/RowBinary, not a generic U128 fast field. FTS-223/224 are adjacent U128 dependencies, not local generated-ID support. No exact FTS-057 Hatrie implementation, failed candidate, or matched timing exists; the closed CH-U48 WAND A/A schedule is a different owner and was not reused.

Keep the source pattern under existing FTS-057 and excluded from direct Hatrie transfer. It adds schema, query, sort, and merge behavior, and using generated values for ranked ties would change Hatrie's established row-ID tie order. No source ID or mechanism is added. No Hatrie code, parity test, API, contract, or behavior changed; no local benchmark or candidate timing ran."""


def adoption_snapshot_cp4857(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,090 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 214/214, and supplementary FTS 255/255. It found zero unmapped
IDs, 1,369 source-to-mechanism edges, and 1,094 distinct mechanisms:
589 represented, 266 excluded, 239 held, zero unresolved, and zero
eligible. CP4857 refreshes existing FTS-244 with Tantivy #3402's updated
draft results; it adds no source ID or mechanism and leaves the global
eligible count at zero. The block-result API has no direct Hatrie owner;
keep the possible private SQL adaptation held pending a profiled caller,
parity, and stable matched controls. See CP4857 in `GOAL_PROGRESS.md`."""

BENCHMARK_SECTION_CP4857 = """<a id="cp4857-source-screen-tantivy-pr-3402-updated-column-block-results-2026-12-30"></a>
## CP4857 source screen: updated Tantivy PR #3402 column-block results — 2026-12-30

Current GitHub metadata records [Tantivy PR #3402](https://github.com/quickwit-oss/tantivy/pull/3402) as open and draft, updated 2026-12-29 21:04 UTC at head `379b02949773a0d53691fb16b1d84d17618e8047`, based on `paul.masurel/sorted-docs` and stacked on #3394. This refreshes existing FTS-244; it does not add an ID. The changed abstraction removes `ColumnBlockAccessor`: `ValueSource::load_block` returns a typed `DocValueBlock` (`Full`, `Optional`, or `Multivalued`), while `load_values` returns present values and the number of documents with no value. Reusable buffers retain stale contents on entry, with each source clearing or overwriting the buffers it uses; the PR reports caller-side clearing is 10–16% slower on full columns. For metrics with missing values, `stats`, `extended_stats`, and `percentiles` account for missing once per block; string cardinality tracks missing presence without a fake term ordinal. `Dictionary::sorted_ords_to_term_cb` is marked inline because the other changes made small multi_terms requests up to 20% slower. The PR states that results are expected to remain unchanged except for rounding in the last digits of stats/extended_stats with missing values. `ValueSource::load_block` changes signature, which is an upstream API change and is not acceptable as a Hatrie contract change.

The PR reports 336 `agg_bench` cases, best of three alternating runs per binary on Apple silicon, comparing this head with stacked #3394. Its geometric-mean change is -3.7% overall: metrics -12.6%, terms -0.3%, multi_terms vs nested -2.3%, multi_terms with a 1% term query -1.8%, range/histogram -1.8%, and filter -3.2%. By column shape, full/dense/sparse/multivalue are -1.0%/-5.0%/-7.6%/-2.0%. Largest reported changes are sparse `percentiles_f64_with_missing` 8.26 to 1.46 ms (-82%), `extendedstats_f64_with_missing` 3.51 to 1.25 ms (-64%), and `stats_f64_with_missing` 2.80 to 1.19 ms (-57%). The PR also reports `terms_zipf_1000_with_histogram` slower by 8% full and 4% multivalue; five more alternating runs confirmed about +7% and +4%. Dense `composite_histogram` was 28% slower in one noisy run and showed no difference over five follow-ups. `filter_agg` changed with build placement; an earlier build was 10% slower on that group and up to 35% slower on `filter_agg_all_query_count_agg`. No full test-suite results are supplied in the updated body. All of these measurements are upstream results, not Hatrie measurements.

Hatrie's `ColumnarBatch.Value` returns a stateless per-row logical value across plain and encoded columns. The SQL numeric aggregate and columnar grouped aggregate paths call it for selected rows; NULLs are handled per row. They do not expose Tantivy's mutable fetch-then-get accessor, and the local grouping block size alone does not provide a typed block-value result. FTS-253's whole-column COUNT/MIN/MAX metadata path is already represented but is not the same block-level missing-value optimization. No exact FTS-244 local attempt, failure, or matched timing exists.

Keep FTS-244 held. A private local candidate would first need a named profiled caller, exact NULL/count/aggregate parity, and stable matched controls for full, sparse, multivalue, and missing-value workloads. Preserve existing Hatrie API and SQL behavior; do not transplant the upstream signature or infer a local gain from the mixed benchmark.
"""

FTS_256_SORTEDSET_WRITE_CP4858 = """| FTS-256 | Open, non-draft Lucene PR [#17219](https://github.com/apache/lucene/pull/17219), created 2026-12-29 03:47 UTC and updated 03:48:59 UTC, avoids buffering multi-valued `SortedSetDocValues` ordinals while writing the `Lucene90DocValuesConsumer` address table. The adapter uses `docValueCount()` for the count and calls `nextOrd()` only when the consumer needs each value, avoiding an intermediate ordinal array and unnecessary global-ordinal mapping during merges without changing the on-disk format. On a 33.3M-document Wikipedia index with 27 segments and 133.3M ordinals in `Date.sortedset`, four interleaved separate-JVM JDK 25 rounds report merge CPU 15.42s→11.78s (-23.6%), flush CPU 8.20s→6.75s (-17.7%), and all 24 DocValues fields 100.47s→96.10s (-4.4%). The PR body supplies no test-run record; metadata showed zero comments, reviews, or inline threads. These are Lucene results, not Hatrie measurements. | Hatrie's `ColumnarBatch` is an in-memory row-aligned SQL representation with logical `Value` reads, dictionary codes, and offset-based list values; it has no persisted multi-valued sorted-set DocValues writer or global-ordinal merge consumer. `MergeColumnarParts` materializes a requested logical field row by row and then re-encodes repeated strings; its only call sites are tests. Production `TypedTable` calls to `EncodeRepeatedStrings` build an in-memory batch layout, not an on-disk ordinal stream. | Exclude direct transfer because the matching persistent multi-valued ordinal write/merge owner is absent. FTS-252's batch u64 codec writer, FTS-244's query-time typed block reads, and FTS-012's range-unpack path are adjacent but different stages. No exact FTS-256 Hatrie attempt or matched local timing exists. Reconsider only if a production persistent multi-valued column writer appears, with exact NULL/list/dictionary parity and stable flush plus partial/full-merge controls. No Hatrie code, API, or behavior changed."""

FTS_256_CROSSWALK_CP4858 = """| FTS-256 | No exact Product Idea Gap owner; CH-U16 dictionary encoding is adjacent but does not stream multi-valued sorted ordinals to a writer. | MZ-026 covers in-memory dictionary arrangement/grouping, not a persistent DocValues write or merge path. | No exact Backlog owner for multi-valued sorted-set ordinal writing. | C216 covers whole-column layout selection and C223 mergeable aggregate states; neither owns a persisted ordinal stream. | RPD-204/205 pack and decode numeric wire payloads, not Lucene-style sorted-set values during flush/merge. | Lucene #17219 streams ordinals on demand from `SortedSetDocValues`, avoiding an intermediate array and merge-time global-ordinal mapping. Its four-interleaved-round JDK 25 results report -23.6% merge CPU for `Date.sortedset`, -17.7% flush CPU, and -4.4% across all 24 DocValues fields. Hatrie has no matching persistent multi-valued writer; `MergeColumnarParts` is row-shaped and test-only. FTS-252's numeric codec writer and FTS-244's query-time block accessor are distinct. | Exclude direct transfer because no matching production owner or local measured workload exists. No exact Hatrie attempt or matched timing exists; retain list cardinality, NULLs, dictionary order, and disk compatibility if a corresponding writer is introduced. |"""

FTS_257_NOOP_WORD_FST_CP4859 = """| FTS-257 | Open, non-draft Meilisearch PR [#6770](https://github.com/meilisearch/meilisearch/pull/6770), head `2325f065bfb2ab6dc383cd570c4df838d0bb0513`, fixes a v1.59.0 case where an unchanged vocabulary rebuilt the word FST. `compute_word_fst` returns when the word delta is empty; prefix-database updates remain separate so document IDs can change while the vocabulary stays stable. The PR adds tests for unchanged vocabulary and prefix-document updates, but reports no comparative timing or test-run result. It was last updated 2026-12-15; there are no formal reviews or review threads and one general comment asks whether formatting changes are needed. | Hatrie's `TokenPostingsIndex.Upsert` is a row-local in-memory update. After tokenization and term-ID lookup it returns when term IDs, optional phrase sequence, and optional ranking values match the stored row. There is no persisted word FST or full-vocabulary rebuild stage; no higher-level non-test caller of the constructor was found. `EncodeRepeatedStrings` builds transient SQL batch dictionaries, a different lifecycle. | Exclude direct transfer because Hatrie has no persistent word-dictionary/indexer rebuild path or production caller. FTS-019's token postings and FTS-021's prefix sidecar are adjacent but have different owners; CH-U48, TT-024, and CH-26 cover opt-in ranking/phrase/posting APIs. No exact FTS-257 Hatrie attempt, dedicated repeated-Upsert measurement, or matched local timing exists. |"""

FTS_257_CROSSWALK_CP4859 = """| FTS-257 | No exact Product Idea Gap owner; CH-U48 is an opt-in ranked postings API, not persistent vocabulary rebuilding. | TT-024 maintains opt-in SQL text prefix/phrase postings, not a word FST rebuild lifecycle. | CH-26 adds phrase/proximity behavior over text postings, not unchanged-vocabulary FST maintenance. | No exact Round 2 word-dictionary rebuild owner was found. | No exact Redpanda word-FST or full-text indexer owner was found. | Meilisearch #6770 skips word-FST rebuilds for an empty vocabulary delta while still updating prefix document IDs. Hatrie's row-local `TokenPostingsIndex.Upsert` returns early for an identical normalized row; no persistent word FST or higher-level non-test caller exists. FTS-019 and FTS-021 are adjacent token-posting and prefix-search owners. The PR reports two tests but no comparative performance or test-run result. | Exclude direct transfer: the whole-index rebuild owner is absent, and no current Hatrie caller or matched workload exists. No exact local attempt or measurement exists. |"""

ADOPTION_NOOP_WORD_FST_CP4859 = """| no-op-word-fst-rebuild | FTS-257 | excluded | CP4859 | Meilisearch #6770 skips rebuilding its persistent word FST when the vocabulary delta is empty, while separately updating prefix document IDs for changed documents. Hatrie has no persisted word FST rebuild path; `TokenPostingsIndex.Upsert` changes one in-memory row and returns when its normalized terms and optional derived state are unchanged. FTS-019 and FTS-021 are adjacent owners. No higher-level caller, exact local attempt, or matched timing exists. |"""

CP4859_CLEANUP_PENDING = """## CP4859 source-inventory validation — 2026-12-30

- Resume preflight fetched verified `origin/master` at `26eab098f1a26bc89ed0bd7092abf92a2b984fa6`; `HEAD == FETCH_HEAD == origin/master`, zero ahead/behind, and only local `master`. No staged, modified, or non-ignored untracked paths were present; 27 previously classified ignored roots remain preserved.
- Baseline `make -s test-ch025-token-postings` passed (`hatrie_cache/hat/hatDataStructure`, package time 0.066s, command wall time 0.53s). Its immediate owned-temp audit returned total 0 and `remaining: []`.
- Test-first updater gate: `make -s test-fts-source-catalog-update` failed with the expected `NameError: source_edits_cp4859 not defined` before catalog writes. The immediate owned-temp audit returned total 0 and `remaining: []`.
- The first implemented CP4859 self-test stopped before catalog writes because its assertion expected `no comparative performance` while the source row correctly says `no comparative timing`; the immediate owned-temp audit returned total 0 and `remaining: []`. The assertion now matches the row's exact wording.
- A follow-up CP4859 updater self-test stopped before catalog writes on its benchmark-evidence assertion; its immediate owned-temp audit returned total 0 and `remaining: []`. The gate is being split into exact edit-shape, source, and performance-evidence checks so the failing condition is explicit.
- The split CP4859 benchmark test showed that it expected the contiguous phrase `no comparative performance measurement`, while the prose says `no test-run result or comparative performance measurement`; the immediate audit was total 0 and `remaining: []`. The assertion now checks the actual phrase.
- A CP4859 cleanup-evidence assertion expected `No exact Hatrie FTS-257 attempt`, while the note says `no exact FTS-257 Hatrie attempt`; no catalog writes occurred and the immediate audit returned total 0. The assertion now matches the recorded wording.
- The first CP4859 publication-receipt attempt stopped before writing because its pending-item constant used a newer heading/body than the still-open CP4859 block in `GOAL_PROGRESS.md`. Immediate owned-temp audit returned total 0 and `remaining: []`; the constant now matches the saved block exactly, and the updater self-test covers its apply/receipt transition.
- The updater self-test now keeps CP4858 receipt recognition but retires its full-apply replay because the live catalog has advanced; CP4859 owns the current full apply/verify/receipt fixture. This prevents a stale replay from trying to restore CP4858 counts after the next screen.
- The first CP4859 plan invocation supplied `2026-12-30 10:07 SGT`; the updater rejected the timezone suffix before writes because `--snapshot-at` accepts `YYYY-MM-DD HH:MM` in Asia/Singapore. Immediate owned-temp audit returned total 0 and `remaining: []`. Retry with `2026-12-30 10:07`.
- Current GitHub metadata records Meilisearch PR #6770 as open and non-draft at head `2325f065bfb2ab6dc383cd570c4df838d0bb0513`, created 2026-12-02 and last updated 2026-12-15. Its body says an empty vocabulary delta skips word-FST rebuilding while prefix document IDs still update. It adds two tests but supplies no test-run record or comparative benchmark. No formal review or review threads were returned; one general comment asks whether formatting needs changes.
- Hatrie's `TokenPostingsIndex.Upsert` mutates one in-memory row and returns early when normalized term IDs, phrase bytes, and ranking data are unchanged. The repository has no persisted word FST or full-vocabulary rebuild stage and no higher-level non-test constructor caller. The focused existing test passed; no exact Hatrie FTS-257 attempt or matched timing exists. FTS-019, FTS-021, CH-U48, TT-024, and CH-26 are adjacent but distinct.
- Exclude direct transfer because the persistent rebuild owner and production caller are absent. No Hatrie implementation, API, contract, behavior, or candidate benchmark changed.
- Final catalog validation and publication receipt remain pending."""

BENCHMARK_SECTION_CP4859 = """<a id="cp4859-source-screen-meilisearch-pr-6770-unchanged-word-fst-rebuild-2026-12-30"></a>
## CP4859 source screen: Meilisearch PR #6770 unchanged-vocabulary word-FST rebuild — 2026-12-30

As checked on 2026-12-30, [Meilisearch PR #6770](https://github.com/meilisearch/meilisearch/pull/6770) is open and non-draft at head `2325f065bfb2ab6dc383cd570c4df838d0bb0513`, created 2026-12-02 and last updated 2026-12-15. It fixes a v1.59.0 case that rebuilt the word dictionary when no vocabulary changed. `compute_word_fst` now returns when `WordDelta.added_or_deleted_words()` is empty. Prefix-database work is separated so it can still update prefix document IDs when existing words gain documents. The PR adds tests for unchanged vocabulary and prefix-document updates. Its body reports no test-run result or comparative performance measurement. The current metadata has no formal reviews or review threads and one general comment asking whether formatting changes are needed.

Hatrie's nearest FTS owner is the opt-in `TokenPostingsIndex`. `Upsert` tokenizes and resolves term IDs, then returns without rewriting the row when the stored IDs, optional phrase sequence, and optional ranking values match. The data structure is an in-memory row-to-term map plus postings; it does not persist a word FST or rebuild the full vocabulary. Only constructor wrappers and type methods appear in non-test files; no higher-level non-test constructor caller was found. `ColumnarBatch.EncodeRepeatedStrings` builds transient SQL batch dictionaries and is unrelated to a persistent FTS term index. The existing `test-ch025-token-postings` target passed in 0.53s wall time; it does not establish a performance result for this Meilisearch mechanism.

The five catalog screen found no exact Product Idea Gap, Engine, Backlog, Round 2, or Redpanda owner. CH-U48 ranked postings, TT-024 SQL text/prefix postings, and CH-26 phrase/proximity indexing are adjacent but distinct. FTS-019 token postings and FTS-021 prefix search also remain separate. No exact FTS-257 Hatrie attempt, dedicated repeated-Upsert benchmark, or matched local timing exists.

Exclude direct transfer because Hatrie has no persistent word-FST rebuild lifecycle or higher-level production caller. No Hatrie code, public API, contract, or behavior changed.
"""

ADOPTION_SORTEDSET_ORDINAL_STREAM_CP4858 = """| sortedset-ordinal-streaming-write | FTS-256 | excluded | CP4858 | Lucene #17219 defers multi-valued `SortedSetDocValues` ordinal reads until the consumer asks for them, avoiding an intermediate buffer and merge-time global-ordinal mapping. Hatrie has no persisted multi-valued sorted-set writer; `MergeColumnarParts` is a row-materializing test-only utility, while `TypedTable.EncodeRepeatedStrings` builds an in-memory layout. FTS-252 and FTS-244 are different codec and query-read stages. No exact local attempt or matched Hatrie timing exists. |"""

CP4858_CLEANUP_PENDING = """## CP4858 source-inventory validation — 2026-12-30

- Resume preflight fetched verified `origin/master` at `d58d39bb211a678ca44dd15b599995757da8c98d`; `HEAD == FETCH_HEAD == origin/master`, zero ahead/behind, and only local `master`. No staged, modified, or non-ignored untracked paths were present; 27 classified ignored roots remain preserved.
- Test-first source screen: `make -s test-columnar-vertical-merge` passed in 3.1 seconds. Its immediate `optimization-tmp-current-status` audit returned total 0 and `remaining: []`. This covers the nearest row-shaped merge behavior; all `MergeColumnarParts` call sites found are tests.
- The first updater self-test after adding the CP4858 regression gate failed as expected because `source_edits_cp4858` was not implemented yet. It failed before catalog writes; the immediate temporary inventory returned total 0 and `remaining: []`.
- The next combined updater self-test stopped in the legacy CP4857 fixture because that replay expected the Make default to be `cp4855` but inherited the newly selected `cp4858` default. No catalog apply occurred; the immediate temp audit returned total 0. The CP4857 fixture now seeds its isolated Makefile to the historical default before replay.
- A CP4858 source-row self-test stopped before catalog writes because its assertion expected plain `Lucene PR #17219`, while the table stores the linked form `Lucene PR [#17219]`. The immediate owned-temp audit returned total 0; the assertion now checks the actual linked title.
- The FTS crosswalk-denominator self-test also stopped before catalog writes because the assertion read `Edit.old`, while replacement anchors are stored in `Edit.anchor`. The immediate temp audit returned total 0; the assertion now checks the correct field.
- The first full `verify-fts-catalog-crosswalk` run found the title still ended at FTS-255 after FTS-256 was added. The verifier stopped with `FTS-001 through FTS-255 in order`; the immediate owned-temp audit returned total 0. The CP4858 updater now advances the crosswalk range and global supplementary totals together.
- After that fix, the updater self-test stopped in its historical CP4857 replay because the current FTS summary is already superseded by CP4858. No catalog writes occurred and the immediate owned-temp audit returned total 0. CP4857 receipt recognition remains covered; the stale replay is removed, while CP4858 retains its full apply/verify/receipt fixture.
- Current GitHub metadata records Lucene PR #17219 as open and non-draft, created 2026-12-29 03:47 UTC and updated 03:48:59 UTC. Its body says `Lucene90DocValuesConsumer` can count with `docValueCount()` and call `nextOrd()` only when values are requested, avoiding a buffered ordinal array and merge-time global-ordinal mapping without changing the file format. It reports four interleaved separate-JVM JDK 25 rounds on 33.3M documents/27 segments/133.3M ordinals: Date.sortedset merge CPU 15.42s to 11.78s (-23.6%), flush CPU 8.20s to 6.75s (-17.7%), all 24 DocValues fields 100.47s to 96.10s (-4.4%). The PR body gives no test-run record; no review or inline threads were returned. Source measurements are not Hatrie results.
- Hatrie's nearest code is `ColumnarBatch` and `MergeColumnarParts`, which reads a complete logical field row by row and re-encodes strings. The only `MergeColumnarParts` calls are tests. `TypedTable.EncodeRepeatedStrings` is an in-memory batch-layout step; `ColumnarListColumn` stores offsets plus values, not sorted-set ordinals on disk. No matching production writer, exact local FTS-256 attempt, or matched local benchmark exists. FTS-252's blockwise u64 codec, FTS-244's query-time typed block access, FTS-012 range unpack, CH-U16/MZ-026 dictionary layouts, C216, and RPD-204/205 are adjacent but distinct owners.
- Exclude direct transfer pending any future production persistent multi-valued writer. Preserve current NULL/list/dictionary semantics and disk compatibility; a future candidate would need parity plus stable flush and partial/full-merge controls. No Hatrie code, API, contract, or behavior changed.
- Final source/catalog validation and publication receipt remain pending."""

def adoption_snapshot_cp4858(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,091 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 214/214, and supplementary FTS 256/256. It found zero unmapped
IDs, 1,370 source-to-mechanism edges, and 1,095 distinct mechanisms:
589 represented, 267 excluded, 239 held, zero unresolved, and zero
eligible. CP4858 adds excluded FTS-256 for Lucene PR #17219's on-demand
multi-valued sorted-set ordinal reads during flush and merge. Hatrie has
no matching persistent writer; the nearest logical row merge is test-only.
See CP4858 in `GOAL_PROGRESS.md`."""


def adoption_snapshot_cp4859(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,092 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 214/214, and supplementary FTS 257/257. It found zero unmapped
IDs, 1,371 source-to-mechanism edges, and 1,096 distinct mechanisms:
589 represented, 268 excluded, 239 held, zero unresolved, and zero
eligible. CP4859 adds excluded FTS-257 for Meilisearch PR #6770's no-op
word-FST rebuild gate. Hatrie has no persistent word-FST rebuild owner;
its nearest in-memory Upsert path is row-local. See CP4859 in
`GOAL_PROGRESS.md`."""


def adoption_snapshot_cp4860(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,093 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 214/214, and supplementary FTS 258/258. It found zero unmapped
IDs, 1,373 source-to-mechanism edges, and 1,097 distinct mechanisms
after merging FTS-229 and FTS-256 and adding the CP4861 restore page.
The totals are 589 represented, 268 excluded, 240 held, zero unresolved,
and zero eligible. RPD-066 covers both replay and restore reservations.
See CP4860a and CP4861 in `GOAL_PROGRESS.md`."""


def adoption_snapshot_cp5217(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,099 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 216/216, and supplementary FTS 262/262. It found zero unmapped
IDs, 1,379 source-to-mechanism edges, and 1,103 distinct mechanisms:
590 represented, 270 excluded, 243 held, zero unresolved, and zero
eligible. CP5217 refreshes existing FTS-244 from the current Tantivy #3402
results and keeps it held; no source ID or mechanism is added. The global
eligible count remains zero. See CP5217 in `GOAL_PROGRESS.md`."""


def adoption_snapshot_cp5218(snapshot_at: str) -> str:
    snapshot = adoption_snapshot_cp5217(snapshot_at)
    snapshot = snapshot.replace(
        "CP5217 refreshes existing FTS-244 from the current Tantivy #3402\nresults and keeps it held; no source ID or mechanism is added.",
        "CP5218 refreshes existing FTS-061 from current Tantivy PR #3406 and keeps both mechanisms excluded; no source ID or mechanism is added.",
    )
    return snapshot.replace("See CP5217 in `GOAL_PROGRESS.md`.", "See CP5218 in `GOAL_PROGRESS.md`.")

BENCHMARK_SECTION_CP4858 = """<a id="cp4858-source-screen-lucene-pr-17219-sortedset-ordinal-streaming-2026-12-30"></a>
## CP4858 source screen: Lucene PR #17219 sorted-set ordinal streaming — 2026-12-30

Current GitHub metadata records [Lucene PR #17219](https://github.com/apache/lucene/pull/17219) as open and non-draft, created 2026-12-29 03:47 UTC and updated 03:48:59 UTC. In `Lucene90DocValuesConsumer`, the `SortedNumericDocValues` adapter currently reads every ordinal into an array in `nextDoc()`, even when only the per-document count is needed to write the address table; during merges it also maps ordinals to global ordinals. The PR delegates the count to `SortedSetDocValues.docValueCount()` and calls `nextOrd()` only when the consumer requests a value. The on-disk format is unchanged.

On a 33.3M-document Wikipedia index across 27 segments, with 133.3M ordinals in `Date.sortedset`, the PR reports four interleaved rounds in separate JDK 25 JVMs: merge `Date.sortedset` CPU time 15.42s to 11.78s (-23.6%), flush CPU time 8.20s to 6.75s (-17.7%), and merge of all 24 DocValues fields 100.47s to 96.10s (-4.4%). No test-run record appears in the PR body. Current issue metadata showed zero comments, submitted reviews, and inline review threads. These are Lucene measurements, not Hatrie results.

Hatrie's `ColumnarBatch` is an in-memory row-aligned SQL representation with logical `Value` reads, dictionary codes, and offset-based list columns. `MergeColumnarParts` materializes each requested logical field row by row and then calls `EncodeRepeatedStrings`; all its in-repository call sites are tests. Production `TypedTable` calls to `EncodeRepeatedStrings` build an in-memory batch layout, not a persisted ordinal stream. Hatrie has no `SortedSetDocValues` writer, multi-valued ordinal buffer, or global-ordinal merge consumer.

Cross-catalog neighbors are CH-U16 and MZ-026 dictionary representations, C216 layout selection, and RPD-204/205 numeric wire codecs; none owns this persistent write path. FTS-252 is blockwise u64 codec serialization and FTS-244 is query-time block reading, also distinct. `test-columnar-vertical-merge` passed on the nearest row-shaped utility, but its tests do not establish a production writer or a local performance result. No exact FTS-256 Hatrie attempt or matched local timing exists.

Exclude direct transfer because no matching production owner or measured Hatrie workload exists. If a persistent multi-valued column writer appears later, require exact NULL/list/dictionary parity and stable flush plus partial/full-merge controls before timing a candidate. No Hatrie code, API, contract, or behavior changed.
"""


def adoption_snapshot_cp4854(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,088 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 213/213, and supplementary FTS 254/254. It found zero unmapped
IDs, 1,367 source-to-mechanism edges, and 1,093 distinct mechanisms:
589 represented, 266 excluded, 238 held, zero unresolved, and zero
eligible. CP4854 adds excluded FTS-254 for Lucene PR #17024's lazy
per-postings-enum bitset and shared frequency-buffer allocation. Hatrie has
no matching block-postings owner or per-enum buffer; the upstream benchmark
does not establish a local gain. See CP4854 in `GOAL_PROGRESS.md`."""


BENCHMARK_SECTION_CP4854 = """<a id="cp4854-source-screen-lucene-pr-17024-lazy-postings-enum-buffers-2026-12-30"></a>
## CP4854 source screen: Lucene PR #17024 lazy postings-enum buffers — 2026-12-30

[Lucene PR #17024](https://github.com/apache/lucene/pull/17024) was open and
non-draft at head `4a9b2bfa03f9bb8e8d4252d5fd8ade0a37d9827a` when checked on
2026-12-30. The patch lazily allocates a `FixedBitSet` only when a full
postings block uses bitset encoding and shares a read-only all-ones frequency
array when the enum does not need frequencies. The PR has one approving review
and follow-up review comments through 2026-12-25; a stale-bot reminder on
2026-12-17 predates that activity. The PR body does not report a full test-suite
run.

The author's separate JMH comparison swaps baseline and patched `lucene-core`
on identical indexes with three forks and five iterations, JDK 25.0.5, a 2 GB heap, and a
shared four-vCPU cloud VM. Keyword sort top-10 latency falls from 1,472 to 796
microseconds for one segment and 1,271 to 878 microseconds for 20 segments
(45.9% and 30.9%). A 64-ID OR falls from 281 to 200 microseconds for one
segment and 2,397 to 2,201 microseconds for 20 segments (28.9% and 8.2%). A
1,024-ID OR falls 4.3% and 12.2%. One dense term regresses 3.8% and 1.9%.
Selected allocation results fall 14.1% to 56.6%. A later wikimedium10m
luceneutil comparison reports `HighTermTitleSort` QPS gains of 9.4% and 11.7%
in two runs (p=0.001 and p=0.002); most other tasks are noisy. These are
upstream results, not Hatrie measurements.

Hatrie's `TokenPostingsIndex` stores a `RoaringBitmap` per token. `MatchAnyInto`
visits those bitmaps directly and creates one temporary union only when a query
contains multiple existing terms. It has no segment-backed `BlockPostingsEnum`,
per-block dense bitset decoder, unused frequency array, or keyword-sort
collector. The sole non-test in-repository constructor call is inside
`NewTokenPostingsIndexWithPhrases`; no higher-level application call site was
found. FTS-039's density strategy changes query-level OR result construction;
FTS-214 concerns dense set-bit iteration. Both are adjacent, not the same
per-enum allocation owner. FTS-039's unchanged-source A/A failure is not
evidence for this mechanism, and no exact local attempt or matched timing
exists.

Record FTS-254 as excluded from direct transfer. No Hatrie code, contract,
behavior, parity test, or candidate benchmark changed. Reconsider only if a
profile identifies a Hatrie path with the same per-query/per-term buffer
lifetime; require exact parity and stable same-workload controls before timing
or implementation.
"""


CP4854_CLEANUP_PENDING = """## CP4854 source-inventory validation — 2026-12-30

- Resume preflight fetched verified `origin/master`: `HEAD == FETCH_HEAD == origin/master`, zero ahead/behind, only local `master`; worktree and index have no staged, modified, or nonignored untracked files. The 27 ignored roots are the previously reviewed recovery helpers/evidence and generated Svelte outputs/dependencies; they remain preserved and ignored.
- The first test-first `make -s test-fts-source-catalog-update` failed before catalog writes because its obsolete CP4852 full-plan fixture replayed against the CP4853-published crosswalk anchor. No files changed. The immediate `optimization-tmp-current-status` audit was total 0; `find /tmp -maxdepth 1 -name 'hatrie-fts-source-*' -print` was empty. The stale historical replay is removed from the self-test and current CP4854 gets the full apply/verify/receipt fixture.
- The first read-only CP4854 plan would have replaced the CP4853 cleanup section and removed its detailed failure record. It was not applied; the reviewed updater now inserts CP4854 ahead of CP4853 and keeps the earlier evidence intact.
- Two follow-up updater self-tests failed before repository writes: the first found that an already-applied FTS-254 row was inserted again before its line-set correction; the second found that the benchmark sentence anchor did not account for Markdown wrapping. Both runs were followed by `optimization-tmp-current-status` (total 0) and an empty `hatrie-fts-source-*` scan. The updater now line-sets the existing catalog rows and replaces the wrapped benchmark sentence.
- Baseline FTS updater self-test: failed for the stale fixture above. Baseline FTS idea audit self-test passed 15 cases; FTS map 253/253; FTS crosswalk 253/253; inspiration audit self-test passed 12; adoption tests passed 8; global ledger reconciled 1,087 IDs, zero unmapped, 1,366 edges, 1,092 mechanisms (589 represented, 265 excluded, 238 held), zero unresolved/eligible; benchmark Markdown validation passed. Each target was followed by an owned-temp audit with total 0 and `remaining: []`.
- Lucene PR #17024 is open, non-draft, and at head `4a9b2bfa03f9bb8e8d4252d5fd8ade0a37d9827a`. Its JMH results show 30.9–45.9% lower keyword-sort latency, 8.2–28.9% lower 64-ID-OR latency, 14.1–56.6% fewer allocations in selected workloads, and a 1.9–3.8% dense-single-term latency regression. Hatrie's `TokenPostingsIndex` uses in-memory Roaring bitmaps with no block-postings enum or per-enum frequency buffer. FTS-039 and FTS-214 are adjacent but different. Add FTS-254 as excluded; no exact local attempt or matched timing exists.
- Final catalog validation, exact temp cleanup, source commit publication, and completion receipt remain pending."""


def source_edits_cp4854(snapshot_at: str) -> list[Edit]:
    old_summary = "CP4852 adds represented FTS-253 for Tantivy PR #3077's whole-column aggregate metadata path, already present in Hatrie's SQL executor; CP4853 refreshes existing RPD-002 with Redpanda PR #31615's bounded Iceberg I/O evidence and adds no ID; `verify-fts-catalog-crosswalk` maps 253/253 across the four core catalogs and Redpanda."
    new_summary = "CP4852 adds represented FTS-253 for Tantivy PR #3077's whole-column aggregate metadata path, already present in Hatrie's SQL executor; CP4853 refreshes existing RPD-002 with Redpanda PR #31615's bounded Iceberg I/O evidence and adds no ID; CP4854 adds excluded FTS-254 for Lucene PR #17024's per-postings-enum bitset and shared frequency-buffer allocation, with no matching Hatrie block-postings owner; `verify-fts-catalog-crosswalk` maps 254/254 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 253 patterns reconciled on 2026-12-30.", "Supplementary seed map with 254 patterns reconciled on 2026-12-30."),
        Edit("FTS_PRODUCT_IDEAS.md", "line-set", "| FTS-254 |", FTS_254_LAZY_POSTINGS_ENUM_CP4854),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "| 254 |", "| 253 |"),
        Edit("INSPIRATION_CROSSWALK.md", "replace", old_summary, new_summary),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 253 supplementary FTS IDs gives 1087 audited IDs.", "Adding 254 supplementary FTS IDs gives 1088 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-253)", "## FTS primary-catalog deduplication (FTS-001 through FTS-254)"),
        Edit("INSPIRATION_CROSSWALK.md", "line-set", "| FTS-254 |", FTS_254_CROSSWALK_ROW_CP4854),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4854(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "line-set", "| lazy-postings-enum-buffers |", ADOPTION_LAZY_POSTINGS_ENUM_CP4854),
        Edit("BENCHMARK.md", "append", "## CP4854 source screen:", BENCHMARK_SECTION_CP4854),
        Edit("BENCHMARK.md", "replace", "A repository-wide Go-source search found no non-test constructor\ncaller.", "The sole non-test in-repository constructor call is inside\n`NewTokenPostingsIndexWithPhrases`; no higher-level application call site was\nfound."),
        Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4854 source-inventory validation — 2026-12-30", CP4854_CLEANUP_PENDING, end_marker="## CP4853 source-inventory validation — 2026-12-30"),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4854", old="FTS_SOURCE_SCREEN ?= cp4852"),
    ]


def source_edits_cp4855(snapshot_at: str) -> list[Edit]:
    old_summary = "CP4854 adds excluded FTS-254 for Lucene PR #17024's per-postings-enum bitset and shared frequency-buffer allocation, with no matching Hatrie block-postings owner; `verify-fts-catalog-crosswalk` maps 254/254 across the four core catalogs and Redpanda."
    new_summary = "CP4854 adds excluded FTS-254 for Lucene PR #17024's per-postings-enum bitset and shared frequency-buffer allocation, with no matching Hatrie block-postings owner; CP4855 adds held FTS-255 for Meilisearch PR #6807's lazy query-cache bitmap materialization, pending a distinct cold-restore use/cost and parity screen; `verify-fts-catalog-crosswalk` maps 255/255 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 254 patterns reconciled on 2026-12-30.", "Supplementary seed map with 255 patterns reconciled on 2026-12-30."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-254 |", FTS_255_LAZY_ROARING_MATERIALIZATION_CP4855),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "| 255 |", "| 254 |"),
        Edit("INSPIRATION_CROSSWALK.md", "replace", old_summary, new_summary),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 254 supplementary FTS IDs gives 1088 audited IDs.", "Adding 255 supplementary FTS IDs gives 1089 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "records 227 patterns from\nTantivy, Lucene", "records 255 patterns from\nTantivy, Lucene"),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-254)", "## FTS primary-catalog deduplication (FTS-001 through FTS-255)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-254 |", FTS_255_CROSSWALK_ROW_CP4855),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4855(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| lazy-postings-enum-buffers |", ADOPTION_LAZY_ROARING_MATERIALIZATION_CP4855),
        Edit("BENCHMARK.md", "append", "## CP4855 source screen:", BENCHMARK_SECTION_CP4855),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4854 source-inventory validation — 2026-12-30", CP4855_CLEANUP_PENDING),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4855", old="FTS_SOURCE_SCREEN ?= cp4854"),
    ]


def source_edits_cp4857(snapshot_at: str) -> list[Edit]:
    old_summary = "CP4855 adds held FTS-255 for Meilisearch PR #6807's lazy query-cache bitmap materialization, pending a distinct cold-restore use/cost and parity screen; `verify-fts-catalog-crosswalk` maps 255/255 across the four core catalogs and Redpanda."
    new_summary = "CP4855 adds held FTS-255 for Meilisearch PR #6807's lazy query-cache bitmap materialization, pending a distinct cold-restore use/cost and parity screen; CP4857 refreshes existing FTS-244 with updated Tantivy PR #3402 block-result and missing-value benchmark evidence, retaining its held status and adding no ID; `verify-fts-catalog-crosswalk` maps 255/255 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "line-set", "| FTS-244 |", FTS_244_CP4857),
        Edit("INSPIRATION_CROSSWALK.md", "replace", old_summary, new_summary),
        Edit("INSPIRATION_CROSSWALK.md", "line-set", "| FTS-244 |", FTS_244_CROSSWALK_CP4857),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4857(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "line-set", "| column-block-borrowed-values |", ADOPTION_COLUMN_BLOCK_CP4857),
        Edit("BENCHMARK.md", "append", "## CP4857 source screen:", BENCHMARK_SECTION_CP4857),
        Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4857 source-inventory validation — 2026-12-30", CP4857_CLEANUP_PENDING, end_marker="## CP4856 source-inventory validation — 2026-12-30"),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "cp4857", old="cp4855"),
    ]


def source_edits_cp4858(snapshot_at: str) -> list[Edit]:
    old_summary = "CP4855 adds held FTS-255 for Meilisearch PR #6807's lazy query-cache bitmap materialization, pending a distinct cold-restore use/cost and parity screen; CP4857 refreshes existing FTS-244 with updated Tantivy PR #3402 block-result and missing-value benchmark evidence, retaining its held status and adding no ID; `verify-fts-catalog-crosswalk` maps 255/255 across the four core catalogs and Redpanda."
    new_summary = "CP4855 adds held FTS-255 for Meilisearch PR #6807's lazy query-cache bitmap materialization, pending a distinct cold-restore use/cost and parity screen; CP4857 refreshes existing FTS-244 with updated Tantivy PR #3402 block-result and missing-value benchmark evidence, retaining its held status and adding no ID; CP4858 adds excluded FTS-256 for Lucene PR #17219's sorted-set ordinal streaming during DocValues flush/merge, with no matching Hatrie persistent writer; `verify-fts-catalog-crosswalk` maps 256/256 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 255 patterns reconciled on 2026-12-30.", "Supplementary seed map with 256 patterns reconciled on 2026-12-30."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-255 |", FTS_256_SORTEDSET_WRITE_CP4858),
        Edit("INSPIRATION_CROSSWALK.md", "replace", old_summary, new_summary),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "| [FTS product map](FTS_PRODUCT_IDEAS.md) (supplementary) | 255 |", "| [FTS product map](FTS_PRODUCT_IDEAS.md) (supplementary) | 256 |"),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 255 supplementary FTS IDs gives 1090 audited IDs.", "Adding 256 supplementary FTS IDs gives 1091 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "records 255 patterns from\nTantivy, Lucene", "records 256 patterns from\nTantivy, Lucene"),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-255)", "## FTS primary-catalog deduplication (FTS-001 through FTS-256)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-255 |", FTS_256_CROSSWALK_CP4858),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4858(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| cold-roaring-restore-materialization |", ADOPTION_SORTEDSET_ORDINAL_STREAM_CP4858),
        Edit("BENCHMARK.md", "append", "## CP4858 source screen:", BENCHMARK_SECTION_CP4858),
        Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4858 source-inventory validation — 2026-12-30", CP4858_CLEANUP_PENDING, end_marker="## CP4857 source-inventory validation — 2026-12-30"),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "cp4858", old="cp4857"),
    ]


def source_edits_cp4859(snapshot_at: str) -> list[Edit]:
    old_summary = "`verify-fts-catalog-crosswalk` maps 256/256 across the four core catalogs and Redpanda."
    new_summary = "CP4859 adds excluded FTS-257 for Meilisearch PR #6770's no-op word-FST rebuild gate; Hatrie has a row-local in-memory token index but no persistent full-vocabulary rebuild owner; `verify-fts-catalog-crosswalk` maps 257/257 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 256 patterns reconciled on 2026-12-30.", "Supplementary seed map with 257 patterns reconciled on 2026-12-30."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-256 |", FTS_257_NOOP_WORD_FST_CP4859),
        Edit("INSPIRATION_CROSSWALK.md", "replace", old_summary, new_summary),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "| [FTS product map](FTS_PRODUCT_IDEAS.md) (supplementary) | 256 |", "| [FTS product map](FTS_PRODUCT_IDEAS.md) (supplementary) | 257 |"),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 256 supplementary FTS IDs gives 1091 audited IDs.", "Adding 257 supplementary FTS IDs gives 1092 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "records 256 patterns from\nTantivy, Lucene", "records 257 patterns from\nTantivy, Lucene"),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-256)", "## FTS primary-catalog deduplication (FTS-001 through FTS-257)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-256 |", FTS_257_CROSSWALK_CP4859),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4859(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| sortedset-ordinal-streaming-write |", ADOPTION_NOOP_WORD_FST_CP4859),
        Edit("BENCHMARK.md", "append", "## CP4859 source screen:", BENCHMARK_SECTION_CP4859),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4858 source-inventory validation — 2026-12-30", CP4859_CLEANUP_PENDING),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "cp4859", old="cp4858"),
    ]


def source_edits_cp4860(snapshot_at: str) -> list[Edit]:
    old_summary = "CP4859 adds excluded FTS-257 for Meilisearch PR #6770's no-op word-FST rebuild gate; Hatrie has a row-local in-memory token index but no persistent full-vocabulary rebuild owner; `verify-fts-catalog-crosswalk` maps 257/257 across the four core catalogs and Redpanda."
    new_summary = "CP4859 adds excluded FTS-257 for Meilisearch PR #6770's no-op word-FST rebuild gate; CP4860 adds excluded FTS-258 for Tantivy PR #3292's equal-bucket key tie-break, which changes visible ordering and has no compatible Hatrie terms-facet owner; `verify-fts-catalog-crosswalk` maps 258/258 across the four core catalogs and Redpanda."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 257 patterns reconciled on 2026-12-30.", "Supplementary seed map with 258 patterns reconciled on 2026-12-30."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-257 |", FTS_258_TERMS_TIEBREAK_CP4860),
        Edit("INSPIRATION_CROSSWALK.md", "replace", old_summary, new_summary),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "| [FTS product map](FTS_PRODUCT_IDEAS.md) (supplementary) | 257 |", "| [FTS product map](FTS_PRODUCT_IDEAS.md) (supplementary) | 258 |"),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 257 supplementary FTS IDs gives 1092 audited IDs.", "Adding 258 supplementary FTS IDs gives 1093 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "records 257 patterns from\nTantivy, Lucene", "records 258 patterns from\nTantivy, Lucene"),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-257)", "## FTS primary-catalog deduplication (FTS-001 through FTS-258)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-257 |", FTS_258_CROSSWALK_CP4860),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4860(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| no-op-word-fst-rebuild |", ADOPTION_TERMS_TIEBREAK_CP4860),
        Edit("BENCHMARK.md", "append", "## CP4860 source screen:", BENCHMARK_SECTION_CP4860),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4859 source-inventory validation — 2026-12-30", CP4860_CLEANUP_PENDING),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "cp4860", old="cp4859"),
    ]


def source_edits_cp5217(snapshot_at: str) -> list[Edit]:
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "line-set", "| FTS-244 |", FTS_244_CP5217),
        Edit(
            "INSPIRATION_CROSSWALK.md",
            "replace",
            "Source totals revalidated on 2026-12-29.",
            "Source totals revalidated on 2026-12-31.",
        ),
        Edit(
            "INSPIRATION_CROSSWALK.md",
            "replace",
            "caller.; CP5216 adds excluded FTS-262 for Tantivy PR #3189 expansion-budget early termination, which has no regex-phrase term-expansion owner.",
            "caller; CP5216 adds excluded FTS-262 for Tantivy PR #3189 expansion-budget early termination, which has no regex-phrase term-expansion owner. CP5217 refreshes existing FTS-244 from open, non-draft Tantivy PR #3402 at head `b425012048f577b4bef60ec9c70182c242e6011c`; the updated source evidence retains its held status and adds no ID.",
        ),
        Edit("INSPIRATION_CROSSWALK.md", "line-set", "| FTS-244 |", FTS_244_CROSSWALK_CP5217),
        Edit(
            "CATALOG_ADOPTION.md",
            "section-replace",
            "## Current audit snapshot — ",
            adoption_snapshot_cp5217(snapshot_at),
            end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |",
        ),
        Edit("CATALOG_ADOPTION.md", "line-set", "| column-block-borrowed-values |", ADOPTION_COLUMN_BLOCK_CP5217),
        Edit("BENCHMARK.md", "append", "## CP5217 source screen:", BENCHMARK_SECTION_CP5217),
        Edit(
            "TMP_TEST_CLEANUP_20261010.md",
            "insert-before",
            "## CP4860 source-inventory validation — 2026-12-30",
            CP5217_CLEANUP_PENDING,
        ),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "cp5217", old="cp4860"),
    ]


def source_edits_cp5218(snapshot_at: str) -> list[Edit]:
    old_summary = "CP5217 refreshes existing FTS-244 from open, non-draft Tantivy PR #3402 at head `b425012048f577b4bef60ec9c70182c242e6011c`; the updated source evidence retains its held status and adds no ID."
    new_summary = "CP5217 refreshed existing FTS-244 with updated Tantivy PR #3402 evidence and kept it held. CP5218 refreshed existing FTS-061 with Tantivy PR #3406 at head `b923a4feef6b52caf87405c02b277d27a6f3990c`; both mechanisms remain excluded. Neither screen adds a source ID."
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "line-set", "| FTS-061 |", FTS_061_CP5218),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Source totals revalidated on 2026-12-31.", "Source totals revalidated on 2027-01-01."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", old_summary, new_summary),
        Edit("INSPIRATION_CROSSWALK.md", "line-set", "| FTS-061 |", FTS_061_CROSSWALK_CP5218),
        Edit(
            "CATALOG_ADOPTION.md",
            "section-replace",
            "## Current audit snapshot — ",
            adoption_snapshot_cp5218(snapshot_at),
            end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |",
        ),
        Edit("CATALOG_ADOPTION.md", "line-set", "| term-block-prefix |", ADOPTION_TERM_BLOCK_PREFIX_CP5218),
        Edit("CATALOG_ADOPTION.md", "line-set", "| posting-metadata-packing |", ADOPTION_POSTING_METADATA_PACKING_CP5218),
        Edit("BENCHMARK.md", "append", "## CP5218 source screen:", BENCHMARK_SECTION_CP5218),
        Edit("GOAL_PROGRESS.md", "insert-before", PENDING_CP5218, "\n" + CP5218_HEADING),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP5217 source-inventory validation — 2026-12-31", CP5218_CLEANUP_PENDING),
        Edit(
            "TMP_TEST_CLEANUP_20261010.md",
            "section-replace",
            "## CP5218 source-inventory validation — 2027-01-01",
            CP5218_CLEANUP_PENDING,
            end_marker="## CP5217 source-inventory validation — 2026-12-31",
        ),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "cp5218", old="cp5217"),
    ]


def source_edits_cp5219(snapshot_at: str) -> list[Edit]:
    old_summary = "CP5218 refreshed existing FTS-061 with Tantivy PR #3406 at head `b923a4feef6b52caf87405c02b277d27a6f3990c`; both mechanisms remain excluded. Neither screen adds a source ID."
    new_summary = "CP5218 refreshed existing FTS-061 with Tantivy PR #3406 at head `b923a4feef6b52caf87405c02b277d27a6f3990c`; both mechanisms remain excluded. CP5219 refreshes existing FTS-057 with draft Tantivy PR #3408 at head `9d3b883b41c5291893b48f858b50415955cac0f8`, recording interleaved DenseUuid sorting and its current compile failure. No source ID or mechanism is added."
    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    if "## CP5219 source-inventory validation — 2027-01-01" in cleanup_text:
        cleanup_edit = Edit(
            "TMP_TEST_CLEANUP_20261010.md",
            "section-replace",
            "## CP5219 source-inventory validation — 2027-01-01",
            CP5219_CLEANUP_PENDING,
            end_marker="## CP5218 source-inventory validation — 2027-01-01",
        )
    else:
        cleanup_edit = Edit(
            "TMP_TEST_CLEANUP_20261010.md",
            "insert-before",
            "## CP5218 source-inventory validation — 2027-01-01",
            CP5219_CLEANUP_PENDING,
        )
    return [
        Edit(
            "FTS_PRODUCT_IDEAS.md",
            "replace",
            "Supplementary seed map with 260 patterns; FTS-063 source evidence refreshed on 2026-12-31.",
            "Supplementary seed map with 262 patterns; FTS-063 source evidence refreshed on 2026-12-31; FTS-057 source evidence refreshed on 2027-01-01.",
        ),
        Edit("FTS_PRODUCT_IDEAS.md", "line-set", "| FTS-057 |", FTS_057_CP5219),
        Edit("INSPIRATION_CROSSWALK.md", "replace", old_summary, new_summary),
        Edit("INSPIRATION_CROSSWALK.md", "line-set", "| FTS-057 |", FTS_057_CROSSWALK_CP5219),
        Edit(
            "CATALOG_ADOPTION.md",
            "section-replace",
            "## Current audit snapshot — ",
            adoption_snapshot_cp5219(snapshot_at),
            end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |",
        ),
        Edit("CATALOG_ADOPTION.md", "line-set", "| generated-ranking-ties |", ADOPTION_GENERATED_RANKING_CP5219),
        Edit("BENCHMARK.md", "append", "## CP5219 source screen:", BENCHMARK_SECTION_CP5219),
        Edit("GOAL_PROGRESS.md", "replace", CP5219_PREVIOUS_HEADING, CP5219_HEADING),
        cleanup_edit,
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "cp5219", old="cp5218"),
    ]


def source_edits_cp4852(snapshot_at: str) -> list[Edit]:
    old_summary = "CP4850 adds excluded FTS-251 for Tantivy PR #3205's computed-text aggregation memory accounting; CP4851 adds excluded FTS-252 for Tantivy PR #3331's block-wise u64 column encoding, which has no matching Hatrie codec writer or columnar merge owner; `verify-fts-catalog-crosswalk` maps 252/252 across the four core catalogs and Redpanda."
    new_summary = "CP4850 adds excluded FTS-251 for Tantivy PR #3205's computed-text aggregation memory accounting; CP4851 adds excluded FTS-252 for Tantivy PR #3331's block-wise u64 column encoding, which has no matching Hatrie codec writer or columnar merge owner; CP4852 adds represented FTS-253 for Tantivy PR #3077's whole-column aggregate metadata path, already present in Hatrie's SQL executor; `verify-fts-catalog-crosswalk` maps 253/253 across the four core catalogs and Redpanda."
    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_anchor = (
        "## CP4852 source-inventory validation — 2026-12-30"
        if "## CP4852 source-inventory validation — 2026-12-30" in cleanup_text
        else "## CP4851 source-inventory validation — 2026-12-30"
    )
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 252 patterns reconciled on 2026-12-30.", "Supplementary seed map with 253 patterns reconciled on 2026-12-30."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-252 |", FTS_253_AGGREGATE_METADATA_CP4852),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "| 253 |", "| 252 |"),
        Edit("INSPIRATION_CROSSWALK.md", "replace", old_summary, new_summary),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 252 supplementary FTS IDs gives 1086 audited IDs.", "Adding 253 supplementary FTS IDs gives 1087 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-252)", "## FTS primary-catalog deduplication (FTS-001 through FTS-253)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-252 |", FTS_253_CROSSWALK_ROW_CP4852),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4852(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| blockwise-u64-column-encoding |", ADOPTION_AGGREGATE_METADATA_CP4852),
        Edit("BENCHMARK.md", "append", "## CP4852 source screen:", BENCHMARK_SECTION_CP4852),
        Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", cleanup_anchor, CP4852_CLEANUP_PENDING, end_marker="## CP4847 source-inventory validation — 2026-12-30"),
        Edit("make/fts-product-ideas.mk", "line-replace", "FTS_SOURCE_SCREEN ?= ", "FTS_SOURCE_SCREEN ?= cp4852", old="FTS_SOURCE_SCREEN ?= cp4851"),
    ]


PENDING_CP4841 = """## CP4841 — Tantivy PR #3303 numeric fast-field range-to-ID scan

- [ ] Screened open draft Tantivy PR #3303 and added excluded FTS-246 for its high-level full-range short-circuit and chunked `get_ids_for_value_range` scan. The PR reports upstream fast-field and end-to-end range/aggregation improvements, with four successful GitHub checks, but those are not Hatrie measurements. Hatrie numeric columns are fixed-width 64-bit values with segment min/max pruning and per-row exact predicates; it has no compressed fast-field range-to-ID reader. FTS-012 covers the lower-level `get_range` decoder; RPD-204/205 cover packed codec write/full-block decode. Their earlier frame-growth rejections and unmeasured held schedules remain unchanged. No exact PR-3303 local attempt, Hatrie parity test, or candidate timing exists. Direct transfer needs a new compressed fast-field/range-ID owner outside the no-contract-change scope. Catalog validation passed at FTS 246/246, 1,080 IDs, zero unmapped, 1,359 edges, 1,085 mechanisms (588 represented, 261 excluded, 236 held), zero unresolved, and zero eligible; source publication and receipt remain pending."""
FTS_246_PACKED_RANGE_ID_SCAN_CP4841 = """| FTS-246 | Open draft Tantivy PR [#3303](https://github.com/quickwit-oss/tantivy/pull/3303), updated 2026-11-29 09:41 UTC, optimizes several `tantivy-bitpacker` paths. This row is limited to the high-level `get_ids_for_value_range` scan: it returns early when the requested range covers `0..=mask` and decodes widths above 32 bits in 128-value chunks through `get_range`. The PR reports 3× interleaved Apple Silicon fullscan, hit-all range, RangeQuery, and aggregation improvements, plus selected Graviton4/EPYC microbench gains; it also reports 4/4 GitHub checks passing. | Hatrie `ColumnarNumericColumn` stores fixed-width little-endian 64-bit values and validity bits; `ColumnarNumericSegments` supplies min/max metadata, and query predicates still apply exact per-row numeric checks. There is no compressed fast-field range-to-ID reader. RPD-205's `DecodeBitPackedUint64` is a whole-block codec used by default-value suppression, not an FTS range reader. | Exclude direct transfer because the compatible compressed fast-field range-to-ID owner is absent; adding one would introduce a new representation/query path. FTS-012 covers the lower-level `get_range` decode, FTS-211 covers direct segment min/max skipping, and RPD-204/205 cover codec payload writes/full-block reads. No PR-3303-specific Hatrie attempt or matched local timing exists. |"""
FTS_246_CROSSWALK_ROW_CP4841 = """| FTS-246 | `CH-U15` writes packed predicate results to bitmap words and `CH-048` owns typed numeric predicates; neither scans a compressed fast-field range into row IDs. | `CH-048` has direct typed numeric predicate kernels, but no bitpacked fast-field range-ID iterator. | No exact row: MZ-026 dictionary codes feed grouping and are not numeric fast-field row-ID selection. | No exact row: C216 selects column layouts but does not decode an indexed numeric range into matching document IDs. | RPD-204 writes packed values and RPD-205 decodes a whole uint64 block; neither owns a high-level fast-field range scan. | Tantivy #3303's `get_ids_for_value_range` has a full-domain early-out and decodes wide values in 128-element chunks. Hatrie has fixed-width numeric columns, per-row exact predicates, and segment min/max pruning, but no compressed fast-field range-to-ID reader. FTS-012 tracks the lower-level `get_range` decoder; FTS-211 tracks direct segment min/max pruning. Related RPD-204/205 frame and timing gates are recorded separately. No exact local attempt or matched Hatrie timing exists. | Exclude direct transfer because a compatible compressed fast-field range-ID owner is absent; preserve the existing SQL numeric and row-selection behavior. |"""
ADOPTION_PACKED_FASTFIELD_RANGE_ID_SCAN_CP4841 = """| packed-fastfield-range-id-scan | FTS-246 | excluded | CP4841 | Tantivy #3303 adds a full-range short-circuit and chunked high-level numeric fast-field range-to-ID scan. Hatrie stores fixed-width 64-bit numeric columns, with segment min/max metadata and exact row predicates; no compressed fast-field range-ID owner exists. FTS-012 is low-level range decoding, FTS-211 is segment pruning, and RPD-204/205 are codec write/full-block decode. No exact local attempt or matched timing; direct transfer needs a new query/index path. |"""
BENCHMARK_SECTION_CP4841 = """## CP4841 source screen: Tantivy PR #3303 fast-field range-to-ID scan — 2026-12-30

As checked 2026-12-30, [Tantivy PR #3303](https://github.com/quickwit-oss/tantivy/pull/3303)
is open and draft, with head `43bbf0b967d2384f09c1014eedca0e73c0110867`, two
changed files, no submitted reviews, and no issue or inline comments. GitHub
shows all four checks (`check`, `test-all`, `test-none`, `test-quickwit`)
completed successfully on 2026-11-29. Its body says the candidate uses no new
`unsafe` code and preserves bit-for-bit on-disk output.

This row screens only the high-level `get_ids_for_value_range` path: it returns
early when the requested interval covers the whole encoded domain and decodes
widths above 32 bits in 128-element chunks via `get_range`. The same PR also
changes writer branch/call-site layout, single-value reads, and lower-level
range reads; FTS-012 already tracks the low-level `get_range` mechanism, while
RPD-204/205 track Hatrie's separate packed codec write and whole-block decode.

The PR reports three interleaved Apple Silicon rounds. Existing 17-bit fullscan
falls from 144.2 to 112.9 µs (-21.7%); the hit-all fast-field range benchmark
falls from 124.8 to 12.9 µs (-89.7%). Its 7-bit 50%-hit range case falls from
120.1 to 116.9 µs (-2.7%). On a 500k-document single-segment index, RangeQuery
cases improve 6.8%, 15.6%, and 13.6% at widths 40, 48, and 64; selected `avg`
and histogram aggregation cases improve 5.9% to 18.3%. Dedicated Graviton4 and
AMD EPYC microbench tables report additional width-dependent results. These
are upstream measurements, not Hatrie results.

Hatrie's `ColumnarNumericColumn` stores fixed-width little-endian 64-bit values
plus optional validity bits. `ColumnarNumericSegments` carries segment
min/max; `sqlColumnarOrderNumericPredicates` uses that metadata to order
predicates, while query paths still apply exact per-row numeric comparisons.
There is no compressed fast-field reader that produces IDs for a numeric range.
`DecodeBitPackedUint64` is a whole-block codec used by default-value
suppression, not a fast-field range API.

The prior codec work remains separate and closed or gated on its recorded terms.
CP4473 rejected shared RPD-204/205 helper frames that grew 24/16 bytes;
CP4474's direct writer kept its frame but the advancing decoder grew 8 bytes.
CP4476's fixed-shift reader matched the primary frame and passed parity/race,
but had no timing. CP4676's RPD-204 aligned stores and CP4685's compact stores
also have no latency result. Their registered paired timings remain gated by
the unchanged controls, host, and resource requirements; they were not retried.
No PR-3303-specific Hatrie attempt or matched timing exists.

Exclude the high-level source method from direct transfer because Hatrie has no
compatible compressed fast-field range-to-ID owner; creating one would add a
new storage/query path. Keep FTS-012's low-level decode, FTS-211's segment
pruning, and RPD-204/205's codec work distinct. No Hatrie code or contract
changed, and no local candidate benchmark ran.
"""
CP4841_CLEANUP_PENDING = """## CP4841 source-inventory validation — 2026-12-30

- The test-first updater assertion was added first. `make -s test-fts-source-catalog-update` then failed with the expected `NameError: source_edits_cp4841 not defined` before catalog writes; the immediate project-owned temporary audit returned total 0 and the exact top-level `hatrie-fts-source-*` scan found no leftovers. After implementation, the self-test caught a receipt fixture assertion-text mismatch; it was corrected, and the self-test passed. Both fixture runs made no catalog writes and cleaned their temporary directories.
- A follow-up plan failed before writes because its generic progress anchor had already been replaced by the CP4841 pending section. The updater now selects the current section and can update its validation receipt idempotently; the failed plan changed no file.
- Tantivy PR #3303 is open and draft, last updated 2026-11-29 09:41 UTC, with two changed files, no reviews, and no comments. GitHub reports four successful checks. Its body reports interleaved Apple Silicon fast-field/range/aggregation results and selected Graviton4/AMD EPYC microbench results.
- CP4841 scopes FTS-246 to the high-level `get_ids_for_value_range` full-domain shortcut and wide-value chunk scan. FTS-012 already tracks low-level `get_range`; RPD-204/205 track separate packed codec write/full-block decode; FTS-211 tracks segment min/max pruning.
- Hatrie numeric columns are fixed-width little-endian 64-bit values with optional validity bits. Segment min/max metadata orders or prunes work, then exact numeric predicates check rows. No compressed fast-field range-to-ID reader exists. Related RPD-204/205 helper-frame and no-timing records remain closed or gated; no exact PR-3303 attempt or matched Hatrie timing exists. No implementation or candidate benchmark ran.
- The local code-lookup helper's fresh build failed after AST extraction because its cache path was treated as a home-directory index; its exact temporary directory was already absent at inspection. Fallback source and caller review used `rg` and direct reads. No repo file or `/tmp` artifact resulted from that failure.
- Catalog validation passed at FTS 246/246, 1,080 IDs, zero unmapped, 1,359 edges, 1,085 mechanisms (588 represented, 261 excluded, 236 held), zero unresolved or eligible; source publication and receipt remain pending. Preflight found zero staged/modified tracked paths and zero nonignored untracked paths. The 27 ignored paths remain the previously classified local recovery helpers/evidence and generated Svelte output/dependencies; they were preserved.
"""
PENDING_CP4846 = """## CP4846 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
PENDING_CP4847 = """## CP4847 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
PENDING_CP4848 = """## CP4848 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
FTS_247_PARENT_BUCKET_TERM_RESULT_SIZING_CP4846 = """| FTS-247 | Open, non-draft OpenSearch PR [#23768](https://github.com/opensearch-project/OpenSearch/pull/23768), updated 2026-12-29 13:05 UTC, sizes per-parent terms result structures from the buckets collected for that owning bucket when `min_doc_count` is positive. It retains global-ordinal sizing when zero-count buckets must be enumerated. The PR adds `CollectionStrategy.bucketsInOrd` and sizes the selection threshold and quick-select array from that bound. Its 1,000-parent reproduction with 50 terms per parent reports 1,001 outside-TLAB allocation events/4,800 MB before and zero events after, with identical response SHA-256; the PR's focused test covers 3 collected terms out of 100. These are OpenSearch results, not Hatrie measurements. | Hatrie has flat SQL grouping. `executeSQLColumnarVectorGroupAggregateBatch` and `executeSQLColumnarDictionaryGroupStates` allocate a group state when a matched key first appears; there is no nested per-parent terms result array or global-ordinal selection strategy. | Exclude direct transfer because the overallocated per-parent terms structure and matching nested aggregation owner are absent. Engine MZ-026's code-keyed group path is related context with different ownership and benchmark scope. No exact FTS-247 Hatrie attempt or matched timing exists. |"""
FTS_247_CROSSWALK_ROW_CP4846 = """| FTS-247 | CH-U44 covers aggregate functions, not per-parent terms result selection; CH-U16 covers dictionary representation, not nested bucket sizing. | No exact Engine row for per-parent terms-selection arrays; current columnar group paths create state only for matched keys. | MZ-026's code-keyed group path is related, but it is flat grouping rather than nested parent-bucket selection. No exact Backlog owner was found. | C223 covers mergeable aggregate states, not parent-bucket result arrays. | No Redpanda nested terms aggregator or per-parent result-selection owner was found. | OpenSearch PR #23768 adds `bucketsInOrd` and sizes per-parent selection/quick-select structures by collected child buckets when `min_doc_count > 0`; its reproduction reports identical response hashes and 4,800 MB of outside-TLAB allocations before versus zero events after for 1,000 parents and 50 terms each. Hatrie's columnar SQL group-state maps add state on the first matched key and do not allocate a global-ordinal array per parent. The MZ-026 benchmark (20,000 rows/64 values; 4.54 ms to 2.57 ms) is existing code-keyed flat grouping, not this candidate. No exact local attempt or matched timing exists. | Exclude: Hatrie lacks the nested per-parent terms selection structure. Preserve current SQL grouping and output behavior; do not infer the OpenSearch allocation result as a Hatrie gain. |"""
ADOPTION_PARENT_BUCKET_TERM_RESULT_SIZING_CP4846 = """| parent-bucket-term-result-sizing | FTS-247 | excluded | CP4846 | OpenSearch #23768 sizes per-parent terms result structures by the owning bucket's collected child count when `min_doc_count` is positive, while retaining global-ordinal sizing when zero-count buckets must be emitted. The source reproduction reports equal response hashes and 4,800 MB of outside-TLAB allocations before versus zero after for 1,000 parents with 50 terms each. Hatrie's current columnar group paths grow states only as matched keys appear and have no nested parent-bucket terms array. MZ-026's code-keyed flat grouping is a separate mechanism. No exact local attempt or matched timing exists. |"""
FTS_248_AVX512_FILTER_CP4847 = """| FTS-248 | Tantivy PR [#3403](https://github.com/quickwit-oss/tantivy/pull/3403) adds runtime-dispatched AVX-512F plus POPCNT filtering to `tantivy-bitpacker`'s `filter_vec_in_place`: it selects u32 values in an inclusive range and compacts their row IDs in place with `vpcompressd`. On a Ryzen 9 7950X3D, the PR reports 17.5–19.7% faster end-to-end `filter_vec` and 2.06–2.43x isolated filtering versus AVX2; it reports 25/25 bitpacker tests, clippy, and nightly rustfmt passing. These are upstream results. Hatrie's checkpoint CP3403 is an unrelated M235 host-gate deferral dated 2026-12-14; the matching digits do not indicate a prior attempt at Tantivy PR #3403. | Hatrie's closest owner is C015's `hatPredicate.MatchInt64SIMD`, an AVX2 backend for signed int64 equality/inequality that emits a reusable selection mask. Its saved 100,000-value equality benchmark on a Ryzen 9 5950X is 39.0–42.0 µs/op versus 92.6–103.7 µs/op for the portable path, at zero allocations. It is not an inclusive u32 range-to-ID compactor and has no in-repository non-test caller. The current host is a Ryzen 9 5950X and exposes no AVX-512 feature. | Hold a possible AVX-512 backend for the existing public selection-mask helper; do not port the different u32 compaction contract directly. Require exact parity and a matched same-workload AVX2-versus-AVX-512 benchmark on capable hardware before considering implementation. No exact Hatrie AVX-512 attempt or failed candidate exists; C015's rejected word-at-a-time string loop is a different owner. FTS-012 bit unpacking and FTS-246 range-ID scanning are adjacent, distinct mechanisms. |"""
FTS_248_CROSSWALK_ROW_CP4847 = """| FTS-248 | CH-U15's packed predicate words are result masks, not an AVX-512 range-to-ID compactor. | CH-048 has numeric predicate kernels; C015's AVX2 helper handles signed int64 equality/inequality and writes reusable masks, not the source's inclusive u32 range/compaction operation. | No exact Backlog owner for an AVX-512 filter-vector backend. | No exact Round 2 SIMD filter-vector owner. | RPD-204/205 cover packed codec writes and whole-block decode, not runtime-dispatched predicate filtering. | Tantivy PR #3403 adds a runtime AVX-512F/POPCNT `filter_vec_in_place` path for inclusive u32 ranges, compacting matching IDs. It reports 17.5–19.7% end-to-end and 2.06–2.43x isolated gains versus AVX2 on a Ryzen 9 7950X3D. Hatrie's C015 SIMD owner is signed int64 equality/inequality to a reusable bitmask; its 5950X baseline is 39.0–42.0 µs/op versus 92.6–103.7 µs/op portable at zero allocations. Current host has no AVX-512 and the helper has no in-repo production caller. No exact local attempt or comparable AVX-512 timing exists. | Hold: require exact output-mask parity and matched same-workload timing on AVX-512 hardware before implementation; upstream u32 compaction numbers do not establish an Hatrie gain. Preserve current predicate results and API. |"""
ADOPTION_AVX512_FILTER_CP4847 = """| avx512-filter-vec-backend | FTS-248 | held | CP4847 | Tantivy #3403's AVX-512F/POPCNT `filter_vec_in_place` compacts matching u32 range row IDs; Hatrie's closest C015 owner is AVX2 int64 equality/inequality into a selection mask. The host Ryzen 9 5950X lacks AVX-512, and no in-repo production caller or exact local attempt exists. Hold for parity and matched timing on capable hardware. |"""
FTS_249_NESTED_REWRITE_PERMIT_CP4848 = """| FTS-249 | Open, non-draft OpenSearch PR [#24147](https://github.com/opensearch-project/OpenSearch/pull/24147), updated 2026-12-29 01:19:58 UTC at head `b86add3fe6b501abc2f44a500970cd3bab176ee9` (one commit, seven files), carries the counted outer search task through asynchronous query-rewrite callbacks. A nested request without an explicit parent can share its permit only when the rewrite parent is local, still counted, not cancelled, and has the same workload group and throttle principal. The PR's integration test reports fixing the reproduced 429 while still rejecting an independent search; it reports the focused integration test, all 27 admission unit tests, and `./gradlew precommit` passing, but no comparative performance result. | Hatrie's closest API is the opt-in `hatWorkload.AdmissionController`; C231's `MemoryAdmissionController` adds a separate opt-in byte reservation. Neither carries a parent search task through query-rewrite callbacks. `SQLQueryOptions.MemoryAdmission` is an independent query-level memory reservation. No non-test in-repository caller wires these workload-controller APIs to a nested rewrite owner. | Exclude direct transfer: it changes same-scope nested search admission from a second rejection/charge to permit sharing, while Hatrie has no rewrite callback or task-parent context to optimize. CP2331 and the C231 guide record the prior class-admission benchmark at 2.35x latency, 2x B/op and allocs versus basic admission; that is a different opt-in operation, not a failed #24147 attempt. No exact local attempt or matched timing exists. The OpenSearch bot review flagged test/production task-lookup API mismatch and possible context propagation; a maintainer discussed restoration semantics, but no formal review or inline review thread is recorded. |"""
FTS_249_CROSSWALK_ROW_CP4848 = """| FTS-249 | No exact Product owner; CH-U24–U26 resource limits and CH-U39 scheduling do not carry rewrite-parent context. | No matching Engine query-rewrite task or nested-search permit owner exists. | CH-03/CH-19 resource guards and CH-029 query quotas are separate admission policies. | C231's per-class concurrency and memory budgets are adjacent, opt-in; no caller wires them to a nested rewrite/parent-context path. | RPD-014/031 concern background compaction concurrency/memory, not nested search rewrite admission. | OpenSearch #24147 propagates the counted local parent search task through rewrite callbacks and suppresses a second throttle charge only for a same-group, same-principal nested request. Its integration test reports preserving rejection of an independent search, but it provides no comparative performance result. Hatrie has only the separate opt-in C231 admission APIs and no query rewrite callback or task-parent context. Existing C231 memory admission measured 2.35x basic-admission latency with 2x bytes and allocations on a 64-byte request; this is adjacent evidence, not a #24147 measurement. Automated review noted a `getLocalTask`/`getTask` test mismatch and possible async context propagation; the maintainer replied on context restoration. No exact local attempt or timing exists. | Exclude: this changes nested-search admission behavior, and Hatrie has no same-owner path. Preserve current query and admission semantics. |"""
ADOPTION_NESTED_REWRITE_PERMIT_CP4848 = """| nested-rewrite-permit-sharing | FTS-249 | excluded | CP4848 | OpenSearch #24147 shares a counted local search permit with nested rewrite callbacks only for the same workload group and throttle principal. Hatrie has no query-rewrite callback or task-parent context; the nearest C231 controller is opt-in and has no nested rewrite/task-parent caller. The upstream change fixes a 429 by changing admission behavior and reports no comparative timing. No exact Hatrie attempt or matched timing exists. |"""
BENCHMARK_SECTION_CP4846 = """<a id="cp4846-source-screen-opensearch-pr-23768-parent-bucket-term-result-sizing-2026-12-30"></a>
## CP4846 source screen: OpenSearch PR #23768 per-parent terms-result sizing — 2026-12-30

As checked 2026-12-30, [OpenSearch PR #23768](https://github.com/opensearch-project/OpenSearch/pull/23768)
is open, non-draft, and mergeable at head `06442d58bcaf7b4251659fa498942562e5655508`.
It has one commit and two changed files. The production change adds
`CollectionStrategy.bucketsInOrd(owningBucketOrd)` and uses the owning bucket's
collected child count to size both the result-selection decision and its
quick-select array when `min_doc_count > 0`. Dense global ordinals keep the
whole ordinal count, and the remapped strategy also keeps that bound when
zero-count buckets must be enumerated.

The PR's focused regression test collects three terms from a 100-term global
ordinal set with `shard_size: 10`; the smaller owning-bucket count selects all
three results instead of the priority-queue path. The author reports the other
302 terms-aggregation tests passing. In the issue reproduction, 1,000 parent
buckets each have 50 terms but the shard has 1.2 million ordinals. The old
per-parent `Object[]` allocation produced 1,001 outside-TLAB events totaling
4,800 MB; the change reports zero such events. The response still contains
1,000 parents and 50,000 codes with an identical aggregation SHA-256. This is
upstream evidence, not a Hatrie measurement.

Hatrie's `executeSQLColumnarVectorGroupAggregateBatch` and
`executeSQLColumnarDictionaryGroupStates` build flat SQL `GROUP BY` state.
Their state slices and indexes grow when a matched group key first appears;
they do not allocate one global-ordinal selection array per parent bucket.
There is no nested terms aggregation collector or per-parent top-bucket
selection owner in the current primary code. Engine MZ-026 is a related but
different code-keyed flat-group path: its saved 20,000-row/64-value benchmark
reports 4.54 ms before and 2.57 ms after, not a measurement of nested terms
result sizing. No exact FTS-247 Hatrie attempt, failed candidate, or matched
performance timing exists. FTS-037 nested collector/map work, FTS-066 composite
aggregation, and FTS-069 bulk collection are adjacent mechanisms with distinct
owners and histories.

Exclude direct transfer because the source's overallocated per-parent terms
structure has no Hatrie counterpart. No Go test or candidate timing ran because
there is no matching local implementation path to exercise. Hatrie's API,
SQL semantics, and production behavior remain unchanged.
"""
BENCHMARK_SECTION_CP4847 = """<a id="cp4847-source-screen-tantivy-pr-3403-avx512-filter-vec-backend-2026-12-30"></a>
## CP4847 source screen: Tantivy PR #3403 AVX-512 filter-vector backend — 2026-12-30

As checked 2026-12-30, [Tantivy PR #3403](https://github.com/quickwit-oss/tantivy/pull/3403)
is open, non-draft, and mergeable at head `dfdc8a8f55c346920b6e773f4c49255f7244b4b3`.
It has one commit and two changed files. The change adds a runtime-dispatched
x86_64 AVX-512F plus POPCNT backend for `filter_vec_in_place`. It filters
decoded u32 values against an inclusive range, builds matching row IDs, and
compacts them in place with `_mm512_maskz_compress_epi32`/`vpcompressd`; its
loop processes two 16-lane vectors before a scalar tail. The PR reports 25/25
`tantivy-bitpacker` tests, clippy with warnings denied, and nightly rustfmt
passing. Hatrie's checkpoint CP3403 is an unrelated M235 host-gate deferral
dated 2026-12-14; the matching digits do not indicate a prior attempt at
Tantivy PR #3403.

On an AMD Ryzen 9 7950X3D, the PR reports end-to-end `filter_vec` timings of
0.0339 to 0.0278 ms (18.0% faster) for dense, 0.0349 to 0.0288 ms (17.5%) for
sparse, and 0.0330 to 0.0265 ms (19.7%) for full selection. Its isolated
65,536-u32 filter reports 2.06–2.43x versus AVX2 across the listed
selectivities. These are upstream numbers; they are not Hatrie measurements.

Hatrie's closest owner is C015's `hatPredicate.MatchInt64SIMD`: an AVX2
assembly path for signed int64 equality/inequality that writes a reusable
selection mask, with portable fallback for other operators and shapes. The
existing 100,000-value equality benchmark on a Ryzen 9 5950X reports
39.0–42.0 µs/op versus 92.6–103.7 µs/op portable, with zero allocations.
`MatchInt64` is exported, but no non-test in-repository caller was found. The
current host is a Ryzen 9 5950X and exposes no AVX-512 feature. The source's
inclusive u32 range-to-ID compaction contract is different from Hatrie's int64
equality-to-mask contract. FTS-012 covers lower-level bit unpacking, FTS-246
covers a high-level compressed range-to-ID scan, and RPD-204/205 cover packed
codec writes/full-block decoding; these remain distinct. No exact Hatrie
AVX-512 attempt or failed candidate exists. C015's rejected word-at-a-time
string loop is unrelated.

Hold an exploratory AVX-512 backend only for the existing public selection-mask
helper. Require exact parity across operators, lengths, mask boundaries and
tails, then stable matched same-workload AVX2 and AVX-512 measurements on a
capable host before implementation. No local candidate test or timing ran
because this host cannot execute AVX-512 and upstream's compaction benchmark
does not match the Hatrie output contract. No Hatrie API or behavior changed.
"""
BENCHMARK_SECTION_CP4848 = """<a id="cp4848-source-screen-opensearch-pr-24147-nested-rewrite-permit-sharing-2026-12-30"></a>
## CP4848 source screen: OpenSearch PR #24147 nested rewrite permit sharing — 2026-12-30

As checked 2026-12-30, [OpenSearch PR #24147](https://github.com/opensearch-project/OpenSearch/pull/24147)
is open, non-draft, and mergeable at head `b86add3fe6b501abc2f44a500970cd3bab176ee9`;
it has one commit and seven changed files. `ParentTaskQueryRewriteContext`
places the counted outer search task ID in local thread context around
asynchronous query-rewrite callbacks. A nested request with no explicit parent
can avoid a second throttle charge only if its parent is local, still counted,
not cancelled, and in the same workload group and throttle principal. Explicit
parent handling remains in place. The PR's integration test reports that a
same-scope plugin rewrite search no longer hits a 429 under a one-permit limit,
while an independent search remains rejected. The author reports the focused
integration test, all 27 admission unit tests, and `./gradlew precommit`
passing. No comparative performance or allocation benchmark is reported.

The PR has 15 issue comments, no formal review submissions, and no inline
review threads. An automated reviewer flags that `parentAlreadyCounted` uses
`getLocalTask` while the new unit tests stub `getTask`, and it raises possible
transient-context propagation across asynchronous hops. A maintainer replies
that the completion listener restores the pre-callback context and that nested
rewrite scopes restore the outer parent; the PR remains open. These are upstream
review observations, not Hatrie test results.

Hatrie's nearest existing API is `hatWorkload.AdmissionController`, with the
opt-in C231 `MemoryAdmissionController` adding a byte reservation. A repository
search finds their factories only at their definitions and the C231 wrapper;
no caller wires these APIs to a nested rewrite owner.
`SQLQueryOptions.MemoryAdmission` is a separate caller-supplied query-level
memory reservation, not a parent-search permit. Hatrie has no plugin
query-rewrite callback, OpenSearch-style task tree, or parent context to
propagate. C231's saved 64-byte acquire/release benchmark
reports 63.11–77.12 ns/op, 4 B/op, one allocation for basic admission versus
156.2–169.5 ns/op, 8 B/op, two allocations for memory admission (2.35x); this
is adjacent opt-in API cost, not a measurement of nested permit sharing.
No exact Hatrie PR #24147 attempt or matched performance timing exists.

Exclude direct transfer because it changes same-scope nested-search admission
from a separate rejection/charge to shared-permit acceptance, and Hatrie has
no matching current execution path. The change would add task-parent context
and alter admission behavior under the no-contract/behavior-change scope. No
Hatrie implementation, candidate parity test, or candidate benchmark ran.
"""
CP4847_CLEANUP_PENDING = """## CP4847 source-inventory validation — 2026-12-30

- The baseline source-catalog updater self-test passed before edits. Its immediate task-owned temp audit was zero; exact `hatrie-fts-source-*` and `hatrie-catalog-adoption-*` scans were empty.
- The CP4847 test-first assertions were added before the updater implementation. The self-test then failed as expected with `NameError: source_edits_cp4847 not defined`, before catalog writes. The immediate owned-temp audit was total 0 and exact FTS/catalog source-prefix scans were empty.
- While refreshing the evidence note, two new assertions failed before any catalog write: one expected the source-evidence replacement fragment itself to contain the separate 5950X benchmark text, and another expected a summary percentage range not used by the detailed per-selectivity table. They now check the CP3403 collision in its replacement and the 5950X plus isolated-speedup evidence in the full benchmark section. A later plan also rejected a stale pre-refresh benchmark anchor before writes; it was corrected to the current collision sentence. The immediate owned-temp audits were total 0 and exact source-prefix scans were empty.
- Tantivy PR #3403 is open, non-draft, and mergeable at head `dfdc8a8f55c346920b6e773f4c49255f7244b4b3`, with one commit and two files. It adds runtime-dispatched AVX-512F/POPCNT `filter_vec_in_place` for inclusive u32 ranges and in-place row-ID compaction. The PR reports 17.5–19.7% faster end-to-end filtering and 2.06–2.43x isolated filtering versus AVX2 on a Ryzen 9 7950X3D; 25/25 tests, clippy, and nightly formatting pass upstream.
- Hatrie's CP3403 is an unrelated M235 host-gate deferral dated 2026-12-14; its number is a collision, not a prior attempt at Tantivy PR #3403.
- Hatrie's closest owner is C015's AVX2 signed-int64 equality/inequality selection-mask helper, whose 5950X benchmark is 39.0–42.0 µs/op versus 92.6–103.7 µs/op portable at zero allocations. Its input/output contract differs from Tantivy's u32 inclusive-range compactor, it has no in-repo non-test caller, and the current 5950X host exposes no AVX-512. No exact local AVX-512 attempt or failure exists; the older C015 string-loop rejection is a different owner.
- FTS-248 is held for a possible AVX-512 backend to the existing public selection-mask helper. Require exact parity and stable same-workload timing on capable hardware before implementation. FTS-012 bit unpacking, FTS-246 range-ID scanning, CH-048/C015 typed predicate paths, and RPD-204/205 codec paths are adjacent or different owners.
- Final FTS/crosswalk/adoption and Markdown validation, exact temporary cleanup, publication, and completion receipt remain pending. No Hatrie implementation, API, or behavior change ran.
"""
CP4848_CLEANUP_PENDING = """## CP4848 source-inventory validation — 2026-12-30

- The baseline FTS updater, map/crosswalk, adoption tests, and benchmark-Markdown validators passed at FTS 248/248, 1,082 IDs, zero unmapped, 1,361 edges, 1,087 mechanisms (588 represented, 262 excluded, 237 held), zero unresolved, and zero eligible. Each immediate owned-temp audit was zero, and exact FTS/catalog/benchmark prefix scans were empty.
- CP4848 test-first assertions were added before the updater function. `make -s test-fts-source-catalog-update` then failed as expected with `NameError: source_edits_cp4848 not defined` before catalog writes. The immediate owned-temp audit was total 0 and exact source-prefix scans were empty.
- A follow-up evidence-wording plan preview showed that insertion edits would duplicate the already-applied FTS-249, crosswalk, and adoption rows; the plan was not applied. The updater now uses idempotent line-set edits for those existing rows, and its focused self-test checks the exact edit operations.
- Final diff review caught an overbroad statement that the workload-controller APIs had no non-test consumer; the C231 wrapper uses them. The corrected finding is that no caller wires those APIs to a nested rewrite/task-parent path.
- Final evidence review clarified that source and catalog tests did run; only a Hatrie candidate parity test and candidate benchmark were not run.
- OpenSearch PR #24147 is open, non-draft, and mergeable at head `b86add3fe6b501abc2f44a500970cd3bab176ee9`, with one commit and seven files. It propagates a counted parent search task through async rewrite callbacks and shares the permit only for a local, counted, non-cancelled parent in the same workload group and principal. Upstream reports integration and 27 unit tests plus precommit passing, but no comparative performance result.
- The automated review notes a `getLocalTask`/`getTask` mismatch between production and a test stub, and a possible transient context propagation issue. A maintainer discusses callback-context restoration and nested-scope restoration. There are no formal reviews or inline review threads.
- Hatrie's C231 controller is opt-in and no caller wires it to a nested rewrite/task-parent path; SQL memory admission is a different query-level reservation. The prior C231 guide records 2.35x latency and 2x bytes/allocations against the base controller for its 64-byte workload; that is adjacent evidence, not a #24147 attempt. No exact Hatrie attempt or matched timing exists.
- FTS-249 is excluded because permit inheritance changes nested-search admission and no matching Hatrie rewrite/task-parent path exists. No Hatrie implementation, candidate parity test, or candidate benchmark ran. Final catalog validation, exact temp cleanup, publication, and completion receipt remain pending.
"""
PENDING_CP4849 = """## CP4849 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
PENDING_CP4850 = """## CP4850 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
FTS_251_COMPUTED_TEXT_MEMORY_ACCOUNTING_CP4850 = """| FTS-251 | Open, non-draft Tantivy PR [#3205](https://github.com/quickwit-oss/tantivy/pull/3205), checked 2026-12-30 at head `770008310034e6c27076f508bc2a1c9aea9c0256` (two commits, ten files; last updated 2026-12-18 UTC), accounts for request-owned text dictionaries created by computed value sources. It includes term-buffer, offset, and hash-table capacities; existing constant-source dictionaries; and per-block dictionary growth in terms, cardinality, stats, and value-count aggregation collectors. Its regression case expects 2,000 unique computed terms to return `MemoryExceeded` under a 1,024-byte limit. The PR reports no comparative performance benchmark; the measured result is a correctness/error-boundary check, not a speedup. | Hatrie's `executeSQLColumnarDictionaryGroupStates` consumes existing dictionary codes and does not build a per-request computed-text term dictionary. `SQLMemoryAdmission` reserves caller-supplied bytes, `TypedTableMemoryBudget` covers logical persistent rows and explicitly excludes query working memory, and `MaxGroupMergeBytes` bounds the decoded spill-merge frontier. None tracks source-owned dynamic dictionary growth inside an aggregate. | Exclude direct transfer from the behavior-preserving performance goal: it changes enforcement and error outcomes for queries that exceed an existing aggregation limit, and Hatrie has no matching computed-source dictionary owner or caller. FTS-038 covers nested parent-bucket accounting; FTS-035 covers nested-cardinality structures. CH-U26 memory profiling, CH-U24 table admission, C227 spill-merge budgeting, and C231 caller reservations are adjacent, different scopes. No FTS-251-specific Hatrie attempt, failed implementation, or matched timing exists. No production change or local candidate timing is justified. |"""
FTS_251_CROSSWALK_ROW_CP4850 = """| FTS-251 | CH-U26 reports caller-supplied per-query/operator memory figures, and CH-U24 bounds logical typed-table resident data; neither tracks dynamically interned text terms inside aggregation sources. | No exact Engine row: C227 bounds decoded spill-merge memory and C231 queues caller-supplied reservations, not source-owned dictionary growth. | CH-51 owns whole-column low-cardinality dictionaries, not per-request computed aggregation dictionaries. | C227's external group-merge budget is a separate post-spill frontier bound. | RPD-031 bounds a persistent compaction index/key map, not computed-text aggregation state. | Tantivy #3205 accounts for computed-source term dictionary capacities and per-block growth under existing aggregation limits. Hatrie's grouped SQL consumes existing dictionary codes; it has no matching computed-text term source or per-source memory ledger. The PR's 2,000-term/1,024-byte regression expects `MemoryExceeded`; it reports no comparative performance measurement. FTS-038 nested parent-bucket accounting and FTS-035 nested cardinality are adjacent but distinct. No exact Hatrie attempt or matched timing exists. | Exclude direct transfer from this behavior-preserving performance goal because it adds limit enforcement/error behavior and has no matching Hatrie owner. Do not infer a performance gain from the correctness-only regression. |"""
ADOPTION_COMPUTED_TEXT_MEMORY_ACCOUNTING_CP4850 = """| computed-text-aggregation-memory-accounting | FTS-251 | excluded | CP4850 | Tantivy #3205 charges computed-source term dictionary allocations to aggregation limits. Hatrie has caller-supplied reservations and narrower persistent-table/spill budgets, but no per-source dynamic aggregation dictionary owner. The PR reports no comparative performance benchmark; direct transfer changes resource-limit/error behavior. |"""
BENCHMARK_SECTION_CP4850 = """<a id="cp4850-source-screen-tantivy-pr-3205-computed-text-aggregation-memory-accounting-2026-12-30"></a>
## CP4850 source screen: Tantivy PR #3205 computed-text aggregation memory accounting — 2026-12-30

As checked 2026-12-30, [Tantivy PR #3205](https://github.com/quickwit-oss/tantivy/pull/3205)
is open, non-draft, and mergeable at head
`770008310034e6c27076f508bc2a1c9aea9c0256`; it has two commits and ten changed
files. The patch reports memory for dynamically interned computed text sources,
includes constant dictionaries already populated before collection, charges
per-block growth in aggregation collectors, and accounts for term-buffer,
offset, and hash-table capacities. The PR's regression case expects a 2,000-
unique-term computed-text cardinality aggregation to return `MemoryExceeded`
under a 1,024-byte limit. The PR body reports no comparative performance
benchmark. The failure boundary is upstream correctness evidence, not a local
performance result.

Hatrie's `executeSQLColumnarDictionaryGroupStates` reads existing dictionary
codes and has no query-local computed-text term dictionary. `SQLMemoryAdmission`
reserves caller-provided bytes; `TypedTableMemoryBudget` bounds logical
persistent table data and explicitly excludes query working memory; and
`MaxGroupMergeBytes` bounds decoded spill-reader frontier memory. These are
adjacent limits with different ownership. FTS-038 targets nested parent-bucket
accounting, while FTS-035 targets nested-cardinality structures. No exact
Product, Engine, Backlog, Round 2, or Redpanda row supplies the same owner.

No exact Hatrie implementation attempt or matched timing exists. Directly
enforcing the limit on a new path would change resource-limit and query-error
behavior without offering a measured optimization. FTS-251 is excluded from
the behavior-preserving performance scope. No Hatrie code, parity test, or
candidate benchmark ran; no local measurement table or chart applies.
"""
CP4850_CLEANUP_PENDING = """## CP4850 source-inventory validation — 2026-12-30

- Baseline updater and catalog gates passed before edits at FTS 250/250, 1,084 unique IDs, zero unmapped, 1,363 edges, 1,089 mechanisms (588 represented, 263 excluded, 238 held), zero unresolved, and zero eligible. The source updater self-test passed; the FTS source map, source crosswalk, core crosswalk, adoption, and benchmark-Markdown validators passed. Immediate owned-temp audits returned total 0.
- The CP4850 test-first assertion was added before the updater function. The first `make -s test-fts-source-catalog-update` failed as expected with `NameError: source_edits_cp4850 not defined`, before catalog writes. Its immediate owned-temp audit returned total 0 and remaining [].
- The first completed self-test found a fixture-order error: it recorded the receipt before `verify_source_update`, which then tried to apply the old pending-progress anchor. Only the private fixture changed; no real catalog write occurred. Immediate owned-temp status was zero. The source update no longer replaces progress before its receipt, and the complete apply/receipt/verify fixture now passes.
- A later self-test attempt failed in the obsolete CP4849 full-plan fixture: it copied the current 251-row catalog, then replayed CP4849's 249-to-250 anchor. The error occurred in the private fixture before repository writes; immediate owned-temp status returned total 0. The historical replay is removed, and CP4850's fixture now resets its pending receipt files while exercising the current source update.
- The first current-tree source verification failed before writes because the live CP4850 cleanup section did not exactly match the updater's pending block, so the old CP4849 section anchor was absent. Immediate owned-temp status returned total 0. The live section is being reconciled to the updater block before rerunning verification.
- Tantivy PR #3205 is open, non-draft, and mergeable at head `770008310034e6c27076f508bc2a1c9aea9c0256`, with two commits and ten files. It accounts for computed text-source term dictionaries and growth in existing aggregation limits. Its 2,000-term/1,024-byte regression expects `MemoryExceeded`; the PR reports no comparative performance benchmark.
- Hatrie grouped SQL consumes pre-existing dictionary codes; caller-supplied SQL reservations, the typed-table logical resident-data budget, and the external group-merge budget do not account for dynamic computed-text dictionary growth. No matching owner/caller, exact local attempt, failed implementation, or matched timing was found. Direct transfer is excluded because it adds limit enforcement/error behavior rather than a behavior-preserving optimization.
- FTS-251 is excluded; no Hatrie implementation, parity test, or candidate timing ran. Final catalog/Markdown validation, temp cleanup, publication, and completion receipt remain pending."""
FTS_250_LIVE_DOC_RANK_REMAP_CP4849 = """| FTS-250 | Open, non-draft Lucene PR [#17215](https://github.com/apache/lucene/pull/17215), checked 2026-12-30 at head `d7f228d4a627ad5318c8197103f64323abced46e`, replaces the per-document packed DocMap used during merges with live-document rank information: a word-level prefix count plus a popcount within the current bitmap word. It also avoids building a map for contiguous deletion runs and retains a fallback for unsupported live-doc bitsets. PR-attached merge results for a 33-million-document Wikipedia index with 27 segments report 8.9–18.2% lower merge CPU and 86.0–91.8% less DocMap heap across 1–99% deletions. The initial no-deletion run reported a 7.3% CPU regression and was not consistently reproduced. OpenSearch shard-split results report 5.9% lower CPU and 4.0% lower elapsed time. These are upstream results; the PR reports `./gradlew check` passing. | Hatrie's adjacent owner is `hat/hatCache/memory_compaction.go`: `compactStorageSlice` builds a per-slot `[]int32` remap from `reusableIndexes.bits`, and `remapCompactedRoot` applies it while `CompactMemory` rebuilds the in-memory typed backing stores. Hatrie compacts reusable backing slots, not Lucene live-document ordinals during segment merges. | Hold as a possible remap representation for the existing compaction path, not a direct port. The existing `HATCACHE-MEMORY-COMPACTION-KNOWN-LIVE-REMAP-001` same-owner unchanged-source A/A closed on 2026-11-26: five of six cells failed spread gates, including sparse and dense 100,000-slot cases. Do not retry that schedule or candidate timing unchanged. Require a materially different preregistered control method or controlled runtime with stable controls, then exact parity before candidate timing. No exact Lucene-rank Hatrie attempt or candidate timing exists. |"""
FTS_250_CROSSWALK_ROW_CP4849 = """| FTS-250 | No exact Product row for Lucene live-document rank-to-DocMap translation; CH-U15's packed predicate-result words are query masks, not merge document maps. | No exact Engine row; MZ-032's remap sidecar translates late-data frontiers, not document ordinals. | No exact Backlog owner for the Lucene segment-merge DocMap representation. | C245's persistent TTL deletion bitmap is adjacent storage reuse, but it reads deletion masks and key columns rather than remapping merge document IDs. | RPD-031's per-shard compaction index/key-map memory budget is adjacent capacity control; Hatrie has no matching persistent segment index writer. | Lucene #17215 replaces per-document merge DocMap values with live-document rank counts, skips maps for contiguous deletion runs, and falls back for unsupported bitsets. Upstream reports 8.9–18.2% lower merge CPU and 86.0–91.8% lower DocMap heap on a 33M-document, 27-segment Wikipedia index across 1–99% deletions; the initial no-deletion result regressed CPU by 7.3%. Hatrie's `CompactMemory` already maps reusable-slot bitmaps into dense backing positions, but its unit is in-memory backing slots rather than segment document ordinals. The same-owner known-live-remap A/A failed stability in five of six cells in 2026-11; no rank-remap candidate attempt or timing exists. | Hold for a materially different stable control method or controlled runtime and exact parity; do not replay the closed known-live-remap schedule unchanged. Preserve memory-compaction results, errors, and behavior. |"""
ADOPTION_LIVE_DOC_RANK_REMAP_CP4849 = """| live-doc-rank-remap | FTS-250 | held | CP4849 | Lucene #17215 uses live-doc word-prefix ranks plus popcount to map merge document IDs and reports lower merge CPU/DocMap heap upstream. Hatrie's existing CompactMemory remaps reusable backing slots, but its known-live same-owner A/A failed stability in five of six cells. Reopen only with materially different stable controls or a controlled runtime, then exact parity. No local rank-remap timing exists. |"""
BENCHMARK_SECTION_CP4849 = """<a id="cp4849-source-screen-lucene-pr-17215-live-document-rank-remapping-2026-12-30"></a>
## CP4849 source screen: Lucene PR #17215 live-document rank remapping — 2026-12-30

Lucene PR #17215 replaces the per-document `PackedLongValues` merge DocMap
with live-document ranks: a prefix count at each bitmap word and a popcount
within the selected word. It avoids constructing a map for contiguous delete
runs and retains a fallback for unsupported live-doc bitsets. Its PR-attached
Wikipedia results use 33 million documents and 27 segments with deletion
fractions from 1% through 99%; they report 8.9–18.2% lower merge CPU and
86.0–91.8% less DocMap heap. The initial no-deletion run reported 7.3% higher
CPU, which was not consistently reproduced. OpenSearch shard-split results
report CPU lower by 5.9% and elapsed time lower by 4.0%. The PR reports
`./gradlew check` passing. These results are upstream and do not measure Hatrie.

Hatrie's adjacent owner is `hat/hatCache/memory_compaction.go`:
`compactStorageSlice` creates a per-slot `[]int32` remap from the
`reusableIndexes.bits` bitmap, and `remapCompactedRoot` applies it while
`CompactMemory` rebuilds in-memory typed backing. This compacts reusable
backing slots, not live document IDs while merging persistent FTS segments.
No exact Product, Engine, Backlog, or Round 2 row owns the Lucene DocMap
representation. RPD-031 bounds compaction index/key-map memory and C245 reads
a persistent deletion bitmap, but both have different owners and outputs.

The same-owner `HATCACHE-MEMORY-COMPACTION-KNOWN-LIVE-REMAP-001` closed at
unchanged-source A/A on 2026-11-26: five of six cells exceeded spread gates,
including sparse and dense 100,000-slot cases. Candidate timing and production
edits were skipped. Do not retry that schedule unchanged. FTS-250 is held as
a possible existing-path remap representation only; reopen after a materially
different preregistered control method or controlled runtime passes stable
controls, then require exact parity before candidate timing. No Lucene-rank
Hatrie attempt or candidate timing exists. The existing memory-compaction
benchmark's full cycle and CPU/alloc results are adjacent context, not a
measurement of this rank-remap candidate. No Go test, implementation, API, or
behavior change ran.
"""
CP4849_CLEANUP_PENDING = """## CP4849 source-inventory validation — 2026-12-30

- Existing catalog gates passed before the CP4849 updater edit: 249/249 FTS rows, 1,083 unique IDs, zero unmapped, 1,362 edges, 1,088 mechanisms (588 represented, 263 excluded, 237 held), zero unresolved, and zero eligible.
- CP4849 test-first assertions were added before `source_edits_cp4849`; the first updater self-test failed as expected with `NameError: source_edits_cp4849 not defined` before catalog writes. Its immediate owned-temp audit was total 0 and the exact FTS-source prefix scan was empty.
- After the updater implementation, a self-test assertion expected lowercase `do not retry` while the benchmark evidence used `Do not retry`; the fixture failed before catalog writes. Its immediate owned-temp audit returned total 0 and remaining []. The assertion now matches the saved evidence wording.
- After the receipt was recorded, `verify-fts-source-catalog-update` failed before writes because it tried to regenerate the cleanup section before recognizing the completed receipt. Its immediate owned-temp audit returned total 0 and remaining []. `planned_files` now skips only the receipt-complete cleanup path before applying the remaining comparisons; a fixture exercises apply, receipt, and verification in order.
- Refreshing the completion time after that verifier fix initially failed before writes because the CP4849 receipt helper matched only the pending checkbox. Its immediate owned-temp audit returned total 0 and remaining []. The helper now refreshes the completed CP4849 section in place; the fixture covers both initial recording and refresh.
- The reviewed source and local path are distinct: Lucene ranks live document IDs for persistent segment merges; Hatrie `CompactMemory` remaps reusable in-memory backing slots. The same-owner known-live-remap A/A remains closed after five of six unstable controls. No candidate timing or code change ran.
- Final catalog/Markdown validation, exact temporary cleanup, publication, and completion receipt remain pending. The existing `HATCACHE-MEMORY-COMPACTION-KNOWN-LIVE-REMAP-001` evidence under `recovery-artifacts/memory-compaction-known-live-remap-20261126/` is retained.
"""
CP4846_CLEANUP_PENDING = """## CP4846 source-inventory validation — 2026-12-30

- The baseline FTS source-updater self-test and the FTS map/crosswalk and catalog-adoption validators passed before edits at 246/246 FTS rows, 1,080 IDs, zero unmapped, 1,359 edges, and 1,085 mechanisms (588 represented, 261 excluded, 236 held), with zero unresolved or eligible. Each immediate owned-temp audit was zero and exact `hatrie-fts-source-*` and `hatrie-catalog-adoption-*` scans were empty.
- The CP4846 source-updater test-first assertion was added first. The updater self-test then failed as expected with `NameError: source_edits_cp4846 not defined` before catalog writes. Immediate owned-temp status was total 0 and the exact `hatrie-fts-source-*` scan was empty.
- After implementation, one updater self-test invocation hit a Python `SyntaxError` because the new receipt fixture assigned `ROOT` before the existing function-level `global ROOT`; moving the declaration to the start of `self_test` fixed it. The next self-test caught a fixture phrase mismatch (`4.8 GB` versus the recorded `4,800 MB`); the assertion was corrected. Both failed runs were before any catalog write and each immediate owned-temp audit was zero.
- The completed updater self-test and CP4846 receipt fixture passed after those fixes; its private temporary fixture directory was removed on return.
- OpenSearch PR #23768 is open, non-draft, and mergeable at head `06442d58bcaf7b4251659fa498942562e5655508`, with one commit and two changed files. It sizes per-parent terms result structures from the owning bucket's collected term count when `min_doc_count > 0`, preserving global ordinals when zero-count buckets must be emitted. The author reports identical response SHA-256 and 4,800 MB of outside-TLAB allocations before versus zero events after for 1,000 parents and 50 terms each; these are upstream, not Hatrie measurements.
- Hatrie's columnar SQL aggregate owners create states only when matched keys appear and have no nested per-parent terms result array. MZ-026's 20,000-row code-keyed grouping benchmark is a different flat-group mechanism. No exact local attempt, failed candidate, or matched timing exists. No Go test, implementation, or Hatrie behavior change ran.
- CP4846 adds excluded FTS-247. Final catalog and Markdown validation, exact temporary cleanup, publication, and completion receipt remain pending. The preflight worktree had no staged, modified, or nonignored untracked paths; the 27 classified ignored helper, recovery, and generated Svelte paths remain preserved.
"""
PENDING_CP4845 = """## CP4845 — Tantivy PR #3231 conjunction scoring and bounds screen

- [ ] Screen PR #3231 separately under existing FTS-001. Compare its exact-parity and source performance evidence against Hatrie's ranked scorer and closed WAND calibration history; do not assume it is transferable or retry unchanged unstable controls. Record the result before considering any implementation."""
BENCHMARK_SECTION_CP4845 = """<a id="fts-001-source-screen-tantivy-pr-3231-conjunction-score-and-pruning-bounds-2026-12-30"></a>
## FTS-001 source screen: Tantivy PR #3231 conjunction score and pruning bounds — 2026-12-30

As checked 2026-12-30, [Tantivy PR #3231](https://github.com/quickwit-oss/tantivy/pull/3231)
is open, non-draft, mergeable, and at head `9770817a8f4176047660fb34f864d80ab60b8444`.
It has seven commits and seven changed files. The review API returned no
submitted reviews. The comment timeline contains an automated review summary
with no findings and an author request for maintainer approval of fork CI.
The PR body reports 2,147/2,129/2,039 passing tests across main, Quickwit, and
no-default-feature matrices, plus clippy, nightly formatting, all-feature
build, both doctest matrices, and benchmark compilation.

The PR fixes three correctness failures in conjunction Block-WAND. At an
adjacent `next_down()` cutoff, four-term pruning omitted a qualifying document;
with fieldnorms disabled it selected the wrong top hit; and a frequency
quantized to 255 then decoded as `u32::MAX` could underestimate the canonical
score by one ULP. The fix keeps emitted-score addition in the same grouping as
`Intersection::score`, reconstructs serializer statistics consistently,
outward-corrects bounds when query averages differ, and falls back to global
or canonical scoring for unsupported norms, weights, quantized frequencies,
and unavailable blocks. No public API, dependency, or index-format change is
reported.

The author reports three quiet release-process pairs in old/new, new/old,
old/new order. Each row has five warm pairs followed by 100 alternating native
and generic samples. Across all three runs, the fixed build matched canonical
top-10 addresses/order and score bits on all 27 fixtures. The table gives
selected four-segment p50 ranges in milliseconds; limit 10. These are source
results, not Hatrie measurements.

| Corpus | Terms | Main native | Fixed native | Canonical generic | Main matched canonical? |
| --- | ---: | ---: | ---: | ---: | --- |
| Independent | 2 | 0.179–0.181 | 0.185–0.190 | 0.563–0.575 | yes |
| Independent | 3 | 0.560–0.641 | 0.483–0.562 | 0.892–0.904 | yes |
| Correlated | 2 | 0.140–0.140 | 0.148–0.153 | 0.347–0.357 | yes |
| Correlated | 3 | 0.408–0.420 | 0.323–0.343 | 0.510–0.512 | yes |
| Skewed averages | 2 | 0.152–0.154 | 0.251–0.273 | 0.571–0.586 | no |
| Skewed averages | 3 | 0.357–0.386 | 0.555–0.585 | 0.910–0.914 | yes |
| Skewed averages | 4 | 0.799–0.825 | 0.936–0.960 | 1.083–1.099 | no |
| Independent, high arity | 16 | 1.115–1.147 | 1.098–1.109 | 0.914–0.924 | no |
| Correlated, high arity | 16 | 1.439–1.462 | 0.998–1.034 | 1.521–1.536 | no |

The results are mixed: several 2-term and skewed 3-term fixed cases are slower,
while some 3-term and correlated high-arity cases improve. Main is incorrect on
four displayed cases, so those timing differences are not equivalent-correctness
speedups. The PR makes no universal zero-regression claim.

Hatrie's production `TokenPostingsIndex.MatchRankedInto` unions term postings
and scores matching rows using a corpus-wide average. It has no conjunction
intersection scorer, per-segment posting blocks, quantized block maxima, or
serialized skip metadata. The test-only CHU48 WAND candidate also handles a
posting union: it uses outward-rounded global per-term bounds and recomputes
accepted scores through the exact Hatrie scorer in stored-term order. Existing
`TestCHU48WANDCandidate` parity/lifecycle evidence covers that candidate, not
Tantivy's intersection implementation or the PR's adjacent-cutoff fixtures.

Both registered unchanged-source CHU48 WAND A/A schedules remain closed on
instability before candidate timing; do not retry them unchanged. No exact
PR-3231 Hatrie implementation attempt or matched local timing exists. Keep
#3231 nested under existing FTS-001 with no new source ID. Direct transfer is
not eligible without a matching production conjunction owner; no Hatrie code,
contract, or behavior changed.
"""
CP4845_CLEANUP_PENDING = """## CP4845 source-inventory validation — 2026-12-30

- The existing FTS updater self-test passed before edits in 0.73 s; immediate owned-temp status was total 0 and the exact top-level `hatrie-fts-source-*` scan was empty.
- The test-first CP4845 source assertion was added before its implementation. `make -s test-fts-source-catalog-update` then failed with the expected `NameError: source_edits_cp4845 not defined` before catalog writes. Immediate owned-temp status was total 0 and the exact top-level source-prefix scan found no paths.
- The current-source review finds a behavior-correctness repair for Tantivy conjunction Block-WAND, with mixed source-only timing and no matching Hatrie conjunction owner. Existing Hatrie WAND parity evidence is for a test-only posting-union candidate; the closed unstable A/A schedules remain no-retry. No Hatrie test, candidate timing, or implementation ran.
- Two post-apply `verify-fts-catalog-crosswalk` attempts failed without writing files: first the link slug differed from the heading; after correcting it, the validator still required an explicit HTML anchor. The matching named anchor was added and the self-test now checks it. Immediate owned-temp audits remained zero after both failures.
- Source inventory updates and catalog/Markdown validation passed. Source commit and completion receipt remain pending. Preserve the 27 classified ignored local helpers, recovery evidence, and generated Svelte output/dependencies; no nonignored stray paths existed at preflight.
"""


def read_text(path: Path) -> str:
    return path.read_bytes().decode("utf-8")


def atomic_write(path: Path, content: bytes, mode: int) -> None:
    fd, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    temp_path = Path(temp_name)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(temp_path, mode)
        os.replace(temp_path, path)
        dir_fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    finally:
        if temp_path.exists():
            temp_path.unlink()


def planned_files(snapshot_at: str, screen: str = "cp4810", skip_pending_cleanup: bool = False) -> list[tuple[Path, bytes, bytes, int]]:
    if screen == "cp4810":
        edits_for_screen = source_edits(snapshot_at)
    elif screen == "cp4811":
        edits_for_screen = source_edits_cp4811(snapshot_at)
    elif screen == "cp4812":
        edits_for_screen = source_edits_cp4812(snapshot_at)
    elif screen == "cp4813":
        edits_for_screen = source_edits_cp4813(snapshot_at)
    elif screen == "cp4814":
        edits_for_screen = source_edits_cp4814(snapshot_at)
    elif screen == "cp4815":
        edits_for_screen = source_edits_cp4815(snapshot_at)
    elif screen == "cp4816":
        edits_for_screen = source_edits_cp4816(snapshot_at)
    elif screen == "cp4817":
        edits_for_screen = source_edits_cp4817(snapshot_at)
    elif screen == "cp4818":
        edits_for_screen = source_edits_cp4818(snapshot_at)
    elif screen == "cp4819":
        edits_for_screen = source_edits_cp4819(snapshot_at)
    elif screen == "cp4820":
        edits_for_screen = source_edits_cp4820(snapshot_at)
    elif screen == "cp4821":
        edits_for_screen = source_edits_cp4821(snapshot_at)
    elif screen == "cp4823":
        edits_for_screen = source_edits_cp4823(snapshot_at)
    elif screen == "cp4824":
        edits_for_screen = source_edits_cp4824(snapshot_at)
    elif screen == "cp4825":
        edits_for_screen = source_edits_cp4825(snapshot_at)
    elif screen == "cp4827":
        edits_for_screen = source_edits_cp4827(snapshot_at)
    elif screen == "cp4828":
        edits_for_screen = source_edits_cp4828(snapshot_at)
    elif screen == "cp4829":
        edits_for_screen = source_edits_cp4829(snapshot_at)
    elif screen == "cp4830":
        edits_for_screen = source_edits_cp4830(snapshot_at)
    elif screen == "cp4831":
        edits_for_screen = source_edits_cp4831(snapshot_at)
    elif screen == "cp4833":
        edits_for_screen = source_edits_cp4833(snapshot_at)
    elif screen == "cp4834":
        edits_for_screen = source_edits_cp4834(snapshot_at)
    elif screen == "cp4835":
        edits_for_screen = source_edits_cp4835(snapshot_at)
    elif screen == "cp4836":
        edits_for_screen = source_edits_cp4836(snapshot_at)
    elif screen == "cp4837":
        edits_for_screen = source_edits_cp4837(snapshot_at)
    elif screen == "cp4838":
        edits_for_screen = source_edits_cp4838(snapshot_at)
    elif screen == "cp4839":
        edits_for_screen = source_edits_cp4839(snapshot_at)
    elif screen == "cp4840":
        edits_for_screen = source_edits_cp4840(snapshot_at)
    elif screen == "cp4841":
        edits_for_screen = source_edits_cp4841(snapshot_at)
    elif screen == "cp4845":
        edits_for_screen = source_edits_cp4845(snapshot_at)
    elif screen == "cp4846":
        edits_for_screen = source_edits_cp4846(snapshot_at)
    elif screen == "cp4847":
        edits_for_screen = source_edits_cp4847(snapshot_at)
    elif screen == "cp4848":
        edits_for_screen = source_edits_cp4848(snapshot_at)
    elif screen == "cp4849":
        edits_for_screen = source_edits_cp4849(snapshot_at)
    elif screen == "cp4850":
        edits_for_screen = source_edits_cp4850(snapshot_at)
    elif screen == "cp4851":
        edits_for_screen = source_edits_cp4851(snapshot_at)
    elif screen == "cp4852":
        edits_for_screen = source_edits_cp4852(snapshot_at)
    elif screen == "cp4854":
        edits_for_screen = source_edits_cp4854(snapshot_at)
    elif screen == "cp4855":
        edits_for_screen = source_edits_cp4855(snapshot_at)
    elif screen == "cp4857":
        edits_for_screen = source_edits_cp4857(snapshot_at)
    elif screen == "cp4858":
        edits_for_screen = source_edits_cp4858(snapshot_at)
    elif screen == "cp4859":
        edits_for_screen = source_edits_cp4859(snapshot_at)
    elif screen == "cp4860":
        edits_for_screen = source_edits_cp4860(snapshot_at)
    elif screen == "cp5217":
        edits_for_screen = source_edits_cp5217(snapshot_at)
    elif screen == "cp5218":
        edits_for_screen = source_edits_cp5218(snapshot_at)
    elif screen == "cp5219":
        edits_for_screen = source_edits_cp5219(snapshot_at)
    else:
        raise ValueError(f"unknown source screen {screen!r}")
    grouped: dict[str, list[Edit]] = {}
    for edit in edits_for_screen:
        grouped.setdefault(edit.path, []).append(edit)
    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path) if cleanup_path.exists() else ""
    completed_receipt = cleanup_path.exists() and source_update_receipt_is_complete(cleanup_text, screen)
    snapshot_date = snapshot_at.split(" ", 1)[0]
    pending_heading = f"## {screen.upper()} source-inventory validation — {snapshot_date}"
    cleanup_pending = pending_heading in cleanup_text and re.search(r"receipt remains? pending\.", cleanup_text) is not None
    result: list[tuple[Path, bytes, bytes, int]] = []
    for relative, edits in grouped.items():
        if (completed_receipt or (skip_pending_cleanup and cleanup_pending)) and relative == "TMP_TEST_CLEANUP_20261010.md":
            continue
        path = ROOT / relative
        original = path.read_bytes()
        content = original.decode("utf-8")
        for edit in edits:
            content = apply_edit(content, edit)
        if content.encode("utf-8") != original:
            result.append((path, original, content.encode("utf-8"), stat.S_IMODE(path.stat().st_mode)))
    return result


def plan(snapshot_at: str, apply: bool, screen: str = "cp4810") -> None:
    files = planned_files(snapshot_at, screen)
    if not files:
        print("FTS source update is already applied")
        return
    if not apply:
        for path, before, after, _ in files:
            print(f"--- {path.relative_to(ROOT)} ({len(before)} -> {len(after)} bytes)")
            diff = difflib.unified_diff(
                before.decode("utf-8").splitlines(keepends=True),
                after.decode("utf-8").splitlines(keepends=True),
                fromfile=f"a/{path.relative_to(ROOT)}",
                tofile=f"b/{path.relative_to(ROOT)}",
            )
            for line in diff:
                line = line.rstrip("\n")
                if len(line) > 240:
                    line = f"{line[:237]}... [truncated; {len(line)} chars]"
                print(line)
        return
    completed: list[tuple[Path, bytes, int]] = []
    try:
        for path, before, after, mode in files:
            atomic_write(path, after, mode)
            completed.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(completed):
            atomic_write(path, before, mode)
        raise
    print(f"Applied {screen.upper()} source inventory update to {len(files)} files")


def source_update_receipt_is_complete(text: str, screen: str) -> bool:
    match = re.fullmatch(r"cp([0-9]{4})", screen)
    if match is None:
        return False
    number = int(match.group(1))
    markers = re.findall(
        rf"(?m)^## {re.escape(screen.upper())} source-inventory validation — [0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}$",
        text,
    )
    if len(markers) != 1:
        return False
    marker = markers[0]
    start = text.index(marker)
    end = text.find("\n## ", start + len(marker))
    section = text[start:] if end < 0 else text[start:end]
    completion = f"{screen.upper()} is complete and CP{number + 1:04d} remains open."
    return "Source commit " in section and completion in section


def verify_source_update(snapshot_at: str, screen: str = "cp4810") -> None:
    pending = planned_files(snapshot_at, screen, skip_pending_cleanup=True)
    if pending:
        paths = ", ".join(str(path.relative_to(ROOT)) for path, *_ in pending)
        raise ValueError(f"{screen.upper()} source update is incomplete: {paths}")
    print(f"{screen.upper()} source inventory update: verified")


def receipt(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    done = (
        f"- [x] {completed_at} ({elapsed}) CP4810 screened Lucene PR #17191's run-container proposal and added FTS-228 as held. Hatrie's current RoaringBitmap owner is relevant, but public snapshot/visitor contracts expose only arrays and bitsets and no matched local benchmark exists. Baseline Roaring transition/range tests passed. The first post-edit adoption gate caught a stale prose total; it was corrected and the full catalog gates passed at 228/228 FTS rows, 1,060 IDs, zero unmapped, 1,339 edges, 1,065 mechanisms (586 represented, 245 excluded, 234 held), and zero eligible. Owned-temp audits were zero. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4810, done))
    next_item = """## CP4811 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Select the next distinct open Redpanda or leading FTS/Tantivy mechanism; check current source status, local owner/caller, overlap, performance evidence, and failed-attempt history before proposing implementation."""
    if "## CP4811 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    old = "- Post-edit catalog validation pending."
    new = "- The first post-edit combined catalog command failed in `test_catalog_adoption.AdoptionTests.test_inventory_summary_tracks_all_sources`: the FTS row was updated but the prose total still read 227 IDs/1,059 audited IDs. No code or candidate timing ran; the exact summary line was added to the updater. The rerun passed: FTS self-test 15, FTS map/crosswalk 228/228, inspiration self-test 12, adoption tests 8, 1,060 IDs, zero unmapped, 1,339 edges, and 1,065 mechanisms (586 represented, 245 excluded, 234 held, zero unresolved, zero eligible). `git diff --check` passed. Immediate owned-temp audit returned total 0, `remaining: []`."
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "replace", old, new))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4810 publication receipt and final validation")


def receipt_cp4811(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    done = (
        f"- [x] {completed_at} ({elapsed}) CP4811 screened open Lucene PR #17219 and added FTS-229 as excluded. The upstream CPU results do not measure Hatrie, which has no persistent multi-valued DocValues writer or segment-merge consumer; in-memory tuple/column offsets are different. No Hatrie code or candidate timing ran. Three read-only planning failures and two post-apply source-verification failures were recorded and corrected before idempotent source and full catalog gates passed: 229/229 FTS rows, 1,061 IDs, zero unmapped, 1,340 edges, 1,066 mechanisms (586 represented, 246 excluded, 234 held), and zero eligible. Owned-temp audit total was 0. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4811, done))
    next_item = """## CP4812 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Select one unreviewed mechanism from current Redpanda or leading FTS/Tantivy sources; check source status, local owner/caller, overlap, evidence, and prior failures before proposing an implementation."""
    if "## CP4812 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    old = "- Post-edit catalog validation pending."
    new = "- The three read-only planning failures and two post-apply source-verification failures above were corrected; idempotent CP4811 source verification then passed. Final combined catalog validation passed: FTS self-test 15, FTS map/crosswalk 229/229, inspiration self-test 12, adoption tests 8, 1,061 IDs, zero unmapped, 1,340 edges, and 1,066 mechanisms (586 represented, 246 excluded, 234 held, zero unresolved, zero eligible). Benchmark Markdown validation and `git diff --check` passed. Immediate owned-temp audit returned total 0, `remaining: []`."
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "replace", old, new))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4811 publication receipt and final validation")


def receipt_cp4812(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    done = (
        f"- [x] {completed_at} ({elapsed}) CP4812 screened open Tantivy PR #3283 and deduplicated its positional-delta merge reuse under existing FTS-017; no new FTS ID was added. Upstream low-cardinality merge cases report 6.7–13.0% lower medians, while unique-term controls are at noise. Hatrie's TT-024 stores absolute positions in memory and emits deltas directly into one HTI1 snapshot; it has no segment-merge writer or in-repository non-test BuildTextIndex caller. No Hatrie candidate timing or production edit ran. Full catalog gates passed at 229/229 FTS rows, 1,061 IDs, zero unmapped, 1,340 edges, 1,066 mechanisms (586 represented, 246 excluded, 234 held), and zero eligible. Benchmark Markdown validation and git diff check passed; owned-temp audit total was 0. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4812, done))
    next_item = """## CP4813 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen one distinct mechanism from current Redpanda or leading FTS/Tantivy sources; check source status, local owner/caller, overlap, performance evidence, and prior failures before proposing implementation."""
    if "## CP4813 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    new = f"- CP4812 is deduplicated under existing FTS-017; no source ID or mechanism was added. Post-edit gates passed: FTS 229/229; 1,061 IDs, zero unmapped, 1,340 edges, 1,066 mechanisms (586 represented, 246 excluded, 234 held), global eligible 0; FTS self-test 15, inspiration self-test 12, adoption tests 8, source-updater self-test, benchmark Markdown validation, and diff check. No Go candidate test or timing ran because Hatrie has no matching segment-merge owner. Every immediate owned-temp audit returned total 0, remaining: []. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "replace", CLEANUP_RECEIPT_OLD, new))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4812 publication receipt and final validation")


def receipt_cp4813(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    done = (
        f"- [x] {completed_at} ({elapsed}) CP4813 screened draft Tantivy PR #3395 and deduplicated it under existing FTS-057; no FTS ID or mechanism was added. Its open #3392 U128 and #3391 LinearRuns dependencies are already covered by FTS-224/223, and #3395 has no comparative performance result. Hatrie has no segment-backed FTS fast-field owner or non-test ranked caller; generated IDs would change row-ID tie order and add schema/query behavior. Closed WAND A/A attempts are separate. No Hatrie code or candidate timing ran. Full catalog gates passed at 229/229 FTS rows, 1,061 IDs, zero unmapped, 1,340 edges, 1,066 mechanisms (586 represented, 246 excluded, 234 held), and zero eligible. Source-updater, FTS, crosswalk, inspiration, adoption, benchmark Markdown, and diff checks passed; owned-temp audit total was 0. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4813, done))
    next_item = """## CP4814 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next distinct mechanism from current Redpanda or leading FTS/Tantivy sources; check current source status, local owner/caller, overlap, performance evidence, and failed-attempt history before proposing implementation."""
    if "## CP4814 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"- CP4813 deduplicates draft Tantivy #3395 under FTS-057; no ID or mechanism was added. Post-edit gates passed: FTS 229/229; 1,061 IDs, zero unmapped, 1,340 edges, 1,066 mechanisms (586 represented, 246 excluded, 234 held), global eligible 0; FTS self-test 15, inspiration self-test 12, adoption tests 8, updater verification, benchmark Markdown validation, and diff check. No Hatrie candidate code, parity test, or timing ran because the direct transfer changes ranking ties and adds schema/query behavior. Every immediate owned-temp audit returned total 0, remaining: []. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "replace", CP4813_CLEANUP_PENDING, cleanup_done))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4813 publication receipt and final validation")


def receipt_cp4814(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        f"- [x] {completed_at} ({elapsed_display}) CP4814 screened open OpenSearch PR #24161 and added FTS-230 as excluded. The source unwraps BoostQuery so a date range under bool.filter reaches the existing points-index histogram rewrite, with guards for positive min_score and score-dependent subaggregations. Its 53x hourly and 18x minute results are OpenSearch measurements; top-level range was already optimized, one minute aggregation was 5% slower in one comparison, and avg showed no consistent gain. Hatrie has no points index or SQL date-histogram caller; TypedTable.Histogram is an independent snapshot API. FTS-054 interval skipping, FTS-069 bulk collection, and the old range-histogram planner regression are distinct. No exact local attempt or candidate timing exists; no production behavior changed. Full gates passed at 230/230 FTS rows, 1,062 IDs, zero unmapped, 1,341 edges, 1,067 mechanisms (586 represented, 247 excluded, 234 held), and zero eligible. FTS self-test 15, crosswalk, inspiration self-test 12, adoption tests 8, updater verification, benchmark Markdown, and diff checks passed; owned-temp audits were empty. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4814, done))
    next_item = """## CP4815 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen one distinct current source mechanism; verify source status, local owner/caller, overlap, performance evidence, and failed-attempt history before proposing implementation."""
    if "## CP4815 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4814 source-inventory validation — 2026-12-29

- Baseline gates passed before edits: FTS 229/229, 1,061 IDs, zero unmapped, 1,340 edges, 1,066 mechanisms (586 represented, 246 excluded, 234 held), zero eligible; owned-temp inventory was empty.
- The first post-apply verification stopped at `INSPIRATION_CROSSWALK.md`: the updater's line replacement matched its old prefix even though the full appended replacement was already present. The helper self-test had passed; later catalog gates in that command were skipped. The line-replace guard now checks the full replacement first, and a focused overlapping-replacement self-test passes. The rerun's plan was idempotent and all catalog gates passed. No temporary paths remained.
- OpenSearch PR #24161 remains open and non-draft. It recognizes a range under `bool.filter` for an existing points-index date-histogram path and skips that path for positive `min_score` or score-dependent subaggregations. Upstream reports 53x hourly and 18x minute bool-filter cases on the first 10M `big5` documents; top-level range was already optimized, one minute aggregate was 5% slower in one comparison, and avg had no consistent gain.
- Hatrie has no compatible points-index/date-aggregation owner or SQL caller. `TypedTable.Histogram` is a separate exact snapshot API. FTS-054 interval skipping and FTS-069 bulk collection are adjacent, distinct mechanisms; the earlier range-histogram planner regression is a different method. No exact local attempt or Hatrie candidate timing exists. No production code or behavior changed.
- Post-edit gates passed at FTS 230/230, 1,062 IDs, zero unmapped, 1,341 edges, 1,067 mechanisms (586 represented, 247 excluded, 234 held), zero eligible; FTS self-test 15, crosswalk, inspiration self-test 12, adoption tests 8, updater verification, benchmark Markdown, and diff checks passed. Immediate owned-temp audits returned total 0, `remaining: []`.
- Git inventory: only local `master` and `origin/master`, synchronized 0/0. No staged, modified, or nonignored untracked paths. The 27 pre-existing ignored paths remain classified and preserved: 18 local branch-review/recovery helpers, seven recovery-evidence paths, and two generated Svelte output/dependency directories.
- Source commit {source_commit} is verified on origin/master with zero ahead/behind. CP4814 is complete; the next source screen is CP4815."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4814 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4813 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4814 publication receipt and final validation")


def receipt_cp4815(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        f"- [x] {completed_at} ({elapsed_display}) CP4815 screened Lucene PR #17140 / issue #17129 and added FTS-231 as excluded. As checked 2026-12-29, the PR is open with one commit, no reviews, and no labels. Lucene's upstream JMH shows 2.1–3.1x reuse-only gains for repeated dictionaries without flush, but 0.97x all-unique; with flush repeated cases range 1.6–2.0x and all-unique 0.96x is within error. Hatrie has no dictionary-ordinal inverted-index writer or non-test caller for MaterializedSource.BuildTextIndex; FTS-216 and FTS-219 are distinct stages. No exact Hatrie attempt or candidate timing exists, and no production behavior changed. Catalog gates passed at FTS 231/231, 1,063 IDs, zero unmapped, 1,342 edges, 1,068 mechanisms (586 represented, 248 excluded, 234 held), and zero eligible. Updater self-test, FTS/crosswalk, inspiration, adoption, benchmark Markdown, and diff checks passed; owned-temp audit was empty. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4815, done))
    next_item = """## CP4816 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen a distinct current source mechanism; check source status, local owner/caller, catalog overlap, performance evidence, and failed-attempt history before proposing implementation."""
    if "## CP4816 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4815 source-inventory validation — 2026-12-29

- Baseline gates passed before edits: FTS 230/230, 1,062 IDs, zero unmapped, 1,341 edges, 1,067 mechanisms (586 represented, 247 excluded, 234 held), zero eligible; owned-temp inventory was empty.
- Lucene issue #17129 and PR #17140 were checked against GitHub on 2026-12-29. The PR is open, with one commit, no reviews, and no labels. Its repeated-dictionary and all-unique timings are upstream JMH only; no Hatrie timing was run.
- Hatrie has no dictionary-ordinal inverted-index writer. `TokenPostingsIndex.Upsert` accepts raw text, and `MaterializedSource.BuildTextIndex` has no non-test repository caller. FTS-216 expression-result caching and FTS-219 direct term-ID indexing are distinct stages. No exact FTS-231 local attempt was found; no production code or behavior changed.
- Post-edit catalog gates passed at FTS 231/231, 1,063 IDs, zero unmapped, 1,342 edges, 1,068 mechanisms (586 represented, 248 excluded, 234 held), zero eligible. Updater self-test, FTS and crosswalk checks, inspiration tests, adoption tests, benchmark Markdown validation, and `git diff --check` passed. Immediate owned-temp audits returned total 0, `remaining: []`.
- Git inventory: only `scripts/update_fts_source_catalog.py` was modified for the task before publication; no staged or nonignored untracked paths existed. The ignored inventory is classified and preserved: 18 local review/recovery helper files, eight recovery-evidence files across seven directories, and two generated Svelte output/dependency directories (28 `git status --ignored=matching` entries). The earlier compact count of 27 counted the two MZ-025 log files as one directory; no path was added or deleted during CP4815.
- Source commit {source_commit} is verified on origin/master with zero ahead/behind. CP4815 is complete; CP4816 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4815 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4814 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4815 publication receipt and final validation")


def receipt_cp4816(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        f"- [x] {completed_at} ({elapsed_display}) CP4816 screened open Tantivy PR #3190 and added FTS-232 as excluded. The PR reuses already-loaded sparse regex-phrase doc IDs while filling its bucket bitset; its description has parity tests but no quantified timing or allocation results. Hatrie's exact phrase index uses rarest-pair bitmaps plus stored-sequence verification and has no regex-phrase owner or caller. SQL regex filters work on values. FTS-147/148/149 are adjacent but distinct, with their prior blocked or closed controls left unchanged. No Hatrie implementation, candidate test, or timing ran. Catalog gates passed at FTS 232/232, 1,064 IDs, zero unmapped, 1,343 edges, 1,069 mechanisms (586 represented, 249 excluded, 234 held), and zero eligible. Updater self-test, FTS/crosswalk, inspiration, adoption, benchmark Markdown, and diff checks passed; owned-temp audit was empty. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4816, done))
    next_item = """## CP4817 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen another current source mechanism; compare its exact owner and caller with existing catalogs, benchmark evidence, and failed-attempt history before proposing implementation."""
    if "## CP4817 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4816 source-inventory validation — 2026-12-29

- Baseline catalog gates passed before edits at FTS 231/231, 1,063 IDs, zero unmapped, 1,342 edges, 1,068 mechanisms (586 represented, 248 excluded, 234 held), zero eligible; owned-temp inventory was empty.
- Tantivy PR #3190 was checked on 2026-12-29: open, non-draft, last updated 2026-10-26, two files (+35/-1). Its description reports focused parity tests, but no quantified performance or allocation benchmark.
- Hatrie's exact phrase index selects the least-populated bigram bitmap and verifies stored token sequences. It has no regex-phrase expansion or separate loaded-postings bitset path; SQL regex works on values. FTS-147/148/149 are adjacent but distinct. No Hatrie candidate test or timing ran; production behavior did not change.
- No FTS-232-specific local failed attempt exists. FTS-147 unchanged-window controls, FTS-148 sparse-ranked-union controls, and FTS-149 pair-write controls were not retried because they test different methods.
- Post-edit catalog gates passed at FTS 232/232, 1,064 IDs, zero unmapped, 1,343 edges, 1,069 mechanisms (586 represented, 249 excluded, 234 held), zero eligible. Updater self-test, FTS/crosswalk, inspiration, adoption, benchmark Markdown, and diff checks passed; immediate owned-temp audits returned total 0, `remaining: []`.
- Git inventory was clean before this item; only the CP4816-owned updater and six inventory/checkpoint files were changed. No unrelated modified or nonignored untracked paths exist. The 28 previously classified ignored entries remain unchanged and are covered by verified `.gitignore` rules.
- Source commit {source_commit} is verified on origin/master with zero ahead/behind. CP4816 is complete; CP4817 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4816 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4815 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4816 publication receipt and final validation")


def receipt_cp4817(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        f"- [x] {completed_at} ({elapsed_display}) CP4817 reconciled open Tantivy PR #3228 under existing FTS-039; no source ID or implementation candidate was added. The PR uses whole-segment bitsets for wider sparse-to-moderate all-term unions during Count and unscored bulk collection. Its Apple M4 Max 53-term Count improved 250 to 92 microseconds while peak allocation rose 276 to 544 KB; broader runs include slower cases, x86/segment thresholds remain unvalidated, and two upstream correctness review findings remain open. Hatrie has no scorer or segment Count path; its related MatchAnyInto density candidate already passed parity but failed unchanged-source controls before candidate timing. No Hatrie test, benchmark, or production change ran. Full gates passed at FTS 232/232, 1,064 IDs, zero unmapped, 1,343 edges, 1,069 mechanisms (586 represented, 249 excluded, 234 held), and zero eligible. Updater self-test, FTS/crosswalk, inspiration, adoption, benchmark Markdown, and diff checks passed; every owned-temp audit returned total 0. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4817, done))
    next_item = """## CP4818 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen one distinct current source mechanism; inspect source status, Hatrie owner/caller, overlap, performance evidence, and failed-attempt history before proposing implementation."""
    if "## CP4818 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4817 source-inventory validation — 2026-12-29

- Baseline catalog gates passed before edits at FTS 232/232, 1,064 IDs, zero unmapped, 1,343 edges, 1,069 mechanisms (586 represented, 249 excluded, 234 held), and zero eligible; the owned-temp inventory was empty.
- The initial updater self-test failed because its receipt fixture supplied `00:10` while expecting `0:10`; no repository document changed and the immediate owned-temp audit was empty. The fixture now uses `0:10`.
- The first source plan failed because the crosswalk replacement anchor included more wording than the exact row. No file was written and the immediate owned-temp audit was empty. The plan now inserts after the unique CP4792 closing line and verifies idempotently.
- The first post-edit source verifier found that the crosswalk planner replayed CP4817 by preserving its CP4792 anchor and appending the same paragraph twice. The immediate owned-temp audit was empty. The updater now inserts after the unique CP4792 closing line; the plan reports "already applied" and source verification passes.
- A later source-verifier rerun found that the pending checklist sentence had changed after validation but its exact planner anchor had not. The immediate owned-temp audit was empty. The updater anchor now matches the verified pending sentence; no catalog content was changed by the failed verification.
- Open, non-draft Tantivy PR #3228 replaces TermSetQuery with Boolean union and adds whole-segment bitsets for wider sparse-to-moderate all-term unions in Count and unscored bulk collection. Its 5M-document Apple M4 Max 53-term sparse Count is 250 to 92 microseconds, while peak allocation rises 276 to 544 KB; two/four-term cases are comparable and broader runs include slower cases. x86/segment threshold validation remains pending, and each active segment adds about max_doc/8 bytes.
- The upstream review summary still flags sole-MustNot Count short-circuit and consumed-bitset count correctness. Hatrie has no scorer union or segment Count path; FTS-039 already owns density-aware MatchAnyInto posting union. The test-only density candidate passed parity, but unchanged-source controls failed before candidate timing. No exact segment-bitset attempt or matched local workload exists.
- No Hatrie implementation, candidate test, or timing ran. Post-edit gates passed: FTS 232/232; 1,064 IDs, zero unmapped, 1,343 edges, 1,069 mechanisms (586 represented, 249 excluded, 234 held), global eligible 0; updater self-test and source verification, FTS/crosswalk, inspiration self-test, adoption audit, benchmark Markdown, and diff checks. Every immediate owned-temp audit returned total 0, remaining: [].
- Git inventory: the task began on synchronized `master` with no staged, modified, or nonignored untracked paths. Only the reviewed source updater and CP4817 documentation/checkpoint paths were included in publication. The 28 intentionally ignored entries remain classified and preserved: 18 local branch-review helpers, eight recovery-evidence files across seven directories, and two generated Svelte output/dependency directories. `.gitignore` rules were verified for each class.
- Source commit {source_commit} is verified on origin/master with zero ahead/behind. CP4817 is complete; CP4818 is the next source screen."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4817 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4816 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4817 publication receipt and final validation")


def receipt_cp4818(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4818 — Tantivy PR #3368 dictionary-block decode and term-ordinal memoization\n\n"
        f"- [x] {completed_at} ({elapsed_display}) CP4818 screened open draft Tantivy PR #3368 under existing FTS-016 and FTS-216; no new source ID or Hatrie candidate was added. It adds internal SSTable dictionary-block iteration and a 16 MB raw-byte cache, plus eager per-term-ordinal JIT evaluation after 16 distinct terms and 2-bit Bool memo pages. The PR reports tests, clippy, and rustfmt passing, but no comparative latency/allocation results; full workspace CI and live high-cardinality-output validation remain in progress. Hatrie stores dictionary values in memory and delegates SSTable internals to Pebble. Its nearby FTS-216 regex-by-code test passed parity but failed unchanged-source controls at 28.17% paired spread before candidate timing; that failure does not measure block decoding. No Hatrie test, benchmark, or production change ran. Catalog gates passed at FTS 232/232, 1,064 IDs, zero unmapped, 1,343 edges, 1,069 mechanisms (586 represented, 249 excluded, 234 held), and zero eligible. Updater self-test/source verification, FTS/crosswalk, inspiration, adoption, benchmark Markdown, and diff checks passed; every owned-temp audit returned total 0. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    legacy_done = done.split("\n\n", 1)[1]
    if done not in goal_text:
        goal_anchor = PENDING_CP4818 if PENDING_CP4818 in goal_text else legacy_done
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", goal_anchor, done))
    next_item = """## CP4819 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen one distinct current source mechanism; inspect source status, Hatrie owner/caller, overlap, performance evidence, and failed-attempt history before proposing implementation."""
    if "## CP4819 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4818 source-inventory validation — 2026-12-29

- Baseline validators passed at FTS 232/232, 1,064 IDs, zero unmapped, 1,343 edges, 1,069 mechanisms (586 represented, 249 excluded, 234 held), and zero globally eligible. Every immediate owned-temp audit returned total 0, `remaining: []`.
- After the CP4818 receipt, the adoption audit failed because the receipt replacement removed the CP4818 checkpoint heading that its ledger row cites. The helper now preserves that heading and its self-test checks it; the post-fix adoption audit passed with 1,064 IDs, zero unmapped, 1,343 edges, and zero eligible.
- The first patch attempt to extend the receipt self-test used an outdated fixture anchor and changed no files. After rereading the current test block, the corrected patch applied and the helper self-test passed.
- The first corrective receipt attempt stopped because the updater still expected the pending checklist text while the published file contained the old completed bullet. It wrote no project documents; the immediate owned-temp audit returned total 0. The helper now repairs both pending and legacy completed forms, and its self-test covers both.
- The initial CP4818 receipt self-test failed on an assertion capitalization mismatch (`Source commit` versus `source commit`); the fixture changed no project documents and its immediate owned-temp audit was empty. The assertion now matches the receipt text.
- The next self-test failed because that capitalization edit matched the CP4815 assertion rather than CP4818. It changed no project documents and its immediate owned-temp audit was empty. Each receipt fixture now checks its own exact capitalization.
- The first CP4818 plan failed because the FTS-216 product row does not contain a standalone upstream-results sentence; it is present only in the crosswalk. No document was written and the immediate temp audit was empty. The product and crosswalk now use separate exact anchors.
- Review caught that the first applied FTS-016 crosswalk edit inserted PR #3368 before the end of the PR #3291 evidence sentence. The row was restored and the PR #3368 note now appends at the sentence boundary; no catalog IDs/counts changed and the immediate owned-temp audit was empty.
- Review found that the initial FTS-216 crosswalk update left a duplicate PR #3368 description after its no-timing note. The duplicate was removed so the source appears once in that row; no catalog IDs/counts changed.
- The first post-edit adoption validator rejected `CP4788, CP4818` as one unknown evidence checkpoint. No temp files remained; the adoption evidence fields now contain one valid checkpoint ID each, while earlier checkpoint evidence stays in the row text.
- Open draft PR #3368 changes 17 files (+2,887/-265) and adds dictionary block-location/iteration APIs, bounded 16 MB raw-block caching with lazy UTF-8 validation, eager block evaluation after 16 distinct ordinals for one-text-input JIT expressions, and 2-bit Bool memo pages. It says query results/on-disk format are unchanged. The PR reports SSTable unit/doc tests, 83 JIT/doc-predicate tests, clippy, and rustfmt passing, but no comparative latency/allocation results; full workspace CI and live high-cardinality-output validation remain in progress. No GitHub review threads, reviews, or comments were returned.
- Hatrie dictionaries are in-memory full strings or packed bytes plus offsets. `hatCache` uses Pebble's public reader/writer APIs and does not own SSTable dictionary block decoding. Deduplicate the reader path under FTS-016 and the ordinal-result memo under FTS-216; FTS-056 and FTS-063 remain adjacent distinct methods. CP4790's test-only binary-regex-by-code parity passed, but A/A failed at 28.17% paired spread before timing; do not retry that schedule, and do not treat it as a block-cache result. CH-051's 9.65x slower whole-column high-cardinality dictionary build and C216's 1.8x slower generic dictionary reads are adjacent evidence, not this method. No exact Hatrie block-cache attempt or matched performance result exists.
- No Hatrie source, test, or benchmark changed or ran. Post-edit FTS/crosswalk, inspiration, adoption, benchmark Markdown, updater self-test/source verification, and diff checks passed. Catalog totals stayed unchanged and eligible count remained zero. Immediate owned-temp audits were empty.
- Git inventory: source commit {source_commit} is verified on `origin/master`. No nonignored untracked files exist. The 28 classified ignored assets are preserved: 18 branch-review helpers, eight recovery-evidence files, and two generated Svelte roots; expanded full-file status reports 16,522 ignored paths, 16,496 under generated Svelte output/dependency trees.
- CP4818 is complete; CP4819 is the next source screen."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4818 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4817 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4818 publication receipt and final validation")


def receipt_cp4819(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4819 — Tantivy PR #3378 bounded deserialization and VInt checks\n\n"
        f"- [x] {completed_at} ({elapsed_display}) CP4819 screened open non-draft Tantivy PR #3378 and added FTS-233 as represented by current Hatrie decoder safeguards. The PR caps initial `Vec`/`String`/`Cow` allocation, rejects truncated strings and malformed SSTable VInts, and checks decoded offset arithmetic; it reports correctness tests but no performance benchmark. Its initial `2^48` corruption fixture narrowed to zero on 32-bit, a review finding the author fixed with checked `usize` conversion. Hatrie's `binaryFieldReader` rejects malformed Uvarints and bounds byte reads; snapshot collection capacities are checked against representability and remaining encoded bytes before the existing cap, and TJF1 validates configured limits before allocation. `TestSnapshotValueBinaryRejectsImpossibleCollectionCountsBeforeAllocation` passed four checks. CP4209's prior snapshot shortcut was rejected because it changed corruption-error precedence. No exact local attempt or candidate timing exists, no Hatrie code changed, and the global eligible count remains zero. Catalog gates passed at FTS 233/233, 1,065 IDs, zero unmapped, 1,344 edges, 1,070 mechanisms (587 represented, 249 excluded, 234 held), and zero eligible. Updater, FTS/crosswalk, inspiration, adoption, benchmark Markdown, focused decoder test, and diff checks passed; every owned-temp audit returned total 0. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        if PENDING_CP4819 in goal_text:
            goal_anchor = PENDING_CP4819
        elif OLD_CP4819 in goal_text:
            goal_anchor = OLD_CP4819
        else:
            goal_anchor = done.split("\n\n", 1)[1]
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", goal_anchor, done))
    next_item = """## CP4820 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen one distinct current source mechanism; inspect source status, Hatrie owner/caller, overlap, performance evidence, and failed-attempt history before proposing implementation."""
    if "## CP4820 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4819 source-inventory validation — 2026-12-29

- Baseline catalog gates passed at FTS 232/232, 1,064 IDs, zero unmapped, 1,343 edges, 1,069 mechanisms (586 represented, 249 excluded, 234 held), and zero eligible.
- Open, non-draft Tantivy PR #3378 caps initial deserialization capacity, detects truncated/overflowing SSTable VInts, and checks decoded offsets. It reports correctness tests but no comparative performance data. An upstream review caught a 32-bit length-test narrowing issue; the author fixed it using checked conversion.
- Hatrie already checks malformed `binary.Uvarint` values and declared payload lengths. Its collection-capacity helper checks `MaxInt` and available minimum encoded bytes before capping initial capacity; TJF1 bounds bytes, records, and updates before allocation. The existing impossible-count test passed four checks in 2.95s. Immediate temp audit: total 0, `remaining: []`.
- CP4209 rejected a metadata-only snapshot shortcut because it changed corruption-error precedence. No exact Hatrie PR #3378 implementation attempt or candidate timing exists. The PR is represented under FTS-233; no code or behavior changed, and eligible remains 0.
- Post-edit gates passed: FTS 233/233; 1,065 IDs, zero unmapped, 1,344 edges, 1,070 mechanisms (587 represented, 249 excluded, 234 held), and zero eligible. Updater self-test/source verification, FTS/crosswalk, inspiration, adoption, benchmark Markdown, focused decoder test, and diff checks passed. Every immediate owned-temp audit returned total 0, `remaining: []`.
- Git inventory: source commit {source_commit} is verified on `origin/master`. No modified, staged, or nonignored untracked paths remain. The 28 classified ignored assets remain preserved: 18 local branch-review helpers, eight recovery-evidence files, and two generated Svelte roots; the expanded ignored count remains 16,522 paths.
- CP4819 is complete; CP4820 is the next source screen."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4819 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4818 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4819 publication receipt and final validation")


def receipt_cp4820(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4820 — Tantivy issue #3389 segment statistics and Block-WAND bounds\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open Tantivy issue #3389 under existing FTS-001. Its two-segment reproducer reports exhaustive document 129 at 1.2761093, while pruning returns document 0 at 1.2479262 when the segment average field length is about 1.09 and the searcher-wide average is about 100. This is an upstream correctness report without comparative performance evidence. Hatrie has one flat `TokenPostingsIndex` with one global average and no segment-local block maxima; the test-only WAND candidate uses a length-independent per-term upper bound and exact scoring for accepted rows. Its 12 parity/lifecycle cases passed. No Hatrie behavior, source ID, or candidate timing was added. The two prior unchanged-source WAND A/A schedules remain closed before candidate timing and were not retried. Catalog gates passed at FTS 233/233, 1,065 IDs, zero unmapped, 1,344 edges, 1,070 mechanisms (587 represented, 249 excluded, 234 held), and zero eligible. Updater self-test/source verification, FTS/crosswalk, inspiration, adoption, benchmark Markdown, focused WAND test, and diff checks passed; owned-temp audits returned total 0. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        if PENDING_CP4820 in goal_text:
            goal_anchor = PENDING_CP4820
        elif OLD_CP4820 in goal_text:
            goal_anchor = OLD_CP4820
        else:
            goal_anchor = done.split("\n\n", 1)[1]
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", goal_anchor, done))
    next_item = """## CP4821 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen one distinct current source mechanism; inspect source status, Hatrie owner/caller, overlap, performance evidence, and failed-attempt history before proposing implementation."""
    if "## CP4821 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4820 source-inventory validation — 2026-12-29

- Baseline and post-edit catalog gates passed at FTS 233/233; 1,065 unique IDs, zero unmapped, 1,344 source-to-mechanism edges, and 1,070 mechanisms (587 represented, 249 excluded, 234 held), with zero eligible. The owned-temp audit returned total 0 after each run.
- Open Tantivy issue #3389 reports a two-segment Block-WAND correctness failure: exhaustive document 129 scores 1.2761093, while pruning returns document 0 at 1.2479262. The segment average field length is about 1.09 versus a searcher-wide average about 100. It gives no comparative performance result.
- Hatrie has a flat ranked index with one global average and no segment-local bound cache. `TestCHU48WANDCandidate` passed 12 parity/lifecycle cases. It does not reproduce the upstream segment bug. The issue stays under FTS-001 with no new ID, no Hatrie code change, and no candidate timing.
- The two prior unchanged-source WAND A/A schedules failed stability before candidate timing. They remain closed and were not retried. The earlier read-only `rg` parser rejection and successful single-quoted retry are recorded above and remain preserved.
- Updater self-test/source verification, FTS and crosswalk gates, inspiration audit, adoption reconciliation, benchmark Markdown validation, and `git diff --check` passed. The source screen and its evidence are published; source commit {source_commit} is verified on `origin/master` with zero ahead/behind.
- Git inventory at resume had one modified, task-owned updater path and no staged or nonignored untracked paths. CP4820's explicit source, crosswalk, adoption, benchmark, progress, cleanup, Makefile, and updater paths were reviewed and published. Existing classified ignored helper, recovery-evidence, and generated Svelte paths remain preserved. No task-owned `/tmp` artifacts remain.
- CP4820 is complete; CP4821 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4820 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4819 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4820 publication receipt and final validation")


def receipt_cp4821(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4821 — Lucene PR #17173 partitioned LRU query-cache accounting\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open, non-draft Lucene PR #17173 under existing FTS-030/CH-013/C207; no ID was added. The PR uses segment `maxDoc` for entry admission and caps one query's accumulated cache entries at 20% of its partition RAM, with estimate-before-build and actual-size retention checks. It adds dense/sparse estimate, per-query cap, accounting and cache-correctness tests, but its description has no comparative performance results and the head has no combined status entries. It also makes `get`/`putIfAbsent` final and snapshots `SpanPayloadCheckQuery`'s payload list, an API/immutability change. Hatrie's source-versioned `SQLQueryConditionCache` is bounded by entry count and matched rows and has no segment/partition owner or non-test constructor caller. Reused CP4291's seven focused normal/race checks and C207 measurements; no exact local per-query byte-cap attempt exists. Its earlier reader mismatch and `slicecopy` race remain fixed, and M248's distinct stale-publication finding stays deferred. Catalog gates passed at FTS 233/233, 1,065 IDs, zero unmapped, 1,344 edges, 1,070 mechanisms (587 represented, 249 excluded, 234 held), and zero eligible. Updater self-test/source verification, FTS/crosswalk, inspiration, adoption, benchmark Markdown, and diff checks passed; owned-temp audits returned total 0. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        if PENDING_CP4821 in goal_text:
            goal_anchor = PENDING_CP4821
        elif OLD_CP4821 in goal_text:
            goal_anchor = OLD_CP4821
        else:
            goal_anchor = done.split("\n\n", 1)[1]
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", goal_anchor, done))
    next_item = """## CP4822 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen one distinct current source mechanism; inspect source status, Hatrie owner/caller, overlap, performance evidence, and failed-attempt history before proposing implementation."""
    if "## CP4822 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4821 source-inventory validation — 2026-12-29

- Baseline and post-edit catalog gates passed at FTS 233/233; 1,065 unique IDs, zero unmapped, 1,344 source-to-mechanism edges, and 1,070 mechanisms (587 represented, 249 excluded, 234 held), with zero eligible. The owned-temp inventory returned total 0 after each run.
- Lucene PR #17173 was open and non-draft when checked 2026-12-29; updated 2026-12-28. It switches LRUQueryCache admission sizing to segment maxDoc and caps each query's accumulated entries at 20% of partition RAM. Its patch adds dense/sparse estimate, actual-size, and per-query retention tests, but the description gives no performance measurements and no combined status entries were returned.
- The same patch makes get/putIfAbsent final and snapshots SpanPayloadCheckQuery's payload list. This API/immutability change is part of the upstream PR scope and was recorded as a reason not to port the PR wholesale.
- Hatrie's SQLQueryConditionCache is source-version scoped, opt-in, bounded by entry count and matched rows, and has no segment/partition owner or non-test constructor caller. Reused CP4291's seven focused normal and race tests; the file has not changed since that verification. The C207 warm/cold figures are existing condition-cache evidence, not a measurement of Lucene's query RAM share.
- CP4291's earlier reader mismatch and race were fixed by preserving published slices; no exact per-query byte-cap attempt exists. M248's separate stale-result publication race remains deferred. No Hatrie implementation or candidate timing ran.
- Updater self-test/source verification, FTS/crosswalk, inspiration, adoption, benchmark Markdown, and diff checks passed. Source commit {source_commit} is verified on origin/master with zero ahead/behind.
- The item began on synchronized master with no dirty or nonignored untracked paths. CP4821's FTS map, crosswalk, adoption ledger, benchmark, progress, cleanup, Makefile, and updater paths were reviewed and published. Classified ignored helper, recovery-evidence and generated Svelte paths remain preserved. No task-owned `/tmp` artifacts remain.
- CP4821 is complete; CP4822 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4821 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4820 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4821 publication receipt and final validation")


def receipt_cp4823(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4823 — Tantivy per-segment string codec selection\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open Tantivy issue #3375 and open draft ParadeDB PR #8171; added held FTS-234 for per-segment plain/dictionary selection. Hatrie has whole-column dictionary storage and per-segment code-presence masks over one global dictionary, not mixed per-segment codecs. Source-reported ParadeDB ratios are offset by up to 17x slower full-range queries and an index-size increase; these are not Hatrie results. C216 and CH-051 supply adverse adjacent measurements (1.05x retained-memory reduction but 1,152 more B/op and about 1.8x slower generic reads; 9.65x slower high-cardinality dictionary build). No exact local attempt or candidate timing exists. Keep held pending exact parity and stable same-source controls; no production code or behavior changed. Catalog gates passed at FTS 234/234, 1,067 IDs, zero unmapped, 1,346 edges, 1,072 mechanisms (587 represented, 250 excluded, 235 held), and zero eligible. Source-updater self-test, FTS/crosswalk, inspiration, adoption, benchmark Markdown, and diff checks passed; each immediate owned-temp audit returned total 0. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4823, done))
    next_item = """## CP4824 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen a distinct current source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4824 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4823 source-inventory validation — 2026-12-29

- Baseline and post-edit gates passed: FTS 234/234; 1,067 unique IDs, zero unmapped, 1,346 source-to-mechanism edges, and 1,072 mechanisms (587 represented, 250 excluded, 235 held), with zero eligible. Each Make test/verification command was followed by an owned-temp audit returning total 0 and no remaining paths.
- Tantivy issue #3375 was open and updated 2026-12-26. Draft ParadeDB PR #8171 remained open as checked 2026-12-29. Both source evidence and the PR's positive and negative results are recorded in `BENCHMARK.md`; they remain upstream-only.
- Hatrie has a whole-column dictionary owner and global dictionary codes, with per-segment membership masks rather than mixed segment representations. C216 and CH-051 are adverse adjacent measurements, not evidence for a per-segment candidate. No exact local attempt, implementation, candidate parity test, or candidate timing exists. FTS-234 remains held; no threshold was adopted and no contract/behavior changed.
- The local code-lookup index was built once in 73.21 seconds after its status check reported no index and the first build hit the sandbox cache lock. The exact build completed over 3,624 tracked source files; one vendored C parser warning and 22 files with no symbols were reported. The persistent index is retained and no watcher remains.
- `git diff --check`, the source updater self-test, FTS map/crosswalk, inspiration, adoption, and benchmark Markdown validation passed. Source commit {source_commit} is verified on `origin/master` with zero ahead/behind.
- Git inventory began clean on synchronized `master`: no staged, modified, or nonignored untracked paths. The existing classified ignored local tools, recovery evidence, and generated Svelte outputs remain preserved; no path was ignored or deleted to hide project work. No task-owned `/tmp` artifacts remain.
- CP4823 is complete; CP4824 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4823 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4822 exact temporary cleanup helper — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4823 publication receipt and final validation")


def receipt_cp4824(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4824 — Tantivy FTS-221 empty-document store offsets\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Refreshed existing FTS-221 using open issue #3245 and open, non-draft PR #3393; added no source ID. Tantivy reports about 4.02 `.store` bytes per no-STORED document and 471 MB at 117M documents. The PR's no-store tests report under 500 bytes at 10M documents but no comparative latency result. Two unresolved review threads report alternating stored/empty records fragmenting 10,000 docs into 5,000 one-document payload blocks plus 5,000 empty checkpoints (versus 9 payload blocks), and 10,000 checkpoints (~28 KiB) surviving a merge of 10,000 single-document segments. These are upstream figures, not Hatrie results. Hatrie has no persistent full-text document-store owner or caller; tuple/column offsets are in-memory. No exact local attempt or candidate timing exists. Keep FTS-221 excluded and leave production contracts and behavior unchanged. Catalog gates passed at FTS 234/234, 1,067 unique IDs, zero unmapped, 1,346 edges, 1,072 mechanisms (587 represented, 250 excluded, 235 held), and zero eligible. Source updater, FTS/crosswalk, inspiration, adoption, benchmark Markdown, and diff checks passed; each immediate owned-temp audit returned total 0. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4824, done))
    next_item = """## CP4825 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4825 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4824 source-inventory validation — 2026-12-29

- Baseline and post-edit gates passed: FTS 234/234; 1,067 unique IDs, zero unmapped, 1,346 source-to-mechanism edges, and 1,072 mechanisms (587 represented, 250 excluded, 235 held), with zero eligible. The source-updater self-test, FTS map/crosswalk, product/inspiration crosswalk, adoption ledger, benchmark Markdown, and `git diff --check` passed. Every immediate owned-temp audit returned total 0 and no remaining paths.
- Tantivy issue #3245 was open and updated 2026-12-28; PR #3393 was open and non-draft when checked 2026-12-29. The issue's reported 4.02 bytes/document and 471 MB at 117M documents, PR test results, and two unresolved review findings are upstream evidence only. No comparable PR latency result is reported.
- Reused CP4799's verified local-owner finding: Hatrie has no persistent full-text document store; tuple and column offsets are in-memory. No FTS-221-specific local attempt or candidate timing exists. Keep FTS-221 excluded; no ID, production code, persistence format, contract, or behavior changed.
- Pre-edit Git inventory was clean on synchronized `master`: no staged, modified, or nonignored untracked paths. Existing classified ignored helper, recovery-evidence, and generated Svelte paths were preserved; no ignore rule or deletion was needed for this item. Source commit {source_commit} is verified on `origin/master` with zero ahead/behind.
- CP4824 is complete; CP4825 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4824 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4823 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4824 publication receipt and final validation")


def receipt_cp4825(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4825 — Tantivy PR #3215 sloppy-phrase matching\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open, non-draft Tantivy PR #3215 and added excluded FTS-235 for its scored/unscored 3+-term slop-matching correction. Hatrie has exact `CONTAINS_PHRASE` and adjacent-token max-gap `CONTAINS_PROXIMITY`, with no accumulated-slop scorer, scored/unscored split, or DeleteQuery FTS path; transferring the source semantics would change behavior. Existing CH-U13 and TT-024 owners are adjacent, not equivalent. PR reviewers reported large slowdowns on intermediate revisions; the author reports later fixes, but the latest long-phrase performance thread remains unresolved and no final comparative benchmark is supplied. Those are upstream reports, not Hatrie measurements. No Hatrie attempt or candidate timing exists. The unrelated FTS-020/CH-U13 direct-emission schedule stays closed. No production code or contract changed. Catalog gates passed at FTS 235/235, 1,068 unique IDs, zero unmapped, 1,347 edges, 1,073 mechanisms (587 represented, 251 excluded, 235 held), and zero eligible. Source updater, FTS/crosswalk, inspiration, adoption, benchmark Markdown, and diff checks passed; each immediate owned-temp audit returned total 0. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4825, done))
    next_item = """## CP4826 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4826 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4825 source-inventory validation — 2026-12-29

- Baseline and post-edit gates passed: FTS 235/235; 1,068 unique IDs, zero unmapped, 1,347 source-to-mechanism edges, and 1,073 mechanisms (587 represented, 251 excluded, 235 held), with zero eligible. Source updater self-test, FTS map/crosswalk, product/inspiration crosswalk, adoption ledger, benchmark Markdown, and `git diff --check` passed. Every immediate owned-temp audit returned total 0 and no remaining paths.
- Open, non-draft Tantivy PR #3215 was updated 2026-12-28. It fixes scored/unscored 3+-term sloppy phrase membership. The author reports 1,347 passing library tests and randomized brute-force parity; no final comparative benchmark is published.
- Earlier review iterations reported 25 ms versus 4 µs for 100 impossible checks, 93 ms versus 0.5 ms for five long-prefix checks, and 26 ms versus 1.7 ms for 1,000 long-phrase checks. The author later described fixes in #7aef7ce, #7b3d0ac, and #585846e; the latest long-phrase performance thread remains unresolved. Treat those intermediate upstream figures as risk evidence, not final or Hatrie measurements.
- Hatrie has exact phrase and adjacent-token max-gap proximity, not accumulated slop, scored/unscored FTS execution, or a DeleteQuery FTS path. FTS-020/CH-U13's closed direct-emission A/A is unrelated and remains closed. FTS-235 is excluded; no local attempt, candidate timing, contract change, or production edit exists.
- Pre-edit Git inventory was clean on synchronized `master`: no staged, modified, or nonignored untracked paths. Existing classified ignored helper, recovery-evidence, and generated Svelte paths were preserved. Source commit {source_commit} is verified on `origin/master` with zero ahead/behind.
- CP4825 is complete; CP4826 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4825 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4824 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4825 publication receipt and final validation")


def receipt_cp4827(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4827 — Tantivy PR #3383 reopened-writer opstamp high-water\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open, non-draft Tantivy PR #3383 and added represented FTS-236 for its reopened-writer opstamp high-water invariant. The upstream PR fixes reuse of the last committed opstamp, which could let a concurrent segment merge skip a new delete; its regression covers eight segments, reopen, delete/add, commit and merge. The PR body reports formatting and diff checks but could not run full Cargo tests because of a package-cache lock and missing offline `alloca`, and reports no comparative timing. Hatrie's command journal already scans the maximum persisted sequence and begins at max + 1, with tests for restored high-water and max-uint64 exhaustion. Hatrie has no segment-delete opstamp or concurrent search-index merge path, so the invariant is represented and no production or behavior change is warranted. No FTS-236-specific local attempt or candidate timing exists. Catalog gates passed at FTS 236/236, 1,069 unique IDs, zero unmapped, 1,348 edges, 1,074 mechanisms (588 represented, 251 excluded, 235 held), zero unresolved, and zero eligible. Source updater, FTS/crosswalk, inspiration, adoption, benchmark Markdown and diff checks passed; immediate owned-temp audits returned total 0. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4827, done))
    next_item = """## CP4828 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4828 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4827 source-inventory validation — 2026-12-29

- Baseline and post-edit catalog gates passed: FTS 236/236; 1,069 unique IDs, zero unmapped, 1,348 source-to-mechanism edges, and 1,074 mechanisms (588 represented, 251 excluded, 235 held), with zero unresolved and zero eligible. Source-updater self-test, FTS map/crosswalk, product/inspiration crosswalk, adoption ledger, benchmark Markdown, and `git diff --check` passed. Every immediate owned-temp audit returned total 0 and no remaining paths.
- Open, non-draft Tantivy PR #3383 fixes reopened-writer opstamp reuse that could let a concurrent segment merge skip a delete. Its body reports formatting and diff checks; full Cargo tests could not run because of a cache lock and missing offline `alloca`. No comparative performance result is reported.
- Hatrie's command journal scans the maximum persisted sequence on open and starts its next append at max + 1, with explicit max-uint64 exhaustion. `TestCommandJournalReplayScansLargeHistory` and `TestOpenCommandJournalAtMaxSequenceReplaysButRejectsAppend` cover restored and terminal sequence states. Hatrie has no segment-delete opstamp or concurrent index-merge path; FTS-236 is represented at the high-water invariant only. No production code, contract, or behavior changed. No exact local attempt or candidate timing exists.
- The only nonignored dirty path during this checkpoint was the CP4827 source-updater edit; no unrelated uncommitted paths were found. The previously classified ignored local helper, recovery-evidence and generated Svelte paths remain preserved. Source commit {source_commit} is verified on `origin/master` with zero ahead/behind.
- CP4827 is complete; CP4828 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4827 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4825 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4827 publication receipt and final validation")


def receipt_cp4828(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4828 — Tantivy PR #3371 empty-array fast-field distinction\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open, non-draft Tantivy PR #3371 and added excluded FTS-237 for typed fast-field empty-array distinction. Hatrie has no typed FTS fast-field or `ExistsQuery` owner; its row and columnar LEFT ARRAY JOIN paths deliberately return NULL for both empty and nil arrays, and the existing parity tests passed. Adopting the source distinction would change observable behavior. Tantivy reports `ExistsQuery` regressions from 0.116 to 0.131 ms at 0.1% population, 10.5 to 13.9 ms at 10%, and 22.4 to 50.2 ms at 90%, with combined queries up to about 2x slower. Unresolved review findings cover old-reader panics without a format version, deleted-only numeric inference rounding U64 through F64, and JSON ingestion still dropping empty arrays. The unrelated CH037 nested-map ARRAY JOIN A/A schedules failed unchanged-source stability gates and remain closed; do not retry them unchanged. No exact FTS-237 Hatrie attempt or candidate timing exists. Baseline Hatrie array-join tests, source updater, FTS/crosswalk, inspiration, adoption, benchmark Markdown and diff checks passed; immediate owned-temp audits returned total 0. Catalog gates passed at FTS 237/237, 1,070 unique IDs, zero unmapped, 1,349 edges, 1,075 mechanisms (588 represented, 252 excluded, 235 held), zero unresolved, and zero eligible. No production code or contract changed. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4828, done))
    next_item = """## CP4829 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4829 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4828 source-inventory validation — 2026-12-29

- Baseline and post-edit catalog gates passed: FTS 237/237; 1,070 unique IDs, zero unmapped, 1,349 source-to-mechanism edges, and 1,075 mechanisms (588 represented, 252 excluded, 235 held), with zero unresolved and zero eligible. Source-updater self-test, FTS map/crosswalk, product/inspiration crosswalk, adoption ledger, benchmark Markdown, and `git diff --check` passed. Every immediate owned-temp audit returned total 0 and no remaining paths.
- Open, non-draft Tantivy PR #3371 distinguishes empty arrays from NULL in typed fast fields. The source reports `ExistsQuery` slowdowns of 0.116→0.131 ms, 10.5→13.9 ms, and 22.4→50.2 ms at 0.1%, 10%, and 90% populated docs, plus up to about 2x regressions in combined queries. These are upstream measurements only.
- Unresolved upstream review findings identify old-reader panics/incorrect `ExistsQuery` results without format versioning, deleted-only numeric inference that can round U64 through F64, and JSON parsing that still drops empty arrays.
- Hatrie has no typed FTS fast-field or `ExistsQuery` owner. `sqlArrayJoinElements` and `executeSQLColumnarArrayJoin` intentionally emit NULL for both nil and empty arrays in LEFT ARRAY JOIN. `make -s test-ch037-columnar-array-join test-array-join` passed on unchanged source. The related CH037 nested-map A/A failures concern lookup timing stability, are not this representation, and remain closed. No exact FTS-237 attempt or candidate timing exists; no production behavior changed.
- Source commit {source_commit} is verified on `origin/master` with zero ahead/behind; CP4828 is complete and CP4829 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4828 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4827 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4828 publication receipt and final validation")


def receipt_cp4829(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4829 — Tantivy PR #3367 orphan delete-file recovery\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open, non-draft Tantivy PR #3367 and added excluded FTS-238 for orphan segment-delete recovery after an interrupted commit. The source writes `.del` before `meta.json`; retrying the same segment/opstamp can collide. It adopts only a committed-live or exact footer-validated match and never unlinks collisions. Upstream review history rejected an unsafe unlink and a footer-insensitive comparison; the latest unresolved P1 finding requires syncing the adopted file before metadata publication. The author reports four focused local delete-file tests, but could not run the full Cargo suite without a Rust toolchain; no comparative timing is supplied. Hatrie's Pebble generation path already ingests rows before a `pebble.Sync` active-pointer commit and removes unactivated rows on reopen. Both focused crash-boundary tests passed; this is adjacent recovery, not the same FTS path. No non-test `OpenPebbleStore` caller or recovery-path benchmark was found in the repository. No FTS-238-specific local attempt exists. The test-first updater check first failed as expected while its CP4829 handler was absent; after implementation the updater and catalog gates passed. Immediate owned-temp audits returned total 0, and no `hatrie-fts-source-*` directories remained. Catalog gates passed at FTS 238/238, 1,071 unique IDs, zero unmapped, 1,350 edges, 1,076 mechanisms (588 represented, 253 excluded, 235 held), zero unresolved, and zero eligible. No Hatrie production code or contract changed. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4829, done))
    next_item = """## CP4830 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4830 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4829 source-inventory validation — 2026-12-29

- Baseline and post-edit catalog gates passed: FTS 238/238, 1,071 unique IDs, zero unmapped, 1,350 source-to-mechanism edges, and 1,076 mechanisms (588 represented, 253 excluded, 235 held), with zero unresolved and zero eligible. The source updater self-test, FTS map/crosswalk, inspiration crosswalk, adoption ledger, benchmark Markdown, and `git diff --check` passed. Immediate owned-temp audits returned total 0; the exact FTS updater temp prefix had no remaining directories.
- Open, non-draft Tantivy PR #3367 fixes replay collision with an orphan segment `.del` file left before `meta.json` publication. It adopts only committed-live or exact footer-validated files and never unlinks collisions. The author reports four focused local tests but no full Cargo run because a Rust toolchain was unavailable; no comparative performance result is published. The latest review still requires syncing the adopted file before publishing metadata.
- Upstream review history: unlinking could race an in-flight merge; raw footer-insensitive comparison could reject a valid file and accept a footerless one. Both were corrected. The sync finding remains unresolved. These are upstream review attempts, not failed Hatrie optimization attempts.
- Hatrie's Pebble save path ingests generation rows before the synced active-pointer commit and cleans unactivated rows on reopen. The two focused crash-before/after-activation tests passed; this path is adjacent, not the same FTS segment-delete mechanism. No non-test `OpenPebbleStore` caller or recovery-path benchmark was found in this repository.
- Test-first updater self-test first failed at the deliberately added CP4829 assertion because the handler was not implemented. The failure was expected; the owned-temp audit returned zero and found no FTS updater temp directories. The completed updater self-test passed after implementation.
- Git inventory was clean on synchronized `master` before and after publication: no staged or modified tracked paths and no nonignored untracked paths. The 27 classified ignored local entries (review/recovery helpers, recovery evidence, generated Svelte output/dependencies) remain preserved. Source commit {source_commit} is verified on `origin/master` with zero ahead/behind. CP4829 is complete; CP4830 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4829 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4828 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4829 publication receipt and final validation")


def receipt_cp4830(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4830 — Tantivy PR #3336 SIMD bit-unpacking screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened draft Tantivy PR #3336 under existing FTS-012 and added no source ID. It specializes byte-aligned widths and constant-width 1–56 unpacking for `BitUnpacker::get_range`, adds runtime AVX2 dispatch, and reports no comparative timings; the PR remains draft with an unresolved review question about dispatch. Hatrie's `DecodeBitPackedUint64` decodes whole validated numeric blocks and has no search fast-field range owner or non-test FTS range caller. RPD-205 is adjacent full-block codec work; CP4473/4474 indexed/advancing layouts were rejected before timing for 16/8-byte frame growth, while CP4476/4677 fixed-shift parity passed and timing remains gated on FTS-205 and host recovery. No PR #3336-specific Hatrie attempt or matched timing exists. Existing FTS-012 remains held; the FTS catalog is 238/238, 1,071 unique IDs, 1,350 edges, 1,076 mechanisms (588 represented, 253 excluded, 235 held), zero unmapped, zero unresolved, and zero eligible. No production code or behavior changed. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4830, done))
    next_item = """## CP4831 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4831 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4830 source-inventory validation — 2026-12-29

- The updater self-test baseline passed before CP4830. The test-first assertion then failed as expected because `source_edits_cp4830` was absent; after implementation the updater self-test passed. Immediate `optimization-tmp-current-status` audits returned total 0 and no `hatrie-fts-source-*` directories remained.
- The first post-edit adoption audit rejected two checkpoint IDs in one ledger cell. Retain CP3239 as the checkpoint and name CP4830 in the evidence text; the corrected adoption audit passed.
- Source and catalog validation passed with the FTS map at 238/238, 1,071 unique IDs, zero unmapped, 1,350 source-to-mechanism edges, and 1,076 mechanisms (588 represented, 253 excluded, 235 held), zero unresolved and zero eligible. No new ID was added: the source is deduplicated under held FTS-012. No Hatrie production code or behavior changed.
- Git was clean on synchronized `master` before edits. No staged, modified, or nonignored untracked paths were present. A fresh exact inventory contains 28 ignored paths (17 local helper scripts, eight recovery-artifact files, one local Makefile, and two generated Svelte paths); the earlier 27-path note was one short. All 28 remain preserved and ignored. Source commit {source_commit} was verified on `origin/master` with zero ahead/behind; CP4830 is complete and CP4831 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4830 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4829 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4830 publication receipt and final validation")


def receipt_cp4831(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4831 — Tantivy PR #3397 overlapping range-bucket screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open, non-draft Tantivy PR #3397 and added excluded FTS-239 for overlapping range-bucket aggregation. Its prefix-max upper-bound scan skips expired ranges while preserving one binary search for disjoint ranges; each document contributes once to each matching bucket and its child aggregations. The PR reports 1,364 passing library tests (8 ignored), 18 range tests without default features, clippy, and rustfmt, but no comparative timing. Hatrie has no matching arbitrary-range collector or non-test caller: `TypedTable.Histogram` creates equal-width snapshots and `BucketTimeSeries` creates contiguous fixed-duration buckets. FTS-054, FTS-069, FTS-230, and FTS-015 are adjacent but distinct. The older histogram-guided SQL planner failed selective latency (+17.0%), bytes (+15.5%), allocations (+5.6%), and the `BETWEEN` control (+3.50% beyond gate) and was rolled back; do not retry that different method. No FTS-239-specific local attempt or candidate timing exists. The ledger has 1,072 unique IDs, zero unmapped, 1,351 edges, 1,077 mechanisms (588 represented, 254 excluded, 235 held), zero unresolved, and zero eligible. No Hatrie production code or behavior changed. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4831, done))
    next_item = """## CP4832 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4832 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4831 source-inventory validation — 2026-12-29

- Baseline updater self-test passed. The test-first CP4831 assertion then failed as expected because `source_edits_cp4831` was absent; after implementation the updater self-test passed. Immediate owned-temp audits returned total 0 and no `hatrie-fts-source-*` directories remained.
- FTS product map and crosswalk passed at 239/239. Catalog adoption passed at 1,072 unique IDs, zero unmapped, 1,351 edges, and 1,077 mechanisms (588 represented, 254 excluded, 235 held), zero unresolved, and zero eligible. Inspiration crosswalk and benchmark Markdown validation passed. No Hatrie code or contract changed.
- Tantivy PR #3397 is an additive overlapping range-aggregation request with no comparative source timing. Hatrie's equal-width histogram snapshots and contiguous time buckets have no matching caller. The older histogram-guided SQL planner regression remains rolled back and closed; no unchanged retry was made.
- Tracked files and nonignored untracked paths were clean at preflight. Existing ignored branch helpers, recovery evidence, and generated Svelte paths remain preserved under their ignore rules. Source commit {source_commit} is verified on `origin/master` with zero ahead/behind; CP4831 is complete and CP4832 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4831 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4830 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4831 publication receipt and final validation")


def receipt_cp4833(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4833 — Lucene PR #16843 Binary Fuse filter screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open, non-draft Lucene PR #16843 and added excluded FTS-240 for Binary Fuse term-membership filtering. The PR reports about 2.5x faster absent lookup than Bloom and about 1.8x slower construction, but its build arms hash differently and the upstream results are not Hatrie measurements. Hatrie has no immutable segment term dictionary or postings-format writer; mutable `TokenPostingsIndex` resolves terms through an in-memory map, and current Bloom filters own different paths. No exact FTS-240 attempt or matched local timing exists. CP2940's fused-FNV Bloom A/A failed stability in five of six cells before candidate timing; it is a distinct method and remains closed. Catalog validation passed at 1,074 unique IDs, zero unmapped, 1,353 edges, and 1,079 mechanisms (588 represented, 256 excluded, 235 held), zero unresolved, and zero eligible. No Hatrie code or behavior changed. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4833, done))
    next_item = """## CP4834 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4834 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4833 source-inventory validation — 2026-12-29

- Baseline source updater, FTS map/self-test, adoption, crosswalk, inspiration, and benchmark Markdown gates passed before edits. The test-first CP4833 updater assertion failed because `source_edits_cp4833` was not yet implemented; its immediate owned-temp audit returned total 0 and found no `/tmp/hatrie-fts-source-*` directory. The first plan stopped before writes on a stale count anchor; the second stopped before writes on a duplicated ledger-row anchor. Both preview defects were corrected. After implementation, the updater self-test and all catalog gates passed; each immediate temp audit returned total 0. One broad `/tmp` find raced with an unrelated disappearing scratch directory; a targeted repeat with `-ignore_readdir_race` found no task-owned paths.
- Lucene PR #16843 is open and non-draft, updated 2026-12-29 10:54 UTC. Its JDK 27 Apple Silicon benchmark reports about 2.5x faster absent lookup and about 1.8x slower construction; build arms use different hashing. Hatrie has no immutable segment term dictionary. CP2940's five-of-six unstable fused-FNV A/A cells are a different method and remain a no-retry boundary.
- FTS map and crosswalk pass at 240/240; adoption reconciles 1,074 IDs, zero unmapped, 1,353 edges, and 1,079 mechanisms (588 represented, 256 excluded, 235 held), zero unresolved, and zero eligible. No Hatrie code or contract changed.
- Tracked and nonignored untracked paths were clean at preflight. The 27 already-ignored local helper, recovery-evidence, and generated Svelte paths remain preserved. Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4833 is complete and CP4834 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4833 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4832 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4833 publication receipt and final validation")


def receipt_cp4834(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4834 — Lucene PR #17127 facet partition reduction screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open, non-draft Lucene PR #17127 and added excluded FTS-241 for one-pass facet partition reduction. The 4-segment, 1M-document source benchmark reports 5-partition unscored reduction 89.4 µs/2.0 MB to 47.9 µs/502.5 kB and scored reduction 3,505 µs/48.6 MB to 1,144 µs/16.7 MB; 2-partition unscored time is unchanged and allocation slightly higher. These are Lucene results, not Hatrie measurements. Hatrie has no segment-local FacetsCollector document sets or score arrays; current SQL group aggregation merges worker-local aggregate states by key. FTS-069 covers per-row bulk collection, a distinct stage. Its CH-042 resource mismatch and instability closures (CP3491/CP3513) remain closed; no exact FTS-241 attempt or matched Hatrie timing exists. Catalog validation passed at 1,075 unique IDs, zero unmapped, 1,354 edges, and 1,080 mechanisms (588 represented, 257 excluded, 235 held), zero unresolved, and zero eligible. No Hatrie code or behavior changed. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4834, done))
    next_item = """## CP4835 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4835 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4834 source-inventory validation — 2026-12-29

- Baseline FTS updater, source-map, crosswalk, adoption, inspiration, and benchmark Markdown checks passed before edits. The test-first updater assertion failed because `source_edits_cp4834` was not yet implemented; its immediate owned-temp audit returned total 0 and no `hatrie-fts-source-*` paths.
- Lucene PR #17127 is open and non-draft, updated 2026-12-29 09:12 UTC. Its four-segment, 1M-document benchmark shows the five-partition reductions recorded in `BENCHMARK.md`; two-partition unscored time was unchanged and allocation slightly increased. Hatrie has no Lucene facet collector or repeated per-leaf document-set builder. Current SQL aggregation merges worker-local aggregate summaries by key.
- FTS-069 is per-row bulk dispatch, not post-collection facet-partition reduction. Its CP3491 resource mismatch and CP3513 instability closures remain no-retry boundaries. No exact FTS-241 implementation attempt or matched Hatrie timing exists.
- After apply, updater self-test, source-update verification, FTS map and crosswalk (241 rows), global adoption (1,075 IDs, 1,354 edges, 1,080 mechanisms; zero unresolved or eligible), inspiration crosswalk (652 primary IDs), and benchmark Markdown verification passed. Each immediate owned-temp audit returned total 0. No Hatrie code or contract changed.
- Tracked and nonignored untracked paths were clean at preflight. The 27 already-ignored local helpers, recovery evidence, and generated Svelte paths remain preserved. Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4834 is complete and CP4835 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4834 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4833 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4834 publication receipt and final validation")


def receipt_cp4835(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4835 — Lucene PR #17150 excluded-run scoring screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open, non-draft Lucene PR #17150 and added excluded FTS-242 for skipping long `MUST_NOT` runs before a 4,096-doc scorer window. Its 2M-doc/3-term Lucene benchmark reports 12,590 ± 788 to 31,972 ± 1,187 ops/s at 65,536-doc intervals, 9,231 ± 591 to 9,121 ± 512 at interval 128, and dense cases within 1%. These are Lucene results, not Hatrie measurements. Hatrie's `TokenPostingsIndex.MatchRankedInto` unions positive-term postings and has no negative-clause or segment-window scorer. FTS-001 top-K bounds, FTS-004 positive ranges, FTS-005 bitmap seeking, and FTS-069 SQL collection are adjacent but distinct. Existing WAND A/A closures remain closed; no exact FTS-242 attempt or matched local timing exists. Catalog validation passed at 1,076 unique IDs, zero unmapped, 1,355 edges, and 1,081 mechanisms (588 represented, 258 excluded, 235 held), zero unresolved, and zero eligible. No Hatrie code or behavior changed. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4835, done))
    next_item = """## CP4836 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4836 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4835 source-inventory validation — 2026-12-29

- Baseline updater self-test, FTS product-map test/verification, FTS crosswalk, inspiration audit, adoption tests/audit, primary inspiration catalog, and benchmark Markdown validation passed before edits. The test-first assertion failed with the expected `NameError` because `source_edits_cp4835` was not defined; its immediate owned-temp audit returned total 0 and no `hatrie-fts-source-*` paths.
- The first dry run failed before catalog writes because `planned_files` lacked the CP4835 dispatch (`ValueError: unknown source screen 'cp4835'`). Added the explicit dispatch and reviewed the regenerated plan; the failed plan changed no source documents.
- Open, non-draft Lucene PR #17150 is labeled stale and was updated 2026-12-25 00:23 UTC. Its scorer jumps over a prohibited run only when `docIDRunEnd` covers a 4,096-doc window. The 2M-doc/3-term `runs` benchmark improves from 12,590 ± 788 to 31,972 ± 1,187 ops/s at interval 65,536; at interval 128 it moves 9,231 ± 591 to 9,121 ± 512, and dense cases stay within 1%. Added upstream long-run, short-run, random-run, and two-phase tests are visible in the diff; the PR body reports no test-run result.
- Hatrie's ranked token index unions positive-term postings and has no `MUST_NOT` or segment-window scorer. FTS-001, FTS-004, FTS-005, and FTS-069 are adjacent but distinct. Closed WAND A/A schedules remain no-retry boundaries; no exact FTS-242 attempt or matched local timing exists. No Hatrie code or contract changed.
- After apply, updater self-test and source verification, FTS map and crosswalk (242 rows), catalog adoption (1,076 IDs, 1,355 edges, 1,081 mechanisms; zero unresolved or eligible), inspiration crosswalk (652 primary IDs), and benchmark Markdown validation passed. Every immediate owned-temp audit returned total 0; no Go test or local candidate benchmark ran.
- No nonignored untracked paths were present. The 27 ignored local helpers, recovery evidence, and generated Svelte paths remain preserved. Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4835 is complete and CP4836 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4835 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4834 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4835 publication receipt and final validation")


def receipt_cp4836(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4836 — Lucene PR #17210 adaptive vector exact-scan screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open, non-draft Lucene PR #17210 and added excluded FTS-243 for sampling match density before switching unfiltered vector-similarity queries from HNSW graph search to exact segment scans. The synthetic 200K-vector, 128-dimension benchmark reports 32.0 to 7.69 ms at 20% matches and 58.5 to 8.42 ms at 50%; at 0.01% it regresses 0.024 to 0.028 ms. Recall improves at dense thresholds, and sampling adds about 4 µs per segment. These are Lucene results, not Hatrie measurements. Hatrie's `VectorIndex.Search` already scores all filter-admitted entries exactly and has no ANN graph or threshold query. FTS-184 exact filtered scoring and FTS-185/186 completeness constraints are adjacent but distinct; the prior typed-sort candidate remains held under its separate recursive-stack/API gate. No exact FTS-243 attempt or matched local timing exists. Catalog validation passed at 1,077 unique IDs, zero unmapped, 1,356 edges, and 1,082 mechanisms (588 represented, 259 excluded, 235 held), zero unresolved, and zero eligible. No Hatrie code or behavior changed. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4836, done))
    next_item = """## CP4837 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4837 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4836 source-inventory validation — 2026-12-29

- Baseline source-updater self-test passed before edits and its owned-temp audit was empty. The test-first CP4836 assertions failed with the expected `NameError` while `source_edits_cp4836` was undefined; the immediate owned-temp audit found no paths.
- The first post-implementation self-test failed because the expected adoption key did not match `adaptive-vector-threshold-exact-scan`; the second failed because the benchmark assertion's `FloatVectorSimilarityQuery` type was not yet named in the evidence section. Both failures occurred before catalog writes, both immediate temp audits were empty, and both checks passed after correction.
- Open, non-draft Lucene PR #17210 was updated 2026-12-29 13:26 UTC. It samples 128 vectors per segment and switches unfiltered threshold queries to exact scanning at 5% estimated match density. Its synthetic benchmark reports 32.0 to 7.69 ms at 20% matches and 58.5 to 8.42 ms at 50%, while 0.01% changes 0.024 to 0.028 ms; recall rises at dense thresholds and sampling costs about 4 µs per segment. The PR body reports similarity tests passed 100 iterations and the full core suite passed; there are no review submissions or inline review threads.
- Hatrie's `VectorIndex.Search` already scores every admitted vector exactly and has no HNSW or threshold-query path. FTS-184 exact filtered scoring and FTS-185/186 completeness requirements are adjacent. The prior typed-sort candidate remains held under a different recursive-stack/API gate. No exact FTS-243 attempt or matched local timing exists. No Hatrie code or contract changed.
- After apply, updater self-test and source verification, FTS map and crosswalk (243 rows), catalog adoption (1,077 IDs, 1,356 edges, 1,082 mechanisms; zero unresolved or eligible), inspiration crosswalk, and benchmark Markdown validation passed. Every immediate owned-temp audit returned total 0; no Go test or local candidate benchmark ran.
- No nonignored untracked paths were present. The 27 ignored local helpers, recovery evidence, and generated Svelte paths remain preserved. Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4836 is complete and CP4837 remains open."""

    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4836 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4835 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4836 publication receipt and final validation")

OLD_CP4837 = """## CP4837 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
PENDING_CP4837 = """## CP4837 — Lucene PR #16811 selective exhaustive-KNN scorer screen

- [ ] Screened open, non-draft Lucene PR #16811 and refreshed existing FTS-184 with its selective exhaustive-KNN bulk-scorer evidence; no new source ID was added. The ad-hoc upstream benchmark reports large gains for selective filters and regressions in some dense/no-filter cells; the benchmark is not included in the PR. Hatrie's `SearchVectorHybrid` materializes SQL-admitted IDs, then `VectorIndex.Search` scans the complete vector map using a membership predicate. Driving exact scoring from candidate IDs would require a new vector-index API, outside the no-contract-change scope. The bounded-result sorter candidate remains held under its separate recursive-stack/API gate. No exact #16811 Hatrie attempt or matched timing exists. No Hatrie code or behavior changed. Catalog validation and publication are pending."""
FTS_184_SOURCE_CP4837 = """[Score filtered vectors exactly](https://raw.githubusercontent.com/apache/lucene/main/lucene/core/src/java/org/apache/lucene/search/AbstractKnnVectorQuery.java); [Lucene PR #16811](https://github.com/apache/lucene/pull/16811) adds a selective exhaustive-KNN `VectorScorer.Bulk` path"""
FTS_184_IMPLEMENTATION_CP4837 = """`SearchVectorHybrid` materializes SQL-admitted rows, then `VectorIndex.Search` walks every index entry and uses an ID-membership predicate before exact cosine scoring. The callback API cannot consume the SQL candidate iterator or choose it as the leading scorer."""
FTS_184_DISPOSITION_CP4837 = """Represented for exact filtered scoring. Do not transfer the bulk candidate-iterator strategy without expanding the vector-index API; no Hatrie matched timing exists. CP4837 adds Lucene #16811 evidence without adding an FTS ID."""
FTS_184_CROSSWALK_IMPL_CP4837 = """TestVectorIndexExactCosineAndTruncatedOrder checks public result and tie behavior. `SearchVectorHybrid` materializes admitted SQL IDs, but `VectorIndex.Search` still scans every vector entry and checks membership; there is no candidate-iterator API."""
FTS_184_CROSSWALK_STATE_CP4837 = """Represented. Keep exact scoring. Lucene #16811's filtered exhaustive bulk scorer would need a candidate-iterator API; CP4837 records it as adjacent evidence without adding a source ID."""
ADOPTION_VECTOR_EXACT_FILTER_CP4837 = """| vector-exact-filter | FTS-184 | represented | CP4379 | `SearchVectorHybrid` materializes admitted SQL rows, then `VectorIndex.Search` scans every index entry and calls its membership predicate before exact cosine scoring. Lucene #16811's selective bulk scorer consumes a candidate iterator, which Hatrie's vector API does not expose. Keep existing exact behavior; no new API or matched local timing. |"""
BENCHMARK_SECTION_CP4837 = """## CP4837 source screen: Lucene PR #16811 filtered exhaustive KNN scorer — 2026-12-29

Open, non-draft [Lucene PR #16811](https://github.com/apache/lucene/pull/16811),
updated 2026-12-27 00:23 UTC, adds a `VectorScorer.Bulk` exhaustive path for
selective filters. Lucene's PR description reports production profiles where
virtual dispatch consumed 25% of CPU in exhaustive search on sparse vector
values; it says one percent of missing vector values was enough to reproduce
the issue. The filtered path lets `ConjunctionUtils` choose a selective lead
iterator. Unfiltered queries retain the ordinal bulk scorer with an added
minimum-score check.

The PR body reports ad-hoc JMH measurements from a benchmark not included in
the PR and says AI was used to supplement and aggregate results. For dense
vectors, a 1% filter moves 158.1 to 73.3 µs (-53.6%) and a 10% filter moves
1,347.3 to 1,208.7 µs (-10.3%); an unfiltered cell moves 8,273.9 to 8,144.9
µs (-1.6%). Dense 50% filtering regresses 2.473 to 2.559 ms (+3.5%). At 90%
vector density, a 1% filter moves 611.9 to 79.0 µs (-87.1%). In the separate
500K-document Cohere segment table, dense 0.1% filtering moves 0.260 to
0.064 ms (-75.4%); sparse 0.1% moves 2.047 to 0.065 ms (-96.8%), while sparse
1% moves 3.866 to 4.033 ms (+4.3%). These are Lucene source-reported results,
not Hatrie measurements. The PR body does not report a test run; fetched
metadata has no submitted review or inline review threads.

Hatrie's `SearchVectorHybrid` executes the SQL filter and materializes its
admitted rows in a map. It then calls `VectorIndex.Search` with an ID
membership predicate; that method scans every vector entry and computes exact
cosine scores for admitted IDs. It accepts no candidate iterator or bulk
scorer. Reusing the Lucene approach to visit only candidate IDs would require
a new `VectorIndex` API, outside this no-contract-change task. Existing
FTS-184 already represents exact filtered vector scoring. FTS-185's
approximate switch and FTS-186's bounded queue are distinct and remain closed
under their exact-result and tie/backing-slice constraints. The held typed
sorter attempt is also a different method; do not substitute or retry it.
No exact #16811 Hatrie attempt or matched local timing exists. Refresh FTS-184
with this evidence; add no source ID and change no Hatrie behavior.
"""
CP4837_CLEANUP_PENDING = """## CP4837 source-inventory validation — 2026-12-29

- Baseline FTS source-updater self-test passed before edits and the immediate owned-temp audit returned total 0. The test-first CP4837 assertion failed as expected with `NameError: source_edits_cp4837 not defined`; its immediate audit found no owned test paths.
- The first post-implementation self-test looked for the FTS-184 ID in replacement text even though the updater keeps the row prefix in the edit anchor; it failed before any catalog writes. Corrected the assertion to check the anchor. The immediate owned-temp audit was empty.
- A second post-implementation self-test made the same replacement-versus-anchor mistake for the `vector-exact-filter` adoption row. Corrected it to check the anchor; no catalog writes occurred and the immediate owned-temp audit was empty.
- The catalog gate correctly rejected an early CP4837 adoption citation because checkpoint IDs must already exist as GOAL_PROGRESS headings. The source commit keeps the completed CP4379 citation and records CP4837 in the row's evidence text and audit summary.
- A receipt self-test was added first to require a post-completion adoption citation; it failed because the receipt did not yet update the row. The follow-up plan found the pending citation from the earlier apply and stopped before writes. An idempotent full-row set restored the completed CP4379 citation before source validation.
- An unrestricted-depth `/tmp` `find` hit service-private directories; a follow-up exact top-level `hatrie-fts-source-*` scan found none.
- Open, non-draft Lucene PR #16811 was updated 2026-12-27 00:23 UTC and has no submitted review or inline review threads. It adds a selective exhaustive KNN `VectorScorer.Bulk` path. Its PR-body ad-hoc JMH benchmark is not included in the PR and says AI supplemented/aggregated results. Selective cases improve substantially, but dense 50% filtering regresses 3.5% and a sparse 1% Cohere filter regresses 4.3%.
- Hatrie's SQL hybrid search builds an admitted-row map then invokes `VectorIndex.Search` with a membership predicate; the index still walks every entry. The Lucene path consumes a candidate iterator that Hatrie does not expose. Adding that method would expand the vector API. Existing FTS-184 already covers exact filtered-vector scoring, so CP4837 refreshes it without adding an FTS ID. FTS-185/186 exact-result and tie constraints and the separate held typed-sort candidate remain unchanged. No exact #16811 attempt or matched Hatrie timing exists; no production code or contract changed.
- Catalog validation and publication are pending. Preserve the existing 27 ignored local helpers, recovery evidence, and generated Svelte paths; no nonignored untracked paths were present at preflight."""

OLD_CP4838 = """## CP4838 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
PENDING_CP4838 = """## CP4838 — Tantivy PR #3402 borrowed column-block values screen

- [ ] Screened draft Tantivy PR #3402 and added held FTS-244 for returning borrowed values from query-local column-block fetches. The PR is stacked on #3394, with only its last two commits in scope. Its 336-benchmark comparison against #3394 reports a 0.9% aggregate geometric-mean improvement, with mixed results: `percentiles_f64` improves 5–8%, multi-valued `average_f64` is about 2% slower, and sparse all-unique terms are 1–2% slower. These are upstream results, not Hatrie measurements. Hatrie uses `ColumnarBatch.Value` with an optional decompressed-block cache; SQL aggregation already walks 1,024-row blocks but fetches grouping and aggregate values per row. No mutable fetch-then-get accessor or direct borrowed-block API exists. FTS-014 optional-index rank, FTS-036 accumulator lanes, FTS-069 collection dispatch, and FTS-222's sorted-distinct wrapper are adjacent and distinct. No exact Hatrie attempt or matched local timing exists. Hold until a named hot caller, exact parity, and stable same-source local controls exist. No Hatrie code or behavior changed. Catalog validation and publication are pending."""
FTS_244_PRODUCT_ROW_CP4838 = """| FTS-244 | Draft Tantivy PR [#3402](https://github.com/quickwit-oss/tantivy/pull/3402), updated 2026-12-29 14:54 UTC, changes query-local `ColumnBlockAccessor` fetch methods to return borrowed values directly (`&[u64]` or `DocValues`) instead of requiring callers to pair a fetch with getters whose contents vary by fetch method, ordering flag, and block cardinality. It is stacked on PR #3394; only its last two commits belong to #3402. The PR says results should not change and adds tests, but it remains draft with no submitted reviews or comments. Its 336-benchmark comparison against #3394, best of three alternating runs per binary, reports a 0.9% geometric-mean improvement: metrics -1.0%, terms -0.4%, multi-terms -1.6%, range/histogram -0.4%, and filter -2.6%. `percentiles_f64` is 5–8% faster, while multivalued `average_f64` is about 2% slower; sparse all-unique terms are 1–2% slower. These are upstream results, not Hatrie measurements. | Hatrie's `ColumnarBatch.Value` is a stateless per-row read across plain, dictionary, packed, boolean, and numeric columns; an optional `columnarDecompressedBlockCache` caches decoded blocks. Columnar SQL grouping already traverses 1,024-row blocks but calls `batch.Value` for group and aggregate values. There is no matching mutable fetch-then-get `ColumnBlockAccessor` or borrowed block-result API. | Hold as a possible private SQL columnar read-path optimization only after identifying a hot Hatrie caller and measuring exact parity against its current accessor path. The source remains draft and its aggregate-wide result is modest and mixed; no matched Hatrie benchmark exists. FTS-014's optional-index rank/select, FTS-036's accumulator lanes, FTS-069's collector dispatch, and FTS-222's `SortedAndDistinctU32` wrapper are adjacent, distinct mechanisms. No exact FTS-244 Hatrie attempt or candidate timing exists. No public contract or behavior changed. |"""
FTS_244_CROSSWALK_ROW_CP4838 = """| FTS-244 | `CH-U44` covers aggregate functions and `CH-U16` dictionary representation, not a query-local borrowed column-block result. | `MZ-026` is columnar grouping and `CH-042` is an adjacent SQL execution owner; neither exposes a fetch-result view replacing mutable accessor getters. | `CH-38` covers bitmap aggregation/set operations, not field-block reads in aggregation. | `C216` covers column-layout selection and `C223` mergeable aggregate states; neither owns a borrowed block accessor. | None: no matching Redpanda query-column accessor. | Draft Tantivy PR #3402 returns borrowed `&[u64]`/`DocValues` from column-block fetch methods, preventing stale or mismatched getter reads. Hatrie uses stateless `ColumnarBatch.Value` and an optional decompressed block cache; its aggregate path already walks fixed-size blocks but reads selected values per row. No matching fetch-then-get accessor exists. FTS-014, FTS-036, FTS-069, and FTS-222 are adjacent but distinct. The source benchmark compares against stacked #3394, reports -0.9% aggregate geometric mean, and has mixed individual regressions; no Hatrie timing or exact implementation attempt exists. | Hold pending a named hot Hatrie caller, exact parity, and stable matched local controls; do not infer a gain from the draft upstream benchmark. |"""
ADOPTION_COLUMN_BLOCK_BORROWED_VALUES_CP4838 = """| column-block-borrowed-values | FTS-244 | held | CP4838 | Draft Tantivy #3402 returns borrowed block values from query-local fetch methods instead of mutable getters. Hatrie has stateless `ColumnarBatch.Value` with a separate optional decompressed-block cache; its SQL aggregation already scans 1,024-row blocks and reads values per row. FTS-014 optional rank/select, FTS-036 accumulator lanes, FTS-069 collection dispatch, and FTS-222's sorted-distinct wrapper are adjacent but distinct. Hold until a hot caller, exact parity, and stable matched local controls exist; no Hatrie attempt or timing. |"""
BENCHMARK_SECTION_CP4838 = """## CP4838 source screen: Tantivy PR #3402 borrowed column-block values — 2026-12-29

Open draft [Tantivy PR #3402](https://github.com/quickwit-oss/tantivy/pull/3402),
updated 2026-12-29 14:54 UTC, is stacked on PR #3394; only its last two
commits belong to #3402. It changes query-local `ColumnBlockAccessor` fetch
methods to return the requested borrowed slice or `DocValues` directly.
Previously, callers fetched into internal buffers and then had to choose the
matching getter based on fetch method, ordering flag, and block cardinality.
The PR says the returned view cannot be read after another fetch, and expects
no aggregation result change. Its diff updates tests, but the PR body does not
report a full test-suite run. GitHub has no submitted review, inline thread,
or top-level comment for this draft.

The PR reports 336 aggregation benchmarks against #3394, best of three
alternating runs per binary on Apple silicon. Geometric-mean time improves
0.9% overall: metrics -1.0%, terms -0.4%, multi-terms -1.6%, range/histogram
-0.4%, filter -2.6%, and 100/1000 segments -0.7%/-1.1%. `percentiles_f64`
improves 5–8%; multivalued `average_f64` is about 2% slower, and sparse
all-unique terms are 1–2% slower. The author reports other larger differences
as inconsistent or outside the changed code. These are source measurements
against the stacked #3394 parent, not Hatrie results.

Hatrie's `ColumnarBatch.Value` returns one logical value directly from plain,
dictionary, packed, boolean, or numeric storage. The batch may use the
`columnarDecompressedBlockCache` for packed representations. SQL aggregate
execution already traverses 1,024-row blocks, but reads group and aggregate
values with per-row `batch.Value` calls. Hatrie has no mutable fetch-then-get
accessor whose internal buffers can become stale or require a getter matched
to cardinality/order. A private block result could be explored only after
profiling names a hot Hatrie caller and a candidate preserves NULL, duplicate,
ordering, and aggregate semantics with exact parity and stable same-source
controls.

FTS-014's full optional-index block rank/select path, FTS-036 accumulator
lanes, FTS-069 bulk collection dispatch, and FTS-222's sorted-distinct wrapper
from #3394 are adjacent but different mechanisms. No exact FTS-244 Hatrie
attempt or matched local timing exists. Keep FTS-244 held; do not transfer the
draft API or infer a local gain from the upstream comparison. No Hatrie code,
public contract, or behavior changed.
"""
CP4838_CLEANUP_PENDING = """## CP4838 source-inventory validation — 2026-12-29

- The first CP4838 updater self-test was added before its implementation and failed as expected with `NameError: source_edits_cp4838 not defined`; the immediate project-owned temp audit returned total 0, and the exact top-level `hatrie-fts-source-*` scan found no leftovers.
- The local SpannerCG/Graphify index was absent on initial status. The scoped `hat/hatSql` build indexed 1,502 tracked Go files in 20.13 seconds; a fresh status was Current and the `ColumnarBatch` caller query returned 20 callers, including `resolveSQLColumnarQuerySource` and SQL columnar group tests/benchmarks. Index cache is outside the repository in the private code-lookup cache.
- Draft Tantivy PR #3402 was updated 2026-12-29 14:54 UTC and is stacked on #3394 (only its last two commits belong to #3402). It has zero reviews, inline threads, or comments. The diff changes query-local fetch methods to return borrowed `&[u64]`/`DocValues` and updates tests. The author reports 336 benchmarks against #3394 with a -0.9% aggregate geometric mean but mixed group results: percentile 5–8% faster, multivalued average about 2% slower, and sparse all-unique terms 1–2% slower. No full suite run is described in the PR body.
- Local owner/caller review found `ColumnarBatch.Value` is stateless and uses an optional decompressed-block cache. SQL aggregation already walks 1,024-row blocks but calls `batch.Value` for group and aggregate values per row. Hatrie has no `ColumnBlockAccessor` fetch-then-get API. FTS-014, FTS-036, FTS-069, and FTS-222 are adjacent but distinct. No exact Hatrie attempt or matched local timing exists; keep the candidate held pending a named hot caller and test-first parity/control evidence.
- Catalog validation and publication are pending. Preserve the 27 previously classified ignored local helpers, recovery evidence, and generated Svelte paths; no nonignored untracked paths were present at preflight."""

OLD_CP4839 = """## CP4839 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
PENDING_CP4839 = """## CP4839 — Tantivy PR #3401 DenseUuid generated document IDs screen

- [ ] Screened open draft Tantivy PR #3401 under existing FTS-057; refreshed the generated ranking tie-breaker record without adding an FTS ID. The PR adds a generated 128-bit document-ID field, storing per-field `(id_start, num_docs)` ranges in a `.uuid` segment component and supporting fast fields, term/set/range/existence queries, document frequency, query parsing, sorting, document-store reads, and merge. Its PR description has no comparative performance result or test-run record; the fetched PR has no reviews, inline threads, or comments. Hatrie has no generic U128 fast-field or generated segment-ID owner, and `TokenPostingsIndex.MatchRankedInto` retains score-descending, row-ID-ascending ties. FTS-223/224 cover distinct U128 codec/column dependencies; CP4813's #3395 generated tie field is the closest source overlap. Exclude direct transfer because new schema/query/store/sort behavior is outside scope and replacing row-ID tie order would change results. No exact local attempt or matched timing exists. The Redpanda PR #31594 search result was skipped because CP4798 already recorded it as RPD-211. No Hatrie code or behavior changed. Catalog validation and publication are pending."""
FTS_057_DENSE_UUID_CP4839 = """| FTS-057 | Tantivy 0.27 generates per-segment tie-breaker fast fields with consecutive values from a random offset, preserved across merges. Open draft PR [#3395](https://github.com/quickwit-oss/tantivy/pull/3395) generalizes the tie-breaker to opt-in 32/128-bit SequentialId fields. Open draft PR [#3401](https://github.com/quickwit-oss/tantivy/pull/3401), updated 2026-12-29 15:26 UTC, adds a generated 128-bit DenseUuid document-ID field; one `.uuid` segment file stores `(id_start, num_docs)` ranges per field and serves fast-field reads, term/set/range/existence queries, document-frequency checks, query parsing, sorting, document-store reads, and merge. The PR says index sorting by the field is unsupported and supplied JSON values are ignored. It reports no comparative performance result or test-suite run; it is open and draft with no reviews, inline threads, or comments. #3395/#3401 depend on U128 support in #3392 and range compression in #3391. | Hatrie's `TokenPostingsIndex.MatchRankedInto` sorts by descending score and then ascending row ID. There is no segment-backed FTS fast-field, generated segment ID, or non-test ranked-index caller. The only local 128-bit type is signed `SQLDecimal128` for decimal arithmetic and RowBinary, not generic U128 storage. FTS-223 and FTS-224 cover the separate U128 LinearRuns codec and column API dependencies. | Exclude direct transfer from the behavior-preserving goal: DenseUuid introduces schema, query, delete, sort, document-store, and merge behavior that Hatrie does not expose; using generated values for ranking ties would replace the existing deterministic row-ID tie order. No FTS-057-specific local implementation or matched timing exists. FTS-223's codec measurements are not #3401 performance evidence; CP4813's #3395 review and the closed CH-U48 WAND A/A attempts concern different evidence and remain unchanged. CP4839 refreshes this existing record; add no source ID. |"""
FTS_057_CROSSWALK_DENSE_UUID_CP4839 = """| FTS-057 | `CH-U48` owns ranked FTS but has no segment-generated tie-breaker; `CH-U18` is primary-key mark pruning, not a sort key. | `CH-048` has typed predicate kernels, not per-segment FTS sort fields. | `CH-25`/`CH-26` own token postings; neither adds a generated sort field. | `T218` is an ordered TREE index, not a generated per-segment FTS tie-breaker. | None: Hatrie has no local FTS segment-sort owner. | Tantivy's existing tie field and draft #3395 SequentialId are refreshed with draft #3401 DenseUuid, a generated 128-bit document-ID field stored as per-field base/count ranges. #3401 adds fast-field access, term/set/range/existence queries, parser, sorting, document-store reads, and merge behavior, and reports no performance results or test-run record. Its fetched metadata has no reviews, inline threads, or comments. Hatrie `MatchRankedInto` keeps score-descending, row-ID-ascending ties; no generic U128 fast-field or generated-segment-ID owner exists. FTS-223/224 cover U128 dependencies. No exact local attempt or timing exists. The Redpanda #31594 transport-reservation mechanism is already RPD-211 under CP4798 and was skipped as a duplicate. | Exclude direct transfer because new schema and query behavior are out of scope, and substituting generated IDs would change current tie ordering. Keep FTS-223/224 and closed CH-U48 WAND schedules separate; CP4839 adds no FTS ID. |"""
ADOPTION_GENERATED_RANKING_TIES_CP4839 = """| generated-ranking-ties | FTS-057 | excluded | CP4813 | CP4813 screened draft Tantivy #3395 generated SequentialId tie fields. CP4839 refreshed the same mechanism with draft #3401 DenseUuid: a generated 128-bit document-ID field backed by per-field base/count ranges and new fast-field, query, sort, store, and merge behavior. No comparative performance result or test-run record is reported. Hatrie has no generated segment-ID or generic U128 fast-field owner; using generated IDs for ranked ties would change the established row-ID tie order. FTS-223/224 cover dependencies, not a local candidate. No exact Hatrie attempt or matched timing; keep excluded and add no ID. |"""
BENCHMARK_SECTION_CP4839 = """## CP4839 source screen: Tantivy PR #3401 DenseUuid generated document IDs — 2026-12-29

Open draft [Tantivy PR #3401](https://github.com/quickwit-oss/tantivy/pull/3401),
updated 2026-12-29 15:26 UTC, adds `FieldType::DenseUuid`: each generated
document ID is `id_start + doc_id`. At segment finalization, a provider picks
the start ID; the default starts from a random UUIDv4. One optional `.uuid`
segment component stores `(id_start, num_docs)` ranges per field. The PR adds
fast-field reads, term/set/range/existence queries, document-frequency checks,
query-parser support, sorting, document-store synthesis, and merge support.
Index sorting by DenseUuid is rejected, and user-supplied document values are
ignored. The PR description gives no comparative performance measurements or
test-run record; the 37-file diff spans schema, query, sorting, storage, and
merge paths. GitHub reports no submitted reviews, inline threads, or comments.

The nearest local record is FTS-057: Tantivy 0.27 already has generated
per-segment tie-breaker fields, and draft #3395 generalizes that API to
32/128-bit SequentialId. PR #3401 is a different DenseUuid implementation
with broader generated-field readers and query semantics, but both add a
generated per-document identifier. FTS-223 covers #3391's U128 LinearRuns
codec and FTS-224 covers #3392's U128 column type; neither is Hatrie support
for a generated document ID. Hatrie's `TokenPostingsIndex.MatchRankedInto`
orders equal scores by ascending row ID and has no non-test ranked-index
caller. `SQLDecimal128` is signed scaled decimal arithmetic/RowBinary, not a
generic U128 fast field. Hatrie has no segment-backed FTS store or generated
segment ID. Using generated IDs as ranking ties would change established
ordering; adding the field and its queries would introduce new schema and
behavior. Exclude direct transfer from the behavior-preserving goal.

No exact FTS-057 Hatrie implementation attempt or matched timing exists.
FTS-223's upstream codec results are not #3401 performance evidence; CP4813's
#3395 screen and the closed CH-U48 WAND A/A schedules remain distinct. The
initial Redpanda search found PR #31594, but CP4798 already screened it under
RPD-211, so it was not repeated. Refresh FTS-057 with #3401; add no FTS ID
and change no Hatrie behavior.
"""
CP4839_CLEANUP_PENDING = """## CP4839 source-inventory validation — 2026-12-29

- Test-first updater assertions were added before the CP4839 source function; the first `make -s test-fts-source-catalog-update` failed with the expected `NameError: source_edits_cp4839 not defined`. It stopped before catalog writes; the immediate project-owned temp audit returned total 0 and the exact top-level `hatrie-fts-source-*` scan found no leftovers.
- A Redpanda search surfaced PR #31594's queued RPC memory-reservation lifetime, but REDPANDA_IDEAS.md already records it as RPD-211 under CP4798. Skipped it as a duplicate and screened distinct Tantivy PR #3401 instead.
- Tantivy #3401 is open and draft, updated 2026-12-29 15:26 UTC, and has no reviews, inline threads, or comments. It adds generated DenseUuid document IDs stored in per-field `(id_start, num_docs)` ranges and extends schema, query, sort, document-store, and merge paths. The PR description provides no comparative benchmark or test-run record.
- Local overlap is FTS-057's generated tie-breaker field; CP4813's #3395 is the closest source. FTS-223 and FTS-224 cover upstream U128 codec/column dependencies. Hatrie has no generic U128 fast-field or generated segment-ID owner; `TokenPostingsIndex.MatchRankedInto` keeps score-descending and row-ID-ascending ties. No exact local attempt or matched timing exists. The WAND A/A closures concern score pruning and were not retried.
- No Hatrie implementation, parity test, or candidate timing ran because direct transfer adds schema/query/store/sort behavior and would replace the established ranking tie order. Refresh FTS-057; add no FTS ID. Catalog validation and publication are pending. Preserve 27 previously classified ignored paths; no nonignored untracked paths existed at CP4839 preflight."""
OLD_CP4840 = """## CP4840 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
PENDING_CP4840 = """## CP4840 — Tantivy PR #3400 UniqueId fast-field term lookup screen

- [ ] Screened open draft Tantivy PR #3400 and added excluded FTS-245 for specialized direct `TermQuery`/`TermSetQuery` lookup on a generated `UniqueId` fast field, avoiding `.term`/`.idx` inverted-index storage. It is stacked on #3399, which provides the generated UniqueId field storage. The PR reports full Tantivy library tests and all-feature checks passing, but gives no comparative latency, allocation, or storage benchmark. Hatrie has canonical SQL UUID string support, but no generated unique-ID field, direct fast-field term lookup, or uniqueness owner. FTS-057's generated IDs and FTS-223/224's U128 codec/type dependencies are adjacent but distinct. Exclude direct transfer because it adds new field, uniqueness, and query behavior outside scope; no Hatrie implementation, parity test, or candidate timing ran. The Redpanda #31594 memory-reservation screen is already RPD-211 under CP4798. CP4840 also corrects the supplementary FTS seed-map count left at 243 after CP4838, to 245. Catalog validation and publication are pending."""
FTS_245_UNIQUE_ID_LOOKUP_CP4840 = """| FTS-245 | Open draft Tantivy PR [#3400](https://github.com/quickwit-oss/tantivy/pull/3400), updated 2026-12-29 15:00 UTC, adds `FieldType::UniqueId` and specializes `TermQuery`/`TermSetQuery` to resolve IDs directly through `.fast` values, avoiding `.term`/`.idx` inverted-index storage. It is stacked on #3399's generated `UniqueId(u128)` column and `UniqueIdRuns` storage. The field is fast-only, not indexed or stored; `TermQuery` supports scored and unscored collection, count, pruning, and explain, while `TermSetQuery` returns sorted matches for batch `id IN (...)` lookup. The parser accepts exact-ID terms and ranges. The PR reports a focused 600-document, three-segment/merge test, a passing full Tantivy library suite, and `cargo check --lib --tests --all-features`. It supplies no comparative performance, allocation, or storage benchmark. | Hatrie supports UUID values as canonical SQL strings through `TypeUUID`/`SQLUUID`, but has no generated unique-ID field, unique-ID fast-field, or direct term/set query path. `ColumnarBatch.Value` reads a logical row value; it does not specialize an ID term query or omit an inverted index. FTS-057 covers generated ranking IDs; FTS-223/224 cover U128 run compression and generic column/type support. Those are related dependencies, not an existing Hatrie owner. | Exclude direct transfer as a new field, uniqueness, parser, and query API outside the behavior-preserving scope. No local implementation attempt or matched Hatrie timing exists; the source test results do not establish a Hatrie performance gain. Add FTS-245 as a distinct direct-lookup mechanism and keep FTS-057/223/224 separate. |"""
FTS_245_CROSSWALK_ROW_CP4840 = """| FTS-245 | No exact Product row: CH-U48 is ranked FTS, and CH-U15 is signed Decimal128, not generated UniqueId direct lookup. | CH-048 covers typed predicate kernels, not a UniqueId field's fast-field TermQuery/TermSetQuery. | CH-32 covers decimal RowBinary codecs, not generated unique document IDs or no-inverted-index lookup. | No exact generic UniqueId fast-field query row. | No matching Redpanda UniqueId field or direct query owner. | Tantivy #3400 resolves generated UniqueId terms and sets directly through `.fast` values, avoiding `.term`/`.idx`; its full library tests pass, but it reports no comparative benchmark. It is stacked on #3399's generated UniqueId storage. Hatrie has SQL UUID string values but no generated unique-ID field or fast-field term path. FTS-057, FTS-223, and FTS-224 cover adjacent generated IDs/U128 dependencies, not this direct lookup method. No local attempt or timing exists. | Exclude the new field, uniqueness guarantee, and query behavior under the no-contract-change scope. This direct lookup is distinct from U128 storage and generated ranking ties. |"""
ADOPTION_UNIQUE_ID_FASTFIELD_LOOKUP_CP4840 = """| unique-id-fastfield-term-lookup | FTS-245 | excluded | CP4840 | Tantivy #3400 reads generated UniqueId TermQuery/TermSetQuery values from `.fast` and avoids `.term`/`.idx` storage. Full source library tests and all-feature check pass, but no comparative benchmark is reported. Hatrie has SQL UUID strings, not generated unique-ID semantics or a direct fast-field term lookup owner. FTS-057 and FTS-223/224 are adjacent. New field/uniqueness/query behavior is outside scope; no local timing. |"""
BENCHMARK_SECTION_CP4840 = """## CP4840 source screen: Tantivy PR #3400 UniqueId fast-field term lookup — 2026-12-29

Open draft [Tantivy PR #3400](https://github.com/quickwit-oss/tantivy/pull/3400),
updated 2026-12-29 15:00 UTC, is stacked on #3399's generated `UniqueId(u128)`
column/storage work. It adds a fast-only `FieldType::UniqueId` with a pluggable
seed provider. Generated IDs use the field's seed and document ID; merge
preserves those values. It is neither indexed nor stored. `TermQuery` looks
up a specific ID through the fast field and supports scored and unscored
collection, `count`, `for_each`, pruning, and explain. `TermSetQuery` handles
batch IDs as sorted matches; the parser accepts exact IDs and ranges. The
stated benefit is eliminating `.term`/`.idx` inverted-index work and storage,
but the PR gives no comparative latency, allocation, or storage measurement.
Its 18-file diff includes a 600-document, three-segment/merge integration
test; the author reports the focused test, full Tantivy library suite, and
`cargo check --lib --tests --all-features` passing. GitHub reports no reviews,
inline threads, or comments.

Hatrie has canonical `TypeUUID`/`SQLUUID` string values, but no generated
unique-ID field or uniqueness owner. `ColumnarBatch.Value` is a per-row value
read; it does not route an ID term query through a dedicated fast-field map or
drop an inverted index. FTS-057 covers generated ranking IDs, while FTS-223
and FTS-224 cover U128 run compression and a generic U128 column type. Those
are adjacent dependencies, not this direct term/set lookup method. No
current Hatrie owner or matched workload demonstrates avoidable FTS storage
or query cost. Adding the `UniqueId` field, parser forms, uniqueness guarantee,
and specialized query semantics would introduce new behavior outside the
approved no-contract-change scope. Exclude direct transfer; do not infer a
Hatrie speedup from the upstream test suite.

The source tests establish Tantivy correctness, not comparative performance.
No exact Hatrie attempt or candidate timing exists. CP4813/CP4839 generated-ID
screens and the CP4801/CP4802 U128 dependency screens remain separate. This
is a distinct source mechanism worth recording as FTS-245, with no Hatrie code
or behavior change.
"""
CP4840_CLEANUP_PENDING = """## CP4840 source-inventory validation — 2026-12-29

- Test-first assertions were added before the CP4840 source function; the first `make -s test-fts-source-catalog-update` failed with `NameError: source_edits_cp4840 not defined`. It stopped before catalog writes; the immediate project-owned temp audit returned total 0 and the exact top-level `hatrie-fts-source-*` scan found no leftovers.
- Tantivy PR #3400 was open and draft, updated 2026-12-29 15:00 UTC; it had no reviews, inline threads, or comments. The source adds UniqueId fast-field term/set lookups that skip `.term`/`.idx` inverted-index storage. It reports the focused merge/query test, full Tantivy library suite, and all-feature check passing, but no comparative benchmark.
- Local review found `TypeUUID`/`SQLUUID` string support but no generated unique-ID field, unique-ID fast field, or direct term/set lookup owner. FTS-057 generated IDs and FTS-223/224 U128 dependencies are adjacent. No implementation or candidate timing ran because the PR adds new field, uniqueness, and query behavior outside scope.
- Redpanda PR #31594 was not repeated because CP4798 already records it as RPD-211. The CP4840 catalog updater also replaces the stale FTS seed-map total 243 directly with 245 while adding FTS-245; no intermediate catalog count is published.
- Catalog validation and publication are pending. Preserve the 27 previously classified ignored local helpers, recovery evidence, and generated Svelte paths; no nonignored untracked paths were present at preflight."""


def receipt_cp4837(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4837 — Lucene PR #16811 selective exhaustive-KNN scorer screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open, non-draft Lucene PR #16811 and refreshed existing FTS-184 with selective exhaustive-KNN bulk-scorer evidence; no new source ID was added. Its ad-hoc upstream JMH benchmark is not included in the PR: dense 1% filtering improves 158.1 to 73.3 µs (-53.6%), dense 10% improves 1,347.3 to 1,208.7 µs (-10.3%), and dense 50% regresses 2.473 to 2.559 ms (+3.5%); a sparse 1% Cohere filter regresses 3.866 to 4.033 ms (+4.3%). These are source-reported results, not Hatrie measurements. Hatrie's `SearchVectorHybrid` materializes SQL-admitted IDs, then `VectorIndex.Search` scans the whole map using a membership predicate. A selective candidate iterator would require a new vector API, outside the no-contract-change scope. FTS-185/186 and the separate held typed-sort candidate remain unchanged. No exact #16811 Hatrie attempt or matched timing exists. Catalog validation remains 1,077 IDs, 1,356 edges, 1,082 mechanisms (588 represented, 259 excluded, 235 held), zero unresolved, and zero eligible. No Hatrie code or behavior changed. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4837, done))
    next_item = """## CP4838 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4838 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4837 source-inventory validation — 2026-12-29

- Baseline FTS source-updater self-test passed and its immediate owned-temp audit was empty. The test-first CP4837 assertion failed as expected with `NameError: source_edits_cp4837 not defined`; its immediate audit found no owned test paths.
- Two post-implementation self-tests initially checked the FTS-184 and adoption row IDs in replacement text instead of the updater's edit anchors. Both failed before any catalog writes; each immediate temp audit was empty. The assertions were corrected to inspect anchors and the updater self-test passed.
- The adoption audit rejected the pending CP4837 citation before its completion heading existed. A later combined `CP4379, CP4837` cell also failed because the ledger treats the whole cell as one checkpoint ID. Restored CP4379 as the evidence ID; CP4837 remains in the row description and audit summary, and the adoption gate passed.
- A post-receipt updater verification was attempted and rejected the already-completed heading because that target checks pending source text. The source-stage verifier passed before receipt; the updater self-test passed after receipt.
- A broad `/tmp` scan hit service-private directory permissions; an exact top-level search for `hatrie-fts-source-*` found no leftover test paths. All project-owned temp audits returned total 0.
- Open, non-draft Lucene PR #16811 was updated 2026-12-27 00:23 UTC. Its ad-hoc JMH benchmark is not included in the PR and the body says AI supplemented/aggregated results. Dense selective cells improve, but dense 50% filtering regresses 3.5% and sparse 1% Cohere filtering regresses 4.3%. No test result is reported in the PR body; no review submissions or inline review threads were found.
- Hatrie's SQL hybrid path materializes admitted rows and calls `VectorIndex.Search` with a membership predicate; the index still scans all entries. Selective candidate iteration requires a new API. Refresh existing FTS-184 without adding an ID; keep FTS-185/186 and the separate held typed-sort candidate closed. No exact #16811 attempt or matched Hatrie timing exists; no production code or contract changed.
- After apply, updater self-test and source verification, FTS map and crosswalk (243 rows), catalog adoption (1,077 IDs, 1,356 edges, 1,082 mechanisms; zero unresolved or eligible), inspiration crosswalk, and benchmark Markdown validation passed. Every immediate owned-temp audit returned total 0; no Go test or local candidate benchmark ran.
- No nonignored untracked paths were present. The 27 ignored local helpers, recovery evidence, and generated Svelte paths remain preserved. Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4837 is complete and CP4838 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4837 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4836 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4837 publication receipt and final validation")


def receipt_cp4838(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4838 — Tantivy PR #3402 borrowed column-block values screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened draft Tantivy PR #3402 and added held FTS-244 for returning borrowed column-block values from query-local fetches. The change is stacked on #3394; only its last two commits belong to #3402. Its 336-benchmark comparison against #3394 reports a 0.9% aggregate geometric-mean improvement with mixed results: percentile_f64 improves 5–8%, multivalued average_f64 is about 2% slower, and sparse all-unique terms are 1–2% slower. These are upstream results, not Hatrie measurements; the PR body does not report a full test-suite run. Hatrie uses stateless `ColumnarBatch.Value` and an optional decompressed-block cache; SQL aggregation already scans 1,024-row blocks but reads selected values per row. No matching mutable fetch-then-get accessor or exact local attempt exists. FTS-014, FTS-036, FTS-069, and FTS-222 are adjacent but distinct. Keep FTS-244 held pending a named hot caller, exact parity, and stable matched local controls. No Hatrie code, public contract, or behavior changed. Catalog validation passed at 1,078 IDs, 1,357 edges, 1,083 mechanisms (588 represented, 259 excluded, 236 held), zero unresolved, and zero eligible. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4838, done))
    next_item = """## CP4839 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4839 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4838 source-inventory validation — 2026-12-29

- The first CP4838 updater self-test was added before its implementation and failed as expected with `NameError: source_edits_cp4838 not defined`; the immediate project-owned temp audit returned total 0 and the exact top-level `hatrie-fts-source-*` scan found no leftovers. The implemented updater self-test then passed.
- The scoped local SpannerCG/Graphify build under `hat/hatSql` indexed 1,502 tracked Go files in 20.13 seconds. Fresh status was Current; the `ColumnarBatch` caller query returned 20 callers, including `resolveSQLColumnarQuerySource` and SQL columnar group tests/benchmarks. Its cache is outside the repository.
- Draft Tantivy PR #3402, updated 2026-12-29 14:54 UTC, is stacked on #3394; only its last two commits belong to #3402. It has zero reviews, inline threads, or comments. The diff returns borrowed `&[u64]`/`DocValues` from query-local fetch methods and updates tests. The PR body reports 336 benchmarks against #3394, with a -0.9% aggregate geometric mean but mixed group results: percentile 5–8% faster, multivalued average about 2% slower, and sparse all-unique terms 1–2% slower. No full test-suite run is described.
- Local review found `ColumnarBatch.Value` is stateless and uses an optional decompressed-block cache. SQL aggregation already walks 1,024-row blocks but reads group and aggregate values per row. There is no matching mutable fetch-then-get API. FTS-014, FTS-036, FTS-069, and FTS-222 are adjacent but distinct. No exact Hatrie attempt or matched local timing exists; FTS-244 remains held until a hot caller, exact parity, and stable matched controls are established.
- The first post-apply crosswalk gate failed because the FTS crosswalk heading still ended at FTS-243; the source updater now advances it to FTS-244. The next adoption test failed because the crosswalk's audited-ID prose still said 1,077; the updater now advances it to 1,078. Both failed gates stopped before later commands; their immediate temp audits returned total 0. The complete post-fix gates passed: source-updater self-test; FTS product map 244/244; source crosswalk 244/244; inspiration audit; core catalog crosswalk; catalog adoption tests 8/8; catalog adoption with 1,078 unique IDs, zero unmapped, 1,357 edges, 1,083 mechanisms (588 represented, 259 excluded, 236 held, zero unresolved, zero eligible); benchmark Markdown validation; source-update verification; and `git diff --check`. Every immediate owned-temp audit returned total 0. No Hatrie test or candidate timing ran because no local implementation candidate cleared the transferability screen.
- No nonignored untracked paths were present. The 27 previously classified ignored local helpers, recovery evidence, and generated Svelte paths remain preserved. Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4838 is complete and CP4839 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4838 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4837 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4838 publication receipt and final validation")


def receipt_cp4839(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4839 — Tantivy PR #3401 DenseUuid generated document IDs screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open draft Tantivy PR #3401 and refreshed existing FTS-057 with DenseUuid generated document-ID evidence; no FTS ID was added. The PR stores per-field `(id_start, num_docs)` ranges in a `.uuid` segment component and adds fast-field, term/set/range/existence query, document-frequency, parser, sorting, document-store, and merge behavior. It provides no comparative performance result or test-run record and has no submitted reviews, inline threads, or comments. Hatrie has no generated segment-ID or generic U128 fast-field owner; `TokenPostingsIndex.MatchRankedInto` keeps score-descending, row-ID-ascending ties. FTS-223/224 cover separate U128 codec/column dependencies, and CP4813's #3395 generated tie field is the closest overlap. Direct transfer is excluded because schema/query/store/sort behavior is outside scope and generated ranking IDs would change tie order. No exact local attempt or matched timing exists. The Redpanda PR #31594 search result was skipped because CP4798 already recorded it as RPD-211. No Hatrie code or behavior changed. Catalog validation passed at 1,078 IDs, 1,357 edges, 1,083 mechanisms (588 represented, 259 excluded, 236 held), zero unresolved, and zero eligible. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4839, done))
    next_item = """## CP4840 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4840 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4839 source-inventory validation — 2026-12-29

- Test-first updater assertions were added before the CP4839 source function; the first `make -s test-fts-source-catalog-update` failed with the expected `NameError: source_edits_cp4839 not defined`. It stopped before catalog writes; the immediate project-owned temp audit returned total 0 and the exact top-level `hatrie-fts-source-*` scan found no leftovers.
- The Redpanda search surfaced PR #31594's queued RPC memory-reservation lifetime, but REDPANDA_IDEAS.md already records it as RPD-211 under CP4798. It was skipped as a duplicate; distinct Tantivy PR #3401 was screened.
- Tantivy #3401 was open and draft, updated 2026-12-29 15:26 UTC, with no reviews, inline threads, or comments. It adds DenseUuid generated IDs stored in per-field `(id_start, num_docs)` ranges and extends schema, query, sort, document-store, and merge paths. The PR description provides no comparative benchmark or test-run record.
- Local overlap is FTS-057's generated tie-breaker; CP4813's #3395 is the closest source. FTS-223 and FTS-224 cover the upstream U128 codec/column dependencies. Hatrie has no generic U128 fast-field or generated segment-ID owner; `TokenPostingsIndex.MatchRankedInto` keeps score-descending and row-ID-ascending ties. No exact local attempt or matched timing exists. The closed WAND A/A attempts concern score pruning and were not retried.
- The complete validation sequence passed: source-updater self-test, FTS product map 244/244, FTS crosswalk 244/244, inspiration self-test, core catalog crosswalk, adoption tests 8/8, adoption audit with 1,078 IDs, zero unmapped, 1,357 edges, 1,083 mechanisms (588 represented, 259 excluded, 236 held), zero unresolved/eligible, benchmark Markdown validation, source update verification, and `git diff --check`. Every immediate owned-temp audit returned total 0 and exact CP4839 scans found no leftovers. No Hatrie implementation, parity test, or candidate timing ran because direct transfer adds schema/query/store/sort behavior and would change ranking tie order.
- No nonignored untracked paths were present. The 27 previously classified ignored local helpers, recovery evidence, and generated Svelte paths remain preserved. Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4839 is complete and CP4840 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4839 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4838 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4839 publication receipt and final validation")


def receipt_cp4840(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4840 — Tantivy PR #3400 UniqueId fast-field term lookup screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open draft Tantivy PR #3400 and added excluded FTS-245 for specialized direct `TermQuery`/`TermSetQuery` lookup through a generated `UniqueId` fast field, avoiding `.term`/`.idx` inverted-index storage. It is stacked on #3399's generated UniqueId storage. The PR reports its focused merge/query test, full Tantivy library suite, and all-feature check passing, but no comparative latency, allocation, or storage benchmark. Hatrie has canonical UUID SQL string support but no generated unique-ID field, uniqueness owner, or direct fast-field term lookup. FTS-057 and FTS-223/224 are adjacent, distinct mechanisms. Direct transfer is excluded because it adds field, uniqueness, parser, and query behavior outside scope. No Hatrie implementation, parity test, or candidate timing ran. CP4840 also corrected the supplementary FTS seed-map total from 243 to 245. Catalog validation passed at FTS 245/245, 1,079 IDs, zero unmapped, 1,358 edges, 1,084 mechanisms (588 represented, 260 excluded, 236 held), zero unresolved, and zero eligible. No Hatrie code or behavior changed. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4840, done))
    next_item = """## CP4841 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4841 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4840 source-inventory validation — 2026-12-29

- Test-first updater assertions were added before the CP4840 source function; the first `make -s test-fts-source-catalog-update` failed with `NameError: source_edits_cp4840 not defined`. It stopped before catalog writes; the immediate project-owned temp audit returned total 0 and the exact top-level `hatrie-fts-source-*` scan found no leftovers.
- Tantivy PR #3400 was open and draft, updated 2026-12-29 15:00 UTC, with no reviews, inline threads, or comments. It adds UniqueId fast-field term/set lookups that skip `.term`/`.idx` inverted-index storage. The PR reports its focused merge/query test, full Tantivy library suite, and all-feature check passing, but no comparative benchmark.
- Hatrie has `TypeUUID`/`SQLUUID` canonical SQL string support but no generated unique-ID field, unique-ID fast field, or direct term/set lookup owner. FTS-057 generated IDs and FTS-223/224 U128 dependencies are adjacent. No implementation, parity test, or candidate timing ran because this introduces field, uniqueness, parser, and query behavior outside scope.
- Redpanda PR #31594 was not repeated because CP4798 already records it as RPD-211. The catalog update added FTS-245 and corrected the stale supplementary seed-map count from 243 to 245.
- The complete validation sequence passed: source updater self-test, FTS product map 245/245, FTS crosswalk 245/245, inspiration self-test, core catalog crosswalk, adoption tests 8/8, adoption audit with 1,079 IDs, zero unmapped, 1,358 edges, 1,084 mechanisms (588 represented, 260 excluded, 236 held), zero unresolved/eligible, benchmark Markdown validation, source update verification, and `git diff --check`. Immediate owned-temp audits returned total 0, and exact CP4840 top-level scans found no leftovers.
- No Hatrie implementation or behavior changed. The only nonignored dirty path was this updater before publication; the 27 previously classified ignored helper, recovery, and generated Svelte paths remain preserved. Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4840 is complete and CP4841 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4840 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4839 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4840 publication receipt and final validation")


def receipt_cp4841(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-30 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-30 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4841 — Tantivy PR #3303 numeric fast-field range-to-ID scan\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open draft Tantivy PR #3303 and added excluded FTS-246 for its high-level full-range short-circuit and chunked `get_ids_for_value_range` scan. GitHub shows four successful checks, but the Apple Silicon and Graviton4/AMD EPYC results are upstream measurements, not Hatrie results. Hatrie's numeric columns are fixed-width 64-bit values with optional validity bits; segment min/max metadata orders or prunes work, then exact per-row numeric predicates check rows. There is no compressed fast-field range-to-ID reader. FTS-012 covers low-level `get_range`, FTS-211 covers segment min/max pruning, and RPD-204/205 cover codec writes/full-block decode. CP4473's helper-frame growth and later RPD-204/205 no-timing gates remain separate and were not retried. No exact PR-3303 Hatrie attempt or matched local timing exists; direct transfer would add a new storage/query path. Catalog validation passed at FTS 246/246, 1,080 IDs, zero unmapped, 1,359 edges, 1,085 mechanisms (588 represented, 261 excluded, 236 held), zero unresolved, and zero eligible. No Hatrie code or behavior changed. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4841, done))
    next_item = """## CP4842 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4842 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4841 source-inventory validation — 2026-12-30

- Test-first updater assertion failed as expected with `NameError: source_edits_cp4841 not defined` before catalog writes. Afterward, `make -s optimization-tmp-current-status` reported total 0 and `find /tmp -maxdepth 1 -name 'hatrie-fts-source-*' -print` returned no paths. After implementation, the updater self-test caught a fixture assertion-text mismatch, then passed after the expected text was corrected. A later plan failed before writes because the source updater expected a generic progress anchor that had already been replaced; the updater was made section-aware. No failed stage wrote catalog files, and immediate owned-temp audits returned total 0.
- Tantivy PR #3303 remained open and draft at head `43bbf0b967d2384f09c1014eedca0e73c0110867`, last updated 2026-11-29 09:41 UTC, with two changed files, no reviews, and no comments. Its four GitHub checks succeeded on 2026-11-29. The PR body reports 3× interleaved Apple Silicon results plus selected Graviton4 and AMD EPYC results.
- FTS-246 scopes only the high-level full-range short-circuit and chunked `get_ids_for_value_range` scan. FTS-012 tracks low-level range reads; RPD-204/205 track packed codec writes and whole-block decode; FTS-211 tracks direct segment min/max skipping. Hatrie has fixed-width numeric columns and no compressed fast-field range-to-ID reader, so the method is excluded without a local candidate test or timing.
- Prior RPD-204/205 helper-frame and no-latency records were reviewed and left unchanged. No exact PR-3303 Hatrie attempt or matched timing exists. No Hatrie production code or contract changed.
- The local code-lookup build failed after AST extraction because its cache path was treated as a home-directory index. The exact temporary directory was already absent at inspection; fallback `rg` and source reads established the local owners and callers. No repo file or `/tmp` artifact resulted.
- Catalog validation passed: FTS map/crosswalk 246/246; adoption 1,080 IDs, zero unmapped, 1,359 edges, 1,085 mechanisms (588 represented, 261 excluded, 236 held), zero unresolved or eligible; updater verification, benchmark Markdown validation, and `git diff --check` passed. Immediate task-owned temp audits returned total 0.
- Preflight and post-publication inventories found no nonignored stray paths. The 27 ignored local helpers, recovery evidence, and generated Svelte paths remain classified and preserved. Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4841 is complete and CP4842 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4841 source-inventory validation — 2026-12-30", cleanup_done, end_marker="## CP4840 source-inventory validation — 2026-12-29"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4841 publication receipt and final validation")


def receipt_cp4845(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-30 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-30 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4845 — Tantivy PR #3231 conjunction scoring and bounds screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open, non-draft Tantivy PR #3231 under existing FTS-001. The source reports exact canonical top-10 parity across 27 fixtures and three runs, with mixed native timing: selected four-segment p50s include independent two-term 0.179–0.181 ms main vs 0.185–0.190 ms fixed, correlated three-term 0.408–0.420 vs 0.323–0.343, skewed two-term 0.152–0.154 vs 0.251–0.273, and correlated 16-term 1.439–1.462 vs 0.998–1.034. Main is incorrect on four displayed cases, so those comparisons are not correctness-equivalent. Hatrie's production scorer unions term postings and has no conjunction-intersection owner, block maxima, fieldnorm metadata, or quantized skip metadata; the test-only WAND candidate uses global per-term bounds and exact score recomputation. Existing WAND A/A schedules remain closed on instability before candidate timing; no exact #3231 local attempt or matched timing exists. Kept the PR within FTS-001 without a new source ID. No Hatrie implementation or behavior changed. Catalog validation passed at FTS 246/246, 1,080 IDs, zero unmapped, 1,359 edges, 1,085 mechanisms (588 represented, 261 excluded, 236 held), zero unresolved, and zero eligible. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4845, done))
    next_item = """## CP4846 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4846 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4845 source-inventory validation — 2026-12-30

- The baseline updater self-test passed in 0.73 s. The test-first CP4845 updater assertions then failed as expected before writes because `source_edits_cp4845` was not yet defined. Immediate owned-temp status was total 0 and the exact `hatrie-fts-source-*` scan was empty. Final updater self-tests and receipt fixtures passed; every immediate owned-temp audit was zero and every exact-prefix scan was empty.
- Two post-apply `verify-fts-catalog-crosswalk` attempts failed without writing files: first the link slug differed from the heading; after correcting it, the validator still required an explicit HTML anchor. The matching named anchor was added, an exact-anchor assertion was added, and the rerun passed. Both immediate owned-temp audits were zero.
- Tantivy PR #3231 is open and non-draft at head `9770817a8f4176047660fb34f864d80ab60b8444`, with seven commits and seven files. The review API returned no submitted reviews; an automated review summary reported no findings. The PR body reports three test matrices, clippy, formatting, builds, doctests, benchmark compilation, and exact canonical top-10 parity across 27 fixtures.
- The PR repairs conjunction Block-WAND cutoff omission, disabled-fieldnorm ranking, and a quantized-frequency bound that could be low by one ULP. Its release-process p50 results are mixed; old main is incorrect in four displayed cases, so those comparisons are not correctness-equivalent. The complete table and source limitations are in BENCHMARK.md.
- Hatrie's production ranked scorer unions postings and has no conjunction-intersection scorer, segment blocks, quantized maxima, or serialized skip metadata. Its test-only WAND candidate uses a posting union, global per-term bounds, and exact score recomputation. Existing WAND A/A schedules remain closed on instability before candidate timing; no PR-specific local implementation or matched timing exists. No Hatrie test, implementation, or behavior changed.
- FTS-001 source and crosswalk evidence were refreshed without a new ID. FTS/catalog/adoption and Markdown validations passed: FTS 246/246; 1,080 IDs, zero unmapped, 1,359 edges, 1,085 mechanisms (588 represented, 261 excluded, 236 held), zero unresolved or eligible. `git diff --check` passed.
- Preflight and post-publication inventories found no nonignored stray paths. The 27 ignored local helpers, recovery evidence, and generated Svelte paths remain classified and preserved. Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4845 is complete and CP4846 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4845 source-inventory validation — 2026-12-30", cleanup_done, end_marker="## CP4844 source screen — 2026-12-30"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4845 publication receipt and final validation")


def receipt_cp4846(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-30 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-30 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4846 — OpenSearch PR #23768 per-parent terms-result sizing screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open, non-draft OpenSearch PR #23768 and added excluded FTS-247. The change sizes per-parent terms result-selection and quick-select structures by the owning bucket's collected child count when `min_doc_count` is positive, preserving global-ordinal sizing when zero-count buckets must be emitted. The PR reports identical response SHA-256 and 4,800 MB of outside-TLAB allocations before versus zero events after for 1,000 parents and 50 terms each; these are OpenSearch results, not Hatrie measurements. Hatrie's columnar SQL group paths allocate group state only when matched keys appear and have no nested per-parent terms result array. Engine MZ-026's 20,000-row code-keyed flat-group benchmark (4.54 ms to 2.57 ms) is related context, not an equivalent method. No exact FTS-247 attempt, failed candidate, or matched timing exists. FTS-037, FTS-066, and FTS-069 are adjacent owners with distinct prior histories. No Go test, implementation, or Hatrie behavior change ran. Catalog validation passed at FTS 247/247, 1,081 IDs, zero unmapped, 1,360 edges, 1,086 mechanisms (588 represented, 262 excluded, 236 held), zero unresolved, and zero eligible. No staged, modified, or nonignored untracked paths remained; the 27 previously classified ignored paths remain preserved. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4846, done))
    next_item = """## CP4847 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4847 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4846 source-inventory validation — 2026-12-30

- Baseline updater self-test and pre-edit FTS/adoption validators passed: FTS 246/246; 1,080 IDs, zero unmapped, 1,359 edges, and 1,085 mechanisms (588 represented, 261 excluded, 236 held), zero unresolved/eligible. Immediate task-owned temp audits and exact source-prefix scans were empty.
- The test-first CP4846 assertion failed before writes with the expected `NameError: source_edits_cp4846 not defined`; the immediate owned-temp audit was 0 and exact source-prefix scan was empty. The source updater was then implemented through its existing Makefile workflow.
- OpenSearch PR #23768 is open, non-draft, and mergeable at head `06442d58bcaf7b4251659fa498942562e5655508`, with one commit/two files. It sizes nested terms selection arrays by each owning bucket's collected child count when `min_doc_count > 0`. The upstream reproduction kept identical response hashes and reduced outside-TLAB allocations from 4,800 MB to zero for 1,000 parents and 50 terms each.
- Hatrie's columnar group maps create state only as matched keys appear; no nested per-parent terms-selection array exists. MZ-026 code-keyed flat grouping is different evidence. No exact local attempt, candidate regression, or matched Hatrie timing exists; no Go test or code change ran.
- Final source-updater, FTS product/crosswalk, adoption, benchmark Markdown, and diff validation passed at FTS 247/247; 1,081 IDs, zero unmapped, 1,360 edges, 1,086 mechanisms (588 represented, 262 excluded, 236 held), zero unresolved/eligible. Immediate owned-temp inventories were zero and exact CP4846 test-prefix scans were empty.
- The worktree had no nonignored stray paths. The 27 previously classified ignored local helpers, recovery evidence, and generated Svelte paths remain preserved. Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4846 is complete and CP4847 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4846 source-inventory validation — 2026-12-30", cleanup_done, end_marker="## CP4845 source-inventory validation — 2026-12-30"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4846 publication receipt and final validation")


def receipt_cp4847(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-30 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-30 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4847 — Tantivy PR #3403 AVX-512 filter-vector backend screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open, non-draft Tantivy PR #3403 at head `dfdc8a8f55c346920b6e773f4c49255f7244b4b3`. It adds runtime-dispatched AVX-512F/POPCNT filtering and in-place row-ID compaction for inclusive u32 ranges; upstream reports 17.5–19.7% faster end-to-end and 2.06–2.43x isolated filtering versus AVX2 on a Ryzen 9 7950X3D, with 25/25 tests, clippy, and nightly rustfmt passing. Hatrie's closest C015 owner is AVX2 signed-int64 equality/inequality into a reusable selection mask, not the source's u32 range compactor. The public helper has no in-repo non-test caller, and this Ryzen 9 5950X host exposes no AVX-512. No exact Hatrie AVX-512 attempt or failed candidate exists. Added FTS-248 as held; require exact parity and matched same-workload timing on capable hardware before implementation. No Hatrie code, API, or behavior changed. Catalog validation passed at FTS 248/248, 1,082 IDs, zero unmapped, 1,361 edges, 1,087 mechanisms (588 represented, 262 excluded, 237 held), zero unresolved and zero eligible. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4847, done))
    next_item = """## CP4848 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4848 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4847 source-inventory validation — 2026-12-30

- The baseline source-updater self-test passed; after the test-first CP4847 assertions were added, it failed as expected with `NameError: source_edits_cp4847 not defined` before catalog writes. Each immediate owned-temp audit was zero and exact FTS/catalog temp-prefix scans were empty.
- After source publication, a post-receipt verification first rejected only this completed cleanup note because it expected the pending evidence block verbatim. A test-first receipt-recognition assertion then failed with the expected `NameError: source_update_receipt_is_complete not defined`; no catalog writes occurred and the immediate owned-temp audit was zero. The verifier now accepts the completed receipt form and still rejects a pending section.
- Tantivy PR #3403 is open, non-draft, mergeable, and at head `dfdc8a8f55c346920b6e773f4c49255f7244b4b3`; it has one commit and two changed files. Its AVX-512F/POPCNT `filter_vec_in_place` uses an inclusive u32 range and compacts matching row IDs. Upstream reports 17.5–19.7% end-to-end and 2.06–2.43x isolated gains versus AVX2 on a Ryzen 9 7950X3D; its 25/25 tests, clippy, and nightly rustfmt pass are upstream evidence.
- Hatrie's closest owner is C015's AVX2 signed-int64 equality/inequality selection-mask helper (100,000 values: 39.0–42.0 µs/op versus 92.6–103.7 µs/op portable, zero allocations, Ryzen 9 5950X). The contracts differ, no non-test in-repo caller was found, and the current host has no AVX-512. No exact local AVX-512 attempt or failed candidate exists; C015's old string-loop rejection is unrelated.
- FTS-248 is held pending exact parity and matched same-workload AVX2/AVX-512 timing on capable hardware. FTS-012 and FTS-246 are adjacent bit-unpack/range-ID paths; CH-048/C015 and RPD-204/205 have distinct predicate/codec owners. No Hatrie implementation or behavior change ran.
- Final validation passed at FTS 248/248, 1,082 IDs, zero unmapped, 1,361 edges, 1,087 mechanisms (588 represented, 262 excluded, 237 held), zero unresolved and zero eligible. Immediate temporary inventories were empty. Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4847 is complete and CP4848 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4847 source-inventory validation — 2026-12-30", cleanup_done, end_marker="## CP4846 source-inventory validation — 2026-12-30"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4847 publication receipt and final validation")


def receipt_cp4848(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-30 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-30 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4848 — OpenSearch PR #24147 nested rewrite permit-sharing screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open, non-draft OpenSearch PR #24147 at head `b86add3fe6b501abc2f44a500970cd3bab176ee9`. It carries a counted parent search task through asynchronous rewrite callbacks and shares its permit only for a local, counted, non-cancelled parent in the same workload group and principal. The PR reports the nested same-scope 429 fixed while independent searches remain rejected; 27 admission unit tests and precommit pass upstream, but no comparative performance result is reported. Automated review notes a `getLocalTask`/`getTask` test-stub mismatch and possible transient-context propagation; a maintainer discusses context restoration. Hatrie has no rewrite callback or parent-task context; its nearest C231 controller APIs are opt-in, with no caller wiring them to a nested rewrite/parent-task path. SQL memory admission is separate. Existing C231 memory-admission timing is adjacent evidence at 2.35x base-controller latency and 2x bytes/allocations, not a #24147 measurement. Added FTS-249 as excluded because transfer would change nested admission behavior and has no matching local path. No Hatrie implementation, candidate parity test, or candidate benchmark ran. Catalog validation passed at FTS 249/249, 1,083 IDs, zero unmapped, 1,362 edges, 1,088 mechanisms (588 represented, 263 excluded, 237 held), zero unresolved, and zero eligible. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        if PENDING_CP4848 in goal_text:
            goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4848, done))
        else:
            goal_text = apply_edit(
                goal_text,
                Edit(
                    "GOAL_PROGRESS.md",
                    "section-replace",
                    "## CP4848 — OpenSearch PR #24147 nested rewrite permit-sharing screen",
                    done,
                    end_marker="## CP4849 — next distinct Redpanda or FTS/Tantivy source screen",
                ),
            )
    next_item = """## CP4849 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4849 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4848 source-inventory validation — 2026-12-30

- Baseline source-updater, FTS map/crosswalk, adoption, and benchmark-Markdown checks passed before edits at FTS 248/248, 1,082 IDs, zero unmapped, 1,361 edges, 1,087 mechanisms (588 represented, 262 excluded, 237 held), zero unresolved/eligible. After test-first assertions were added, the updater self-test failed as expected with `NameError: source_edits_cp4848 not defined` before writes. The immediate owned-temp audit was 0 and exact source-prefix scans were empty.
- A receipt refresh with an updated completion time first failed before writes because the helper only matched the pending progress section. The source and prior receipt remained intact; the helper now replaces an existing completed section too.
- The first receipt draft omitted the updater's failed-plan history and said tests had not run; before receipt publication, its template was corrected to preserve failure notes and distinguish catalog tests from candidate tests.
- A follow-up evidence-wording plan preview showed that insertion edits would duplicate the already-applied FTS-249, crosswalk, and adoption rows; the plan was not applied. Those edits now use idempotent line-set replacements and the focused self-test checks their operations.
- Diff review corrected two overstatements: the C231 wrapper does consume the controller API, but no caller wires it to a nested rewrite/task-parent path; source and catalog tests did run, while no Hatrie candidate parity test or candidate benchmark ran.
- OpenSearch PR #24147 remains open, non-draft, and mergeable at `b86add3fe6b501abc2f44a500970cd3bab176ee9`. It shares a counted parent permit across nested rewrite callbacks only for the same group and principal. Its upstream integration and 27 admission-unit results pass, but it reports no comparative timing. Automated review flags a local-task lookup mismatch in the test stub and possible async context propagation; the maintainer discusses callback-context restoration. No formal review or inline review thread is recorded.
- Hatrie has no query rewrite callback or task-parent context. The opt-in C231 workload controller APIs have no caller wiring them to nested rewrite/task-parent context, and SQL memory admission is a different query-level reservation. Prior C231 memory-admission timing is adjacent evidence (2.35x latency and 2x bytes/allocations versus basic admission), not a local attempt at nested permit sharing. No exact Hatrie attempt or matched timing exists.
- FTS-249 is excluded because transfer changes nested-search admission and has no matching Hatrie path. Final source, FTS/crosswalk, adoption, benchmark-Markdown, and eight adoption-test checks passed at FTS 249/249, 1,083 IDs, zero unmapped, 1,362 edges, 1,088 mechanisms (588 represented, 263 excluded, 237 held), zero unresolved, and zero eligible. Immediate owned-temp inventories and exact source-prefix scans were empty. Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4848 is complete and CP4849 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4848 source-inventory validation — 2026-12-30", cleanup_done, end_marker="## CP4847 source-inventory validation — 2026-12-30"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4848 publication receipt and final validation")


def receipt_cp4849(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-30 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-30 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4849 — Lucene PR #17215 live-document rank remapping screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open Lucene PR #17215 at head `d7f228d4a627ad5318c8197103f64323abced46e`. Its live-doc word-prefix ranks plus per-word popcount replace per-document merge DocMap values, skip map construction for contiguous delete runs, and retain a fallback for unsupported bitsets. Upstream's 33M-document, 27-segment Wikipedia results report 8.9–18.2% lower merge CPU and 86.0–91.8% less DocMap heap across 1–99% deletions; the initial no-deletion run reports a 7.3% CPU regression that was not consistently reproduced. OpenSearch shard split reports 5.9% lower CPU and 4.0% lower elapsed time; the PR reports `./gradlew check` passing. These are upstream numbers. Hatrie's adjacent `CompactMemory` path already remaps reusable in-memory backing slots from a bitmap, but does not merge persistent FTS segment document IDs. The same-owner `HATCACHE-MEMORY-COMPACTION-KNOWN-LIVE-REMAP-001` A/A closed on 2026-11-26 after five of six cells failed spread gates, including sparse and dense 100,000-slot cases. Do not retry the schedule unchanged. Added FTS-250 as held; reopen only after a materially different preregistered control method or controlled runtime passes stable controls, then exact parity before candidate timing. No exact Lucene-rank Hatrie attempt, local candidate timing, Go test, or implementation ran. Catalog validation passed at FTS 250/250, 1,084 IDs, zero unmapped, 1,363 edges, 1,089 mechanisms (588 represented, 263 excluded, 238 held), zero unresolved, and zero eligible. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        if PENDING_CP4849 in goal_text:
            goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4849, done))
        else:
            goal_text = apply_edit(
                goal_text,
                Edit(
                    "GOAL_PROGRESS.md",
                    "section-replace",
                    "## CP4849 — Lucene PR #17215 live-document rank remapping screen",
                    done,
                    end_marker="## CP4850 — next distinct Redpanda or FTS/Tantivy source screen",
                ),
            )
    next_item = """## CP4850 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4850 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4849 source-inventory validation — 2026-12-30

- The updater's CP4849 assertions and receipt fixture passed. A pre-implementation test-first failure (`NameError: source_edits_cp4849 not defined`) occurred before catalog writes; its immediate owned-temp audit was total 0 and the exact source-prefix scan was empty. The updater and receipt fixture use a temporary test directory that is removed on return.
- The first post-source-receipt updater verification failed before writes because `planned_files` tried to regenerate the replaced CP4848 cleanup section before checking the CP4849 receipt. Immediate owned-temp status was total 0 and remaining []. `planned_files` now recognizes the completed receipt first and skips only that cleanup path; the fixture verifies apply, receipt, and verification in order, and both the updater self-test and source verification pass.
- Refreshing the receipt with the later final-verification time first failed before writes because the goal updater searched only for the pending CP4849 checkbox. Immediate owned-temp status was total 0 and remaining []. The receipt now replaces an existing completed CP4849 section in place, and its fixture checks that refresh does not duplicate the section.
- Lucene #17215 uses live-doc rank counts for persistent segment-merge DocMaps. Hatrie's adjacent `CompactMemory` maps reusable in-memory backing slots. Upstream merge results report 8.9–18.2% lower CPU and 86.0–91.8% lower DocMap heap for 33M documents/27 segments at 1–99% deletes, plus an initial 7.3% no-delete CPU regression. No Hatrie candidate timing exists.
- The same-owner known-live-remap A/A is closed: five of six cells exceeded spread limits, including sparse and dense 100,000-slot cells. Candidate timing and production edits were skipped. Do not retry that schedule unchanged; require materially different stable controls or a controlled runtime before exact parity and timing.
- Final FTS/source/crosswalk/adoption and benchmark-Markdown validations passed at FTS 250/250, 1,084 IDs, zero unmapped, 1,363 edges, 1,089 mechanisms (588 represented, 263 excluded, 238 held), zero unresolved and zero eligible. Immediate owned-temp audit was zero and exact source-prefix scans were empty. No Go test or implementation ran.
- Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4849 is complete and CP4850 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4849 source-inventory validation — 2026-12-30", cleanup_done, end_marker="## CP4847 source-inventory validation — 2026-12-30"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4849 publication receipt and final validation")


def receipt_cp4850(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-30 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-30 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4850 — Tantivy PR #3205 computed-text aggregation memory accounting screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open, non-draft Tantivy PR #3205 at head `770008310034e6c27076f508bc2a1c9aea9c0256`. It accounts for request-owned computed-text term dictionary capacities and per-block growth under aggregation limits; its 2,000-term/1,024-byte regression expects `MemoryExceeded`, and the PR reports no comparative performance benchmark. Hatrie's grouped SQL uses existing dictionary codes; SQLMemoryAdmission is caller-reservation based, TypedTableMemoryBudget excludes query working memory, and MaxGroupMergeBytes only bounds the decoded spill-merge frontier. No matching per-source dynamic dictionary owner or caller exists. FTS-038 nested-bucket accounting and FTS-035 nested cardinality are adjacent, distinct mechanisms; CH-U26/CH-U24/C227/C231 have different ownership. Added FTS-251 as excluded because direct transfer would add resource-limit/error behavior rather than a behavior-preserving optimization. No exact Hatrie attempt, failed implementation, or matched timing exists. No Hatrie implementation, parity test, or candidate benchmark ran. Catalog validation passed at FTS 251/251, 1,085 IDs, zero unmapped, 1,364 edges, 1,090 mechanisms (588 represented, 264 excluded, 238 held), zero unresolved, and zero eligible. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        if PENDING_CP4850 in goal_text:
            goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4850, done))
        else:
            goal_text = apply_edit(
                goal_text,
                Edit(
                    "GOAL_PROGRESS.md",
                    "section-replace",
                    "## CP4850 — Tantivy PR #3205 computed-text aggregation memory accounting screen",
                    done,
                    end_marker="## CP4851 — next distinct Redpanda or FTS/Tantivy source screen",
                ),
            )
    next_item = """## CP4851 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4851 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4850 source-inventory validation — 2026-12-30

- Baseline source updater and catalog checks passed at FTS 250/250, 1,084 IDs, zero unmapped, 1,363 edges, and 1,089 mechanisms (588 represented, 263 excluded, 238 held), with zero unresolved/eligible. The first test-first updater run failed before writes with `NameError: source_edits_cp4850 not defined`; its immediate owned-temp audit was zero. The completed updater test and final catalog validators passed; immediate owned-temp status returned `remaining: []`.
- The first completed updater test exposed a receipt-order fixture error: verification ran after the receipt replaced CP4850's pending checklist anchor. Only the private temporary fixture changed; no repository catalog files were changed by that failed test. The progress edit was removed from the source stage; the revised apply/receipt/verify fixture passes.
- A subsequent self-test failed before catalog writes because a legacy CP4849 full-plan fixture replayed a 249-to-250 update against the current 251-row source map. Its immediate owned-temp audit was zero. The obsolete historical replay was removed; the CP4850 fixture now seeds pending progress and cleanup receipts and verifies the current update path.
- The first current-tree source verification failed before writes because the live CP4850 cleanup section did not exactly match the updater's pending block, leaving no CP4849 anchor. Its immediate owned-temp audit was zero; the pending block and live note are reconciled for the rerun.
- Tantivy PR #3205 is open, non-draft, and mergeable at head `770008310034e6c27076f508bc2a1c9aea9c0256`. It tracks computed-text dictionary memory in existing aggregation limits. Its 2,000-term/1,024-byte regression expects `MemoryExceeded`; it reports no comparative performance benchmark.
- Hatrie's grouped SQL uses pre-existing dictionary codes; caller-provided SQL reservation, persistent typed-table logical budget, and spill-merge frontier budget have different scopes. No matching per-source dynamic dictionary owner, exact local attempt, failed implementation, or matched timing exists. FTS-251 is excluded because direct transfer would add resource-limit and query-error behavior, not a behavior-preserving optimization. No Hatrie implementation, parity test, or candidate benchmark ran.
- Final FTS/source/crosswalk/adoption and benchmark-Markdown checks passed at FTS 251/251, 1,085 IDs, zero unmapped, 1,364 edges, 1,090 mechanisms (588 represented, 264 excluded, 238 held), zero unresolved, and zero eligible. Exact owned-temp audits were empty.
- Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4850 is complete and CP4851 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4850 source-inventory validation — 2026-12-30", cleanup_done, end_marker="## CP4847 source-inventory validation — 2026-12-30"))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4850 publication receipt and final validation")


def receipt_cp4851(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-30 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-30 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4851 — Tantivy PR #3331 block-wise u64 column encoding screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open, non-draft Tantivy PR #3331 at head `5042a68822fd0139b657b9355f8183c7f4fed0ca`. Its block iteration speeds u64 codec serialization and columnar merges upstream by 2.4–5.4x with identical merged sizes, while end-to-end builds are mostly within noise. Hatrie's `PackNumericColumns` is a transient SQL batch conversion with a distinct owner and no matching codec writer or merge path. FTS-056, FTS-223, FTS-012, RPD-204/205, and CH-U15/CH-32/CH-048/C247 are adjacent or different representations. No exact local attempt or matched timing exists; historical CH-U61/U62/U64 prerequisite failures are unrelated. Added FTS-252 as excluded for direct transfer. No Hatrie implementation, parity test, or candidate benchmark ran. Catalog validation passed at FTS 252/252, 1,086 IDs, zero unmapped, 1,365 edges, 1,091 mechanisms (588 represented, 265 excluded, 238 held), zero unresolved, and zero eligible. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        if PENDING_CP4851 in goal_text:
            goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4851, done))
        else:
            goal_text = apply_edit(
                goal_text,
                Edit(
                    "GOAL_PROGRESS.md",
                    "section-replace",
                    "## CP4851 — Tantivy PR #3331 block-wise u64 column encoding screen",
                    done,
                    end_marker="## CP4852 — next distinct Redpanda or FTS/Tantivy source screen",
                ),
            )
    next_item = """## CP4852 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4852 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = CP4851_CLEANUP_PENDING.replace(
        "- Final catalog and benchmark-Markdown validation, exact temp cleanup, publication, and completion receipt remain pending.",
        f"- Final FTS/source/crosswalk/adoption and benchmark-Markdown validation passed at FTS 252/252, 1,086 IDs, zero unmapped, 1,365 edges, 1,091 mechanisms (588 represented, 265 excluded, 238 held), zero unresolved, and zero eligible. Immediate owned-temp audits returned total 0 and remaining []. No Hatrie code, candidate parity test, or candidate benchmark ran.\n- Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4851 is complete and CP4852 remains open.",
    )
    cleanup_text = apply_edit(
        cleanup_text,
        Edit(
            "TMP_TEST_CLEANUP_20261010.md",
            "section-replace",
            "## CP4851 source-inventory validation — 2026-12-30",
            cleanup_done,
            end_marker="## CP4847 source-inventory validation — 2026-12-30",
        ),
    )

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4851 publication receipt and final validation")


def receipt_cp4852(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-30 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-30 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4852 — Tantivy PR #3077 whole-column aggregate metadata screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open draft Tantivy PR #3077 at head `3851e1cf2e4776b41e0f0dc850805bc6fa05d5bf`; it proposes using whole-column statistics to avoid scans for min/max/count and reports no comparative performance result. Upstream review flags NaN min/max correctness and duplicate scorer construction on filtered queries. Hatrie's existing `executeSQLColumnarNumericAggregate` already uses complete segment metadata for unfiltered COUNT(*), MIN, and MAX, with focused NULL, invalid/non-finite metadata, filter, empty, and LIMIT parity coverage. Added FTS-253 as represented. The 100,000-row MIN/MAX benchmark's five-sample medians were 4,133,465 ns/op for row scan and 11,477 ns/op for metadata (~360.2x), with 23 allocs/op each; max/min spreads were 14.8% and 12.5%, above the 5% stability gate, so this is descriptive only and does not qualify a new candidate. COUNT was not benchmarked. No Hatrie code, contract, or behavior changed. Final catalog validation passed at FTS 253/253, 1,087 IDs, zero unmapped, 1,366 edges, 1,092 mechanisms (589 represented, 265 excluded, 238 held), zero unresolved, and zero eligible. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        if PENDING_CP4852 in goal_text:
            goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4852, done))
        else:
            goal_text = apply_edit(
                goal_text,
                Edit(
                    "GOAL_PROGRESS.md",
                    "section-replace",
                    "## CP4852 — Tantivy PR #3077 whole-column aggregate metadata screen",
                    done,
                    end_marker="## CP4853 — next distinct Redpanda or FTS/Tantivy source screen",
                ),
            )
    next_item = """## CP4853 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4853 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = CP4852_CLEANUP_PENDING.replace(
        "- Final source/crosswalk/adoption and benchmark-Markdown validation, exact temp cleanup, publication, and completion receipt remain pending.",
        f"- Final FTS/source/crosswalk/adoption and benchmark-Markdown validation passed at FTS 253/253, 1,087 IDs, zero unmapped, 1,366 edges, 1,092 mechanisms (589 represented, 265 excluded, 238 held), zero unresolved, and zero eligible. Immediate owned-temp audits returned total 0 and `remaining: []`. The MIN/MAX benchmark remained descriptive because both sample spreads exceeded 5%. No Hatrie code, candidate parity test, or production behavior changed.\n- Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4852 is complete and CP4853 remains open.",
    )
    cleanup_text = apply_edit(
        cleanup_text,
        Edit(
            "TMP_TEST_CLEANUP_20261010.md",
            "section-replace",
            "## CP4852 source-inventory validation — 2026-12-30",
            cleanup_done,
            end_marker="## CP4847 source-inventory validation — 2026-12-30",
        ),
    )

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4852 publication receipt and final validation")


def receipt_cp4854(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-30 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-30 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4854 — Lucene PR #17024 lazy postings-enum buffers screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open, non-draft Lucene PR #17024 at head `4a9b2bfa03f9bb8e8d4252d5fd8ade0a37d9827a`; it lazily allocates the dense `FixedBitSet` only for bitset-coded postings blocks and shares a read-only all-ones frequency buffer when frequencies are unused. Its JMH results report 30.9–45.9% lower keyword-sort latency, 8.2–28.9% lower 64-ID-OR latency, 14.1–56.6% fewer allocations in selected workloads, and a 1.9–3.8% dense-single-term latency regression; follow-up luceneutil runs report 9.4% and 11.7% more `HighTermTitleSort` QPS. Hatrie's `TokenPostingsIndex` stores in-memory Roaring bitmaps and has no segment `BlockPostingsEnum`, per-enum frequency buffer, or keyword-sort collector; the sole non-test in-repository constructor call is inside `NewTokenPostingsIndexWithPhrases`, with no higher-level application call site found. FTS-039 and FTS-214 are adjacent but distinct, and FTS-039's unstable A/A is not evidence for this mechanism. Added FTS-254 as excluded for direct transfer. No exact local attempt or matched Hatrie timing exists. No Hatrie code, contract, behavior, parity test, or candidate benchmark changed. Final validation passed at FTS 254/254, 1,088 IDs, zero unmapped, 1,367 edges, 1,093 mechanisms (589 represented, 266 excluded, 238 held), zero unresolved, and zero eligible. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        if PENDING_CP4854 in goal_text:
            goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4854, done))
        else:
            goal_text = apply_edit(
                goal_text,
                Edit(
                    "GOAL_PROGRESS.md",
                    "section-replace",
                    "## CP4854 — next distinct Redpanda or FTS/Tantivy source screen",
                    done,
                    end_marker="## CP4855 — next distinct Redpanda or FTS/Tantivy source screen",
                ),
            )
    next_item = """## CP4855 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4855 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = CP4854_CLEANUP_PENDING.replace(
        "- Final catalog validation, exact temp cleanup, source commit publication, and completion receipt remain pending.",
        f"- Final FTS/source/crosswalk/adoption and benchmark-Markdown validation passed at FTS 254/254, 1,088 IDs, zero unmapped, 1,367 edges, 1,093 mechanisms (589 represented, 266 excluded, 238 held), zero unresolved, and zero eligible. Immediate owned-temp audits returned total 0 and `remaining: []`; exact `hatrie-fts-source-*` scans were empty. No Hatrie code, contract, behavior, parity test, or candidate benchmark changed.\n- Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4854 is complete and CP4855 remains open.",
    )
    cleanup_text = apply_edit(
        cleanup_text,
        Edit(
            "TMP_TEST_CLEANUP_20261010.md",
            "section-replace",
            "## CP4854 source-inventory validation — 2026-12-30",
            cleanup_done,
            end_marker="## CP4853 source-inventory validation — 2026-12-30",
        ),
    )

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4854 publication receipt and final validation")


def receipt_cp4855(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-30 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-30 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4855 — Meilisearch PR #6807 lazy Roaring materialization screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened saved Meilisearch PR #6807 metadata at head `4cce3b26c525778d0638451e36306947620b0c7b`, covering lazy serialized-byte/materialized-Roaring query-cache entries, cardinality without full decode, and bitmap intersection against a supplied universe. A fresh API refresh failed to connect, so the saved head/status were not revalidated; the PR body has no numeric benchmark result and its six linked reports were inaccessible. Saved review threads question cache-entry use and clone overhead. Hatrie's SQLQueryConditionCache is a different row-position cache. HatCache snapshot and LevelDB restore do eagerly materialize Roaring values via `applySnapshotEntryLocked` and `newRoaringBitmapDataFromSnapshot`, making cold restore a possible but distinct owner. Added FTS-255 as held for a separate restore-time screen pending evidence of unused restored bitmaps, a matched baseline, exact parity, and unchanged load-time corruption rejection. No exact Hatrie attempt or matched timing exists. No Hatrie code, contract, behavior, parity test, or candidate benchmark changed. Final validation passed at FTS 255/255, 1,089 IDs, zero unmapped, 1,368 edges, 1,094 mechanisms (589 represented, 266 excluded, 239 held), zero unresolved, and zero eligible. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        if PENDING_CP4855 in goal_text:
            goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4855, done))
        else:
            goal_text = apply_edit(
                goal_text,
                Edit(
                    "GOAL_PROGRESS.md",
                    "section-replace",
                    "## CP4855 — next distinct Redpanda or FTS/Tantivy source screen",
                    done,
                    end_marker="## CP4856 — next distinct Redpanda or FTS/Tantivy source screen",
                ),
            )
    next_item = """## CP4856 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4856 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = CP4855_CLEANUP_PENDING.replace(
        "- Final catalog and benchmark-Markdown validation, exact temp cleanup, publication, and completion receipt remain pending.",
        f"- Final FTS/source/crosswalk/adoption and benchmark-Markdown validation passed at FTS 255/255, 1,089 IDs, zero unmapped, 1,368 edges, 1,094 mechanisms (589 represented, 266 excluded, 239 held), zero unresolved, and zero eligible. Immediate owned-temp audits returned total 0 and `remaining: []`; exact `hatrie-fts-source-*` scans were empty. No Hatrie implementation, behavior, parity test, or candidate timing ran.\n- Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4855 is complete and CP4856 remains open.",
    )
    cleanup_text = apply_edit(
        cleanup_text,
        Edit(
            "TMP_TEST_CLEANUP_20261010.md",
            "section-replace",
            "## CP4855 source-inventory validation — 2026-12-30",
            cleanup_done,
            end_marker="## CP4854 source-inventory validation — 2026-12-30",
        ),
    )

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4855 publication receipt and final validation")


def receipt_cp4857(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-30 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-30 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4857 — Tantivy PR #3402 updated column-block screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Refreshed existing FTS-244 using open draft Tantivy PR #3402 at head `379b02949773a0d53691fb16b1d84d17618e8047`. Its typed full/optional/multivalued block and `LoadedValues` results reuse buffers and count missing values per block for selected metrics; `ValueSource::load_block` changes signature upstream. The 336-benchmark best-of-three alternating comparison reports -3.7% overall, but five follow-up alternating runs confirmed `terms_zipf_1000_with_histogram` regressions around +7% full and +4% multivalue. Hatrie's `ColumnarBatch.Value` and SQL aggregate/group paths remain per-row with NULL handling; no matching typed block accessor exists. FTS-253's whole-column aggregate metadata is distinct. No exact FTS-244 local attempt or matched Hatrie timing exists. Kept FTS-244 held pending a profiled caller, exact NULL/aggregate parity, and stable matched controls. No Hatrie API, behavior, contract, parity test, or candidate benchmark changed. Final validation passed at FTS 255/255, 1,090 IDs, zero unmapped, 1,369 edges, 1,094 mechanisms (589 represented, 266 excluded, 239 held), zero unresolved, and zero eligible. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4857, done))
    next_item = """## CP4858 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record current source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4858 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = CP4857_CLEANUP_PENDING.replace(
        "- Source commit publication and completion receipt remain pending.",
        f"- Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4857 is complete and CP4858 remains open.",
    )
    cleanup_text = apply_edit(
        cleanup_text,
        Edit(
            "TMP_TEST_CLEANUP_20261010.md",
            "section-replace",
            "## CP4857 source-inventory validation — 2026-12-30",
            cleanup_done,
            end_marker="## CP4856 source-inventory validation — 2026-12-30",
        ),
    )

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4857 publication receipt and final validation")


def receipt_cp4858(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-30 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-30 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4858 — Lucene PR #17219 sorted-set ordinal screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open non-draft Lucene PR #17219, which defers `SortedSetDocValues.nextOrd()` until the consumer needs values, avoiding a buffer and merge-time global-ordinal mapping. Four interleaved JDK 25 rounds report -23.6% merge CPU on `Date.sortedset`, -17.7% flush CPU, and -4.4% on all 24 DocValues fields; these are Lucene results. Hatrie has no persistent multi-valued sorted-set writer; the nearest `MergeColumnarParts` owner is called only by tests, while `TypedTable.EncodeRepeatedStrings` is an in-memory layout step. The focused vertical-merge test passed and its immediate temp audit returned zero. Excluded FTS-256 from direct transfer; no exact Hatrie attempt or matched timing exists. Final validation passed at FTS 256/256, 1,091 IDs, zero unmapped, 1,370 edges, 1,095 mechanisms (589 represented, 267 excluded, 239 held), zero unresolved, and zero eligible. No Hatrie code, API, contract, or behavior changed. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4858, done))
    next_item = """## CP4859 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record current source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4859 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = CP4858_CLEANUP_PENDING.replace(
        "- Final source/catalog validation and publication receipt remain pending.",
        f"- Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4858 is complete and CP4859 remains open.",
    )
    cleanup_text = apply_edit(
        cleanup_text,
        Edit(
            "TMP_TEST_CLEANUP_20261010.md",
            "section-replace",
            "## CP4858 source-inventory validation — 2026-12-30",
            cleanup_done,
            end_marker="## CP4857 source-inventory validation — 2026-12-30",
        ),
    )

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4858 publication receipt and final validation")


def receipt_cp4859(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-30 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-30 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4859 — Meilisearch PR #6770 unchanged-vocabulary word-FST screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open non-draft Meilisearch PR #6770 at head `2325f065bfb2ab6dc383cd570c4df838d0bb0513`. It skips rebuilding the word FST when vocabulary delta is empty while still updating prefix document IDs. The PR adds two tests but reports no comparative benchmark or test-run result. Hatrie's `TokenPostingsIndex.Upsert` is row-local and already returns for identical normalized row state; there is no persistent FST rebuild stage or higher-level production caller. FTS-257 is excluded. The existing token-postings test passed in 0.53s and all catalog/Markdown gates passed at FTS 257/257, 1,092 IDs, zero unmapped, 1,371 edges, 1,096 mechanisms (589 represented, 268 excluded, 239 held), zero unresolved, and zero eligible. No Hatrie code, API, contract, behavior, or candidate benchmark changed. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4859, done))
    next_item = """## CP4860 — next distinct Redpanda or leading FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record current source status, Hatrie owner/caller, overlap, prior attempts, performance evidence, and exclusions before considering implementation."""
    if "## CP4860 — next distinct Redpanda or leading FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = CP4859_CLEANUP_PENDING.replace(
        "- Final catalog validation and publication receipt remain pending.",
        f"- Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4859 is complete and CP4860 remains open.",
    )
    cleanup_text = apply_edit(
        cleanup_text,
        Edit(
            "TMP_TEST_CLEANUP_20261010.md",
            "section-replace",
            "## CP4859 source-inventory validation — 2026-12-30",
            cleanup_done,
            end_marker="## CP4858 source-inventory validation — 2026-12-30",
        ),
    )

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4859 publication receipt and final validation")


def receipt_cp4860(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-30 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-30 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4860 — Tantivy PR #3292 terms-bucket key tie-break screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open non-draft Tantivy PR #3292 at head `e739e52c3aaa0be04ad50f33f8493ddd88149530`. It sorts equal-count/equal-metric terms buckets by ascending key before pruning so shard merge order cannot change selected results; regression tests cover reversed merges and cutoff/missing-value boundaries. The PR reports no comparative performance measurement. Hatrie has flat SQL grouping and row-set token postings but no terms-facet or nested bucket collector; the tie-break changes visible ordering, so FTS-258 is excluded. `test-ch042-columnar-dictionary-group` and `test-ch025-token-postings` passed; no equivalent Hatrie parity case or candidate timing exists. Catalog and Markdown validation passed at FTS 258/258, 1,093 IDs, zero unmapped, 1,372 edges, 1,097 mechanisms (589 represented, 269 excluded, 239 held), zero unresolved, and zero eligible. No Hatrie code, contract, or behavior changed. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4860, done))
    next_item = """## CP4861 — next distinct Redpanda or leading FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record current source status, Hatrie owner/caller, overlap, prior attempts, performance evidence, and exclusions before considering implementation."""
    if "## CP4861 — next distinct Redpanda or leading FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = CP4860_CLEANUP_PENDING.replace(
        "- Final catalog validation and publication receipt remain pending.",
        f"- Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4860 is complete and CP4861 remains open.",
    )
    cleanup_text = apply_edit(
        cleanup_text,
        Edit(
            "TMP_TEST_CLEANUP_20261010.md",
            "section-replace",
            "## CP4860 source-inventory validation — 2026-12-30",
            cleanup_done,
            end_marker="## CP4859 source-inventory validation — 2026-12-30",
        ),
    )

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4860 publication receipt and final validation")


def receipt_cp5217(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"(?:2026-12-31|2027-01-01) (?:[01][0-9]|2[0-3]):[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-31 or 2027-01-01 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        f"- [x] {completed_at} ({elapsed_display}) CP5217 — Refreshed existing FTS-244 from open, non-draft Tantivy PR #3402 at head `b425012048f577b4bef60ec9c70182c242e6011c`. Its typed block results and per-block missing counts report -4.6% across 364 upstream benchmarks (-4.3% by medians), with confirmed +8% full extended-stats and +4% full terms-with-histogram medians. The PR changes the upstream `load_block` signature and changes `value_count` with missing for Text/IP; Hatrie preserves its existing contract and per-row NULL behavior. `ColumnarBatch.Value` remains the SQL aggregate/group owner, and FTS-253 whole-column metadata is distinct. No matching typed block accessor, profiled hot caller, exact local attempt/failure, or matched Hatrie timing exists. Kept FTS-244 held pending a named caller, exact NULL/count/aggregate parity, and stable matched controls. No Hatrie code, behavior, contract, parity test, or candidate benchmark changed. Final validation passed at FTS 262/262, 1,099 IDs, zero unmapped, 1,379 edges, 1,103 mechanisms (590 represented, 270 excluded, 243 held), and zero eligible. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP5217, done))
    next_item = "- [ ] CP5218 — Screen the next distinct current Redpanda or FTS/Tantivy production mechanism; reconcile source status, local ownership, overlap, prior failures, and evidence before considering implementation."
    if "CP5218 — Screen the next distinct current Redpanda or FTS/Tantivy production mechanism" not in goal_text:
        goal_text = goal_text.rstrip() + "\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = CP5217_CLEANUP_PENDING.replace(
        "Only the publication receipt remains pending.",
        f"Final catalog validation passed at 1,099 IDs, zero unmapped, 1,379 edges, 1,103 mechanisms (590 represented, 270 excluded, 243 held), and zero eligible. Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP5217 is complete and CP5218 remains open.",
    )
    cleanup_text = apply_edit(
        cleanup_text,
        Edit(
            "TMP_TEST_CLEANUP_20261010.md",
            "section-replace",
            "## CP5217 source-inventory validation — 2026-12-31",
            cleanup_done,
            end_marker="## CP4860 source-inventory validation — 2026-12-30",
        ),
    )

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP5217 publication receipt and final validation")


def self_test_cp5217_receipt() -> None:
    global ROOT
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-cp5217-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        heading = "## CP5217 — Tantivy PR #3402 current column-block screen"
        goal_seed = f"{heading}\n\n{PENDING_CP5217}\n\n## Remaining gated optimization tasks — 2026-12-31\n"
        cleanup_seed = CP5217_CLEANUP_PENDING + "\n## CP4860 source-inventory validation — 2026-12-30\n"
        atomic_write(fixture_root / "GOAL_PROGRESS.md", goal_seed.encode("utf-8"), 0o600)
        atomic_write(fixture_root / "TMP_TEST_CLEANUP_20261010.md", cleanup_seed.encode("utf-8"), 0o600)
        original_root = ROOT
        ROOT = fixture_root
        try:
            receipt_cp5217("abcdef1234567890", "2027-01-01 04:58", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if goal_result.count(heading) != 1 or "Refreshed existing FTS-244 from open, non-draft Tantivy PR #3402" not in goal_result:
                raise AssertionError("CP5217 receipt did not preserve exactly one checkpoint heading")
            if "CP5218 — Screen the next distinct current Redpanda or FTS/Tantivy production mechanism" not in goal_result:
                raise AssertionError("CP5218 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "CP5217 is complete and CP5218 remains open" not in cleanup_result:
                raise AssertionError("CP5217 cleanup receipt self-test failed")
            if ". - Final catalog validation" in cleanup_result:
                raise AssertionError("CP5217 cleanup receipt bullet formatting self-test failed")
        finally:
            ROOT = original_root
    print("CP5217 receipt self-test: passed")


def receipt_cp5218(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2027-01-01 (?:[01][0-9]|2[0-3]):[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2027-01-01 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        f"- [x] {completed_at} ({elapsed_display}) CP5218 refreshed existing FTS-061 from open, non-draft Tantivy PR #3406 at head `b923a4feef6b52caf87405c02b277d27a6f3990c` (two commits, 11 files, +610/-96). The PR implements SSTable v4 common-prefix term blocks and min-plus-bitwidth `TermInfo` columns with v2/v3 read compatibility; focused test commands are checked, CI remains unchecked, and no comparative benchmark is reported. The older #3309 file-size figures are issue results, not PR measurements. Hatrie has no owned term-block format or production caller; `pebble_generation.go` delegates SSTable writing to Pebble. No exact local attempt, failure, or matched timing exists. FTS-061 remains excluded; FTS-056 and whole-column dictionary results are adjacent but distinct. No ID, Hatrie code, API, contract, or behavior changed. Final validation passed at FTS 262/262, 1,099 IDs, zero unmapped, 1,379 edges, 1,103 mechanisms (590 represented, 270 excluded, 243 held), and zero eligible. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP5218, done))
    next_item = """## CP5219 — next distinct current Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed production mechanism; reconcile current source status, Hatrie ownership and callers, cross-catalog overlap, prior failures, and performance evidence before considering implementation."""
    if "## CP5219 — next distinct current Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = CP5218_CLEANUP_PENDING.replace(
        "- Baseline is complete. Post-edit updater and catalog checks, publication receipt, and final Git verification remain pending.",
        f"- Post-edit updater self-test and source-update verification passed; FTS, crosswalk, adoption, inspiration, and benchmark Markdown gates passed at FTS 262/262, 1,099 IDs, zero unmapped, 1,379 edges, 1,103 mechanisms (590 represented, 270 excluded, 243 held), zero eligible. Owned-temp audits returned total 0 and `remaining: []`. Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP5218 is complete and CP5219 remains open.",
    )
    cleanup_text = apply_edit(
        cleanup_text,
        Edit(
            "TMP_TEST_CLEANUP_20261010.md",
            "section-replace",
            "## CP5218 source-inventory validation — 2027-01-01",
            cleanup_done,
            end_marker="## CP5217 source-inventory validation — 2026-12-31",
        ),
    )

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP5218 publication receipt and final validation")


def receipt_cp5219(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2027-01-01 (?:[01][0-9]|2[0-3]):[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2027-01-01 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        f"- [x] {completed_at} ({elapsed_display}) CP5219 refreshed existing FTS-057 from open draft Tantivy PR #3408 at head `9d3b883b41c5291893b48f858b50415955cac0f8`. It adds RLE DenseUuid group/run storage for interleaved sort and merge remapping. The PR body reports eight focused and 1,369 library tests, but current-head workflow #52950654528 failed stable compilation and `test-all` with E0308 at `term_weight.rs:129`; `test-none` and `test-quickwit` were cancelled. No comparative benchmark is reported. Hatrie has no segment-backed generated-ID or interleaved sort/merge owner; generated ranking ties would change its established row-ID tie order. No exact local attempt or matched timing; CH-U48 WAND A/A is unrelated. FTS-057 remains excluded; no source ID, Hatrie code, API, contract, or behavior changed. Final validation passed at FTS 262/262, 1,099 IDs, zero unmapped, 1,379 edges, 1,103 mechanisms (590 represented, 270 excluded, 243 held), and zero eligible. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP5219, done))
    next_item = """## CP5220 — next distinct current Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed production mechanism; reconcile current source status, Hatrie ownership and callers, cross-catalog overlap, prior failures, and performance evidence before considering implementation."""
    if "## CP5220 — next distinct current Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = CP5219_CLEANUP_PENDING.replace(
        "- Post-edit updater and full catalog gates passed at 2027-01-01 10:41 SGT in 6.99 seconds; immediate owned-temp audits after each target returned total 0 and `remaining: []`. Source publication and completion receipt remain pending.",
        f"- Post-edit updater self-test and source-update verification passed; FTS, crosswalk, adoption, inspiration, and benchmark Markdown gates passed at FTS 262/262, 1,099 IDs, zero unmapped, 1,379 edges, 1,103 mechanisms (590 represented, 270 excluded, 243 held), and zero eligible. Owned-temp audits returned total 0 and `remaining: []`. Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP5219 is complete and CP5220 remains open.",
    )
    cleanup_text = apply_edit(
        cleanup_text,
        Edit(
            "TMP_TEST_CLEANUP_20261010.md",
            "section-replace",
            "## CP5219 source-inventory validation — 2027-01-01",
            cleanup_done,
            end_marker="## CP5218 source-inventory validation — 2027-01-01",
        ),
    )

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP5219 publication receipt and final validation")


def self_test_cp5219_receipt() -> None:
    global ROOT
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-cp5219-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write(
            fixture_root / "GOAL_PROGRESS.md",
            f"{CP5219_HEADING}\n\n{PENDING_CP5219}\n".encode("utf-8"),
            0o600,
        )
        cleanup_fixture = CP5219_CLEANUP_PENDING + "\n\n## CP5218 source-inventory validation — 2027-01-01\nolder receipt\n"
        atomic_write(fixture_root / "TMP_TEST_CLEANUP_20261010.md", cleanup_fixture.encode("utf-8"), 0o600)
        original_root = ROOT
        ROOT = fixture_root
        try:
            receipt_cp5219("abcdef1234567890", "2027-01-01 10:30", "0:08")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "CP5219 refreshed existing FTS-057" not in goal_result or "CP5220 — next distinct" not in goal_result:
                raise AssertionError("CP5219 receipt completion or handoff failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "CP5219 is complete and CP5220 remains open" not in cleanup_result:
                raise AssertionError("CP5219 cleanup receipt self-test failed")
            if not source_update_receipt_is_complete(cleanup_result, "cp5219"):
                raise AssertionError("CP5219 completed receipt recognition failed")
            if source_update_receipt_is_complete(CP5219_CLEANUP_PENDING, "cp5219"):
                raise AssertionError("CP5219 pending cleanup was mistaken for a completed receipt")
        finally:
            ROOT = original_root
    print("CP5219 receipt self-test: passed")


def self_test_cp5218_receipt() -> None:
    global ROOT
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-cp5218-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        goal_seed = f"{CP5218_HEADING}\n\n{PENDING_CP5218}\n"
        atomic_write(fixture_root / "GOAL_PROGRESS.md", goal_seed.encode("utf-8"), 0o600)
        cleanup_fixture = CP5218_CLEANUP_PENDING + "\n\n## CP5217 source-inventory validation — 2026-12-31\nolder receipt\n"
        atomic_write(fixture_root / "TMP_TEST_CLEANUP_20261010.md", cleanup_fixture.encode("utf-8"), 0o600)
        original_root = ROOT
        ROOT = fixture_root
        try:
            receipt_cp5218("abcdef1234567890", "2027-01-01 05:30", "0:08")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            heading = "## CP5218 — Tantivy PR #3406 refresh of existing FTS-061 — 2027-01-01"
            if goal_result.count(heading) != 1 or "refreshed existing FTS-061" not in goal_result:
                raise AssertionError("CP5218 receipt did not preserve exactly one checkpoint heading")
            if "CP5219 — next distinct current Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP5219 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "CP5218 is complete and CP5219 remains open" not in cleanup_result:
                raise AssertionError("CP5218 cleanup receipt self-test failed")
            if not source_update_receipt_is_complete(cleanup_result, "cp5218"):
                raise AssertionError("CP5218 completed receipt recognition self-test failed")
            if source_update_receipt_is_complete(CP5218_CLEANUP_PENDING, "cp5218"):
                raise AssertionError("CP5218 pending cleanup was mistaken for a completed receipt")
        finally:
            ROOT = original_root
    print("CP5218 receipt self-test: passed")


def self_test() -> None:
    global ROOT
    cp4814_edits = source_edits_cp4814("2026-12-29 16:15")
    has_cp4814_row = any(
        edit.path == "FTS_PRODUCT_IDEAS.md"
        and edit.operation == "insert-after"
        and "FTS-230" in edit.replacement
        for edit in cp4814_edits
    )
    if not has_cp4814_row:
        raise AssertionError("CP4814 source-update dispatch self-test failed")
    cp4820_edits = source_edits_cp4820("2026-12-29 16:20")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" for edit in cp4820_edits):
        raise AssertionError("CP4820 benchmark source screen self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4820" in edit.replacement for edit in cp4820_edits):
        raise AssertionError("CP4820 Makefile default self-test failed")
    cp4821_edits = source_edits_cp4821("2026-12-29 16:35")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "line-set" and "FTS-030" in edit.replacement for edit in cp4821_edits):
        raise AssertionError("CP4821 FTS-030 crosswalk self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "insert-after" and "Redpanda PRs" in edit.replacement for edit in cp4821_edits):
        raise AssertionError("CP4821 source-inventory boundary self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4821" in edit.replacement for edit in cp4821_edits):
        raise AssertionError("CP4821 Makefile default self-test failed")
    cp4823_edits = source_edits_cp4823("2026-12-29 17:59")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and "FTS-234" in edit.replacement for edit in cp4823_edits):
        raise AssertionError("CP4823 source-row self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "1,067 unique IDs" in edit.replacement for edit in cp4823_edits):
        raise AssertionError("CP4823 adoption-snapshot self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4823" in edit.replacement for edit in cp4823_edits):
        raise AssertionError("CP4823 Makefile default self-test failed")
    cp4824_edits = source_edits_cp4824("2026-12-29 18:20")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "line-set" and "FTS-221" in edit.replacement and "#3245" in edit.replacement for edit in cp4824_edits):
        raise AssertionError("CP4824 existing FTS-221 update self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "line-set" and "FTS-221" in edit.replacement for edit in cp4824_edits):
        raise AssertionError("CP4824 FTS-221 crosswalk self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "1,067 unique IDs" in edit.replacement and "CP4824 refreshes existing FTS-221" in edit.replacement for edit in cp4824_edits):
        raise AssertionError("CP4824 adoption snapshot self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "unresolved" in edit.replacement for edit in cp4824_edits):
        raise AssertionError("CP4824 review-evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4824" in edit.replacement for edit in cp4824_edits):
        raise AssertionError("CP4824 Makefile default self-test failed")
    cp4825_edits = source_edits_cp4825("2026-12-29 18:36")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and "FTS-235" in edit.replacement and "#3215" in edit.replacement for edit in cp4825_edits):
        raise AssertionError("CP4825 FTS-235 row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "insert-after" and "FTS-235" in edit.replacement for edit in cp4825_edits):
        raise AssertionError("CP4825 source crosswalk self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "1,068 unique IDs" in edit.replacement and "251 excluded" in edit.replacement for edit in cp4825_edits):
        raise AssertionError("CP4825 adoption snapshot self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "unresolved" in edit.replacement for edit in cp4825_edits):
        raise AssertionError("CP4825 benchmark evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4825" in edit.replacement for edit in cp4825_edits):
        raise AssertionError("CP4825 Makefile default self-test failed")
    cp4827_edits = source_edits_cp4827("2026-12-29 18:52")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and "FTS-236" in edit.replacement and "#3383" in edit.replacement for edit in cp4827_edits):
        raise AssertionError("CP4827 FTS-236 row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "insert-after" and "FTS-236" in edit.replacement for edit in cp4827_edits):
        raise AssertionError("CP4827 source crosswalk self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "1,069 unique IDs" in edit.replacement and "588 represented" in edit.replacement for edit in cp4827_edits):
        raise AssertionError("CP4827 adoption snapshot self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "opstamp" in edit.replacement for edit in cp4827_edits):
        raise AssertionError("CP4827 benchmark evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4827" in edit.replacement for edit in cp4827_edits):
        raise AssertionError("CP4827 Makefile default self-test failed")
    cp4828_edits = source_edits_cp4828("2026-12-29 19:11")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and "FTS-237" in edit.replacement and "#3371" in edit.replacement for edit in cp4828_edits):
        raise AssertionError("CP4828 FTS-237 row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "insert-after" and "FTS-237" in edit.replacement for edit in cp4828_edits):
        raise AssertionError("CP4828 source crosswalk self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "1,070 unique IDs" in edit.replacement and "252 excluded" in edit.replacement for edit in cp4828_edits):
        raise AssertionError("CP4828 adoption snapshot self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "ExistsQuery" in edit.replacement for edit in cp4828_edits):
        raise AssertionError("CP4828 benchmark evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4828" in edit.replacement for edit in cp4828_edits):
        raise AssertionError("CP4828 Makefile default self-test failed")
    cp4829_edits = source_edits_cp4829("2026-12-29 19:30")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and "FTS-238" in edit.replacement and "#3367" in edit.replacement for edit in cp4829_edits):
        raise AssertionError("CP4829 FTS-238 row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "insert-after" and "FTS-238" in edit.replacement for edit in cp4829_edits):
        raise AssertionError("CP4829 source crosswalk self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "1,071 unique IDs" in edit.replacement and "253 excluded" in edit.replacement for edit in cp4829_edits):
        raise AssertionError("CP4829 adoption snapshot self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "sync" in edit.replacement for edit in cp4829_edits):
        raise AssertionError("CP4829 benchmark evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4829" in edit.replacement for edit in cp4829_edits):
        raise AssertionError("CP4829 Makefile default self-test failed")
    cp4830_edits = source_edits_cp4830("2026-12-29 20:00")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "line-set" and "FTS-012" in edit.replacement and "#3336" in edit.replacement for edit in cp4830_edits):
        raise AssertionError("CP4830 existing FTS-012 row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "line-set" and "FTS-012" in edit.replacement and "RPD-205" in edit.replacement for edit in cp4830_edits):
        raise AssertionError("CP4830 FTS-012 crosswalk self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and edit.operation == "line-set" and "packed-field-unpacking" in edit.replacement and "CP4830" in edit.replacement for edit in cp4830_edits):
        raise AssertionError("CP4830 adoption-row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "line-replace" and "without adding an ID" in edit.replacement for edit in cp4830_edits):
        raise AssertionError("CP4830 catalog-count self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "BitUnpacker::get_range" in edit.replacement for edit in cp4830_edits):
        raise AssertionError("CP4830 source benchmark evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4830" in edit.replacement for edit in cp4830_edits):
        raise AssertionError("CP4830 Makefile default self-test failed")
    cp4831_edits = source_edits_cp4831("2026-12-29 20:40")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and "FTS-239" in edit.replacement and "#3397" in edit.replacement for edit in cp4831_edits):
        raise AssertionError("CP4831 FTS-239 row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "insert-after" and "FTS-239" in edit.replacement for edit in cp4831_edits):
        raise AssertionError("CP4831 source crosswalk self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "overlapping-range-bucket-aggregation" in edit.replacement and "CP4831" in edit.replacement for edit in cp4831_edits):
        raise AssertionError("CP4831 adoption row self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "1,072 unique IDs" in edit.replacement and "254 excluded" in edit.replacement for edit in cp4831_edits):
        raise AssertionError("CP4831 catalog-count self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "overlapping range buckets" in edit.replacement for edit in cp4831_edits):
        raise AssertionError("CP4831 source benchmark evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4831" in edit.replacement for edit in cp4831_edits):
        raise AssertionError("CP4831 Makefile default self-test failed")
    cp4833_edits = source_edits_cp4833("2026-12-29 21:30")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and "FTS-240" in edit.replacement and "#16843" in edit.replacement for edit in cp4833_edits):
        raise AssertionError("CP4833 FTS-240 row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "line-set" and "FTS-240" in edit.replacement for edit in cp4833_edits):
        raise AssertionError("CP4833 source crosswalk self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "binary-fuse-term-membership-filter" in edit.replacement and "CP4833" in edit.replacement for edit in cp4833_edits):
        raise AssertionError("CP4833 adoption row self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "1,074 unique IDs" in edit.replacement and "256 excluded" in edit.replacement for edit in cp4833_edits):
        raise AssertionError("CP4833 catalog-count self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "Binary Fuse" in edit.replacement for edit in cp4833_edits):
        raise AssertionError("CP4833 source benchmark evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4833" in edit.replacement for edit in cp4833_edits):
        raise AssertionError("CP4833 Makefile default self-test failed")
    cp4834_edits = source_edits_cp4834("2026-12-29 21:45")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and "FTS-241" in edit.replacement and "#17127" in edit.replacement for edit in cp4834_edits):
        raise AssertionError("CP4834 FTS-241 row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "insert-after" and "FTS-241" in edit.replacement for edit in cp4834_edits):
        raise AssertionError("CP4834 source crosswalk self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "facets-partition-reduction" in edit.replacement and "CP4834" in edit.replacement for edit in cp4834_edits):
        raise AssertionError("CP4834 adoption row self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "1,075 unique IDs" in edit.replacement and "257 excluded" in edit.replacement for edit in cp4834_edits):
        raise AssertionError("CP4834 catalog-count self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "facet partition reduction" in edit.replacement for edit in cp4834_edits):
        raise AssertionError("CP4834 source benchmark evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4834" in edit.replacement for edit in cp4834_edits):
        raise AssertionError("CP4834 Makefile default self-test failed")
    cp4835_edits = source_edits_cp4835("2026-12-29 22:05")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and "FTS-242" in edit.replacement and "#17150" in edit.replacement for edit in cp4835_edits):
        raise AssertionError("CP4835 FTS-242 row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "insert-after" and "FTS-242" in edit.replacement for edit in cp4835_edits):
        raise AssertionError("CP4835 source crosswalk self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "long-excluded-run-score-skip" in edit.replacement and "CP4835" in edit.replacement for edit in cp4835_edits):
        raise AssertionError("CP4835 adoption row self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "1,076 unique IDs" in edit.replacement and "258 excluded" in edit.replacement for edit in cp4835_edits):
        raise AssertionError("CP4835 catalog-count self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "ReqExclBulkScorer" in edit.replacement for edit in cp4835_edits):
        raise AssertionError("CP4835 benchmark evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4835" in edit.replacement for edit in cp4835_edits):
        raise AssertionError("CP4835 Makefile default self-test failed")
    cp4836_edits = source_edits_cp4836("2026-12-29 22:30")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and "FTS-243" in edit.replacement and "#17210" in edit.replacement for edit in cp4836_edits):
        raise AssertionError("CP4836 FTS-243 row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "insert-after" and "FTS-243" in edit.replacement for edit in cp4836_edits):
        raise AssertionError("CP4836 source crosswalk self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "adaptive-vector-threshold-exact-scan" in edit.replacement and "CP4836" in edit.replacement for edit in cp4836_edits):
        raise AssertionError("CP4836 adoption row self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "1,077 unique IDs" in edit.replacement and "259 excluded" in edit.replacement for edit in cp4836_edits):
        raise AssertionError("CP4836 catalog-count self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "FloatVectorSimilarityQuery" in edit.replacement for edit in cp4836_edits):
        raise AssertionError("CP4836 benchmark evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4836" in edit.replacement for edit in cp4836_edits):
        raise AssertionError("CP4836 Makefile default self-test failed")
    cp4838_edits = source_edits_cp4838("2026-12-29 23:05")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "insert-after" and "FTS-244" in edit.replacement and "#3402" in edit.replacement for edit in cp4838_edits):
        raise AssertionError("CP4838 FTS-244 source row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "insert-after" and "FTS-244" in edit.replacement for edit in cp4838_edits):
        raise AssertionError("CP4838 FTS-244 catalog crosswalk self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "line-replace" and edit.replacement == "| 244 |" for edit in cp4838_edits):
        raise AssertionError("CP4838 displayed catalog count self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "replace" and "Adding 244 supplementary FTS IDs gives 1078 audited IDs." in edit.replacement for edit in cp4838_edits):
        raise AssertionError("CP4838 adoption-summary count self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "line-replace" and "FTS-244" in edit.replacement and "FTS-243" in edit.old for edit in cp4838_edits):
        raise AssertionError("CP4838 crosswalk range self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "column-block-borrowed-values" in edit.replacement and "CP4838" in edit.replacement for edit in cp4838_edits):
        raise AssertionError("CP4838 adoption row self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "1,078 unique IDs" in edit.replacement and "236 held" in edit.replacement for edit in cp4838_edits):
        raise AssertionError("CP4838 catalog-count self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "Tantivy PR #3402" in edit.replacement for edit in cp4838_edits):
        raise AssertionError("CP4838 benchmark evidence self-test failed")
    if any("FTS-245" in edit.replacement for edit in cp4838_edits):
        raise AssertionError("CP4838 duplicate FTS ID self-test failed")
    cp4839_edits = source_edits_cp4839("2026-12-29 23:30")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "line-set" and edit.anchor == "| FTS-057 |" and "#3401" in edit.replacement for edit in cp4839_edits):
        raise AssertionError("CP4839 existing FTS-057 source update self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "line-set" and edit.anchor == "| FTS-057 |" and "#3401" in edit.replacement for edit in cp4839_edits):
        raise AssertionError("CP4839 FTS-057 crosswalk update self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "generated-ranking-ties" in edit.replacement and "CP4839" in edit.replacement for edit in cp4839_edits):
        raise AssertionError("CP4839 adoption update self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "Tantivy PR #3401" in edit.replacement and "37-file diff" in edit.replacement for edit in cp4839_edits):
        raise AssertionError("CP4839 benchmark evidence self-test failed")
    if not any(edit.path == "GOAL_PROGRESS.md" and edit.operation == "replace" and "#3401" in edit.replacement for edit in cp4839_edits):
        raise AssertionError("CP4839 progress update self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4839" in edit.replacement for edit in cp4839_edits):
        raise AssertionError("CP4839 Makefile default self-test failed")
    if any("FTS-245" in edit.replacement for edit in cp4839_edits):
        raise AssertionError("CP4839 duplicate FTS ID self-test failed")
    cp4840_edits = source_edits_cp4840("2026-12-29 23:45")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "insert-after" and "FTS-245" in edit.replacement and "#3400" in edit.replacement for edit in cp4840_edits):
        raise AssertionError("CP4840 FTS-245 source row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "insert-after" and "FTS-245" in edit.replacement for edit in cp4840_edits):
        raise AssertionError("CP4840 FTS-245 crosswalk self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "unique-id-fastfield-term-lookup" in edit.replacement and "CP4840" in edit.replacement for edit in cp4840_edits):
        raise AssertionError("CP4840 adoption row self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "1,079 unique IDs" in edit.replacement and "260 excluded" in edit.replacement for edit in cp4840_edits):
        raise AssertionError("CP4840 catalog-count self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "Tantivy PR #3400" in edit.replacement for edit in cp4840_edits):
        raise AssertionError("CP4840 benchmark evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4840" in edit.replacement for edit in cp4840_edits):
        raise AssertionError("CP4840 Makefile default self-test failed")
    if any("FTS-246" in edit.replacement for edit in cp4840_edits):
        raise AssertionError("CP4840 duplicate FTS ID self-test failed")
    cp4841_edits = source_edits_cp4841("2026-12-30 10:00")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "insert-after" and "FTS-246" in edit.replacement and "#3303" in edit.replacement for edit in cp4841_edits):
        raise AssertionError("CP4841 FTS-246 source row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "insert-after" and "FTS-246" in edit.replacement for edit in cp4841_edits):
        raise AssertionError("CP4841 FTS-246 crosswalk self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "packed-fastfield-range-id-scan" in edit.replacement and "CP4841" in edit.replacement for edit in cp4841_edits):
        raise AssertionError("CP4841 adoption row self-test failed")
    if any("FTS-247" in edit.replacement for edit in cp4841_edits):
        raise AssertionError("CP4841 duplicate FTS ID self-test failed")
    cp4845_edits = source_edits_cp4845("2026-12-30 01:20")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "line-replace" and edit.anchor == "| FTS-001 |" and "#3231" in edit.replacement for edit in cp4845_edits):
        raise AssertionError("CP4845 existing FTS-001 source update self-test failed")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "line-replace" and "fts-001-source-screen-tantivy-pr-3231-conjunction-score-and-pruning-bounds-2026-12-30" in edit.replacement for edit in cp4845_edits):
        raise AssertionError("CP4845 benchmark evidence link self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "line-replace" and edit.anchor == "| FTS-001 |" and "fts-001-source-screen-tantivy-pr-3231-conjunction-score-and-pruning-bounds-2026-12-30" in edit.replacement for edit in cp4845_edits):
        raise AssertionError("CP4845 FTS-001 crosswalk update self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and '<a id="fts-001-source-screen-tantivy-pr-3231-conjunction-score-and-pruning-bounds-2026-12-30"></a>' in edit.replacement and "## FTS-001 source screen: Tantivy PR #3231" in edit.replacement and "0.936–0.960" in edit.replacement for edit in cp4845_edits):
        raise AssertionError("CP4845 source performance evidence self-test failed")
    if not any(edit.path == "TMP_TEST_CLEANUP_20261010.md" and edit.operation == "insert-before" and "CP4845" in edit.replacement for edit in cp4845_edits):
        raise AssertionError("CP4845 cleanup evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4845" in edit.replacement for edit in cp4845_edits):
        raise AssertionError("CP4845 Makefile default self-test failed")
    if any("FTS-247" in edit.replacement for edit in cp4845_edits):
        raise AssertionError("CP4845 duplicate FTS ID self-test failed")
    cp4846_edits = source_edits_cp4846("2026-12-30 01:50")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "insert-after" and "FTS-247" in edit.replacement and "#23768" in edit.replacement for edit in cp4846_edits):
        raise AssertionError("CP4846 FTS-247 source row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "insert-after" and "FTS-247" in edit.replacement for edit in cp4846_edits):
        raise AssertionError("CP4846 FTS-247 crosswalk self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "parent-bucket-term-result-sizing" in edit.replacement and "CP4846" in edit.replacement for edit in cp4846_edits):
        raise AssertionError("CP4846 adoption row self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "OpenSearch PR #23768" in edit.replacement and "4,800 MB" in edit.replacement for edit in cp4846_edits):
        raise AssertionError("CP4846 source evidence self-test failed")
    if not any(edit.path == "TMP_TEST_CLEANUP_20261010.md" and edit.operation == "insert-before" and "CP4846" in edit.replacement for edit in cp4846_edits):
        raise AssertionError("CP4846 cleanup evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4846" in edit.replacement for edit in cp4846_edits):
        raise AssertionError("CP4846 Makefile default self-test failed")
    if any("FTS-248" in edit.replacement for edit in cp4846_edits):
        raise AssertionError("CP4846 duplicate FTS ID self-test failed")
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-cp4846-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write(fixture_root / "GOAL_PROGRESS.md", (PENDING_CP4846 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4846_CLEANUP_PENDING + "\n\n## CP4845 source-inventory validation — 2026-12-30\nolder receipt\n"
        atomic_write(fixture_root / "TMP_TEST_CLEANUP_20261010.md", cleanup_fixture.encode("utf-8"), 0o600)
        original_root = ROOT
        ROOT = fixture_root
        try:
            receipt_cp4846("abcdef1234567890", "2026-12-30 01:50", "0:05")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "Screened open, non-draft OpenSearch PR #23768" not in goal_result:
                raise AssertionError("CP4846 receipt completion self-test failed")
            if "## CP4847 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4847 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4846 cleanup receipt self-test failed")
        finally:
            ROOT = original_root
    cp4847_edits = source_edits_cp4847("2026-12-30 02:24")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "line-set" and edit.anchor == "| FTS-248 |" and "#3403" in edit.replacement for edit in cp4847_edits):
        raise AssertionError("CP4847 FTS-248 source row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "insert-after" and "FTS-248" in edit.replacement for edit in cp4847_edits):
        raise AssertionError("CP4847 FTS-248 crosswalk self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "avx512-filter-vec-backend" in edit.replacement and "CP4847" in edit.replacement for edit in cp4847_edits):
        raise AssertionError("CP4847 adoption row self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "replace" and "CP3403" in edit.replacement and "unrelated M235 host-gate deferral" in edit.replacement for edit in cp4847_edits):
        raise AssertionError("CP4847 checkpoint-number collision self-test failed")
    if "Tantivy PR #3403" not in BENCHMARK_SECTION_CP4847 or "5950X" not in BENCHMARK_SECTION_CP4847 or "2.06–2.43x" not in BENCHMARK_SECTION_CP4847:
        raise AssertionError("CP4847 source and local capability evidence self-test failed")
    if not any(edit.path == "TMP_TEST_CLEANUP_20261010.md" and edit.operation == "section-replace" and "CP4847" in edit.replacement for edit in cp4847_edits):
        raise AssertionError("CP4847 cleanup evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4847" in edit.replacement for edit in cp4847_edits):
        raise AssertionError("CP4847 Makefile default self-test failed")
    if any("FTS-249" in edit.replacement for edit in cp4847_edits):
        raise AssertionError("CP4847 duplicate FTS ID self-test failed")
    completed_receipt = "## CP4847 source-inventory validation — 2026-12-30\n\n- Source commit abcdef1234567890 is verified on origin/master with zero ahead/behind; CP4847 is complete and CP4848 remains open."
    if not source_update_receipt_is_complete(completed_receipt, "cp4847"):
        raise AssertionError("CP4847 completed receipt recognition self-test failed")
    if source_update_receipt_is_complete(CP4847_CLEANUP_PENDING, "cp4847"):
        raise AssertionError("CP4847 pending cleanup was mistaken for a completed receipt")
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-cp4847-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write(fixture_root / "GOAL_PROGRESS.md", (PENDING_CP4847 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4847_CLEANUP_PENDING + "\n\n## CP4846 source-inventory validation — 2026-12-30\nolder receipt\n"
        atomic_write(fixture_root / "TMP_TEST_CLEANUP_20261010.md", cleanup_fixture.encode("utf-8"), 0o600)
        original_root = ROOT
        ROOT = fixture_root
        try:
            receipt_cp4847("abcdef1234567890", "2026-12-30 02:24", "0:05")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "Screened open, non-draft Tantivy PR #3403" not in goal_result:
                raise AssertionError("CP4847 receipt completion self-test failed")
            if "## CP4848 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4848 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4847 cleanup receipt self-test failed")
        finally:
            ROOT = original_root
    cp4848_edits = source_edits_cp4848("2026-12-30 02:50")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "line-set" and edit.anchor == "| FTS-249 |" and "#24147" in edit.replacement for edit in cp4848_edits):
        raise AssertionError("CP4848 FTS-249 source row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "line-set" and edit.anchor == "| FTS-249 |" for edit in cp4848_edits):
        raise AssertionError("CP4848 FTS-249 crosswalk self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and edit.operation == "line-set" and edit.anchor == "| nested-rewrite-permit-sharing |" and "CP4848" in edit.replacement for edit in cp4848_edits):
        raise AssertionError("CP4848 adoption row self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "OpenSearch PR #24147" in edit.replacement and "getLocalTask" in edit.replacement for edit in cp4848_edits):
        raise AssertionError("CP4848 source and review evidence self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "replace" and edit.anchor.startswith("there is no non-test in-repo consumer.") and "nested rewrite owner" in edit.replacement for edit in cp4848_edits):
        raise AssertionError("CP4848 workload-controller ownership self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "replace" and edit.anchor.startswith("`SQLQueryOptions.MemoryAdmission` is a\nseparate caller-supplied") and "separate caller-supplied\nquery-level memory reservation" in edit.replacement for edit in cp4848_edits):
        raise AssertionError("CP4848 memory-admission wording self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "replace" and edit.anchor == "No\nHatrie code, test, or candidate benchmark ran." and "candidate parity test" in edit.replacement for edit in cp4848_edits):
        raise AssertionError("CP4848 candidate-test evidence self-test failed")
    if not any(edit.path == "TMP_TEST_CLEANUP_20261010.md" and edit.operation == "section-replace" and "CP4848" in edit.replacement for edit in cp4848_edits):
        raise AssertionError("CP4848 cleanup evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4848" in edit.replacement for edit in cp4848_edits):
        raise AssertionError("CP4848 Makefile default self-test failed")
    if any("FTS-250" in edit.replacement for edit in cp4848_edits):
        raise AssertionError("CP4848 duplicate FTS ID self-test failed")
    cp4849_edits = source_edits_cp4849("2026-12-30 03:45")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "insert-after" and edit.anchor == "| FTS-249 |" and "#17215" in edit.replacement for edit in cp4849_edits):
        raise AssertionError("CP4849 FTS-250 source row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "insert-after" and edit.anchor == "| FTS-249 |" and "#17215" in edit.replacement for edit in cp4849_edits):
        raise AssertionError("CP4849 FTS-250 crosswalk row self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and edit.operation == "insert-after" and edit.anchor == "| nested-rewrite-permit-sharing |" and "FTS-250" in edit.replacement for edit in cp4849_edits):
        raise AssertionError("CP4849 adoption row self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "Lucene PR #17215" in edit.replacement and "Do not retry" in edit.replacement for edit in cp4849_edits):
        raise AssertionError("CP4849 source and prior-failure evidence self-test failed")
    if not any(edit.path == "TMP_TEST_CLEANUP_20261010.md" and edit.operation == "section-replace" and edit.anchor.startswith("## CP4848") and "CP4849" in edit.replacement for edit in cp4849_edits):
        raise AssertionError("CP4849 cleanup evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4849" in edit.replacement for edit in cp4849_edits):
        raise AssertionError("CP4849 Makefile default self-test failed")
    if any("FTS-251" in edit.replacement for edit in cp4849_edits):
        raise AssertionError("CP4849 duplicate FTS ID self-test failed")
    cp4850_edits = source_edits_cp4850("2026-12-30 04:20")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "insert-after" and edit.anchor == "| FTS-250 |" and "#3205" in edit.replacement for edit in cp4850_edits):
        raise AssertionError("CP4850 FTS-251 source row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "insert-after" and edit.anchor == "| FTS-250 |" and "#3205" in edit.replacement for edit in cp4850_edits):
        raise AssertionError("CP4850 FTS-251 crosswalk row self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and edit.operation == "insert-after" and edit.anchor == "| nested-memory-accounting |" and "FTS-251" in edit.replacement for edit in cp4850_edits):
        raise AssertionError("CP4850 adoption row self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "Tantivy PR #3205" in edit.replacement and "reports no comparative performance" in edit.replacement for edit in cp4850_edits):
        raise AssertionError("CP4850 source and missing-performance evidence self-test failed")
    if not any(edit.path == "TMP_TEST_CLEANUP_20261010.md" and edit.operation == "section-replace" and edit.anchor.startswith("## CP4849") and "CP4850" in edit.replacement for edit in cp4850_edits):
        raise AssertionError("CP4850 cleanup evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4850" in edit.replacement for edit in cp4850_edits):
        raise AssertionError("CP4850 Makefile default self-test failed")
    if any("FTS-252" in edit.replacement for edit in cp4850_edits):
        raise AssertionError("CP4850 duplicate FTS ID self-test failed")
    cp4851_edits = source_edits_cp4851("2026-12-30 05:00")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "insert-after" and edit.anchor == "| FTS-251 |" and "#3331" in edit.replacement for edit in cp4851_edits):
        raise AssertionError("CP4851 FTS-252 source row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "insert-after" and edit.anchor == "| FTS-251 |" and "#3331" in edit.replacement for edit in cp4851_edits):
        raise AssertionError("CP4851 FTS-252 crosswalk row self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and edit.operation == "insert-after" and edit.anchor == "| computed-text-aggregation-memory-accounting |" and "FTS-252" in edit.replacement for edit in cp4851_edits):
        raise AssertionError("CP4851 adoption row self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "Tantivy PR #3331" in edit.replacement and "no matching fast-field codec writer" in edit.replacement for edit in cp4851_edits):
        raise AssertionError("CP4851 source and transferability evidence self-test failed")
    if not any(edit.path == "TMP_TEST_CLEANUP_20261010.md" and edit.operation == "section-replace" and edit.anchor in {"## CP4850 source-inventory validation — 2026-12-30", "## CP4851 source-inventory validation — 2026-12-30"} and "CP4851" in edit.replacement for edit in cp4851_edits):
        raise AssertionError("CP4851 cleanup evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4851" in edit.replacement for edit in cp4851_edits):
        raise AssertionError("CP4851 Makefile default self-test failed")
    if any("FTS-253" in edit.replacement for edit in cp4851_edits):
        raise AssertionError("CP4851 duplicate FTS ID self-test failed")
    cp4852_edits = source_edits_cp4852("2026-12-30 06:00")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "insert-after" and edit.anchor == "| FTS-252 |" and "#3077" in edit.replacement and "FTS-253" in edit.replacement for edit in cp4852_edits):
        raise AssertionError("CP4852 FTS-253 source row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "insert-after" and edit.anchor == "| FTS-252 |" and "sqlColumnarMetadataAggregates" in edit.replacement for edit in cp4852_edits):
        raise AssertionError("CP4852 FTS-253 crosswalk row self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and edit.operation == "insert-after" and edit.anchor == "| blockwise-u64-column-encoding |" and "FTS-253" in edit.replacement and "represented" in edit.replacement for edit in cp4852_edits):
        raise AssertionError("CP4852 adoption row self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "Tantivy PR #3077" in edit.replacement and "14.8%" in edit.replacement and "11,477 ns/op" in edit.replacement for edit in cp4852_edits):
        raise AssertionError("CP4852 source and benchmark evidence self-test failed")
    if not any(edit.path == "TMP_TEST_CLEANUP_20261010.md" and edit.operation == "section-replace" and edit.anchor in {"## CP4851 source-inventory validation — 2026-12-30", "## CP4852 source-inventory validation — 2026-12-30"} and "CP4852" in edit.replacement for edit in cp4852_edits):
        raise AssertionError("CP4852 cleanup evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4852" in edit.replacement for edit in cp4852_edits):
        raise AssertionError("CP4852 Makefile default self-test failed")
    if any("FTS-254" in edit.replacement for edit in cp4852_edits):
        raise AssertionError("CP4852 duplicate FTS ID self-test failed")
    if any(edit.path == "GOAL_PROGRESS.md" for edit in cp4852_edits):
        raise AssertionError("CP4852 must keep progress open until publication receipt")
    cp4854_edits = source_edits_cp4854("2026-12-30 07:00")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "line-set" and edit.anchor == "| FTS-254 |" and "#17024" in edit.replacement and "FTS-254" in edit.replacement for edit in cp4854_edits):
        raise AssertionError("CP4854 FTS-254 source row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "line-set" and edit.anchor == "| FTS-254 |" and "BlockPostingsEnum" in edit.replacement for edit in cp4854_edits):
        raise AssertionError("CP4854 FTS-254 crosswalk row self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and edit.operation == "line-set" and edit.anchor == "| lazy-postings-enum-buffers |" and "FTS-254" in edit.replacement and "excluded" in edit.replacement for edit in cp4854_edits):
        raise AssertionError("CP4854 adoption row self-test failed")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "line-set" and "NewTokenPostingsIndexWithPhrases" in edit.replacement for edit in cp4854_edits):
        raise AssertionError("CP4854 source-row caller evidence self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "line-set" and "NewTokenPostingsIndexWithPhrases" in edit.replacement for edit in cp4854_edits):
        raise AssertionError("CP4854 crosswalk caller evidence self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and edit.operation == "line-set" and "NewTokenPostingsIndexWithPhrases" in edit.replacement for edit in cp4854_edits):
        raise AssertionError("CP4854 adoption caller evidence self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "Lucene PR #17024" in edit.replacement and "45.9%" in edit.replacement and "3.8%" in edit.replacement for edit in cp4854_edits):
        raise AssertionError("CP4854 benchmark and regression evidence self-test failed")
    if not any(edit.path == "TMP_TEST_CLEANUP_20261010.md" and edit.operation == "section-replace" and edit.anchor == "## CP4854 source-inventory validation — 2026-12-30" and "CP4854" in edit.replacement and "stale" in edit.replacement for edit in cp4854_edits):
        raise AssertionError("CP4854 cleanup and failed-test evidence self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "replace" and "NewTokenPostingsIndexWithPhrases" in edit.replacement for edit in cp4854_edits):
        raise AssertionError("CP4854 benchmark caller evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4854" in edit.replacement for edit in cp4854_edits):
        raise AssertionError("CP4854 Makefile default self-test failed")
    if any("FTS-255" in edit.replacement for edit in cp4854_edits):
        raise AssertionError("CP4854 duplicate FTS ID self-test failed")
    if any(edit.path == "GOAL_PROGRESS.md" for edit in cp4854_edits):
        raise AssertionError("CP4854 must keep progress open until publication receipt")
    cp4855_edits = source_edits_cp4855("2026-12-30 08:00")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "insert-after" and edit.anchor == "| FTS-254 |" and "#6807" in edit.replacement and "FTS-255" in edit.replacement and "Held" in edit.replacement for edit in cp4855_edits):
        raise AssertionError("CP4855 FTS-255 source row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "insert-after" and edit.anchor == "| FTS-254 |" and "newRoaringBitmapDataFromSnapshot" in edit.replacement for edit in cp4855_edits):
        raise AssertionError("CP4855 FTS-255 crosswalk row self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and edit.operation == "insert-after" and edit.anchor == "| lazy-postings-enum-buffers |" and "FTS-255" in edit.replacement and "held" in edit.replacement for edit in cp4855_edits):
        raise AssertionError("CP4855 adoption row self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "Meilisearch PR #6807" in edit.replacement and "bench.meilisearch.dev" in edit.replacement and "none would count as a Hatrie result" in edit.replacement for edit in cp4855_edits):
        raise AssertionError("CP4855 upstream and local benchmark limits self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "replace" and "255 patterns" in edit.replacement for edit in cp4855_edits):
        raise AssertionError("CP4855 current FTS map total self-test failed")
    if not any(edit.path == "TMP_TEST_CLEANUP_20261010.md" and edit.operation == "insert-before" and edit.anchor == "## CP4854 source-inventory validation — 2026-12-30" and "CP4855" in edit.replacement for edit in cp4855_edits):
        raise AssertionError("CP4855 cleanup and failed-attempt evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4855" in edit.replacement for edit in cp4855_edits):
        raise AssertionError("CP4855 Makefile default self-test failed")
    if any(edit.path == "GOAL_PROGRESS.md" for edit in cp4855_edits):
        raise AssertionError("CP4855 must keep progress open until publication receipt")
    completed_receipt_cp4855 = "## CP4855 source-inventory validation — 2026-12-30\n\n- Source commit abcdef1234567890 is verified on origin/master with zero ahead/behind; CP4855 is complete and CP4856 remains open."
    if not source_update_receipt_is_complete(completed_receipt_cp4855, "cp4855"):
        raise AssertionError("CP4855 completed receipt recognition self-test failed")
    if source_update_receipt_is_complete(CP4855_CLEANUP_PENDING, "cp4855"):
        raise AssertionError("CP4855 pending cleanup was mistaken for a completed receipt")
    cp4857_edits = source_edits_cp4857("2026-12-30 08:55")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "line-set" and edit.anchor == "| FTS-244 |" and "379b02949773a0d53691fb16b1d84d17618e8047" in edit.replacement and "+7% full" in edit.replacement for edit in cp4857_edits):
        raise AssertionError("CP4857 FTS-244 source and regression evidence self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "line-set" and edit.anchor == "| FTS-244 |" and "counts missing once per block" in edit.replacement for edit in cp4857_edits):
        raise AssertionError("CP4857 FTS-244 crosswalk row self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and edit.operation == "line-set" and edit.anchor == "| column-block-borrowed-values |" and "CP4857" in edit.replacement and "held" in edit.replacement for edit in cp4857_edits):
        raise AssertionError("CP4857 adoption row self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "Tantivy PR #3402" in edit.replacement and "-3.7% overall" in edit.replacement and "about +7% and +4%" in edit.replacement for edit in cp4857_edits):
        raise AssertionError("CP4857 benchmark source and regression evidence self-test failed")
    if not any(edit.path == "TMP_TEST_CLEANUP_20261010.md" and edit.operation == "section-replace" and edit.anchor == "## CP4857 source-inventory validation — 2026-12-30" and edit.end_marker == "## CP4856 source-inventory validation — 2026-12-30" and "obsolete replay" in edit.replacement for edit in cp4857_edits):
        raise AssertionError("CP4857 cleanup and baseline-failure evidence self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4857" in edit.replacement for edit in cp4857_edits):
        raise AssertionError("CP4857 Makefile default self-test failed")
    if any("FTS-256" in edit.replacement for edit in cp4857_edits):
        raise AssertionError("CP4857 must refresh FTS-244 without adding a duplicate ID")
    if any(edit.path == "GOAL_PROGRESS.md" for edit in cp4857_edits):
        raise AssertionError("CP4857 must remain open until publication receipt")
    completed_receipt_cp4857 = "## CP4857 source-inventory validation — 2026-12-30\n\n- Source commit abcdef1234567890 is verified on origin/master with zero ahead/behind; CP4857 is complete and CP4858 remains open."
    if not source_update_receipt_is_complete(completed_receipt_cp4857, "cp4857"):
        raise AssertionError("CP4857 completed receipt recognition self-test failed")
    if source_update_receipt_is_complete(CP4857_CLEANUP_PENDING, "cp4857"):
        raise AssertionError("CP4857 pending cleanup was mistaken for a completed receipt")
    cp4858_edits = source_edits_cp4858("2026-12-30 09:35")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "insert-after" and edit.anchor == "| FTS-255 |" and "Lucene PR [#17219]" in edit.replacement and "-23.6%" in edit.replacement and "-17.7%" in edit.replacement for edit in cp4858_edits):
        raise AssertionError("CP4858 source and upstream benchmark evidence self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "insert-after" and edit.anchor == "| FTS-255 |" and "no matching production owner" in edit.replacement and "FTS-252" in edit.replacement for edit in cp4858_edits):
        raise AssertionError("CP4858 complete-catalog crosswalk self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "replace" and "| 255 |" in edit.anchor and "| 256 |" in edit.replacement for edit in cp4858_edits):
        raise AssertionError("CP4858 FTS crosswalk denominator self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.anchor == "Adding 255 supplementary FTS IDs gives 1090 audited IDs." and edit.replacement == "Adding 256 supplementary FTS IDs gives 1091 audited IDs." for edit in cp4858_edits):
        raise AssertionError("CP4858 global audited-ID count self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.anchor == "## FTS primary-catalog deduplication (FTS-001 through FTS-255)" and edit.replacement.endswith("FTS-256)") for edit in cp4858_edits):
        raise AssertionError("CP4858 crosswalk range self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and edit.operation == "insert-after" and edit.anchor == "| cold-roaring-restore-materialization |" and "FTS-256" in edit.replacement and "excluded" in edit.replacement for edit in cp4858_edits):
        raise AssertionError("CP4858 adoption and exclusion self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "Lucene PR #17219" in edit.replacement and "133.3M ordinals" in edit.replacement for edit in cp4858_edits):
        raise AssertionError("CP4858 benchmark source and workload self-test failed")
    if not any(edit.path == "TMP_TEST_CLEANUP_20261010.md" and edit.operation == "section-replace" and edit.anchor == "## CP4858 source-inventory validation — 2026-12-30" and "test-columnar-vertical-merge" in edit.replacement and "first updater self-test" in edit.replacement and "historical CP4857 replay" in edit.replacement for edit in cp4858_edits):
        raise AssertionError("CP4858 source, baseline failure, and temp cleanup self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4858" in edit.replacement for edit in cp4858_edits):
        raise AssertionError("CP4858 Makefile default self-test failed")
    if any("FTS-257" in edit.replacement for edit in cp4858_edits):
        raise AssertionError("CP4858 must add only FTS-256")
    if any(edit.path == "GOAL_PROGRESS.md" for edit in cp4858_edits):
        raise AssertionError("CP4858 must remain open until publication receipt")
    completed_receipt_cp4858 = "## CP4858 source-inventory validation — 2026-12-30\n\n- Source commit abcdef1234567890 is verified on origin/master with zero ahead/behind; CP4858 is complete and CP4859 remains open."
    if not source_update_receipt_is_complete(completed_receipt_cp4858, "cp4858"):
        raise AssertionError("CP4858 completed receipt recognition self-test failed")
    if source_update_receipt_is_complete(CP4858_CLEANUP_PENDING, "cp4858"):
        raise AssertionError("CP4858 pending cleanup was mistaken for a completed receipt")
    cp4859_edits = source_edits_cp4859("2026-12-30 09:48")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "insert-after" and edit.anchor == "| FTS-256 |" and "Meilisearch PR [#6770]" in edit.replacement and "no comparative timing" in edit.replacement for edit in cp4859_edits):
        raise AssertionError("CP4859 source status, mechanism, and missing timing self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "insert-after" and edit.anchor == "| FTS-256 |" and "FTS-019" in edit.replacement and "FTS-021" in edit.replacement for edit in cp4859_edits):
        raise AssertionError("CP4859 complete-catalog overlap self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.anchor == "Adding 256 supplementary FTS IDs gives 1091 audited IDs." and edit.replacement == "Adding 257 supplementary FTS IDs gives 1092 audited IDs." for edit in cp4859_edits):
        raise AssertionError("CP4859 global audited-ID count self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and edit.operation == "insert-after" and edit.anchor == "| sortedset-ordinal-streaming-write |" and "FTS-257" in edit.replacement and "excluded" in edit.replacement for edit in cp4859_edits):
        raise AssertionError("CP4859 adoption and exclusion self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" for edit in cp4859_edits):
        raise AssertionError("CP4859 benchmark append edit self-test failed")
    if not any(edit.path == "BENCHMARK.md" and "Meilisearch PR #6770" in edit.replacement for edit in cp4859_edits):
        raise AssertionError("CP4859 benchmark source identity self-test failed")
    if not any(edit.path == "BENCHMARK.md" and "comparative performance measurement" in edit.replacement for edit in cp4859_edits):
        raise AssertionError("CP4859 benchmark performance limits self-test failed")
    if not any(edit.path == "TMP_TEST_CLEANUP_20261010.md" and edit.operation == "insert-before" and edit.anchor == "## CP4858 source-inventory validation — 2026-12-30" and "test-ch025-token-postings" in edit.replacement and "no exact FTS-257 Hatrie attempt" in edit.replacement for edit in cp4859_edits):
        raise AssertionError("CP4859 baseline and cleanup record self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4859" in edit.replacement for edit in cp4859_edits):
        raise AssertionError("CP4859 Makefile default self-test failed")
    if any("FTS-258" in edit.replacement for edit in cp4859_edits):
        raise AssertionError("CP4859 must add only FTS-257")
    if any(edit.path == "GOAL_PROGRESS.md" for edit in cp4859_edits):
        raise AssertionError("CP4859 must remain open until publication receipt")
    completed_receipt_cp4859 = "## CP4859 source-inventory validation — 2026-12-30\n\n- Source commit abcdef1234567890 is verified on origin/master with zero ahead/behind; CP4859 is complete and CP4860 remains open."
    if not source_update_receipt_is_complete(completed_receipt_cp4859, "cp4859"):
        raise AssertionError("CP4859 completed receipt recognition self-test failed")
    if source_update_receipt_is_complete(CP4859_CLEANUP_PENDING, "cp4859"):
        raise AssertionError("CP4859 pending cleanup was mistaken for a completed receipt")
    cp4860_edits = source_edits_cp4860("2026-12-30 10:30")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "insert-after" and edit.anchor == "| FTS-257 |" and "Tantivy PR [#3292]" in edit.replacement and "no comparative performance" in edit.replacement for edit in cp4860_edits):
        raise AssertionError("CP4860 source status and missing benchmark self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "insert-after" and edit.anchor == "| FTS-257 |" and "FTS-018" in edit.replacement and "FTS-033" in edit.replacement and "CH-U46" in edit.replacement for edit in cp4860_edits):
        raise AssertionError("CP4860 complete-catalog overlap self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.anchor == "Adding 257 supplementary FTS IDs gives 1092 audited IDs." and edit.replacement == "Adding 258 supplementary FTS IDs gives 1093 audited IDs." for edit in cp4860_edits):
        raise AssertionError("CP4860 global audited-ID count self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and edit.operation == "insert-after" and edit.anchor == "| no-op-word-fst-rebuild |" and "FTS-258" in edit.replacement and "excluded" in edit.replacement for edit in cp4860_edits):
        raise AssertionError("CP4860 adoption and exclusion self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "Tantivy PR #3292" in edit.replacement and "no comparative performance measurement" in edit.replacement for edit in cp4860_edits):
        raise AssertionError("CP4860 benchmark evidence self-test failed")
    if not any(edit.path == "TMP_TEST_CLEANUP_20261010.md" and edit.operation == "insert-before" and edit.anchor == "## CP4859 source-inventory validation — 2026-12-30" and "test-ch025-token-postings" in edit.replacement and "no exact FTS-258 Hatrie attempt" in edit.replacement for edit in cp4860_edits):
        raise AssertionError("CP4860 baseline and cleanup record self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp4860" in edit.replacement for edit in cp4860_edits):
        raise AssertionError("CP4860 Makefile default self-test failed")
    if any("FTS-259" in edit.replacement for edit in cp4860_edits):
        raise AssertionError("CP4860 must add only FTS-258")
    if any(edit.path == "GOAL_PROGRESS.md" for edit in cp4860_edits):
        raise AssertionError("CP4860 must remain open until publication receipt")
    completed_receipt_cp4860 = "## CP4860 source-inventory validation — 2026-12-30\n\n- Source commit abcdef1234567890 is verified on origin/master with zero ahead/behind; CP4860 is complete and CP4861 remains open."
    if not source_update_receipt_is_complete(completed_receipt_cp4860, "cp4860"):
        raise AssertionError("CP4860 completed receipt recognition self-test failed")
    if source_update_receipt_is_complete(CP4860_CLEANUP_PENDING, "cp4860"):
        raise AssertionError("CP4860 pending cleanup was mistaken for a completed receipt")

    cp5217_edits = source_edits_cp5217("2026-12-31 16:35")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "line-set" and edit.anchor == "| FTS-244 |" and "b425012048f577b4bef60ec9c70182c242e6011c" in edit.replacement and "364-benchmark" in edit.replacement and "value_count" in edit.replacement for edit in cp5217_edits):
        raise AssertionError("CP5217 current PR, benchmark, and compatibility evidence self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "line-set" and edit.anchor == "| FTS-244 |" and "CP5217" in edit.replacement and "no exact" in edit.replacement for edit in cp5217_edits):
        raise AssertionError("CP5217 cross-catalog ownership and held-state self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and edit.operation == "line-set" and edit.anchor == "| column-block-borrowed-values |" and "CP5217" in edit.replacement and "held" in edit.replacement for edit in cp5217_edits):
        raise AssertionError("CP5217 adoption disposition self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and edit.operation == "section-replace" and "1,099 unique IDs" in edit.replacement and "1,379 source-to-mechanism edges" in edit.replacement and re.search(r"zero\s+eligible", edit.replacement) for edit in cp5217_edits):
        raise AssertionError("CP5217 reconciled catalog totals self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "364 `agg_bench` cases" in edit.replacement and "+8%" in edit.replacement and "+4%" in edit.replacement for edit in cp5217_edits):
        raise AssertionError("CP5217 current upstream performance evidence self-test failed")
    if not any(edit.path == "TMP_TEST_CLEANUP_20261010.md" and edit.operation == "insert-before" and edit.anchor == "## CP4860 source-inventory validation — 2026-12-30" and "257 FTS rows" in edit.replacement and "publication receipt remain pending" in edit.replacement for edit in cp5217_edits):
        raise AssertionError("CP5217 baseline failure and cleanup history self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp5217" in edit.replacement for edit in cp5217_edits):
        raise AssertionError("CP5217 Makefile screen default self-test failed")
    if any("FTS-263" in edit.replacement for edit in cp5217_edits):
        raise AssertionError("CP5217 must refresh FTS-244 without adding a duplicate source ID")
    if any(edit.path == "GOAL_PROGRESS.md" for edit in cp5217_edits):
        raise AssertionError("CP5217 must remain open until publication receipt")
    completed_receipt_cp5217 = "## CP5217 source-inventory validation — 2026-12-31\n\n- Source commit abcdef1234567890 is verified on origin/master with zero ahead/behind; CP5217 is complete and CP5218 remains open."
    if not source_update_receipt_is_complete(completed_receipt_cp5217, "cp5217"):
        raise AssertionError("CP5217 completed receipt recognition self-test failed")
    if source_update_receipt_is_complete(CP5217_CLEANUP_PENDING, "cp5217"):
        raise AssertionError("CP5217 pending cleanup was mistaken for a completed receipt")

    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-cp5217-verify-test-") as scratch:
        fixture_root = Path(scratch)
        source_paths = {edit.path for edit in cp5217_edits} | {"GOAL_PROGRESS.md"}
        for relative in source_paths:
            source_path = ROOT / relative
            fixture_path = fixture_root / relative
            fixture_path.parent.mkdir(parents=True, exist_ok=True)
            atomic_write(fixture_path, source_path.read_bytes(), stat.S_IMODE(source_path.stat().st_mode))
        historical_crosswalk_edits = [
            edit
            for edit in cp5217_edits
            if edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "replace"
        ]
        historical_crosswalk = "\n".join(
            [edit.anchor for edit in historical_crosswalk_edits]
            + ["| FTS-244 | pre-CP5217 crosswalk fixture row |"]
        ) + "\n"
        atomic_write(
            fixture_root / "INSPIRATION_CROSSWALK.md",
            historical_crosswalk.encode("utf-8"),
            0o600,
        )
        historical_makefile_edit = next(
            edit for edit in cp5217_edits if edit.path == "make/fts-product-ideas.mk"
        )
        historical_makefile = f"{historical_makefile_edit.anchor}{historical_makefile_edit.old}\n"
        atomic_write(
            fixture_root / "make/fts-product-ideas.mk",
            historical_makefile.encode("utf-8"),
            0o600,
        )
        goal_heading = "## CP5217 — Tantivy PR #3402 current column-block screen"
        goal_seed = f"{goal_heading}\n\n{PENDING_CP5217}\n\n## Remaining gated optimization tasks — 2026-12-31\n"
        atomic_write(fixture_root / "GOAL_PROGRESS.md", goal_seed.encode("utf-8"), 0o600)
        original_root = ROOT
        ROOT = fixture_root
        try:
            plan("2026-12-31 16:35", True, "cp5217")
            verify_source_update("2026-12-31 16:35", "cp5217")
            receipt_cp5217("abcdef1234567890", "2026-12-31 16:45", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if goal_result.count(goal_heading) != 1 or "Refreshed existing FTS-244 from open, non-draft Tantivy PR #3402" not in goal_result:
                raise AssertionError("CP5217 receipt completion self-test failed")
            if "CP5218 — Screen the next distinct current Redpanda or FTS/Tantivy production mechanism" not in goal_result:
                raise AssertionError("CP5218 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "CP5217 is complete and CP5218 remains open" not in cleanup_result:
                raise AssertionError("CP5217 cleanup receipt self-test failed")
            verify_source_update("2026-12-31 16:35", "cp5217")
        finally:
            ROOT = original_root
    cp5218_edits = source_edits_cp5218("2027-01-01 05:22")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "line-set" and edit.anchor == "| FTS-061 |" and "b923a4feef6b52caf87405c02b277d27a6f3990c" in edit.replacement and "no comparative performance benchmark" in edit.replacement for edit in cp5218_edits):
        raise AssertionError("CP5218 current PR and performance evidence self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "line-set" and edit.anchor == "| FTS-061 |" and "CP5218" in edit.replacement and "no Hatrie-owned term-block format" in edit.replacement for edit in cp5218_edits):
        raise AssertionError("CP5218 cross-catalog ownership and exclusion self-test failed")
    adoption_rows = [edit.replacement for edit in cp5218_edits if edit.path == "CATALOG_ADOPTION.md" and edit.operation == "line-set"]
    if len(adoption_rows) != 2 or any("| excluded | CP5218 |" not in row for row in adoption_rows):
        raise AssertionError("CP5218 adoption rows must preserve both FTS-061 exclusions")
    if not any(edit.path == "CATALOG_ADOPTION.md" and edit.operation == "section-replace" and "1,099 unique IDs" in edit.replacement and "1,379 source-to-mechanism edges" in edit.replacement and "CP5218 refreshes existing FTS-061" in edit.replacement and re.search(r"zero\s+eligible", edit.replacement) for edit in cp5218_edits):
        raise AssertionError("CP5218 reconciled catalog totals self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "No comparative performance benchmark is reported" in edit.replacement and "No Hatrie implementation" in edit.replacement for edit in cp5218_edits):
        raise AssertionError("CP5218 benchmark evidence and no-local-run self-test failed")
    if not any(edit.path == "TMP_TEST_CLEANUP_20261010.md" and edit.operation == "insert-before" and edit.anchor == "## CP5217 source-inventory validation — 2026-12-31" and "No Hatrie-owned term-block format, production caller, exact attempt/failure, or matched timing exists." in edit.replacement for edit in cp5218_edits):
        raise AssertionError("CP5218 prior-attempt and cleanup-history self-test failed")
    if not any(edit.path == "make/fts-product-ideas.mk" and edit.operation == "line-replace" and "cp5218" in edit.replacement for edit in cp5218_edits):
        raise AssertionError("CP5218 Makefile screen default self-test failed")
    if not any(edit.path == "GOAL_PROGRESS.md" and edit.operation == "insert-before" and edit.anchor == PENDING_CP5218 and edit.replacement == "\n" + CP5218_HEADING for edit in cp5218_edits):
        raise AssertionError("CP5218 heading must be available to catalog validation while its checklist item stays pending")
    if any("FTS-263" in edit.replacement for edit in cp5218_edits):
        raise AssertionError("CP5218 must refresh FTS-061 without adding a duplicate source ID")
    if not source_update_receipt_is_complete("## CP5218 source-inventory validation — 2027-01-01\n\n- Source commit abcdef1234567890 is verified on origin/master with zero ahead/behind; CP5218 is complete and CP5219 remains open.", "cp5218"):
        raise AssertionError("CP5218 completed receipt recognition self-test failed")
    if source_update_receipt_is_complete(CP5218_CLEANUP_PENDING, "cp5218"):
        raise AssertionError("CP5218 pending cleanup was mistaken for a completed receipt")
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-cp5218-verify-test-") as scratch:
        fixture_root = Path(scratch)
        source_paths = {edit.path for edit in cp5218_edits}
        for relative in source_paths:
            source_path = ROOT / relative
            fixture_path = fixture_root / relative
            fixture_path.parent.mkdir(parents=True, exist_ok=True)
            atomic_write(fixture_path, source_path.read_bytes(), stat.S_IMODE(source_path.stat().st_mode))
        historical_crosswalk_edits = [
            edit
            for edit in cp5218_edits
            if edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "replace"
        ]
        historical_crosswalk = "\n".join(
            [edit.anchor for edit in historical_crosswalk_edits]
            + ["| FTS-061 | pre-CP5218 crosswalk fixture row |"]
        ) + "\n"
        atomic_write(
            fixture_root / "INSPIRATION_CROSSWALK.md",
            historical_crosswalk.encode("utf-8"),
            0o600,
        )
        historical_makefile_edit = next(
            edit for edit in cp5218_edits if edit.path == "make/fts-product-ideas.mk"
        )
        historical_makefile = f"{historical_makefile_edit.anchor}{historical_makefile_edit.old}\n"
        atomic_write(
            fixture_root / "make/fts-product-ideas.mk",
            historical_makefile.encode("utf-8"),
            0o600,
        )
        goal_seed = f"{PENDING_CP5218}\n"
        atomic_write(fixture_root / "GOAL_PROGRESS.md", goal_seed.encode("utf-8"), 0o600)
        original_root = ROOT
        ROOT = fixture_root
        try:
            plan("2027-01-01 05:22", True, "cp5218")
            verify_source_update("2027-01-01 05:22", "cp5218")
            receipt_cp5218("abcdef1234567890", "2027-01-01 05:30", "0:08")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "## CP5218 — Tantivy PR #3406 refresh of existing FTS-061 — 2027-01-01" not in goal_result or "CP5219 — next distinct current Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP5218 receipt completion or CP5219 handoff self-test failed")
            if not source_update_receipt_is_complete(cleanup_result, "cp5218"):
                raise AssertionError("CP5218 source receipt did not complete its cleanup record")
            verify_source_update("2027-01-01 05:22", "cp5218")
        finally:
            ROOT = original_root
    completed_receipt_cp4851 = "## CP4851 source-inventory validation — 2026-12-30\n\n- Source commit abcdef1234567890 is verified on origin/master with zero ahead/behind; CP4851 is complete and CP4852 remains open."
    if not source_update_receipt_is_complete(completed_receipt_cp4851, "cp4851"):
        raise AssertionError("CP4851 completed receipt recognition self-test failed")
    if source_update_receipt_is_complete(CP4851_CLEANUP_PENDING, "cp4851"):
        raise AssertionError("CP4851 pending cleanup was mistaken for a completed receipt")
    completed_receipt_cp4852 = "## CP4852 source-inventory validation — 2026-12-30\n\n- Source commit abcdef1234567890 is verified on origin/master with zero ahead/behind; CP4852 is complete and CP4853 remains open."
    if not source_update_receipt_is_complete(completed_receipt_cp4852, "cp4852"):
        raise AssertionError("CP4852 completed receipt recognition self-test failed")
    if source_update_receipt_is_complete(CP4852_CLEANUP_PENDING, "cp4852"):
        raise AssertionError("CP4852 pending cleanup was mistaken for a completed receipt")
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-cp4852-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write(fixture_root / "GOAL_PROGRESS.md", (PENDING_CP4852 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4852_CLEANUP_PENDING + "\n\n## CP4847 source-inventory validation — 2026-12-30\nolder receipt\n"
        atomic_write(fixture_root / "TMP_TEST_CLEANUP_20261010.md", cleanup_fixture.encode("utf-8"), 0o600)
        original_root = ROOT
        ROOT = fixture_root
        try:
            receipt_cp4852("abcdef1234567890", "2026-12-30 06:20", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "Screened open draft Tantivy PR #3077" not in goal_result:
                raise AssertionError("CP4852 receipt completion self-test failed")
            if "## CP4853 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4853 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4852 cleanup receipt self-test failed")
        finally:
            ROOT = original_root
    completed_receipt = "## CP4848 source-inventory validation — 2026-12-30\n\n- Source commit abcdef1234567890 is verified on origin/master with zero ahead/behind; CP4848 is complete and CP4849 remains open."
    if not source_update_receipt_is_complete(completed_receipt, "cp4848"):
        raise AssertionError("CP4848 completed receipt recognition self-test failed")
    if source_update_receipt_is_complete(CP4848_CLEANUP_PENDING, "cp4848"):
        raise AssertionError("CP4848 pending cleanup was mistaken for a completed receipt")
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-cp4848-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write(fixture_root / "GOAL_PROGRESS.md", (PENDING_CP4848 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4848_CLEANUP_PENDING + "\n\n## CP4847 source-inventory validation — 2026-12-30\nolder receipt\n"
        atomic_write(fixture_root / "TMP_TEST_CLEANUP_20261010.md", cleanup_fixture.encode("utf-8"), 0o600)
        original_root = ROOT
        ROOT = fixture_root
        try:
            receipt_cp4848("abcdef1234567890", "2026-12-30 02:50", "0:05")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "Screened open, non-draft OpenSearch PR #24147" not in goal_result:
                raise AssertionError("CP4848 receipt completion self-test failed")
            if "## CP4849 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4849 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4848 cleanup receipt self-test failed")
            if "the plan was not applied" not in cleanup_result or "candidate parity test" not in cleanup_result:
                raise AssertionError("CP4848 failure and candidate-test receipt evidence self-test failed")
            receipt_cp4848("abcdef1234567890", "2026-12-30 02:51", "0:06")
            refreshed_goal = read_text(fixture_root / "GOAL_PROGRESS.md")
            refreshed_cleanup = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if refreshed_goal.count("## CP4848 — OpenSearch PR #24147 nested rewrite permit-sharing screen") != 1:
                raise AssertionError("CP4848 receipt refresh duplicated its progress section")
            if "2026-12-30 02:51 (0:06)" not in refreshed_goal or "receipt refresh with an updated completion time" not in refreshed_cleanup:
                raise AssertionError("CP4848 receipt refresh self-test failed")
        finally:
            ROOT = original_root
    completed_receipt_cp4849 = "## CP4849 source-inventory validation — 2026-12-30\n\n- Source commit abcdef1234567890 is verified on origin/master with zero ahead/behind; CP4849 is complete and CP4850 remains open."
    if not source_update_receipt_is_complete(completed_receipt_cp4849, "cp4849"):
        raise AssertionError("CP4849 completed receipt recognition self-test failed")
    if source_update_receipt_is_complete(CP4849_CLEANUP_PENDING, "cp4849"):
        raise AssertionError("CP4849 pending cleanup was mistaken for a completed receipt")
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-cp4849-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write(fixture_root / "GOAL_PROGRESS.md", (PENDING_CP4849 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4849_CLEANUP_PENDING + "\n\n## CP4847 source-inventory validation — 2026-12-30\nolder receipt\n"
        atomic_write(fixture_root / "TMP_TEST_CLEANUP_20261010.md", cleanup_fixture.encode("utf-8"), 0o600)
        original_root = ROOT
        ROOT = fixture_root
        try:
            receipt_cp4849("abcdef1234567890", "2026-12-30 03:50", "0:05")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "Screened open Lucene PR #17215" not in goal_result:
                raise AssertionError("CP4849 receipt completion self-test failed")
            if "## CP4850 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4850 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4849 cleanup receipt self-test failed")
            receipt_cp4849("abcdef1234567890", "2026-12-30 03:51", "0:06")
            refreshed_goal = read_text(fixture_root / "GOAL_PROGRESS.md")
            refreshed_cleanup = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if refreshed_goal.count("## CP4849 — Lucene PR #17215 live-document rank remapping screen") != 1:
                raise AssertionError("CP4849 receipt refresh duplicated its progress section")
            if "2026-12-30 03:51 (0:06)" not in refreshed_goal or "Refreshing the receipt with the later final-verification time" not in refreshed_cleanup:
                raise AssertionError("CP4849 receipt refresh self-test failed")
        finally:
            ROOT = original_root
    completed_receipt_cp4850 = "## CP4850 source-inventory validation — 2026-12-30\n\n- Source commit abcdef1234567890 is verified on origin/master with zero ahead/behind; CP4850 is complete and CP4851 remains open."
    if not source_update_receipt_is_complete(completed_receipt_cp4850, "cp4850"):
        raise AssertionError("CP4850 completed receipt recognition self-test failed")
    if source_update_receipt_is_complete(CP4850_CLEANUP_PENDING, "cp4850"):
        raise AssertionError("CP4850 pending cleanup was mistaken for a completed receipt")
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-cp4850-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write(fixture_root / "GOAL_PROGRESS.md", (PENDING_CP4850 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4850_CLEANUP_PENDING + "\n\n## CP4847 source-inventory validation — 2026-12-30\nolder receipt\n"
        atomic_write(fixture_root / "TMP_TEST_CLEANUP_20261010.md", cleanup_fixture.encode("utf-8"), 0o600)
        original_root = ROOT
        ROOT = fixture_root
        try:
            receipt_cp4850("abcdef1234567890", "2026-12-30 04:25", "0:05")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "Screened open, non-draft Tantivy PR #3205" not in goal_result:
                raise AssertionError("CP4850 receipt completion self-test failed")
            if "## CP4851 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4851 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4850 cleanup receipt self-test failed")
            receipt_cp4850("abcdef1234567890", "2026-12-30 04:26", "0:06")
            refreshed_goal = read_text(fixture_root / "GOAL_PROGRESS.md")
            refreshed_cleanup = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if refreshed_goal.count("## CP4850 — Tantivy PR #3205 computed-text aggregation memory accounting screen") != 1:
                raise AssertionError("CP4850 receipt refresh duplicated its progress section")
            if "2026-12-30 04:26 (0:06)" not in refreshed_goal or "CP4850 is complete" not in refreshed_cleanup:
                raise AssertionError("CP4850 receipt refresh self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-cp4851-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write(fixture_root / "GOAL_PROGRESS.md", (PENDING_CP4851 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4851_CLEANUP_PENDING + "\n\n## CP4847 source-inventory validation — 2026-12-30\nolder receipt\n"
        atomic_write(fixture_root / "TMP_TEST_CLEANUP_20261010.md", cleanup_fixture.encode("utf-8"), 0o600)
        original_root = ROOT
        ROOT = fixture_root
        try:
            receipt_cp4851("abcdef1234567890", "2026-12-30 05:15", "0:05")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "Screened open, non-draft Tantivy PR #3331" not in goal_result:
                raise AssertionError("CP4851 receipt completion self-test failed")
            if "## CP4852 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4852 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4851 cleanup receipt self-test failed")
            receipt_cp4851("abcdef1234567890", "2026-12-30 05:16", "0:06")
            refreshed_goal = read_text(fixture_root / "GOAL_PROGRESS.md")
            refreshed_cleanup = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if refreshed_goal.count("## CP4851 — Tantivy PR #3331 block-wise u64 column encoding screen") != 1:
                raise AssertionError("CP4851 receipt refresh duplicated its progress section")
            if "2026-12-30 05:16 (0:06)" not in refreshed_goal or "CP4851 is complete" not in refreshed_cleanup:
                raise AssertionError("CP4851 receipt refresh self-test failed")
        finally:
            ROOT = original_root
    # CP4854's full-plan replay is historical now that the current map has
    # 255 rows. Its source-row assertions above remain covered; don't replay
    # that superseded 253-row anchor against the current published catalog.
    completed_receipt_cp4854 = "## CP4854 source-inventory validation — 2026-12-30\n\n- Source commit abcdef1234567890 is verified on origin/master with zero ahead/behind; CP4854 is complete and CP4855 remains open."
    if not source_update_receipt_is_complete(completed_receipt_cp4854, "cp4854"):
        raise AssertionError("CP4854 completed receipt recognition self-test failed")
    if source_update_receipt_is_complete(CP4854_CLEANUP_PENDING, "cp4854"):
        raise AssertionError("CP4854 pending cleanup was mistaken for a completed receipt")
    cp4837_edits = source_edits_cp4837("2026-12-29 22:40")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and edit.operation == "line-replace" and edit.anchor == "| FTS-184 |" and "#16811" in edit.replacement for edit in cp4837_edits):
        raise AssertionError("CP4837 existing FTS-184 source update self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "line-replace" and edit.anchor == "| FTS-184 |" and "#16811" in edit.replacement for edit in cp4837_edits):
        raise AssertionError("CP4837 FTS-184 crosswalk update self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and edit.operation == "line-set" and edit.anchor == "| vector-exact-filter |" and "CP4379 |" in edit.replacement for edit in cp4837_edits):
        raise AssertionError("CP4837 adoption evidence self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "Lucene PR #16811" in edit.replacement for edit in cp4837_edits):
        raise AssertionError("CP4837 source benchmark evidence self-test failed")
    if any("FTS-244" in edit.replacement for edit in cp4837_edits):
        raise AssertionError("CP4837 duplicate FTS ID self-test failed")
    sample = "before\n| FTS-227 | old row\nafter\n"
    edit = Edit("fixture.md", "insert-after", "| FTS-227 |", "| FTS-228 | new row |")
    changed = apply_edit(sample, edit)
    if changed != "before\n| FTS-227 | old row\n| FTS-228 | new row |\nafter\n":
        raise AssertionError("insert-after self-test failed")
    if apply_edit(changed, edit) != changed:
        raise AssertionError("idempotent insert self-test failed")
    fts233_sample = "| FTS-232 | prior row |\n"
    fts233_insert = Edit("fixture.md", "insert-after", "| FTS-232 |", FTS_233_PRODUCT_ROW_CP4819)
    fts233_result = apply_edit(fts233_sample, fts233_insert)
    if "| FTS-233 |" not in fts233_result or apply_edit(fts233_result, fts233_insert) != fts233_result:
        raise AssertionError("FTS-233 row insertion/idempotence self-test failed")
    section_edit = Edit("fixture.md", "insert-before", "## CP4808", "## CP4811 source screen\nnew evidence\n")
    section_text = apply_edit("## CP4808\nold evidence\n", section_edit)
    section_text = section_text.replace("new evidence", "new evidence\nupdated note")
    if apply_edit(section_text, section_edit) != section_text:
        raise AssertionError("insert-before section idempotency self-test failed")
    replace_edit = Edit("fixture.md", "replace", "old row", "new row")
    replaced = apply_edit(sample, replace_edit)
    if "old row" in replaced or apply_edit(replaced, replace_edit) != replaced:
        raise AssertionError("replace self-test failed")
    line_set_edit = Edit("fixture.md", "line-set", "| FTS-227 |", "| FTS-227 | canonical row |")
    line_set = apply_edit(sample, line_set_edit)
    if line_set != "before\n| FTS-227 | canonical row |\nafter\n" or apply_edit(line_set, line_set_edit) != line_set:
        raise AssertionError("line-set idempotence self-test failed")
    overlapping_replace = Edit("fixture.md", "line-replace", "| FTS-227 |", "| FTS-227 | old row; evidence |", old="old row")
    overlapping_text = "before\n| FTS-227 | old row; evidence |\nafter\n"
    if apply_edit(overlapping_text, overlapping_replace) != overlapping_text:
        raise AssertionError("overlapping line-replace idempotence self-test failed")
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-update-test-") as scratch:
        path = Path(scratch) / "fixture.md"
        atomic_write(path, changed.encode("utf-8"), 0o600)
        if read_text(path) != changed or stat.S_IMODE(path.stat().st_mode) != 0o600:
            raise AssertionError("atomic-write self-test failed")
    original_root = ROOT
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4815 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4815_CLEANUP_PENDING + "\n\n## CP4814 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4815("abcdef1234567890", "2026-12-29 14:15", "01:23")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-29 14:15 (01:23) CP4815 screened" not in goal_result:
                raise AssertionError("CP4815 receipt completion self-test failed")
            if "## CP4816 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4816 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4815 cleanup receipt self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4835 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4835_CLEANUP_PENDING + "\n\n## CP4834 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4835("abcdef1234567890", "2026-12-29 22:05", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-29 22:05 (0:10) Screened open, non-draft Lucene PR #17150" not in goal_result:
                raise AssertionError("CP4835 receipt completion self-test failed")
            if "## CP4836 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4836 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4835 cleanup receipt self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4836 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4836_CLEANUP_PENDING + "\n\n## CP4835 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4836("abcdef1234567890", "2026-12-29 22:30", "0:12")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-29 22:30 (0:12) Screened open, non-draft Lucene PR #17210" not in goal_result:
                raise AssertionError("CP4836 receipt completion self-test failed")
            if "## CP4837 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4837 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4836 cleanup receipt self-test failed")
            if "Both failures occurred before catalog writes" not in cleanup_result:
                raise AssertionError("CP4836 failed-attempt receipt self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4837 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4837_CLEANUP_PENDING + "\n\n## CP4836 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        adoption_fixture = "| vector-exact-filter | FTS-184 | represented | CP4379 | updated filtered vector evidence.\n"
        atomic_write((fixture_root / "CATALOG_ADOPTION.md"), adoption_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4837("abcdef1234567890", "2026-12-29 22:45", "0:12")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            adoption_result = read_text(fixture_root / "CATALOG_ADOPTION.md")
            if "- [x] 2026-12-29 22:45 (0:12) Screened open, non-draft Lucene PR #16811" not in goal_result:
                raise AssertionError("CP4837 receipt completion self-test failed")
            if "## CP4838 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4838 receipt handoff self-test failed")
            if "abcdef1234567890" not in cleanup_result or "Both failed before any catalog writes" not in cleanup_result:
                raise AssertionError("CP4837 cleanup receipt self-test failed")
            if adoption_result != adoption_fixture:
                raise AssertionError("CP4837 receipt must preserve the existing adoption checkpoint ID")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4838 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4838_CLEANUP_PENDING + "\n\n## CP4837 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4838("abcdef1234567890", "2026-12-29 23:20", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-29 23:20 (0:10) Screened draft Tantivy PR #3402" not in goal_result:
                raise AssertionError("CP4838 receipt completion self-test failed")
            if "## CP4839 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4839 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4838 cleanup receipt self-test failed")
            if "first CP4838 updater self-test" not in cleanup_result:
                raise AssertionError("CP4838 failed-attempt receipt self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4839 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4839_CLEANUP_PENDING + "\n\n## CP4838 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4839("abcdef1234567890", "2026-12-29 23:35", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-29 23:35 (0:10) Screened open draft Tantivy PR #3401" not in goal_result:
                raise AssertionError("CP4839 receipt completion self-test failed")
            if "## CP4840 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4840 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4839 cleanup receipt self-test failed")
            if "first `make -s test-fts-source-catalog-update` failed" not in cleanup_result:
                raise AssertionError("CP4839 failed-attempt receipt self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4840 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4840_CLEANUP_PENDING + "\n\n## CP4839 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4840("abcdef1234567890", "2026-12-29 23:50", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-29 23:50 (0:10) Screened open draft Tantivy PR #3400" not in goal_result:
                raise AssertionError("CP4840 receipt completion self-test failed")
            if "## CP4841 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4841 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4840 cleanup receipt self-test failed")
            if "first `make -s test-fts-source-catalog-update` failed" not in cleanup_result:
                raise AssertionError("CP4840 failed-attempt receipt self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4841 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4841_CLEANUP_PENDING + "\n\n## CP4840 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4841("abcdef1234567890", "2026-12-30 10:10", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-30 10:10 (0:10) Screened open draft Tantivy PR #3303" not in goal_result:
                raise AssertionError("CP4841 receipt completion self-test failed")
            if "## CP4842 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4842 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4841 cleanup receipt self-test failed")
            if "local code-lookup build failed after AST extraction" not in cleanup_result:
                raise AssertionError("CP4841 failed-attempt receipt self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4845 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4845_CLEANUP_PENDING + "\n\n## CP4844 source screen — 2026-12-30\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4845("abcdef1234567890", "2026-12-30 12:30", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-30 12:30 (0:10) Screened open, non-draft Tantivy PR #3231" not in goal_result:
                raise AssertionError("CP4845 receipt completion self-test failed")
            if "## CP4846 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4846 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4845 cleanup receipt self-test failed")
            if "27 ignored local helpers" not in cleanup_result:
                raise AssertionError("CP4845 ignored-path classification self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4834 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4834_CLEANUP_PENDING + "\n\n## CP4833 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4834("abcdef1234567890", "2026-12-29 21:45", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-29 21:45 (0:10) Screened open, non-draft Lucene PR #17127" not in goal_result:
                raise AssertionError("CP4834 receipt completion self-test failed")
            if "## CP4835 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4835 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4834 cleanup receipt self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4825 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4825_CLEANUP_PENDING + "\n\n## CP4824 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4825("abcdef1234567890", "2026-12-29 18:36", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-29 18:36 (0:10) Screened open, non-draft Tantivy PR #3215" not in goal_result:
                raise AssertionError("CP4825 receipt completion self-test failed")
            if "## CP4826 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4826 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4825 cleanup receipt self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4827 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4827_CLEANUP_PENDING + "\n\n## CP4825 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4827("abcdef1234567890", "2026-12-29 19:06", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-29 19:06 (0:10) Screened open, non-draft Tantivy PR #3383" not in goal_result:
                raise AssertionError("CP4827 receipt completion self-test failed")
            if "## CP4828 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4828 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4827 cleanup receipt self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4828 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4828_CLEANUP_PENDING + "\n\n## CP4827 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4828("abcdef1234567890", "2026-12-29 19:17", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-29 19:17 (0:10) Screened open, non-draft Tantivy PR #3371" not in goal_result:
                raise AssertionError("CP4828 receipt completion self-test failed")
            if "## CP4829 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4829 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4828 cleanup receipt self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4829 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4829_CLEANUP_PENDING + "\n\n## CP4828 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4829("abcdef1234567890", "2026-12-29 19:30", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-29 19:30 (0:10) Screened open, non-draft Tantivy PR #3367" not in goal_result:
                raise AssertionError("CP4829 receipt completion self-test failed")
            if "## CP4830 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4830 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4829 cleanup receipt self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4830 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4830_CLEANUP_PENDING + "\n\n## CP4829 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4830("abcdef1234567890", "2026-12-29 20:00", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-29 20:00 (0:10) Screened draft Tantivy PR #3336" not in goal_result:
                raise AssertionError("CP4830 receipt completion self-test failed")
            if "## CP4831 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4831 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4830 cleanup receipt self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4831 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4831_CLEANUP_PENDING + "\n\n## CP4830 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4831("abcdef1234567890", "2026-12-29 20:45", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-29 20:45 (0:10) Screened open, non-draft Tantivy PR #3397" not in goal_result:
                raise AssertionError("CP4831 receipt completion self-test failed")
            if "## CP4832 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4832 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4831 cleanup receipt self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4833 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4833_CLEANUP_PENDING + "\n\n## CP4832 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4833("abcdef1234567890", "2026-12-29 21:30", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-29 21:30 (0:10) Screened open, non-draft Lucene PR #16843" not in goal_result:
                raise AssertionError("CP4833 receipt completion self-test failed")
            if "## CP4834 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4834 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4833 cleanup receipt self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4823 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4823_CLEANUP_PENDING + "\n\n## CP4822 exact temporary cleanup helper — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4823("abcdef1234567890", "2026-12-29 18:00", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-29 18:00 (0:10) Screened open Tantivy issue #3375" not in goal_result:
                raise AssertionError("CP4823 receipt completion self-test failed")
            if "## CP4824 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4824 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4823 cleanup receipt self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4824 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4824_CLEANUP_PENDING + "\n\n## CP4823 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4824("abcdef1234567890", "2026-12-29 18:20", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-29 18:20 (0:10) Refreshed existing FTS-221" not in goal_result:
                raise AssertionError("CP4824 receipt completion self-test failed")
            if "## CP4825 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4825 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4824 cleanup receipt self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4816 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4816_CLEANUP_PENDING + "\n\n## CP4815 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4816("abcdef1234567890", "2026-12-29 14:25", "00:47")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-29 14:25 (00:47) CP4816 screened" not in goal_result:
                raise AssertionError("CP4816 receipt completion self-test failed")
            if "## CP4817 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4817 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4816 cleanup receipt self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4817 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4817_CLEANUP_PENDING + "\n\n## CP4816 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4817("abcdef1234567890", "2026-12-29 14:40", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-29 14:40 (0:10) CP4817 reconciled" not in goal_result:
                raise AssertionError("CP4817 receipt completion self-test failed")
            if "## CP4818 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4818 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4817 cleanup receipt self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4818 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4818_CLEANUP_PENDING + "\n\n## CP4817 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4818("abcdef1234567890", "2026-12-29 15:00", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "## CP4818 — Tantivy PR #3368 dictionary-block decode and term-ordinal memoization" not in goal_result:
                raise AssertionError("CP4818 receipt checkpoint heading was not preserved")
            if "- [x] 2026-12-29 15:00 (0:10) CP4818 screened" not in goal_result:
                raise AssertionError("CP4818 receipt completion self-test failed")
            if "## CP4819 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4819 receipt handoff self-test failed")
            if "source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4818 cleanup receipt self-test failed")
            legacy_result = goal_result.replace(
                "## CP4818 — Tantivy PR #3368 dictionary-block decode and term-ordinal memoization\n\n",
                "",
                1,
            )
            atomic_write((fixture_root / "GOAL_PROGRESS.md"), legacy_result.encode("utf-8"), 0o600)
            receipt_cp4818("abcdef1234567890", "2026-12-29 15:00", "0:10")
            repaired_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            if "## CP4818 — Tantivy PR #3368 dictionary-block decode and term-ordinal memoization" not in repaired_result:
                raise AssertionError("CP4818 receipt did not repair a legacy completed bullet")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (OLD_CP4819 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4819_CLEANUP_PENDING + "\n\n## CP4818 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4819("abcdef1234567890", "2026-12-29 15:46", "0:01")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-29 15:46 (0:01) CP4819 screened" not in goal_result:
                raise AssertionError("CP4819 receipt completion self-test failed")
            if "## CP4820 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4820 receipt handoff self-test failed")
            if "source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4819 cleanup receipt self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4820 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4820_CLEANUP_PENDING + "\n\n## CP4819 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4820("abcdef1234567890", "2026-12-29 16:25", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-29 16:25 (0:10) Screened open Tantivy issue #3389" not in goal_result:
                raise AssertionError("CP4820 receipt completion self-test failed")
            if "## CP4821 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4821 receipt handoff self-test failed")
            if "source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4820 cleanup receipt self-test failed")
        finally:
            ROOT = original_root
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-receipt-test-") as scratch:
        fixture_root = Path(scratch)
        atomic_write((fixture_root / "GOAL_PROGRESS.md"), (PENDING_CP4821 + "\n").encode("utf-8"), 0o600)
        cleanup_fixture = CP4821_CLEANUP_PENDING + "\n\n## CP4820 source-inventory validation — 2026-12-29\nolder receipt\n"
        atomic_write((fixture_root / "TMP_TEST_CLEANUP_20261010.md"), cleanup_fixture.encode("utf-8"), 0o600)
        ROOT = fixture_root
        try:
            receipt_cp4821("abcdef1234567890", "2026-12-29 16:40", "0:10")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "- [x] 2026-12-29 16:40 (0:10) Screened open, non-draft Lucene PR #17173" not in goal_result:
                raise AssertionError("CP4821 receipt completion self-test failed")
            if "## CP4822 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_result:
                raise AssertionError("CP4822 receipt handoff self-test failed")
            if "Source commit abcdef1234567890" not in cleanup_result or "older receipt" not in cleanup_result:
                raise AssertionError("CP4821 cleanup receipt self-test failed")
        finally:
            ROOT = original_root
    print("FTS source update helper self-test: passed")


def self_test_cp5219() -> None:
    global ROOT
    edits = source_edits_cp5219("2027-01-01 10:00")
    product = next(
        edit.replacement
        for edit in edits
        if edit.path == "FTS_PRODUCT_IDEAS.md" and edit.anchor == "| FTS-057 |"
    )
    crosswalk = next(
        edit.replacement
        for edit in edits
        if edit.path == "INSPIRATION_CROSSWALK.md" and edit.anchor == "| FTS-057 |"
    )
    adoption = next(
        edit.replacement
        for edit in edits
        if edit.path == "CATALOG_ADOPTION.md" and edit.anchor == "| generated-ranking-ties |"
    )
    benchmark = next(
        edit.replacement
        for edit in edits
        if edit.path == "BENCHMARK.md" and edit.operation == "append"
    )
    snapshot = next(
        edit.replacement
        for edit in edits
        if edit.path == "CATALOG_ADOPTION.md" and edit.operation == "section-replace"
    )
    required = (
        (product, ("#3408", "9d3b883b41c5291893b48f858b50415955cac0f8", "test-all", "No comparative performance benchmark")),
        (crosswalk, ("CP5219", "FTS-057", "no generated segment ID", "No exact local attempt or timing")),
        (adoption, ("| generated-ranking-ties | FTS-057 | excluded | CP5219 |", "52950654528", "No exact local attempt or timing")),
        (benchmark, ("CP5219", "52950654528", "term_weight.rs:129:26", "StrictlySortedU32Slice", "no local benchmark or candidate timing ran")),
        (snapshot, ("1,099 unique IDs", "1,379 source-to-mechanism edges", "CP5219")),
    )
    missing = [
        (text[:48], fragment)
        for text, fragments in required
        for fragment in fragments
        if fragment not in text
    ]
    if missing:
        raise AssertionError(f"CP5219 source, ownership, CI failure, or unchanged-count evidence is incomplete: {missing!r}")
    if not re.search(r"zero\s+eligible", snapshot):
        raise AssertionError("CP5219 global eligible count is missing")
    if any("FTS-263" in edit.replacement for edit in edits):
        raise AssertionError("CP5219 refresh must not add a duplicate FTS source ID")
    if not any(edit.path == "make/fts-product-ideas.mk" and "cp5219" in edit.replacement for edit in edits):
        raise AssertionError("CP5219 Makefile screen default is missing")
    if not any(edit.path == "GOAL_PROGRESS.md" and edit.operation == "replace" and edit.anchor == CP5219_PREVIOUS_HEADING for edit in edits):
        raise AssertionError("CP5219 progress heading is missing")
    if not any(edit.path == "TMP_TEST_CLEANUP_20261010.md" and edit.operation in ("insert-before", "section-replace") for edit in edits):
        raise AssertionError("CP5219 cleanup and failed-attempt evidence is missing")
    cleanup = next(edit.replacement for edit in edits if edit.path == "TMP_TEST_CLEANUP_20261010.md")
    if "UnboundLocalError" not in cleanup or "current CI run ID" not in cleanup:
        raise AssertionError("CP5219 test-failure history is incomplete")
    if not any(edit.path == "FTS_PRODUCT_IDEAS.md" and "262 patterns" in edit.replacement for edit in edits):
        raise AssertionError("CP5219 supplementary FTS row count is stale")

    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-cp5219-verify-test-") as scratch:
        fixture_root = Path(scratch)
        source_paths = {edit.path for edit in edits}
        for relative in source_paths:
            source_path = ROOT / relative
            fixture_path = fixture_root / relative
            fixture_path.parent.mkdir(parents=True, exist_ok=True)
            atomic_write(fixture_path, source_path.read_bytes(), stat.S_IMODE(source_path.stat().st_mode))
        atomic_write(
            fixture_root / "GOAL_PROGRESS.md",
            f"{CP5219_PREVIOUS_HEADING}\n\n{PENDING_CP5219}\n".encode("utf-8"),
            0o600,
        )
        original_root = ROOT
        ROOT = fixture_root
        try:
            plan("2027-01-01 10:26", True, "cp5219")
            verify_source_update("2027-01-01 10:26", "cp5219")
            receipt_cp5219("abcdef1234567890", "2027-01-01 10:30", "0:08")
            verify_source_update("2027-01-01 10:26", "cp5219")
            goal_result = read_text(fixture_root / "GOAL_PROGRESS.md")
            cleanup_result = read_text(fixture_root / "TMP_TEST_CLEANUP_20261010.md")
            if "CP5219 refreshed existing FTS-057" not in goal_result or "CP5220 — next distinct" not in goal_result:
                raise AssertionError("CP5219 receipt completion or handoff failed")
            if not source_update_receipt_is_complete(cleanup_result, "cp5219"):
                raise AssertionError("CP5219 source receipt was not recognized")
        finally:
            ROOT = original_root
    print("CP5219 source update self-test: passed")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", nargs="?", choices=("plan", "apply", "verify", "receipt"))
    parser.add_argument("--screen", choices=("cp4810", "cp4811", "cp4812", "cp4813", "cp4814", "cp4815", "cp4816", "cp4817", "cp4818", "cp4819", "cp4820", "cp4821", "cp4823", "cp4824", "cp4825", "cp4827", "cp4828", "cp4829", "cp4830", "cp4831", "cp4833", "cp4834", "cp4835", "cp4836", "cp4837", "cp4838", "cp4839", "cp4840", "cp4841", "cp4845", "cp4846", "cp4847", "cp4848", "cp4849", "cp4850", "cp4851", "cp4852", "cp4854", "cp4855", "cp4857", "cp4858", "cp4859", "cp4860", "cp5217", "cp5218", "cp5219"), default="cp5219")
    parser.add_argument("--snapshot-at", default="")
    parser.add_argument("--source-commit", default="")
    parser.add_argument("--completed-at", default="")
    parser.add_argument("--elapsed", default="")
    parser.add_argument("--self-test", action="store_true")
    parser.add_argument("--receipt-self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        self_test()
        self_test_cp5219()
        return 0
    if args.receipt_self_test:
        self_test_cp5217_receipt()
        self_test_cp5218_receipt()
        self_test_cp5219_receipt()
        return 0
    if args.stage == "receipt":
        if args.screen == "cp4810":
            receipt(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4811":
            receipt_cp4811(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4812":
            receipt_cp4812(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4814":
            receipt_cp4814(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4815":
            receipt_cp4815(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4816":
            receipt_cp4816(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4817":
            receipt_cp4817(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4818":
            receipt_cp4818(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4819":
            receipt_cp4819(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4820":
            receipt_cp4820(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4821":
            receipt_cp4821(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4823":
            receipt_cp4823(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4824":
            receipt_cp4824(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4825":
            receipt_cp4825(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4827":
            receipt_cp4827(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4828":
            receipt_cp4828(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4829":
            receipt_cp4829(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4830":
            receipt_cp4830(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4831":
            receipt_cp4831(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4833":
            receipt_cp4833(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4834":
            receipt_cp4834(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4835":
            receipt_cp4835(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4836":
            receipt_cp4836(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4837":
            receipt_cp4837(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4838":
            receipt_cp4838(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4839":
            receipt_cp4839(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4840":
            receipt_cp4840(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4841":
            receipt_cp4841(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4845":
            receipt_cp4845(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4846":
            receipt_cp4846(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4847":
            receipt_cp4847(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4848":
            receipt_cp4848(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4849":
            receipt_cp4849(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4850":
            receipt_cp4850(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4851":
            receipt_cp4851(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4852":
            receipt_cp4852(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4854":
            receipt_cp4854(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4855":
            receipt_cp4855(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4857":
            receipt_cp4857(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4858":
            receipt_cp4858(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4859":
            receipt_cp4859(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp4860":
            receipt_cp4860(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp5217":
            receipt_cp5217(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp5218":
            receipt_cp5218(args.source_commit, args.completed_at, args.elapsed)
        elif args.screen == "cp5219":
            receipt_cp5219(args.source_commit, args.completed_at, args.elapsed)
        else:
            receipt_cp4813(args.source_commit, args.completed_at, args.elapsed)
        return 0
    if not args.snapshot_at or not re.fullmatch(r"2026-12-(?:29|30|31) [0-2][0-9]:[0-5][0-9]|2027-01-01 [0-2][0-9]:[0-5][0-9]", args.snapshot_at):
        parser.error("--snapshot-at must be 2026-12-29 through 2027-01-01 HH:MM in Asia/Singapore")
    if args.stage == "plan":
        plan(args.snapshot_at, False, args.screen)
    elif args.stage == "apply":
        plan(args.snapshot_at, True, args.screen)
    elif args.stage == "verify":
        verify_source_update(args.snapshot_at, args.screen)
    else:
        parser.error("a stage is required")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
