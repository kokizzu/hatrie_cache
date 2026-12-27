# Optimization recovery history

## 2026-12-27 — CP4517 wider packed integer encoder

Keep rpd207carry 001–003 closed. With the original count scratch,
advancing the payload slice grew the encoder frame from 120 to 128 B.
Indexing either the payload or the full output grew it to 136 B.
All passed wire checks. Only 004 removes the scratch copy and uses
direct count encoding, reducing the frame to 80 B. No production
rollback was needed. Keep CP4494 sub-byte timing separate.

## 2026-12-27 — CP4513 FTS-208 layouts

Keep 001 closed. Reject 002 (filter during token resolution with
a missing flag and first ID fallback) and 003 (compact resolved IDs
and keep at least one for ordinary enumeration). Public frames grew
480 to 496 and 488 B respectively. Both callbacks stayed at 104 B.
Only 004, sizing the other postings while selecting the seed, matched
both baseline frames. No production rollback needed.

## 2026-12-27 — CP4512 Boolean posting frame regressions

Retire fts002ids-001 and fts208-001 unchanged. The private ID
probe reduced the public frame from 480 to 352 B but grew its
callback from 104 to 112 B. Universal pruning kept the callback
and grew the public frame to 488 B. Require a revised layout
matching or improving both baseline frames and recheck parity,
race and query bytes before paired controls. No production rollback.

## 2026-12-27 — CP4510 reject exact-width UUID scratch

The 001 candidate changed the capacity visible to a caller's underlying
reader on a direct 16-byte read. The new public regression failed only
on the trial (40.15s including builds of 19.59/20.18s). Never promote
or time 001. Preserve the original capacity on direct reads in 002.
The revised value frame loses the previous 8 B saving and matches
primary. No production rollback was needed.

## 2026-12-27 — CP4509 incomplete RowBinary profile

The first primary mixed process exited 1 after the 3.83s build
(4.61s total). Captured output was missing from the exception.
Discard the partial run. A regression test now requires the arm,
workload and bounded subprocess output on failure. Two subsequent
complete runs matched across all workloads. The cause remains unknown.
If it recurs, inspect the new diagnostic before repeating the profile.

## 2026-12-27 — CP4508 buffered RowBinary stream reader

Do not time the unchanged CP4322 combined overlay. Despite six
heap reductions, readSQLRowBinaryStreamValue grew from 152 to
200 B on Go 1.26.11 linux/amd64. The caller remained 416 B.
Keep both frames bounded on a revised candidate and retain
TestRPD159Cursor, including caller read state after malformed input.

## 2026-12-27 — CP4504 ranked links with int fallback

With Go 1.26.11 linux/amd64 the conditional int map grew the public
frame from 736 to 768 B (8.94s, builds 0.48/3.91s). Constructing
a zero-hint map and dropping it on the linked path grew it to 776 B
(8.83s, builds 0.49/3.67s). Both passed parity. Do not time either.
The uint32 fallback measured 704 B. Keep its timing independent of
the map-only variant.

## 2026-12-27 — CP4503 FTS-150 fixed query positions

Do not rerun CP4337 unchanged. The 256-entry uint16 array raises
the public frame from 736 to 1272 B and the callback from 248 to
256 B. Five cases have no heap savings, including both map fallbacks.
Keep production unchanged. Require a different storage layout with
no fallback frame growth before timing. See CP4503 in BENCHMARK.md.

## 2026-12-27 — CP4501 ranked bulk initialization

The guarded FTS-113 overlay grows the scoring callback from 248 to
256 B on Go 1.26.11 linux/amd64. CP4484 typed insertion keeps the
primary frame, ties seven query byte totals and saves 1,600 B more
on custom K1. Keep the guarded bulk version out of production.
Preserve the CP4289 NaN counterexample against unconditional filling.
Reuse these profiles unless inputs or toolchain change. No CPU verdict.

## 2026-12-27 — CP4498 compact sizing frame reader

The ordinary amd64 frame parser rejected compactUint64DefaultPayloadSize
before candidate inspection. Go 1.26.11 saves BP without reserving
additional bytes. Use the validated saved-BP parser for this helper.
The failed inspection did not measure candidate performance.

## 2026-12-27 — CP4497 suppressed bitmap decoder

Reject the nested loop over bitmap bytes clearing the lowest set
bit after each value. It raised the suppressed decoder frame from
64 to 104 B on Go 1.26.11 linux/amd64. Keep the single-index seek
with a 64 B frame for timing. Both used one allocation per call.

## 2026-12-27 — CP4490 delayed term IDs

Do not repeat the fused MatchAnyInto lookup that holds the first ID
in a scalar and makes a length-one slice on the second partial hit.
It passed parity but added 8–32 B and one allocation per call in six
cases. Keeping the original capacity from the start removed the growth.
See CP4490 in BENCHMARK.md.

## 2026-12-27 — CP4487 typed root repair

Removing the remaining heap interface calls from CP4485 grew
MatchRankedInto to 792 bytes from 744 in CP4485 and 736 on primary.
The marginal heap savings were 24 or 40 bytes on hits and zero on
misses. Park this layout. Do not repeat it as a new root repair
mechanism or infer peak memory from frame sizes.

## 2026-12-27 — CP4486 ranked heap reservation placement

Computing the bounded capacity then constructing the heap once still
grew the public frame by eight bytes. Reserving inside the scoring
callback on the first accepted hit also grew the callback by 16 bytes.
Neither improved CP4485 allocated bytes. Park both layouts and avoid
repeating these placement changes. FTS-205 alone still matches both
primary frames and remains the first timing candidate.

## 2026-12-27 — CP4485 combined ranked storage

The combined FTS-205 and FTS-206 trial passed parity and race but
reserving after initializing an empty heap grew MatchRankedInto
by eight bytes. Do not repeat this layout as a new trial. Check a
single capacity-based initialization against both primary frames
and the CP4485 allocation table. Keep the custom K1 fallback.

## 2026-12-27 — CP4474 advancing decoder

Advancing slices after 16/32/64-bit reads passed parity but still
grew the public decoder frame from 64 to 72 bytes, including generic
fallback calls. Keep this variant for comparison. Avoid repeating
it unchanged. The inline writer matched primary at 120 bytes.

## 2026-12-27 — CP4473 numeric stack tradeoffs

The shared writer call grew EncodeBitPackedUint64 by 24 bytes.
Indexed reads grew DecodeBitPackedUint64 by 16 bytes. Preserve
both for comparison only. Avoid repeating either as a new trial.
The first RPD-204 inspection stopped on an unfamiliar helper
prologue (7.82s). A diagnostic build (8.14s) showed a saved BP
without additional reservation. The codec reader now checks for
that specific form, including restoration and the direct call.
Both failed runs removed their temporary directories.

## 2026-12-27 — CP4452 early phrase replay guards rejected

Do not retry decoded dictionary word comparisons before ID resolution
using a slice, a pointer to the slice, or a resolver returning nil on
unchanged input. All increased Upsert stack usage by 8–24 bytes.
The temporary inspection target reported rejection in its output
despite exiting zero. Retain TestCHU13Replay and keep the independent
CP4431 indexed tokenizer schedule intact. See BENCHMARK.md.

## 2026-12-27 — CP4449 token profile initialization

The first primary alias profile stopped after 20.78s. Surfacing test
output (5.23s diagnostic run) exposed 112 residual bytes. A stack
trace (21.49s) identified runtime.acquireSudog during GC worker
startup on the large input clone. Initialize the collector before
entering the measured batch in both arms. No bytes were subtracted
and no residual allowance was added. Both arms then passed all
eight cases. All three failed runs removed their scratch directories.

## 2026-12-27 — CP4448 streaming prefix rejected after attribution

Fresh primary stacks agreed across all nine cases. On empty pair 2
the prototype exceeded process totals by 24 bytes and one allocation
despite identical scan totals. Keep CP4443 deferred and this schedule
closed. Do not retry with another warmup or discard the failing pair.
Require a distinct candidate or new evidence identifying that allocation.

## 2026-12-27 — CP4446 resolver warmup insufficient

The 32,768-query warmup stabilized the empty-prefix control in eight
runs. Mixed case and repeated words each varied once by 24 bytes
and one allocation. Keep this schedule closed. Investigate batch
allocation stacks on these two inputs before considering another
comparison. CP4445 only profiled empty. See BENCHMARK.md.

## 2026-12-27 — CP4445 unchanged SQL scan profiles varied

Eight fresh processes on primary reproduced 48-byte variation in
resolver type assertion caches. Five process totals and three varying
stacks failed exact agreement. Do not rerun the two-warmup control
unchanged or reopen CP4444 on this evidence. See BENCHMARK.md.

## 2026-12-27 — CP4444 public prefix scan stopped before timing

The CP4443 two-stream overlay passed public parity but exceeded
primary by 48 bytes and one allocation over 32 punctuation-only
scans. See CP4444 in BENCHMARK.md for all nine cases. Keep this
schedule closed. Require a distinct method that qualifies unchanged
public allocation counters first or a changed candidate. Never
offset a failing case with savings on other inputs.

## 2026-12-08 — CH-U13 MatchAll parity fixture stopped at compile

The first focused parity run for `CANDIDATE-CHU13-MATCHALL-STACK-SCRATCH-001` passed its syntax gate, then stopped at Go package compilation. Two `index.MatchAllInto` bound method values were passed where the benchmark helper expected an explicit index argument, and `testing.Benchmark`'s `AllocedBytesPerOp()` (`int64`) was assigned to a `uint64` field. No assertions, workload timing, or production changes ran; this is a fixture harness failure, not evidence about the candidate.

Evidence: `recovery-artifacts/chu13-matchall-stack-scratch-20261208/test-20261207T203432.143321Z.log`. The isolated runner reported `scratch_removed=True`; the immediate temp audit returned `total: 0`, `remaining: []`. The helper call shape and byte type are now corrected, fixture syntax and formatting passed, and focused parity subsequently passed against unchanged production (`0.013s`); its evidence is recorded in `BENCHMARK.md`. Candidate timing remains pending. Preserve this failed compile record.

## 2026-12-08 — OrderedIndex pinned long-window calibration closed at unstable control

The corrected test-only calibration ran after the external host preflight passed (`load1=10.11`, 9 runnable tasks, 32 logical CPUs). Its timer smoke passed in `0.008s`, exact rekey parity passed in `0.035s`, and the measurement process verified one-CPU affinity on CPU 0. All 12 in-test host gates passed.

The 64-entry unchanged-source rekey control completed 12 alternating two-second pairs, then failed the registered 5% stability gate: A median `839.5 ns/op` and spread `8.90%`; B median `858.5 ns/op` and spread `6.90%`; paired B/A median `1.032405` and spread `10.75%`. Both arms reported zero bytes and zero allocations. The larger-index and same-key controls and all candidate timing were skipped. This gives no performance result for the single-shift prototype; production is unchanged and rollback was not needed.

Raw evidence: `recovery-artifacts/ordered-index-rekey-single-shift-20261206/test-20261207T194701.526481Z.log`. The runner reported scratch removal and the target's immediate temp audit returned zero. Do not repeat this pinned two-second schedule unchanged; any reopening needs a materially different preregistered method or controlled runtime that concretely addresses the 64-entry timing spread and retains that control.

## 2026-12-07 — HyperLogLog snapshot restore sequential calibration closed at unstable controls

Candidate `CANDIDATE-HLL-SNAPSHOT-RESTORE-SINGLE-DECODE-001` passed all 11
test-first parity cases against unchanged production. The candidate decodes a
snapshot's register bytes once, validates the decoded slice, then retains that
decoder-owned allocation. It is distinct from the rejected encoded-input
pre-scan followed by a second decode into fixed storage.

The seven-sample sequential benchmark was unstable at precision 10 and default
precision 14. Reference/current sample spreads were 17.1%/21.4% and
16.5%/9.8%, respectively, above the 5% gate. Candidate samples are exploratory
only; no production change or performance conclusion was made. The runner
removed its scratch, and the immediate temporary inventory was zero. Exact
medians, allocation results, and the raw log are recorded in
`BENCHMARK.md` under `DEFER-HLL-SNAPSHOT-RESTORE-UNPAIRED-BASELINE-001`.

Do not repeat the sequential method unchanged. A fixed-work, within-process
AB/BA retry is preregistered in `BENCHMARK.md`; it retains both sizes and must
pass a same-source 5% stability gate before any candidate timing. No production
edit is authorized by parity or by the exploratory samples.

## 2026-12-07 — HyperLogLog fixed-work paired A/A closed at unstable precision-10 controls

The materially different fixed-work AB/BA retry passed its in-test host gate
(`load1=19.85`, 4 runnable tasks, 32 logical CPUs) and ran the precision-10
same-source controls. Across 12 pairs of 5,000 restores per arm, A spread was
18.36%, B spread was 4.26%, and paired-ratio spread was 20.82%, exceeding the
5% limit. The test stopped before precision 14 and before candidate timing or
allocation measurements. This is calibration instability, not a performance
result. Production remained unchanged.

Raw evidence: `recovery-artifacts/hll-snapshot-restore-20261207/test-20261207T151049.045626Z.log`.
The runner removed its scratch and immediate temporary inventory was zero.
The timing-only test and Make target were retired; exact test-first parity
remains. Do not repeat either the sequential or paired schedule unchanged.
Reopen only after preregistering a materially different method or controlled
runtime that addresses the measured precision-10 variability.
After retirement, fixture syntax and all 11 exact parity cases passed against
unchanged production. The parity runner removed its scratch and immediate
temporary inventory was zero; its durable log is recorded in `BENCHMARK.md`.

## 2026-12-08 — HyperLogLog pinned warm calibration closed at unstable precision-10 controls

The changed method passed fresh host preflights at `load1/runnable=14.33/9`
externally and `14.16/13` before warm-up on a 32-CPU host. The Go process
verified one-CPU affinity on CPU 0, warmed current production, and passed the
immediate pre-timing gate at `14.16/9`. It completed 12 alternating two-arm
pairs at precision 10; exact restored-state checks passed for each pair.

The same-source A/B arms reported `3,328 B/op` and `3 allocs/op`, but their
time spreads were `43.69%` and `39.53%`, and the paired-ratio spread was
`80.69%`, all beyond the 5% limit. The run stopped before precision 14 and
before any candidate timing or allocation comparison. This is an unstable
calibration, not a candidate regression or performance result. Production
remained unchanged; no rollback was needed.

Raw evidence: `recovery-artifacts/hll-snapshot-restore-20261207/test-20261208T105018.161515Z.log`.
The runner reported scratch removal, and the immediate temporary inventory was
zero. Parity passed before retirement and again after the timing-only fixture
and Make target were removed; both parity logs and all cleanup receipts are in
`TMP_TEST_CLEANUP_20261010.md`. Do not retry this pinned warm schedule or
either earlier HLL timing schedule unchanged. Reopen only with a materially
different preregistered method or controlled runtime that concretely
addresses the precision-10 variability while retaining both precision gates.

## 2026-12-08 — TT-024 prefix long-window calibration closed at unstable controls

The amended TT-024 prefix calibration passed its initial host gate
(`load1/runnable=12.00/2`, 32 logical CPUs, `16/16` limit). Its test-first
parity subtest passed all six cases on unchanged production. The same-source
controls then completed sparse-40, repeated-token-100, single-key-4,096, and
dense-18,000, with eight alternating two-second pairs per workload. Their
A/B/paired-ratio spreads were respectively `18.71%/15.69%/12.14%`,
`17.30%/16.43%/24.07%`, `17.17%/14.41%/18.34%`, and
`25.51%/25.17%/21.79%`; all failed the 5% gate despite stable resource counts.

Before multi-key-100, the fresh host gate rose to `21.44/18`, above `16/16`.
The multi-key and missing-prefix controls did not run. The run is therefore
incomplete at the host gate, but four completed controls already establish
that this amended method cannot pass its stability requirements. Candidate
timing was skipped; no performance conclusion, production edit, or rollback
occurred.

Raw evidence: `recovery-artifacts/tt024-prefix-single-posting-20261207/test-20261208T110434.702218Z.log`.
The runner reported scratch removal and the immediate temporary inventory was
zero. The timing-only fixture and target were retired; focused syntax and
parity passed afterward on unchanged production, with cleanup receipts in
`TMP_TEST_CLEANUP_20261010.md`. Do not repeat this two-second schedule
unchanged. Reopen only with a materially different preregistered method or
controlled runtime that addresses the observed variability and retains all
six controls and the existing candidate thresholds.

## 2026-12-07 — PriorityVisibilityQueue AckToken calibration closed at unstable A/A

Candidate: `CANDIDATE-PRIORITY-VISIBILITY-ACKTOKEN-FUSED-LOOKUP-001` in `BENCHMARK.md`. The test-only fused helper and exact state-parity fixture passed before timing; production `PriorityVisibilityQueue.AckToken` remained unchanged.

The preregistered ten-pair, 200 ms alternating AB/BA same-source controls ran with `GOMAXPROCS=1` and `-cpu=1` after the host gate passed (`load1=11.76`, 8 runnable tasks, 32 logical CPUs). Both arms invoked the same production method. All three workloads reported 0 B/op and 0 allocs/op:

| Workload | A median ns/op / spread | B median ns/op / spread | A/B median / spread |
| --- | ---: | ---: | ---: |
| One-item enqueue/lease/ack cycle | 126 / 4.03% | 127 / 9.68% | 0.9961 / 7.95% |
| Cycle with 256 resident leases | 609.5 / 11.70% | 604 / 8.22% | 0.9957 / 10.60% |
| Wrong-epoch token | 2 / 0.00% | 2 / 0.00% | 1.0000 / 0.00% |

The first two controls failed the 5% stability limit, so the fused candidate was not timed and no production edit or rollback occurred. The wrong-epoch values were quantized to 2 ns/op in every sample; zero spread at that resolution cannot demonstrate the candidate's 3% regression ceiling. This is an unstable/insufficient calibration, not evidence for or against candidate performance.

Raw samples: `recovery-artifacts/priority-visibility-acktoken-20261207/test-20261207T114720.483215Z.log`. The runner exited at its expected stability assertion (`command_exit=1`) and removed its scratch (`scratch_removed=True`); immediate `make -s optimization-tmp-current-status` returned total `0`, `remaining: []`. The timing-only fixture and Make target were retired. Retained fixture syntax and exact parity passed afterward; evidence: `recovery-artifacts/priority-visibility-acktoken-20261207/test-20261207T114947.078995Z.log`, with runner scratch removed and immediate temp inventory zero.

Do not repeat the ten-pair, 200 ms schedule unchanged. Reopen only after preregistering a materially different measurement method or controlled runtime that addresses the two cycle workloads' spread and obtains enough resolution on wrong-epoch tokens to assess the existing 3% gate. Preserve the same semantic/resource checks and candidate thresholds.

## 2026-12-07 — TR-026 dense-container intersection control closed at unstable A/A

Candidate: `CANDIDATE-TR026-DENSE-CONTAINER-INTERSECTION-001` in `BENCHMARK.md`. The test-only container-wise AND prototype passed exact parity against the independent frozen row-wise reference; production was unchanged.

The registered ten-pair, 200 ms alternating AB/BA current-source control passed exact setup checks for all five workloads and the host gate (`load1=21.74`, 16 runnable, 32 logical CPUs). With `GOMAXPROCS=1` and `-cpu=1`, both arms called the same `BitmapIndex.Intersect` implementation. All five workloads exceeded at least one 5% spread limit:

| Workload | A median ns/op | B median ns/op | A/B median | A/B spreads (A, B, ratio) |
| --- | ---: | ---: | ---: | ---: |
| `single_key` | 59,175 | 57,918 | 1.0141 | 24.12%, 17.51%, 25.89% |
| `two_keys` | 90,152 | 89,429.5 | 1.0100 | 8.42%, 6.20%, 13.99% |
| `four_dense_first` | 145,002.5 | 145,000.5 | 0.9939 | 6.10%, 9.58%, 6.09% |
| `four_rare_first` | 135,841.5 | 134,238 | 1.0119 | 17.84%, 19.46%, 7.62% |
| `four_dense_overlap` | 1,397,703 | 1,394,550.5 | 1.0003 | 4.09%, 6.45%, 8.29% |

Bytes/op and allocations/op matched within each workload (`6,016/19` for the first four, `88,192/32` for dense overlap). The calibration is unstable, not a candidate gain or regression. Candidate timing stopped before it ran; there was no production edit or rollback. Raw log: `recovery-artifacts/tr026-dense-container-intersection-20261207/test-20261207T112209.300960Z.log`.

The timing-only A/A test and Make targets were retired; the independent parity fixture remains. Post-retirement fixture syntax passed, and `make -s test-tr026-dense-intersection-parity` passed in `0.092s`; evidence: `recovery-artifacts/tr026-dense-container-intersection-20261207/test-20261207T112809.131249Z.log`. The runner reported `scratch_removed=True`, and both immediate temp inventories returned total `0`, `remaining: []`. Do not repeat the ten-pair, 200 ms schedule unchanged. Reopen only with a materially different preregistered method or controlled runtime supported by concrete stability evidence, retaining all five workloads and the 5% gate.

## 2026-12-07 — TT-024 streaming text-prefix scan closed at unstable A/A

Candidate: `CANDIDATE-TT024-STREAMING-PREFIX-SCAN-001` in `BENCHMARK.md`; affected production function `hat/hatSql/text.go:textContainsPrefix`. The test-only proposal streamed Unicode letter/number token prefixes instead of lowercasing and tokenizing the full scanned value. Test-first parity passed for 14 edge cases and the existing no-index SQL acceptance path passed. Production was not changed.

The unchanged-source control ran with the registered 32-CPU host gate satisfied (`load1=17.87`, 15 runnable tasks), `GOMAXPROCS=1`, `-cpu=1`, eight alternating 300 ms AB/BA pairs, and three prepared 10,000-row scans. All production/frozen outputs and per-scan match counts passed. The 1%-match, no-match, and Unicode controls had arm spreads of 18.42%/12.82%/22.51%, 13.91%/13.53%/11.96%, and 10.82%/8.62%/12.98% (A/B/paired ratio). Allocation counts were consistent within each workload, but B/op varied by a few bytes, failing the registered exact-resource gate as well. Candidate timing was skipped. This is an inconclusive measurement closure, not evidence of a candidate gain or regression; no rollback was needed.

Raw evidence: `recovery-artifacts/tt024-streaming-prefix-20261207/test-20261207T082555.785802Z.log`. The runner reported `scratch_removed=True`; immediate `make -s optimization-tmp-current-status` returned total `0` and no remaining owned paths. The timing-only calibration test and Make target were removed; the test-only matcher and parity coverage remain. Post-retirement fixture syntax and focused parity passed, with evidence in `recovery-artifacts/tt024-streaming-prefix-20261207/test-20261207T083448.682868Z.log`; the runner removed scratch and immediate temporary status was total `0`. Do not repeat the same eight-pair, 300 ms schedule. Reopen only with a materially different preregistered method or controlled runtime with concrete stability evidence, retaining all three workloads and the 5% gate.

## 2026-12-07 — HashIndex exact-capacity candidate closed at unstable A/A

Candidate: `CANDIDATE-HASH-INDEX-LOOKUP-INTO-EXACT-CAPACITY-001` in `BENCHMARK.md`.

Test-first parity passed against unchanged production. The registered eight-pair, one-second A/A used one CPU and six workloads; five controls exceeded the 5% stability limit (fresh 1: 11.24% paired-ratio spread; fresh 16, 256, and 1,024: 13.94%, 28.90%, and 14.75%; reused 1,024: 9.11%). Fresh 2 values was stable at 4.00%. Allocation counts and bytes were stable at 0 for both arms. Full results and raw evidence are in `BENCHMARK.md` and `recovery-artifacts/hash-index-lookup-into-20261207/test-20261206T191948.504422Z.log`.

Candidate timing stopped before it ran. No candidate performance result, production edit, or rollback exists. The timing-only functions and Make target were removed; the test-only candidate helper and parity test remain. Fixture syntax passed after removing a trailing blank line, and focused parity passed after retirement. The runner removed scratch and immediate `make optimization-tmp-current-status` reported total `0`. Do not retry the same schedule unchanged; require a materially different preregistered method or controlled runtime with a concrete stability rationale.

## 2026-12-07 — CH-U48 expanded WAND control closed at unstable A/A

Candidate: `CANDIDATE-CHU48-BM25-WAND-EXACT-TOPK-001` in `BENCHMARK.md`.

The preregistered host gate passed at load averages `5.70/9.85/11.47`, with 5 runnable tasks on the 16-core host. The twelve-pair, one-second alternating A/A then compared live exhaustive `MatchRankedInto` with a frozen exact copy across six 100,000-document query/limit cells. Exact production/reference checks passed before timing in every cell, but all six cells exceeded the 5% arm and/or paired-ratio spread gate. Per-cell medians, spreads, stable resource counts, and the raw log are recorded under `DEFER-CHU48-BM25-WAND-EXPANDED-AA-001` in `BENCHMARK.md`.

Candidate WAND timing stopped before it ran. The result is an unstable control, not evidence of a WAND gain or regression. No production edit, rollback, or performance claim occurred. Do not repeat either the expanded twelve-pair, one-second schedule or the earlier eight-pair, 300 ms schedule unchanged; reopen only with a materially different preregistered method or a controlled runtime with a concrete stability rationale. The runner reported `scratch_removed=True`; the immediate `make -s optimization-tmp-current-status` returned total `0` and `remaining: []`.

## 2026-12-07 — CH-U48 WAND closed at unstable unchanged-source A/A

Candidate: `CANDIDATE-CHU48-BM25-WAND-EXACT-TOPK-001` in `BENCHMARK.md`.

The exact-parity test for the test-only WAND prototype passed on unchanged production before timing. At the registered one-CPU A/A run, load averages were `4.87/8.78/16.37` with 7 runnable processes. The live production implementation and a frozen copy of that same exhaustive implementation were alternated for eight 300 ms pairs across six 100,000-document query/limit cells. All six cells exceeded the 5% stability gate; paired-ratio spreads ranged from 6.85% to 57.00%, and same-source arm spreads ranged from 7.69% to 220.29%. Full medians, resource counts, and raw evidence are recorded in `BENCHMARK.md` and `recovery-artifacts/chu48-bm25-wand-20261206/benchmark-20261206T160034.602814Z.log`.

The calibration closed before test-only candidate comparison. No production WAND implementation or rollback occurred. The timing benchmark function and Make target were retired; the test-only prototype and exact parity test remain. The first post-retirement syntax check found a trailing blank line and ran no workload. After formatting, fixture syntax and focused parity passed again (`0.160s`), with runner scratch removed and immediate `make optimization-tmp-current-status` at total `0`. Do not repeat the same eight-pair 300 ms schedule unchanged; a retry requires a materially different, preregistered measurement method or controlled runtime with a concrete stability rationale.

## 2026-12-06 — sparse-bitset monotonic container append calibration closed

Candidate: `CANDIDATE-SB-MONOTONIC-CONTAINER-APPEND-001` in `BENCHMARK.md`.

Test-first parity passed on unchanged production before calibration. The candidate would append a new sparse-bitset container only when its key is greater than the current last key; duplicate, existing, and out-of-order keys keep the current binary-search/insertion path. No production edit was made.

The unchanged-source A/A ran with one process/CPU, eight alternating 200 ms samples, and workload inputs prepared outside the timer. Both A and B used the frozen current implementation. The preregistered gate required each arm spread and paired B/A ratio spread to be at most 5%. All four workloads failed the arm-spread gate:

| Workload | A median / spread | B median / spread | B/A median / spread | Bytes/op; allocs/op |
| --- | ---: | ---: | ---: | ---: |
| Ascending 16,384 containers | 1,478,013 ns / 11.81% | 1,463,728 ns / 14.31% | 1.0138 / 11.01% | 7,961,248; 42 |
| Ascending 256 containers | 10,209 ns / 16.17% | 10,204 ns / 9.70% | 0.9737 / 17.68% | 64,160; 18 |
| Descending 256 containers | 91,554 ns / 15.51% | 92,433 ns / 15.32% | 1.0147 / 3.35% | 64,160; 18 |
| 4,096 values in one container | 56,904 ns / 18.61% | 56,565 ns / 17.62% | 0.9941 / 0.93% | 50,000; 28 |

This is an unstable measurement control, not evidence of a candidate performance regression or gain. Candidate comparison stopped before it ran. The timing functions and targets were removed; fixture syntax and focused parity were rerun successfully, and the parity reference remains. Do not repeat the schedule unchanged. Reopen only with a preregistered, materially different measurement method or controlled runtime condition and the same four workloads.

Raw evidence: `recovery-artifacts/sb-monotonic-container-append-20261206/benchmark-20261206T092011.368453Z.log`. Cleanup: the runner reported `scratch_removed=True`; immediate `make optimization-tmp-current-status` returned total `0`. The post-retirement parity run and cleanup receipt are recorded in `TMP_TEST_CLEANUP_20261010.md`.

## 2026-12-06 — bounded command `Pairs` map reuse calibration closed

Candidate: `CANDIDATE-WIRE-BOUNDED-PAIRS-MAP-REUSE-001` in `BENCHMARK.md`.

### Question and safety bounds

The pooled command encoder allocates a generated protobuf `Pairs` map for each non-empty request and drops it on release. The test-only candidate retained only private maps created from at most 16 pairs. It left the exported `ReleaseRequestProto` ownership path unchanged, discarded 17-pair maps, and changed no production code.

### Test-first and candidate parity

- Fixture syntax passed. The unchanged-production lifecycle test then failed only the expected red assertion: `releaseCommandRequestProto() discarded a small private Pairs map`. Two focused runs exercised conversions, deterministic wire parity, nested batches, unsupported-value recovery, the 17-pair boundary, and public release. Evidence: `recovery-artifacts/wire-pairs-map-reuse-20261206/go-test-1796537076629113005.log` and `.../go-test-1796537224440631639.log`.
- The first test-only candidate parity invocation stopped at compilation on an unused `bAllocs` local; no workload ran. The local was removed, fixture syntax was rerun, and candidate parity passed. Evidence: `.../go-test-1796538094782842052.log` and `.../go-test-1796538206752689478.log`.
- The runner removed scratch after every invocation. Each runner reported `scratch_removed=true` and `tmp_status_total=0`; explicit post-run inventory checks returned zero. Receipts are in `TMP_TEST_CLEANUP_20261010.md`.

### Unchanged-source A/A gate

The registered control ran at `GOMAXPROCS=1`, with 12 alternating 500 ms pairs at each size. Arm A used the current pooled encoder; arm B used a frozen copy of the unchanged map allocation/reset path. Both included conversion, deterministic protobuf marshal, and release.

| Pairs | A median ns/op | B median ns/op | A spread | B spread | Paired-ratio spread |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1363.965 | 1280.815 | 21.607% | 27.815% | 18.045% |
| 4 | 2688.790 | 2594.305 | 49.845% | 20.784% | 51.429% |
| 16 | 9529.898 | 9757.392 | 29.220% | 27.847% | 13.995% |
| 17 | 8884.938 | 8905.075 | 28.020% | 22.430% | 17.981% |

All arm and paired-ratio spreads exceeded the preregistered 5% limit. Bytes/op and allocations/op remained stable, with spreads below 0.1%. The control failed its intended stability assertion; evidence: `recovery-artifacts/wire-pairs-map-reuse-20261206/go-test-1796538339744138814.log`. The runner and immediate temp inventory both reported zero remaining scratch.

### Disposition

Closed before candidate timing. No candidate performance result exists, and no production edit was made. The temporary fixture and Make targets were removed after recording the logs. Do not repeat the same 12-pair schedule unchanged. Retry only after a materially different measurement method or a controlled runtime condition yields a stable unchanged-source control; preregister that method and retain all four cases.

## 2026-12-07 — CH-037 nested columnar ARRAY JOIN test harness compile failure

Candidate: `CANDIDATE-CH037-COLUMNAR-NESTED-ARRAY-JOIN-001` in `BENCHMARK.md`. The test-only nested executor and exact-parity fixture are being built against the unchanged production fallback; no production code changed.

`make -s test-ch037-columnar-nested-array-join-candidate-parity` passed fixture syntax/format validation but failed before test execution during Go package compilation: the candidate helper invoked `maxSQLQueryRows`, an integer constant, as a function at `hat/hatSql/ch037_columnar_nested_array_join_candidate_test.go:118`. No parity cases or workloads ran. This is a harness error, not a candidate correctness or performance result. No rollback was needed.

The log is `recovery-artifacts/ch037-columnar-nested-array-join-20261207/test-20261207T124007.835770Z.log`. The runner reported `scratch_removed=True`. An initial inventory attempted before the test process exited found its active owned directory `/tmp/hatrie-sql-in-teqryi0s`; it was left untouched. After process exit, the immediate follow-up `make -s optimization-tmp-current-status` returned total `0`, `remaining: []`. The fixture may be retried only after correcting the constant reference and rerunning syntax validation; do not rerun the unchanged compile-failing harness.

The constant reference was corrected in the test-only fixture, then `make -s test-ch037-columnar-nested-array-join-candidate-parity` passed its fixture syntax check and focused parity suite (`hat/hatSql`, 0.012s). Exact columns, ordered rows, errors, budget controls, cancellation, fallback cases, and input immutability matched the current production fallback across Row, plain string-key map, and named string-key map values. Evidence: `recovery-artifacts/ch037-columnar-nested-array-join-20261207/test-20261207T125001.281790Z.log`; the isolated runner reported scratch removed and immediate temporary inventory was total `0`. Production remains unchanged; the A/A calibration and candidate comparison have not run.

## 2026-12-07 — CH-037 A/A harness panicked during setup before calibration

The focused parity suite passed in the A/A target. Its calibration test then panicked during workload setup because `executeSQLQuery` forwards nil metrics and nil execution control to the internal executor; the executor dereferenced `control.options.Workers` at `hat/hatSql/query.go:12026`. The failure preceded the host gate and every timed arm. No A/A result, candidate comparison, production edit, or rollback exists.

Evidence: `recovery-artifacts/ch037-columnar-nested-array-join-20261207/test-20261207T133059.450528Z.log`. Runner scratch cleanup and the immediate temporary inventory both verified zero remaining paths.

Do not retry the unchanged harness. Fix setup and arm execution to create a valid `sqlExecutionControl` with `newSQLExecutionControl` and nonnil `sqlExecutionMetrics`, pass that control to both production fallback and the test-only candidate, then rerun fixture syntax and focused parity before the gated A/A target. Because no timing started, this is a harness correction, not a rejection of the preregistered A/A schedule.

## 2026-12-07 — CH-037 unchanged-source A/A closed at unstable controls

After the control/metrics fix, fixture syntax and focused parity passed (`hat/hatSql`, 0.008s). The A/A host gate passed (`load1=29.12`, 24 runnable tasks, 32 logical CPUs), but both registered nested workloads failed the 5% stability and resource checks during eight alternating 250 ms pairs at one CPU. Each 250 ms window recorded only 3–4 queries because measured calls took about 66–119 ms/op, limiting the schedule's averaging power:

| Workload | A median / spread | B median / spread | Paired A/B spread |
| --- | ---: | ---: | ---: |
| Row elements | 75,949,421 ns/op / 31.96% | 73,825,025 ns/op / 80.63% | 74.61% |
| Map elements | 79,886,404.5 ns/op / 63.08% | 87,210,009 ns/op / 54.27% | 87.67% |

Each workload had per-operation bytes and allocation counts vary across the eight samples, and A/B resource counts differed in all eight pairs. Full ranges and raw samples are recorded in `BENCHMARK.md`. The result is an unstable control, not evidence of candidate improvement or regression. Candidate timing did not run; production stayed unchanged and no rollback was needed.

Raw evidence: `recovery-artifacts/ch037-columnar-nested-array-join-20261207/test-20261207T135125.875318Z.log`. The runner reported `command_exit=1` at the expected stability assertion and `scratch_removed=True`; immediate temporary status returned total `0`, `remaining: []`.

Retire the timing-only A/A test and Make target while retaining exact candidate parity. Do not repeat the same eight-pair, 250 ms method or helper unchanged. Reopen only with a materially different preregistered method or controlled runtime supported by a concrete reason that addresses the observed low operation count per window, timing spread, and resource-count variability. Candidate timing remains closed until unchanged-source controls are stable.

Retirement completed: removed the timing-only test and Make target, leaving the exact-parity fixture and test-only candidate helper. Post-retirement fixture syntax passed, and focused parity passed (`hat/hatSql`, 0.008s). Evidence: `recovery-artifacts/ch037-columnar-nested-array-join-20261207/test-20261207T140139.985298Z.log`; runner scratch removal and immediate temporary inventory both verified zero. Production is unchanged.

## 2026-12-07 — TT-024 long-window calibration fixture compile failure

Candidate: `CANDIDATE-TT024-PREFIX-SINGLE-POSTING-EMIT-001` in `BENCHMARK.md`. The previous 300 ms calibration remains closed. A preregistered 2 s-per-arm method was added to address the prior timing spreads; it retains the six controls and requires a half-core load/runnable gate.

The first focused parity attempt ran the new fixture syntax target successfully, then failed during package compilation at `hat/hatCache/tt024_prefix_single_posting_long_aa_test.go:74`. The fixture assigned the result of `trie.UpsertString("articles", string(data))`, but `UpsertString` has no return value. No test body, parity assertion, A/A, candidate timing, or production implementation ran. This is a test-harness compile failure, not a product result; production is unchanged and no rollback was needed.

Evidence: `recovery-artifacts/tt024-prefix-single-posting-20261206/test-20261207T155043.721488Z.log`. The isolated runner reported `scratch_removed=True`. The immediate `make -s optimization-tmp-current-status` returned exit `0`, total `0`, and `remaining: []`.

The compile defect is corrected with `UpsertStringChecked`. The exact parity helper is now the first subtest inside the long-window target, so the amended run completes parity before checking the host gate and starting any timing. The fixture syntax target checks both changed test files. The corrected run passed all six focused parity cases, then stopped before A/A because `load1=20.38` and 18 runnable tasks exceeded the half-core limit of 16 on 32 CPUs. No measurement or production change occurred. The runner removed its scratch, and the immediate temp inventory was zero. Evidence and the retry condition are recorded in `BENCHMARK.md`; resume this same amended schedule only after a preflight confirms both live values are within the gate. Do not rerun the compile-failing fixture or the closed 300 ms schedule.

## 2026-12-08 — OrderedIndex pinned calibration harness timed out before first sample

The test-only `OrderedIndex` rekey calibration target first passed its exact-parity prerequisite. The Go process then confirmed one-CPU affinity (`Cpus_allowed_list=0`) and passed the registered first-pair host gate (`load1=20.28`, runnable `25`, 32 logical CPUs). The calibration timed out after 10 minutes before producing an A/A timing sample.

The harness called `b.StopTimer()` for setup, then `b.ResetTimer()`, but did not restart the timer before the operation loop. Go's `testing.B.ResetTimer` does not change whether the timer is running. `testing.Benchmark` therefore observed no elapsed measured work and scaled the loop to `1,000,000,000` operations; the retained log shows that loop count and the timeout stack. This is a harness defect, not an optimization result. The exact parity prerequisite passed; no completed per-arm correctness check, candidate comparison, valid timing sample, or production edit occurred. No rollback was needed.

Evidence: `recovery-artifacts/ordered-index-rekey-single-shift-20261206/test-20261207T184644.235096Z.log`. The runner reported `scratch_removed=True`; the immediate `make -s optimization-tmp-current-status` returned total `0`, `remaining: []`.

Do not rerun the unchanged broken harness. Call `b.StartTimer()` after setup and `b.ResetTimer()`, and add a bounded timer smoke test using the same measurement helper that asserts positive `testing.BenchmarkResult.T` and a finite, non-calibration-exploding `N`. Run the fixture syntax target and exact parity before resuming the registered 2-second A/A schedule. Because no timing sample ran, this timeout does not close or reject that preregistered measurement method. If the corrected schedule later fails its stability gate, record that measurement separately and do not repeat it unchanged.

The timer correction is now in the test-only fixture: the measurement uses a shared reset-then-start helper. `TestOrderedIndexRekeyCalibrationTimerSmoke` exercises that helper with a zero-value `testing.B`, sleeps briefly, stops the timer, and asserts positive elapsed time. Fixture syntax passed; the smoke test passed in `0.007s` with CPU 0 pinned; exact candidate parity passed in `0.030s`. The smoke and parity runners removed their scratch, and immediate temp inventories both returned zero. Logs: `recovery-artifacts/ordered-index-rekey-single-shift-20261206/test-20261207T191859.833608Z.log` and `.../test-20261207T192037.613780Z.log`. No A/A or candidate measurement ran, and production stayed unchanged. The corrected harness is ready for the preregistered calibration after a fresh host preflight; do not reuse the timer-broken version.

## 2026-12-08 — CH-U13 MatchAny parity fixture stopped at normalized-key setup assertion

The fixture syntax target passed. The first `make -s test-chu13-matchany-pairwise-union-parity` run then failed before output comparisons because `chu13RequireMatchAnyContainer` queried `index.termIDs` with the fixture spelling `smallA`, while `TokenPostingsIndex` stores normalized lowercase keys. This is a test fixture setup error, not evidence for or against the pairwise-union candidate. No candidate correctness comparison completed, production remained unchanged, and no rollback was needed.

Evidence: `recovery-artifacts/chu13-matchany-pairwise-union-20261208/test-20261207T212056.520539Z.log`; the isolated runner reported `scratch_removed=True`. A temp-status call made while the runner was active found `/tmp/hatrie-sql-in-0gnjqqy2` and was not used to delete it. After the runner exited, `make -s optimization-tmp-current-status` returned total `0`, `remaining: []`.

Normalize all direct fixture lookups, including the boundary-token container check, then rerun the fixture syntax target before parity. Do not repeat the unchanged setup assertion. This harness repair does not alter the preregistered measurement method or production code.

The direct term-map fixture checks now use normalized lowercase keys. The fixture syntax target passed, and the focused parity target passed in `0.022s` against both the frozen current implementation and unchanged production. It verifies tokenless, missing, single, duplicate-normalized, two-term, and three-term queries; array/array, array/bitset, and bitset/bitset containers; multiple 16-bit keys and `math.MaxUint32`; append-prefix preservation; and update/delete/term reuse/clear lifecycle behavior. Evidence: `recovery-artifacts/chu13-matchany-pairwise-union-20261208/test-20261207T212534.065388Z.log`. Runner scratch and immediate temporary inventory were zero. The setup failure remains preserved above. No A/A timing or production change has run; only proceed to the registered A/A after the fresh `32/32` host gate passes.

## 2026-12-08 — TupleMultikeyIndex small-scratch A/A closed at unstable controls

Candidate `CANDIDATE-TUPLE-MULTIKEY-SET-SMALL-SCRATCH-001` remains test-only. Test-first parity passed against unchanged production, including the exact eight-key inline boundary and larger fallback. The registered 12-pair unchanged-source A/A passed both host gates (external load1/runnable `9.01/16`, in-test `14.02/14`, limit `32`) but failed its timing/resource stability gate: A spread `15.81%`, B spread `10.51%`, paired-ratio spread `20.02%`, and exact resource stability false. Candidate timing did not run, so no performance conclusion exists. The test reported no final-state mismatch before the stability assertion.

Evidence: `recovery-artifacts/tuple-multikey-set-small-scratch-20261208/test-20261208T120114.465496Z.log`. The runner reported `scratch_removed=True`; immediate `make -s optimization-tmp-current-status` returned total `0`, `remaining: []`. Production was unchanged and no rollback was needed. The timing-only fixture code and A/A targets were retired, while exact parity remains. The first post-retirement syntax check found only an extra EOF blank line; no Go test body ran. After `gofmt`, focused parity passed (`hat/hatDataStructure`, `0.003s`), with runner scratch removed and immediate temp inventory zero. Do not repeat the same schedule. Reopen only with a materially different preregistered method or controlled runtime that addresses the measured instability.

## 2026-12-08 — benchmark runner CPU-selection test-first checkpoint

Review of `scripts/optimization_go_test_runner.py` found that `--pin-one-cpu` always pins to the numerically first allowed CPU. Several recent A/A calibrations passed the global host gate but still failed timing stability. CPU choice is a possible confound, not a demonstrated root cause; do not claim it explains those closures or rerun any closed schedule unchanged.

Added four unit cases for parsing per-CPU `/proc/stat` counters, selecting the least-busy allowed CPU from before/after samples, deterministic tie-breaking, and fallback when samples are unusable. The expected-red run failed all four because the parser and selector did not exist yet. Evidence: `recovery-artifacts/optimization-go-test-runner-20261208/test-red.log`; no optimization workload ran, and immediate temp status was total `0`. The implementation now passes all four cases; evidence: `recovery-artifacts/optimization-go-test-runner-20261208/test-pass.log`, with immediate temp status total `0`. The pinned Go runner smoke passed with `pinned_cpu=0`, `cpu_pin_selection=least-busy-sample`, `pre_pin=32`, and `runtime_num_cpu=1`; evidence is `recovery-artifacts/sb-monotonic-container-append-20261206/test-20261208T123928.007391Z.log`. Its first inventory occurred while the process was active and found `/tmp/hatrie-sql-in-sewrzlgo`; it was left untouched. Post-exit runner cleanup and the follow-up inventory both confirmed zero owned paths. The Markdown validator also passed with a zero temp inventory. The smoke selected CPU 0, so it confirms the new policy runs but does not demonstrate that it selected a different CPU or improved measurement stability. No A/A calibration or production optimization ran. Any changed calibration method must be preregistered against its original failed candidate before retrying it.

A follow-up unit case for the minimum four-counter CPU row exposed an `IndexError`: the parser assumed `/proc/stat` always included an iowait field. The failing test log is `recovery-artifacts/optimization-go-test-runner-20261208/test-red-short-stats.log`; immediate temp status was total `0`. The parser now treats iowait as optional, and all five unit tests pass; evidence: `recovery-artifacts/optimization-go-test-runner-20261208/test-pass-short-stats.log`, with immediate temp status total `0`. No calibration or candidate schedule ran. This harness issue does not justify retrying any closed candidate schedule.

The final `make -s verify-benchmark-md-update` passed after the fix, and its immediate temp inventory returned total `0`, `remaining: []`.
