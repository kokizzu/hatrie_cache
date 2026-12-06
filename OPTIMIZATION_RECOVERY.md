# Optimization recovery history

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
