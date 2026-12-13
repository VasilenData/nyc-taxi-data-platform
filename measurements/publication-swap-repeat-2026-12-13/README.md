# Publication swap: three runs each

Runs 2 and 3 repeat the [12 December comparison](../publication-swap-2026-12-12.json) (run 1), interleaved: before, after, before, after. Same command, same 31,593,944 input rows with identical file hashes, four pinned CPUs, 4 GB DuckDB memory limit.

- **Before:** source commit `2416c5c` (copies eight tables into place).
- **After:** source commit `768a2d2` (builds a release schema, then repoints eight views in one transaction). The run records `650f7d7`, which only adds manual CI runs; every measured source file hash matches `768a2d2`.

| Run | Before: pipeline | Before: publication | After: pipeline | After: publication | After: view swap |
|---:|---:|---:|---:|---:|---:|
| 1 (12 Dec) | 89.06 s | 16.87 s | 72.36 s | 0.476 s | 5.5 ms |
| 2 | 68.14 s | 11.31 s | 52.59 s | 0.330 s | 3.5 ms |
| 3 | 62.95 s | 11.37 s | 51.62 s | 0.351 s | 4.5 ms |
| **Median** | **68.14 s** | **11.37 s** | **52.59 s** | **0.351 s** | **4.5 ms** |

- Publication: every after-run took under 0.5 s and every before-run over 11 s. Median 11.37 s to 0.351 s, a 96.9% cut.
- Full pipeline: faster in each of the three before/after pairs. Median 68.1 s to 52.6 s, a 22.8% cut.
- Every run passed all 21 quality checks and the reconciliation (raw = valid + quarantined, valid = fact; 30,694,510 fact rows).
- Run 1 was slower on both versions than runs 2 and 3. It ran in a different session on a shared sandbox host, so compare within a pair, not across sessions.

**Limits.** One machine, OS page cache not cleared, downloads outside timing. The before worktree is marked dirty only because its `data/` and `.venv` are links to the same files; all 39 hashed source files match `2416c5c`. Local measurement, not a cloud claim.

Reproduce one run (repeat per version and run number):

```sh
taskset -c 0-3 python scripts/benchmark.py --dataset full --download \
  --months 2023-01 2023-02 2023-03 2023-04 2023-05 2023-06 2023-07 2023-08 2023-09 2023-10 \
  --memory-limit 4GB --timeout 900 --output measurements/<new-name>.json
```
