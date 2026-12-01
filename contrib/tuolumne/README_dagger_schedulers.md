# Tuolumne MI300a one-shot benchmark

One Julia session measures selected MI300a regimes over worker hosts already
connected to Dagger. M1 uses one connected host; M2 and M4 require two and four.
A node allocation alone does not connect Julia workers. Validate the site setup
with `--smoke` before a long run.

---

## 1. Prerequisites (do these on a login node, with network)

1. **Check out the paper branch** at the pinned commit. The script verifies at
   startup that these four scheduler commits are in `HEAD` (matched by subject,
   so a rehash is fine) and aborts with a clear message if any is missing:
   - "stochastic reconstruction for IteratedGreedy"
   - "faithful Ruiz-Stützle acceptance …"
   - "Orsila SA tuning …"
   - "producer-finish term in greedy …"
   plus the MILP-objective instrumentation (`JuMPExt._reset_milp_solve_info!` / `_read_milp_solve_info`).

2. **ROCm + AMDGPU.jl.** ROCm ≥ 6.0 (MI300a needs a recent ROCm; match what your
   AMDGPU.jl build expects — `AMDGPU.versioninfo()` should show your APUs). The
   script uses `AMDGPU` as the GPU backend and Dagger's ROCExt.

3. **Instantiate the self-contained env** (developer-mode Dagger from this repo):
   ```bash
   julia --project=contrib/tuolumne/tuolumne_env \
         -e 'using Pkg; Pkg.develop(path="."); Pkg.instantiate()'
   ```
   After this, launch with **no** `--project` — the script activates the env
   itself.

---

## 2. Recommended allocation

- **4 MI300a nodes**, **8 hours** wall-time (≈6 h expected; the margin covers
  cold JIT and the 60 s IG/SA/MILP caps that dominate the large-K cells).
- Launch mechanism is **your call** — Flux Framework, Slurm, whatever Tuolumne
  uses. The script does **not** spawn workers; it consumes whatever
  `Dagger.all_processors()` reports and groups them into nodes by hostname, then
  scopes M1/M2/M4 to the first 1/2/4 nodes. Start Julia with one Dagger worker
  per node (each with all local CPU threads + the node's APU GPU visible), added
  through Dagger's DistributedNext so Dagger can see them.
- Input tiles are owned only by CPU processors on the selected regime hosts;
  compute may also use those hosts' GPUs. Verification references are assembled
  outside the measured interval.
- If fewer than4 worker hosts are connected, regimes that do not fit are skipped
  and logged. A partition selecting only an unavailable regime fails before
  creating CSV output. Failed hostname queries are errors, not evidence of nodes.

---

## 3. Run — three steps in order

**a) Smoke test (~30–60 s) — validate the stack before committing the full run:**
```bash
julia contrib/tuolumne/tuolumne_oneshot.jl --smoke
```
It prints the detected topology (nodes / procs / APU GPUs), runs one cholesky
nt=2 cell with RR and Greedy end-to-end, and ends with a single line:
`SMOKE: PASS` or `SMOKE: FAIL`. **Do not proceed unless it PASSes and reports at
least one APU GPU. For M2/M4, also verify that the reported topology contains
the required two/four connected hosts; the smoke workload itself is single-node.**

**b) Full grid — RECOMMENDED: partitioned into six Flux jobs.**

The previous single-session run hit the Flux 24 h walltime cap and lost the
matmul cells. The partitioned launcher splits the grid into six independent
Flux jobs, one per (regime × workload), so any single walltime kill loses only
that partition and every other partition keeps going:
```bash
bash contrib/tuolumne/tuolumne_partition_run.sh
```
For M2/M4, set `JULIA_BIN` to an explicit site wrapper executable that connects
workers through Dagger's DistributedNext and then runs the script path passed as
its first argument. The wrapper must use the instantiated environment on every
worker and load the required Dagger/backend definitions there. The repository
does not choose or provide a site cluster manager; that integration remains a
site setup decision. Plain `JULIA_BIN=julia` starts one Julia process.

Monitor with `flux jobs -a`. Each job requests4 nodes and24h and calls
`tuolumne_oneshot.jl` with `TUOLUMNE_REGIME_FILTER` + `TUOLUMNE_WORKLOAD_FILTER`
env vars set so it only covers that partition's cells. Output CSVs are tagged
with the partition name (e.g. `tuolumne_regime_m1_1node_m1_cholesky.csv`) so
parallel jobs never clobber each other. Post-processing concatenates the
same-schema CSVs across partitions.

Allocation overrides (the bootstrap wrapper is required for multi-node partitions):
```bash
JULIA_BIN=/path/to/site-wrapper NODES=4 TIME_LIMIT=24h FLUX_QUEUE=pbatch \
    bash contrib/tuolumne/tuolumne_partition_run.sh
```

**b-alt) Full grid — single session (fallback, if you have a big walltime slot):**
```bash
julia contrib/tuolumne/tuolumne_oneshot.jl
```
This is what the previous run tried. Progress prints per config/cell so you can
see forward motion. Partial CSVs are flushed every 5 minutes, so a wall-time
expiry won't lose completed work. Any single cell that fails (correctness
residual over threshold, MILP exception, worker crash) is caught, logged, marked
in the CSV, and the run continues. Empty runs and failed/non-finite/out-of-gate results produce
a nonzero exit status after available CSVs and the summary are written. Only use this if you have a24h+Flux
allocation confirmed — otherwise use (b) above.

---

## 4. Output (lands in your invocation directory)

Under the single-session run (b-alt) the CSV / TXT filenames are exactly the
ones below. Under the partitioned run (b, RECOMMENDED) each file is suffixed
with the partition tag (`_m1_cholesky`, `_m1_matmul`, `_m2_cholesky`, …)
so parallel jobs don't clobber each other; concatenate same-schema files
post-hoc.

| File | Contents |
|---|---|
| `tuolumne_regime_m1_1node.csv` | M1 per-cell: wall_ms, aot_ms, residual, n_tasks, milp_status, milp_obj, bs, n_nodes |
| `tuolumne_regime_m2_2node.csv` | M2 per-cell (same columns) |
| `tuolumne_regime_m4_4node.csv` | M4 per-cell |
| `tuolumne_medians.csv` | per-cell medians + stddev over 7 seeds (feeds Table 1) |
| `tuolumne_optgap.csv` | Raw heuristic EFT makespan and weighted MILP objective, separately labeled |
| `tuolumne_cache.csv` | schedule-cache demo: `aot_ms_first_call` vs `aot_ms_cache_hit` per regime |
| `tuolumne_run_summary.txt` | git SHA, launch/elapsed times, failure count, flagged cells, full log |

Notes:
- **bs**: 4096 for nt ∈ {2,4}; nt=8 tries 4096 first (MI300a's 128 GB unified
  HBM3 may fit it) and falls back to 2048 on OOM — the actual bs is recorded per
  cell and logged.
- **cost diagnostics** (`tuolumne_optgap.csv`): rows pair a fresh heuristic EFT
  makespan with the recorded weighted MILP objective from an `OPTIMAL` cell.
  Shared snapshots, dependency models and objectives must be settled before
  these quantities can support an optimality-gap calculation. The CSV preserves
  the two raw values separately.
- **cache**: `aot_ms_cache_hit` should be ≈0 (structural-equivalence lookup). If
  the two columns are similar, the cache isn't hitting on your Julia version —
  flag it to us.

---

## 5. What to send back

All seven files above. If the smoke test failed, send `tuolumne_run_summary.txt`
(or the console output) and your `AMDGPU.versioninfo()` / ROCm version so we can
diagnose the stack before you spend the allocation.
