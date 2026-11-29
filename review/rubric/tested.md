# Tested

Is the change adequately tested, by existing or new tests, under all applicable or reasonable backend
configurations?

## Establish

1. **What must be true after this change.** List the behaviors: the fix, the new feature's cases, the
   edge cases (empty, single tile, non-square, mixed element types, one worker), and for each, the
   invariants that must keep holding.
2. **Which test asserts each one.** Name the test (file and line). A test that runs the code without
   asserting the behavior does not count. For a bug fix: is there a test that fails on base and passes on
   head?
3. **Which configurations ran it.** For each behavior, the grid from *Heterogeneity*: threads,
   Distributed, MPI, CPU, each GPU vendor. Use the CI results, not the test file's existence.
4. **What is not tested**, and whether that is reasonable (hardware nobody has) or a gap.
5. **Test quality.** Assertions that can actually fail; no timing-dependent passes; fixtures fully
   awaited; shared bodies reused across entry points rather than copied.

## Read the evidence

- `/coverage`: fraction of *changed* lines executed by the supplied coverage, with uncovered ranges. An
  uncovered changed line is untested by definition; a covered one is merely executed.
- `/checks/configs`: which configurations ran and their results. `absent` means it did not run. GPU jobs
  run only `test/gpu.jl` and `test/array/stencil.jl`.
- `/checks/other`: checks in no configuration (the documentation build, bot workflows). A failing docs
  build is a Documented problem too.
- `/checks/new_failed_jobs`, `/checks/failed_jobs_on_base_too`, `/checks/failed_jobs_without_base_result`:
  each failing job compared with the same job on the base commit. Only a job that passed on the base is
  a failure the change may have caused; one with no base result is unknown, not pre-existing.
- `/tests/assertions`: assertions added and removed. Removed assertions need a reason.
- `/tests/code_changed_without_test_change`: true means the change relies entirely on existing tests;
  then you must name the existing tests that cover it.
- `/tests/new_test_files_not_referenced`: a new test file no runner includes never runs.
- `/tests/entrypoints_changed`: whether GPU, MPI or shared-body tests were extended.
- `/tests/allocation_bounds_changed`: edits to the allocation bounds.
- Flags `test-weakened`, `test-commented-out`.

## Verdicts

- **pass**: every behavior in (1) has an assertion; CI passed on every applicable configuration (cite
  `/checks`) or coverage shows the changed lines executed (cite `/coverage`); nothing was weakened.
- **concern**: the main behavior is tested but edge cases or one applicable configuration are not; or
  tests exist but only on the configuration the author developed on.
- **fail**: new behavior with no assertion; a bug fix with no regression test; a new test file that is
  never run; tests weakened, skipped or deleted to get green; an applicable configuration failing.
- **na**: no behavior changed (comments, docs).
- **unverified**: when there is no established test failure or gap and the available evidence does
  not establish that the applicable tests passed. Pending or skipped jobs and results for another
  revision cannot support a pass. Say which command or CI job would settle it.

## Dagger-specific

- New tests must be registered in the `tests` list in `test/runtests.jl`, or included by a file that is.
- Cross-backend test bodies go in `test/array/*_defs.jl` and are called from every entry point
  (`test/array/…`, `test/gpu.jl`, `test/mpi/…`); one axis alone will pass while the cross product is
  broken (AGENTS.md lesson 16).
- A Buildkite dependency does not require an actually passing test (lesson 59); check the result, not
  the graph. A passing GPU suite does not certify dependency finalizers (lesson 79).
- Lock-free and concurrent structures need tests driven from real threads at tiny capacity, checking the
  sequence, not the counts (lesson 10).
- Log emitters in tests must be count-bounded (lesson 27). Optional test packages must resolve before
  dependencies load (lesson 61).
- `test/allocations.jl` runs first and needs a pristine process; adding a suite before it, or state that
  leaks into it, invalidates its bounds.

## Not this category

Whether benchmarks moved is *Performance*. Whether the code path exists for a backend is
*Heterogeneity*; here the question is whether anything proves it.
