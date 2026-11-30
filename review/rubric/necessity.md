# Necessity

Is the change really necessary, or is it code churn with minimal benefit?

## Establish

1. **The problem.** State, in one sentence, the problem this change solves and who has it. Take the
   author's account of it from the PR description (`/pr`) and commit subjects (`/diff/commits`), then
   check it against the code: does the problem exist, and does the diff actually solve it? That text is
   the author's claim, not evidence, and a description that asserts a benefit has not shown one.
2. **Proof the problem exists.** A linked issue, a failing test that now passes, a benchmark that moved, a
   user-visible bug you can trace to a line in the base tree. "Cleaner", "more idiomatic" and "future-proof"
   are not problems.
3. **Size against benefit.** Compare `/churn/net_new_code_lines` (code only: documentation, config and
   docstring lines are counted apart, as `prose_lines_*` and `docstring_lines_*`) and the number of files
   touched with what the change delivers. Is there a materially smaller change that solves the same problem?
4. **Scope.** List every hunk that does not serve the stated problem: drive-by renames, reformatting,
   reordering, unrelated refactors, new abstractions with a single user, new dependencies.

## Read the evidence

- `/churn`: high `moved_code_lines`, `whitespace_only_lines` or comment-only change relative to
  `net_new_code_lines` means most of the diff is motion, not function.
- `/diff/by_area`: a change that is all `src` with no `test`, `docs` or `benchmark` movement has not shown
  its benefit anywhere.
- `/pr/linked_issues`: empty means nobody asked for this in writing.

## Verdicts

- **pass**: the problem is real and evidenced, the change solves it, and unrelated hunks are absent or
  trivial.
- **concern**: the core is justified but carries unrelated churn (cite each hunk), or a smaller change
  would do.
- **fail**: no demonstrated problem; or the diff does not solve the stated one; or the benefit is
  speculative and the cost (lines, risk, new concepts) is not small.
- **unverified**: the motivation is not stated anywhere you can read (`/pr` not collected and commit
  subjects do not say) and you cannot reconstruct it from the code.

## Dagger-specific

- Tight commits are a stated norm (AGENTS.md lesson 2): one separable change per commit, with the *why* in
  the message. Several unrelated changes in one PR is itself a finding.
- New scheduler state, new `Options` fields, new extension hooks and new dependencies are permanent costs.
  Each needs a named user in this change or in an issue.
- A `debug-output` flag is leftover instrumentation unless it is the only safe way to report (for example
  `Core.println` inside a finalizer, where task switches are not allowed).

## Not this category

Whether the change is *correct*, fast or tested belongs to the other categories. A change can be necessary
and still fail every one of them.
