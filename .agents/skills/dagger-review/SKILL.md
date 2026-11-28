---
name: dagger-review
description: Review a change to Dagger.jl (a diff, branch, commit range or pull request) and produce the maintainer's structured brief with a verdict per category. Use when asked to review, assess, audit or summarize a change for acceptance. Not for writing or fixing code.
---

# Reviewing a change to Dagger.jl

Follow `review/REVIEW.md` in this repository exactly. It is the whole procedure; this file only says when
to use it.

For a pull request, first `python3 review/review.py start <N>`: it creates the worktree `../Dagger-<N>` on
branch `<prefix>/review/pr<N>` (the prefix is the requesting human's, e.g. `jps`; ask if `start` has none
remembered), and every later command runs from that worktree with the main checkout's
`review/review.py`. `python3 review/review.py status` lists the reviews in progress.

In short: `python3 review/review.py collect` gathers evidence, `python3 review/review.py task <category>`
prints the instructions for each category, you write one fragment per category,
`python3 review/review.py findings` lists the problem claims so you can merge duplicates into
`_findings.json`, and `python3 review/review.py submit` validates the result and prints the brief.
Present that brief verbatim.

If the maintainer answers the reviewers' questions (`answers.toml` in the worktree's `.review/`), run
`python3 review/review.py rerun` and re-review only the categories it lists (REVIEW.md step 7).

If the maintainer asks for findings to be fixed (`[[change]]` in `answers.toml`), `python3 review/review.py
changes` lists them: make one commit per finding on the review branch and push it to the PR author's
branch, or post a PR review saying it was written by an agent if that is not possible (REVIEW.md step 8).
This is the one case where the review agent edits code.

Findings the maintainer has put on hold (`[[hold]]`, REVIEW.md step 9) are left alone. When asked to look in
on reviews, run `python3 review/review.py status --check-holds` and report any hold whose condition is met;
releasing it is the maintainer's call.

Three things that are easy to get wrong:

- Do not review a change this session wrote without saying so (`"authored_change": true`).
- Do not edit code while reviewing.
- When `submit` rejects a claim, fix the citation or lower the verdict to `unverified`. Never the reverse.
