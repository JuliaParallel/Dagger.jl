---
name: dagger-review
description: Review a change to Dagger.jl (a diff, branch, commit range or pull request) and produce the maintainer's structured brief with a verdict per category. Use when asked to review, assess, audit or summarize a change for acceptance. Not for writing or fixing code.
---

# Reviewing a change to Dagger.jl

Follow `review/REVIEW.md` in this repository exactly. It is the whole procedure; this file only says when
to use it.

In short: `python3 review/review.py collect` gathers evidence, `python3 review/review.py task <category>`
prints the instructions for each category, you write one fragment per category,
`python3 review/review.py findings` lists the problem claims so you can merge duplicates into
`_findings.json`, and `python3 review/review.py submit` validates the result and prints the brief.
Present that brief verbatim.

If the maintainer answers the reviewers' questions (`review/out/answers.toml`), run
`python3 review/review.py rerun` and re-review only the categories it lists (REVIEW.md step 7).

Three things that are easy to get wrong:

- Do not review a change this session wrote without saying so (`"authored_change": true`).
- Do not edit code while reviewing.
- When `submit` rejects a claim, fix the citation or lower the verdict to `unverified`. Never the reverse.
