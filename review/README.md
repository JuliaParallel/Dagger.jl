# Structured review for Dagger.jl

A way to accept or send back a change without reading every line of it, without having to take an
agent's word for anything.

A reviewing agent reads the whole diff and answers thirteen fixed questions. The tooling here makes its
answers checkable: facts that can be computed are computed by a script, every verdict must rest on one of
those facts or on cited lines with a verbatim quote, and a report that does not check out is rejected.
What comes back is a brief of about a screen: at most three findings to decide on first (each one defect,
however many categories raised it, with its severity and the lines to read), then one line per category,
and added/removed counts per file. Nits are counted, not listed.

From the main checkout (the worktree's own `review/` is the PR's copy of the tool, validator included,
so always run this one):

    R="python3 $PWD/review/review.py"
    $R start 123 --prefix jps                        # 0. worktree ../Dagger-123, branch jps/review/pr123
    cd ../Dagger-123                                 #    every later command runs from the worktree
    $R collect                                       # 1. evidence   (script, deterministic)
    $R task <category>                               # 2. per-category instructions for the agent
    $R findings                                      # 3. merge duplicate problem claims into findings
    $R submit                                        # 4. validate the agent's report, print the brief

Then, if the reviewers asked you something (the brief's "Questions for you"):

    $R questions --write                             # stubs in <out>/answers.toml; fill them in
    $R rerun                                         # sends answers to the categories they affect
    $R promote                                       # copies `scope = "project"` answers to AGENTS.md

And if you want findings fixed rather than answered (`[[change]]` in answers.toml), an agent makes one
commit per finding and pushes it to the PR author's branch, or posts a PR review saying it was written by
an agent when it cannot push:

    $R changes                                       # the work list, commit messages, and where to push

Findings can also wait on someone or something; an agent can check the `--watch` conditions periodically:

    $R hold 1 --until "@fda-tome's feedback" --watch comment:fda-tome
    $R status --check-holds                          # every review's holds, and whether they are met

Each PR's review lives in its own worktree, with its state in `.review/` there, so several reviews can run
for days side by side; `$R status` lists them. Agents follow [`REVIEW.md`](REVIEW.md). Requires Python 3.11+ and git.
GitHub-backed reviews and the dashboard's optional live status use `gh`.

## Live dashboard

Run `$R serve` and open [the local dashboard](http://127.0.0.1:8787/). It groups active
reviews by next action and links to GitHub checks and local Markdown briefs. Merge candidates
with current briefs, passing checks and findings limited to nits come first. Each group sorts
by increasing score using 100 points per active blocker, 10 per active should-fix and 1 per
active nit. Stale and unfinished reviews follow the current PR reviews. The dashboard lists both PR
reviews and local branch, commit-range, and worktree reviews. It discovers `.review/` and
`review/out/` in each Git worktree. Discovery skips symlinked default output directories.
Pass the target as a custom `--out` to `collect` or `submit` to register it.
The page rereads the worktrees every three seconds. When authenticated `gh` is available, one
GitHub query every 45 seconds refreshes PR state, head, mergeability and the check rollup.
`$R serve --offline` uses local review state only. The server binds to loopback and reads
review files without changing them. The rendered brief shows a live section for unresolved change
requests and holds. The dashboard links directly to it when resolving entries is the next action.
The section shows the reference as written, the original finding
when recorded, and whether that reference points to a different finding today.

Install [Pandoc](https://pandoc.org/installing.html) to render the briefs in the browser. The
Markdown source and download remain available without Pandoc. Use `--port` to pick another port.

## The categories

Defined in [`categories.toml`](categories.toml), one rubric each in [`rubric/`](rubric/):

Necessity · Semantics · Compatible · Performance · Allocations · Type-stable · Heterogeneity ·
Genericity · Extensible · Applicable · Scalable · Documented · Tested

Verdicts are `pass`, `concern`, `fail`, `unverified` (could not be established; says what is missing) and
`na`. Some categories cannot `pass` on reading alone: Performance and Allocations need an attached
benchmark comparison, Tested needs passing CI results or coverage, Compatible and Documented need the static API
and docstring scan (always available). That gating is the `pass_requires_evidence` field.

## What is computed, and what is judged

`collect` writes `review/out/evidence.json`. No model is involved in producing it.

| Evidence | From |
|---|---|
| Lines added/removed per file and area; commits | `git diff` |
| Churn: whitespace-only, moved, comment-only and net new code lines | `git diff` |
| Public and internal definitions removed, changed, added; exports; struct layouts; new abstract types and generic functions | lexical scan of base and head |
| New public names without docstrings or manual entries; docstrings changed | lexical scan |
| Assertions added and removed; new test files no runner includes; edits to `test/allocations.jl` | `git diff`, `test/` |
| Sibling backends touched and not touched | [`backends.toml`](backends.toml) |
| Added blocks that duplicate existing code, including "same code, vendor name swapped" | 4-line shingles over `src/`, `ext/`, `lib/` |
| Red-flag constructs on added lines | [`patterns.toml`](patterns.toml) |
| `Project.toml` compat, dependency and version changes | TOML diff |
| PR description, linked issues; CI result per configuration, with absent configurations named, and checks in no configuration | `gh`, with `--pr` (the description, like the commit messages, is the author's own text: reviewers are shown it as the author's claims, not as evidence) |
| Coverage of the lines the change added | `--lcov` |
| Benchmark comparison | `--attach benchmarks=benchmark_results/summary.json` from `benchmark/ci.jl` |
| Anything else you can measure (a JET report, dispatch counts, a regression harness) | `--attach name=file.json` |

### Measurements a `pass` can rest on

Performance and Allocations cannot `pass` on reading alone, and of what is attached under `/external/`
only two shapes count as a measurement (anything else can be cited, but not passed on):

1. `benchmark/ci.jl`'s `summary.json`, provided it compared at least one job or metric. An empty suite is
   a failed run.
2. Your own samples of one quantity before and after the change, as an object with `base` and `head`:

   ```json
   {"unit": "s", "base": [41.2, 40.8, 41.5], "head": [38.9, 39.3, 39.0]}
   ```

   Each of `base` and `head` is a number or a non-empty list of numbers (not booleans), in the same unit;
   other keys, such as `unit` or a note, are kept and ignored. Several quantities sit side by side under
   names, at most four levels below `/external/benchmarks` (or `/external/allocations`):

   ```json
   {"precompile": {"base": [41.2, 40.8], "head": [38.9, 39.3]},
    "first_spawn": {"base": [2.10, 2.05], "head": [2.30, 2.27]}}
   ```

   Attached with `R attach benchmarks/load=times.json`, the brief lists each pair as "base/head samples
   (2 base, 2 head)", and a `pass` cites `/external/benchmarks/load/precompile` (or `/external/benchmarks/load`).

The agent supplies the judgment: tracing code paths across processors, deciding whether duplication could
be shared, whether a semantic change is consistent. `submit` then enforces:

- every category has a verdict, and every verdict except `unverified` has a measured or traced claim;
- every evidence pointer resolves, and every cited quote is really at the cited lines of the cited file;
- `pass` is refused where the category's required evidence was not collected;
- `concern` and `fail` must mark which claims are the problem, each with a severity (blocker, should-fix,
  nit), and only those claims' cited lines go on the brief's reading list;
- every problem claim belongs to exactly one finding;
- the worst supported severity decides the verdict, so a category with only nits passes;
- every `address`-level flag is dispositioned real or benign, and a real one blocks `pass`;
- the diff has not changed since evidence was collected.

The brief's "Tool facts" and "Files" sections are printed from the evidence directly, so those numbers
never pass through a model. Measurements the reviewer attached are listed apart from them, under
"Attached by the reviewer", with the file each came from and when.

## Limits

- The API and docstring scan is a line-oriented heuristic, not a Julia parser. It does not see definitions
  generated by macros or `@eval`, and treats a name as public if it is exported, declared `public`, or
  listed in a manual `@docs` block. Rubrics tell the reviewer to confirm what it reports.
- A valid citation proves the reviewer looked at those lines, not that its conclusion about them is right.
  That is what calibration is for.
- Extensible, Applicable and Scalable are almost entirely judgment. Expect to read their flagged lines for
  longer than the others.
- Nothing here runs tests, benchmarks or GPU jobs. It reports what was supplied and names what was not.

## Trusting it: calibration

[`calibration/`](calibration/README.md) holds changes with known defects and scores reviewers against
them, giving a catch rate per category for each harness and model. Ten seeded cases are included. Until
a category has a catch rate you are happy with, read the lines its findings cite.

## Making it yours

In rough order of value:

1. **Rubrics.** They are a first draft written from `AGENTS.md`, the docs and the code. The verdict
   thresholds in particular are yours to set. Every time a review misses something that took judgment,
   add a line.
2. **Patterns.** Every time a review misses something a regular expression could have caught, add it to
   `patterns.toml`. Use `level = "address"` sparingly: each hit costs the reviewer a disposition.
3. **Calibration cases** from Dagger's own history.
4. **Evidence.** Attach more measurements, then tighten `pass_requires_evidence` so the category cannot
   pass without them (Type-stable is the obvious candidate once an inference report exists).

To add a category: an entry in `categories.toml`, a file in `rubric/`, then
`python3 review/review.py schema`.

## Harnesses

Everything above is files and one CLI, so any agent with a shell can run it.

- **Codex** discovers the skill at `.agents/skills/dagger-review/`.
- **Claude Code** discovers the same skill through the symlink at `.claude/skills/dagger-review`.
- **Anything else** (including a harness with no skill support): tell it to follow `review/REVIEW.md`.
- **Headless**, for CI or a voice front end: run a review non-interactively when a PR opens and keep
  `review/out/report.validated.json` and `brief.md` as artifacts or a PR comment. A front end then only
  needs to fetch and read the brief; `review.py render --format text` re-renders one from the JSON.
  [`report.schema.json`](report.schema.json) is provided for harnesses that can constrain output to a
  schema; the validator remains the authority.

## Layout

    review.py            the CLI
    reviewlib/           collector, validator, renderer, calibration scoring
    REVIEW.md            the procedure agents follow
    categories.toml      categories and their evidence requirements
    rubric/              one rubric per category
    patterns.toml        lexical red flags
    backends.toml        backend families and CI configurations
    report.schema.json   generated from categories.toml
    calibration/         known-defect cases, results
    tests/               tests for the tooling:  python3 -m unittest discover -s review/tests
    out/                 working files (ignored by git)

## Teaching the reviewers what you know

A fresh reviewer knows only what the code and the evidence say, so it reports reliance on an unwritten rule
as a bug. Two places fix that. Answers to its questions (`answers.toml`) settle a point for one review and
are re-sent to every category that raised the same finding. Rules that hold for all of Dagger belong in the
`## Invariants` section of `AGENTS.md`, which every reviewer is given verbatim; `review.py promote` moves
answers marked `scope = "project"` there, so a question answered once is not asked again.
