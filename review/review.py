#!/usr/bin/env python3
"""Structured, evidence-backed review of Dagger.jl changes.

    python3 review/review.py collect  [--base REF] [--head REF|WORKTREE] [--pr N] ...
    python3 review/review.py task     <category>
    python3 review/review.py findings
    python3 review/review.py submit   [report.json]
    python3 review/review.py render   [report.json] [--format text|md]
    python3 review/review.py schema
    python3 review/review.py calibrate list|setup|score|summary ...

Needs Python 3.11+ and git; nothing else. See review/README.md.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from reviewlib import calibrate, collect as collect_mod, config, render, tasks, validate  # noqa: E402
from reviewlib.gitutil import WORKTREE, GitError, default_base, repo_root  # noqa: E402


def _out_dir(args) -> str:
    out = args.out or os.path.join(args.repo, "review", "out")
    os.makedirs(out, exist_ok=True)
    return out


def _load(path: str):
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def _dump(path: str, data) -> None:
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=1, ensure_ascii=False)
        fh.write("\n")


def cmd_collect(args) -> int:
    base = args.base or default_base(args.repo)
    attach = {}
    for item in args.attach or []:
        if "=" not in item:
            sys.exit(f"--attach expects NAME=PATH, got {item!r}")
        name, path = item.split("=", 1)
        attach[name] = path
    ev = collect_mod.collect(args.repo, base, args.head, attach=attach, lcov=args.lcov, pr_json=args.pr_json,
                             checks_json=args.checks_json, pr=args.pr, gh_repo=args.gh_repo)
    out = _out_dir(args)
    path = os.path.join(out, "evidence.json")
    _dump(path, ev)
    # Fragments were written against the previous evidence. Set them aside rather than
    # deleting them: after a small change most are still right and only need re-checking.
    frag_dir = os.path.join(out, "fragments")
    prev_dir = os.path.join(out, "fragments.previous")
    had = os.path.isdir(frag_dir) and any(f.endswith(".json") for f in os.listdir(frag_dir))
    if had:
        shutil.rmtree(prev_dir, ignore_errors=True)
        os.rename(frag_dir, prev_dir)
    os.makedirs(frag_dir, exist_ok=True)
    print(render.evidence_overview(ev))
    print(f"\nevidence: {os.path.relpath(path)}  (id {ev['evidence_id']})")
    if had:
        print(f"fragments from the previous collection were moved to {os.path.relpath(prev_dir)}; "
              "re-check each against the new evidence before copying it back")
    return 0


def cmd_task(args) -> int:
    out = _out_dir(args)
    ev = _load(os.path.join(out, "evidence.json"))
    if args.category == "all":
        print("\n".join(c["id"] for c in config.categories()))
        return 0
    print(tasks.task_prompt(args.category, ev, out_dir=os.path.relpath(out)))
    return 0


def cmd_findings(args) -> int:
    out = _out_dir(args)
    report = tasks.assemble(os.path.join(out, "fragments"), _load(os.path.join(out, "evidence.json")))
    print(tasks.findings_prompt(report, out_dir=os.path.relpath(out)))
    return 0


def _report_path(args, out: str) -> str:
    if args.report:
        return args.report
    path = os.path.join(out, "report.json")
    frag_dir = os.path.join(out, "fragments")
    if os.path.isdir(frag_dir) and any(f.endswith(".json") for f in os.listdir(frag_dir)):
        _dump(path, tasks.assemble(frag_dir, _load(os.path.join(out, "evidence.json"))))
    return path


def cmd_submit(args) -> int:
    out = _out_dir(args)
    ev_path = args.evidence or os.path.join(out, "evidence.json")
    if not os.path.isfile(ev_path):
        sys.exit(f"no evidence at {ev_path}; run `review.py collect` first")
    ev = _load(ev_path)
    path = _report_path(args, out)
    if not os.path.isfile(path):
        sys.exit(f"no report at {path} and no fragments in {out}/fragments")
    try:
        report = _load(path)
    except json.JSONDecodeError as err:
        print(f"REJECTED: {path} is not valid JSON: {err}")
        return 1
    result = validate.validate(report, ev, args.repo, check_stale=not args.no_stale_check)
    if result.errors:
        print(f"REJECTED: {len(result.errors)} problem(s) in {os.path.relpath(path)}\n")
        for e in result.errors:
            print(f"  [{e.code}] {e.where}: {e.message}")
        print("\nFix the report (not the verdicts: if a claim cannot be supported, the verdict is `unverified`), "
              "then submit again.")
        return 1
    final = validate.finalize(report, ev, result)
    _dump(os.path.join(out, "report.validated.json"), final)
    text = render.brief(final, ev, fmt="text")
    with open(os.path.join(out, "brief.txt"), "w", encoding="utf-8") as fh:
        fh.write(text + "\n")
    with open(os.path.join(out, "brief.md"), "w", encoding="utf-8") as fh:
        fh.write(render.brief(final, ev, fmt="md") + "\n")
    print(text)
    print(f"\nACCEPTED. Written: {os.path.relpath(out)}/report.validated.json, brief.txt, brief.md")
    return 0


def cmd_render(args) -> int:
    out = _out_dir(args)
    report = _load(args.report or os.path.join(out, "report.validated.json"))
    ev = _load(args.evidence or os.path.join(out, "evidence.json"))
    print(render.brief(report, ev, fmt=args.format, nits=args.nits, verbose=args.verbose))
    return 0


def cmd_schema(args) -> int:
    path = os.path.join(config.REVIEW_DIR, "report.schema.json")
    _dump(path, validate.json_schema())
    print(f"wrote {os.path.relpath(path)}")
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="review.py", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--repo", help="repository to review (default: the git repository containing the current directory)")
    ap.add_argument("--out", help="output directory (default: <repo>/review/out)")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("collect", help="gather evidence about a change into evidence.json")
    p.add_argument("--base", help="base revision (default: merge base of HEAD with origin/master)")
    p.add_argument("--head", default="HEAD", help=f"head revision, or {WORKTREE} to include uncommitted and untracked changes (default: HEAD)")
    p.add_argument("--pr", help="pull request number; fetches its description and the CI results for its head commit with `gh api`")
    p.add_argument("--gh-repo", metavar="OWNER/REPO", help="repository the PR lives in (default: the one `gh` infers from this clone)")
    p.add_argument("--pr-json", help="PR metadata from a file instead: `gh api repos/OWNER/REPO/pulls/N`, or `gh pr view N --json number,title,body,labels,author,url`")
    p.add_argument("--checks-json", help="CI results from a file instead: `gh pr checks N --json name,state,bucket,workflow`, or any list of {name, conclusion}")
    p.add_argument("--lcov", action="append", help="LCOV file from a test run of head (repeatable)")
    p.add_argument("--attach", action="append", metavar="NAME=PATH",
                   help="attach a JSON file under /external/NAME (repeatable), e.g. benchmarks=benchmark_results/summary.json")
    p.set_defaults(fn=cmd_collect)

    p = sub.add_parser("task", help="print the instructions, rubric and evidence for one category")
    p.add_argument("category", help="category id, or `all` to list them")
    p.set_defaults(fn=cmd_task)

    p = sub.add_parser("findings", help="list every problem claim, to group them into findings before submitting")
    p.set_defaults(fn=cmd_findings)

    p = sub.add_parser("submit", help="validate a report against the evidence and print the brief")
    p.add_argument("report", nargs="?", help="report JSON (default: assemble <out>/fragments/*.json)")
    p.add_argument("--evidence")
    p.add_argument("--no-stale-check", action="store_true", help="skip checking that the diff is unchanged since `collect`")
    p.set_defaults(fn=cmd_submit)

    p = sub.add_parser("render", help="print the brief for an already validated report")
    p.add_argument("report", nargs="?")
    p.add_argument("--evidence")
    p.add_argument("--format", choices=("text", "md"), default="text")
    p.add_argument("--nits", action="store_true", help="also list findings that are only nits (text format)")
    p.add_argument("--verbose", action="store_true", help="show what each reviewer said under every finding (text format)")
    p.set_defaults(fn=cmd_render)

    p = sub.add_parser("schema", help="regenerate report.schema.json from categories.toml")
    p.set_defaults(fn=cmd_schema)

    calibrate.add_parser(sub)

    args = ap.parse_args(argv)
    try:
        args.repo = os.path.abspath(args.repo) if args.repo else repo_root()
        return args.fn(args)
    except (GitError, ValueError, FileNotFoundError) as err:
        print(f"error: {err}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
