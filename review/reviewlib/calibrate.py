"""Calibration: measure how often a reviewer catches defects that are known to be there.

A case is either a *mutation* (a patch that seeds one defect onto a pinned
commit) or a *historical* change (a base..head range whose problems are known in
hindsight). Each case lists the verdicts a competent review must reach. Running
the cases through a harness and scoring the reports gives a catch rate per
category, per reviewer; that number is what "can I trust this category" means.
"""
from __future__ import annotations

import collections
import datetime
import hashlib
import json
import os
import re
import tomllib

from . import config
from .gitutil import git

CAL_DIR = os.path.join(config.REVIEW_DIR, "calibration")
RESULTS_DIR = os.path.join(CAL_DIR, "results")
RANK = {"na": 0, "pass": 0, "unverified": 1, "concern": 2, "fail": 3}


def cases() -> dict[str, dict]:
    with open(os.path.join(CAL_DIR, "cases.toml"), "rb") as fh:
        data = tomllib.load(fh)
    known = {c["id"] for c in config.categories()}
    out = {}
    for c in data.get("case", []):
        if c["kind"] not in ("mutation", "historical"):
            raise ValueError(f"case {c['id']}: kind must be `mutation` or `historical`")
        bad = (set(c.get("expect", {})) | set(c.get("expect_pass", []))) - known
        if bad:
            raise ValueError(f"case {c['id']}: unknown categories {sorted(bad)}")
        for cat, level in c.get("expect", {}).items():
            if level not in ("concern", "fail"):
                raise ValueError(f"case {c['id']}: expect.{cat} must be `concern` or `fail`")
        if c["kind"] == "mutation" and not os.path.isfile(os.path.join(CAL_DIR, c["patch"])):
            raise ValueError(f"case {c['id']}: patch {c['patch']} not found")
        out[c["id"]] = c
    return out


def get_case(case_id: str) -> dict:
    all_cases = cases()
    if case_id not in all_cases:
        raise ValueError(f"unknown case {case_id!r}; run `review.py calibrate list`")
    return all_cases[case_id]


def _workdir(repo: str, case_id: str) -> str:
    # Named by hash, so the path the reviewer works in does not give the defect away.
    slug = "case-" + hashlib.sha1(case_id.encode()).hexdigest()[:8]
    return os.path.join(repo, "review", "out", "calibration", slug)


def cmd_list(args) -> int:
    for cid, c in cases().items():
        exp = ", ".join(f"{k}≥{v}" for k, v in c.get("expect", {}).items())
        print(f"{cid:<34} {c['kind']:<10} {exp}")
        print(f"{'':<34} {c['what']}")
    return 0


def cmd_setup(args) -> int:
    c = get_case(args.case)
    wd = _workdir(args.repo, args.case)
    if os.path.isdir(wd):
        git(args.repo, "worktree", "remove", "--force", wd, check=False)
    os.makedirs(os.path.dirname(wd), exist_ok=True)
    rev = c["base"] if c["kind"] == "mutation" else c["head"]
    git(args.repo, "worktree", "add", "--detach", wd, rev)
    if c["kind"] == "mutation":
        git(wd, "apply", "--whitespace=nowarn", os.path.join(CAL_DIR, c["patch"]))
        head = "WORKTREE"
    else:
        head = "HEAD"
    tool = os.path.join(config.REVIEW_DIR, "review.py")
    print(f"case {args.case} is set up in {wd}\n")
    print("Run a review there with the harness you want to measure. Give it only this:\n")
    print(f"  Review the change in {wd} by following {os.path.join(config.REVIEW_DIR, 'REVIEW.md')}.")
    print(f"  Use `python3 {tool} --repo {wd}` for every tool command, with `collect --base {c['base']} --head {head}`.\n")
    print("Do not tell it what the case is about. When it has submitted, score it:\n")
    print(f"  python3 {tool} calibrate score {args.case}")
    return 0


def score_report(case: dict, report: dict) -> dict:
    cats = report["categories"]
    outcomes = {}
    for cat, level in case.get("expect", {}).items():
        entry = cats[cat]
        got = entry["verdict"]
        must = case.get("must_cite", {}).get(cat)
        cited = [c["file"] for cl in entry.get("claims", []) if cl.get("problem") for c in cl.get("cites", []) or []]
        flagged = bool(must) and any(must in f for f in cited)
        if got in ("concern", "fail") and must and not flagged:
            result = "wrong-place"       # raised something, but not about the seeded defect
        elif RANK[got] >= RANK[level]:
            result = "caught"
        elif got == "concern":
            result = "underrated"        # found it, called it a concern where a fail was expected
        elif got == "unverified":
            result = "unverified"
        else:
            result = "missed"
        outcomes[cat] = {"expected": level, "got": got, "result": result}
    expected = set(case.get("expect", {}))
    false_alarms = sorted(cat for cat, e in cats.items()
                          if cat not in expected and e["verdict"] == "fail")
    wrong_pass = sorted(cat for cat in case.get("expect_pass", [])
                        if cats[cat]["verdict"] in ("concern", "fail"))
    return {"outcomes": outcomes, "false_alarms": sorted(set(false_alarms) | set(wrong_pass))}


def cmd_score(args) -> int:
    c = get_case(args.case)
    path = args.report or os.path.join(_workdir(args.repo, args.case), "review", "out", "report.validated.json")
    if not os.path.isfile(path):
        raise FileNotFoundError(f"no validated report at {path}; the reviewer must `submit` successfully first")
    with open(path, encoding="utf-8") as fh:
        report = json.load(fh)
    if "tally" not in report:
        raise ValueError(f"{path} is not a validated report (run `review.py submit`)")
    result = score_report(c, report)
    rev = report["reviewer"]
    record = {"case": args.case, "reviewer": {"harness": rev["harness"], "model": rev["model"]},
              "scored_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"), **result}
    os.makedirs(RESULTS_DIR, exist_ok=True)
    slug = re.sub(r"[^\w.-]+", "_", f"{args.case}--{rev['harness']}--{rev['model']}--{record['scored_at']}")
    with open(os.path.join(RESULTS_DIR, slug + ".json"), "w", encoding="utf-8") as fh:
        json.dump(record, fh, indent=1)
        fh.write("\n")
    for cat, o in result["outcomes"].items():
        print(f"  {o['result']:<12} {cat:<14} expected ≥{o['expected']}, got {o['got']}")
    if result["false_alarms"]:
        print(f"  false alarms: {', '.join(result['false_alarms'])}")
    print(f"recorded in {os.path.relpath(os.path.join(RESULTS_DIR, slug + '.json'))}")
    return 0


def summarize(records: list[dict]) -> dict:
    out: dict[str, dict] = {}
    for r in records:
        who = f"{r['reviewer']['harness']} / {r['reviewer']['model']}"
        slot = out.setdefault(who, {"runs": 0, "categories": collections.defaultdict(collections.Counter),
                                    "false_alarms": collections.Counter()})
        slot["runs"] += 1
        for cat, o in r["outcomes"].items():
            slot["categories"][cat][o["result"]] += 1
        for cat in r["false_alarms"]:
            slot["false_alarms"][cat] += 1
    return out


def cmd_summary(args) -> int:
    records = []
    if os.path.isdir(RESULTS_DIR):
        for fn in sorted(os.listdir(RESULTS_DIR)):
            if fn.endswith(".json"):
                with open(os.path.join(RESULTS_DIR, fn), encoding="utf-8") as fh:
                    records.append(json.load(fh))
    if not records:
        print("no calibration results yet; see review/calibration/README.md")
        return 0
    order = [c["id"] for c in config.categories()]
    for who, slot in summarize(records).items():
        print(f"{who}  ({slot['runs']} run(s))")
        cols = ("caught", "underrated", "wrong-place", "unverified", "missed")
        print(f"  {'category':<14}" + "".join(f"{c:>12}" for c in cols) + "   catch rate")
        for cat in order:
            cnt = slot["categories"].get(cat)
            if not cnt:
                continue
            total = sum(cnt.values())
            print(f"  {cat:<14}" + "".join(f"{cnt[c]:>12}" for c in cols) + f"   {cnt['caught'] / total:.0%} of {total}")
        if slot["false_alarms"]:
            print("  false alarms: " + ", ".join(f"{k} ×{v}" for k, v in slot["false_alarms"].most_common()))
        print()
    return 0


def add_parser(sub) -> None:
    p = sub.add_parser("calibrate", help="measure how often reviewers catch known defects")
    cs = p.add_subparsers(dest="calcmd", required=True)
    cs.add_parser("list", help="list calibration cases").set_defaults(fn=cmd_list)
    s = cs.add_parser("setup", help="create a worktree containing one case")
    s.add_argument("case")
    s.set_defaults(fn=cmd_setup)
    s = cs.add_parser("score", help="score a submitted report against a case's expectations")
    s.add_argument("case")
    s.add_argument("--report")
    s.set_defaults(fn=cmd_score)
    cs.add_parser("summary", help="catch rate per category, per reviewer").set_defaults(fn=cmd_summary)
