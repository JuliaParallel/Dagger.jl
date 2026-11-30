#!/usr/bin/env python3
"""Structured, evidence-backed review of Dagger.jl changes.

    python3 review/review.py start    <PR> [--prefix P]  # worktree ../Dagger-<PR>, branch <P>/review/pr<PR>
    python3 review/review.py status                   # every review worktree, and where its review stands
    python3 review/review.py serve                    # live review dashboard on localhost
    python3 review/review.py collect  [--base REF] [--head REF|WORKTREE] [--pr N] ...
    python3 review/review.py attach   NAME=PATH ... [--remove NAME]   # a measurement made during the review
    python3 review/review.py task     <category>
    python3 review/review.py findings
    python3 review/review.py submit   [report.json]
    python3 review/review.py questions [--write]      # the reviewers' questions for the maintainer
    python3 review/review.py rerun                    # after answering: which categories to redo
    python3 review/review.py promote                  # project-wide answers -> AGENTS.md Invariants
    python3 review/review.py changes                  # findings the maintainer wants fixed: the work list
    python3 review/review.py hold <N|all> --until TEXT [--watch SPEC]   # park a finding until something happens
    python3 review/review.py holds [--check]          # list holds; --check tests their `watch` conditions
    python3 review/review.py render   [report.json] [--format text|md]
    python3 review/review.py schema
    python3 review/review.py calibrate list|setup|score|summary ...

Needs Python 3.11+ and git; nothing else. See review/README.md.
"""
from __future__ import annotations

import argparse
import datetime
import json
import os
import re
import shutil
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from reviewlib import answers, calibrate, collect as collect_mod, config, render, tasks, validate  # noqa: E402
from reviewlib import holds as holds_mod, worktree  # noqa: E402
from reviewlib.gitutil import WORKTREE, GitError, default_base, git, pr_base, repo_root  # noqa: E402


def _out_dir(args) -> str:
    """--out, else the review worktree's .review/, else <repo>/review/out."""
    if args.out:
        out = args.out
    elif worktree.load_pr(args.repo):
        out = worktree.state_dir(args.repo)
    else:
        out = os.path.join(args.repo, worktree.FALLBACK_OUT)
    os.makedirs(out, exist_ok=True)
    return out


def _register_output(args, out: str) -> None:
    if args.out:
        try:
            worktree.register_output(args.repo, out)
        except (GitError, OSError) as err:
            print(f"warning: could not register review output for the dashboard: {err}", file=sys.stderr)


def _shown(path: str) -> str:
    """`path` as printed to a reviewer: relative when it is under the current directory, else absolute, so
    an instruction to write `<out>/fragments/...` is right wherever the reviewer happens to be."""
    rel = os.path.relpath(path)
    return os.path.abspath(path) if rel.startswith("..") else rel


def _load(path: str):
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def _dump(path: str, data) -> None:
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=1, ensure_ascii=False)
        fh.write("\n")


AGENT_REVIEW_NOTE = ("*This review was written by an AI agent, acting on {who}'s review feedback: {who} agreed "
                     "with the findings below and asked for them to be addressed before merging. They could not be "
                     "pushed to this branch directly ({why}).*")


# Every commit an agent pushes to a contributor's branch says so, whatever attribution its harness adds:
# the author and later readers of the history must be able to tell who wrote it, and on whose say.
DISCLOSURE = "Written by an AI agent on {who}'s review feedback."
MAINTAINER_KEY = "dagger-review.maintainer"


def _maintainer(repo: str) -> str | None:
    """The GitHub login of the maintainer who asks for the changes (git config dagger-review.maintainer)."""
    return git(repo, "config", "--get", MAINTAINER_KEY, check=False).strip() or None


def _push_guidance(repo: str, pr: dict) -> list[str]:
    """Where the commits go, after listing them. An open PR's fixes go to the author's branch; a merged or
    closed PR's review branch started at its base branch's tip, so its commits are a follow-up for a new
    branch and PR, and pushing it to the author's old branch would push the base branch with them."""
    number = pr.get("number") or "<N>"
    follow_up = (pr.get("state") or "OPEN").upper() != "OPEN"
    since = pr.get("base_ref") if follow_up else pr.get("head")
    out = []
    if since:
        # A commit made from this work list says which finding it fixes (the skeleton's "Review finding"
        # line); anything else on the branch is someone's experiment until the maintainer says otherwise.
        raw = git(repo, "log", "--reverse", "--no-decorate", "--format=%h%x1f%s%x1f%B%x1e", f"{since}..HEAD", check=False)
        log = [r.strip("\n").split("\x1f") for r in raw.split("\x1e") if r.strip()]
        fix = re.compile(rf"^Review finding \S+ on PR #{re.escape(str(number))}\b", re.M)
        others = [sha for sha, _, body in log if not fix.search(body)]
        where = f"the tip of {since}" if follow_up else f"the PR head {since[:12]}"
        out.append(f"HEAD carries {len(log)} commit(s) beyond {where}; every one of them is pushed below, so check "
                   "that each is one of the commits above (the branch may also hold the maintainer's experiments):")
        out += [f"  {sha} {subj}" + ("" if sha not in others else "   <- NOT a requested fix (no \"Review finding ... "
                                    f"on PR #{number}\" line)") for sha, subj, _ in log] \
            or ["  (none yet: commit the fixes first)"]
        if others and len(others) < len(log):
            fixes = " ".join(sha for sha, _, _ in log if sha not in others)
            out.append(f"Do not push HEAD as it is: {len(others)} commit(s) above are not requested fixes. Unless the "
                       f"maintainer says they belong, put the fixes on a branch of their own and push that instead:\n"
                       f"  git switch -c {pr.get('branch') or 'review'}-push {since} && git cherry-pick {fixes}")
        elif others:
            out.append("None of these commits names a requested finding: ask the maintainer before pushing any of them.")
        out.append("")
    if follow_up:
        remote, _, base = (pr.get("base_ref") or "origin/master").partition("/")
        branch = pr.get("branch") or "<branch>"
        out.append(f"PR #{number} is {pr['state'].lower()}, so these commits are a follow-up, not more of its work: do "
                   f"not push them to the author's old branch{' ' + pr['head_ref'] if pr.get('head_ref') else ''}. "
                   f"Push them to a new branch and open a new PR against {base} that refers to #{number}:\n"
                   f"  git push {remote} HEAD:{branch}\n"
                   f"  gh pr create --base {base} --head {branch}")
        return out
    if pr.get("head_repo") and pr.get("head_ref"):
        url = f"git@github.com:{pr['head_repo']}.git"
        out.append(f"Push to the author's branch: `git push {url} HEAD:{pr['head_ref']}` (fast-forward only: if the "
                   f"author pushed meanwhile, `git fetch {url} {pr['head_ref']}` and rebase onto it first; never "
                   "force-push).")
        cross = pr.get("cross_repository")
        if cross is True and pr.get("maintainer_can_modify") is False:
            out.append("NOTE: the PR comes from a fork that does not allow maintainers to push to its branch, so "
                       "expect the push to be refused.")
        elif cross is None:
            out.append(f"NOTE: the review's pr.json does not say whether the PR comes from a fork; run "
                       f"`review.py start {number}` again to record it.")
    out.append(f"\nThen run `review.py start {number}` again, so the review records the new head.")
    out.append(f"\nIf the commits cannot be pushed (refused, or a fix needs the author's decision), post them as a "
               f"PR review instead (`gh pr review {number} --comment --body-file <file>`), one section per finding "
               "with the proposed change, opening with:\n\n  "
               + AGENT_REVIEW_NOTE.format(who=_maintainer(repo) or "<maintainer>", why="<reason>"))
    return out


def cmd_changes(args) -> int:
    """The work list for findings the maintainer wants fixed: what to change, the commit message for each,
    and where to push (or, failing that, what to post)."""
    out = _out_dir(args)
    validated = os.path.join(out, "report.validated.json")
    if not os.path.isfile(validated):
        sys.exit(f"no brief yet ({validated}); submit the review first")
    final = _load(validated)
    pr = worktree.load_pr(args.repo) or {}
    moved = validate.superseded((final.get("repo") or {}).get("head"), pr.get("head"))
    if moved:
        # The findings, and the [[change]] entries made from them, may describe code no longer proposed: the
        # author may have fixed a finding already, or the agent's own fixes are now part of the PR.
        raise ValueError(f"refusing to list the work: the brief is out of date ({moved}), so `submit` would "
                         "reject its evidence (E004). Bring the review up to date first: `review.py collect`, "
                         "re-check the fragments against the new evidence, and `review.py submit`; then ask the "
                         "maintainer whether the [[change]] entries still stand.")
    requested = answers.load_changes(out)
    if not requested:
        print(f"No [[change]] entries in {_shown(os.path.join(out, answers.ANSWERS_FILE))}: the maintainer has not "
              "asked for any finding to be fixed.")
        return 0
    rows = answers.bind(out, final, rebind=("change",) if args.rebind else ())
    bad = answers.unresolved(rows)
    if bad:
        # Acting on a guess here pushes a fix for the wrong finding, or for one the maintainer put on hold.
        raise ValueError("refusing to list the work: these entries in answers.toml no longer name the finding "
                         "they were written for, so no change may be made for any of them until the "
                         "maintainer says which finding each means:\n  " + "\n  ".join(bad))
    held: dict[str, list[dict]] = {}
    for r in rows["hold"]:
        held.setdefault("*" if r["state"] == "review" else r["finding"]["id"], []).append(r["entry"])
    titles = {c["id"]: c["title"] for c in config.categories()}
    num = f"PR #{pr['number']}" if pr.get("number") else "this change"
    who = _maintainer(args.repo)
    print(f"Requested changes for {num}: one commit per finding, in this order.\n")
    if who is None:
        print(f"Each commit message ends with the disclosure line below. Replace <maintainer> in it with the GitHub "
              f"login of the maintainer who asked (`git config {MAINTAINER_KEY} <login>` fills it in).\n")
    for k, (c, r) in enumerate(zip(requested, rows["change"]), 1):
        f, n = r["finding"], r["number"]
        on_hold = held.get(f["id"], []) + held.get("*", [])
        if on_hold:
            print(f"## {k}. Finding {n} ({f['id']}): ON HOLD until {on_hold[0]['until']}; skip it until the "
                  "maintainer releases the hold.\n")
            continue
        how = c["solution"] or "Address it as the review reported it."
        print(f"## {k}. Finding {n} ({f['id']}, {f['severity']}): {f['title']}")
        if r["message"]:
            print(f"   ({r['message']})")
        if f.get("detail"):
            print(f"   {f['detail']}")
        for cl in f["claims"]:
            print(f"   - {titles[cl['category']]} ({cl['severity']}): {cl['text']}")
        if f.get("read"):
            print("   read: " + ", ".join(f"{r['file']}:{r['lines'][0]}-{r['lines'][1]}" for r in f["read"]))
        print(f"   The maintainer asks: {how}")
        print("\n   Commit message:\n")
        print("     <one-line summary of what this commit changes>\n")
        print(f"     Review finding {n} on {num} ({f['severity']}): {f['title']}")
        print(f"     Requested: {how}" if c["solution"] else
              "     Requested: address as reported; the solution below is the agent's.")
        print("\n     <what was changed and why, and how it was verified>\n")
        print(f"     {DISCLOSURE.format(who=who or '<maintainer>')}\n")
    print("\n".join(_push_guidance(args.repo, pr)))
    return 0


def cmd_hold(args) -> int:
    """Append a [[hold]] to answers.toml, stamped with the time and the PR head it was placed at, and bind it
    to the finding it names in the current brief."""
    out = _out_dir(args)
    if args.watch:
        answers.parse_watch(args.watch)
    ref = None if args.finding == "all" else int(args.finding) if args.finding.isdigit() else args.finding
    validated = os.path.join(out, "report.validated.json")
    final = _load(validated) if os.path.isfile(validated) else {}
    if ref is not None:
        if not final:
            raise ValueError(f"no brief yet ({_shown(validated)}): a finding is named by the number or id the brief "
                             "shows it under, so submit the review first (or hold `all`)")
        if answers.lookup(final, ref) is None:
            raise ValueError(f"the brief has no finding {args.finding} (numbers 1-{len(answers.finding_numbers(final))}, "
                             f"ids {', '.join(answers.finding_numbers(final))})")
    pr = worktree.load_pr(args.repo) or {}
    now = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")
    lines = ["", "[[hold]]"]
    tag = None
    if ref is not None:
        # The hold's own tag ties it to the finding it is placed on now, whatever other entries say.
        tag = answers.new_tag({e["binding"] for e in answers.load_changes(out) + answers.load_holds(out)})
        lines.append(f"binding = {json.dumps(tag)}")
        lines.append(f"finding = {json.dumps(ref)}")
    lines.append(f"until = {json.dumps(args.until)}")
    if args.watch:
        lines.append(f"watch = {json.dumps(args.watch)}")
    lines.append(f"since = {json.dumps(now)}")
    if pr.get("head"):
        lines.append(f"head = {json.dumps(pr['head'])}")
    path = os.path.join(out, answers.ANSWERS_FILE)
    new = not os.path.isfile(path)
    with open(path, "a", encoding="utf-8") as fh:
        fh.write((answers.ANSWERS_HEADER if new else "") + "\n".join(lines) + "\n")
    answers.load_holds(out)              # fail now, not later, if the file no longer parses
    what = "the review"
    if ref is not None:
        r = next(r for r in answers.bind(out, final)["hold"] if r["entry"]["binding"] == tag)
        if r["finding"] is None:          # cannot happen for a fresh tag; say so rather than fail later
            raise ValueError(f"the hold was recorded in {_shown(path)} but is not bound: {r['message']}")
        what = f"finding {r['number']} ({r['finding']['id']}: {r['finding']['title'][:70]})"
    print(f"held {what} until {args.until}"
          + (f" (watch: {args.watch})" if args.watch else "") + f"; recorded in {_shown(path)}. "
          "`review.py submit` (or `render`) shows it in the brief; delete the entry to release it.")
    return 0


def _hold_rows(out: str, pr: dict, repo: str, check: bool, rebind: bool = False) -> list[tuple[dict, str, str, str]]:
    """(hold, label, state, detail) for each hold in `out`. A hold whose finding is no longer in the brief
    has state "stale", whatever its `watch` says."""
    hs = answers.load_holds(out)
    if not hs:
        return []
    validated = os.path.join(out, "report.validated.json")
    final = _load(validated) if os.path.isfile(validated) else {}
    rows = []
    for r in answers.bind(out, final, rebind=("hold",) if rebind else ())["hold"]:
        h, f = r["entry"], r["finding"]
        if r["state"] == "review":
            label = "whole review"
        elif f is not None:
            label = f"finding {r['number']} ({f['id']}: {f['title'][:70]})"
        else:
            label = f"finding {h['finding']}"
        if r["state"] in ("stale", "missing"):
            state, detail = "stale", r["message"]
        else:
            state, detail = holds_mod.check(h, pr, repo, pr.get("started")) if check else \
                ("unchecked", "") if h.get("watch") else ("manual", "")
            if r["message"]:
                detail = f"{r['message']}. {detail}".rstrip(". ") if detail else r["message"]
        rows.append((h, label, state, detail))
    return rows


def cmd_holds(args) -> int:
    out = _out_dir(args)
    pr = worktree.load_pr(args.repo) or {}
    rows = _hold_rows(out, pr, args.repo, args.check, rebind=args.rebind)
    if not rows:
        print("Nothing on hold.")
        return 0
    for h, label, state, detail in rows:
        print(f"{h['id']:<4} {label}\n     until: {h['until']}" + (f"\n     watch: {h['watch']}" if h.get("watch") else "")
              + (f"\n     [{state.upper()}] {detail}" if args.check or state == "stale" else ""))
    if args.check and any(r[2] == "met" for r in rows):
        print("\nA watched condition has been met: tell the maintainer, with the detail above. Do not act on the "
              "finding or release the hold yourself; that is their decision.")
    if any(r[2] == "stale" for r in rows):
        print("\nA hold no longer names a finding in the brief (STALE above): tell the maintainer. Until they "
              "re-point it, `review.py changes` refuses to list any work.")
        return 1
    return 0


def _maintainer_repo(args) -> str:
    """Where AGENTS.md's Invariants are read from and promoted to: the main checkout, not a review worktree
    (which holds the PR's own, possibly older, AGENTS.md and is thrown away when the review ends)."""
    return worktree.main_worktree(args.repo)


def cmd_start(args) -> int:
    pr, notes = worktree.start(args.repo, args.pr, prefix=args.prefix, branch=args.branch, path=args.path,
                               remote=args.remote, gh_repo=args.gh_repo, pr_json=args.pr_json)
    tool = os.path.abspath(__file__)
    print(f"PR #{pr['number']}: {pr['title']}  ({pr['state'].lower()}, head {pr['head'][:12]})")
    print(f"worktree: {pr['worktree']}\nbranch:   {pr['branch']}\nreview state: {worktree.state_dir(pr['worktree'])}")
    for n in notes:
        print(f"  - {n}")
    print(f"\nRun every later command from the worktree, with this checkout's tool:\n"
          f"  cd {pr['worktree']}\n  python3 {tool} collect      # reads the PR head and CI; no arguments needed")
    return 0


def cmd_status(args) -> int:
    rows = worktree.status(args.repo)
    for r in rows:
        sdir = worktree.state_dir(r["path"])
        hrows = _hold_rows(sdir, worktree.load_pr(r["path"]) or {}, r["path"], args.check_holds)
        r["holds"] = [(label, state, h["until"], detail) for h, label, state, detail in hrows]
    if not rows:
        print("No review worktrees. Start one with `review.py start <PR>`.")
        return 0
    for r in rows:
        v = r["verdicts"]
        verdicts = (", ".join(f"{n} {k}" for k, n in sorted(v.items(), key=lambda kv: config.VERDICTS.index(kv[0])
                                                                if kv[0] in config.VERDICTS else 99))
                    if v else "")
        extra = []
        if r["open_questions"]:
            extra.append(f"{r['open_questions']} open question(s)")
        if r["unapplied_answers"]:
            extra.append(f"{r['unapplied_answers']} answer(s) to rerun")
        if r.get("answers_error"):
            extra.append(f"answers.toml unreadable: {r['answers_error']}")
        print(f"#{r['number']:<5} {r['stage']:<10} {r['state'].lower():<7} {r['title'][:60]}")
        print(f"       {r['path']}  [{r['branch']}]" + (f"\n       {verdicts}" if verdicts else "")
              + (f"; {'; '.join(extra)}" if extra else ""))
        for label, state, until, detail in r["holds"]:
            print(f"       on hold: {label}, until {until}"
                  + (f"  [{state.upper()}: {detail}]" if (args.check_holds and state != "manual") or state == "stale"
                     else ""))
    return 0


def cmd_serve(args) -> int:
    from reviewlib import dashboard

    return dashboard.serve(args.repo, args.port, offline=args.offline)


def cmd_collect(args) -> int:
    pr = worktree.load_pr(args.repo)
    if pr:
        # A review worktree reviews its PR's head commit, not the branch: the branch may carry fixes.
        args.pr = args.pr or str(pr["number"])
        args.head = args.head or pr["head"]
        args.gh_repo = args.gh_repo or pr.get("gh_repo")
    args.head = args.head or "HEAD"
    if args.base:
        base = args.base
    elif pr and args.head == pr["head"] and pr.get("base_ref"):
        # The PR's own range, also once it has been merged into its base branch.
        base = pr_base(args.repo, args.head, pr["base_ref"], pr.get("merge_commit"), pr.get("base_oid"))
    else:
        base = default_base(args.repo, args.head, prefer=(pr or {}).get("base_ref"))
    attach = {}
    for item in args.attach or []:
        if "=" not in item:
            sys.exit(f"--attach expects NAME=PATH, got {item!r}")
        name, path = item.split("=", 1)
        attach[_attachment_name(name)] = path
    ev = collect_mod.collect(args.repo, base, args.head, attach=attach, lcov=args.lcov, pr_json=args.pr_json,
                             checks_json=args.checks_json, pr=args.pr, gh_repo=args.gh_repo)
    out = _out_dir(args)
    path = os.path.join(out, "evidence.json")
    carried = []
    if os.path.isfile(path):
        # Measurements attached to the previous collection still describe this head if the diff is the
        # same; keep them rather than make the reviewer repeat every --attach.
        prev = _load(path)
        if prev["repo"].get("diff_id") == ev["repo"]["diff_id"]:
            for name, val in (prev.get("external") or {}).items():
                if name not in ev["external"]:
                    ev["external"][name] = val
                    carried.append(name)
                    for key, prov in (prev.get("attachments") or {}).items():
                        if key == name or key.startswith(name + "/"):
                            ev.setdefault("attachments", {})[key] = prov
            if carried:
                ev["not_collected"] = [n for n in ev["not_collected"] if n["what"].removeprefix("external/") not in carried]
    _dump(path, ev)
    # Fragments were written against the previous evidence. Set them aside rather than
    # deleting them: after a small change most are still right and only need re-checking.
    # fragments.previous may already hold fragments that `rerun` set aside and nobody has redone
    # yet; those are still the latest version of their category, so only a newer copy replaces one.
    frag_dir = os.path.join(out, "fragments")
    prev_dir = os.path.join(out, "fragments.previous")
    had = os.path.isdir(frag_dir) and any(f.endswith(".json") for f in os.listdir(frag_dir))
    if had:
        os.makedirs(prev_dir, exist_ok=True)
        for name in os.listdir(frag_dir):
            os.replace(os.path.join(frag_dir, name), os.path.join(prev_dir, name))
        os.rmdir(frag_dir)
    os.makedirs(frag_dir, exist_ok=True)
    _register_output(args, out)
    print(render.evidence_overview(ev))
    print(f"\nevidence: {os.path.relpath(path)}  (id {ev['evidence_id']})")
    if carried:
        print(f"kept attachments from the previous collection (same diff): {', '.join(carried)}")
    if had:
        print(f"fragments from the previous collection were moved to {os.path.relpath(prev_dir)}; "
              "re-check each against the new evidence before copying it back")
    return 0


def _same_or_nested(a: str, b: str) -> bool:
    """Whether attachment names `a` and `b` are the same, or one is inside the other (`benchmarks/suite`)."""
    a, b = a.strip("/"), b.strip("/")
    return a == b or a.startswith(b + "/") or b.startswith(a + "/")


def _attachment_name(name: str) -> str:
    """NAME as given to `attach` or `--attach`: the path under /external/, so a leading `/external/` or
    `external/` (the pointer the brief shows) is dropped rather than nested as /external/external/NAME."""
    name = name.strip().strip("/")
    if name.startswith("external/"):
        name = name[len("external/"):]
    if not name or name == "external":
        raise ValueError("attach: NAME is the path under /external/ to attach at, e.g. benchmarks or benchmarks/linalg")
    return name


def cmd_attach(args) -> int:
    """Add measurements to the current evidence without collecting again, so fragments already written stay
    valid: a measurement made during the review is the usual case, not the exception. `--remove NAME` takes
    one out again (one attached by mistake, or under the wrong name)."""
    out = _out_dir(args)
    path = os.path.join(out, "evidence.json")
    if not os.path.isfile(path):
        sys.exit(f"no evidence at {path}; run `review.py collect` first")
    if not args.items and not args.remove:
        sys.exit("attach expects NAME=PATH ..., or --remove NAME")
    ev = _load(path)
    for name in args.remove or []:
        name = _attachment_name(name)
        parts = name.split("/")
        node = ev["external"]
        for p in parts[:-1]:
            node = node.get(p) if isinstance(node, dict) else None
        if not isinstance(node, dict) or parts[-1] not in node:
            raise ValueError(f"nothing is attached at /external/{name} (attached: "
                     f"{', '.join('/external/' + k for k in ev['external']) or 'nothing'})")
        del node[parts[-1]]
        for k in range(len(parts) - 1, 0, -1):          # drop parents the removal left empty
            parent = ev["external"]
            for p in parts[:k - 1]:
                parent = parent[p]
            if parent[parts[k - 1]] == {}:
                del parent[parts[k - 1]]
        for key in [k for k in ev.get("attachments") or {} if k == name or k.startswith(name + "/")]:
            del ev["attachments"][key]
        # Part of an attached file's data: what is left is no longer that file, and its provenance says so.
        edited = [k for k, prov in (ev.get("attachments") or {}).items() if name.startswith(k + "/")]
        for key in edited:
            collect_mod.mark_edited(ev["attachments"][key], name)
        if "benchmarks" not in ev["external"] and not any(n["what"] == "external/benchmarks" for n in ev["not_collected"]):
            ev["not_collected"].append({"what": "external/benchmarks", "why": collect_mod.NO_BENCHMARKS})
        print(f"removed /external/{name}" + "".join(f"; /external/{k} is now marked edited (no longer the contents "
                                                    f"of {ev['attachments'][k]['source']})" for k in edited))
    for item in args.items:
        if "=" not in item:
            sys.exit(f"attach expects NAME=PATH, got {item!r}")
        name, src = item.split("=", 1)
        name = _attachment_name(name)
        with open(src, "rb") as fh:
            raw = fh.read()
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as err:
            sys.exit(f"{src} is not valid JSON: {err}")
        collect_mod._set_path(ev["external"], name, data)
        ev.setdefault("attachments", {})[name] = collect_mod.provenance("attach", src, raw)
        # `benchmarks/<suite>` collects `external/benchmarks` too (and `benchmarks` every suite under it).
        ev["not_collected"] = [n for n in ev["not_collected"] if not (
            n["what"].startswith("external/") and _same_or_nested(n["what"].removeprefix("external/"), name))]
        ptr = f"/external/{name}"
        gated = any(ptr == p or ptr.startswith(p + "/") or p.startswith(ptr + "/")
                    for c in config.categories() for p in c["pass_requires_evidence"] if p.startswith("/external/"))
        print(f"attached {ptr}" + ("" if not gated or collect_mod.measurements(data, ptr) else
              " (not a measurement the tool recognizes: it can be cited, but cannot be what a Performance or "
              "Allocations `pass` rests on)"))
    _dump(path, ev)
    return 0


def cmd_task(args) -> int:
    out = _out_dir(args)
    ev = _load(os.path.join(out, "evidence.json"))
    if args.category == "all":
        print("\n".join(c["id"] for c in config.categories()))
        return 0
    print(tasks.task_prompt(args.category, ev, out_dir=_shown(out), repo=_maintainer_repo(args), out_path=out))
    return 0


def _current_report(out: str) -> dict:
    return tasks.assemble(os.path.join(out, "fragments"), _load(os.path.join(out, "evidence.json")))


def cmd_questions(args) -> int:
    out = _out_dir(args)
    report = _current_report(out)
    given = answers.load_answers(out)
    answered = {a["question"] for a in given if a["question"]}
    stubbed = set(answers.unfilled(out))
    qs = answers.questions(report["categories"])
    open_q = [q for q in qs if q["ref"] not in answered]
    if not qs:
        print("The reviewers asked no questions.")
    for q in qs:
        state = "answered" if q["ref"] in answered else "OPEN, stub to fill in" if q["ref"] in stubbed else "OPEN"
        print(f"{q['ref']:<18} [{state}] {q['text']}")
        if q["why"]:
            print(f"{'':<18} why: {q['why']}")
        if q["claims"]:
            print(f"{'':<18} claims that depend on it: {', '.join(q['claims'])}")
    if not open_q:
        return 0
    if args.write:
        open_q = [q for q in open_q if q["ref"] not in stubbed]      # already has a stub: do not add another
        if not open_q:
            print(f"\nEvery open question already has a stub in {os.path.relpath(os.path.join(out, answers.ANSWERS_FILE))}; "
                  "fill in its `text`, then run `review.py rerun`")
            return 0
    stubs = "".join(f'\n[[answer]]\nquestion = "{q["ref"]}"   # {q["text"]}\nscope = "change"   # or "project": '
                    f'true of Dagger in general\ntext = """\n"""\n' for q in open_q)
    path = os.path.join(out, answers.ANSWERS_FILE)
    if args.write:
        new = not os.path.isfile(path)
        with open(path, "a", encoding="utf-8") as fh:
            fh.write((answers.ANSWERS_HEADER if new else "") + stubs)
        print(f"\nappended {len(open_q)} stub(s) to {os.path.relpath(path)}; fill in each `text` (or delete a stub "
              "you do not want to answer), then run `review.py rerun`")
    else:
        print(f"\nTo answer, add to {os.path.relpath(path)} (or run `review.py questions --write`):\n{stubs}")
    return 0


def cmd_rerun(args) -> int:
    out = _out_dir(args)
    report = _current_report(out)
    state = answers.load_state(out)
    new, withdrawn = answers.pending(out)
    blank = answers.unfilled(out)
    if blank:
        print(f"Skipping {len(blank)} stub(s) with no `text` yet ({', '.join(q or 'feedback' for q in blank)}): "
              "they are sent once filled in.")
    if not new and not withdrawn:
        print(f"No new answers in {os.path.relpath(os.path.join(out, answers.ANSWERS_FILE))}; nothing to re-run.")
        return 0
    # Where a question may have been asked: the current fragments; those set aside by `collect` or an
    # earlier `rerun` and not yet redone (an answer written while the author pushed is still an answer);
    # and the brief the maintainer was reading.
    sources = [report]
    prev_dir = os.path.join(out, "fragments.previous")
    if os.path.isdir(prev_dir):
        sources.append(tasks.assemble(prev_dir, _load(os.path.join(out, "evidence.json"))))
    validated = os.path.join(out, "report.validated.json")
    briefed = {q["ref"]: q for q in (_load(validated).get("questions") or [])} if os.path.isfile(validated) else {}
    asked_before = {a["question"]: a.get("question_text") for a in state["applied"].values() if a["question"]}
    affected: list[str] = []
    for a in new:
        src = next((r for r in sources if a["question"] in {q["ref"] for q in answers.questions(r["categories"])}),
                   None)
        if a["question"] and src is None and a["question"] not in briefed and a["question"] not in asked_before:
            raise ValueError(f"answer {a['id']} answers {a['question']}, which no fragment asks or asked: not the "
                             "current ones, those set aside, or the last brief; check its `question`")
        q = next((q for q in answers.questions(src["categories"]) if q["ref"] == a["question"]), None) if src else None
        a["question_text"] = (q or briefed.get(a["question"]) or {}).get("text") or asked_before.get(a["question"])
        a["applies_to"] = answers.applies_to(a, src or report)
        affected += [c for c in a["applies_to"] if c not in affected]
    # An answer the maintainer deleted (or replaced) must stop reaching reviewers, and the categories
    # that considered it are redone without it.
    for aid in withdrawn:
        affected += [c for c in state["applied"][aid]["applies_to"] if c not in affected]
    if os.path.isfile(validated):
        shutil.copyfile(validated, os.path.join(out, answers.BEFORE_FILE))
    frag_dir, prev_dir = os.path.join(out, "fragments"), os.path.join(out, "fragments.previous")
    os.makedirs(prev_dir, exist_ok=True)
    moved = []
    for name in [f"{c}.json" for c in affected] + [tasks.FINDINGS_FILE]:
        src = os.path.join(frag_dir, name)
        if os.path.isfile(src):
            os.replace(src, os.path.join(prev_dir, name))
            moved.append(name)
    state["rounds"] += 1
    edited = {a["id"] for a in new if a["id"] in state["applied"]}
    gone = {aid: state["applied"].pop(aid) for aid in withdrawn}
    for a in new:
        state["applied"][a["id"]] = a
    answers.save_state(out, state)
    order = [c["id"] for c in config.categories()]
    print(f"Round {state['rounds']}: {len(new)} answer(s) sent"
          + (f", {len(gone)} withdrawn," if gone else "") + f" to {len(affected)} categor"
          f"{'y' if len(affected) == 1 else 'ies'}.")
    for a in new:
        print(f"  {a['id']:<4} {a['question'] or 'general feedback':<18} → {', '.join(a['applies_to'])}"
              + ("  (edited since it was sent: sent again)" if a["id"] in edited else ""))
    for aid, a in gone.items():
        print(f"  {aid:<4} {a['question'] or 'general feedback':<18} withdrawn (no longer in answers.toml) from "
              f"{', '.join(a['applies_to'])}")
    print(f"\nSet aside in {os.path.relpath(prev_dir)}: {', '.join(moved) or 'nothing'}.")
    print("Next, for each category below, give a reviewer `review.py task <category>`: it now shows the answers "
          "and the category's previous fragment to revise. Then `review.py findings` (the old grouping is in "
          f"{os.path.relpath(prev_dir)}/{tasks.FINDINGS_FILE}) and `review.py submit`; the brief will show which "
          "verdicts your answers changed.")
    print("  " + " ".join(c for c in order if c in affected))
    if any(a["scope"] == "project" for a in new):
        print("\nSome answers are `scope = \"project\"`: run `review.py promote` to add them to AGENTS.md's "
              "Invariants, so every future review knows them.")
    return 0


def cmd_promote(args) -> int:
    out = _out_dir(args)
    meta_path = os.path.join(out, "fragments", "_meta.json")
    title = _load(meta_path).get("title") if os.path.isfile(meta_path) else None
    added = answers.promote(_maintainer_repo(args), answers.load_answers(out), title)
    if not added:
        print("Nothing to add: no `scope = \"project\"` answer whose text is not already in AGENTS.md.")
        return 0
    print(f"Added to the Invariants section of AGENTS.md ({len(added)}); review the wording and commit it:")
    print("\n".join("  " + a for a in added))
    return 0


def cmd_findings(args) -> int:
    out = _out_dir(args)
    report = tasks.assemble(os.path.join(out, "fragments"), _load(os.path.join(out, "evidence.json")))
    print(tasks.findings_prompt(report, out_dir=_shown(out)))
    return 0


def _report_path(args, out: str) -> str:
    if args.report:
        return args.report
    path = os.path.join(out, "report.json")
    frag_dir = os.path.join(out, "fragments")
    if os.path.isdir(frag_dir) and any(f.endswith(".json") for f in os.listdir(frag_dir)):
        _dump(path, tasks.assemble(frag_dir, _load(os.path.join(out, "evidence.json"))))
    return path


def _with_holds(out: str, final: dict) -> dict:
    """`final` with the holds answers.toml has now, each bound to the finding it was placed on. The brief
    shows holds as they stand when it is printed, so one placed after `submit` shows on the next `render`."""
    hs = answers.load_holds(out)
    for h, r in zip(hs, answers.bind(out, final)["hold"]):
        if r["state"] != "review":
            h["finding_id"] = r["finding"]["id"] if r["finding"] else None
            if r["state"] in ("stale", "missing"):
                h["stale"] = r["message"]
    return {**final, "holds": hs}


def cmd_submit(args) -> int:
    out = _out_dir(args)
    ev_path = args.evidence or os.path.join(out, "evidence.json")
    if not os.path.isfile(ev_path):
        sys.exit(f"no evidence at {ev_path}; run `review.py collect` first")
    ev = _load(ev_path)
    answer_round = answers.load_state(out)["rounds"]
    path = _report_path(args, out)
    if not os.path.isfile(path):
        sys.exit(f"no report at {path} and no fragments in {out}/fragments")
    try:
        report = _load(path)
    except json.JSONDecodeError as err:
        print(f"REJECTED: {path} is not valid JSON: {err}")
        return 1
    pr = worktree.load_pr(args.repo) or {}
    result = validate.validate(report, ev, args.repo, check_stale=not args.no_stale_check, pr_head=pr.get("head"))
    if result.errors:
        print(f"REJECTED: {len(result.errors)} problem(s) in {os.path.relpath(path)}\n")
        for e in result.errors:
            print(f"  [{e.code}] {e.where}: {e.message}")
        if result.held:
            print(f"\nNot yet checked, because they have rejected claims: the verdicts of {', '.join(result.held)}. "
                  "Fix the claims first; the verdict checks run once they are valid.")
        print("\nFix the report (not the verdicts: if a claim cannot be supported, the verdict is `unverified`), "
              "then submit again.")
        return 1
    validated = os.path.join(out, "report.validated.json")
    if os.path.isfile(validated):
        # Entries written while the maintainer read the brief being replaced mean findings of *that* brief.
        answers.bind(out, _load(validated))
    final = _with_holds(out, validate.finalize(report, ev, result))
    final["answer_round"] = answer_round
    if ev.get("pr"):
        final["pr"] = ev["pr"]
    _dump(validated, final)
    text = render.brief(final, ev, fmt="text")
    with open(os.path.join(out, "brief.txt"), "w", encoding="utf-8") as fh:
        fh.write(text + "\n")
    with open(os.path.join(out, "brief.md"), "w", encoding="utf-8") as fh:
        fh.write(render.brief(final, ev, fmt="md") + "\n")
    _register_output(args, out)
    print(text)
    print(f"\nACCEPTED. Written: {_shown(out)}/report.validated.json, brief.txt, brief.md")
    return 0


def cmd_render(args) -> int:
    out = _out_dir(args)
    report = _load(args.report or os.path.join(out, "report.validated.json"))
    if not args.report:
        report = _with_holds(out, report)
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
    ap.add_argument("--out", help="output directory (default: .review/ in a review worktree, else <repo>/review/out)")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("start", help="create or refresh the worktree and branch for reviewing a pull request")
    p.add_argument("pr", type=int, help="pull request number")
    p.add_argument("--prefix", help=f"your branch prefix, e.g. initials; remembered as git config {worktree.PREFIX_KEY}")
    p.add_argument("--branch", help="branch name (default: <prefix>/review/pr<N>)")
    p.add_argument("--path", help="worktree path (default: ../<main checkout name>-<N>)")
    p.add_argument("--remote", default="origin", help="remote the PR lives on (default: origin)")
    p.add_argument("--gh-repo", metavar="OWNER/REPO", help="repository the PR lives in (default: the one `gh` infers)")
    p.add_argument("--pr-json", help="PR metadata from a file instead of `gh pr view N --json ...`")
    p.set_defaults(fn=cmd_start)

    p = sub.add_parser("status", help="list review worktrees and where each review stands")
    p.add_argument("--check-holds", action="store_true", help="also check each hold's `watch` condition with gh")
    p.set_defaults(fn=cmd_status)

    p = sub.add_parser("serve", help="serve the read-only review dashboard on localhost")
    p.add_argument("--port", type=int, default=8787, help="loopback port (default: 8787)")
    p.add_argument("--offline", action="store_true", help="use local review state without polling GitHub")
    p.set_defaults(fn=cmd_serve)

    p = sub.add_parser("collect", help="gather evidence about a change into evidence.json")
    p.add_argument("--base", help="base revision (default: where the PR head forked from its base branch, even once merged; "
                                  "else the merge base of head with origin/master)")
    p.add_argument("--head", help=f"head revision, or {WORKTREE} to include uncommitted and untracked changes "
                                  "(default: the PR head in a review worktree, else HEAD)")
    p.add_argument("--pr", help="pull request number; fetches its description and the CI results for its head commit with `gh api`")
    p.add_argument("--gh-repo", metavar="OWNER/REPO", help="repository the PR lives in (default: the one `gh` infers from this clone)")
    p.add_argument("--pr-json", help="PR metadata from a file instead: `gh api repos/OWNER/REPO/pulls/N`, or `gh pr view N --json number,title,body,labels,author,url`")
    p.add_argument("--checks-json", help="CI results from a file instead: `gh pr checks N --json name,state,bucket,workflow`, or any list of {name, conclusion}")
    p.add_argument("--lcov", action="append", help="LCOV file from a test run of head (repeatable)")
    p.add_argument("--attach", action="append", metavar="NAME=PATH",
                   help="attach a JSON file under /external/NAME (repeatable), e.g. benchmarks=benchmark_results/summary.json")
    p.set_defaults(fn=cmd_collect)

    p = sub.add_parser("attach", help="add JSON measurements under /external/NAME to the current evidence, "
                                      "keeping the fragments already written")
    p.add_argument("items", nargs="*", metavar="NAME=PATH", help="NAME is the path under /external/, e.g. "
                   "benchmarks or benchmarks/linalg")
    p.add_argument("--remove", action="append", metavar="NAME", help="take the attachment at /external/NAME out "
                   "again (repeatable)")
    p.set_defaults(fn=cmd_attach)

    p = sub.add_parser("task", help="print the instructions, rubric and evidence for one category")
    p.add_argument("category", help="category id, or `all` to list them")
    p.set_defaults(fn=cmd_task)

    p = sub.add_parser("findings", help="list every problem claim, to group them into findings before submitting")
    p.set_defaults(fn=cmd_findings)

    p = sub.add_parser("questions", help="list the reviewers' questions for the maintainer, with answer stubs")
    p.add_argument("--write", action="store_true", help=f"append stubs for open questions to <out>/{answers.ANSWERS_FILE}")
    p.set_defaults(fn=cmd_questions)

    p = sub.add_parser("rerun", help="send new maintainer answers to the categories they bear on, and set those "
                                     "fragments aside to be redone")
    p.set_defaults(fn=cmd_rerun)

    p = sub.add_parser("changes", help="the work list for findings the maintainer wants fixed ([[change]] in "
                                       "answers.toml): commit messages, and where to push")
    p.add_argument("--rebind", action="store_true", help="the maintainer's confirmation: bind [[change]] entries "
                   "whose finding changed in a re-run to the finding their number or id names now (holds: `holds --rebind`)")
    p.set_defaults(fn=cmd_changes)

    p = sub.add_parser("hold", help="put a finding (or `all`: the whole review) on hold until a condition holds")
    p.add_argument("finding", help="the finding's number in the brief, its id (F1), or `all`")
    p.add_argument("--until", required=True, help="what the hold waits for, in your words")
    p.add_argument("--watch", help=f"a condition an agent can check: {', '.join(answers.WATCH_KINDS)}")
    p.set_defaults(fn=cmd_hold)

    p = sub.add_parser("holds", help="list this review's holds")
    p.add_argument("--check", action="store_true", help="check each hold's `watch` condition with gh")
    p.add_argument("--rebind", action="store_true", help="the maintainer's confirmation: bind holds whose finding "
                   "changed in a re-run to the finding their number or id names now ([[change]]s: `changes --rebind`)")
    p.set_defaults(fn=cmd_holds)

    p = sub.add_parser("promote", help="add answers marked scope = \"project\" to AGENTS.md's Invariants section")
    p.set_defaults(fn=cmd_promote)

    p = sub.add_parser("submit", help="validate a report against the evidence and print the brief")
    p.add_argument("report", nargs="?", help="report JSON (default: assemble <out>/fragments/*.json)")
    p.add_argument("--evidence")
    p.add_argument("--no-stale-check", action="store_true", help="skip checking that the diff is unchanged since `collect`, and that "
                   "the evidence is for the PR head `start` last recorded")
    p.set_defaults(fn=cmd_submit)

    p = sub.add_parser("render", help="print the brief for an already validated report")
    p.add_argument("report", nargs="?")
    p.add_argument("--evidence")
    p.add_argument("--format", choices=("text", "md"), default="text")
    p.add_argument("--nits", action="store_true", help="also list findings that are only nits (text format)")
    p.add_argument("--verbose", action="store_true", help="show each reviewer's claims and all explanations (text format)")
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
