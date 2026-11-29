"""One worktree and one branch per reviewed pull request.

Reviews run for days: the maintainer answers questions, the author pushes, a fixer adds commits. Keeping
each PR in its own worktree (`../Dagger-<N>`) on its own branch (`<prefix>/review/pr<N>`) lets several
reviews run side by side without sharing an output directory or a checkout. The review state lives in the
worktree's `.review/` directory, which git ignores, and `.review/pr.json` records which PR it is, so later
commands run from the worktree need no arguments to find the PR, its head, or the output directory.

The branch prefix belongs to the person running the review (jpsamaroo uses `jps`), so it is remembered in
the repository's git config (`dagger-review.prefix`), not in this code.
"""
from __future__ import annotations

import datetime
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

from . import answers as answers_mod
from .gitutil import GitError, git

STATE_DIR = ".review"
FALLBACK_OUT = os.path.join("review", "out")
PR_FILE = "pr.json"
PREFIX_KEY = "dagger-review.prefix"


def common_dir(repo: str) -> str:
    return git(repo, "rev-parse", "--path-format=absolute", "--git-common-dir").strip()


def main_worktree(repo: str) -> str:
    """The repository's main checkout: the first entry of `git worktree list`. Review worktrees come and
    go; the main checkout is where the maintainer's AGENTS.md (and its Invariants) lives."""
    for w in worktrees(repo):
        return w["path"]
    return repo


def worktrees(repo: str) -> list[dict]:
    """`git worktree list --porcelain`, as [{path, head, branch}] (branch without refs/heads/, or None)."""
    out, cur = [], {}
    for line in git(repo, "worktree", "list", "--porcelain").splitlines():
        if not line:
            if cur:
                out.append(cur)
            cur = {}
            continue
        key, _, val = line.partition(" ")
        if key == "worktree":
            cur = {"path": val, "head": None, "branch": None}
        elif key == "HEAD":
            cur["head"] = val
        elif key == "branch":
            cur["branch"] = val.removeprefix("refs/heads/")
    if cur:
        out.append(cur)
    return out


def default_path(repo: str, number: int) -> str:
    main = main_worktree(repo)
    return os.path.join(os.path.dirname(main), f"{os.path.basename(main)}-{number}")


def default_branch(prefix: str, number: int) -> str:
    return f"{prefix}/review/pr{number}"


def branch_prefix(repo: str, given: str | None) -> str:
    """The reviewer's branch prefix: `given` (and remember it), else the remembered one."""
    if given:
        git(repo, "config", PREFIX_KEY, given)
        return given
    have = git(repo, "config", "--get", PREFIX_KEY, check=False).strip()
    if not have:
        raise ValueError(f"no branch prefix: pass --prefix <yours> once (e.g. your initials; it is saved as "
                         f"git config {PREFIX_KEY}), or name the branch with --branch")
    return have


def state_dir(worktree: str) -> str:
    return os.path.join(worktree, STATE_DIR)


def load_pr(repo: str) -> dict | None:
    """`.review/pr.json` of the worktree `repo`, or None if `repo` is not a review worktree."""
    path = os.path.join(state_dir(repo), PR_FILE)
    if not os.path.isfile(path):
        return None
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def _ignore_state_dir(repo: str) -> None:
    """Keep `.review/` out of `git status` and `git add -A` in every worktree of this repository."""
    path = os.path.join(common_dir(repo), "info", "exclude")
    line = f"/{STATE_DIR}/"
    have = []
    if os.path.isfile(path):
        with open(path, encoding="utf-8") as fh:
            have = fh.read().splitlines()
    if line not in have:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(("" if not have or have[-1] == "" else "\n") + line + "\n")


def _has_commit(repo: str, sha: str) -> bool:
    return subprocess.run(["git", "cat-file", "-e", f"{sha}^{{commit}}"], cwd=repo, capture_output=True).returncode == 0


def pr_info(repo: str, number: int, gh_repo: str | None = None, pr_json: str | None = None) -> dict:
    """The PR as `gh pr view --json` gives it (or as read from `pr_json`)."""
    if pr_json:
        with open(pr_json, encoding="utf-8") as fh:
            raw = json.load(fh)
    else:
        cmd = ["gh", "pr", "view", str(number), "--json",
               "number,title,state,url,headRefOid,headRefName,baseRefName,author,headRepository,"
               "headRepositoryOwner,isCrossRepository,maintainerCanModify,mergeCommit,baseRefOid"]
        if gh_repo:
            cmd += ["-R", gh_repo]
        proc = subprocess.run(cmd, cwd=repo, capture_output=True, text=True)
        if proc.returncode != 0:
            raise ValueError(f"`{' '.join(cmd)}` failed: {proc.stderr.strip()}")
        raw = json.loads(proc.stdout)
    for key in ("headRefOid", "baseRefName", "state"):
        if not raw.get(key):
            raise ValueError(f"PR {number}: no `{key}` in its metadata")
    return raw


def start(repo: str, number: int, *, prefix: str | None = None, branch: str | None = None,
          path: str | None = None, remote: str = "origin", gh_repo: str | None = None,
          pr_json: str | None = None) -> tuple[dict, list[str]]:
    """Create (or refresh) the review worktree for PR `number`. Returns (pr record, notes for the user).

    An open PR's branch starts at the PR head. A merged or closed PR's branch starts at the tip of its base
    branch instead: work there is a follow-up to land on top of what was merged. Either way the review
    itself reads the PR's head commit, recorded in pr.json, not whatever the branch has become.

    An existing branch is never moved: it may hold fixes or the maintainer's experiments."""
    notes: list[str] = []
    # A review of this PR that already exists, perhaps on a branch or path given the first time: starting
    # again (after a push, as `changes` and REVIEW.md say to) refreshes it rather than starting another.
    prior = next(((w, rec) for w in worktrees(repo) if w["branch"] and (rec := load_pr(w["path"]))
                  and rec.get("number") == number), None)
    if prior and not branch and not path:
        branch = prior[0]["branch"]
    if prior and gh_repo is None:
        gh_repo = prior[1].get("gh_repo")
    info = pr_info(repo, number, gh_repo, pr_json)
    head = info["headRefOid"]
    if not _has_commit(repo, head):
        git(repo, "fetch", "-q", remote, f"refs/pull/{number}/head")
        if not _has_commit(repo, head):
            raise GitError(f"fetched refs/pull/{number}/head from {remote}, but {head[:12]} is not in it")
    base_ref = f"{remote}/{info['baseRefName']}"
    git(repo, "fetch", "-q", remote, info["baseRefName"], check=False)
    follow_up = info["state"].upper() != "OPEN"

    branch = branch or default_branch(branch_prefix(repo, prefix), number)
    exists = bool(git(repo, "rev-parse", "--verify", "-q", f"refs/heads/{branch}", check=False).strip())
    trees = worktrees(repo)
    current = next((w for w in trees if w["branch"] == branch), None)
    if current:
        path = current["path"]
    else:
        path = os.path.abspath(path or default_path(repo, number))
        if os.path.exists(path):
            raise ValueError(f"{path} exists but is not a worktree on {branch}; pass --path or --branch")
        if exists:
            git(repo, "worktree", "add", "-q", path, branch)
        else:
            start_at = base_ref if follow_up else head
            git(repo, "worktree", "add", "-q", "--no-track", "-b", branch, path, start_at)
            notes.append(f"created branch {branch} at {'the tip of ' + base_ref if follow_up else 'the PR head'} "
                         f"({git(repo, 'rev-parse', '--short', start_at).strip()})")
        notes.append(f"created worktree {path}")
    if exists or current:
        tip = git(path, "rev-parse", "HEAD").strip()
        on_branch = subprocess.run(["git", "merge-base", "--is-ancestor", head, tip], cwd=path).returncode == 0
        if not follow_up and not on_branch:
            notes.append(f"the PR head {head[:12]} is not on {branch}; the review reads the PR head regardless, "
                         f"but merge it into the branch yourself if you want it checked out")
    if follow_up:
        notes.append(f"PR #{number} is {info['state'].lower()}: work on {branch} is a follow-up on top of "
                     f"{base_ref}; the review still reads the PR's own head {head[:12]}")

    _ignore_state_dir(repo)
    sdir = state_dir(path)
    os.makedirs(sdir, exist_ok=True)
    old = load_pr(path) or {}
    now = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")
    heads = list(old.get("previous_heads", []))
    # Every head the review has seen, and when `start` first saw it, so a `watch = "push"` hold that records
    # no head can be checked against the head at the time it was placed.
    history = list(old.get("head_history") or [])
    if not history and old.get("head"):
        known = heads + [old["head"]]
        history = [{"head": h, "seen": old.get("started") if k == 0 else None} for k, h in enumerate(known)]
    if not history or history[-1]["head"] != head:
        history.append({"head": head, "seen": now})
    if old.get("head") and old["head"] != head:
        heads.append(old["head"])
        notes.append(f"the PR head moved since the last start ({old['head'][:12]} → {head[:12]}): run collect "
                     f"again; earlier fragments will be set aside for re-checking")
    record = {
        "number": number, "title": info.get("title"), "url": info.get("url"),
        "author": (info.get("author") or {}).get("login"), "state": info["state"],
        "head": head, "previous_heads": heads, "head_history": history, "base_ref": base_ref, "gh_repo": gh_repo,
        # For a merged PR, where its own range starts (`collect` diffs from there, not from the base tip).
        "merge_commit": (info.get("mergeCommit") or {}).get("oid"), "base_oid": info.get("baseRefOid"),
        "branch": branch, "worktree": path,
        # Where the PR's commits live, for pushing requested changes back to the author's branch.
        "head_ref": info.get("headRefName"),
        "head_repo": (info.get("headRepository") or {}).get("nameWithOwner")
                     or ((info.get("headRepositoryOwner") or {}).get("login", "") + "/"
                         + (info.get("headRepository") or {}).get("name", "")).strip("/") or None,
        # GitHub reports maintainerCanModify false for every same-repository PR, where pushing works anyway.
        "cross_repository": info.get("isCrossRepository"),
        "maintainer_can_modify": info.get("maintainerCanModify"),
        "started": old.get("started", now), "updated": now,
    }
    with open(os.path.join(sdir, PR_FILE), "w", encoding="utf-8") as fh:
        json.dump(record, fh, indent=1, ensure_ascii=False)
        fh.write("\n")
    return record, notes


def register_output(repo: str, out: str) -> None:
    """Remember a custom --out alongside the repository's shared Git metadata."""
    root, folder = Path(repo).resolve(), Path(out).resolve()
    if folder in (root / STATE_DIR, root / FALLBACK_OUT):
        return
    record = json.dumps({"worktree": str(root), "output": str(folder)}, ensure_ascii=False)
    registry = Path(common_dir(repo)) / "dagger-review-outputs"
    registry.mkdir(exist_ok=True)
    key = hashlib.sha256(record.encode()).hexdigest()
    target = registry / (key + ".json")
    if not target.is_file():
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=registry, delete=False) as fh:
            tmp = Path(fh.name)
            try:
                fh.write(record + "\n")
                fh.close()
                tmp.replace(target)
            finally:
                tmp.unlink(missing_ok=True)


def registered_outputs(repo: str) -> dict[Path, list[Path]]:
    registry = Path(common_dir(repo)) / "dagger-review-outputs"
    outputs: dict[Path, list[Path]] = {}
    for path in sorted(registry.glob("*.json")):
        try:
            record = json.loads(path.read_text(encoding="utf-8"))
            root, folder = Path(record["worktree"]), Path(record["output"])
        except (OSError, ValueError, KeyError, TypeError):
            continue
        if root.is_absolute() and folder.is_absolute():
            outputs.setdefault(root, []).append(folder)
    return outputs


def load_report(out: str | Path) -> dict | None:
    try:
        with open(os.path.join(out, "report.validated.json"), encoding="utf-8") as fh:
            return json.load(fh)
    except FileNotFoundError:
        return None


def status_row(w: dict, pr: dict, rep: dict | None, sdir: str | Path) -> dict:
    """The local review stage and maintainer questions for one output directory."""
    row = {"number": pr.get("number"), "title": pr.get("title") or "", "path": w["path"], "branch": w["branch"],
           "state": pr.get("state", "?"), "stage": "started", "verdicts": None, "open_questions": None,
           "unapplied_answers": None}
    if os.path.isfile(os.path.join(sdir, "evidence.json")):
        row["stage"] = "collected"
    frag_dir = os.path.join(sdir, "fragments")
    if os.path.isdir(frag_dir) and any(f.endswith(".json") and not f.startswith("_") for f in os.listdir(frag_dir)):
        row["stage"] = "reviewing"
    if rep is not None:
        row["stage"] = "briefed"
        counts: dict[str, int] = {}
        for entry in (rep.get("categories") or {}).values():
            counts[entry.get("verdict", "?")] = counts.get(entry.get("verdict", "?"), 0) + 1
        row["verdicts"] = counts
    # Questions and answers as they stand now, not as the brief recorded them: the maintainer answers
    # after reading the brief, and `status` is how they see that `rerun` is still to do.
    try:
        given = answers_mod.load_answers(sdir, record=False)
        new, withdrawn = answers_mod.pending(sdir, given)
    except ValueError as err:
        row["answers_error"] = str(err)
        given, new, withdrawn = [], [], []
    if rep is not None:
        answered = {a["question"] for a in given if a["question"]}
        row["open_questions"] = sum(1 for q in rep.get("questions") or []
                                    if not q.get("answered") and q.get("ref") not in answered)
    row["unapplied_answers"] = len(new) + len(withdrawn)
    return row


def status(repo: str) -> list[dict]:
    """Every review worktree of this repository, with where its review stands."""
    out = []
    for w in worktrees(repo):
        pr = load_pr(w["path"])
        if pr:
            sdir = state_dir(w["path"])
            out.append(status_row(w, pr, load_report(sdir), sdir))
    return sorted(out, key=lambda r: r["number"])
