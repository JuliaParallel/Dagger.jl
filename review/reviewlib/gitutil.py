"""Thin wrappers over the git CLI, plus unified-diff parsing."""
from __future__ import annotations

import hashlib
import os
import re
import subprocess
import tarfile
import tempfile
from dataclasses import dataclass, field

WORKTREE = "WORKTREE"


class GitError(RuntimeError):
    pass


def git(repo: str, *args: str, check: bool = True) -> str:
    proc = subprocess.run(
        ["git", "-c", "core.quotePath=false", *args],
        cwd=repo, capture_output=True, text=True, errors="replace",
    )
    if check and proc.returncode != 0:
        raise GitError(f"git {' '.join(args)}: {proc.stderr.strip()}")
    return proc.stdout


def repo_root(start: str | None = None) -> str:
    return git(start or os.getcwd(), "rev-parse", "--show-toplevel").strip()


def resolve(repo: str, ref: str) -> str:
    if ref == WORKTREE:
        return WORKTREE
    return git(repo, "rev-parse", "--verify", f"{ref}^{{commit}}").strip()


def show(repo: str, ref: str, path: str) -> str | None:
    """Contents of `path` at `ref`, or None if it does not exist there."""
    proc = subprocess.run(["git", "show", f"{ref}:{path}"], cwd=repo, capture_output=True, text=True, errors="replace")
    return proc.stdout if proc.returncode == 0 else None


def default_base(repo: str, head: str = "HEAD", prefer: str | None = None) -> str:
    """Merge base of `head` with the first of `prefer`, origin/master, master, origin/main, main."""
    head = "HEAD" if head == WORKTREE else head
    for cand in ([prefer] if prefer else []) + ["origin/master", "master", "origin/main", "main"]:
        out = git(repo, "merge-base", head, cand, check=False).strip()
        if out:
            return out
    raise GitError("could not find a base revision; pass --base explicitly")


def _is_ancestor(repo: str, a: str, b: str) -> bool:
    return subprocess.run(["git", "merge-base", "--is-ancestor", a, b], cwd=repo, capture_output=True).returncode == 0


def pr_base(repo: str, head: str, base_ref: str, merge_commit: str | None = None, base_oid: str | None = None) -> str:
    """The base of a pull request's own range: the merge base of `head` with `base_ref`, unless `head` is
    already in `base_ref`. That is the case once the PR was merged with a merge commit (as Dagger merges),
    and the merge base is then `head` itself, an empty diff. The PR's range then ends where it forked from
    the merge commit's first parent: the merge commit is `merge_commit` (from `gh`), or else the oldest
    commit on `base_ref`'s first-parent chain that descends from `head`. Failing both (a fast-forward
    merge), `base_oid`, the base branch's tip that `gh` recorded for the PR, is used."""
    head = git(repo, "rev-parse", "--verify", f"{head}^{{commit}}").strip()
    mb = git(repo, "merge-base", head, base_ref, check=False).strip()
    if mb and mb != head:
        return mb
    merge = merge_commit if merge_commit and _is_ancestor(repo, head, merge_commit) else None
    if merge is None:
        chain = git(repo, "rev-list", "--first-parent", "--ancestry-path", f"{head}..{base_ref}", check=False).split()
        merge = chain[-1] if chain else None
    if merge is not None:
        first = git(repo, "rev-parse", f"{merge}^1", check=False).strip()
        if first and not _is_ancestor(repo, head, first):
            return git(repo, "merge-base", head, first).strip()
    if base_oid and git(repo, "cat-file", "-t", base_oid, check=False).strip() == "commit" \
            and not _is_ancestor(repo, head, base_oid):
        return git(repo, "merge-base", head, base_oid).strip()
    if mb:
        return mb
    raise GitError(f"could not find where {head[:12]} forked from {base_ref}; pass --base explicitly")


def _range(base: str, head: str) -> list[str]:
    return [base] if head == WORKTREE else [base, head]


def untracked(repo: str) -> list[str]:
    out = git(repo, "ls-files", "--others", "--exclude-standard", "-z")
    return [p for p in out.split("\0") if p and not p.startswith(("review/out/", ".review/"))]


@dataclass
class FileChange:
    path: str
    status: str                      # A, M, D, R
    old_path: str | None = None
    added: int = 0
    removed: int = 0
    added_nonws: int = 0
    removed_nonws: int = 0
    binary: bool = False
    hunks: list[list[int]] = field(default_factory=list)      # [start, end] head side, inclusive
    added_lines: list[tuple[int, str]] = field(default_factory=list)    # (head line no, text)
    removed_lines: list[tuple[int, str]] = field(default_factory=list)  # (base line no, text)


def _numstat(repo: str, base: str, head: str, ignore_ws: bool) -> dict[str, tuple[int, int, bool]]:
    args = ["diff", "-M", "--numstat", "-z"] + (["-w"] if ignore_ws else []) + _range(base, head)
    toks = git(repo, *args).split("\0")
    out: dict[str, tuple[int, int, bool]] = {}
    i = 0
    while i < len(toks):
        tok = toks[i]
        if not tok:
            i += 1
            continue
        a, r, path = tok.split("\t", 2)
        if path == "":                       # rename: next two tokens are old, new
            path = toks[i + 2]
            i += 2
        binary = a == "-"
        out[path] = (0 if binary else int(a), 0 if binary else int(r), binary)
        i += 1
    return out


def _name_status(repo: str, base: str, head: str) -> list[tuple[str, str, str | None]]:
    toks = git(repo, "diff", "-M", "--name-status", "-z", *_range(base, head)).split("\0")
    out = []
    i = 0
    while i < len(toks):
        st = toks[i]
        if not st:
            i += 1
            continue
        if st[0] in "RC":
            out.append((toks[i + 2], "R" if st[0] == "R" else "A", toks[i + 1]))
            i += 3
        else:
            out.append((toks[i + 1], st[0], None))
            i += 2
    return out


_HUNK = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@")


def diff_text(repo: str, base: str, head: str) -> str:
    return git(repo, "diff", "-M", "-U0", "--no-color", "--no-ext-diff", *_range(base, head))


def changes(repo: str, base: str, head: str) -> tuple[list[FileChange], str]:
    """All file changes between base and head, and an id that changes when the diff does."""
    stat = _numstat(repo, base, head, ignore_ws=False)
    stat_w = _numstat(repo, base, head, ignore_ws=True)
    files: dict[str, FileChange] = {}
    for path, status, old in _name_status(repo, base, head):
        a, r, binary = stat.get(path, (0, 0, False))
        aw, rw, _ = stat_w.get(path, (0, 0, False))
        files[path] = FileChange(path, status, old, a, r, aw, rw, binary)

    text = diff_text(repo, base, head)
    cur: FileChange | None = None
    old_no = new_no = 0
    in_header = False
    old_p = ""
    for line in text.splitlines():
        if line.startswith("diff --git "):
            cur, in_header, old_p = None, True, ""
            continue
        if in_header:
            if line.startswith("--- "):
                old_p = line[4:].rstrip("\t")
                continue
            if line.startswith("+++ "):
                p = line[4:].rstrip("\t")
                if p.startswith("b/"):
                    cur = files.get(p[2:])
                elif old_p.startswith("a/"):
                    cur = files.get(old_p[2:])
                continue
            if not line.startswith("@@"):
                continue
            in_header = False
        if cur is None:
            continue
        m = _HUNK.match(line)
        if m:
            old_no = int(m.group(1))
            new_no = int(m.group(3))
            n_new = int(m.group(4)) if m.group(4) is not None else 1
            if n_new > 0:
                cur.hunks.append([new_no, new_no + n_new - 1])
        elif line.startswith("+"):
            cur.added_lines.append((new_no, line[1:]))
            new_no += 1
        elif line.startswith("-"):
            cur.removed_lines.append((old_no, line[1:]))
            old_no += 1

    digest = hashlib.sha256(text.encode("utf-8", "replace"))
    if head == WORKTREE:
        for path in sorted(untracked(repo)):
            full = os.path.join(repo, path)
            if not os.path.isfile(full) or os.path.islink(full):
                continue
            try:
                with open(full, encoding="utf-8") as fh:
                    lines = fh.read().splitlines()
                binary = False
            except (UnicodeDecodeError, OSError):
                lines, binary = [], True
            fc = FileChange(path, "A", None, len(lines), 0, len(lines), 0, binary)
            if lines:
                fc.hunks.append([1, len(lines)])
                fc.added_lines = list(enumerate(lines, 1))
            files[path] = fc
            digest.update(path.encode())
            digest.update("\n".join(lines).encode("utf-8", "replace"))
    return sorted(files.values(), key=lambda f: f.path), digest.hexdigest()[:16]


def commits(repo: str, base: str, head: str) -> list[dict]:
    """Commits in base..head with subject and (truncated) body: the author's stated reasons."""
    if head == WORKTREE:
        head = "HEAD"
    out = git(repo, "log", "--no-merges", "--format=%h%x1f%an%x1f%s%x1f%b%x1e", f"{base}..{head}", check=False)
    res = []
    for rec in out.split("\x1e"):
        parts = rec.strip("\n").split("\x1f")
        if len(parts) == 4:
            body = parts[3].strip()
            res.append({"sha": parts[0], "author": parts[1], "subject": parts[2], "body": body[:3000],
                        **({"body_truncated": True} if len(body) > 3000 else {})})
    return res


class Tree:
    """Read-only view of the repository contents at a revision."""

    def __init__(self, repo: str, ref: str, tops: tuple[str, ...]):
        self.repo, self.ref = repo, ref
        self._tmp: tempfile.TemporaryDirectory | None = None
        if ref == WORKTREE:
            self.root = repo
        else:
            self._tmp = tempfile.TemporaryDirectory(prefix="dagger-review-")
            self.root = self._tmp.name
            present = [t for t in tops if git(repo, "ls-tree", "--name-only", ref, "--", t, check=False).strip()]
            if present:
                proc = subprocess.run(["git", "archive", "--format=tar", ref, "--", *present],
                                      cwd=repo, capture_output=True)
                if proc.returncode != 0:
                    raise GitError(proc.stderr.decode(errors="replace"))
                tar_path = os.path.join(self.root, ".tree.tar")
                with open(tar_path, "wb") as fh:
                    fh.write(proc.stdout)
                with tarfile.open(tar_path) as tf:
                    try:
                        tf.extractall(self.root, filter="data")
                    except TypeError:            # Python 3.11.0-3.11.3: no extraction filters
                        tf.extractall(self.root)
                os.remove(tar_path)

    def read(self, path: str) -> str | None:
        full = os.path.join(self.root, path)
        if not os.path.isfile(full):
            return None
        try:
            with open(full, encoding="utf-8", errors="replace") as fh:
                return fh.read()
        except OSError:
            return None

    def files(self, top: str, suffix: str = "") -> list[str]:
        out = []
        base = os.path.join(self.root, top)
        if os.path.isfile(base):
            return [top] if top.endswith(suffix) else []
        for dirpath, dirnames, filenames in os.walk(base):
            dirnames[:] = [d for d in dirnames if d not in (".git", "out", "node_modules")]
            for fn in filenames:
                if fn.endswith(suffix):
                    out.append(os.path.relpath(os.path.join(dirpath, fn), self.root))
        return sorted(out)

    def close(self) -> None:
        if self._tmp is not None:
            self._tmp.cleanup()
            self._tmp = None
