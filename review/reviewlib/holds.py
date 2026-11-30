"""Checking whether what a hold waits for has happened.

A hold's `until` is the maintainer's own words and only a person (or an agent reading the PR) can judge
it. Its optional `watch` is a condition this module can check with `gh`, so an agent looking in
periodically can say "the thing you were waiting for has happened" without re-reading the whole PR.
Checking never releases a hold: the maintainer decides what happens next.
"""
from __future__ import annotations

import datetime
import json
import subprocess

from .answers import parse_watch


def _gh(repo: str, path: str, gh_repo: str | None, jq: str | None = None):
    path = path.replace("{owner}/{repo}", gh_repo) if gh_repo else path
    cmd = ["gh", "api", path] + (["--paginate", "--jq", jq] if jq else [])
    proc = subprocess.run(cmd, cwd=repo, capture_output=True, text=True, timeout=120)
    if proc.returncode != 0:
        raise RuntimeError((proc.stderr.strip() or proc.stdout.strip())[:300])
    if jq:
        return [json.loads(line) for line in proc.stdout.splitlines() if line.strip()]
    return json.loads(proc.stdout)


def _when(text: str | None) -> datetime.datetime | None:
    """An ISO date or date-time as an aware UTC time: a date is its midnight UTC, a time without an offset is
    UTC (as GitHub's are). Timestamps are compared as times, not strings: `2026-11-28T10:00:00-05:00` is
    after `2026-11-28T12:00:00Z`."""
    if not text:
        return None
    try:
        t = datetime.datetime.fromisoformat(str(text).strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return (t if t.tzinfo else t.replace(tzinfo=datetime.timezone.utc)).astimezone(datetime.timezone.utc)


def _head_at(pr: dict, when: datetime.datetime | None) -> tuple[str | None, str]:
    """The PR head when a hold without a recorded `head` was placed: the last head `start` had seen by
    `when` (its `since`, or the review's start). pr.json's current head will not do, since `start` moves it
    to every new push, after which a push could never be seen."""
    hist = pr.get("head_history") or []
    seen = [h for h in hist if h.get("seen") and (when is None or (_when(h["seen"]) or when) <= when)]
    if seen:
        return seen[-1]["head"], ", the head when the hold began"
    first = hist[0]["head"] if hist else (pr.get("previous_heads") or [pr.get("head")])[0]
    return first, ", the head when the review started"


def check(hold: dict, pr: dict, repo: str, since_default: str | None) -> tuple[str, str]:
    """(state, detail) for one hold: state is "met", "waiting", "manual" (no `watch`), or "error"."""
    if not hold.get("watch"):
        return "manual", f"no `watch`; check by hand: {hold['until']}"
    try:
        w = parse_watch(hold["watch"])
    except ValueError as err:
        return "error", str(err)
    since = hold.get("since") or since_default or ""
    after = _when(since)
    if since and after is None:
        return "error", f"`since` {since!r} is not an ISO date or date-time"
    gh_repo, n = pr.get("gh_repo"), pr.get("number")
    try:
        if w[0] == "comment":
            login = w[1].lower()
            seen = []
            for path, jq in ((f"repos/{{owner}}/{{repo}}/issues/{n}/comments", ".[] | {user: .user.login, at: .created_at, url: .html_url}"),
                             (f"repos/{{owner}}/{{repo}}/pulls/{n}/reviews", ".[] | {user: .user.login, at: .submitted_at, url: .html_url}"),
                             (f"repos/{{owner}}/{{repo}}/pulls/{n}/comments", ".[] | {user: .user.login, at: .created_at, url: .html_url}")):
                seen += [c for c in _gh(repo, path, gh_repo, jq)
                         if (c.get("user") or "").lower() == login and _when(c.get("at")) is not None
                         and (after is None or _when(c["at"]) > after)]
            if seen:
                last = max(seen, key=lambda c: _when(c["at"]))
                return "met", f"@{w[1]} wrote {len(seen)} comment(s)/review(s) since {since[:10] or 'the start'}; latest {last['at']}: {last['url']}"
            return "waiting", f"nothing from @{w[1]} since {since[:10] or 'the start'}"
        if w[0] == "push":
            head = _gh(repo, f"repos/{{owner}}/{{repo}}/pulls/{n}", gh_repo)["head"]["sha"]
            ref, how = (hold["head"], "") if hold.get("head") else _head_at(pr, after)
            if not ref:
                return "error", "the hold records no head, and pr.json none to compare with"
            return ("met", f"PR head is now {head[:12]} (was {ref[:12]}{how})") if head != ref else \
                ("waiting", f"PR head still {head[:12]}{how}")
        if w[0] == "pr":
            other = _gh(repo, f"repos/{{owner}}/{{repo}}/pulls/{w[1]}", gh_repo)
            if w[2] == "merged":
                return ("met", f"#{w[1]} merged {other['merged_at']}") if other.get("merged_at") else \
                    ("waiting", f"#{w[1]} is {other['state']}, not merged")
            return ("met", f"#{w[1]} closed {other['closed_at']}") if other["state"] == "closed" else \
                ("waiting", f"#{w[1]} is still open")
        if w[0] == "issue":
            other = _gh(repo, f"repos/{{owner}}/{{repo}}/issues/{w[1]}", gh_repo)
            return ("met", f"#{w[1]} closed {other['closed_at']}") if other["state"] == "closed" else \
                ("waiting", f"#{w[1]} is still open")
    except (RuntimeError, KeyError, subprocess.TimeoutExpired) as err:
        return "error", f"could not check {hold['watch']}: {err}"
    return "error", f"unhandled watch {hold['watch']!r}"
