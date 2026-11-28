"""Maintainer answers to reviewer questions, and the project invariants every reviewer is given.

The loop: reviewers ask (`questions` in a fragment) when a finding depends on something only the
maintainer knows; the maintainer answers in `<out>/answers.toml`; `review.py rerun` sends the answers
to the categories they bear on and sets those fragments aside to be redone; `submit` checks that each
redone fragment says it considered them. Answers with `scope = "project"` are rules that hold beyond this
change, and `review.py promote` copies them into AGENTS.md's Invariants section, which every later
review is given.
"""
from __future__ import annotations

import datetime
import json
import os
import re
import tomllib

from . import config

ANSWERS_FILE = "answers.toml"
RERUN_FILE = "rerun.json"
BEFORE_FILE = "report.before.json"
INVARIANTS_HEADING = "## Invariants"
SCOPES = ("change", "project")
QUESTION_ID = re.compile(r"^q[0-9]+$")
QUESTIONS_MAX = 2
QUESTION_TEXT_MAX = 300

ANSWERS_HEADER = """\
# Your answers to the reviewers' questions. Add one [[answer]] per question (stubs: `review.py questions`),
# or with no `question` for feedback of your own; then run `review.py rerun`.
#
#   question   = "<category>.<qid>" being answered (omit for general feedback)
#   text       = the answer, as a fact reviewers can rely on
#   scope      = "change"  : true of this change only
#                "project" : a rule about Dagger in general; `review.py promote` adds it to AGENTS.md
#   categories = [...]     : optional, for general feedback: the categories it bears on (default: all)
#
# To have findings fixed rather than answered, add one [[change]] per finding, then run `review.py changes`:
#
#   finding  = 4 (the number the brief shows it under) or "F4" (its id)
#   solution = how you want it fixed (omit to have it fixed as the reviewers reported it)
#
# To park findings until something happens, add a [[hold]] (or run `review.py hold`):
#
#   finding = 1 or "F1" (omit to hold the whole review)
#   until   = the condition, in your words: what you are waiting for
#   watch   = optional, a condition an agent can check (`review.py holds --check`):
#             "comment:<login>"  a comment or review on the PR by <login> after `since`
#             "push"             the PR head moves past the one recorded with the hold
#             "pr:<N>:merged", "pr:<N>:closed", "issue:<N>:closed"
#   since   = optional, ISO date-time the hold began (default: when the review started)
"""


# ---------------------------------------------------------------- invariants

def invariants(repo: str) -> str | None:
    """The body of AGENTS.md's Invariants section, verbatim, or None if there is none."""
    path = os.path.join(repo, "AGENTS.md")
    if not os.path.isfile(path):
        return None
    with open(path, encoding="utf-8") as fh:
        text = fh.read()
    m = re.search(rf"^{re.escape(INVARIANTS_HEADING)}\s*$(.*?)(?=^## |\Z)", text, re.M | re.S)
    return m.group(1).strip() if m else None


def promote(repo: str, answers: list[dict], title: str | None) -> list[str]:
    """Append each project-scope answer to AGENTS.md's Invariants section, unless its text is already
    there. Returns the bullets added."""
    path = os.path.join(repo, "AGENTS.md")
    with open(path, encoding="utf-8") as fh:
        text = fh.read()
    m = re.search(rf"^{re.escape(INVARIANTS_HEADING)}\s*$(.*?)(?=^## |\Z)", text, re.M | re.S)
    if not m:
        raise ValueError(f"AGENTS.md has no `{INVARIANTS_HEADING}` section to add to")
    squash = lambda s: re.sub(r"\s+", " ", s).strip()
    have = squash(m.group(1))
    date = datetime.date.today().isoformat()
    added = []
    for a in answers:
        if a["scope"] != "project" or squash(a["text"]) in have:
            continue
        src = f"maintainer, {date}" + (f", answering a review of {title}" if title else "")
        added.append(f"- {a['text'].strip()} ({src})")
    if added:
        body = m.group(1).rstrip("\n")
        new = body + "\n" + "\n".join(added) + "\n\n"
        text = text[:m.start(1)] + new + text[m.end(1):]
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(text)
    return added


# ---------------------------------------------------------------- answers

def load_answers(out_dir: str) -> list[dict]:
    """answers.toml, normalized: every answer gets an `id` (A1, A2, ... unless given)."""
    path = os.path.join(out_dir, ANSWERS_FILE)
    if not os.path.isfile(path):
        return []
    with open(path, "rb") as fh:
        try:
            data = tomllib.load(fh)
        except tomllib.TOMLDecodeError as err:
            raise ValueError(f"{path} is not valid TOML: {err}") from None
    known = {c["id"] for c in config.categories()}
    out, ids = [], set()
    for n, a in enumerate(data.get("answer", []), 1):
        where = f"{ANSWERS_FILE} answer {n}"
        aid = a.get("id", f"A{n}")
        text = a.get("text")
        if not isinstance(text, str) or not text.strip():
            raise ValueError(f"{where}: needs `text`")
        if aid in ids:
            raise ValueError(f"{where}: duplicate id {aid!r}")
        ids.add(aid)
        scope = a.get("scope", "change")
        if scope not in SCOPES:
            raise ValueError(f"{where}: `scope` must be one of {', '.join(SCOPES)}")
        q = a.get("question")
        if q is not None and (not isinstance(q, str) or "." not in q or q.split(".", 1)[0] not in known):
            raise ValueError(f"{where}: `question` must be `<category>.<qid>`, e.g. semantics.q1")
        cats = a.get("categories")
        if cats is not None and (not isinstance(cats, list) or set(cats) - known):
            raise ValueError(f"{where}: `categories` must list known category ids")
        out.append({"id": aid, "question": q, "text": text.strip(), "scope": scope, "categories": cats})
    return out


def load_changes(out_dir: str) -> list[dict]:
    """The maintainer's requested changes in answers.toml: [{finding, solution}] (solution may be None)."""
    path = os.path.join(out_dir, ANSWERS_FILE)
    if not os.path.isfile(path):
        return []
    with open(path, "rb") as fh:
        data = tomllib.load(fh)
    out = []
    for n, c in enumerate(data.get("change", []), 1):
        f = c.get("finding")
        if isinstance(f, bool) or not isinstance(f, (int, str)) or (isinstance(f, str) and not f.strip()):
            raise ValueError(f"{ANSWERS_FILE} change {n}: `finding` must be the brief's number (4) or the id (\"F4\")")
        sol = c.get("solution")
        if sol is not None and not isinstance(sol, str):
            raise ValueError(f"{ANSWERS_FILE} change {n}: `solution` must be text")
        out.append({"finding": f, "solution": (sol or "").strip() or None})
    return out


WATCH_KINDS = ("comment:<login>", "push", "pr:<N>:merged", "pr:<N>:closed", "issue:<N>:closed")


def parse_watch(spec: str) -> tuple[str, ...]:
    """A `watch` spec as a tuple: ("comment", login), ("push",), ("pr", N, "merged"|"closed"), ("issue", N, "closed")."""
    parts = spec.strip().split(":")
    if parts[0] == "comment" and len(parts) == 2 and parts[1].strip().lstrip("@"):
        return ("comment", parts[1].strip().lstrip("@"))
    if parts == ["push"]:
        return ("push",)
    if len(parts) == 3 and parts[1].lstrip("#").isdigit():
        n = int(parts[1].lstrip("#"))
        if parts[0] == "pr" and parts[2] in ("merged", "closed"):
            return ("pr", n, parts[2])
        if parts[0] == "issue" and parts[2] == "closed":
            return ("issue", n, "closed")
    raise ValueError(f"`watch` {spec!r} is not one of: {', '.join(WATCH_KINDS)}")


def load_holds(out_dir: str) -> list[dict]:
    """The maintainer's holds in answers.toml: [{id, finding, until, watch, since, head}], ids H1, H2, ..."""
    path = os.path.join(out_dir, ANSWERS_FILE)
    if not os.path.isfile(path):
        return []
    with open(path, "rb") as fh:
        data = tomllib.load(fh)
    out = []
    for n, h in enumerate(data.get("hold", []), 1):
        where = f"{ANSWERS_FILE} hold {n}"
        f = h.get("finding")
        if f is not None and (isinstance(f, bool) or not isinstance(f, (int, str)) or (isinstance(f, str) and not f.strip())):
            raise ValueError(f"{where}: `finding` must be the brief's number (1) or the id (\"F1\"), or omitted")
        until = h.get("until")
        if not isinstance(until, str) or not until.strip():
            raise ValueError(f"{where}: needs `until`: what the hold is waiting for")
        watch = h.get("watch")
        if watch is not None:
            if not isinstance(watch, str):
                raise ValueError(f"{where}: `watch` must be text")
            parse_watch(watch)
        since = h.get("since")
        if since is not None and not isinstance(since, (str, datetime.datetime, datetime.date)):
            raise ValueError(f"{where}: `since` must be an ISO date or date-time")
        out.append({"id": h.get("id", f"H{n}"), "finding": f, "until": until.strip(), "watch": watch,
                    "since": since.isoformat() if isinstance(since, (datetime.date, datetime.datetime)) else since,
                    "head": h.get("head")})
    return out


def held_findings(holds: list[dict], numbers: dict[str, int]) -> dict[str, list[dict]]:
    """Finding id -> the holds on it (`numbers`: finding id -> the number the brief shows it under).
    Holds without a finding are under the key "*"."""
    by_num = {n: fid for fid, n in numbers.items()}
    out: dict[str, list[dict]] = {}
    for h in holds:
        f = h["finding"]
        key = "*" if f is None else by_num.get(f) if isinstance(f, int) else f
        if key is not None:
            out.setdefault(key, []).append(h)
    return out


def load_state(out_dir: str) -> dict:
    path = os.path.join(out_dir, RERUN_FILE)
    if not os.path.isfile(path):
        return {"rounds": 0, "applied": {}}
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def save_state(out_dir: str, state: dict) -> None:
    with open(os.path.join(out_dir, RERUN_FILE), "w", encoding="utf-8") as fh:
        json.dump(state, fh, indent=1, ensure_ascii=False)
        fh.write("\n")


def questions(categories: dict) -> list[dict]:
    """Every question in the fragments, as {ref, category, id, text, why, claims}, where `claims` are the
    refs (`<category>.<index>`) of the claims that depend on it."""
    out = []
    for cat in config.categories():
        entry = categories.get(cat["id"]) or {}
        claims = entry.get("claims") or []
        for q in entry.get("questions") or []:
            if not isinstance(q, dict):
                continue
            ref = f"{cat['id']}.{q.get('id')}"
            deps = [f"{cat['id']}.{k}" for k, c in enumerate(claims)
                    if isinstance(c, dict) and c.get("question") in (q.get("id"), ref)]
            for other in config.categories():         # claims elsewhere that name this question as `<cat>.<id>`
                if other["id"] == cat["id"]:
                    continue
                for k, c in enumerate((categories.get(other["id"]) or {}).get("claims") or []):
                    if isinstance(c, dict) and c.get("question") == ref:
                        deps.append(f"{other['id']}.{k}")
            out.append({"ref": ref, "category": cat["id"], "id": q.get("id"),
                        "text": q.get("text"), "why": q.get("why", ""), "claims": deps})
    return out


def applies_to(answer: dict, report: dict) -> list[str]:
    """The categories an answer bears on. An answer to a question goes to the category that asked it and
    to every category with a claim in the same finding as a claim that depends on the question: one
    defect is usually reported by several categories, and the answer settles it for all of them."""
    order = [c["id"] for c in config.categories()]
    if answer["question"] is None:
        return [c for c in order if c in (answer["categories"] or order)]
    cid = answer["question"].split(".", 1)[0]
    cats = {cid}
    q = next((q for q in questions(report.get("categories") or {}) if q["ref"] == answer["question"]), None)
    deps = set(q["claims"]) if q else set()
    for f in report.get("findings") or []:
        if deps & set(f.get("claims", [])):
            cats |= {ref.split(".", 1)[0] for ref in f["claims"]}
    return [c for c in order if c in cats]


def applied_answers(out_dir: str) -> list[dict]:
    """Answers that `rerun` has sent to reviewers, with the question text and the categories they apply to."""
    return list(load_state(out_dir)["applied"].values())


def for_category(out_dir: str, cat_id: str) -> list[dict]:
    return [a for a in applied_answers(out_dir) if cat_id in a["applies_to"]]
