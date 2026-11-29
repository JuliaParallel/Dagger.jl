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
import hashlib
import json
import os
import re
import tomllib

from . import config

ANSWERS_FILE = "answers.toml"
RERUN_FILE = "rerun.json"
ANSWER_IDS_FILE = "answer_ids.json"
BEFORE_FILE = "report.before.json"
INVARIANTS_HEADING = "## Invariants"
SCOPES = ("change", "project")
QUESTION_ID = re.compile(r"^q[0-9]+$")
QUESTIONS_MAX = 2
QUESTION_TEXT_MAX = 300

ANSWERS_HEADER = """\
# Your answers to the reviewers' questions. Add one [[answer]] per question (stubs: `review.py questions`),
# or with no `question` for feedback of your own; then run `review.py rerun`. A stub whose `text` is still
# empty is not an answer yet: the tool skips it and keeps its question open.
#
#   question   = "<category>.<qid>" being answered (omit for general feedback)
#   text       = the answer, as a fact reviewers can rely on
#   scope      = "change"  : true of this change only
#                "project" : a rule about Dagger in general; `review.py promote` adds it to AGENTS.md
#   categories = [...]     : optional, for general feedback: the categories it bears on (default: all)
#   id         = optional, a name of your own for the answer ("A7"); otherwise the tool assigns one
#
# An answer is identified by what it says, not by where it is in this file: the id the tool assigns
# (A1, A2, ...) is recorded with the answer's content in answer_ids.json. So you may add an answer
# anywhere in the file, and it never takes another answer's id; if you edit an answer that `rerun`
# already sent (its text, question or categories), `rerun` sends it again under the same id; and if
# you delete one, `rerun` withdraws it from the reviewers it went to.
#
# To have findings fixed rather than answered, add one [[change]] per finding, then run `review.py changes`:
#
#   finding  = 4 (the number the brief shows it under) or "F4" (its id)
#   solution = how you want it fixed (omit to have it fixed as the reviewers reported it)
#
# The tool remembers which finding a number or id meant in the brief you were reading (bindings.json), so
# a re-run that renumbers the findings does not retarget a [[change]] or [[hold]]; if the finding itself
# was withdrawn or revised, `changes` refuses to act until you edit `finding` to the one you mean now.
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
        # One bullet, one line: AGENTS.md's Invariants are one `- ` bullet each, and a blank line or a
        # `## ` line copied from a multi-line answer would end the section that reviewers are given.
        one = re.sub(r"^[-*]\s+", "", squash(a["text"]))
        added.append(f"- {one} ({src})")
    if added:
        body = m.group(1).rstrip("\n")
        new = body + "\n" + "\n".join(added) + "\n\n"
        text = text[:m.start(1)] + new + text[m.end(1):]
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(text)
    return added


# ---------------------------------------------------------------- answers

def answer_digest(a: dict) -> str:
    """What identifies an answer's content: its question, its text (whitespace aside) and its categories."""
    cats = a.get("categories")
    key = [a.get("question"), re.sub(r"\s+", " ", a.get("text") or "").strip(),
           None if cats is None else sorted(cats)]
    return hashlib.sha256(json.dumps(key, ensure_ascii=False).encode()).hexdigest()[:16]


def _id_number(aid: str) -> int:
    m = re.fullmatch(r"A([0-9]+)", aid)
    return int(m.group(1)) if m else 0


def _assign_ids(out_dir: str, entries: list[dict], record: bool = True) -> None:
    """Give every entry without an explicit `id` a stable one, recorded in answer_ids.json with its content.
    An entry keeps the id recorded for the same content; an edited answer to a question keeps the id of
    the one answer to that question whose content is gone; anything else gets a new id, never one that
    was ever assigned before. Answers that `rerun` already sent count as recorded, so a review begun
    before answer_ids.json existed keeps its ids."""
    path = os.path.join(out_dir, ANSWER_IDS_FILE)
    known: dict[str, dict] = {}
    if os.path.isfile(path):
        with open(path, encoding="utf-8") as fh:
            known = {r["id"]: r for r in json.load(fh)}
    before = json.dumps(known, sort_keys=True)
    for aid, a in load_state(out_dir)["applied"].items():
        known.setdefault(aid, {"id": aid, "digest": a.get("digest") or answer_digest(a), "question": a.get("question")})
    used = {e["id"] for e in entries if e["id"] is not None}
    present = {e["digest"] for e in entries}
    for e in entries:
        if e["id"] is not None:
            continue
        same = next((r["id"] for r in known.values() if r["digest"] == e["digest"] and r["id"] not in used), None)
        if same is None and e["question"] is not None:
            edits = [r["id"] for r in known.values() if r.get("question") == e["question"]
                     and r["digest"] not in present and r["id"] not in used]
            same = edits[0] if len(edits) == 1 else None
        if same is None:
            n = max([_id_number(i) for i in list(known) + list(used)] + [0]) + 1
            same = f"A{n}"
        e["id"] = same
        used.add(same)
        known[same] = {"id": same, "digest": e["digest"], "question": e["question"]}
    if record and json.dumps(known, sort_keys=True) != before:
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(sorted(known.values(), key=lambda r: (_id_number(r["id"]), r["id"])), fh, indent=1,
                      ensure_ascii=False)
            fh.write("\n")


def load_answers(out_dir: str, record: bool = True) -> list[dict]:
    """answers.toml, normalized: every answer gets an `id` (its own, or a stable one the tool assigns: see
    ANSWERS_HEADER) and a `digest` of its content. `record=False` reads without recording newly assigned
    ids, for a command that only reports (`status`)."""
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
        text = a.get("text")
        if not isinstance(text, str):
            raise ValueError(f"{where}: needs `text`")
        if not text.strip():
            continue           # a stub from `questions --write` not yet filled in: no answer yet
        aid = a.get("id")
        if aid is not None and (not isinstance(aid, str) or not aid.strip()):
            raise ValueError(f"{where}: `id` must be text")
        if aid in ids:
            raise ValueError(f"{where}: duplicate id {aid!r}")
        if aid is not None:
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
        entry = {"id": aid, "question": q, "text": text.strip(), "scope": scope, "categories": cats}
        entry["digest"] = answer_digest(entry)
        out.append(entry)
    _assign_ids(out_dir, out, record)
    return out


def unfilled(out_dir: str) -> list[str | None]:
    """The `question` of each [[answer]] whose `text` is still empty (a stub `questions --write` added)."""
    path = os.path.join(out_dir, ANSWERS_FILE)
    if not os.path.isfile(path):
        return []
    with open(path, "rb") as fh:
        try:
            data = tomllib.load(fh)
        except tomllib.TOMLDecodeError as err:
            raise ValueError(f"{path} is not valid TOML: {err}") from None
    return [a.get("question") for a in data.get("answer", [])
            if isinstance(a.get("text"), str) and not a["text"].strip()]


def pending(out_dir: str, given: list[dict] | None = None, record: bool = True) -> tuple[list[dict], list[str]]:
    """What `rerun` has yet to send: (answers that are new or were edited since they were sent, ids of sent
    answers that are no longer in answers.toml)."""
    applied = load_state(out_dir)["applied"]
    given = load_answers(out_dir, record) if given is None else given
    new = [a for a in given if a["id"] not in applied
           or (applied[a["id"]].get("digest") or answer_digest(applied[a["id"]])) != a["digest"]]
    present = {a["id"] for a in given}
    return new, [aid for aid in applied if aid not in present]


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
    Holds without a finding are under the key "*". A hold that `bind` resolved carries `finding_id`
    (None when its finding is gone), which is used instead of its number."""
    by_num = {n: fid for fid, n in numbers.items()}
    out: dict[str, list[dict]] = {}
    for h in holds:
        f = h["finding"]
        if f is None:
            key = "*"
        elif "finding_id" in h:
            key = h["finding_id"]
        else:
            key = by_num.get(f) if isinstance(f, int) else f
        if key is not None:
            out.setdefault(key, []).append(h)
    return out


# ---------------------------------------------------------------- bindings
#
# A [[change]] or [[hold]] names a finding by the number the brief shows it under, or by its id. Neither
# survives a rerun: numbers are positions in the sorted findings, and ids are rewritten whenever findings
# are consolidated again. So the first time an entry is used, the finding it names is recorded in
# bindings.json (its title and member claims); from then on the entry means *that* finding, wherever it
# now sits, and if no finding in the brief matches it any more, nothing acts on the entry until the
# maintainer re-points it. An entry is first used by `hold` (when it is recorded), by `changes`, `holds`
# or `status`, or at the latest by `submit`, which binds every entry still unbound to the brief it is
# about to replace: the one the maintainer was reading when they wrote it.

BINDINGS_FILE = "bindings.json"


def finding_numbers(final: dict) -> dict[str, int]:
    """Finding id -> the number the brief shows it under: blockers and should-fix first, then nits."""
    fs = final.get("findings") or []
    return {f["id"]: n for n, f in enumerate([f for f in fs if f["severity"] != "nit"]
                                             + [f for f in fs if f["severity"] == "nit"], 1)}


def _members(f: dict) -> list[str]:
    return sorted(f"{c['category']}: {c['text']}" for c in f.get("claims") or [])


def _snapshot(f: dict, number: int) -> dict:
    now = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")
    return {"id": f["id"], "number": number, "title": f["title"], "claims": _members(f), "bound_at": now}


def _keys(entries: list[dict], kind: str) -> list[str | None]:
    """A stable key per entry: its kind, the reference as written, and which of the entries with that
    same reference it is. Editing an entry's `solution` or `until` keeps its binding; changing the
    reference (re-pointing it) starts a new one."""
    seen: dict[str, int] = {}
    out: list[str | None] = []
    for e in entries:
        if e["finding"] is None:
            out.append(None)
            continue
        ref = json.dumps(e["finding"])
        seen[ref] = seen.get(ref, 0) + 1
        out.append(f"{kind}:{ref}#{seen[ref]}")
    return out


def lookup(final: dict, ref) -> dict | None:
    """The finding the brief `final` shows under number `ref` (an int) or with id `ref`."""
    by_id = {f["id"]: f for f in final.get("findings") or []}
    if isinstance(ref, int):
        return {n: by_id[i] for i, n in finding_numbers(final).items()}.get(ref)
    return by_id.get(ref)


def bind(out_dir: str, final: dict, rebind: bool = False) -> dict[str, list[dict]]:
    """Resolve every [[change]] and [[hold]] in answers.toml against the brief `final`, binding each entry
    used for the first time to the finding its reference names now. Returns {"change": [...], "hold": [...]}
    with, per entry, {entry, state, finding, number, message}; `state` is:

      "review"  a hold on the whole review (it names no finding)
      "ok"      the entry's finding is in the brief, under the number or id it was written with
      "moved"   its finding is in the brief under another number or id; `finding` is where it is now
      "stale"   no finding in the brief matches the one it was bound to (withdrawn, regrouped, retitled)
      "missing" never bound, and the brief has no finding by that number or id

    With `rebind`, a stale entry is bound afresh to what its reference names now: the maintainer's way
    of saying "the finding under this number is still the one I meant"."""
    path = os.path.join(out_dir, BINDINGS_FILE)
    old: dict[str, dict] = {}
    if os.path.isfile(path):
        with open(path, encoding="utf-8") as fh:
            old = json.load(fh)
    numbers = finding_numbers(final)
    findings = final.get("findings") or []
    new: dict[str, dict] = {}
    out: dict[str, list[dict]] = {}
    for kind, entries in (("change", load_changes(out_dir)), ("hold", load_holds(out_dir))):
        rows = out.setdefault(kind, [])
        for e, key in zip(entries, _keys(entries, kind)):
            row = {"entry": e, "state": "review", "finding": None, "number": None, "message": ""}
            rows.append(row)
            if key is None:
                continue
            ref, snap = e["finding"], old.get(key)
            if snap is not None:
                match = next((f for f in findings if f["title"] == snap["title"] and _members(f) == snap["claims"]),
                             None)
                if match is not None:
                    new[key] = snap
                    n = numbers[match["id"]]
                    same = n == ref if isinstance(ref, int) else match["id"] == ref
                    row.update(state="ok" if same else "moved", finding=match, number=n, message="" if same else
                               f"recorded as finding {snap['number']} ({snap['id']}); the brief now shows it as "
                               f"finding {n} ({match['id']})")
                    continue
                if not (rebind and lookup(final, ref) is not None):
                    new[key] = snap
                    now = lookup(final, ref)
                    row.update(state="stale", message=(
                        f"`finding = {json.dumps(ref)}` was recorded for finding {snap['number']} ({snap['id']}) "
                        f"\"{snap['title']}\", which is no longer in the brief: the review was re-run and that "
                        "finding was withdrawn, regrouped or retitled. "
                        + (f"Finding {json.dumps(ref)} is now \"{now['title']}\"." if now else
                           f"There is no finding {json.dumps(ref)} now.")
                        + " Ask the maintainer which finding the entry means now: they re-point it by editing its "
                          "`finding` in answers.toml or, if the finding now under that reference is the one they "
                          "meant, by running `changes --rebind` (or `holds --rebind`)."))
                    continue
            f = lookup(final, ref)
            if f is None:
                row.update(state="missing", message=(
                    f"`finding = {json.dumps(ref)}`: the brief has no such finding (numbers 1-{len(numbers)}, "
                    f"ids {', '.join(numbers) or 'none'})"))
                continue
            new[key] = _snapshot(f, numbers[f["id"]])
            row.update(state="ok", finding=f, number=numbers[f["id"]],
                       message="re-bound at the maintainer's request" if snap is not None else "")
    if new != old:
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(new, fh, indent=1, ensure_ascii=False)
            fh.write("\n")
    return out


def unresolved(rows: dict[str, list[dict]]) -> list[str]:
    """One line per [[change]] or [[hold]] that names no finding in the brief: reasons to refuse to act."""
    return [f"[[{kind}]] {k}: {r['message']}" for kind in ("change", "hold")
            for k, r in enumerate(rows.get(kind, []), 1) if r["state"] in ("stale", "missing")]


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
