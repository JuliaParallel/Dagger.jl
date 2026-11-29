"""The report validator. A report is accepted only if every verdict is backed
by something the tool can check: an evidence pointer that resolves, or a cited
line range whose quoted text is really there."""
from __future__ import annotations

import datetime
import os
import re
from dataclasses import dataclass, field

from . import answers as answers_mod, config
from .collect import measurements, resolve_pointer
from .gitutil import WORKTREE, changes, show

SUMMARY_MAX = 200
CLAIM_MAX = 500
SUMMARY_WORK_MIN = 120     # _meta.json `summary`: what the PR does, in 3-4 sentences
SUMMARY_WORK_MAX = 900
META_LINE_MAX = 240        # _meta.json `title` and `intent`
QUOTE_MIN = 12
QUOTE_MAX = 200
CITE_SPAN_MAX = 200
SEVERITY = {"fail": 0, "concern": 1, "unverified": 2, "pass": 3, "na": 4}
EXPLAIN_MAX = 2
EXPLAIN_Q_MAX = 160
EXPLAIN_A_MAX = 500
FINDING_TITLE_MAX = 160
FINDING_DETAIL_MAX = 600


@dataclass
class Issue:
    code: str
    where: str
    message: str


@dataclass
class Result:
    errors: list[Issue] = field(default_factory=list)
    held: list[str] = field(default_factory=list)   # categories whose verdict checks wait for valid claims
    warnings: list[str] = field(default_factory=list)

    def err(self, code: str, where: str, message: str) -> None:
        self.errors.append(Issue(code, where, message))


class _Files:
    def __init__(self, repo: str, base: str, head: str):
        self.repo, self.refs = repo, {"base": base, "head": head}
        self.cache: dict[tuple[str, str], list[str] | None] = {}

    def lines(self, side: str, path: str) -> list[str] | None:
        key = (side, path)
        if key not in self.cache:
            ref = self.refs[side]
            text = None
            if os.path.isabs(path) or ".." in path.split("/"):
                text = None
            elif ref == WORKTREE:
                full = os.path.join(self.repo, path)
                if os.path.isfile(full):
                    with open(full, encoding="utf-8", errors="replace") as fh:
                        text = fh.read()
            else:
                text = show(self.repo, ref, path)
            self.cache[key] = None if text is None else text.splitlines()
        return self.cache[key]


def _squash(s: str) -> str:
    return re.sub(r"\s+", "", s)


def _present(ev: dict, prefix: str) -> bool:
    try:
        val = resolve_pointer(ev, prefix)
    except KeyError:
        return False
    return val not in (None, {}, [], "")


def usable_evidence(ev: dict, prefix: str) -> list[str]:
    """The pointers under `prefix` that can satisfy a `pass_requires_evidence` requirement. A computed
    section counts when it is present, and CI must have a passing check for the reviewed revision.
    Under /external/, which the reviewer attached, only measurements
    the tool recognizes count (collect.measurements): an empty benchmark suite or a JSON of any other
    shape does not, however it is cited."""
    if prefix == "/checks":
        checks = ev.get("checks") or {}
        if checks.get("commit_is_reviewed_head") is False or not checks.get("tally", {}).get("pass"):
            return []
        return [prefix]
    if not prefix.startswith("/external/"):
        return [prefix] if _present(ev, prefix) else []
    try:
        node = resolve_pointer(ev, prefix)
    except KeyError:
        return []
    return measurements(node, prefix)


def _check_claim(res: Result, where: str, claim, ev: dict, files: _Files) -> str | None:
    """Returns the claim's basis if the claim is well-formed and verified."""
    if not isinstance(claim, dict):
        res.err("E020", where, "a claim must be an object")
        return None
    text, basis = claim.get("text"), claim.get("basis")
    ok = True
    if not isinstance(text, str) or not text.strip():
        res.err("E020", where, "claim needs non-empty `text`")
        ok = False
    elif len(text) > CLAIM_MAX:
        res.err("E020", where, f"claim text is {len(text)} chars; keep it under {CLAIM_MAX}")
        ok = False
    if basis not in config.BASES:
        res.err("E020", where, f"`basis` must be one of {', '.join(config.BASES)}")
        return None

    if not isinstance(claim.get("problem", False), bool):
        res.err("E020", where, "`problem` must be true or false")
        ok = False
    elif claim.get("problem") and claim.get("severity") not in config.SEVERITIES:
        res.err("E024", where, f"a problem claim needs `severity`: one of {', '.join(config.SEVERITIES)}")
        ok = False
    elif not claim.get("problem") and "severity" in claim:
        res.err("E024", where, "`severity` is only for claims marked `\"problem\": true`")
        ok = False
    pointers = claim.get("evidence") or []
    cites = claim.get("cites") or []
    if not isinstance(pointers, list) or not isinstance(cites, list):
        res.err("E020", where, "`evidence` and `cites` must be arrays")
        return None
    for ptr in pointers:
        if ptr in ("", "/"):
            # The whole of evidence.json resolves, and so would support any claim at all.
            res.err("E021", where, f"evidence pointer {ptr!r} is the whole of evidence.json; cite the value the claim "
                                   "rests on (e.g. /api/removed/0)")
            ok = False
            continue
        try:
            if not isinstance(ptr, str):
                raise KeyError(ptr)
            resolve_pointer(ev, ptr)
        except KeyError:
            res.err("E021", where, f"evidence pointer {ptr!r} does not resolve in evidence.json")
            ok = False
    for k, cite in enumerate(cites):
        ok &= _check_cite(res, f"{where}.cites[{k}]", cite, files)

    if basis == "measured" and not pointers:
        res.err("E021", where, "a `measured` claim must list at least one `evidence` pointer; "
                               "if you read it in the code rather than in evidence.json, the basis is `traced`")
        ok = False
    if basis == "traced" and not cites:
        res.err("E022", where, "a `traced` claim must cite at least one file and line range; "
                               "if you did not read the lines, the basis is `inferred`")
        ok = False
    return basis if ok else None


def _check_cite(res: Result, where: str, cite, files: _Files) -> bool:
    if not isinstance(cite, dict):
        res.err("E022", where, "a cite must be an object with `file`, `lines`, `quote`")
        return False
    path, span, quote, side = cite.get("file"), cite.get("lines"), cite.get("quote"), cite.get("side", "head")
    if side not in ("head", "base"):
        res.err("E022", where, "`side` must be `head` or `base`")
        return False
    if not isinstance(path, str) or not path:
        res.err("E022", where, "cite needs `file`")
        return False
    lines = files.lines(side, path)
    if lines is None:
        res.err("E022", where, f"{path} does not exist at {side}" +
                ("" if side == "base" else " (to cite deleted code, add \"side\": \"base\")"))
        return False
    if not (isinstance(span, list) and len(span) == 2 and all(isinstance(x, int) and not isinstance(x, bool) for x in span)):
        res.err("E022", where, "`lines` must be [start, end]")
        return False
    a, b = span
    if not (1 <= a <= b <= len(lines)):
        res.err("E022", where, f"lines {a}-{b} are outside {path} ({len(lines)} lines at {side})")
        return False
    if b - a + 1 > CITE_SPAN_MAX:
        res.err("E022", where, f"cite spans {b - a + 1} lines; cite the specific lines (max {CITE_SPAN_MAX})")
        return False
    if not isinstance(quote, str) or len(_squash(quote)) < QUOTE_MIN:
        res.err("E023", where, f"cite needs a `quote`: at least {QUOTE_MIN} non-space characters copied from the cited lines")
        return False
    if len(quote) > QUOTE_MAX:
        res.err("E023", where, f"quote is {len(quote)} chars; a short distinctive snippet is enough (max {QUOTE_MAX})")
        return False
    needle = _squash(quote)
    # Exactly the cited lines: they are what the maintainer is sent to read, so a quote from a few lines
    # away would send them to the wrong code. Whitespace is free; the message below says where it is.
    if needle in _squash("\n".join(lines[a - 1:b])):
        return True
    # Not there. Say where it is, if anywhere, so the fix is mechanical.
    joined, starts = "", []
    for ln in lines:
        starts.append(len(joined))
        joined += _squash(ln)
    pos = joined.find(needle)
    if pos < 0:
        res.err("E023", where, f"quote not found in {path} at {side}: {quote[:60]!r}")
    else:
        first = max(i for i, s in enumerate(starts) if s <= pos) + 1
        last = max(i for i, s in enumerate(starts) if s < pos + len(needle)) + 1
        res.err("E023", where, f"quote is not at lines {a}-{b} of {path}; it is at lines {first}-{last}")
    return False


def _check_explain(res: Result, where: str, explain, claims: list, supported_ids: set) -> None:
    """`explain` answers questions the maintainer is likely to ask (\"why is this needed?\"). An
    answer is only as good as the claims behind it, so each must name supported claims."""
    if explain is None:
        return
    if not isinstance(explain, list) or len(explain) > EXPLAIN_MAX:
        res.err("E070", f"{where}.explain", f"must be an array of at most {EXPLAIN_MAX} entries")
        return
    for k, e in enumerate(explain):
        w = f"{where}.explain[{k}]"
        if not isinstance(e, dict):
            res.err("E070", w, "must be an object with `question`, `answer`, `claims`")
            continue
        q, a, refs = e.get("question"), e.get("answer"), e.get("claims")
        if not isinstance(q, str) or not q.strip() or "\n" in q or len(q) > EXPLAIN_Q_MAX:
            res.err("E070", w, f"`question`: one line, at most {EXPLAIN_Q_MAX} characters")
        if not isinstance(a, str) or not a.strip() or len(a) > EXPLAIN_A_MAX:
            res.err("E070", w, f"`answer`: at most {EXPLAIN_A_MAX} characters")
        if not isinstance(refs, list) or not refs:
            res.err("E071", w, "`claims` must list the indices of the claims that support the answer")
            continue
        for i in refs:
            if not (isinstance(i, int) and not isinstance(i, bool) and 0 <= i < len(claims)):
                res.err("E071", w, f"{i!r} is not the index of one of this category's claims")
            elif id(claims[i]) not in supported_ids:
                res.err("E071", w, f"claim {i} is not a valid measured or traced claim, so it cannot support an answer")


def _check_questions(res: Result, where: str, entry: dict, claims: list, cats: dict | None = None) -> None:
    qs = entry.get("questions")
    ids = set()
    if qs is not None:
        if not isinstance(qs, list) or len(qs) > answers_mod.QUESTIONS_MAX:
            res.err("E080", f"{where}.questions", f"must be an array of at most {answers_mod.QUESTIONS_MAX} questions")
            qs = []
        for k, q in enumerate(qs):
            w = f"{where}.questions[{k}]"
            if not isinstance(q, dict) or not isinstance(q.get("id"), str) or not answers_mod.QUESTION_ID.match(q["id"]) \
                    or q["id"] in ids:
                res.err("E080", w, "needs a unique `id` of the form q1, q2")
                continue
            ids.add(q["id"])
            text, why = q.get("text"), q.get("why", "")
            if not isinstance(text, str) or not text.strip() or "\n" in text or len(text) > answers_mod.QUESTION_TEXT_MAX:
                res.err("E080", w, f"`text`: one line, at most {answers_mod.QUESTION_TEXT_MAX} characters, answerable "
                                   "by the maintainer without reading the diff")
            if not isinstance(why, str) or len(why) > answers_mod.QUESTION_TEXT_MAX:
                res.err("E080", w, f"`why` (what the answer would change): at most {answers_mod.QUESTION_TEXT_MAX} characters")
    for k, c in enumerate(claims):
        if not isinstance(c, dict) or "question" not in c or c["question"] in ids:
            continue
        ref = c["question"]
        other, _, qid = ref.partition(".") if isinstance(ref, str) else ("", "", "")
        theirs = ((cats or {}).get(other) or {}).get("questions") if qid else None
        if not (isinstance(theirs, list) and any(isinstance(q, dict) and q.get("id") == qid for q in theirs)):
            res.err("E080", f"{where}.claims[{k}]", f"`question` {ref!r} is neither one of this fragment's questions "
                                                    "nor `<category>.<id>` of a question another fragment asks")


def explained(categories: dict) -> list[dict]:
    """Every `explain` entry, in category order."""
    out = []
    for cat in config.categories():
        for e in (categories.get(cat["id"]) or {}).get("explain") or []:
            out.append({"category": cat["id"], "question": e["question"], "answer": e["answer"]})
    return out


def problem_claims(categories: dict) -> list[tuple[str, str, dict]]:
    """(ref, category id, claim) for every claim marked as a problem, in category order.
    A ref is `<category>.<index of the claim>`, which is how findings name their claims."""
    out = []
    for cat in config.categories():
        entry = categories.get(cat["id"])
        if not isinstance(entry, dict) or not isinstance(entry.get("claims"), list):
            continue
        for k, claim in enumerate(entry["claims"]):
            if isinstance(claim, dict) and claim.get("problem"):
                out.append((f"{cat['id']}.{k}", cat["id"], claim))
    return out


def _check_findings(res: Result, report: dict) -> None:
    """Findings group problem claims that describe the same defect, so the maintainer reads each
    defect once however many categories raised it. Every problem claim belongs to exactly one."""
    problems = {ref: claim for ref, _, claim in problem_claims(report.get("categories") or {})}
    findings = report.get("findings")
    if findings is None:
        if len(problems) > 1:
            res.err("E060", "findings", f"{len(problems)} problem claims but no findings: run `review.py findings` "
                                        "and write fragments/_findings.json, merging claims that describe the same defect")
        return
    if not isinstance(findings, list):
        res.err("E060", "findings", "must be an array")
        return
    seen: dict[str, str] = {}
    ids = set()
    for k, f in enumerate(findings):
        where = f"findings[{k}]"
        if not isinstance(f, dict):
            res.err("E061", where, "a finding must be an object")
            continue
        fid, title, detail, refs = f.get("id"), f.get("title"), f.get("detail", ""), f.get("claims")
        if not isinstance(fid, str) or not fid or fid in ids:
            res.err("E061", where, "needs a unique `id`")
        ids.add(fid)
        if not isinstance(title, str) or not title.strip() or "\n" in title or len(title) > FINDING_TITLE_MAX:
            res.err("E061", where, f"needs a `title`: one line, at most {FINDING_TITLE_MAX} characters, "
                                   "naming the defect so it reads on its own")
        if not isinstance(detail, str) or len(detail) > FINDING_DETAIL_MAX:
            res.err("E061", where, f"`detail` is optional text of at most {FINDING_DETAIL_MAX} characters")
        if not isinstance(refs, list) or not refs:
            res.err("E062", where, "`claims` must list at least one problem claim as `<category>.<index>`")
            continue
        for ref in refs:
            if ref not in problems:
                res.err("E062", where, f"{ref!r} is not a claim marked as a problem")
            elif ref in seen:
                res.err("E062", where, f"{ref} is already in {seen[ref]}; a claim belongs to one finding")
            else:
                seen[ref] = fid
    missing = [ref for ref in problems if ref not in seen]
    if missing:
        res.err("E063", "findings", f"problem claim(s) in no finding: {', '.join(missing)}; "
                                    "add each to the finding it describes, or as a finding of its own")


def superseded(head: str | None, pr_head: str | None) -> str | None:
    """Why evidence collected for `head` describes a superseded version of the PR, or None if it does not.
    `pr_head` is the head commit the review worktree's pr.json says the PR is at now (`start` records it);
    evidence for any other commit (bar the uncommitted worktree) is for a version no longer proposed. Both
    `submit` (E004) and `changes` refuse such evidence."""
    if pr_head and head and head not in (pr_head, WORKTREE):
        return (f"the evidence is for {head[:12]}, but the PR head is now {pr_head[:12]} "
                "(`review.py start` recorded the push)")
    return None


def validate(report, ev: dict, repo: str, check_stale: bool = True, pr_head: str | None = None) -> Result:
    """`pr_head`: the head commit the review worktree's pr.json says the PR is at now (`start` records it);
    evidence collected for any other commit describes a version of the PR that is no longer proposed."""
    res = Result()
    if not isinstance(report, dict):
        res.err("E001", "report", "the report must be a JSON object")
        return res
    if report.get("schema_version") != config.SCHEMA_VERSION:
        res.err("E001", "schema_version", f"must be {config.SCHEMA_VERSION}")
    if report.get("evidence_id") != ev.get("evidence_id"):
        res.err("E003", "evidence_id", f"report was written against evidence {report.get('evidence_id')!r}, "
                                       f"but the current evidence is {ev.get('evidence_id')!r}")
    base, head = ev["repo"]["base"], ev["repo"]["head"]
    moved = superseded(head, pr_head) if check_stale else None
    if moved:
        res.err("E004", "evidence", f"{moved}; run `review.py collect` again and re-check the fragments against "
                                    "the new evidence")
        return res
    if check_stale:
        _, diff_id = changes(repo, base, head)
        if diff_id != ev["repo"]["diff_id"]:
            res.err("E002", "evidence", "the change differs from what `collect` saw; run `review.py collect` again "
                                        "and re-check the report against the new evidence")
            return res
    for key in ("title", "intent"):
        val = report.get(key)
        if not isinstance(val, str) or not val.strip() or len(val) > META_LINE_MAX or "\n" in val:
            res.err("E001", key, f"required: one line, at most {META_LINE_MAX} characters")
    summ = report.get("summary")
    if not isinstance(summ, str) or "\n" in summ.strip() or not SUMMARY_WORK_MIN <= len(summ.strip()) <= SUMMARY_WORK_MAX:
        res.err("E001", "summary", f"required in _meta.json: one paragraph, {SUMMARY_WORK_MIN}-{SUMMARY_WORK_MAX} "
                                   "characters (aim for 3-4 plain sentences): what the PR changes and why, for a "
                                   "reader who has not seen it")
    rev = report.get("reviewer")
    if not isinstance(rev, dict) or not all(isinstance(rev.get(k), str) and rev.get(k) for k in ("harness", "model")) \
            or not isinstance(rev.get("authored_change"), bool):
        res.err("E050", "reviewer", "required: {\"harness\": str, \"model\": str, \"authored_change\": bool}")
    elif "independent" in rev and not isinstance(rev["independent"], bool):
        res.err("E050", "reviewer.independent", "must be true or false")
    elif rev["authored_change"]:
        res.warnings.append("the reviewer also authored this change; treat verdicts as self-assessment")

    cats = config.categories()
    known = [c["id"] for c in cats]
    got = report.get("categories")
    if not isinstance(got, dict):
        res.err("E010", "categories", "required: an object keyed by category id")
        return res
    for cid in known:
        if cid not in got:
            res.err("E010", f"categories.{cid}", "missing; every category needs a verdict (use `na` or `unverified` if that is the truth)")
    for cid in got:
        if cid not in known:
            res.err("E010", f"categories.{cid}", "unknown category")

    files = _Files(repo, base, head)
    flags = {f["id"]: f for f in ev.get("flags", [])}
    dispositions: dict[str, list[tuple[str, str]]] = {}

    for cat in cats:
        cid = cat["id"]
        entry = got.get(cid)
        if entry is None:
            continue
        where = f"categories.{cid}"
        if not isinstance(entry, dict):
            res.err("E010", where, "must be an object")
            continue
        verdict = entry.get("verdict")
        if verdict not in config.VERDICTS:
            res.err("E011", where, f"`verdict` must be one of {', '.join(config.VERDICTS)}")
            continue
        summary = entry.get("summary")
        if not isinstance(summary, str) or not summary.strip() or "\n" in summary or len(summary) > SUMMARY_MAX:
            res.err("E012", where, f"`summary` is required: one line, at most {SUMMARY_MAX} characters")

        claims = entry.get("claims") or []
        if not isinstance(claims, list):
            res.err("E020", where, "`claims` must be an array")
            claims = []
        verified = []
        before = len(res.errors)
        for k, claim in enumerate(claims):
            basis = _check_claim(res, f"{where}.claims[{k}]", claim, ev, files)
            if basis:
                verified.append((basis, claim))
        if len(res.errors) > before:
            # A rejected claim makes every check that counts supported claims misfire (a rejected
            # problem claim reads as "no problem marked", a rejected quote as "the verdict is too
            # high"). Those messages point the reviewer at the verdict when the fault is a citation,
            # so hold them back until the claims are valid.
            res.held.append(cid)
            _check_questions(res, where, entry, claims, got)
            continue

        supported = [c for b, c in verified if b in ("measured", "traced")]
        if verdict != "unverified" and not supported:
            res.err("E030", where, f"verdict `{verdict}` needs at least one valid `measured` or `traced` claim; "
                                   "with only inference, the verdict is `unverified`")
        problems = [c for c in supported if c.get("problem")]
        rank = {s: i for i, s in enumerate(config.SEVERITIES)}
        worst = min((c.get("severity") for c in problems if c.get("severity") in rank), key=rank.get, default=None)
        if verdict in ("concern", "fail") and supported and not problems:
            res.err("E032", where, f"verdict `{verdict}` must mark the claim(s) that state the problem with "
                                   "`\"problem\": true` (measured or traced); those are what the maintainer is sent to read")
        elif verdict in ("concern", "fail", "pass") and worst and config.VERDICT_FOR_SEVERITY[worst] != verdict:
            res.err("E034", where, f"the worst supported problem is `{worst}`, so the verdict is "
                                   f"`{config.VERDICT_FOR_SEVERITY[worst]}`, not `{verdict}`. Either the verdict or "
                                   "a severity is wrong; decide which from the rubric, not from what gets accepted")
        elif verdict == "unverified" and worst in ("blocker", "should-fix"):
            # `unverified` is for a verdict that cannot be supported; a supported blocker or should-fix
            # supports one, and hiding it there would leave the verdict table and `status` without it.
            res.err("E034", where, f"a measured or traced `{worst}` problem supports a verdict, so the verdict is "
                                   f"`{config.VERDICT_FOR_SEVERITY[worst]}`, not `unverified`; if the problem is "
                                   "not really established, its basis is `inferred`")
        unsupported_bad = [c for c in claims if isinstance(c, dict) and c.get("problem") and c.get("severity") != "nit"]
        if verdict == "pass" and unsupported_bad:
            res.err("E033", where, "a claim marked as a problem worse than a `nit` cannot sit under `pass`; "
                                   "if it is real the verdict is `concern` or `fail`, if it cannot be supported "
                                   "the verdict is `unverified`")
        if verdict == "na" and any(isinstance(c, dict) and c.get("problem") for c in claims):
            res.err("E033", where, "a claim is marked as a problem but the verdict is `na`")
        if verdict == "pass" and cat["pass_requires_evidence"]:
            prefixes = cat["pass_requires_evidence"]
            usable = [u for p in prefixes for u in usable_evidence(ev, p)]
            cited = [p for b, c in verified if b == "measured" for p in c.get("evidence", [])
                     if any(p == u or p.startswith(u + "/") or (p.startswith("/external/") and u.startswith(p + "/"))
                            for u in usable)]
            unusable = [p for p in prefixes if p.startswith("/external/") and _present(ev, p)
                        and not usable_evidence(ev, p)]
            if not usable and unusable:
                res.err("E031", where, f"`pass` here requires a measurement under {' or '.join(prefixes)}; "
                                       f"{' and '.join(unusable)} was attached but is not one the tool recognizes "
                                       "(a benchmark/ci.jl summary that compared at least one job, or "
                                       "{\"base\": [...], \"head\": [...]} samples), so the verdict is `unverified`")
            elif not usable and "/checks" in prefixes and _present(ev, "/checks"):
                res.err("E031", where, "`pass` here requires a passing CI result on the reviewed revision or "
                                       "coverage. The collected checks do not establish a pass, so the verdict "
                                       "is `unverified`")
            elif not usable:
                res.err("E031", where, f"`pass` here requires evidence under {' or '.join(prefixes)}, and none was "
                                       "collected; the verdict is `unverified` until it is")
            elif not cited:
                res.err("E031", where, f"`pass` here requires a `measured` claim citing one of: {', '.join(usable)}")

        _check_explain(res, where, entry.get("explain"), claims, {id(c) for c in supported})
        _check_questions(res, where, entry, claims, got)
        considered = entry.get("answers_considered") or []
        if not isinstance(considered, list) or not all(isinstance(x, str) for x in considered):
            res.err("E081", where, "`answers_considered` must be an array of answer ids")
            considered = []
        for a in report.get("answers") or []:
            if cid in a["applies_to"] and a["id"] not in considered:
                res.err("E081", where, f"answer {a['id']} applies to {cid} (see `review.py task {cid}`), but this "
                                       "fragment does not list it in `answers_considered`; re-review with it in mind")

        fl = entry.get("flags") or []
        if not isinstance(fl, list):
            res.err("E042", where, "`flags` must be an array")
            fl = []
        for k, d in enumerate(fl):
            w = f"{where}.flags[{k}]"
            if not isinstance(d, dict) or d.get("id") not in flags:
                res.err("E042", w, f"unknown flag id {d.get('id') if isinstance(d, dict) else d!r}")
                continue
            if d.get("disposition") not in ("real", "benign") or not isinstance(d.get("note"), str) or not d["note"].strip():
                res.err("E042", w, "needs `disposition` (`real` or `benign`) and a `note` saying why")
                continue
            if cid not in flags[d["id"]]["categories"]:
                res.err("E042", w, f"flag {d['id']} belongs to {flags[d['id']]['categories']}, not {cid}")
                continue
            dispositions.setdefault(d["id"], []).append((cid, d["disposition"]))
            if d["disposition"] == "real" and verdict == "pass":
                res.err("E041", w, f"flag {d['id']} is dispositioned `real`, so {cid} cannot be `pass`")

    for fid, f in flags.items():
        if f["level"] != "address":
            continue
        if fid not in dispositions and any(c in got for c in f["categories"]):
            res.err("E040", f"flags.{fid}", f"{f['pattern']} at {f['file']}:{f['line']} must be dispositioned as `real` "
                                            f"or `benign` in one of: {', '.join(f['categories'])}")
        elif len({d for _, d in dispositions.get(fid, [])}) > 1:
            res.warnings.append(f"flag {fid} ({f['pattern']}) is `real` in one category and `benign` in another")
    _check_findings(res, report)
    pending = report.get("answers_pending") or []
    waiting = [a["id"] for a in pending if not a.get("withdrawn")]
    removed = [a["id"] for a in pending if a.get("withdrawn")]
    if waiting:
        res.warnings.append(f"answer(s) {', '.join(waiting)} in answers.toml are new or edited and have not been "
                            "applied; run `review.py rerun` so the reviewers see them")
    if removed:
        res.warnings.append(f"answer(s) {', '.join(removed)} were sent to reviewers but are no longer in "
                            "answers.toml; run `review.py rerun` to withdraw them")
    return res


def finalize(report: dict, ev: dict, result: Result) -> dict:
    cats = report["categories"]
    tally = {v: 0 for v in config.VERDICTS}
    for entry in cats.values():
        tally[entry["verdict"]] += 1

    findings = build_findings(report)
    real = sum(1 for e in cats.values() for d in e.get("flags", []) or [] if d["disposition"] == "real")
    benign = sum(1 for e in cats.values() for d in e.get("flags", []) or [] if d["disposition"] == "benign")
    inferred = sum(1 for e in cats.values() for c in e.get("claims", []) or [] if c["basis"] == "inferred")
    return {
        **report,
        "validated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        "repo": ev["repo"],
        "tally": tally,
        "findings": findings,
        "explained": explained(cats),
        "questions": _question_status(report, findings),
        "answers": report.get("answers") or [],
        "holds": report.get("holds") or [],
        "verdict_changes": [{"category": c, "before": v, "after": cats[c]["verdict"]}
                            for c, v in (report.get("previous_verdicts") or {}).items()
                            if c in cats and cats[c]["verdict"] != v],
        "read_these_lines": sum(sp["lines"][1] - sp["lines"][0] + 1
                                for f in findings if f["severity"] != "nit" for sp in f["read"]),
        "flag_dispositions": {"real": real, "benign": benign},
        "inferred_claims": inferred,
        "warnings": result.warnings,
    }


def _question_status(report: dict, findings: list[dict]) -> list[dict]:
    """Every reviewer question, whether the maintainer has answered it, and the findings that hang on it."""
    answered = {a["question"] for a in (report.get("answers") or []) + (report.get("answers_pending") or [])
                if a.get("question") and not a.get("withdrawn")}
    out = []
    for q in answers_mod.questions(report["categories"]):
        deps = set(q["claims"])
        out.append({**q, "answered": q["ref"] in answered,
                    "findings": [f["id"] for f in findings if deps & {c["ref"] for c in f["claims"]}]})
    return out


def _merge_spans(cites: list[dict]) -> list[dict]:
    """Union of the cited line ranges, per file and side; adjacent ranges join."""
    by: dict[tuple[str, str], list[list[int]]] = {}
    for c in cites:
        by.setdefault((c["file"], c.get("side", "head")), []).append(list(c["lines"]))
    out = []
    for (path, side), spans in sorted(by.items()):
        spans.sort()
        merged: list[list[int]] = []
        for a, b in spans:
            if merged and a <= merged[-1][1] + 1:
                merged[-1][1] = max(merged[-1][1], b)
            else:
                merged.append([a, b])
        out += [{"file": path, "side": side, "lines": m} for m in merged]
    return out


def build_findings(report: dict) -> list[dict]:
    """The report's findings with what the brief needs computed from their claims: the worst
    severity, which categories raised them, the merged line ranges to read. Most severe first,
    then most widely raised (independent reviewers converging is evidence it is real)."""
    cats = report["categories"]
    problems = problem_claims(cats)
    findings = report.get("findings")
    if findings is None:     # zero or one problem claim: nothing to merge
        findings = [{"id": "F1", "title": claim["text"], "claims": [ref]} for ref, _, claim in problems]
    order = {c["id"]: i for i, c in enumerate(config.categories())}
    rank = {s: i for i, s in enumerate(config.SEVERITIES)}
    by_ref = {ref: (cid, claim) for ref, cid, claim in problems}
    out = []
    for f in findings:
        members = [(ref, *by_ref[ref]) for ref in f["claims"]]
        categories = sorted({cid for _, cid, _ in members}, key=order.get)
        worst = min((c["severity"] for _, _, c in members), key=rank.get)
        # The finding is as severe as its worst claim, but verified only if a measured or traced claim is
        # that severe: an inferred blocker grouped with a traced nit is an unverified blocker.
        verified = min((c["severity"] for _, _, c in members if c["basis"] in ("measured", "traced")),
                       key=rank.get, default=None)
        out.append({
            "id": f["id"], "title": f["title"], "detail": f.get("detail", ""),
            "severity": worst,
            "basis": "supported" if verified == worst else "inferred",
            "supported_severity": verified,
            "categories": categories,
            "claims": [{"ref": ref, "category": cid, "severity": c["severity"], "basis": c["basis"], "text": c["text"]}
                       for ref, cid, c in members],
            "read": _merge_spans([cite for _, _, c in members for cite in c.get("cites", []) or []]),
            "evidence": sorted({p for _, _, c in members for p in c.get("evidence", []) or []}),
        })
    out.sort(key=lambda f: (rank[f["severity"]], f["basis"] != "supported", -len(f["categories"]),
                            min(order[c] for c in f["categories"])))
    return out


def json_schema() -> dict:
    """JSON Schema for a report, for harnesses that can constrain output. The validator is the authority."""
    cite = {
        "type": "object", "additionalProperties": False, "required": ["file", "lines", "quote"],
        "properties": {
            "file": {"type": "string", "description": "path relative to the repository root"},
            "lines": {"type": "array", "items": {"type": "integer", "minimum": 1}, "minItems": 2, "maxItems": 2},
            "quote": {"type": "string", "minLength": QUOTE_MIN, "maxLength": QUOTE_MAX,
                      "description": "text copied verbatim from within the cited lines"},
            "side": {"enum": ["head", "base"], "description": "`base` to cite code the change removed"},
        },
    }
    claim = {
        "type": "object", "additionalProperties": False, "required": ["text", "basis"],
        "properties": {
            "text": {"type": "string", "maxLength": CLAIM_MAX},
            "basis": {"enum": list(config.BASES)},
            "problem": {"type": "boolean", "description": "true if this claim states something wrong with the change; "
                        "its cited lines go on the maintainer's reading list"},
            "severity": {"enum": list(config.SEVERITIES), "description": "required when `problem` is true; the worst "
                         "supported severity fixes the verdict (blocker: fail, should-fix: concern, nit: pass)"},
            "evidence": {"type": "array", "items": {"type": "string", "pattern": "^/[^/]"},
                         "description": "JSON pointers into evidence.json; required when basis is `measured`"},
            "cites": {"type": "array", "items": cite, "description": "required when basis is `traced`"},
            "question": {"type": "string", "pattern": "^q[0-9]+$", "description": "id of a question in the same "
                         "fragment whose answer could withdraw this claim"},
        },
    }
    category = {
        "type": "object", "additionalProperties": False, "required": ["verdict", "summary", "claims"],
        "properties": {
            "verdict": {"enum": list(config.VERDICTS)},
            "summary": {"type": "string", "maxLength": SUMMARY_MAX},
            "claims": {"type": "array", "items": claim},
            "explain": {"type": "array", "maxItems": EXPLAIN_MAX, "description": "questions the maintainer is likely "
                        "to ask, answered from this category's supported claims", "items": {
                "type": "object", "additionalProperties": False, "required": ["question", "answer", "claims"],
                "properties": {"question": {"type": "string", "maxLength": EXPLAIN_Q_MAX},
                               "answer": {"type": "string", "maxLength": EXPLAIN_A_MAX},
                               "claims": {"type": "array", "minItems": 1, "items": {"type": "integer", "minimum": 0}}}}},
            "questions": {"type": "array", "maxItems": answers_mod.QUESTIONS_MAX, "description": "what only the "
                          "maintainer can answer, and that a finding depends on", "items": {
                "type": "object", "additionalProperties": False, "required": ["id", "text"],
                "properties": {"id": {"type": "string", "pattern": "^q[0-9]+$"},
                               "text": {"type": "string", "maxLength": answers_mod.QUESTION_TEXT_MAX},
                               "why": {"type": "string", "maxLength": answers_mod.QUESTION_TEXT_MAX}}}},
            "answers_considered": {"type": "array", "items": {"type": "string"},
                                   "description": "ids of the maintainer answers this fragment took into account"},
            "flags": {"type": "array", "items": {
                "type": "object", "additionalProperties": False, "required": ["id", "disposition", "note"],
                "properties": {"id": {"type": "string"}, "disposition": {"enum": ["real", "benign"]},
                               "note": {"type": "string"}}}},
        },
    }
    ids = [c["id"] for c in config.categories()]
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "Dagger.jl review report",
        "description": "Generated by `review.py schema` from categories.toml. Do not edit by hand.",
        "type": "object", "additionalProperties": False,
        "required": ["schema_version", "evidence_id", "title", "intent", "summary", "reviewer", "categories"],
        "properties": {
            "schema_version": {"const": config.SCHEMA_VERSION},
            "evidence_id": {"type": "string"},
            "title": {"type": "string", "maxLength": META_LINE_MAX},
            "intent": {"type": "string", "maxLength": META_LINE_MAX, "description": "what the change is for, in one sentence"},
            "summary": {"type": "string", "minLength": SUMMARY_WORK_MIN, "maxLength": SUMMARY_WORK_MAX,
                        "description": "what the PR changes and why, in 3-4 plain sentences; shown at the top of the brief"},
            "reviewer": {
                "type": "object", "additionalProperties": False, "required": ["harness", "model", "authored_change"],
                "properties": {"harness": {"type": "string"}, "model": {"type": "string"},
                               "authored_change": {"type": "boolean"},
                               "independent": {"type": "boolean", "description": "true only if each category "
                                               "(or small group) was reviewed by a separate reviewer with fresh context"}}},
            "categories": {"type": "object", "additionalProperties": False, "required": ids,
                           "properties": {i: {"$ref": "#/$defs/category"} for i in ids}},
            "answers": {"type": "array", "description": "assembled from rerun.json: maintainer answers sent to reviewers"},
            "answers_pending": {"type": "array", "description": "assembled: answers in answers.toml not yet sent"},
            "holds": {"type": "array", "description": "assembled: findings (or the whole review) the maintainer "
                                                      "has put on hold, and what each waits for"},
            "previous_verdicts": {"type": "object", "description": "assembled from report.before.json"},
            "findings": {"type": "array", "description": "problem claims grouped by the defect they describe; "
                         "required when there is more than one problem claim", "items": {
                "type": "object", "additionalProperties": False, "required": ["id", "title", "claims"],
                "properties": {
                    "id": {"type": "string"},
                    "title": {"type": "string", "maxLength": FINDING_TITLE_MAX},
                    "detail": {"type": "string", "maxLength": FINDING_DETAIL_MAX},
                    "claims": {"type": "array", "minItems": 1, "items": {"type": "string", "pattern": "^[a-z_]+\\.[0-9]+$"},
                               "description": "problem claims as `<category>.<index into its claims>`"}}}},
        },
        "$defs": {"category": category},
    }
