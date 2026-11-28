"""The report validator. A report is accepted only if every verdict is backed
by something the tool can check: an evidence pointer that resolves, or a cited
line range whose quoted text is really there."""
from __future__ import annotations

import datetime
import os
import re
from dataclasses import dataclass, field

from . import config
from .collect import resolve_pointer
from .gitutil import WORKTREE, changes, show

SUMMARY_MAX = 200
CLAIM_MAX = 500
QUOTE_MIN = 12
QUOTE_MAX = 200
CITE_SPAN_MAX = 200
SLACK = 3
SEVERITY = {"fail": 0, "concern": 1, "unverified": 2, "pass": 3, "na": 4}


@dataclass
class Issue:
    code: str
    where: str
    message: str


@dataclass
class Result:
    errors: list[Issue] = field(default_factory=list)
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
    lo, hi = max(0, a - 1 - SLACK), min(len(lines), b + SLACK)
    if needle in _squash("\n".join(lines[lo:hi])):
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


def validate(report, ev: dict, repo: str, check_stale: bool = True) -> Result:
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
    if check_stale:
        _, diff_id = changes(repo, base, head)
        if diff_id != ev["repo"]["diff_id"]:
            res.err("E002", "evidence", "the change differs from what `collect` saw; run `review.py collect` again "
                                        "and re-check the report against the new evidence")
            return res
    for key in ("title", "intent"):
        val = report.get(key)
        if not isinstance(val, str) or not val.strip() or len(val) > 240 or "\n" in val:
            res.err("E001", key, "required: one line, at most 240 characters")
    rev = report.get("reviewer")
    if not isinstance(rev, dict) or not all(isinstance(rev.get(k), str) and rev.get(k) for k in ("harness", "model")) \
            or not isinstance(rev.get("authored_change"), bool):
        res.err("E050", "reviewer", "required: {\"harness\": str, \"model\": str, \"authored_change\": bool}")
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
        for k, claim in enumerate(claims):
            basis = _check_claim(res, f"{where}.claims[{k}]", claim, ev, files)
            if basis:
                verified.append((basis, claim))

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
        unsupported_bad = [c for c in claims if isinstance(c, dict) and c.get("problem") and c.get("severity") != "nit"]
        if verdict == "pass" and unsupported_bad:
            res.err("E033", where, "a claim marked as a problem worse than a `nit` cannot sit under `pass`; "
                                   "if it is real the verdict is `concern` or `fail`, if it cannot be supported "
                                   "the verdict is `unverified`")
        if verdict == "na" and any(isinstance(c, dict) and c.get("problem") for c in claims):
            res.err("E033", where, "a claim is marked as a problem but the verdict is `na`")
        if verdict == "pass" and cat["pass_requires_evidence"]:
            prefixes = cat["pass_requires_evidence"]
            available = [p for p in prefixes if _present(ev, p)]
            cited = [p for b, c in verified if b == "measured" for p in c.get("evidence", [])
                     if any(p == a or p.startswith(a + "/") for a in available)]
            if not available:
                res.err("E031", where, f"`pass` here requires evidence under {' or '.join(prefixes)}, and none was "
                                       "collected; the verdict is `unverified` until it is")
            elif not cited:
                res.err("E031", where, f"`pass` here requires a `measured` claim citing evidence under "
                                       f"{' or '.join(available)}")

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
    return res


def finalize(report: dict, ev: dict, result: Result) -> dict:
    cats = report["categories"]
    tally = {v: 0 for v in config.VERDICTS}
    for entry in cats.values():
        tally[entry["verdict"]] += 1

    # What the maintainer should read: the lines cited by claims marked as problems.
    spans: dict[tuple[str, str], list[tuple[int, int, str, str]]] = {}
    for cid, entry in cats.items():
        for claim in entry.get("claims", []) or []:
            if not claim.get("problem"):
                continue
            for cite in claim.get("cites", []) or []:
                a, b = cite["lines"]
                spans.setdefault((cite["file"], cite.get("side", "head")), []).append(
                    (a, b, cid, claim["text"], claim["severity"]))
    read_these = []
    for (path, side), items in sorted(spans.items()):
        items.sort()
        cur = None
        for a, b, cid, text, sev in items:
            reason = {"category": cid, "text": text, "severity": sev}
            if cur and a <= cur["lines"][1] + 1:
                cur["lines"][1] = max(cur["lines"][1], b)
                if reason not in cur["reasons"]:
                    cur["reasons"].append(reason)
            else:
                cur = {"file": path, "side": side, "lines": [a, b], "reasons": [reason]}
                read_these.append(cur)
    order = {c["id"]: i for i, c in enumerate(config.categories())}
    read_these.sort(key=lambda r: (min(SEVERITY[cats[x["category"]]["verdict"]] for x in r["reasons"]),
                                   min(order[x["category"]] for x in r["reasons"]), r["file"], r["lines"][0]))

    real = sum(1 for e in cats.values() for d in e.get("flags", []) or [] if d["disposition"] == "real")
    benign = sum(1 for e in cats.values() for d in e.get("flags", []) or [] if d["disposition"] == "benign")
    inferred = sum(1 for e in cats.values() for c in e.get("claims", []) or [] if c["basis"] == "inferred")
    return {
        **report,
        "validated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        "repo": ev["repo"],
        "tally": tally,
        "read_these": read_these,
        "read_these_lines": sum(r["lines"][1] - r["lines"][0] + 1 for r in read_these),
        "flag_dispositions": {"real": real, "benign": benign},
        "inferred_claims": inferred,
        "warnings": result.warnings,
    }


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
            "evidence": {"type": "array", "items": {"type": "string", "pattern": "^/"},
                         "description": "JSON pointers into evidence.json; required when basis is `measured`"},
            "cites": {"type": "array", "items": cite, "description": "required when basis is `traced`"},
        },
    }
    category = {
        "type": "object", "additionalProperties": False, "required": ["verdict", "summary", "claims"],
        "properties": {
            "verdict": {"enum": list(config.VERDICTS)},
            "summary": {"type": "string", "maxLength": SUMMARY_MAX},
            "claims": {"type": "array", "items": claim},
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
        "required": ["schema_version", "evidence_id", "title", "intent", "reviewer", "categories"],
        "properties": {
            "schema_version": {"const": config.SCHEMA_VERSION},
            "evidence_id": {"type": "string"},
            "title": {"type": "string", "maxLength": 240},
            "intent": {"type": "string", "maxLength": 240, "description": "what the change is for, in one sentence"},
            "reviewer": {
                "type": "object", "additionalProperties": False, "required": ["harness", "model", "authored_change"],
                "properties": {"harness": {"type": "string"}, "model": {"type": "string"},
                               "authored_change": {"type": "boolean"}}},
            "categories": {"type": "object", "additionalProperties": False, "required": ids,
                           "properties": {i: {"$ref": "#/$defs/category"} for i in ids}},
        },
        "$defs": {"category": category},
    }
