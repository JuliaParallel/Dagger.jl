"""Renders the brief: verdicts from the reviewer, facts from the tool."""
from __future__ import annotations

import os
import re
import textwrap

from . import collect, config
from .validate import SEVERITY

LABEL = {"fail": "FAIL", "concern": "CONCERN", "unverified": "UNVERIFIED", "pass": "pass", "na": "n/a"}
AREA_ORDER = ["src", "ext", "lib", "test", "docs", "benchmark", "ci", "review", "other"]


def _short(sha: str) -> str:
    return sha if sha == "WORKTREE" else sha[:9]


def _trim(path: str) -> str:
    return path[4:] if path.startswith(("ext/", "src/")) else path


def _areas(ev: dict) -> str:
    by = ev["diff"]["by_area"]
    return ", ".join(f"{a} +{by[a].get('added', 0)} −{by[a].get('removed', 0)}" for a in AREA_ORDER if a in by)


def _bench_summaries(node, prefix="benchmarks") -> list[str]:
    """Understands the summary.json written by benchmark/ci.jl and {base, head} samples; anything else is
    just reported as attached."""
    if not isinstance(node, dict):
        return []
    size = collect.benchmark_summary_size(node)
    if size is not None:
        if not size:
            return [f"{prefix}: an empty suite (no job or metric was compared): a failed run, not a measurement"]
        parts = [f"{len(node.get(k, []))} {label}" for k, label in
                 (("regressions", "regressions"), ("improvements", "improvements"),
                  ("within_noise", "within noise"), ("insufficient", "inconclusive"))]
        worst = sorted(node.get("regressions", []), key=lambda e: -float(e.get("ratio", 0)))[:3]
        tail = "; worst: " + ", ".join(f"{e.get('name')} [{e.get('metric')}] ×{float(e.get('ratio', 0)):.2f}" for e in worst) if worst else ""
        return [f"{prefix}: " + ", ".join(parts) + tail]
    if collect.is_base_head(node):
        n = lambda x: len(x) if isinstance(x, list) else 1
        return [f"{prefix}: base/head samples ({n(node['base'])} base, {n(node['head'])} head)"]
    if not _has_suite(node):
        # A measurement of some other shape (a reviewer's timing, say): one line, not one per key.
        return [f"{prefix}: attached ({len(node)} top-level key(s); not a measurement the tool recognizes, so a "
                "`pass` cannot rest on it)"]
    out = []
    for k, v in node.items():
        out += _bench_summaries(v, f"{prefix}/{k}")
    return out


def _has_suite(node, depth: int = 4) -> bool:
    """Whether `node` holds a benchmark/ci.jl summary or base/head samples somewhere within `depth` levels."""
    if not isinstance(node, dict) or depth < 0:
        return False
    if collect.benchmark_summary_size(node) is not None or collect.is_base_head(node):
        return True
    return any(_has_suite(v, depth - 1) for v in node.values())


def _source(p: dict) -> tuple[str, str, str]:
    """An attachment's provenance in short: (source file name, short sha256 or what was removed since, time)."""
    at = str(p.get("at") or "")
    when = at[:16].replace("T", " ") + (" UTC" if at.endswith(("+00:00", "Z")) else at[19:])
    if p.get("edited"):
        what = "EDITED since: removed " + ", ".join("/external/" + r for r in p["edited"]["removed"])
    else:
        what = f"sha {str(p.get('sha256') or '?')[:8]}"
    return os.path.basename(str(p.get("source") or "?")), what, when


def attached_facts(ev: dict) -> list[tuple[str, str, list[tuple[str, str, str, str]]]]:
    """(label, text, sources) for each measurement the reviewer attached under /external/; `sources` (on its
    last line) has one (name, file, sha, time) row per attachment it came from (evidence.json's
    `attachments` keeps the full provenance). These are the reviewer's, not computed by the tool, so the
    brief shows them apart from tool facts."""
    out: list[tuple[str, str, list[tuple[str, str, str, str]]]] = []
    prov = ev.get("attachments") or {}
    for name, node in (ev.get("external") or {}).items():
        if name in ("benchmarks", "allocations"):
            lines = [line.split(": ", 1)[1] if line.startswith(f"{name}: ") else line
                     for line in _bench_summaries(node, name)] or ["attached (not a JSON object)"]
        else:
            lines = ["attached" + (f" ({len(node)} top-level key(s))" if isinstance(node, dict) else "")]
        srcs = [(k, *_source(p)) for k, p in prov.items() if k == name or k.startswith(name + "/")]
        label = name.capitalize() if name == "benchmarks" else name
        out += [(label, line, []) for line in lines[:-1]]
        out.append((label, lines[-1] + ("" if srcs else "; provenance not recorded"), srcs))
    return out


def _source_lines(srcs: list[tuple[str, str, str, str]], indent: str) -> list[str]:
    """One aligned text row per attachment: name, file, sha (or what was removed since), time."""
    if not srcs:
        return []
    w = [min(max(len(s[i]) for s in srcs), 32) for i in range(2)]
    return [f"{indent}{k:<{w[0]}}  {f:<{w[1]}}  {when}  {what}" for k, f, what, when in srcs]


def tool_facts(ev: dict, final: dict | None = None) -> list[tuple[str, str]]:
    """(label, text) pairs computed from evidence only; nothing here passes through a model."""
    facts: list[tuple[str, str]] = []
    ch, api, docs, tests = ev["churn"], ev["api"], ev["docs"], ev["tests"]
    c = api["counts"]

    facts.append(("Churn", f"{ch['net_new_code_lines']} net new code lines, {ch['net_deleted_code_lines']} net deleted; "
                           f"{ch['moved_code_lines']} moved, {ch['whitespace_only_lines']} whitespace-only, "
                           f"{ch['comment_lines_added']} comment lines added"
                           + (f", {ch['docstring_lines_added']} docstring" if ch.get("docstring_lines_added") else "")
                           + (f", {ch['prose_lines_added']} prose/data (docs, config)" if ch.get("prose_lines_added")
                              else "")))
    bits = [f"public: {c['public_removed']} removed, {c['public_changed']} changed, {c['public_added']} added",
            f"internal: {c['internal_removed']} removed, {c['internal_changed']} changed, {c['internal_added']} added"]
    if api["exports_added"] or api["exports_removed"]:
        bits.append("exports " + " ".join(["+" + n for n in api["exports_added"]] + ["−" + n for n in api["exports_removed"]]))
    if c["struct_layouts_changed"]:
        bits.append(f"{c['struct_layouts_changed']} struct layout(s) changed")
    if api["extension_points_added"]:
        bits.append(f"{len(api['extension_points_added'])} new abstract type/generic function")
    facts.append(("API (static)", "; ".join(bits)))

    undoc = docs["new_public_without_docstring"]
    facts.append(("Docs", f"{len(undoc)} new public name(s) without a docstring"
                  + (f" ({', '.join(u['name'] for u in undoc[:5])})" if undoc else "")
                  + f"; {docs['new_internal_without_docstring']['count']} new internal without; "
                  f"{len(docs['manual_pages_changed'])} manual page(s) changed"))

    a = tests["assertions"]
    bits = [f"assertions +{a['added']} −{a['removed']}" + (f" ({a['moved']} moved or re-indented)" if a.get("moved") else ""),
            f"{len(tests['test_files_changed'])} test file(s) changed"]
    if tests["code_changed_without_test_change"]:
        bits.append("code changed with no test change")
    if tests["new_test_files_not_referenced"]:
        bits.append("new test file(s) not referenced by any runner: " + ", ".join(tests["new_test_files_not_referenced"]))
    if tests["allocation_bounds_changed"]:
        bits.append("test/allocations.jl bounds edited")
    facts.append(("Tests", "; ".join(bits)))

    if "coverage" in ev:
        cov = ev["coverage"]
        pct = cov["changed_line_coverage"]
        facts.append(("Coverage", "no changed line was instrumented" if pct is None else
                      f"{pct:.0%} of {cov['changed_lines_instrumented']} instrumented changed lines "
                      f"({', '.join(cov['sources'])})"))
    if "checks" in ev:
        chk = ev["checks"]
        cfg = chk["configs"]
        compared = "new_failed_jobs" in chk

        def jobs_text(names: list[str]) -> str:
            return names[0] if len(names) == 1 else f"{len(names)} jobs"

        def label(k: str, v: str) -> str:
            j = (chk.get("jobs") or {}).get(k) or {}
            if v in ("pending", "cancelled") and len(j) > 1:
                return f"{k} ({', '.join(f'{n} {r}' for r, n in sorted(j.items()))})"
            if v not in ("fail", "mixed"):
                return k
            bits = []
            total, bad = sum(j.values()), j.get("fail", 0) + j.get("mixed", 0)
            names = (chk.get("failed_jobs") or {}).get(k) or []
            if total > 1 and bad < total:
                bits.append(f"{bad} of {total} jobs" + (f": {names[0]}" if len(names) == 1 else ""))
            if compared:
                # Job by job: another job of the configuration failing on the base says nothing about this one.
                new = chk["new_failed_jobs"].get(k) or []
                old = chk["failed_jobs_on_base_too"].get(k) or []
                unknown = chk["failed_jobs_without_base_result"].get(k) or []
                if new:
                    bits.append(f"NEW: {jobs_text(new)} pass{'es' if len(new) == 1 else ''} on base")
                if old and not new and not unknown:
                    bits.append("also fails on base")
                elif old:
                    bits.append(f"also failing on base: {jobs_text(old)}")
                if unknown:
                    bits.append(f"no base result for {jobs_text(unknown)}"
                                + ("; different jobs fail on base" if (chk.get("configs_on_base") or {}).get(k)
                                   in ("fail", "mixed") and not old else ""))
            elif k in (chk.get("new_failures") or []):          # evidence from before the per-job comparison
                bits.append("NEW: passes on base")
            elif k in (chk.get("failing_on_base_too") or []):
                bits.append("also fails on base")
            return k + (f" ({'; '.join(bits)})" if bits else "")
        groups = {}
        for k, v in cfg.items():
            groups.setdefault(v, []).append(label(k, v))
        text = "; ".join(f"{v}: {', '.join(ks)}" for v, ks in sorted(groups.items(), key=lambda kv: kv[0] != "fail"))
        other: dict[str, list[str]] = {}
        for name, r in (chk.get("other") or {}).items():
            if r in ("fail", "mixed", "pending"):
                tag = (" (NEW: passes on base)" if name in (chk.get("other_new_failures") or []) else
                       " (also fails on base)" if name in (chk.get("other_failing_on_base_too") or []) else "")
                other.setdefault(r, []).append(name + tag)
        if other:
            text += "; other checks (in no configuration): " + "; ".join(
                f"{r}: {', '.join(other[r])}" for r in ("fail", "mixed", "pending") if r in other)
        if ev["checks"].get("commit_is_reviewed_head") is False:
            text += f"  [results are for {ev['checks']['commit'][:9]}, which is NOT the reviewed head]"
        facts.append(("CI", text))

    fams = [f for f in ev["backends"]["families"] if f["untouched_siblings"]]
    if fams:
        facts.append(("Backends", "; ".join(
            f"{f['family']}: touched {', '.join(_trim(p) for p in f['touched'])}, "
            f"not {', '.join(_trim(p) for p in f['untouched_siblings'])}" for f in fams)))
    if ev["duplication"]:
        d = ev["duplication"]
        vend = sum(x["differs_only_by_vendor_name"] for x in d)
        facts.append(("Duplication", f"{len(d)} added block(s) duplicate existing code"
                      + (f", {vend} differing only by vendor name" if vend else "")
                      + f"; largest {d[0]['file']}:{d[0]['lines'][0]}-{d[0]['lines'][1]}"))
    if ev.get("project"):
        facts.append(("Project.toml", ", ".join(k for k in ev["project"])))

    fs = ev["flag_summary"]
    flag_txt = f"{fs['address']} to address, {fs['info']} informational"
    if final is not None and fs["address"]:
        fd = final["flag_dispositions"]
        flag_txt += f"; reviewer called {fd['real']} real, {fd['benign']} benign"
    facts.append(("Flags", flag_txt))
    if ev["not_collected"]:
        facts.append(("Not collected", ", ".join(n["what"] for n in ev["not_collected"])))
    return facts


def evidence_overview(ev: dict) -> str:
    t = ev["diff"]["totals"]
    lines = [f"{_short(ev['repo']['base'])} → {_short(ev['repo']['head'])} · {t['files']} files · "
             f"+{t['added']} −{t['removed']} ({_areas(ev)})"]
    lines += [f"  {label:<14} {text}" for label, text in tool_facts(ev)]
    att = attached_facts(ev)
    if att:
        lines.append("  attached by the reviewer (not computed):")
        for label, text, srcs in att:
            lines.append(f"    {label:<12} {text}")
            lines += _source_lines(srcs, " " * 19)
    addr = [f for f in ev["flags"] if f["level"] == "address"]
    if addr:
        lines.append("  flags to address:")
        lines += [f"    {f['id']:<4} {f['pattern']}  {f['file']}:{f['line']}" for f in addr]
    return "\n".join(lines)


def _basis(entry: dict) -> str:
    """What the verdict rests on: M measured, T traced, i inferred only."""
    bases = {c["basis"] for c in entry.get("claims", []) or []}
    solid = "+".join(letter for name, letter in (("measured", "M"), ("traced", "T")) if name in bases)
    return solid or ("i" if "inferred" in bases else "-")


def _clip(text: str, n: int = 320) -> str:
    return text if len(text) <= n else text[:n - 1].rstrip() + "…"


def _sorted_categories(final: dict) -> list[tuple[dict, dict]]:
    cats = config.categories()
    order = {c["id"]: i for i, c in enumerate(cats)}
    by_id = {c["id"]: c for c in cats}
    return [(by_id[cid], final["categories"][cid]) for cid in
            sorted(final["categories"], key=lambda cid: (SEVERITY[final["categories"][cid]["verdict"]], order[cid]))]


def _tally(final: dict) -> str:
    t = final["tally"]
    return " · ".join(f"{t[v]} {LABEL[v].lower()}" for v in ("fail", "concern", "unverified", "pass", "na") if t[v])


def _file_rows(ev: dict) -> tuple[list[dict], str | None]:
    files = sorted(ev["diff"]["files"], key=lambda f: (AREA_ORDER.index(f["area"]), f["path"]))
    shown = files[:80]
    rest = files[80:]
    more = None
    if rest:
        more = f"… and {len(rest)} more file(s): +{sum(f['added'] for f in rest)} −{sum(f['removed'] for f in rest)}"
    return shown, more


DECIDE_MAX = 3
EXPLAIN_SHOWN = 3
SEV_LABEL = {"blocker": "BLOCKER", "should-fix": "SHOULD-FIX", "nit": "nit"}


def brief(final: dict, ev: dict, fmt: str = "text", nits: bool = False, verbose: bool = False) -> str:
    return _brief_md(final, ev) if fmt == "md" else _brief_text(final, ev, nits=nits, verbose=verbose)


def _titles() -> dict:
    return {c["id"]: c["title"] for c in config.categories()}


def _raised_by(f: dict, independent: bool = False) -> str:
    """Which categories raised a finding, split by severity when the reviewers disagreed on it. Only when
    the categories were reviewed by separate reviewers (`reviewer.independent`) is agreement between them
    called independent: one reviewer writing every fragment agrees with itself."""
    titles = _titles()
    order = {c["id"]: i for i, c in enumerate(config.categories())}
    # A category is named once, at the worst severity among its claims in this finding.
    worst: dict[str, str] = {}
    for c in f["claims"]:
        have = worst.get(c["category"])
        if have is None or config.SEVERITIES.index(c["severity"]) < config.SEVERITIES.index(have):
            worst[c["category"]] = c["severity"]
    by_sev: dict[str, list[str]] = {}
    for cid in sorted(worst, key=order.get):
        by_sev.setdefault(worst[cid], []).append(titles[cid])
    if len(by_sev) == 1:
        names = next(iter(by_sev.values()))
        lead = ("raised by " if len(names) == 1 else f"raised independently by {len(names)} reviewers: "
                if independent else f"raised by {len(names)} categories: ")
        return lead + ", ".join(names)
    return "raised by " + "; ".join(f"{', '.join(n)} ({sev})" for sev, n in
                                    sorted(by_sev.items(), key=lambda kv: config.SEVERITIES.index(kv[0])))


def _independent(final: dict | None) -> bool:
    return bool(((final or {}).get("reviewer") or {}).get("independent"))


def _locs(f: dict) -> str:
    return ", ".join(f"{r['file']}:{r['lines'][0]}" + (f"-{r['lines'][1]}" if r["lines"][1] != r["lines"][0] else "")
                     + (" (base)" if r["side"] == "base" else "") for r in f["read"])


def _major_minor(final: dict) -> tuple[list[dict], list[dict]]:
    fs = final.get("findings", [])
    return [f for f in fs if f["severity"] != "nit"], [f for f in fs if f["severity"] == "nit"]


def _decide_header(final: dict) -> str:
    major, minor = _major_minor(final)
    counts = {s: sum(f["severity"] == s for f in final.get("findings", [])) for s in config.SEVERITIES}
    bits = [f"{counts['blocker']} blocker" + ("s" if counts["blocker"] != 1 else ""), f"{counts['should-fix']} should-fix",
            f"{counts['nit']} nit" + ("s" if counts["nit"] != 1 else "")]
    if major:
        n = final["read_these_lines"]
        bits.append(f"{n} lines to read" if n else "no code to read: they rest on measurements")
    return " · ".join(bits)


def _unmeasured(final: dict, ev: dict) -> tuple[list[str], list[str]]:
    """Categories that are `unverified` only because usable evidence is missing,
    and raised nothing: one line for all of them says as much as one line each."""
    from .validate import usable_evidence
    ids, needs = [], []
    for cat in config.categories():
        e = final["categories"][cat["id"]]
        req = cat["pass_requires_evidence"]
        if e["verdict"] != "unverified" or not req or any(usable_evidence(ev, p) for p in req):
            continue
        if any(c.get("problem") for c in e.get("claims", []) or []):
            continue
        ids.append(cat["id"])
        needs += [p for p in req if p not in needs]
    return ids, needs


def _numbers(final: dict) -> dict[str, int]:
    """Finding id -> the number the brief shows it under."""
    from .answers import finding_numbers
    return finding_numbers(final)


def _open_questions(final: dict) -> list[dict]:
    return [q for q in final.get("questions", []) if not q["answered"]]


def _depends(final: dict, f: dict) -> list[str]:
    return [q["ref"] for q in _open_questions(final) if f["id"] in q["findings"]]


def _answers_line(final: dict) -> str | None:
    ans = final.get("answers") or []
    if not ans:
        return None
    return "applied " + ", ".join(f"{a['id']} ({a['question'] or 'feedback'} → {len(a['applies_to'])} "
                                  f"categor{'y' if len(a['applies_to']) == 1 else 'ies'})" for a in ans)


def _changes_line(final: dict) -> str | None:
    ch = final.get("verdict_changes") or []
    if not ch:
        return None
    titles = _titles()
    return ", ".join(f"{titles[c['category']]} {LABEL[c['before']].lower()} → {LABEL[c['after']].lower()}" for c in ch)


def _holds_on(final: dict | None, f: dict | None) -> list[dict]:
    """The maintainer's holds on finding `f` (or on the whole review, for f=None)."""
    if not final or not final.get("holds"):
        return []
    from . import answers as answers_mod
    held = answers_mod.held_findings(final["holds"], _numbers(final))
    return held.get("*" if f is None else f["id"], [])


def _hold_text(h: dict) -> str:
    return f"ON HOLD until {h['until']}" + (f" [watch: {h['watch']}]" if h.get("watch") else "")


def _stale_holds(final: dict | None) -> list[str]:
    """Holds whose finding is no longer in the brief (`submit` found no finding matching the one each was
    placed on): the maintainer must say which finding they now mean."""
    return [f"hold {h['id']} ({h['until']}): {h['stale']}" for h in (final or {}).get("holds") or [] if h.get("stale")]


def _unverified(f: dict) -> str:
    """Why a finding's severity is not verified, or "" if it is."""
    if f["basis"] == "supported":
        return ""
    lower = f.get("supported_severity")
    return (f"{f['severity']} inferred only: not verified; the measured or traced claims are {lower}" if lower
            else "inferred only: not verified")


def _finding_lines(n: int, f: dict, verbose: bool, final: dict | None = None) -> list[str]:
    titles = _titles()
    tag = f"  [{_unverified(f)}]" if _unverified(f) else ""
    out = [f"  {n}. {SEV_LABEL[f['severity']]:<10} {f['title']}{tag}"]
    out += [f"     {_hold_text(h)}" for h in _holds_on(final, f)]
    if f["detail"]:
        out.append(f"     {f['detail']}")
    deps = _depends(final, f) if final else []
    out.append(f"     {_raised_by(f, _independent(final))}" + (f" · depends on your answer to {', '.join(deps)}" if deps else ""))
    if f["read"]:
        out.append(f"     read {_locs(f)}")
    elif f["evidence"]:
        out.append(f"     evidence {', '.join(f['evidence'])}")
    if verbose:
        out += [f"       · {titles[c['category']]} [{c['severity']}]: {c['text']}" for c in f["claims"]]
    return out


def _verdict_rows(final: dict, ev: dict) -> tuple[list[tuple[dict, dict]], list[str], list[str]]:
    collapsed, needs = _unmeasured(final, ev)
    if len(collapsed) < 2:
        collapsed, needs = [], []
    rows = [(cat, e) for cat, e in _sorted_categories(final) if cat["id"] not in collapsed]
    return rows, collapsed, needs


def _brief_text(final: dict, ev: dict, nits: bool = False, verbose: bool = False) -> str:
    t = ev["diff"]["totals"]
    rev = final["reviewer"]
    pr = ev.get("pr") or {}
    out = []
    if pr.get("title"):
        out += [f"PR #{pr['number']}  {pr['title']}" + (f"  ({pr['url']})" if pr.get("url") else "")]
    if final.get("summary"):
        out += textwrap.wrap(final["summary"], 100, initial_indent="  ", subsequent_indent="  ") + [""]
    out += [
        f"REVIEW  {final['title']}",
        f"  {_short(ev['repo']['base'])} → {_short(ev['repo']['head'])} · {t['files']} files · +{t['added']} −{t['removed']} ({_areas(ev)})",
        f"  intent: {final['intent']}",
        f"  reviewer: {rev['harness']} / {rev['model']}",
    ]
    if _answers_line(final):
        out.append(f"  answers: {_answers_line(final)}")
    out += [f"  review {_hold_text(h)}" for h in _holds_on(final, None)]
    out += [f"  WARNING: {w}" for w in final["warnings"] + _stale_holds(final)]
    major, minor = _major_minor(final)
    out += ["", f"DECIDE  {_decide_header(final)}"]
    if not major:
        out.append("  Nothing above a nit was found.")
    for n, f in enumerate(major[:DECIDE_MAX], 1):
        out += _finding_lines(n, f, verbose, final)

    titles = _titles()
    nums = _numbers(final)
    open_q = _open_questions(final)
    if open_q:
        out += ["", f"QUESTIONS FOR YOU  (answer in answers.toml: `review.py questions --write`, then `review.py rerun`)"]
        for q in open_q:
            hangs = ", ".join(str(nums[i]) for i in q["findings"] if i in nums)
            out.append(f"  {q['ref']:<16} {q['text']}")
            tail = (f"finding {hangs}" if hangs else "") + (" · " if hangs and q["why"] else "") + (q["why"] or "")
            if tail:
                out.append(f"  {'':<16} ({tail})")
    asked = final.get("explained", [])
    if asked:
        out += ["", "YOU MIGHT ASK"]
        for e in asked if verbose else asked[:EXPLAIN_SHOWN]:
            out += [f"  Q: {e['question']}", f"  A: {e['answer']}  ({titles[e['category']]})"]
        if not verbose and len(asked) > EXPLAIN_SHOWN:
            out.append(f"  {len(asked) - EXPLAIN_SHOWN} more (`review.py render --verbose`)")
    rows, collapsed, needs = _verdict_rows(final, ev)
    out += ["", f"VERDICTS  {_tally(final)}      (basis: M measured, T traced in code, i inferred only)"]
    for cat, entry in rows:
        out.append(f"  {LABEL[entry['verdict']]:<10} {cat['title']:<13} {_basis(entry):<4} {entry['summary']}")
    if collapsed:
        out.append(f"  {'UNMEASURED':<10} {', '.join(titles[c] for c in collapsed)}. "
                   f"A verdict needs usable evidence under {', '.join(needs)}")
    if _changes_line(final):
        out.append(f"  since your answers: {_changes_line(final)}")
    if major[DECIDE_MAX:]:
        out += ["", "OTHER FINDINGS"]
        for n, f in enumerate(major[DECIDE_MAX:], DECIDE_MAX + 1):
            out += _finding_lines(n, f, verbose, final)
    if minor:
        if nits:
            out += ["", "NITS"]
            for n, f in enumerate(minor, len(major) + 1):
                out += _finding_lines(n, f, verbose, final)
        else:
            out += ["", f"NITS  {len(minor)} not shown (`review.py render --nits`)"]
    out += ["", "TOOL FACTS  (computed, not from the reviewer)"]
    out += [f"  {label:<14} {text}" for label, text in tool_facts(ev, final)]
    if attached_facts(ev):
        out += ["", "ATTACHED BY THE REVIEWER  (measurements supplied during the review, not computed by the tool)"]
        for label, text, srcs in attached_facts(ev):
            out.append(f"  {label:<14} {text}")
            out += _source_lines(srcs, " " * 19)
    out += ["", "FILES"]
    rows_, more = _file_rows(ev)
    for f in rows_:
        tag = {"A": " new", "D": " deleted", "R": f" renamed from {f.get('old_path')}"}.get(f["status"], "")
        out.append(f"  +{f['added']:<5} −{f['removed']:<5} {f['path']}{tag}")
    if more:
        out.append(f"  {more}")
    return "\n".join(out)


_CODE_SPAN = re.compile(r"(`+)(.+?)\1", re.S)


def _md_escape(text) -> str:
    """Escape `<` so GitHub does not read it as HTML, except inside code spans, where it is shown literally
    (and `&lt;` would be too)."""
    text, out, pos = str(text), [], 0
    for m in _CODE_SPAN.finditer(text):
        out += [text[pos:m.start()].replace("<", "&lt;"), m.group(0)]
        pos = m.end()
    return "".join(out) + text[pos:].replace("<", "&lt;")


def _finding_md(n: int, f: dict, final: dict | None = None) -> list[str]:
    titles = _titles()
    esc = _md_escape
    tag = f" *({_unverified(f)})*" if _unverified(f) else ""
    out = [f"{n}. **{SEV_LABEL[f['severity']]}** {esc(f['title'])}{tag}  "]
    out += [f"   **{esc(_hold_text(h))}**  " for h in _holds_on(final, f)]
    if f["detail"]:
        out.append(f"   {esc(f['detail'])}  ")
    deps = _depends(final, f) if final else []
    out.append(f"   *{_raised_by(f, _independent(final))}*" + (f" · depends on your answer to {', '.join(deps)}" if deps else "")
               + ("  " if f["read"] or f["evidence"] else ""))
    if f["read"]:
        out.append("   Read: " + ", ".join(f"`{loc}`" for loc in _locs(f).split(", ")))
    elif f["evidence"]:
        out.append("   Evidence: " + ", ".join(f"`{p}`" for p in f["evidence"]))
    out += ["", "   <details><summary>What each reviewer said</summary>", ""]
    out += [f"   - **{titles[c['category']]}** ({c['severity']}): {esc(c['text'])}" for c in f["claims"]]
    out += ["", "   </details>", ""]
    return out


def _brief_md(final: dict, ev: dict) -> str:
    t = ev["diff"]["totals"]
    rev = final["reviewer"]
    esc = lambda s: str(s).replace("|", "\\|")
    pr = ev.get("pr") or {}
    out = []
    if pr.get("title"):
        num = f"[#{pr['number']}]({pr['url']})" if pr.get("url") else f"#{pr['number']}"
        out += [f"# {esc(pr['title'])} ({num})", ""]
    if final.get("summary"):
        out += [esc(final["summary"]), ""]
    out += [
        f"## Review: {final['title']}",
        "",
        f"`{_short(ev['repo']['base'])}` → `{_short(ev['repo']['head'])}` · {t['files']} files · "
        f"**+{t['added']} −{t['removed']}** ({_areas(ev)})  ",
        f"**Intent:** {final['intent']}  ",
        f"**Reviewer:** {rev['harness']} / {rev['model']} · **Verdicts:** {_tally(final)}",
    ]
    if _answers_line(final):
        out[-1] += "  "
        out.append(f"**Answers:** {_answers_line(final)}")
    out += [f"\n> **Warning:** {w}" for w in final["warnings"] + _stale_holds(final)]
    out += [f"\n> **Review {esc(_hold_text(h))}**" for h in _holds_on(final, None)]
    major, minor = _major_minor(final)
    out += ["", f"### Decide ({_decide_header(final)})", ""]
    if not major:
        out += ["Nothing above a nit was found.", ""]
    for n, f in enumerate(major[:DECIDE_MAX], 1):
        out += _finding_md(n, f, final)

    titles = _titles()
    nums = _numbers(final)
    open_q = _open_questions(final)
    if open_q:
        out += ["### Questions for you", "",
                "Answer in `answers.toml` (`review.py questions --write` adds stubs), then run `review.py rerun`.", ""]
        for q in open_q:
            hangs = ", ".join(str(nums[i]) for i in q["findings"] if i in nums)
            tail = (f"finding {hangs}" if hangs else "") + (" · " if hangs and q["why"] else "") + (q["why"] or "")
            out.append(f"- `{q['ref']}` {q['text']}" + (f"  \n  *{tail}*" if tail else ""))
        out.append("")
    asked = [f"- **{e['question']}**  \n  {e['answer']} *({titles[e['category']]})*"
             for e in final.get("explained", [])]
    if asked:
        out += ["### You might ask", "", *asked[:EXPLAIN_SHOWN]]
        if len(asked) > EXPLAIN_SHOWN:
            out += ["", f"<details><summary>More explanations ({len(asked) - EXPLAIN_SHOWN})</summary>", "",
                    *asked[EXPLAIN_SHOWN:], "", "</details>"]
        out.append("")
    rows, collapsed, needs = _verdict_rows(final, ev)
    out += ["### Verdicts", "", "| Verdict | Category | Basis | Summary |", "|:--|:--|:--|:--|"]
    basis_names = {"M": "measured", "T": "traced", "M+T": "measured + traced", "i": "inferred only", "-": "none"}
    for cat, entry in rows:
        v = LABEL[entry["verdict"]]
        v = f"**{v}**" if entry["verdict"] in ("fail", "concern", "unverified") else v
        out.append(f"| {v} | {cat['title']} | {basis_names[_basis(entry)]} | {esc(entry['summary'])} |")
    if collapsed:
        out.append(f"| unmeasured | {', '.join(titles[c] for c in collapsed)} | – | Nothing raised. A verdict needs "
                   f"usable evidence under {', '.join('`' + n + '`' for n in needs)} |")
    if _changes_line(final):
        out += ["", f"**Since your answers:** {_changes_line(final)}"]
    if major[DECIDE_MAX:]:
        out += ["", "### Other findings", ""]
        for n, f in enumerate(major[DECIDE_MAX:], DECIDE_MAX + 1):
            out += _finding_md(n, f, final)
    if minor:
        out += ["", f"<details><summary>Nits ({len(minor)})</summary>", ""]
        for n, f in enumerate(minor, len(major) + 1):
            out += _finding_md(n, f, final)
        out += ["</details>"]
    out += ["", "### Tool facts (computed, not from the reviewer)", ""]
    out += [f"- **{label}:** {text}" for label, text in tool_facts(ev, final)]
    if attached_facts(ev):
        out += ["", "### Attached by the reviewer (not computed by the tool)", ""]
        for label, text, srcs in attached_facts(ev):
            out.append(f"- **{label}:** {text}")
            out += [f"  - `{k}`: `{f}`, {when}, {what}" for k, f, what, when in srcs]
    rows_, more = _file_rows(ev)
    out += ["", f"<details><summary>Files ({t['files']})</summary>", "", "| + | − | File |", "|--:|--:|:--|"]
    for f in rows_:
        tag = {"A": " (new)", "D": " (deleted)", "R": f" (renamed from `{f.get('old_path')}`)"}.get(f["status"], "")
        out.append(f"| {f['added']} | {f['removed']} | `{f['path']}`{tag} |")
    if more:
        out.append(f"| | | {more} |")
    out += ["", "</details>"]
    return "\n".join(out)
