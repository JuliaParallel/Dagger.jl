"""Renders the brief: verdicts from the reviewer, facts from the tool."""
from __future__ import annotations

from . import config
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
    """Understands the summary.json written by benchmark/ci.jl; anything else is just reported as attached."""
    if not isinstance(node, dict):
        return []
    if "regressions" in node and "improvements" in node:
        parts = [f"{len(node.get(k, []))} {label}" for k, label in
                 (("regressions", "regressions"), ("improvements", "improvements"),
                  ("within_noise", "within noise"), ("insufficient", "inconclusive"))]
        worst = sorted(node.get("regressions", []), key=lambda e: -float(e.get("ratio", 0)))[:3]
        tail = "; worst: " + ", ".join(f"{e.get('name')} [{e.get('metric')}] ×{float(e.get('ratio', 0)):.2f}" for e in worst) if worst else ""
        return [f"{prefix}: " + ", ".join(parts) + tail]
    out = []
    for k, v in node.items():
        out += _bench_summaries(v, f"{prefix}/{k}")
    return out or [f"{prefix}: attached (format not recognized by the renderer)"]


def tool_facts(ev: dict, final: dict | None = None) -> list[tuple[str, str]]:
    """(label, text) pairs computed from evidence only; nothing here passes through a model."""
    facts: list[tuple[str, str]] = []
    ch, api, docs, tests = ev["churn"], ev["api"], ev["docs"], ev["tests"]
    c = api["counts"]

    facts.append(("Churn", f"{ch['net_new_code_lines']} net new code lines, {ch['net_deleted_code_lines']} net deleted; "
                           f"{ch['moved_code_lines']} moved, {ch['whitespace_only_lines']} whitespace-only, "
                           f"{ch['comment_lines_added']} comment lines added"))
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
    bits = [f"assertions +{a['added']} −{a['removed']}", f"{len(tests['test_files_changed'])} test file(s) changed"]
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
        cfg = ev["checks"]["configs"]
        groups = {}
        for k, v in cfg.items():
            groups.setdefault(v, []).append(k)
        text = "; ".join(f"{v}: {', '.join(ks)}" for v, ks in sorted(groups.items(), key=lambda kv: kv[0] != "fail"))
        if ev["checks"].get("commit_is_reviewed_head") is False:
            text += f"  [results are for {ev['checks']['commit'][:9]}, which is NOT the reviewed head]"
        facts.append(("CI", text))
    if "benchmarks" in ev.get("external", {}):
        for line in _bench_summaries(ev["external"]["benchmarks"]):
            facts.append(("Benchmarks", line.split(": ", 1)[1] if line.startswith("benchmarks: ") else line))
    others = [k for k in ev.get("external", {}) if k != "benchmarks"]
    if others:
        facts.append(("Attached", ", ".join(others)))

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


def brief(final: dict, ev: dict, fmt: str = "text") -> str:
    return _brief_md(final, ev) if fmt == "md" else _brief_text(final, ev)


def _brief_text(final: dict, ev: dict) -> str:
    t = ev["diff"]["totals"]
    rev = final["reviewer"]
    out = [
        f"REVIEW  {final['title']}",
        f"  {_short(ev['repo']['base'])} → {_short(ev['repo']['head'])} · {t['files']} files · +{t['added']} −{t['removed']} ({_areas(ev)})",
        f"  intent: {final['intent']}",
        f"  reviewer: {rev['harness']} / {rev['model']}",
    ]
    out += [f"  WARNING: {w}" for w in final["warnings"]]
    out += ["", f"VERDICTS  {_tally(final)}      (basis: M measured, T traced in code, i inferred only)"]
    for cat, entry in _sorted_categories(final):
        out.append(f"  {LABEL[entry['verdict']]:<10} {cat['title']:<13} {_basis(entry):<4} {entry['summary']}")
    if final["read_these"]:
        out += ["", f"READ THESE  ({final['read_these_lines']} lines)"]
        titles = {c["id"]: c["title"] for c in config.categories()}
        for r in final["read_these"]:
            loc = f"{r['file']}:{r['lines'][0]}-{r['lines'][1]}" + (" (base)" if r["side"] == "base" else "")
            out.append(f"  {loc}")
            out += [f"      {titles[x['category']]} [{x['severity']}]: {_clip(x['text'])}" for x in r["reasons"]]
    out += ["", "TOOL FACTS  (computed, not from the reviewer)"]
    out += [f"  {label:<14} {text}" for label, text in tool_facts(ev, final)]
    out += ["", "FILES"]
    rows, more = _file_rows(ev)
    for f in rows:
        tag = {"A": " new", "D": " deleted", "R": f" renamed from {f.get('old_path')}"}.get(f["status"], "")
        out.append(f"  +{f['added']:<5} −{f['removed']:<5} {f['path']}{tag}")
    if more:
        out.append(f"  {more}")
    return "\n".join(out)


def _brief_md(final: dict, ev: dict) -> str:
    t = ev["diff"]["totals"]
    rev = final["reviewer"]
    esc = lambda s: str(s).replace("|", "\\|")
    out = [
        f"## Review: {final['title']}",
        "",
        f"`{_short(ev['repo']['base'])}` → `{_short(ev['repo']['head'])}` · {t['files']} files · "
        f"**+{t['added']} −{t['removed']}** ({_areas(ev)})  ",
        f"**Intent:** {final['intent']}  ",
        f"**Reviewer:** {rev['harness']} / {rev['model']} · **Verdicts:** {_tally(final)}",
    ]
    out += [f"\n> **Warning:** {w}" for w in final["warnings"]]
    out += ["", "| Verdict | Category | Basis | Summary |", "|:--|:--|:--|:--|"]
    basis_names = {"M": "measured", "T": "traced", "M+T": "measured + traced", "i": "inferred only", "-": "none"}
    for cat, entry in _sorted_categories(final):
        v = LABEL[entry["verdict"]]
        v = f"**{v}**" if entry["verdict"] in ("fail", "concern", "unverified") else v
        out.append(f"| {v} | {cat['title']} | {basis_names[_basis(entry)]} | {esc(entry['summary'])} |")
    if final["read_these"]:
        titles = {c["id"]: c["title"] for c in config.categories()}
        out += ["", f"### Read these ({final['read_these_lines']} lines)", ""]
        for r in final["read_these"]:
            loc = f"`{r['file']}:{r['lines'][0]}-{r['lines'][1]}`" + (" (base)" if r["side"] == "base" else "")
            out.append(f"- {loc}")
            out += [f"  - **{titles[x['category']]}** ({x['severity']}): {_clip(x['text'], 400)}" for x in r["reasons"]]
    out += ["", "### Tool facts (computed, not from the reviewer)", ""]
    out += [f"- **{label}:** {text}" for label, text in tool_facts(ev, final)]
    rows, more = _file_rows(ev)
    out += ["", f"<details><summary>Files ({t['files']})</summary>", "", "| + | − | File |", "|--:|--:|:--|"]
    for f in rows:
        tag = {"A": " (new)", "D": " (deleted)", "R": f" (renamed from `{f.get('old_path')}`)"}.get(f["status"], "")
        out.append(f"| {f['added']} | {f['removed']} | `{f['path']}`{tag} |")
    if more:
        out.append(f"| | | {more} |")
    out += ["", "</details>"]
    return "\n".join(out)
