"""Per-category task prompts, and assembly of per-category fragments into a report."""
from __future__ import annotations

import json
import os
import re

from . import config
from .collect import resolve_pointer

SECTION_MAX = 7000
FINDINGS_FILE = "_findings.json"


def _section(ev: dict, pointer: str) -> str:
    try:
        val = resolve_pointer(ev, pointer)
    except KeyError:
        return f"### {pointer}\n(not collected)\n"
    text = json.dumps(val, indent=1, ensure_ascii=False)
    if len(text) > SECTION_MAX:
        text = text[:SECTION_MAX] + f"\n… truncated; read the rest in evidence.json at {pointer}"
    return f"### {pointer}\n```json\n{text}\n```\n"


def task_prompt(cat_id: str, ev: dict, out_dir: str = "review/out") -> str:
    cats = {c["id"]: c for c in config.categories()}
    if cat_id not in cats:
        raise ValueError(f"unknown category {cat_id!r}; known: {', '.join(cats)}")
    cat = cats[cat_id]
    with open(config.rubric_path(cat_id), encoding="utf-8") as fh:
        rubric = fh.read().strip()
    # The task already has a title and states the question; drop the rubric's own.
    rubric = re.sub(r"\A# .*\n+(?:[^\n#|-].*\n)*\n*", "", rubric, count=1)
    rubric = re.sub(r"^## ", "### ", rubric, flags=re.M)
    base, head = ev["repo"]["base"], ev["repo"]["head"]
    diff_cmd = f"git diff {base[:12]}" + ("" if head == "WORKTREE" else f" {head[:12]}")
    flags = [f for f in ev["flags"] if cat_id in f["categories"]]
    address = [f for f in flags if f["level"] == "address"]
    needs = cat["pass_requires_evidence"]

    out = [
        f"# Review task: {cat['title']}",
        "",
        f"**Question:** {cat['question']}",
        "",
        "You are reviewing one category of one change to Dagger.jl. Answer only this category's question. "
        "Your job is to find the reasons this change should NOT pass; a pass is what is left when you looked "
        "properly and found none. Do not edit any code.",
        "",
        f"The change: `{diff_cmd}`. Read every hunk that bears on this category, and as much surrounding code "
        "as you need to understand what it does. The maintainer will not read the diff; you are reading it for him.",
        "",
        "## Rules",
        "",
        "- Every claim has a basis. `measured`: it is in the evidence below, and you cite it by JSON pointer. "
        "`traced`: you read it in the code, and you cite file, line range and a verbatim quote from those lines. "
        "`inferred`: anything else. An inferred claim can inform, but cannot support a verdict.",
        "- `pass`, `concern`, `fail` and `na` each need at least one measured or traced claim. "
        "If you cannot support a verdict, the verdict is `unverified`, and the summary says what is missing. "
        "`unverified` is a correct answer; a guessed `pass` is the worst possible answer.",
    ]
    if needs:
        out.append(f"- `pass` in this category additionally requires a measured claim citing evidence under "
                   f"{' or '.join('`' + n + '`' for n in needs)}. If that was not collected, do not pass.")
    out += [
        "- Mark each claim that states something wrong with the change with `\"problem\": true` and a `severity`:",
        "  - `blocker`: the change must not merge as it is (wrong results, a crash or hang, a broken user, a "
        "regression the rubric calls a `fail`).",
        "  - `should-fix`: the change can merge only once this is fixed or the maintainer knowingly accepts it "
        "(the rubric's `concern`).",
        "  - `nit`: worth one sentence to the author; it does not change the verdict.",
        "- The worst severity among your measured or traced problem claims *is* the verdict: any `blocker` makes it "
        "`fail`, else any `should-fix` makes it `concern`, else it is `pass`. So choose each severity from the rubric "
        "and what the problem costs a user, then let the verdict follow; a category with only nits passes. "
        "Do not inflate: a maintainer who is sent five should-fix items for a 20-line change stops reading.",
        "- Report what *this change* gets wrong. A weakness that already existed in the base tree, or one the "
        "change merely fails to fix, is at most a `nit`, and say that it predates the change.",
        "- The lines cited by problem claims become the maintainer's reading list, so cite exactly the lines he "
        "should look at, keep ranges tight, and write the claim so it makes sense on its own.",
        "- The summary is one line, at most 200 characters, stating the impact on this category in plain words. "
        "No hedging, no restating the question.",
        "- Optionally add `explain`: at most two questions the maintainer is likely to ask about this change that "
        "your reading answers (\"Why is this needed?\", \"Why doesn't the existing X already handle this?\", "
        "\"Why here rather than in Y?\"), each answered in two or three plain sentences and backed by the indices "
        "of your measured or traced claims. Answer what a reader of the PR would wonder, not what the rubric asks."
        + (" As the Necessity reviewer, always answer \"Why is this needed?\", including, if the PR description "
           "does not make it obvious, why the existing code does not already cover the case." if cat_id == "necessity" else ""),
        "",
        "## Rubric",
        "",
        rubric,
        "",
        "## Evidence",
        "",
        "Collected mechanically; trust it over your own impression, and say so in a claim if you think it is wrong.",
        "",
    ]
    out += [_section(ev, p) for p in cat["evidence"]]
    if flags:
        out += ["### Flags for this category", ""]
        if address:
            out.append("You must disposition each `address` flag below as `real` or `benign`, with a note. "
                       "A `real` flag means this category cannot pass.")
            out.append("")
        for f in flags:
            out.append(f"- **{f['id']}** [{f['level']}] `{f['pattern']}` at `{f['file']}:{f['line']}`: `{f['text']}`  \n  {f['note']}")
        out.append("")
    hidden = ev["flag_summary"].get("not_listed") or {}
    if hidden:
        out.append(f"(More hits than listed for: {', '.join(f'{k} +{v}' for k, v in hidden.items())}.)\n")
    if ev["not_collected"]:
        out += ["### Not collected", ""]
        out += [f"- `{n['what']}`: {n['why']}" for n in ev["not_collected"]]
        out.append("")

    example = {
        "verdict": "concern",
        "summary": "One line: the impact on this category.",
        "claims": [
            {"text": "What the evidence shows.", "basis": "measured", "evidence": ["/pointer/into/evidence"]},
            {"text": "What is wrong, where, and why it matters.", "basis": "traced", "problem": True, "severity": "should-fix",
             "cites": [{"file": "src/example.jl", "lines": [120, 134], "quote": "text copied from those lines"}]},
        ],
        "explain": [{"question": "Why is this needed?", "answer": "Two or three plain sentences.", "claims": [0, 1]}],
        "flags": [{"id": "F1", "disposition": "benign", "note": "why"}],
    }
    out += [
        "## Output",
        "",
        f"Write `{out_dir}/fragments/{cat_id}.json` with exactly this shape "
        "(`explain` is optional; `flags` only if this category has `address` flags; add `\"side\": \"base\"` "
        "to cite removed code):",
        "",
        "```json",
        json.dumps(example, indent=1),
        "```",
    ]
    return "\n".join(out)


def assemble(frag_dir: str, ev: dict) -> dict:
    """Combine fragments/<category>.json and fragments/_meta.json into one report."""
    meta_path = os.path.join(frag_dir, "_meta.json")
    meta = {}
    if os.path.isfile(meta_path):
        with open(meta_path, encoding="utf-8") as fh:
            meta = json.load(fh)
    report = {
        "schema_version": config.SCHEMA_VERSION,
        "evidence_id": ev["evidence_id"],
        "title": meta.get("title"),
        "intent": meta.get("intent"),
        "reviewer": meta.get("reviewer"),
        "categories": {},
    }
    findings_path = os.path.join(frag_dir, FINDINGS_FILE)
    if os.path.isfile(findings_path):
        with open(findings_path, encoding="utf-8") as fh:
            try:
                data = json.load(fh)
            except json.JSONDecodeError as err:
                raise ValueError(f"{findings_path} is not valid JSON: {err}") from None
        report["findings"] = data.get("findings") if isinstance(data, dict) else data
    for cat in config.categories():
        path = os.path.join(frag_dir, f"{cat['id']}.json")
        if os.path.isfile(path):
            with open(path, encoding="utf-8") as fh:
                try:
                    report["categories"][cat["id"]] = json.load(fh)
                except json.JSONDecodeError as err:
                    raise ValueError(f"{path} is not valid JSON: {err}") from None
    return report


def findings_prompt(report: dict, out_dir: str = "review/out") -> str:
    """Instructions for consolidating problem claims into findings, with every claim listed."""
    from .validate import problem_claims
    titles = {c["id"]: c["title"] for c in config.categories()}
    problems = problem_claims(report.get("categories") or {})
    out = [
        "# Consolidate findings",
        "",
        "Each category was reviewed independently, so one defect is often reported by several categories, "
        "each from its own angle. The maintainer should read each defect once. Group the problem claims "
        "below into findings and write them to "
        f"`{out_dir}/fragments/{FINDINGS_FILE}`.",
        "",
        "## Rules",
        "",
        "- Put claims in one finding when fixing one thing would resolve all of them (one root cause). "
        "Claims that merely cite the same lines are not the same finding: a type instability and a wrong "
        "result in one function are two findings.",
        "- Every problem claim goes in exactly one finding. Do not drop a claim because you disagree with it, "
        "and do not change any severity or verdict: those belong to the category reviewers. A finding's "
        "severity is computed as the worst of its claims.",
        "- `title`: one line, at most 160 characters, naming the defect in plain words so it reads on its "
        "own (\"NoAliasing copies are never freed by region teardown\"), not the category it came from.",
        "- `detail` (optional, at most 600 characters): the consequence and, if obvious, the fix. "
        "No new claims: say only what the member claims support.",
        "",
        f"## Problem claims ({len(problems)})",
        "",
    ]
    for ref, cid, claim in sorted(problems, key=lambda p: [(c["file"], c["lines"][0]) for c in p[2].get("cites") or []] or [("~", 0)]):
        cites = ", ".join(f"{c['file']}:{c['lines'][0]}-{c['lines'][1]}" for c in claim.get("cites") or [])
        ev_ = ", ".join(claim.get("evidence") or [])
        out.append(f"- **{ref}** [{claim.get('severity')}, {titles[cid]}, {claim.get('basis')}] {claim.get('text')}"
                   + (f"  \n  cites {cites}" if cites else "") + (f"  \n  evidence {ev_}" if ev_ else ""))
    skeleton = {"findings": [{"id": f"F{i + 1}", "title": "…", "detail": "", "claims": [ref]}
                             for i, (ref, _, _) in enumerate(problems)]}
    out += [
        "",
        "## Output",
        "",
        "Start from this skeleton (one finding per claim, listed in category order), merge, and fill in the titles:",
        "",
        "```json",
        json.dumps(skeleton, indent=1, ensure_ascii=False),
        "```",
    ]
    return "\n".join(out)
