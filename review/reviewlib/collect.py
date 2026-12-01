"""The evidence collector: everything about a change that can be established
without judgment. No model is involved; the output is deterministic for a
given base, head and set of attachments."""
from __future__ import annotations

import collections
import datetime
import fnmatch
import getpass
import hashlib
import json
import os
import re
import subprocess
import tomllib

from . import config, julia_static as js
from .gitutil import WORKTREE, FileChange, Tree, changes, commits, git, resolve

CAP = 60            # max entries kept in any one evidence list
FLAG_CAP = 25       # max hits kept per pattern
CODE_TOPS = ("src", "ext", "lib")
ALL_TOPS = ("src", "ext", "lib", "test", "docs", "benchmark", "Project.toml", "README.md")

_ASSERT = re.compile(r"@test(_throws|_broken|_skip|_logs|_nowarn|_warn|_deprecated)?\b|@inferred\b|@test_opt\b|@test_call\b")
_TRIVIAL = {"end", "else", "begin", "try", "finally", "return", ")", "]", "}", "),", "],", "},", "end,", "end)", "\"\"\""}


def area(path: str) -> str:
    if re.match(r"(test/|lib/[^/]+/test/)", path):
        return "test"
    for prefix, name in (("src/", "src"), ("ext/", "ext"), ("lib/", "lib"), ("docs/", "docs"),
                         ("benchmark/", "benchmark"), (".github/", "ci"), (".buildkite/", "ci"), (".ci/", "ci"),
                         ("review/", "review"), (".agents/", "review"), (".claude/", "review")):
        if path.startswith(prefix):
            return name
    if path.endswith(".md"):
        return "docs"
    return "other"


def is_code_file(path: str) -> bool:
    return path.endswith(".jl") and area(path) in ("src", "ext", "lib")


def _is_comment(line: str) -> bool:
    return line.lstrip().startswith("#")


def _cap(items: list, cap: int = CAP) -> list:
    return items[:cap]


def _match_any(path: str, globs: list[str]) -> bool:
    return any(fnmatch.fnmatch(path, g) for g in globs)


# --------------------------------------------------------------------- diff ---

def _diff_section(files: list[FileChange], repo: str, base: str, head: str) -> dict:
    totals = collections.Counter()
    by_area: dict[str, collections.Counter] = collections.defaultdict(collections.Counter)
    out_files = []
    for f in files:
        a = area(f.path)
        for k, v in (("files", 1), ("added", f.added), ("removed", f.removed)):
            totals[k] += v
            by_area[a][k] += v
        entry = {"path": f.path, "status": f.status, "area": a, "added": f.added, "removed": f.removed,
                 "hunks": f.hunks}
        if f.old_path:
            entry["old_path"] = f.old_path
        if f.binary:
            entry["binary"] = True
        out_files.append(entry)
    return {
        "totals": dict(totals) or {"files": 0, "added": 0, "removed": 0},
        "by_area": {k: dict(v) for k, v in sorted(by_area.items())},
        "files": out_files,
        "commits": _cap(commits(repo, base, head), 100),
    }


# Files whose lines are prose or data, not code: they are counted, but not as code.
PROSE_SUFFIXES = (".md", ".toml", ".json", ".txt", ".rst", ".yml", ".yaml", ".csv", ".svg", ".html", ".css")


def _string_lines(files: list[FileChange], base_tree: Tree, head_tree: Tree) -> dict[str, tuple[set, set]]:
    """For each changed Julia file, the lines inside docstrings and other triple-quoted strings, at base
    (by base line number) and at head."""
    out = {}
    for f in files:
        if f.binary or not f.path.endswith(".jl"):
            continue
        base = base_tree.read(f.old_path or f.path) if f.status != "A" else None
        head = head_tree.read(f.path) if f.status != "D" else None
        out[f.path] = (js.scan(base).doc_lines if base else set(), js.scan(head).doc_lines if head else set())
    return out


def _churn_section(files: list[FileChange], strings: dict[str, tuple[set, set]] | None = None) -> dict:
    """Line counts by kind. Code lines are the non-blank, non-comment lines of code files, outside
    docstrings (`strings`: see _string_lines); lines of prose and data files (Markdown, TOML, JSON, ...)
    and docstring lines are counted apart, so documentation does not read as new code."""
    removed_code: collections.Counter = collections.Counter()
    added_code: collections.Counter = collections.Counter()
    c = collections.Counter()
    strings = strings or {}
    for f in files:
        if f.binary:
            continue
        c["whitespace_only_lines"] += (f.added - f.added_nonws) + (f.removed - f.removed_nonws)
        prose = f.path.lower().endswith(PROSE_SUFFIXES)
        base_doc, head_doc = strings.get(f.path, (set(), set()))
        for side, lines, bag, doc in (("added", f.added_lines, added_code, head_doc),
                                      ("removed", f.removed_lines, removed_code, base_doc)):
            for lineno, text in lines:
                s = text.strip()
                if not s:
                    c[f"blank_lines_{side}"] += 1
                elif prose:
                    c[f"prose_lines_{side}"] += 1
                elif lineno in doc:
                    c[f"docstring_lines_{side}"] += 1
                elif s.startswith("#"):
                    c[f"comment_lines_{side}"] += 1
                else:
                    c[f"code_lines_{side}"] += 1
                    if len(s) >= 12 and s not in _TRIVIAL:
                        bag[s] += 1
    moved = sum((added_code & removed_code).values())
    renames = [{"from": f.old_path, "to": f.path, "pure": f.added == 0 and f.removed == 0}
               for f in files if f.status == "R"]
    return {
        "whitespace_only_lines": c["whitespace_only_lines"],
        "blank_lines_added": c["blank_lines_added"], "blank_lines_removed": c["blank_lines_removed"],
        "comment_lines_added": c["comment_lines_added"], "comment_lines_removed": c["comment_lines_removed"],
        "docstring_lines_added": c["docstring_lines_added"], "docstring_lines_removed": c["docstring_lines_removed"],
        "prose_lines_added": c["prose_lines_added"], "prose_lines_removed": c["prose_lines_removed"],
        "code_lines_added": c["code_lines_added"], "code_lines_removed": c["code_lines_removed"],
        "moved_code_lines": moved,
        "net_new_code_lines": c["code_lines_added"] - moved,
        "net_deleted_code_lines": c["code_lines_removed"] - moved,
        "renames": _cap(renames),
        "note": "code lines exclude blank and comment lines, docstring (triple-quoted string) lines of Julia files, "
                f"and every line of prose and data files ({', '.join(PROSE_SUFFIXES)}), which are counted as "
                "prose_lines. moved_code_lines counts identical (whitespace-stripped) code lines that were "
                "removed in one place and added in another.",
    }


# -------------------------------------------------------------------- flags ---

def _flags_section(files: list[FileChange], head_scans: dict[str, js.Scan]) -> tuple[list[dict], dict]:
    pats = [(p, re.compile(p["regex"])) for p in config.patterns()]
    hits: list[dict] = []
    overflow: collections.Counter = collections.Counter()
    per_pattern: collections.Counter = collections.Counter()
    for f in files:
        if f.binary:
            continue
        doc_lines = head_scans[f.path].doc_lines if f.path in head_scans else set()
        applicable = [(p, rx) for p, rx in pats
                      if _match_any(f.path, p["paths"]) and not _match_any(f.path, p["exclude"])]
        if not applicable:
            continue
        for lineno, text in f.added_lines:
            comment = _is_comment(text) or lineno in doc_lines
            for p, rx in applicable:
                if comment and not p["match_comments"]:
                    continue
                if rx.search(text):
                    per_pattern[p["id"]] += 1
                    if per_pattern[p["id"]] > FLAG_CAP:
                        overflow[p["id"]] += 1
                        continue
                    hits.append({"pattern": p["id"], "level": p["level"], "categories": p["categories"],
                                 "file": f.path, "line": lineno, "text": text.strip()[:200], "note": p["note"]})
    hits.sort(key=lambda h: (h["level"] != "address", h["file"], h["line"], h["pattern"]))
    for i, h in enumerate(hits, 1):
        h["id"] = f"F{i}"
    summary = {"address": sum(h["level"] == "address" for h in hits),
               "info": sum(h["level"] == "info" for h in hits),
               "not_listed": dict(overflow)}
    return hits, summary


# ---------------------------------------------------------------------- api ---

def _norm_name(name: str) -> str:
    return name[len("Dagger."):] if name.startswith("Dagger.") else name


def _scan_tree(tree: Tree) -> dict[str, js.Scan]:
    scans = {}
    for top in CODE_TOPS:
        for path in tree.files(top, ".jl"):
            if area(path) == "test":
                continue
            text = tree.read(path)
            if text is not None:
                scans[path] = js.scan(text)
    return scans


def _public_surface(tree: Tree, scans: dict[str, js.Scan]) -> dict[str, list[str]]:
    surface: dict[str, set[str]] = collections.defaultdict(set)
    for sc in scans.values():
        for n in sc.exports:
            surface[js.base_name(n)].add("export")
        for n in sc.publics:
            surface[js.base_name(n)].add("public")
    for path in tree.files("docs", ".md"):
        for n in js.docs_api_names(tree.read(path) or ""):
            surface[js.base_name(n)].add("manual")
    return {k: sorted(v) for k, v in surface.items()}


def _api_section(files: list[FileChange], base_scans, head_scans, base_pub, head_pub) -> dict:
    changed = [f for f in files if is_code_file(f.path) or (f.old_path and is_code_file(f.old_path))]
    base_paths = {f.old_path or f.path for f in changed if f.status != "A"}
    head_paths = {f.path for f in changed if f.status != "D"}

    def gather(scans, paths):
        sigs: dict[tuple[str, str], dict[str, js.Def]] = collections.defaultdict(dict)
        where: dict[tuple[str, str], str] = {}
        for p in sorted(paths):
            for d in (scans[p].defs if p in scans else []):
                key = ("struct" if d.kind == "struct" else d.kind, _norm_name(d.name))
                sigs[key].setdefault(d.sig, d)
                where.setdefault(key + (d.sig,), p)
        return sigs, where

    b_sigs, b_where = gather(base_scans, base_paths)
    h_sigs, h_where = gather(head_scans, head_paths)
    base_names = {_norm_name(d.name) for sc in base_scans.values() for d in sc.defs}

    def is_public(name: str) -> bool:
        b = js.base_name(name)
        return b in base_pub or b in head_pub

    removed, changed_defs, added, structs, ext_points = [], [], [], [], []
    for key in sorted(set(b_sigs) | set(h_sigs)):
        kind, name = key
        before = set(b_sigs.get(key, {}))
        after = set(h_sigs.get(key, {}))
        gone, new = sorted(before - after), sorted(after - before)
        if not gone and not new:
            continue
        pub = is_public(name)
        if kind == "struct":
            if gone and new:
                b_def, h_def = b_sigs[key][gone[0]], h_sigs[key][new[0]]
                structs.append({"name": name, "public": pub, "file": h_where[key + (new[0],)], "line": h_def.line,
                                "fields_removed": [x for x in b_def.fields if x not in h_def.fields],
                                "fields_added": [x for x in h_def.fields if x not in b_def.fields],
                                "field_count": [len(b_def.fields), len(h_def.fields)]})
                continue
        if gone and new:
            d = h_sigs[key][new[0]]
            changed_defs.append({"name": name, "kind": kind, "public": pub, "file": h_where[key + (new[0],)],
                                 "line": d.line, "before": gone[:6], "after": new[:6]})
        elif gone:
            for s in gone:
                d = b_sigs[key][s]
                removed.append({"name": name, "kind": kind, "public": pub, "file": b_where[key + (s,)],
                                "base_line": d.line, "sig": s[:240]})
        else:
            for s in new:
                d = h_sigs[key][s]
                entry = {"name": name, "kind": kind, "public": pub, "file": h_where[key + (s,)], "line": d.line,
                         "sig": s[:240], "has_doc": d.has_doc, "new_name": name not in base_names}
                added.append(entry)
                if kind in ("abstract", "generic") and entry["new_name"]:
                    ext_points.append({k: entry[k] for k in ("name", "kind", "file", "line", "has_doc")})

    exports_b = {k for k, v in base_pub.items() if "export" in v or "public" in v}
    exports_h = {k for k, v in head_pub.items() if "export" in v or "public" in v}
    manual_b = {k for k, v in base_pub.items() if "manual" in v}
    manual_h = {k for k, v in head_pub.items() if "manual" in v}
    key_pub = lambda e: (not e["public"], e["file"], e.get("line", e.get("base_line", 0)))
    removed.sort(key=key_pub), changed_defs.sort(key=key_pub), added.sort(key=key_pub)
    return {
        "method": "static lexical scan of changed .jl files under src/, ext/, lib/ (see reviewlib/julia_static.py); "
                  "'public' means exported, declared `public`, or listed in a manual @docs block",
        "exports_added": sorted(exports_h - exports_b), "exports_removed": sorted(exports_b - exports_h),
        "manual_api_added": sorted(manual_h - manual_b), "manual_api_removed": sorted(manual_b - manual_h),
        "counts": {
            "public_removed": sum(e["public"] for e in removed),
            "public_changed": sum(e["public"] for e in changed_defs),
            "public_added": sum(e["public"] for e in added),
            "internal_removed": sum(not e["public"] for e in removed),
            "internal_changed": sum(not e["public"] for e in changed_defs),
            "internal_added": sum(not e["public"] for e in added),
            "struct_layouts_changed": len(structs),
        },
        "removed": _cap(removed), "changed": _cap(changed_defs), "added": _cap(added),
        "struct_fields_changed": _cap(structs), "extension_points_added": _cap(ext_points),
    }


# --------------------------------------------------------------------- docs ---

def _docs_section(files, api, head_scans, head_pub, head_tree: Tree) -> dict:
    docs_changed = [{"path": f.path, "added": f.added, "removed": f.removed} for f in files if area(f.path) == "docs"]
    documented = {_norm_name(d.name) for sc in head_scans.values() for d in sc.defs if d.has_doc}
    manual_text = "\n".join(head_tree.read(p) or "" for p in head_tree.files("docs", ".md"))

    new_named = [e for e in api["added"] if e["new_name"] and e["kind"] != "const"]
    seen, pub_undoc, undoc, not_in_manual = set(), [], [], []
    for e in new_named:
        if e["name"] in seen:
            continue
        seen.add(e["name"])
        slim = {k: e[k] for k in ("name", "kind", "file", "line")}
        if e["name"] not in documented:
            (pub_undoc if e["public"] else undoc).append(slim)
        if e["public"] and not re.search(r"(?<![\w!])" + re.escape(js.base_name(e["name"])) + r"(?![\w!])", manual_text):
            not_in_manual.append(e["name"])
    for name in api["exports_added"]:
        if name not in documented and name not in {e["name"] for e in pub_undoc}:
            pub_undoc.append({"name": name, "kind": "export", "file": "", "line": 0})

    doc_changed, doc_added, doc_removed = [], 0, 0
    for f in files:
        sc = head_scans.get(f.path)
        if not sc:
            continue
        touched = {ln for ln, _ in f.added_lines if ln in sc.doc_lines}
        doc_added += len(touched)
        for d in sc.defs:
            if d.doc_range and any(d.doc_range[0] <= ln <= d.doc_range[1] for ln in touched):
                doc_changed.append({"name": _norm_name(d.name), "file": f.path, "line": d.line})
    return {
        "docs_files_changed": _cap(docs_changed),
        "manual_pages_changed": [d["path"] for d in docs_changed if d["path"].startswith("docs/src/")][:CAP],
        "new_public_without_docstring": _cap(pub_undoc),
        "new_public_not_in_manual": _cap(sorted(set(not_in_manual))),
        "new_internal_without_docstring": {"count": len(undoc), "first": _cap(undoc, 30)},
        "docstrings_changed": _cap(doc_changed),
        "docstring_lines_added": doc_added,
        "counts": {"new_names": len(seen), "new_public_without_docstring": len(pub_undoc)},
    }


# -------------------------------------------------------------------- tests ---

def _tests_section(files, head_tree: Tree) -> dict:
    test_files = [f for f in files if area(f.path) == "test"]
    code_files = [f for f in files if is_code_file(f.path)]
    # An assertion removed in one place and added unchanged in another (re-indented into a @testset, or
    # moved between files) was neither removed nor added: count it as moved, not as a weakened test.
    added_asserts: collections.Counter = collections.Counter()
    removed_rows = []
    for f in test_files:
        for _, text in f.added_lines:
            if _ASSERT.search(text) and not _is_comment(text):
                added_asserts[text.strip()] += 1
        for ln, text in f.removed_lines:
            if _ASSERT.search(text) and not _is_comment(text):
                removed_rows.append((f.old_path or f.path, ln, text.strip()))
    unmatched = collections.Counter(added_asserts)
    removed_list, moved_n = [], 0
    for path, ln, text in removed_rows:
        if unmatched[text] > 0:
            unmatched[text] -= 1
            moved_n += 1
        else:
            removed_list.append({"file": path, "base_line": ln, "text": text[:200]})
    added_n, removed_n = sum(added_asserts.values()) - moved_n, len(removed_list)

    alloc = next((f for f in files if f.path == "test/allocations.jl"), None)
    entry = collections.defaultdict(list)
    for f in test_files:
        p = f.path
        if p.startswith("test/mpi/"):
            entry["mpi"].append(p)
        elif re.match(r"test/(gpu|gpu_distributed|setup_gpu)\.jl$", p) or re.match(r"test/\w+env/", p):
            entry["gpu"].append(p)
        elif p.endswith("_defs.jl"):
            entry["shared_bodies"].append(p)
        elif p == "test/runtests.jl":
            entry["runner"].append(p)

    all_tests = {p: head_tree.read(p) or "" for p in head_tree.files("test", ".jl")}
    unregistered = []
    for f in test_files:
        if f.status == "A" and f.path.endswith(".jl") and f.path.startswith("test/"):
            rel = f.path[len("test/"):]
            stem = os.path.basename(f.path)
            if not any((rel in txt or stem in txt) for p, txt in all_tests.items() if p != f.path):
                unregistered.append(f.path)

    return {
        "test_files_changed": _cap([{"path": f.path, "status": f.status, "added": f.added, "removed": f.removed}
                                    for f in test_files]),
        "code_changed_without_test_change": bool(code_files) and not test_files,
        "assertions": {"added": added_n, "removed": removed_n, "moved": moved_n, "removed_lines": _cap(removed_list, 40),
                       "note": "a removed or rewritten assertion is the strongest static signal of a semantic change; "
                               "`moved` counts assertions removed in one place and added with the same text "
                               "(whitespace aside) in another, e.g. re-indented into a @testset, which are "
                               "in neither `added` nor `removed`"},
        "allocation_bounds_changed": None if alloc is None else {
            "added": alloc.added, "removed": alloc.removed,
            "lines": [{"line": ln, "text": t.strip()[:160]} for ln, t in alloc.added_lines[:30]]},
        "entrypoints_changed": dict(entry),
        "new_test_files_not_referenced": unregistered,
        "benchmark_files_changed": [f.path for f in files if area(f.path) == "benchmark"][:CAP],
    }


# ----------------------------------------------------------------- backends ---

def _backends_section(files, flags) -> dict:
    cfg = config.backends()
    changed = {f.path: f for f in files}
    fams = []
    for fam in cfg.get("family", []):
        touched = [p for p in fam["files"] if p in changed]
        if touched:
            fams.append({"family": fam["id"], "touched": touched,
                         "untouched_siblings": [p for p in fam["files"] if p not in changed],
                         "lines": {p: [changed[p].added, changed[p].removed] for p in touched}})
    return {
        "ext_files_changed": [f.path for f in files if f.path.startswith("ext/")][:CAP],
        "families": fams,
        "vendor_names_in_core": [h["id"] for h in flags if h["pattern"] == "backend-type-in-core"],
    }


def _normalizers():
    dup = config.backends().get("duplication", {})
    toks = sorted(dup.get("vendor_tokens", []), key=len, reverse=True)
    pres = sorted(dup.get("vendor_prefixes", []), key=len, reverse=True)
    rx_tok = re.compile("|".join(map(re.escape, toks)), re.I) if toks else None
    rx_pre = re.compile(r"(?<![A-Za-z])(" + "|".join(map(re.escape, pres)) + r")(?=[A-Z])") if pres else None

    def vendor(s: str) -> str:
        if rx_tok:
            s = rx_tok.sub("§", s)
        if rx_pre:
            s = rx_pre.sub("§", s)
        return s
    return vendor


def _significant(text: str) -> str | None:
    s = re.sub(r"\s+", "", js._strip_comment(text))
    return None if (not s or s in _TRIVIAL or len(s) < 4) else s


def _duplication_section(files, head_tree: Tree, window: int = 4) -> list[dict]:
    """Added blocks whose code already exists elsewhere at head, exactly or with only the vendor name swapped."""
    vendor = _normalizers()
    per_file: dict[str, list[tuple[int, str, str]]] = {}
    for top in CODE_TOPS:
        for path in head_tree.files(top, ".jl"):
            if area(path) == "test":
                continue
            rows = []
            for i, raw in enumerate((head_tree.read(path) or "").splitlines(), 1):
                s = _significant(raw)
                if s:
                    rows.append((i, s, vendor(s)))
            per_file[path] = rows

    def index(col: int):
        idx: dict[int, list[tuple[str, int]]] = collections.defaultdict(list)
        for path, rows in per_file.items():
            for k in range(len(rows) - window + 1):
                chunk = rows[k:k + window]
                if sum(len(r[1]) for r in chunk) < 60:
                    continue
                h = hash(tuple(r[col] for r in chunk))
                if len(idx[h]) < 4:
                    idx[h].append((path, chunk[0][0]))
        return idx
    exact, loose = index(1), index(2)

    out = []
    for f in files:
        if f.path not in per_file or f.binary:
            continue
        rows = per_file[f.path]
        for lo, hi in f.hunks:
            blk = [r for r in rows if lo <= r[0] <= hi]
            if len(blk) < window + 2:
                continue
            n = dup_exact = dup_loose = 0
            where: collections.Counter = collections.Counter()
            for k in range(len(blk) - window + 1):
                chunk = blk[k:k + window]
                if sum(len(r[1]) for r in chunk) < 60:
                    continue
                n += 1
                def elsewhere(idx, col):
                    return [(p, ln) for p, ln in idx.get(hash(tuple(r[col] for r in chunk)), [])
                            if not (p == f.path and lo - window < ln <= hi)]
                e = elsewhere(exact, 1)
                l = e or elsewhere(loose, 2)
                dup_exact += bool(e)
                dup_loose += bool(l)
                if l:
                    where[l[0]] += 1
            if n >= 3 and dup_loose / n >= 0.5:
                (other, line), _ = where.most_common(1)[0]
                out.append({"file": f.path, "lines": [lo, hi], "windows": n,
                            "duplicated_fraction": round(dup_loose / n, 2),
                            "exact_fraction": round(dup_exact / n, 2),
                            "differs_only_by_vendor_name": dup_exact / n < 0.5,
                            "elsewhere": {"file": other, "line": line}})
    out.sort(key=lambda d: -(d["lines"][1] - d["lines"][0]))
    return _cap(out, 40)


# ------------------------------------------------------------------ project ---

def _project_section(base_tree: Tree, head_tree: Tree) -> dict | None:
    b, h = base_tree.read("Project.toml"), head_tree.read("Project.toml")
    if b is None or h is None or b == h:
        return None
    try:
        bt, ht = tomllib.loads(b), tomllib.loads(h)
    except tomllib.TOMLDecodeError as err:
        return {"error": f"could not parse Project.toml: {err}"}
    out: dict = {}
    if bt.get("version") != ht.get("version"):
        out["version"] = {"before": bt.get("version"), "after": ht.get("version")}
    for sec in ("deps", "weakdeps", "extensions", "compat"):
        bs, hs = bt.get(sec, {}), ht.get(sec, {})
        d = {"added": sorted(set(hs) - set(bs)), "removed": sorted(set(bs) - set(hs)),
             "changed": {k: {"before": bs[k], "after": hs[k]} for k in sorted(set(bs) & set(hs)) if bs[k] != hs[k]}}
        if any(d.values()):
            out[sec] = d
    return out or None


# ----------------------------------------------------------- optional inputs ---

def _coverage_section(files, lcov_paths: list[str], repo: str) -> dict:
    hits: dict[str, dict[int, int]] = collections.defaultdict(dict)
    for lp in lcov_paths:
        cur = None
        with open(lp, encoding="utf-8", errors="replace") as fh:
            for line in fh:
                line = line.strip()
                if line.startswith("SF:"):
                    p = line[3:]
                    if os.path.isabs(p):
                        p = os.path.relpath(p, repo) if p.startswith(repo) else p
                    cur = p
                elif line.startswith("DA:") and cur is not None:
                    ln, cnt = line[3:].split(",")[:2]
                    hits[cur][int(ln)] = max(hits[cur].get(int(ln), 0), int(float(cnt)))
                elif line == "end_of_record":
                    cur = None

    def lookup(path: str):
        if path in hits:
            return hits[path]
        for k in hits:
            if k.endswith("/" + path):
                return hits[k]
        return None

    per_file, tot_i, tot_c = [], 0, 0
    for f in files:
        if not is_code_file(f.path) or f.status == "D":
            continue
        h = lookup(f.path)
        added = [ln for ln, _ in f.added_lines]
        if h is None:
            per_file.append({"path": f.path, "added_lines": len(added), "in_report": False})
            continue
        inst = [ln for ln in added if ln in h]
        unc = [ln for ln in inst if h[ln] == 0]
        tot_i += len(inst)
        tot_c += len(inst) - len(unc)
        per_file.append({"path": f.path, "added_lines": len(added), "in_report": True, "instrumented": len(inst),
                         "covered": len(inst) - len(unc), "uncovered_ranges": _ranges(unc)[:30]})
    return {
        "sources": [os.path.basename(p) for p in lcov_paths],
        "changed_lines_instrumented": tot_i, "changed_lines_covered": tot_c,
        "changed_line_coverage": round(tot_c / tot_i, 3) if tot_i else None,
        "files": _cap(per_file),
        "note": "coverage of lines this change added, from the supplied LCOV files; it says nothing about "
                "configurations whose coverage was not supplied",
    }


def _ranges(nums: list[int]) -> list[list[int]]:
    out: list[list[int]] = []
    for n in sorted(nums):
        if out and n == out[-1][1] + 1:
            out[-1][1] = n
        else:
            out.append([n, n])
    return out


def _checks_section(raw, reviewed: str | None = None, base_raw=None) -> dict:
    """Normalize CI results: a list of {name, bucket|conclusion|state} (the shape of
    `gh pr checks <n> --json name,state,bucket,workflow`), or {"checks": [...], "commit": sha}.
    With `base_raw` (the same for the base commit), say of each failing job whether that same job passed
    on the base (a new failure), failed there too, or has no result there (not run, skipped, cancelled or
    pending): a configuration is a set of jobs, and another job failing on the base says nothing about
    this one."""
    out = _checks_core(raw, reviewed)
    out.pop("_per_name")
    if base_raw is not None:
        base = _checks_core(base_raw, None)
        on_base = base.pop("_per_name")
        out["base_commit"] = base.get("commit")
        out["configs_on_base"] = base["configs"]
        new: dict[str, list[str]] = {}
        old: dict[str, list[str]] = {}
        unknown: dict[str, list[str]] = {}
        for c, names in out["failed_jobs"].items():
            for n in names:
                r = on_base.get(n)
                (new if r == "pass" else old if r in ("fail", "mixed") else unknown).setdefault(c, []).append(n)
        out["new_failures"] = [c for c in out["configs"] if c in new]
        out["failing_on_base_too"] = [c for c in out["configs"] if c in old and c not in new and c not in unknown]
        out["new_failed_jobs"], out["failed_jobs_on_base_too"], out["failed_jobs_without_base_result"] = new, old, unknown
        bad = [n for n, r in out["other"].items() if r in ("fail", "mixed")]
        out["other_new_failures"] = [n for n in bad if on_base.get(n) == "pass"]
        out["other_failing_on_base_too"] = [n for n in bad if on_base.get(n) in ("fail", "mixed")]
    return out


def _checks_core(raw, reviewed: str | None) -> dict:
    rows = raw if isinstance(raw, list) else raw.get("checks", [])
    commit = None if isinstance(raw, list) else raw.get("commit")
    norm = []
    for r in rows:
        bucket = (r.get("bucket") or r.get("conclusion") or r.get("state") or r.get("status") or "").lower()
        result = {"pass": "pass", "success": "pass", "fail": "fail", "failure": "fail", "error": "fail",
                  "timed_out": "fail", "action_required": "fail", "cancel": "cancelled", "cancelled": "cancelled",
                  "skipping": "skipped", "skipped": "skipped", "neutral": "skipped", "pending": "pending",
                  "in_progress": "pending", "queued": "pending", "waiting": "pending",
                  "requested": "pending"}.get(bucket, bucket or "unknown")
        name = r.get("name", "")
        if r.get("workflow") and not name.startswith(r["workflow"]):
            name = f"{r['workflow']} / {name}"
        norm.append({"name": name, "result": result})
    # One check name can report several runs (re-runs, or one per triggering event). A name
    # that both passed and failed is a flaky or since-repaired job, not a failing one; calling
    # it `fail` sends the reviewer after a breakage the change may not have caused.
    by_name: dict[str, set[str]] = {}
    for n in norm:
        by_name.setdefault(n["name"], set()).add(n["result"])
    def one(rs: set[str]) -> str:
        if len(rs) == 1:
            return next(iter(rs))
        for cond, res in (({"pass", "fail"} <= rs, "mixed"), ("pending" in rs, "pending"),  # a re-run in progress
                          ("pass" in rs, "pass"), ("fail" in rs, "fail")):                  # beside a cancelled/skipped run
            if cond:
                return res
        return "/".join(sorted(rs))
    per_name = {name: one(rs) for name, rs in by_name.items()}
    configs, jobs, failed_jobs = {}, {}, {}
    for c in config.backends().get("config", []):
        rx = re.compile(c["match"], re.I)
        res = [r for name, r in per_name.items() if rx.search(name)]
        if res:
            jobs[c["id"]] = dict(collections.Counter(res))
            bad = sorted(name for name, r in per_name.items() if rx.search(name) and r in ("fail", "mixed"))
            if bad:
                failed_jobs[c["id"]] = bad
        if not res:
            configs[c["id"]] = "absent"
        elif all(r == "pass" for r in res):
            configs[c["id"]] = "pass"
        elif any(r == "fail" for r in res):
            configs[c["id"]] = "fail"
        elif any(r == "mixed" for r in res):
            configs[c["id"]] = "mixed"
        elif any(r == "pending" for r in res):
            configs[c["id"]] = "pending"         # `jobs` says how many have finished, and how
        elif any(r == "cancelled" for r in res):
            configs[c["id"]] = "cancelled"
        else:
            configs[c["id"]] = "/".join(sorted(set(res)))
    # Checks that belong to no configuration (a docs build, a bot workflow) still fail or wait: keep them.
    rxs = [re.compile(c["match"], re.I) for c in config.backends().get("config", [])]
    other = {name: r for name, r in sorted(per_name.items()) if not any(rx.search(name) for rx in rxs)}
    tally = collections.Counter(n["result"] for n in norm)
    out = {"configs": configs, "jobs": jobs, "failed_jobs": failed_jobs, "other": other, "tally": dict(tally),
           "_per_name": per_name,          # removed by _checks_section
           "checks": _cap(sorted(norm, key=lambda n: n["name"]), 120),
           "note": "'absent' means no check name matched that configuration's pattern in review/backends.toml; "
                   "`other` lists the checks that matched no configuration, with their results. "
                   "'mixed' means some job of that configuration both passed and failed (a re-run or a "
                   "flaky job): read its logs before attributing the failure to the change. "
                   "`fail` means at least one job failed every time it ran; `jobs` says how many of the "
                   "configuration's jobs did, and `failed_jobs` which (e.g. only a nightly). When the base "
                   "commit's CI was fetched, each failing job is compared with the same job there: "
                   "`new_failed_jobs` passed on the base (new failures; `new_failures` lists their "
                   "configurations), `failed_jobs_on_base_too` failed there too (not caused by the change "
                   "unless the failure is different: compare the logs), and `failed_jobs_without_base_result` "
                   "did not run, was skipped or cancelled, or is pending there (unknown). `failing_on_base_too` "
                   "lists configurations every one of whose failing jobs also failed on the base. "
                   "`other_new_failures` and `other_failing_on_base_too` do the same for `other`. "
                   "`buildkite-aggregate` is the AND of all Buildkite steps; the per-step results are "
                   "under the GPU and MPI configurations."}
    if commit:
        out["commit"] = commit
        out["commit_is_reviewed_head"] = commit == reviewed
    return out



def _pr_section(raw: dict) -> dict:
    body = raw.get("body") or ""
    return {
        "number": raw.get("number"), "title": raw.get("title"), "url": raw.get("html_url") or raw.get("url"),
        "author": (raw.get("user") or raw.get("author") or {}).get("login"),
        "head_commit": (raw.get("head") or {}).get("sha"),
        "labels": [l.get("name") for l in raw.get("labels", [])],
        "linked_issues": [i.get("number") for i in raw.get("closingIssuesReferences", [])]
                         + sorted({int(n) for n in re.findall(r"(?:fix(?:es)?|close[sd]?|resolve[sd]?)\s+#(\d+)", body, re.I)}),
        "body": body[:6000],
        "body_truncated": len(body) > 6000,
    }


def _gh_api(repo: str, path: str, gh_repo: str | None, jq: str | None = None):
    """GitHub REST via `gh api` (REST rather than `gh pr view`, which needs GraphQL). Returns (data, error)."""
    path = path.replace("{owner}/{repo}", gh_repo) if gh_repo else path
    cmd = ["gh", "api", path] + (["--paginate", "--jq", jq] if jq else [])
    try:
        proc = subprocess.run(cmd, cwd=repo, capture_output=True, text=True, timeout=120)
    except (OSError, subprocess.TimeoutExpired) as err:
        return None, str(err)
    if proc.returncode != 0:
        return None, (proc.stderr.strip() or proc.stdout.strip())[:300]
    try:
        if jq:
            return [json.loads(line) for line in proc.stdout.splitlines() if line.strip()], None
        return json.loads(proc.stdout), None
    except json.JSONDecodeError as err:
        return None, f"unparseable gh output: {err}"


def fetch_checks(repo: str, sha: str, gh_repo: str | None):
    """CI results for one commit, as ({"checks": rows, "commit": sha}, error)."""
    runs, err1 = _gh_api(repo, f"repos/{{owner}}/{{repo}}/commits/{sha}/check-runs?per_page=100", gh_repo,
                         jq=".check_runs[] | {name, status, conclusion}")
    stats, err2 = _gh_api(repo, f"repos/{{owner}}/{{repo}}/commits/{sha}/status?per_page=100", gh_repo,
                          jq=".statuses[] | {context, state}")
    if runs is None and stats is None:
        return None, f"`gh api .../commits/{sha[:9]}/check-runs` failed: {err1 or err2}"
    rows = [{"name": r.get("name"), "bucket": r.get("conclusion") or r.get("status")} for r in runs or []]
    rows += [{"name": s.get("context"), "bucket": s.get("state")} for s in stats or []]
    return {"checks": rows, "commit": sha}, None


def fetch_pr(repo: str, number: str, gh_repo: str | None, base_sha: str | None = None):
    """PR metadata, the CI results for its head commit, and those for `base_sha` (so a failure can be told
    apart from one the base already had). Returns (pr, checks, base_checks, errors)."""
    errors = []
    pr, err = _gh_api(repo, f"repos/{{owner}}/{{repo}}/pulls/{number}", gh_repo)
    if pr is None:
        return None, None, None, [("pr", f"`gh api .../pulls/{number}` failed: {err}"),
                                  ("checks", "PR lookup failed, so its head commit is unknown")]
    sha = (pr.get("head") or {}).get("sha")
    checks, err = fetch_checks(repo, sha, gh_repo)
    if checks is None:
        errors.append(("checks", err))
        return pr, None, None, errors
    base_checks = None
    if base_sha and base_sha != "WORKTREE":
        base_checks, err = fetch_checks(repo, base_sha, gh_repo)
        if base_checks is None or not base_checks["checks"]:
            errors.append(("checks/base", err or f"no CI results for the base commit {base_sha[:9]}; whether a "
                                                 "failure is new is unknown"))
            base_checks = None
    return pr, checks, base_checks, errors


# ------------------------------------------------------------ attachments ---
#
# Everything under /external/ was supplied by the reviewer (`collect --attach`, `attach`), not computed
# here, so the brief labels it as theirs and `attachments` records where each came from. Only two shapes
# count as a measurement for a category whose `pass` requires one: a benchmark/ci.jl summary.json that
# compared at least one job or metric (an empty suite is a failed run, AGENTS.md lesson 32), and a
# reviewer's own {"base": [...], "head": [...]} samples of the same quantity, each non-empty.

BENCH_LISTS = ("regressions", "improvements", "within_noise", "insufficient")
NO_BENCHMARKS = ("no benchmark comparison (run benchmark/ci.jl, then pass "
                 "--attach benchmarks=benchmark_results/summary.json)")


def benchmark_summary_size(node) -> int | None:
    """None if `node` is not a benchmark/ci.jl summary; else how many jobs and entries it reports."""
    if not (isinstance(node, dict) and "regressions" in node and "improvements" in node):
        return None
    lists = [node.get(k) for k in ("jobs", *BENCH_LISTS)]
    return sum(len(x) for x in lists if isinstance(x, list))


def _samples(x) -> bool:
    if isinstance(x, (int, float)) and not isinstance(x, bool):
        return True
    return isinstance(x, list) and bool(x) and all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in x)


def is_base_head(node) -> bool:
    """Whether `node` is a {"base": samples, "head": samples} measurement (a number or a list of numbers)."""
    return isinstance(node, dict) and _samples(node.get("base")) and _samples(node.get("head"))


def measurements(node, pointer: str, depth: int = 4) -> list[str]:
    """JSON pointers of the measurements the tool recognizes in `node` (found at `pointer`), at most
    `depth` levels down: non-empty benchmark summaries and base/head samples."""
    if benchmark_summary_size(node) or is_base_head(node):
        return [pointer]
    if not isinstance(node, dict) or depth <= 0:
        return []
    out = []
    for k, v in node.items():
        out += measurements(v, f"{pointer}/{str(k).replace('~', '~0').replace('/', '~1')}", depth - 1)
    return out


def _user() -> str | None:
    try:
        return getpass.getuser()
    except (KeyError, OSError):
        return None


def _now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")


def provenance(command: str, source: str, data: bytes) -> dict:
    """Who attached a measurement, when, and from where. The tool cannot tell a benchmark run from a
    hand-written file; this at least lets the maintainer ask."""
    return {"by": "reviewer", "user": _user(), "command": command, "source": os.path.abspath(source),
            "sha256": hashlib.sha256(data).hexdigest()[:16], "at": _now()}


def mark_edited(prov: dict, removed: str) -> None:
    """Record in an attachment's provenance that `removed` (a name under /external/, inside the attachment)
    was taken out of its data after it was attached. The data is then no longer the file's contents, so the
    provenance stops claiming the file's sha256 and says what was removed, when and by whom."""
    prov.pop("sha256", None)
    ed = prov.setdefault("edited", {"removed": []})
    ed["removed"].append(removed)
    ed.update(at=_now(), user=_user())


def _set_path(root: dict, dotted: str, value) -> None:
    parts = [p for p in dotted.split("/") if p]
    for p in parts[:-1]:
        root = root.setdefault(p, {})
    root[parts[-1]] = value


# --------------------------------------------------------------------- main ---

def collect(repo: str, base: str, head: str, *, attach: dict[str, str] | None = None, lcov: list[str] | None = None,
            pr_json: str | None = None, checks_json: str | None = None, pr: str | None = None,
            gh_repo: str | None = None) -> dict:
    attach, lcov = attach or {}, lcov or []
    base_sha, head_sha = resolve(repo, base), resolve(repo, head)
    files, diff_id = changes(repo, base_sha, head_sha)
    base_tree, head_tree = Tree(repo, base_sha, ALL_TOPS), Tree(repo, head_sha, ALL_TOPS)
    try:
        base_scans, head_scans = _scan_tree(base_tree), _scan_tree(head_tree)
        base_pub, head_pub = _public_surface(base_tree, base_scans), _public_surface(head_tree, head_scans)
        flags, flag_summary = _flags_section(files, head_scans)
        api = _api_section(files, base_scans, head_scans, base_pub, head_pub)
        ev: dict = {
            "schema_version": config.SCHEMA_VERSION,
            "generated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
            "repo": {"base": base_sha, "head": head_sha, "diff_id": diff_id,
                     "head_commit": git(repo, "rev-parse", "HEAD").strip()},
            "diff": _diff_section(files, repo, base_sha, head_sha),
            "churn": _churn_section(files, _string_lines(files, base_tree, head_tree)),
            "api": api,
            "docs": _docs_section(files, api, head_scans, head_pub, head_tree),
            "tests": _tests_section(files, head_tree),
            "backends": _backends_section(files, flags),
            "duplication": _duplication_section(files, head_tree),
            "project": _project_section(base_tree, head_tree),
            "flags": flags,
            "flag_summary": flag_summary,
            "external": {},
        }
    finally:
        base_tree.close()
        head_tree.close()

    not_collected = []
    digest = hashlib.sha256((base_sha + diff_id).encode())

    raw: dict[str, bytes] = {}

    def load_json(path: str):
        with open(path, "rb") as fh:
            data = fh.read()
        digest.update(data)
        raw[path] = data
        return json.loads(data)

    reviewed = ev["repo"]["head_commit"] if head_sha == WORKTREE else head_sha
    if pr and not (pr_json and checks_json):
        pr_data, checks_data, base_checks, errs = fetch_pr(repo, pr, gh_repo, base_sha)
        if pr_data is not None and not pr_json:
            ev["pr"] = _pr_section(pr_data)
        if checks_data is not None and not checks_json:
            ev["checks"] = _checks_section(checks_data, reviewed, base_checks)
        digest.update(json.dumps([pr_data and pr_data.get("body"), checks_data, base_checks], sort_keys=True).encode())
        not_collected += [{"what": what, "why": why} for what, why in errs
                          if not (what == "pr" and pr_json) and not (what.startswith("checks") and checks_json)]
    if pr_json:
        ev["pr"] = _pr_section(load_json(pr_json))
    if checks_json:
        ev["checks"] = _checks_section(load_json(checks_json), reviewed)
    if lcov:
        for p in lcov:
            with open(p, "rb") as fh:
                digest.update(fh.read())
        ev["coverage"] = _coverage_section(files, lcov, repo)
    for name, path in sorted(attach.items()):
        _set_path(ev["external"], name, load_json(path))
        ev.setdefault("attachments", {})[name] = provenance("collect --attach", path, raw[path])

    missing = {
        "pr": "no PR metadata (pass --pr N or --pr-json FILE); the stated motivation is unknown",
        "checks": "no CI results (pass --pr N or --checks-json FILE); which configurations ran is unknown",
        "coverage": "no coverage (pass --lcov lcov.info from a test run of head)",
    }
    have = {n["what"] for n in not_collected}
    for key, why in missing.items():
        if key not in ev and key not in have:
            not_collected.append({"what": key, "why": why})
    if "benchmarks" not in ev["external"]:
        not_collected.append({"what": "external/benchmarks", "why": NO_BENCHMARKS})
    ev["not_collected"] = not_collected
    ev["evidence_id"] = digest.hexdigest()[:16]
    return ev


def resolve_pointer(doc, pointer: str):
    """RFC 6901 JSON pointer lookup; raises KeyError if it does not resolve."""
    if pointer in ("", "/"):
        return doc
    if not pointer.startswith("/"):
        raise KeyError(pointer)
    cur = doc
    for raw in pointer[1:].split("/"):
        tok = raw.replace("~1", "/").replace("~0", "~")
        if isinstance(cur, list):
            if not tok.isdigit() or int(tok) >= len(cur):
                raise KeyError(pointer)
            cur = cur[int(tok)]
        elif isinstance(cur, dict):
            if tok not in cur:
                raise KeyError(pointer)
            cur = cur[tok]
        else:
            raise KeyError(pointer)
    return cur
