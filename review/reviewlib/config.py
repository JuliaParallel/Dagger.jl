"""Loads the review configuration that lives next to the tool."""
from __future__ import annotations

import os
import tomllib

REVIEW_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

VERDICTS = ("pass", "concern", "fail", "unverified", "na")
BASES = ("measured", "traced", "inferred")
# How much a problem matters, worst first. The worst severity among a category's supported
# problem claims fixes its verdict: blocker -> fail, should-fix -> concern, nit -> pass.
SEVERITIES = ("blocker", "should-fix", "nit")
VERDICT_FOR_SEVERITY = {"blocker": "fail", "should-fix": "concern", "nit": "pass"}
SCHEMA_VERSION = 2


def _load(name: str) -> dict:
    with open(os.path.join(REVIEW_DIR, name), "rb") as fh:
        return tomllib.load(fh)


def categories() -> list[dict]:
    cats = _load("categories.toml")["category"]
    ids = [c["id"] for c in cats]
    if len(set(ids)) != len(ids):
        raise ValueError("duplicate category id in categories.toml")
    for c in cats:
        c.setdefault("evidence", [])
        c.setdefault("pass_requires_evidence", [])
        if not os.path.isfile(rubric_path(c["id"])):
            raise ValueError(f"categories.toml lists '{c['id']}' but rubric/{c['id']}.md does not exist")
    return cats


def rubric_path(cat_id: str) -> str:
    return os.path.join(REVIEW_DIR, "rubric", f"{cat_id}.md")


def patterns() -> list[dict]:
    pats = _load("patterns.toml").get("pattern", [])
    known = {c["id"] for c in _load("categories.toml")["category"]}
    for p in pats:
        p.setdefault("exclude", [])
        p.setdefault("match_comments", False)
        if p["level"] not in ("address", "info"):
            raise ValueError(f"pattern {p['id']}: level must be 'address' or 'info'")
        unknown = set(p["categories"]) - known
        if unknown:
            raise ValueError(f"pattern {p['id']}: unknown categories {sorted(unknown)}")
    return pats


def backends() -> dict:
    return _load("backends.toml")
