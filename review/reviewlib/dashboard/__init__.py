"""Read-only browser view of local review worktrees and GitHub PR status."""
from __future__ import annotations

import datetime
import hashlib
from html import escape
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re
import shutil
import subprocess
from threading import Event, Thread

from .. import answers, validate, worktree

ASSETS = Path(__file__).parent
REPOSITORY = r"[\w.-]+/[\w.-]+"
PR_URL = re.compile(rf"https://github\.com/({REPOSITORY})/pull/(\d+)")
ASSET_TYPES = {"/": ("index.html", "text/html"), "/dashboard.css": ("dashboard.css", "text/css"),
               "/dashboard.js": ("dashboard.js", "text/javascript")}
CSP = "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'"


def reviews(repo):
    for w in worktree.worktrees(repo):
        try:
            pr = worktree.load_pr(w["path"])
        except (OSError, ValueError):
            continue  # Can be observed while `start` rewrites pr.json.
        if not pr or not isinstance(pr.get("number"), int) or pr["number"] < 1:
            continue
        match = PR_URL.fullmatch(pr.get("url") or "")
        name = pr.get("gh_repo") or (match[1] if match else "")
        name = name if re.fullmatch(REPOSITORY, name, re.ASCII) else ""
        key = (name, pr["number"])
        token = hashlib.sha256(w["path"].encode()).hexdigest()[:16]
        yield token, key, w, pr


def github_status(keys):
    """A single query for the worktrees, including PRs closed since the last local refresh."""
    grouped = {}
    for repo, pr in sorted(set(keys)):
        if repo:
            grouped.setdefault(repo, []).append(pr)
    fields = """state headRefOid isDraft mergeable commits(last: 1) {
        nodes { commit { oid statusCheckRollup { state } } }
    }"""
    selection = []
    for i, (repo, numbers) in enumerate(grouped.items()):
        owner, name = (json.dumps(part) for part in repo.split("/"))
        prs = " ".join(f"p{n}: pullRequest(number: {n}) {{ {fields} }}" for n in numbers)
        selection.append(f"r{i}: repository(owner: {owner}, name: {name}) {{ {prs} }}")
    if not selection:
        return {}
    query = "{" + " ".join(selection) + "}"
    output = subprocess.run(["gh", "api", "graphql", "-f", f"query={query}"], check=True,
                            capture_output=True, text=True, timeout=20)
    data = json.loads(output.stdout)["data"]
    result = {}
    for i, (repo, numbers) in enumerate(grouped.items()):
        prs = data.get(f"r{i}") or {}
        for n in numbers:
            pr = prs.get(f"p{n}")
            if pr is None:
                continue
            commits = pr["commits"]["nodes"]
            commit = commits[-1]["commit"] if commits else {}
            rollup = (commit.get("statusCheckRollup") or {}) if commit.get("oid") == pr["headRefOid"] else {}
            result[repo, n] = {**pr, "ci": rollup.get("state")}
    return result


def action_for(row):
    """Return the first next action in workflow order."""
    if row["state"] in ("CLOSED", "MERGED"):
        return "archived", "Review archived"
    if row["local_error"] or row.get("answers_error"):
        return "maintainer", "Check the local review files"
    if row["whole_hold"]:
        return "waiting", "Check the condition for releasing the review"
    if row["stale"]:
        return "review", "Refresh and review the new head"
    if row["unresolved"]:
        return "maintainer", "Confirm the findings named in answers.toml"
    if row["open_questions"]:
        return "maintainer", "Answer the reviewer questions"
    if row["unapplied_answers"]:
        return "review", "Rerun categories affected by answers"
    if row["changes"]:
        return "review", "Work through the requested fixes"
    if row["findings"].get("blocker") or row["findings"].get("should-fix"):
        return "maintainer", "Decide how to address the findings"
    if row["draft"]:
        return "waiting", "Wait for the PR to leave draft"
    if row["mergeable"] == "CONFLICTING":
        return "maintainer", "Resolve merge conflicts"
    if row["stage"] != "briefed":
        return "review", "Finish the review" if row["stage"] != "started" else "Collect review evidence"
    if row["ci"] in ("FAILURE", "ERROR"):
        return "maintainer", "Inspect failed GitHub checks"
    if row["ci"] in ("PENDING", "EXPECTED"):
        return "waiting", "Wait for GitHub checks"
    if row["holds"]:
        return "waiting", "Check the conditions for the held findings"
    if (row["verdicts"] or {}).get("unverified"):
        return "maintainer", "Assess the evidence gaps"
    if not row["live"] or row["ci"] != "SUCCESS":
        return "maintainer", "Verify GitHub checks"
    if row["mergeable"] != "MERGEABLE":
        return "maintainer", "Verify mergeability"
    return "maintainer", "Read the brief and decide"


def brief_path(w):
    folder = Path(w["path"]) / worktree.STATE_DIR
    brief = folder / "brief.md"
    if not folder.is_symlink() and not brief.is_symlink() and brief.is_file():
        return brief
    return None


def status_row(token, key, w, pr, remote, fresh):
    local_error = None
    report, bindings = None, {}
    try:
        report = worktree.load_report(w["path"])
        row = worktree.status_row(w, pr, report)
    except (OSError, ValueError):
        local_error = "Review data is temporarily unreadable."
        row = {"stage": "started", "open_questions": None, "unapplied_answers": None, "verdicts": None}
    try:
        bindings = answers.bind(worktree.state_dir(w["path"]), report or {}, record=False)
    except (OSError, ValueError):
        local_error = "The finding requests or holds are temporarily unreadable."
    found = (report or {}).get("findings") or []
    holds = [r for r in bindings.get("hold", []) if r["state"] not in ("missing", "stale")]
    held = {r["finding"]["id"] for r in holds if r["finding"]}
    report_head = ((report or {}).get("repo") or {}).get("head")
    pr_head = (remote or {}).get("headRefOid") or pr.get("head")
    stale = bool(validate.superseded(pr.get("head"), pr_head) or validate.superseded(report_head, pr_head))
    name, number = key
    row.update(
        id=token, number=number, title=pr.get("title") or f"PR #{number}", author=pr.get("author"),
        path=w["path"], branch=w.get("branch"), repository=name, live=fresh and remote is not None,
        url=f"https://github.com/{name}/pull/{number}" if name else None,
        state=(remote or {}).get("state") or pr.get("state"), head=pr_head, report_head=report_head, stale=stale,
        draft=(remote or {}).get("isDraft"), mergeable=(remote or {}).get("mergeable"), ci=(remote or {}).get("ci"),
        local_error=local_error, unresolved=answers.unresolved(bindings) if report else [],
        whole_hold=any(r["state"] == "review" for r in holds),
        holds=[r["entry"]["until"] for r in holds],
        changes=sum(r["finding"] is not None and r["finding"]["id"] not in held
                    for r in bindings.get("change", [])),
        findings={s: sum(f.get("severity") == s and f.get("id") not in held for f in found)
                  for s in ("blocker", "should-fix", "nit")},
        brief=f"/brief/{token}" if brief_path(w) else None,
    )
    row["queue"], row["action"] = action_for(row)
    return row


def render_brief(markdown, pandoc):
    return subprocess.run([pandoc, "--sandbox", "--from=gfm", "--to=html",
                           "--lua-filter", str(ASSETS / "brief.lua")], input=markdown,
                          capture_output=True, check=True, timeout=10).stdout.decode()


def serve(repo, port, offline=False):
    pandoc = shutil.which("pandoc")
    stop = Event()
    remote = ({}, None, "offline" if offline else "connecting")

    def refresh():
        nonlocal remote
        while not stop.is_set():
            try:
                latest = github_status(key for _, key, _, _ in reviews(repo))
                remote = (latest, datetime.datetime.now(datetime.timezone.utc).isoformat(), "live")
            except (OSError, subprocess.SubprocessError, ValueError, KeyError):
                remote = (remote[0], remote[1], "unavailable")
            stop.wait(45)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.headers.get("Host", "") not in (f"127.0.0.1:{server.server_port}",
                                                     f"localhost:{server.server_port}"):
                self.send_error(403)
                return
            route = self.path.partition("?")[0]
            if route in ASSET_TYPES:
                asset, kind = ASSET_TYPES[route]
                self.send_body(kind, (ASSETS / asset).read_bytes())
            elif route == "/api/reviews":
                statuses, checked_at, connection = remote
                rows = [status_row(token, key, w, pr, statuses.get(key), connection == "live")
                        for token, key, w, pr in reviews(repo)]
                self.send_body("application/json", json.dumps({
                    "reviews": rows, "github": connection, "checked_at": checked_at,
                }).encode())
            else:
                match = re.fullmatch(r"/brief/([a-f0-9]{16})(\.md)?", route)
                if match:
                    self.send_brief(match[1], raw=bool(match[2]))
                else:
                    self.send_error(404)

        def send_brief(self, token, raw):
            review = next(((w, pr) for ident, _, w, pr in reviews(repo) if ident == token), None)
            path = brief_path(review[0]) if review else None
            if path is None:
                self.send_error(404)
                return
            try:
                markdown = path.read_bytes()
            except OSError:
                self.send_error(404)
                return
            if raw:
                self.send_body("text/markdown", markdown, download="brief.md")
                return
            number = review[1]["number"]
            try:
                body = render_brief(markdown, pandoc) if pandoc else "<pre>" + escape(markdown.decode()) + "</pre>"
            except (OSError, subprocess.SubprocessError, ValueError):
                self.send_error(500, "Markdown rendering failed")
                return
            html = f"""<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>PR #{number} review</title><link rel="stylesheet" href="/dashboard.css">
<main class="report"><nav><a href="/">← All reviews</a><a href="/brief/{token}.md">Download Markdown</a></nav>
<article>{body}</article></main></html>"""
            self.send_body("text/html", html.encode())

        def send_body(self, kind, content, download=None):
            self.send_response(200)
            self.send_header("Content-Type", f"{kind}; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Security-Policy", CSP)
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("Content-Length", str(len(content)))
            if download:
                self.send_header("Content-Disposition", f'attachment; filename="{download}"')
            self.end_headers()
            self.wfile.write(content)

        def log_message(self, fmt, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", port), Handler) as server:
        if not offline:
            Thread(target=refresh, name="review-github-status", daemon=True).start()
        print(f"Dagger reviews at http://127.0.0.1:{server.server_port}/", flush=True)
        if pandoc is None:
            print("Install Pandoc for formatted briefs. Markdown source is available.", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            stop.set()
    return 0
