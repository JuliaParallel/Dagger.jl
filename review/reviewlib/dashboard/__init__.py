"""Read-only browser view of local review worktrees and GitHub PR status."""
from __future__ import annotations

from dataclasses import dataclass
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
FINDING_WEIGHTS = {"blocker": 100, "should-fix": 10, "nit": 1}
READ_BRIEF = "Read the brief and decide"
RESOLVE_ANSWERS = "Resolve entries in answers.toml"
ANSWERS_ANCHOR = "answer-issues"
REPOSITORY = r"[\w.-]+/[\w.-]+"
PR_URL = re.compile(rf"https://github\.com/({REPOSITORY})/pull/(\d+)")
ASSET_TYPES = {"/": ("index.html", "text/html"), "/dashboard.css": ("dashboard.css", "text/css"),
               "/dashboard.js": ("dashboard.js", "text/javascript")}
CSP = "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'"


@dataclass
class ReviewOutput:
    tree: dict
    folder: Path
    pr: dict
    collected: dict

    @property
    def token(self):
        # Keep existing .review URLs stable.
        main_output = Path(self.tree["path"]).resolve() / worktree.STATE_DIR
        identity = self.tree["path"] if self.folder == main_output else str(self.folder)
        return hashlib.sha256(identity.encode()).hexdigest()[:16]

    @property
    def key(self):
        number = self.pr.get("number")
        if type(number) is not int or number < 1:
            return None
        match = PR_URL.fullmatch(self.pr.get("url") or "")
        name = self.pr.get("gh_repo") or (match[1] if match else "")
        return (name if re.fullmatch(REPOSITORY, name, re.ASCII) else "", number)


def reviews(repo):
    registered = worktree.registered_outputs(repo)
    seen = set()
    for tree in worktree.worktrees(repo):
        root = Path(tree["path"]).resolve()
        standard = root / worktree.STATE_DIR
        candidates = (standard, root / worktree.FALLBACK_OUT, *registered.get(root, ()))
        for folder in candidates:
            if folder in seen or not folder.is_dir() or folder.resolve() != folder:
                continue
            seen.add(folder)
            pr = {}
            if folder == standard:
                try:
                    pr = worktree.load_pr(tree["path"]) or {}
                except (OSError, ValueError):
                    pass  # Can be observed while `start` rewrites pr.json.
            collected = {}
            try:
                evidence = folder / "evidence.json"
                if not evidence.is_symlink():
                    collected = json.loads(evidence.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                pass  # The output may consist only of an existing brief.
            pr = pr or collected.get("pr") or {}
            if not pr and not collected:
                try:
                    pr = (worktree.load_report(folder) or {}).get("pr") or {}
                except (OSError, ValueError):
                    pass  # The report may be in the process of being written.
            if not pr and not collected and not any((folder / name).is_file()
                                                    for name in ("report.validated.json", "brief.md")):
                continue
            yield ReviewOutput(tree, folder, pr, collected)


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
        action = ("Refresh and review the new head" if row["head_stale"]
                  else "Refresh the brief for the collected change")
        return "review", action
    if row.get("rerun_pending"):
        return "review", "Finish reviewing the categories affected by answers"
    if row["unresolved"]:
        return "maintainer", RESOLVE_ANSWERS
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
    if row["number"] is None:
        return "maintainer", READ_BRIEF
    if not row["live"] or row["ci"] != "SUCCESS":
        return "maintainer", "Verify GitHub checks"
    if row["mergeable"] != "MERGEABLE":
        return "maintainer", "Verify mergeability"
    return "maintainer", READ_BRIEF


def brief_path(folder):
    brief = folder / "brief.md"
    if not brief.is_symlink() and brief.is_file() and folder.resolve() == folder:
        return brief
    return None


def status_row(output, remote, fresh):
    w, pr, folder = output.tree, output.pr, output.folder
    local_error = None
    report, bindings, rerun_pending = None, {}, False
    try:
        report = worktree.load_report(folder)
        row = worktree.status_row(w, pr, report, folder)
        if report is None and brief_path(folder):
            row["stage"] = "briefed"
        if report is not None:
            answer_state = answers.load_state(folder)
            if "answer_round" in report:
                rerun_pending = report["answer_round"] != answer_state["rounds"]
            else:
                # Briefs written before answer rounds were recorded still carry the applied answers.
                rerun_pending = (report.get("answers") or []) != list(answer_state["applied"].values())
                before = folder / answers.BEFORE_FILE
                if not rerun_pending and answer_state["rounds"] and before.is_file():
                    rerun_pending = report == json.loads(before.read_text(encoding="utf-8"))
            if rerun_pending:
                row["stage"] = "reviewing"
    except (OSError, ValueError):
        local_error = "Review data is temporarily unreadable."
        row = {"stage": "started", "open_questions": None, "unapplied_answers": None, "verdicts": None}
    try:
        bindings = answers.bind(folder, report or {}, record=False)
    except (OSError, ValueError):
        local_error = "The finding requests or holds are temporarily unreadable."
    found = (report or {}).get("findings") or []
    holds = [r for r in bindings.get("hold", []) if r["state"] not in ("missing", "stale")]
    held = {r["finding"]["id"] for r in holds if r["finding"]}
    reviewed = (report or {}).get("repo") or {}
    collected = output.collected.get("repo") or {}
    report_head = reviewed.get("head")
    diff_stale = bool(reviewed.get("diff_id") and collected.get("diff_id") and
                      reviewed["diff_id"] != collected["diff_id"])
    head_stale = False
    key = output.key
    name, number = key or ("", None)
    if key:
        known_head = pr.get("head") or pr.get("head_commit")
        head = (remote or {}).get("headRefOid") or known_head
        collected_head = collected.get("head")
        if collected_head in (None, "WORKTREE"):
            collected_head = collected.get("head_commit")
        head_stale = any(validate.superseded(candidate, head)
                         for candidate in (known_head, report_head, collected_head))
        stale = diff_stale or head_stale or report_head == "WORKTREE"
    else:
        head = collected.get("head") or report_head or w.get("head")
        stale = diff_stale
    title = pr.get("title") or (report or {}).get("title") or w.get("branch") or Path(w["path"]).name
    row.update(
        id=output.token, number=number, title=title, author=pr.get("author"),
        path=w["path"], branch=w.get("branch"), repository=name, live=fresh and remote is not None,
        url=f"https://github.com/{name}/pull/{number}" if name else None,
        state=(remote or {}).get("state") or pr.get("state"), head=head, report_head=report_head, stale=stale,
        head_stale=head_stale, rerun_pending=rerun_pending,
        draft=(remote or {}).get("isDraft"), mergeable=(remote or {}).get("mergeable"), ci=(remote or {}).get("ci"),
        local_error=local_error, unresolved=answers.unresolved(bindings) if report else [],
        whole_hold=any(r["state"] == "review" for r in holds),
        holds=[r["entry"]["until"] for r in holds],
        changes=sum(r["finding"] is not None and r["finding"]["id"] not in held
                    for r in bindings.get("change", [])),
        findings={s: sum(f.get("severity") == s and f.get("id") not in held for f in found)
                  for s in FINDING_WEIGHTS},
        brief=f"/brief/{output.token}" if brief_path(folder) else None,
    )
    row["queue"], row["action"] = action_for(row)
    row["action_url"] = (f"{row['brief']}#{ANSWERS_ANCHOR}"
                         if row["action"] == RESOLVE_ANSWERS and row["brief"] else None)
    row["finding_score"] = (sum(row["findings"][severity] * weight for severity, weight in FINDING_WEIGHTS.items())
                            if report is not None and not stale and not rerun_pending and not local_error else None)
    return row


def merge_order(row):
    """Prioritize merge candidates, then sort current PR reviews by finding score."""
    score = row["finding_score"]
    passing = (row["live"] and row["ci"] == "SUCCESS" and row["mergeable"] == "MERGEABLE"
               and not row["draft"])
    if row["queue"] == "archived":
        group = 4
    elif row["number"] is None:
        group = 3
    elif score is None or row["brief"] is None:
        group = 2
    elif row["state"] == "OPEN" and passing and row["action"] == READ_BRIEF:
        group = 0
    else:
        group = 1
    return group, score if score is not None else float("inf"), not passing, -(row["number"] or 0), row["title"]


def render_answer_issues(folder):
    """Show current binding issues beside the saved brief without recording any changes."""
    try:
        report = worktree.load_report(folder)
        if report is None:
            return ""
        bindings = answers.bind(folder, report, record=False)
    except (OSError, ValueError):
        return ""

    items = []
    for kind, index, row in answers.unresolved_entries(bindings):
        label = "Change request" if kind == "change" else "Hold"
        ref = escape(json.dumps(row["entry"]["finding"], ensure_ascii=False))
        parts = [f"<p><strong>{label} {index}</strong> · <code>finding = {ref}</code></p>"]
        if row.get("previous_title"):
            parts.append(f"<p>Originally pointed to “{escape(row['previous_title'])}”.</p>")
        if row.get("current_title"):
            parts.append(f"<p>The reference now points to “{escape(row['current_title'])}”.</p>")
        else:
            parts.append(f"<p><code>{ref}</code> is absent from the current brief.</p>")
        items.append("<li>" + "".join(parts) + "</li>")
    if not items:
        return ""

    return f"""<section id="{ANSWERS_ANCHOR}" class="answer-issues" aria-labelledby="answer-issues-heading">
<h2 id="answer-issues-heading">Entries to resolve in <code>answers.toml</code></h2>
<ul>{''.join(items)}</ul>
<p>Remove entries for completed work. For requests that still apply, update the <code>finding</code> reference
to the intended finding in this brief.</p>
</section>"""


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
                latest = github_status(output.key for output in reviews(repo) if output.key is not None)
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
                rows = [status_row(output, statuses.get(output.key), connection == "live")
                        for output in reviews(repo)]
                rows.sort(key=merge_order)
                self.send_body("application/json", json.dumps({
                    "reviews": rows, "github": connection, "checked_at": checked_at, "finding_weights": FINDING_WEIGHTS,
                }).encode())
            else:
                match = re.fullmatch(r"/brief/([a-f0-9]{16})(\.md)?", route)
                if match:
                    self.send_brief(match[1], raw=bool(match[2]))
                else:
                    self.send_error(404)

        def send_brief(self, token, raw):
            review = next((output for output in reviews(repo) if output.token == token), None)
            path = brief_path(review.folder) if review else None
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
            title = f"PR #{review.key[1]} review" if review.key else "Local review"
            try:
                body = render_brief(markdown, pandoc) if pandoc else "<pre>" + escape(markdown.decode()) + "</pre>"
            except (OSError, subprocess.SubprocessError, ValueError):
                self.send_error(500, "Markdown rendering failed")
                return
            issues = render_answer_issues(review.folder)
            html = f"""<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title}</title><link rel="stylesheet" href="/dashboard.css">
<main class="report"><nav><a href="/">← All reviews</a><a href="/brief/{token}.md">Download Markdown</a></nav>
{issues}<article>{body}</article></main></html>"""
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
