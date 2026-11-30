import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from reviewlib import answers, dashboard, worktree  # noqa: E402


class DashboardTest(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.tree = {"path": scratch.name, "branch": "review/pr1"}
        self.folder = Path(scratch.name) / ".review"
        self.folder.mkdir()
        self.metadata = {"number": 1, "head": "a" * 40, "state": "OPEN", "gh_repo": "example/dagger"}
        self.remote = {"state": "OPEN", "headRefOid": self.metadata["head"], "mergeable": "MERGEABLE", "ci": "SUCCESS"}

    def row(self):
        output = dashboard.ReviewOutput(self.tree, self.folder, self.metadata, {})
        return dashboard.status_row(output, self.remote, fresh=True)

    def test_superseded_and_merged_reviews(self):
        self.remote["headRefOid"] = "b" * 40
        self.assertTrue(self.row()["stale"])
        self.assertEqual(self.row()["queue"], "review")
        (self.folder / "answers.toml").write_text('[[hold]]\nuntil = "maintainer feedback"\n')
        self.assertTrue(self.row()["stale"])
        self.assertEqual(self.row()["queue"], "waiting")
        self.remote["state"] = "MERGED"
        self.assertEqual(self.row()["queue"], "archived")

    def test_github_refresh_updates_checks_and_marks_a_new_head_stale(self):
        head = self.metadata["head"]
        (self.folder / "report.validated.json").write_text(json.dumps({"repo": {"head": head}}))
        (self.folder / "brief.md").write_text("# Review")
        output = dashboard.ReviewOutput(self.tree, self.folder, self.metadata, {})

        def refresh(remote_head, state):
            pr = {"state": "OPEN", "headRefOid": remote_head, "isDraft": False,
                  "mergeable": "MERGEABLE", "commits": {"nodes": [
                      {"commit": {"oid": remote_head, "statusCheckRollup": {"state": state}}},
                  ]}}
            response = mock.Mock(stdout=json.dumps({"data": {"r0": {"p1": pr}}}))
            with mock.patch.object(dashboard.subprocess, "run", return_value=response) as run:
                statuses = dashboard.github_status([output.key])
            command = run.call_args.args[0]
            self.assertEqual(command[:3], ["gh", "api", "graphql"])
            self.assertIn("p1: pullRequest(number: 1)", command[-1])
            return dashboard.status_row(output, statuses[output.key], fresh=True)

        self.assertEqual(dashboard.merge_order(refresh(head, "SUCCESS"))[0], 0)
        failing = refresh(head, "FAILURE")
        self.assertEqual(failing["ci"], "FAILURE")
        self.assertEqual(failing["action"], "Inspect failed GitHub checks")
        superseded = refresh("b" * 40, "SUCCESS")
        self.assertTrue(superseded["stale"])
        self.assertEqual(superseded["action"], "Refresh and review the new head")
        self.assertIsNone(superseded["finding_score"])

    def test_merge_order_uses_weighted_findings_after_ready_candidates(self):
        (self.folder / "brief.md").write_text("# Branch brief")

        def ranked(number, severities, **remote):
            report = {
                "repo": {"head": self.metadata["head"]},
                "categories": {"tested": {"verdict": "pass"}},
                "findings": [{"id": f"F{i}", "severity": severity}
                             for i, severity in enumerate(severities, start=1)],
            }
            (self.folder / "report.validated.json").write_text(json.dumps(report))
            output = dashboard.ReviewOutput(self.tree, self.folder, {**self.metadata, "number": number}, {})
            return dashboard.status_row(output, {**self.remote, **remote}, fresh=True)

        blocker = ranked(5, ["blocker", "should-fix", "nit"])
        should_fix = ranked(4, ["should-fix", "nit"])
        failing = ranked(3, [], ci="FAILURE")
        ready = ranked(2, ["nit", "nit"])
        stale = ranked(6, [], headRefOid="b" * 40)
        archived = ranked(7, [], state="MERGED")

        self.assertEqual(blocker["finding_score"], 111)
        self.assertEqual(should_fix["finding_score"], 11)
        self.assertEqual(ready["finding_score"], 2)
        self.assertEqual(failing["finding_score"], 0)
        self.assertIsNone(stale["finding_score"])
        sorted_rows = sorted([stale, archived, blocker, should_fix, failing, ready], key=dashboard.merge_order)
        self.assertEqual([row["number"] for row in sorted_rows], [2, 3, 4, 5, 6, 7])

    def test_answer_rerun_prevents_old_brief_from_ranking_as_ready(self):
        path = self.folder / "report.validated.json"
        report = {"repo": {"head": self.metadata["head"]}, "categories": {}, "answer_round": 0}
        path.write_text(json.dumps(report))
        (self.folder / "brief.md").write_text("# Review")
        self.assertEqual(dashboard.merge_order(self.row())[0], 0)

        # An answer can be sent and later withdrawn, leaving the same answer
        # list while the old brief's round is still superseded.
        answers.save_state(self.folder, {"rounds": 2, "applied": {}})
        row = self.row()
        self.assertEqual(row["stage"], "reviewing")
        self.assertEqual(row["action"], "Finish reviewing the categories affected by answers")
        self.assertIsNone(row["finding_score"])

        path.write_text(json.dumps({**report, "answer_round": 2}))
        self.assertEqual(dashboard.merge_order(self.row())[0], 0)

        # An older brief had no round number. A rerun saves a copy of the
        # exact brief that it superseded, even when all answers are withdrawn.
        legacy = {k: v for k, v in report.items() if k != "answer_round"}
        path.write_text(json.dumps(legacy))
        (self.folder / answers.BEFORE_FILE).write_text(json.dumps(legacy))
        self.assertTrue(self.row()["rerun_pending"])

    def test_old_evidence_is_stale_before_the_first_brief(self):
        (self.folder / "pr.json").write_text(json.dumps(self.metadata))
        path = self.folder / "evidence.json"
        head = self.metadata["head"]
        path.write_text(json.dumps({"repo": {"head": "b" * 40, "head_commit": head}}))
        with mock.patch.object(worktree, "worktrees", return_value=[self.tree]), \
                mock.patch.object(worktree, "registered_outputs", return_value={}):
            output, = dashboard.reviews(self.tree["path"])
            row = dashboard.status_row(output, self.remote, fresh=True)
            self.assertTrue(row["stale"])
            self.assertEqual(row["action"], "Refresh and review the new head")

            # Refreshing a PR records its new head without moving the checkout.
            path.write_text(json.dumps({"repo": {"head": head, "head_commit": "b" * 40}}))
            output, = dashboard.reviews(self.tree["path"])
            row = dashboard.status_row(output, self.remote, fresh=True)
            self.assertFalse(row["stale"])
            self.assertEqual(row["action"], "Finish the review")

    def test_pr_brief_requires_a_current_diff_and_committed_head(self):
        (self.folder / "pr.json").write_text(json.dumps(self.metadata))
        (self.folder / "brief.md").write_text("# Review")
        path = self.folder / "report.validated.json"
        path.write_text(json.dumps({"repo": {"head": self.metadata["head"], "diff_id": "old"}}))
        (self.folder / "evidence.json").write_text(json.dumps({"repo": {"diff_id": "new"}}))
        with mock.patch.object(worktree, "worktrees", return_value=[self.tree]), \
                mock.patch.object(worktree, "registered_outputs", return_value={}):
            output, = dashboard.reviews(self.tree["path"])
        row = dashboard.status_row(output, self.remote, fresh=True)
        self.assertTrue(row["stale"])
        self.assertEqual(row["action"], "Refresh the brief for the collected change")
        self.assertIsNone(row["finding_score"])

        path.write_text(json.dumps({"repo": {"head": "WORKTREE", "diff_id": "new"}}))
        self.assertTrue(dashboard.status_row(output, self.remote, fresh=True)["stale"])

        path.write_text(json.dumps({"repo": {"head": self.metadata["head"], "diff_id": "new"}}))
        self.assertEqual(dashboard.merge_order(dashboard.status_row(output, self.remote, fresh=True))[0], 0)

    def test_registered_brief_keeps_pr_identity_without_colocated_evidence(self):
        output_dir = self.folder.parent / "custom-output"
        output_dir.mkdir()
        (output_dir / "report.validated.json").write_text(json.dumps({
            "pr": self.metadata, "repo": {"head": self.metadata["head"]},
        }))
        (output_dir / "brief.md").write_text("# Review")
        registry = {self.folder.parent: [output_dir]}
        with mock.patch.object(worktree, "worktrees", return_value=[self.tree]), \
                mock.patch.object(worktree, "registered_outputs", return_value=registry):
            output, = dashboard.reviews(self.tree["path"])
        self.assertEqual(output.key, ("example/dagger", 1))
        row = dashboard.status_row(output, self.remote, fresh=True)
        self.assertEqual(row["ci"], "SUCCESS")
        self.assertEqual(dashboard.merge_order(row)[0], 0)

    def test_dashboard_does_not_bind_a_maintainer_request(self):
        report = {"repo": {"head": self.metadata["head"]}, "categories": {}, "findings": [
            {"id": "F1", "title": "A finding", "severity": "blocker", "claims": []}
        ]}
        (self.folder / "report.validated.json").write_text(json.dumps(report))
        request = self.folder / "answers.toml"
        request.write_text("[[change]]\nfinding = 1\n")
        with mock.patch.object(answers, "new_tag") as new_tag:
            self.assertEqual(self.row()["changes"], 1)
        new_tag.assert_not_called()
        self.assertNotIn("binding", request.read_text())
        self.assertFalse((self.folder / "bindings.json").exists())

        answers.bind(str(self.folder), report)
        report["findings"][0]["title"] = "A different <finding>"
        (self.folder / "report.validated.json").write_text(json.dumps(report))
        (self.folder / "brief.md").write_text("# Branch brief")
        bindings = (self.folder / "bindings.json").read_bytes()
        answers_text = request.read_bytes()
        row = self.row()
        self.assertTrue(row["unresolved"])
        self.assertEqual(row["changes"], 0)
        self.assertEqual(row["action_url"], row["brief"] + "#answer-issues")
        panel = dashboard.render_answer_issues(self.folder)
        self.assertIn("Change request 1", panel)
        self.assertIn("finding = 1", panel)
        self.assertIn("Originally pointed to “A finding”", panel)
        self.assertIn("now points to “A different &lt;finding&gt;”", panel)

        report["findings"] = []
        (self.folder / "report.validated.json").write_text(json.dumps(report))
        panel = dashboard.render_answer_issues(self.folder)
        self.assertIn("Originally pointed to “A finding”", panel)
        self.assertIn("<code>1</code> is absent from the current brief", panel)
        self.assertEqual((self.folder / "bindings.json").read_bytes(), bindings)
        self.assertEqual(request.read_bytes(), answers_text)

        request.write_text("")
        self.assertEqual(dashboard.render_answer_issues(self.folder), "")
        self.assertIsNone(self.row()["action_url"])

    def test_brief_path_rejects_symlinks(self):
        other = self.folder.parent / "unrelated.md"
        other.write_text("private")
        (self.folder / "brief.md").symlink_to(other)
        self.assertIsNone(dashboard.brief_path(self.folder))

    def test_local_branch_and_custom_output_are_discoverable(self):
        root = self.folder.parent
        alternate = root / worktree.FALLBACK_OUT
        custom = root / "custom report"
        gitdir = root / ".git"
        gitdir.mkdir()
        (self.folder / "brief.md").write_text("# Branch brief")
        (self.folder / "report.validated.json").write_text(json.dumps({
            "title": "Branch review", "repo": {"head": "a" * 40, "diff_id": "first"}, "categories": {},
        }))
        for folder in (alternate, custom):
            folder.mkdir(parents=True)
            (folder / "evidence.json").write_text(json.dumps({"repo": {"head": "b" * 40}}))
        with mock.patch.object(worktree, "common_dir", return_value=str(gitdir)), \
             mock.patch.object(worktree, "worktrees", return_value=[self.tree]):
            worktree.register_output(str(root), str(custom))
            worktree.register_output(str(root), str(custom))
            outputs = {r.folder: r for r in dashboard.reviews(str(root))}
            self.assertEqual(set(outputs), {self.folder, alternate, custom})
            self.assertEqual(len({r.token for r in outputs.values()}), 3)
            self.assertTrue(all(r.key is None for r in outputs.values()))
            local = dashboard.status_row(outputs[self.folder], None, fresh=True)
            self.assertEqual(local["title"], "Branch review")
            self.assertEqual(local["stage"], "briefed")
            self.assertEqual(local["action"], "Read the brief and decide")
            self.assertIsNotNone(local["brief"])
            self.assertEqual(dashboard.status_row(outputs[custom], None, fresh=True)["stage"], "collected")

            (self.folder / "evidence.json").write_text(json.dumps({"repo": {"diff_id": "second"}}))
            updated = next(r for r in dashboard.reviews(str(root)) if r.folder == self.folder)
            self.assertTrue(dashboard.status_row(updated, None, fresh=True)["stale"])

    def test_pr_collected_without_start_retains_github_identity(self):
        collected = {"pr": {"number": 7, "url": "https://github.com/example/dagger/pull/7", "head_commit": "a" * 40}}
        (self.folder / "evidence.json").write_text(json.dumps(collected))
        with mock.patch.object(worktree, "registered_outputs", return_value={}), \
             mock.patch.object(worktree, "worktrees", return_value=[self.tree]):
            output, = dashboard.reviews(str(self.folder.parent))
        self.assertEqual(output.key, ("example/dagger", 7))
        row = dashboard.status_row(output, None, fresh=False)
        self.assertEqual(row["head"], "a" * 40)
        self.assertEqual(row["stage"], "collected")

    @unittest.skipUnless(shutil.which("pandoc"), "requires Pandoc")
    def test_brief_markup_is_sanitized(self):
        markdown = (b'<details><summary>Findings</summary>\n\n**Bold**\n\n</details>\n\n'
                    b'<script>alert(1)</script>\n\n[unsafe](javascript:alert(1))\n\n'
                    b'[safe](https://github.com/)\n\n![image](https://example.com/image.png)')
        html = dashboard.render_brief(markdown, shutil.which("pandoc"))
        self.assertIn("<details><summary>Findings</summary>", html)
        self.assertIn("<strong>Bold</strong>", html)
        self.assertIn('href="https://github.com/"', html)
        self.assertNotIn("<script>", html)
        self.assertNotIn("javascript:", html)
        self.assertNotIn("<img", html)
