import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from reviewlib import answers, dashboard  # noqa: E402


class DashboardTest(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.tree = {"path": scratch.name, "branch": "review/pr1"}
        self.folder = Path(scratch.name) / ".review"
        self.folder.mkdir()
        self.metadata = {"number": 1, "head": "a" * 40, "state": "OPEN"}
        self.key = "example/dagger", 1
        self.remote = {"state": "OPEN", "headRefOid": self.metadata["head"], "mergeable": "MERGEABLE", "ci": "SUCCESS"}

    def row(self):
        return dashboard.status_row("test", self.key, self.tree, self.metadata, self.remote, fresh=True)

    def test_superseded_and_merged_reviews(self):
        self.remote["headRefOid"] = "b" * 40
        self.assertTrue(self.row()["stale"])
        self.assertEqual(self.row()["queue"], "review")
        (self.folder / "answers.toml").write_text('[[hold]]\nuntil = "maintainer feedback"\n')
        self.assertTrue(self.row()["stale"])
        self.assertEqual(self.row()["queue"], "waiting")
        self.remote["state"] = "MERGED"
        self.assertEqual(self.row()["queue"], "archived")

    def test_dashboard_does_not_bind_a_maintainer_request(self):
        report = {"repo": {"head": self.metadata["head"]}, "categories": {}, "findings": [
            {"id": "F1", "title": "A finding", "severity": "blocker", "claims": []}
        ]}
        (self.folder / "report.validated.json").write_text(json.dumps(report))
        request = self.folder / "answers.toml"
        request.write_text("[[change]]\nfinding = 1\n")
        self.assertEqual(self.row()["changes"], 1)
        self.assertNotIn("binding", request.read_text())
        self.assertFalse((self.folder / "bindings.json").exists())

        answers.bind(str(self.folder), report)
        report["findings"][0]["title"] = "A different finding"
        (self.folder / "report.validated.json").write_text(json.dumps(report))
        bindings = (self.folder / "bindings.json").read_bytes()
        self.assertTrue(self.row()["unresolved"])
        self.assertEqual(self.row()["changes"], 0)
        self.assertEqual((self.folder / "bindings.json").read_bytes(), bindings)

    def test_brief_path_rejects_symlinks(self):
        other = self.folder.parent / "unrelated.md"
        other.write_text("private")
        (self.folder / "brief.md").symlink_to(other)
        self.assertIsNone(dashboard.brief_path(self.tree))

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
