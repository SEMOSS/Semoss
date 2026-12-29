"""Project skill discovery for the explicit Claude Code harness."""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from genai_client.agents.claude_code import claude_code_client


class ClaudeCodeSkillsTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.client = claude_code_client.ClaudeCodeClient(
            cwd_path=folder.name,
            room_id=str(uuid4()),
            model="test",
            access_key="",
            secret_key="",
        )
        self.sdk = self.enterContext(patch.object(claude_code_client, "ClaudeSDKClient"))

    async def test_legacy_only_project_needs_no_additional_directory(self):
        (self.root / ".claude/skills/local").mkdir(parents=True)
        async with self.client._connect():
            options = self.sdk.call_args.args[0]
            self.assertEqual(options.cwd, str(self.root))
            self.assertEqual(options.setting_sources, ["project"])
            self.assertEqual(options.add_dirs, [])
        self.assertFalse((self.root / ".agents").exists())

    async def test_skill_view_lasts_only_for_the_connection_even_on_failure(self):
        skill = self.root / ".agents/skills/example"
        skill.mkdir(parents=True)
        (skill / "SKILL.md").write_text("Instructions")
        legacy = self.root / ".claude/skills/local"
        legacy.mkdir(parents=True)
        (legacy / "SKILL.md").write_text("Local")

        with self.assertRaisesRegex(RuntimeError, "interrupted"):
            async with self.client._connect():
                options = self.sdk.call_args.args[0]
                self.assertEqual(options.cwd, str(self.root))
                view = Path(options.add_dirs[0])
                entry = view / ".claude/skills/example/SKILL.md"
                self.assertEqual(entry.read_text(), "Instructions")
                self.assertEqual(list(legacy.parent.iterdir()), [legacy])
                raise RuntimeError("interrupted")

        self.assertFalse(view.exists())
        self.assertEqual((legacy / "SKILL.md").read_text(), "Local")
        self.assertEqual((skill / "SKILL.md").read_text(), "Instructions")

    async def test_copy_fallback_includes_skill_references(self):
        references = self.root / ".agents/skills/example/references"
        references.mkdir(parents=True)
        (references / "guide.md").write_text("Guide")
        with patch.object(Path, "symlink_to", side_effect=PermissionError):
            async with self.client._connect():
                view = Path(self.sdk.call_args.args[0].add_dirs[0])
                guide = view / ".claude/skills/example/references/guide.md"
                self.assertEqual(guide.read_text(), "Guide")
        self.assertFalse(view.exists())
        self.assertFalse((self.root / ".claude").exists())
