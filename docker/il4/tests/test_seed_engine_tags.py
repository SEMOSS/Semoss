import importlib.util
import json
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

IL4 = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("seed_engine_tags", IL4 / "seed_engine_tags.py")
tags = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tags)

GOOD = json.dumps([
    {"type": "MODEL", "name": "Claude Sonnet 5-5", "tags": ["text-generation"]},
    {"name": "Titan Embed Text V2", "tags": ["embeddings", "vector"]},
])


class RowsTests(unittest.TestCase):
    def test_nothing_configured_is_fine(self):
        for raw in (None, "", "   "):
            self.assertEqual(tags.rows(raw), [])

    def test_rows_are_one_per_tag_and_the_type_defaults_to_model(self):
        self.assertEqual(tags.rows(GOOD), [
            ("MODEL", "Claude Sonnet 5-5", "text-generation"),
            ("MODEL", "Titan Embed Text V2", "embeddings"),
            ("MODEL", "Titan Embed Text V2", "vector"),
        ])

    def test_bad_values_are_refused(self):
        bad = [
            "not json", "{}", "[1]", json.dumps([{"name": "x"}]),
            json.dumps([{"name": "x", "tags": []}]), json.dumps([{"name": "x", "tags": ["Upper"]}]),
            json.dumps([{"name": "x", "tags": ["a", "a"]}]), json.dumps([{"name": "bad\tname", "tags": ["a"]}]),
            json.dumps([{"name": "", "tags": ["a"]}]), json.dumps([{"type": "ROBOT", "name": "x", "tags": ["a"]}]),
            json.dumps([{"name": "x'; DROP TABLE engine;--", "tags": ["a"]}]),
        ]
        for raw in bad:
            with self.assertRaises(tags.ConfigurationError, msg=raw):
                tags.rows(raw)

    def test_too_many_entries_are_refused(self):
        raw = json.dumps([{"name": "m%d" % i, "tags": ["a"]} for i in range(tags.MAX_ENTRIES + 1)])
        with self.assertRaises(tags.ConfigurationError):
            tags.rows(raw)


class PrepareTests(unittest.TestCase):
    def run_prepare(self, raw):
        with tempfile.TemporaryDirectory() as root:
            target = os.path.join(root, "tags.tsv")
            env = {} if raw is None else {"SEMOSS_ENGINE_TAGS": raw}
            code = tags.main(["seed_engine_tags.py", "prepare", target], env)
            content = Path(target).read_text() if os.path.exists(target) else None
            mode = os.stat(target).st_mode & 0o777 if content is not None else None
            return code, content, mode

    def test_writes_tab_separated_rows_with_a_private_mode(self):
        code, content, mode = self.run_prepare(GOOD)
        self.assertEqual(code, 0)
        self.assertEqual(content, "MODEL\tClaude Sonnet 5-5\ttext-generation\n"
                                  "MODEL\tTitan Embed Text V2\tembeddings\nMODEL\tTitan Embed Text V2\tvector\n")
        self.assertEqual(mode, 0o600)

    def test_a_bad_value_exits_1_and_writes_nothing(self):
        code, content, _ = self.run_prepare("[{")
        self.assertEqual(code, 1)
        self.assertIsNone(content)

    def test_wrong_arguments_exit_2(self):
        self.assertEqual(tags.main(["seed_engine_tags.py"], {}), 2)
        self.assertEqual(tags.main(["seed_engine_tags.py", "apply", "x"], {}), 2)


@unittest.skipUnless(shutil.which("javac"), "javac is not installed")
class AppliesTests(unittest.TestCase):
    def test_the_applier_compiles(self):
        with tempfile.TemporaryDirectory() as out:
            result = subprocess.run(["javac", "-d", out, str(IL4 / "EngineTagSeed.java")], capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
