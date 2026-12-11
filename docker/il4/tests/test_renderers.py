"""Unit tests for the startup renderers .
Run by the build before any image is produced:
    python3 -m unittest discover -s tests
"""
import importlib.util
import json
import os
import re
import xml.dom.minidom
import xml.parsers.expat
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
OVERLAY = os.path.dirname(HERE)  # docker/il4

PREFIXES = {
    "SECURITY": "security.smss",
    "LM": "LocalMasterDatabase.smss",
    "SCHEDULER": "scheduler.smss",
    "THEMES": "themes.smss",
    "USER_TRACKING": "UserTrackingDatabase.smss",
    "MODEL_INFERENCE_LOGS": "ModelInferenceLogsDatabase.smss",
    "PROMPT": "PromptDatabase.smss",
    "AUDITLOGS": "AuditLogs.smss",
}
H2_SMSS = "#Base Properties\nENGINE\t%s\nENGINE_TYPE\tprerna.engine.impl.rdbms.H2EmbeddedServerEngine\nRDBMS_TYPE\tH2_DB\nUSERNAME\tsa\nCONNECTION_URL\tjdbc:h2:nio:@BaseFolder@/db/@ENGINE@/database\nDATABASE_ZONEID UTC\n"


def read_file(path):
    with open(path) as handle:
        return handle.read()


def run(script, env, **extra):
    full = {"PATH": os.environ.get("PATH", "")}
    full.update(env)
    return subprocess.run([sys.executable, os.path.join(OVERLAY, script)], env=full,
                          capture_output=True, text=True, **extra)


class SystemDatabaseRenderer(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        for filename in PREFIXES.values():
            with open(os.path.join(self.tmp.name, filename), "w") as handle:
                handle.write(H2_SMSS % filename)

    def tearDown(self):
        self.tmp.cleanup()

    def env(self, prefixes=PREFIXES, **overrides):
        values = {"SEMOSS_SYSTEM_DB_DIR": self.tmp.name}
        for prefix in prefixes:
            values["CUSTOM_%s_CONNECTION_URL" % prefix] = "jdbc:postgresql://db:5432/%s?sslmode=verify-full&a=b" % prefix.lower()
            values["CUSTOM_%s_USERNAME" % prefix] = "semoss_app"
            values["CUSTOM_%s_PASSWORD" % prefix] = "s3cretAlnum"
            values["CUSTOM_%s_DATABASE" % prefix] = prefix.lower()
        values.update(overrides)
        return values

    def read(self, filename):
        with open(os.path.join(self.tmp.name, filename)) as handle:
            return handle.read()

    def test_no_settings_leaves_h2_untouched(self):
        result = run("render_system_smss.py", {"SEMOSS_SYSTEM_DB_DIR": self.tmp.name})
        self.assertEqual(result.returncode, 0)
        self.assertIn("H2EmbeddedServerEngine", self.read("security.smss"))

    def test_require_postgres_refuses_to_start_without_settings(self):
        result = run("render_system_smss.py", {"SEMOSS_SYSTEM_DB_DIR": self.tmp.name, "SEMOSS_REQUIRE_POSTGRES": "true"})
        self.assertEqual(result.returncode, 1)
        self.assertIn("refusing to start on embedded H2", result.stderr)
        self.assertIn("H2EmbeddedServerEngine", self.read("security.smss"))

    def test_require_postgres_is_satisfied_by_a_full_configuration(self):
        result = run("render_system_smss.py", self.env(SEMOSS_REQUIRE_POSTGRES="true"))
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_all_settings_switch_every_database_to_postgres(self):
        result = run("render_system_smss.py", self.env())
        self.assertEqual(result.returncode, 0, result.stderr)
        for filename in PREFIXES.values():
            text = self.read(filename)
            self.assertIn("RDBMS_TYPE\tPOSTGRES", text)
            self.assertIn("ENGINE_TYPE\tprerna.engine.impl.rdbms.RDBMSNativeEngine", text)
            self.assertNotIn("H2EmbeddedServerEngine", text)
            self.assertIn("&a=b", text)
        self.assertNotIn("s3cretAlnum", result.stdout + result.stderr)
        mode = os.stat(os.path.join(self.tmp.name, "security.smss")).st_mode & 0o777
        self.assertEqual(mode, 0o600)

    def test_partial_configuration_refuses_to_start(self):
        result = run("render_system_smss.py", self.env(prefixes=["SECURITY", "LM"]))
        self.assertEqual(result.returncode, 1)
        self.assertIn("still on H2", result.stderr)

    def test_missing_password_refuses_to_start(self):
        env = self.env()
        del env["CUSTOM_SECURITY_PASSWORD"]
        result = run("render_system_smss.py", env)
        self.assertEqual(result.returncode, 1)
        self.assertIn("CUSTOM_SECURITY_PASSWORD", result.stderr)

    def test_backslash_in_value_is_rejected(self):
        result = run("render_system_smss.py", self.env(CUSTOM_SECURITY_PASSWORD="bad\\value"))
        self.assertEqual(result.returncode, 1)


class SocialPropertiesRenderer(unittest.TestCase):
    SAMPLE = "native_login true\ncac_login <CAC_ENABLE>\ngoogle_access_keys_allowed false\n"

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "social.properties")
        with open(self.path, "w") as handle:
            handle.write(self.SAMPLE)

    def tearDown(self):
        self.tmp.cleanup()

    def render(self, **env):
        return run("render_social_properties.py", dict({"SEMOSS_SOCIAL_PROPERTIES": self.path}, **env))

    def test_unset_changes_nothing(self):
        self.assertEqual(self.render().returncode, 0)
        self.assertEqual(read_file(self.path), self.SAMPLE, "access keys must stay off unless asked for")

    def test_true_adds_the_setting(self):
        self.assertEqual(self.render(SEMOSS_CAC_ACCESS_KEYS_ALLOWED="true").returncode, 0)
        self.assertIn("cac_access_keys_allowed\ttrue", read_file(self.path))
        self.assertIn("native_login true", read_file(self.path))

    def test_existing_line_is_replaced_not_duplicated(self):
        with open(self.path, "a") as handle:
            handle.write("cac_access_keys_allowed false\n")
        self.render(SEMOSS_CAC_ACCESS_KEYS_ALLOWED="TRUE")
        text = read_file(self.path)
        self.assertEqual(text.count("cac_access_keys_allowed"), 1)
        self.assertIn("cac_access_keys_allowed\ttrue", text)

    def test_other_values_are_rejected(self):
        result = self.render(SEMOSS_CAC_ACCESS_KEYS_ALLOWED="yes")
        self.assertEqual(result.returncode, 1)
        self.assertEqual(read_file(self.path), self.SAMPLE)


class BedrockModelRenderer(unittest.TestCase):
    MODELS = [
        {"name": "Claude Sonnet 5-5", "model": "us-gov.anthropic.claude-sonnet-5-5", "kind": "llm"},
        {"name": "Titan Embed Text V2", "model": "amazon.titan-embed-text-v2:0", "kind": "embedding"},
    ]

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp.cleanup()

    def env(self, models=None, **overrides):
        values = {"SEMOSS_MODEL_DIR": self.tmp.name, "BEDROCK_REGION": "us-gov-west-1",
                  "BEDROCK_MODELS": json.dumps(self.MODELS if models is None else models)}
        values.update(overrides)
        return values

    def files(self):
        return sorted(os.listdir(self.tmp.name))

    def test_unset_is_a_no_op(self):
        result = run("render_bedrock_models.py", {"SEMOSS_MODEL_DIR": self.tmp.name})
        self.assertEqual(result.returncode, 0)
        self.assertEqual(self.files(), [])

    def test_writes_one_file_per_model_with_stable_ids(self):
        self.assertEqual(run("render_bedrock_models.py", self.env()).returncode, 0)
        first = self.files()
        self.assertEqual(len(first), 2)
        run("render_bedrock_models.py", self.env())
        self.assertEqual(self.files(), first, "ids must be stable across restarts")
        sonnet = read_file(os.path.join(self.tmp.name, [f for f in first if f.startswith("Claude")][0]))
        self.assertIn("ENGINE_TYPE\tprerna.engine.impl.model.BedrockEngine", sonnet)
        self.assertIn("MODEL\tus-gov.anthropic.claude-sonnet-5-5", sonnet)
        self.assertIn("genai_client.BedrockClient(", sonnet)
        self.assertNotIn("ACCESS_KEY", sonnet)
        embed = read_file(os.path.join(self.tmp.name, [f for f in first if f.startswith("Titan")][0]))
        self.assertIn("genai_client.BedrockEmbedder(", embed)

    def test_temperature_flag_is_written_only_when_given(self):
        models = [
            {"name": "No Temp", "model": "us-gov.anthropic.claude-sonnet-5-5", "kind": "llm", "temperature": False},
            {"name": "With Temp", "model": "amazon.nova-pro-v1:0", "kind": "llm", "temperature": True},
            {"name": "Unspecified", "model": "amazon.nova-lite-v1:0", "kind": "llm"},
        ]
        self.assertEqual(run("render_bedrock_models.py", self.env(models=models)).returncode, 0)
        text = {f.split("__")[0]: read_file(os.path.join(self.tmp.name, f)) for f in self.files()}
        self.assertIn("TEMPERATURE\tfalse", text["No Temp"])
        self.assertIn("TEMPERATURE\ttrue", text["With Temp"])
        self.assertNotIn("TEMPERATURE", text["Unspecified"])

    def test_reasoning_flag_is_written_only_when_given(self):
        models = [
            {"name": "No Think", "model": "us-gov.anthropic.claude-sonnet-5-5", "kind": "llm", "reasoning": False},
            {"name": "Unspecified", "model": "amazon.nova-pro-v1:0", "kind": "llm"},
        ]
        self.assertEqual(run("render_bedrock_models.py", self.env(models=models)).returncode, 0)
        text = {f.split("__")[0]: read_file(os.path.join(self.tmp.name, f)) for f in self.files()}
        self.assertIn("REASONING\tfalse", text["No Think"])
        self.assertNotIn("REASONING", text["Unspecified"])

    def test_non_boolean_reasoning_is_rejected(self):
        bad = [{"name": "x", "model": "m", "kind": "llm", "reasoning": "no"}]
        self.assertEqual(run("render_bedrock_models.py", self.env(models=bad)).returncode, 1)

    def test_non_boolean_temperature_is_rejected(self):
        bad = [{"name": "x", "model": "m", "kind": "llm", "temperature": "false"}]
        result = run("render_bedrock_models.py", self.env(models=bad))
        self.assertEqual(result.returncode, 1)

    def test_bad_input_is_rejected(self):
        cases = {
            "invalid json": self.env(BEDROCK_MODELS="{not json"),
            "empty list": self.env(models=[]),
            "bad name": self.env(models=[{"name": "bad/name", "model": "m", "kind": "llm"}]),
            "quote injection": self.env(models=[{"name": "x", "model": "m'; import os", "kind": "llm"}]),
            "unknown kind": self.env(models=[{"name": "x", "model": "m", "kind": "image"}]),
            "duplicate names": self.env(models=[self.MODELS[0], self.MODELS[0]]),
            "no region": self.env(BEDROCK_REGION=""),
        }
        for label, env in cases.items():
            with self.subTest(label):
                result = run("render_bedrock_models.py", env)
                self.assertEqual(result.returncode, 1, label)
                self.assertIn("render_bedrock_models", result.stderr)


if __name__ == "__main__":
    unittest.main()
