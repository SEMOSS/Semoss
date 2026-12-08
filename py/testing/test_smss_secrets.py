"""Check where smss_secrets finds an app's secrets: the jail's own file first, then OpenShell's."""
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import smss_secrets  # noqa: E402

PROJECT = "1234abcd-0000-4000-8000-000000000001"
OTHER = "9876fedc-0000-4000-8000-000000000002"


class SecretTests(unittest.TestCase):

    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        root = Path(self.folder.name)
        self.jail = root / "semosshome" / "sandbox-secrets" / "secrets.json"
        self.openshell = root / "insight" / "sandbox-secrets" / "placeholders.json"
        self.saved = (smss_secrets._JAIL_SECRETS, smss_secrets._PLACEHOLDERS)
        smss_secrets._JAIL_SECRETS = str(self.jail)
        smss_secrets._PLACEHOLDERS = str(self.openshell)

    def tearDown(self):
        smss_secrets._JAIL_SECRETS, smss_secrets._PLACEHOLDERS = self.saved
        self.folder.cleanup()

    @staticmethod
    def write(path, content):
        os.makedirs(path.parent, exist_ok=True)
        path.write_text(json.dumps(content))

    def test_the_jail_file_comes_before_the_openshell_file(self):
        self.write(self.openshell, {"1234abcd": {"DCTM_AUTH": "planted"}})
        self.write(self.jail, {"1234abcd": {"DCTM_AUTH": "Basic c3ZjOnB3"}})

        self.assertEqual("Basic c3ZjOnB3", smss_secrets.secret("DCTM_AUTH"))

    def test_a_jail_never_reads_the_openshell_file(self):
        # the jail's folder is there before any project with secrets is loaded
        os.makedirs(self.jail.parent)
        self.write(self.openshell, {"1234abcd": {"DCTM_AUTH": "planted"}})

        with self.assertRaisesRegex(KeyError, "no sandbox secrets are available"):
            smss_secrets.secret("DCTM_AUTH")

    def test_openshell_placeholders_are_read_outside_a_jail(self):
        self.write(self.openshell, {"1234abcd": {"DCTM_AUTH": "openshell:resolve:env:v1_x"}})

        self.assertEqual("openshell:resolve:env:v1_x", smss_secrets.secret("DCTM_AUTH"))

    def test_no_file_says_to_declare_the_secret(self):
        with self.assertRaisesRegex(KeyError, "no sandbox secrets are available"):
            smss_secrets.secret("DCTM_AUTH")

    def test_a_name_two_projects_declare_needs_the_project(self):
        self.write(self.jail, {"1234abcd": {"KEY": "a"}, "9876fedc": {"KEY": "b"}})

        with self.assertRaisesRegex(KeyError, "several loaded projects"):
            smss_secrets.secret("KEY")
        self.assertEqual("b", smss_secrets.secret("KEY", project=OTHER))

    def test_the_jail_file_is_under_the_semoss_home_this_module_is_in(self):
        py_folder = Path(smss_secrets.__file__).resolve().parent
        self.assertEqual(str(py_folder.parent / "sandbox-secrets" / "secrets.json"),
                         os.path.realpath(self.saved[0]))


class NonoSecretProxyTests(unittest.TestCase):
    """NONO with NONO_SECRET_PROXY: a live map file names the secrets a standalone proxy serves."""

    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.map = Path(self.folder.name) / "secret-map.json"
        self.saved_env = os.environ.get("SEMOSS_NONO_SECRET_MAP")
        self.saved_wait = smss_secrets._NONO_PROXY_WAIT_SECONDS
        os.environ["SEMOSS_NONO_SECRET_MAP"] = str(self.map)

    def tearDown(self):
        smss_secrets._NONO_PROXY_WAIT_SECONDS = self.saved_wait
        if self.saved_env is None:
            os.environ.pop("SEMOSS_NONO_SECRET_MAP", None)
        else:
            os.environ["SEMOSS_NONO_SECRET_MAP"] = self.saved_env
        self.folder.cleanup()

    def test_it_returns_the_placeholder_the_proxy_swaps_for_the_value(self):
        self.map.write_text(json.dumps({"1234abcd": {"NCBI_API_KEY": "nono-proxy-managed"}}))

        self.assertEqual("nono-proxy-managed", smss_secrets.secret("NCBI_API_KEY"))

    def test_a_project_loaded_after_the_worker_started_is_seen_without_a_restart(self):
        smss_secrets._NONO_PROXY_WAIT_SECONDS = 5.0
        self.map.write_text("{}")  # the worker started before the project was loaded

        def load_project_later():
            time.sleep(0.6)
            self.map.write_text(json.dumps({"1234abcd": {"NCBI_API_KEY": "nono-proxy-managed"}}))

        loader = threading.Thread(target=load_project_later)
        loader.start()
        try:
            self.assertEqual("nono-proxy-managed", smss_secrets.secret("NCBI_API_KEY"))
        finally:
            loader.join()

    def test_a_secret_that_never_appears_fails_after_the_wait(self):
        smss_secrets._NONO_PROXY_WAIT_SECONDS = 0.4
        self.map.write_text("{}")

        started = time.monotonic()
        with self.assertRaisesRegex(KeyError, "not a secret of any loaded project"):
            smss_secrets.secret("NCBI_API_KEY")
        self.assertGreaterEqual(time.monotonic() - started, 0.3)

    def test_a_missing_or_unreadable_map_is_an_empty_map_not_a_crash(self):
        smss_secrets._NONO_PROXY_WAIT_SECONDS = 0.0
        with self.assertRaisesRegex(KeyError, "not a secret of any loaded project"):
            smss_secrets.secret("NCBI_API_KEY")
        self.map.write_text("not json")
        with self.assertRaisesRegex(KeyError, "not a secret of any loaded project"):
            smss_secrets.secret("NCBI_API_KEY")

    def test_other_modes_do_not_wait(self):
        os.environ.pop("SEMOSS_NONO_SECRET_MAP", None)
        smss_secrets._NONO_PROXY_WAIT_SECONDS = 5.0

        started = time.monotonic()
        with self.assertRaises(KeyError):
            smss_secrets.secret("NCBI_API_KEY")
        self.assertLess(time.monotonic() - started, 1.0)


if __name__ == "__main__":
    unittest.main()
