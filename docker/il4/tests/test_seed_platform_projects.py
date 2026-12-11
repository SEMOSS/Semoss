import hashlib
import importlib.util
import os
import tempfile
import unittest
from pathlib import Path

IL4 = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("seed_platform_projects", IL4 / "seed_platform_projects.py")
seed = importlib.util.module_from_spec(spec)
spec.loader.exec_module(seed)

ENV = {"SEMOSS_STORAGE_PROVIDER": "AWS", "S3_BUCKET": "il4-data-123-us-gov-west-1", "S3_REGION": "us-gov-west-1"}


class NoSuchKey(Exception):
    pass


class FakeS3:
    """Just enough of the S3 client: an in-memory bucket."""

    class exceptions:
        NoSuchKey = NoSuchKey

    def __init__(self):
        self.objects = {}
        self.puts = []

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise NoSuchKey(Key)
        data = self.objects[Key]

        class Body:
            def read(self_inner):
                return data

        return {"Body": Body()}

    def put_object(self, Bucket, Key, Body):
        self.puts.append(Key)
        self.objects[Key] = Body if isinstance(Body, bytes) else Body.read()

    def list_objects_v2(self, Bucket, Prefix, ContinuationToken=None):
        keys = sorted(k for k in self.objects if k.startswith(Prefix))
        start = int(ContinuationToken or 0)
        chunk = keys[start:start + 2]  # tiny pages, to exercise the continuation
        page = {"Contents": [{"Key": k, "Size": len(self.objects[k]),
                              "ETag": '"%s"' % hashlib.md5(self.objects[k]).hexdigest()} for k in chunk]}
        if start + 2 < len(keys):
            page.update(IsTruncated=True, NextContinuationToken=str(start + 2))
        return page


def make_home(root):
    project = Path(root) / "project"
    for pid, files in {
        "database-maker": {"app_root/version/assets/portals/index.html": b"<html>maker</html>", "app_root/version/x.py": b"print(1)"},
        "mcp": {"app_root/version/mcp.json": b"{}"},
    }.items():
        for relative, data in files.items():
            path = project / ("platform__" + pid) / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
        (project / ("platform__" + pid + ".smss")).write_bytes(b"PROJECT\t" + pid.encode() + b"\n")
    # not a platform project: must never be uploaded
    other = project / "mine__abc" / "app_root"
    other.mkdir(parents=True)
    (other / "secret.txt").write_bytes(b"user data")
    (project / "mine__abc.smss").write_bytes(b"PROJECT\tabc\n")
    return project


class SettingsTests(unittest.TestCase):
    def test_other_storage_does_nothing(self):
        self.assertIsNone(seed.settings({}))
        self.assertIsNone(seed.settings({"SEMOSS_STORAGE_PROVIDER": "AZURE", "S3_BUCKET": "b"}))

    def test_s3_and_aws_both_turn_it_on_and_it_can_be_switched_off(self):
        self.assertIsNotNone(seed.settings(dict(ENV, SEMOSS_STORAGE_PROVIDER="s3")))
        self.assertIsNone(seed.settings(dict(ENV, SEMOSS_SEED_PLATFORM_PROJECTS="false")))

    def test_defaults(self):
        config = seed.settings(ENV)
        self.assertEqual(config["prefix"], "semoss-project")
        self.assertEqual(config["project_dir"], "/opt/semosshome/project")

    def test_a_missing_or_bad_bucket_or_region_is_refused(self):
        for change in ({"S3_BUCKET": ""}, {"S3_BUCKET": "Bad_Bucket"}, {"S3_REGION": "", "AWS_REGION": ""}, {"S3_REGION": "mars"}):
            with self.assertRaises(seed.ConfigurationError, msg=change):
                seed.settings(dict(ENV, **change))

    def test_the_region_falls_back_to_aws_region(self):
        env = {k: v for k, v in ENV.items() if k != "S3_REGION"}
        self.assertEqual(seed.settings(dict(env, AWS_REGION="us-gov-east-1"))["region"], "us-gov-east-1")

    def test_a_prefix_cannot_climb_out(self):
        with self.assertRaises(seed.ConfigurationError):
            seed.settings(dict(ENV, SEMOSS_PROJECT_PREFIX="a/../b"))


class EntriesTests(unittest.TestCase):
    def test_keys_match_what_semoss_reads(self):
        with tempfile.TemporaryDirectory() as root:
            keys = [key for key, _ in seed.entries(str(make_home(root)), "semoss-project")]
        self.assertIn("semoss-project/database-maker/app_root/version/assets/portals/index.html", keys)
        self.assertIn("semoss-project/mcp/app_root/version/mcp.json", keys)
        self.assertIn("semoss-project/database-maker-smss/platform__database-maker.smss", keys)
        self.assertEqual(keys, sorted(keys))

    def test_only_platform_projects_are_included(self):
        with tempfile.TemporaryDirectory() as root:
            keys = [key for key, _ in seed.entries(str(make_home(root)), "semoss-project")]
        self.assertFalse([k for k in keys if "mine" in k or "abc" in k or "secret" in k])

    def test_links_are_skipped(self):
        with tempfile.TemporaryDirectory() as root:
            project = make_home(root)
            os.symlink("/etc/passwd", project / "platform__mcp" / "link")
            os.symlink(project / "mine__abc", project / "platform__linked")
            keys = [key for key, _ in seed.entries(str(project), "p")]
        self.assertFalse([k for k in keys if k.endswith("/link") or "linked" in k])

    def test_an_unusable_project_id_is_refused(self):
        with tempfile.TemporaryDirectory() as root:
            project = make_home(root)
            (project / "platform__bad id").mkdir()
            with self.assertRaises(seed.ConfigurationError):
                seed.entries(str(project), "p")


class SeedTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.project = make_home(self.tmp.name)
        self.files = seed.entries(str(self.project), "semoss-project")
        self.client = FakeS3()

    def test_an_empty_bucket_gets_every_file_then_the_marker(self):
        uploaded = seed.seed(self.client, "b", self.files, seed.digest(self.files))
        self.assertEqual(uploaded, len(self.files))
        self.assertEqual(self.client.puts[-1], seed.MARKER_KEY)
        self.assertEqual(self.client.objects["semoss-project/database-maker/app_root/version/x.py"], b"print(1)")

    def test_a_current_bucket_costs_no_uploads(self):
        digest = seed.digest(self.files)
        seed.seed(self.client, "b", self.files, digest)
        self.client.puts.clear()
        self.assertEqual(seed.seed(self.client, "b", self.files, digest), 0)
        self.assertEqual(self.client.puts, [])

    def test_a_changed_file_uploads_only_that_file(self):
        before = seed.digest(self.files)
        seed.seed(self.client, "b", self.files, before)
        (self.project / "platform__mcp" / "app_root" / "version" / "mcp.json").write_bytes(b'{"v": 2}')
        files = seed.entries(str(self.project), "semoss-project")
        self.assertNotEqual(seed.digest(files), before)
        self.client.puts.clear()
        self.assertEqual(seed.seed(self.client, "b", files, seed.digest(files)), 1)
        self.assertEqual(self.client.puts, ["semoss-project/mcp/app_root/version/mcp.json", seed.MARKER_KEY])
        self.assertEqual(self.client.objects["semoss-project/mcp/app_root/version/mcp.json"], b'{"v": 2}')

    def test_files_already_in_the_bucket_are_not_uploaded_again(self):
        for key, path in self.files[:3]:
            self.client.objects[key] = Path(path).read_bytes()
        self.assertEqual(seed.seed(self.client, "b", self.files, seed.digest(self.files)), len(self.files) - 3)

    def test_a_same_size_but_different_file_is_replaced(self):
        key, path = self.files[0]
        self.client.objects[key] = b"x" * os.path.getsize(path)
        seed.seed(self.client, "b", self.files, seed.digest(self.files))
        self.assertEqual(self.client.objects[key], Path(path).read_bytes())

    def test_an_upload_failure_is_not_swallowed_by_the_threads(self):
        class Failing(FakeS3):
            def put_object(self, Bucket, Key, Body):
                if Key.endswith("mcp.json"):
                    raise RuntimeError("boom")
                super().put_object(Bucket, Key, Body)

        with self.assertRaises(RuntimeError):
            seed.seed(Failing(), "b", self.files, seed.digest(self.files))

    def test_the_marker_is_written_last_so_a_failed_start_repeats(self):
        class Failing(FakeS3):
            def put_object(self, Bucket, Key, Body):
                if Key.endswith("x.py"):
                    raise RuntimeError("boom")
                super().put_object(Bucket, Key, Body)

        client = Failing()
        with self.assertRaises(RuntimeError):
            seed.seed(client, "b", self.files, seed.digest(self.files))
        self.assertNotIn(seed.MARKER_KEY, client.objects)

    def test_a_different_prefix_is_a_different_digest(self):
        other = seed.entries(str(self.project), "other-prefix")
        self.assertNotEqual(seed.digest(other), seed.digest(self.files))


class MainTests(unittest.TestCase):
    def test_returns_zero_and_does_nothing_for_other_storage(self):
        called = []
        self.assertEqual(seed.main({}, lambda config: called.append(config)), 0)
        self.assertEqual(called, [])

    def test_bad_configuration_stops_the_container(self):
        self.assertEqual(seed.main(dict(ENV, S3_BUCKET="")), 1)

    def test_a_missing_project_directory_stops_the_container(self):
        self.assertEqual(seed.main(dict(ENV, SEMOSS_HOME="/nonexistent-home"), lambda config: FakeS3()), 1)

    def test_an_aws_failure_stops_the_container(self):
        with tempfile.TemporaryDirectory() as root:
            make_home(root)

            class Broken(FakeS3):
                def get_object(self, Bucket, Key):
                    raise RuntimeError("AccessDenied")

            self.assertEqual(seed.main(dict(ENV, SEMOSS_HOME=root), lambda config: Broken()), 1)

    def test_seeds_through_the_client_factory(self):
        with tempfile.TemporaryDirectory() as root:
            make_home(root)
            client = FakeS3()
            self.assertEqual(seed.main(dict(ENV, SEMOSS_HOME=root), lambda config: client), 0)
            self.assertIn(seed.MARKER_KEY, client.objects)


class WiringTests(unittest.TestCase):
    """The image only seeds if the entrypoint calls the scripts before Tomcat and the Dockerfile ships them."""

    def test_entrypoint_seeds_before_it_hands_over_to_tomcat(self):
        entry = (IL4 / "entrypoint.sh").read_text()
        exec_line = "exec /opt/tomcat/bin/catalina.sh run"
        self.assertEqual(entry.count(exec_line), 1)  # the Air Force overlay anchors on exactly one
        for call in ("/opt/python-check/seed_platform_projects.py", "/opt/python-check/seed_engine_tags.py prepare"):
            self.assertIn(call, entry)
            self.assertLess(entry.index(call), entry.index(exec_line))

    def test_dockerfile_ships_the_scripts_and_compiles_the_applier(self):
        docker = (IL4 / "Dockerfile").read_text()
        self.assertIn("COPY seed_platform_projects.py seed_engine_tags.py /opt/python-check/", docker)
        self.assertIn("EngineTagSeed.java", docker.split("javac", 1)[1].split("\n", 1)[0])
        # the overlay inserts its renderers after this exact line
        self.assertEqual(docker.count("COPY entrypoint.sh /usr/local/bin/semoss-entrypoint\n"), 1)

    def test_the_build_context_and_repository_allow_the_files(self):
        for allowlist in (".dockerignore", ".gitignore"):
            text = (IL4 / allowlist).read_text()
            for name in ("seed_platform_projects.py", "seed_engine_tags.py", "EngineTagSeed.java"):
                self.assertIn("!" + name, text, allowlist)


if __name__ == "__main__":
    unittest.main()
