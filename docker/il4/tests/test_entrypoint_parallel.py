"""The entrypoint runs its independent start-up steps side by side; every one must still have to succeed.

The script is run for real with ``sh``, with every absolute path it uses pointed at stub programs that log
when they start and finish, so these tests see the order and overlap of the steps and whether Tomcat starts.
"""
import os
import pathlib
import stat
import subprocess
import tempfile
import unittest

IL4 = pathlib.Path(__file__).resolve().parent.parent
ENTRYPOINT = IL4 / "entrypoint.sh"

CHECKS = ("FipsCheck", "JdbcCheck", "imports")
RENDERERS = ("render_system_smss.py", "render_bedrock_models.py", "render_social_properties.py")
STEPS = CHECKS + RENDERERS + ("session_store.py", "SessionStoreInit", "seed_platform_projects.py", "seed_engine_tags.py")

STEP = """step() {
    echo "start $1" >> "$LOG"
    sleep "${STEP_SLEEP:-0.4}"
    if [ "${FAIL:-}" = "$1" ]; then echo "fail $1" >> "$LOG"; exit 1; fi
    echo "end $1" >> "$LOG"
}
"""
PYTHON_STUB = "#!/bin/sh\n" + STEP + """name=""
for arg in "$@"; do
    case "$arg" in
        -I) ;;
        -c) name=imports; break ;;
        *) name=$(basename "$arg"); break ;;
    esac
done
step "$name"
"""
JAVA_STUB = "#!/bin/sh\n" + STEP + """for arg in "$@"; do
    case "$arg" in
        FipsCheck|JdbcCheck|SessionStoreInit|EngineTagSeed) step "$arg"; exit 0 ;;
    esac
done
exit 0
"""
CATALINA_STUB = '#!/bin/sh\necho "catalina $*" >> "$LOG"\n'


class EntrypointTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = pathlib.Path(self.tmp.name)
        self.log = self.dir / "log"
        self.log.touch()
        self.write("python", PYTHON_STUB, executable=True)
        self.write("java", JAVA_STUB, executable=True)
        self.write("catalina.sh", CATALINA_STUB, executable=True)
        self.write("setenv.sh", "CATALINA_OPTS=-Dstub=1\n")
        for name in ("server.bcfks", "server.password"):
            self.write("secrets/" + name, "x\n")
        text = ENTRYPOINT.read_text()
        for real, stub in (
            ("/opt/tomcat/bin/setenv.sh", "setenv.sh"),
            ("/opt/semoss-python/bin/python", "python"),
            ("/usr/local/bin/render_", "render_"),
            ("/opt/python-check/", "pc/"),
            ("/run/secrets/", "secrets/"),
            ("/opt/tomcat/bin/catalina.sh", "catalina.sh"),
        ):
            text = text.replace(real, "%s/%s" % (self.dir, stub))
        self.script = self.write("entrypoint.sh", text)

    def write(self, name, text, executable=False):
        path = self.dir / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        if executable:
            path.chmod(path.stat().st_mode | stat.S_IXUSR)
        return path

    def run_entrypoint(self, *args, **env):
        environment = {"PATH": "%s:/usr/bin:/bin" % self.dir, "LOG": str(self.log), "CAC_PIV_REQUIRED": "false"}
        environment.update(env)
        result = subprocess.run(["sh", str(self.script), *args], env=environment, capture_output=True, text=True, timeout=60)
        return result, self.log.read_text().splitlines()

    FULL = {"SESSION_STORE": "jdbc", "SEMOSS_ENGINE_TAGS": "x"}

    def test_every_step_runs_and_tomcat_starts_after_all_of_them(self):
        result, log = self.run_entrypoint("run", **self.FULL)
        self.assertEqual(result.returncode, 0, result.stderr)
        launch = log.index("catalina run")
        for step in STEPS:
            self.assertIn("end " + step, log)
            self.assertLess(log.index("end " + step), launch, step + " had not finished when Tomcat started")
        # the tag applier is the one step that runs on in the background, after Tomcat has been handed over to
        self.assertIn("end EngineTagSeed", log)

    def test_independent_steps_overlap(self):
        _, log = self.run_entrypoint("run", **self.FULL)
        first_end = min(log.index("end " + step) for step in CHECKS)
        for step in CHECKS:
            self.assertLess(log.index("start " + step), first_end, step + " waited for another check to finish")
        # the renderers, the session store and the seed start before the first check has finished too
        for step in ("render_system_smss.py", "session_store.py", "seed_platform_projects.py"):
            self.assertLess(log.index("start " + step), first_end, step + " waited for a check to finish")

    def test_dependent_steps_keep_their_order(self):
        _, log = self.run_entrypoint("run", **self.FULL)
        renders = [log.index("end " + name) for name in RENDERERS]
        self.assertEqual(renders, sorted(renders))
        for earlier, later in zip(RENDERERS, RENDERERS[1:]):
            self.assertLess(log.index("end " + earlier), log.index("start " + later))
        self.assertLess(log.index("end session_store.py"), log.index("start SessionStoreInit"))
        # the tag file is prepared only once the parallel steps are done, then applied in the background
        self.assertLess(log.index("end seed_platform_projects.py"), log.index("start seed_engine_tags.py"))
        self.assertLess(log.index("end seed_engine_tags.py"), log.index("start EngineTagSeed"))

    def test_memory_sessions_and_no_tags_skip_those_steps(self):
        result, log = self.run_entrypoint("run")
        self.assertEqual(result.returncode, 0, result.stderr)
        for step in ("session_store.py", "SessionStoreInit", "seed_engine_tags.py", "EngineTagSeed"):
            self.assertNotIn("start " + step, log)
        self.assertIn("catalina run", log)

    def test_a_failing_step_stops_the_container_before_tomcat(self):
        for step in STEPS:
            with self.subTest(step=step):
                self.log.write_text("")
                result, log = self.run_entrypoint("run", FAIL=step, STEP_SLEEP="0.05", **self.FULL)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("fail " + step, log)
                self.assertNotIn("catalina run", log)

    def test_a_failing_renderer_stops_the_ones_after_it(self):
        _, log = self.run_entrypoint("run", FAIL="render_bedrock_models.py", STEP_SLEEP="0.05", **self.FULL)
        self.assertNotIn("start render_social_properties.py", log)

    def test_a_bad_session_store_setting_stops_the_container(self):
        result, log = self.run_entrypoint("run", SESSION_STORE="bogus")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("SESSION_STORE must be memory or jdbc", result.stderr)
        self.assertNotIn("catalina run", log)

    def test_check_runs_only_the_three_checks(self):
        result, log = self.run_entrypoint("--check", **self.FULL)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(sorted(line for line in log if line.startswith("end ")), sorted("end " + c for c in CHECKS))
        self.assertNotIn("catalina run", log)
        first_end = min(log.index("end " + step) for step in CHECKS)
        for step in CHECKS:
            self.assertLess(log.index("start " + step), first_end)

    def test_check_fails_when_a_check_fails(self):
        for step in CHECKS:
            with self.subTest(step=step):
                result, _ = self.run_entrypoint("--check", FAIL=step, STEP_SLEEP="0.05")
                self.assertNotEqual(result.returncode, 0)

    def test_injected_jvm_options_are_refused_before_anything_runs(self):
        result, log = self.run_entrypoint("run", JAVA_OPTS="-Xmx1g")
        self.assertEqual(result.returncode, 1)
        self.assertEqual(log, [])

    def test_unknown_argument_and_missing_tls_secret_stop_the_container(self):
        result, log = self.run_entrypoint("sleep")
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn("catalina run", log)
        (self.dir / "secrets" / "server.password").unlink()
        result, log = self.run_entrypoint("run")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Required TLS secret is missing", result.stderr)
        self.assertNotIn("catalina run", log)

    def test_every_background_step_is_waited_for(self):
        text = ENTRYPOINT.read_text()
        launched = [line for line in text.splitlines() if line.rstrip().endswith("&")]
        remembered = text.count('pids="$pids $!"')
        # the background tag applier is the only job that is not waited for
        self.assertEqual(len(launched), remembered + 1)
        self.assertLess(text.index("\njoin\n"), text.index("exec /opt/tomcat/bin/catalina.sh run"))


if __name__ == "__main__":
    unittest.main()
