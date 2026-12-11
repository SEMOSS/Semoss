"""Keeps buildspec.yml in step with .github/workflows/il4-container.yml (stdlib only, text checks).

Run from the repository root:
    python3 -m unittest discover -s docker/il4/deploy/terraform/pipeline/tests -v
"""
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[6]
WORKFLOW = (ROOT / ".github/workflows/il4-container.yml").read_text(encoding="utf-8")
BUILDSPEC = (Path(__file__).resolve().parents[1] / "buildspec.yml").read_text(encoding="utf-8")
BUILDSPEC_CODE = "\n".join(l for l in BUILDSPEC.splitlines() if not l.lstrip().startswith("#"))

# Commands that must be identical in both files (whitespace-normalised).
SHARED = [
    "python3 -m unittest discover -s tests -v",
    "sh -n entrypoint.sh conf/setenv.sh python-dependencies/install.sh",
    "python3 patch_vendor_jars.py patch dev-build-artifacts/monolith-0.0.1-SNAPSHOT-libraries.tar.gz",
    "--target artifacts",
    "-f docker/il4/build-dev-artifacts.Dockerfile .",
    "--platform linux/amd64 --load --provenance=false --pull --no-cache",
    "org.semoss.base.maven=",
    "org.semoss.base.ubi=",
    "org.semoss.base.python=",
    "org.opencontainers.image.revision=",
    "/opt/python-check/validate.py",
    "/opt/python-check/python_check.py",
    "/opt/python-check/check_audio.py",
    "/opt/semoss-python/bin/python",
    "tar -x -C /tmp -f - && sh /tmp/smoke_test_image.sh",
    "git clone --no-checkout https://github.com/SEMOSS/Monolith.git",
]
# The only deliberate difference in the offline `docker run` restrictions.
DROPPED_FLAGS = ("--pids-limit=", "--memory=", "--cpus=")


def norm(text):
    return re.sub(r"\s+", " ", text.replace("\\\n", " "))


def restrictions(text):
    body = re.search(r"restrictions=\((.*?)\n\s*\)", text, re.S).group(1)
    return re.findall(r'"[^"]*"|\S+', body)


class BuildspecSync(unittest.TestCase):
    def test_shared_commands(self):
        for snippet in SHARED:
            if snippet.startswith("git clone"):
                # the buildspec takes the URL from MONOLITH_REPO_URL (default = the URL in the workflow)
                self.assertIn(snippet, norm(WORKFLOW))
                self.assertIn("https://github.com/SEMOSS/Monolith.git", (Path(__file__).parents[1] / "variables.tf").read_text())
                continue
            self.assertIn(snippet, norm(WORKFLOW), "missing from the workflow: " + snippet)
            self.assertIn(snippet, norm(BUILDSPEC_CODE), "missing from the buildspec: " + snippet)

    def test_restrictions_differ_only_by_cgroup_flags(self):
        wanted = [f for f in restrictions(WORKFLOW) if not f.startswith(DROPPED_FLAGS)]
        self.assertEqual(wanted, restrictions(BUILDSPEC_CODE))
        self.assertEqual(3, len(restrictions(WORKFLOW)) - len(wanted))

    def test_monolith_pin_is_read_from_the_workflow(self):
        pins = re.findall(r"^\s*MONOLITH_COMMIT:\s*([0-9a-f]{40})\s*$", WORKFLOW, re.M)
        self.assertEqual(1, len(pins))
        self.assertIn(r"s/^[[:space:]]*MONOLITH_COMMIT:[[:space:]]*([0-9a-f]{40})[[:space:]]*$/\1/p", BUILDSPEC_CODE)
        self.assertIsNone(re.search(r"\b[0-9a-f]{40}\b", BUILDSPEC_CODE), "no commit may be hardcoded in the buildspec")

    def test_trivy_pin_is_readable_from_the_workflow(self):
        url = re.findall(r"https://github\.com/aquasecurity/trivy/releases/download/v[0-9.]+/trivy_[0-9.]+_Linux-64bit\.tar\.gz", WORKFLOW)
        sha = re.findall(r"^\s+[0-9a-f]{64}\s+\\$", WORKFLOW, re.M)
        self.assertEqual(1, len(set(url)))
        self.assertEqual(1, len(sha))

    def test_referenced_files_exist(self):
        il4 = ROOT / "docker/il4"
        tokens = set(re.findall(r"(?<![\w$/{.-])((?:docker/il4/)?(?:[\w-]+/)*[\w.-]+\.(?:py|sh|Dockerfile))\b", BUILDSPEC_CODE))
        tokens |= {"integrations/bedrock/check_bedrock.py", "integrations/bedrock/test_check_bedrock.py"}
        self.assertTrue(tokens)
        for token in tokens:
            found = [p for p in (ROOT / token, il4 / token, il4 / "integrations/bedrock" / token) if p.exists()]
            self.assertTrue(found, "referenced file not in the repository: " + token)
        self.assertTrue((il4 / "tests").is_dir())

    def test_no_secret_leaks(self):
        self.assertNotRegex(BUILDSPEC_CODE, r"set\s+-\w*x")
        for line in BUILDSPEC_CODE.splitlines():
            if "IRONBANK_PASSWORD" in line:
                self.assertNotIn("echo", line)
        self.assertNotIn("--password ", BUILDSPEC_CODE)


if __name__ == "__main__":
    unittest.main()
