"""The deployment code is public and generic: it must carry no account, network, secret or customer detail, and the
build recipe must reference files that exist. Offline; no Terraform or AWS needed."""
import pathlib
import re
import subprocess
import unittest

IL4 = pathlib.Path(__file__).resolve().parent.parent
DEPLOY = IL4 / "deploy"

TEXT_SUFFIXES = {".tf", ".md", ".sh", ".py", ".yml", ".yaml", ".example", ".json", ".tftpl", ".hcl"}
FORBIDDEN_FILES = (".tfstate", ".tfplan", ".tfvars", ".zip")
# Obviously fake placeholders are allowed only in the example variable file.
PLACEHOLDER_OK = {"terraform.tfvars.example"}
FORBIDDEN_WORDS = re.compile(r"\b(AIMES|Air Force|AF-Dev|airforce)\b", re.IGNORECASE)
ACCOUNT_ID = re.compile(r"(?<![\w.-])\d{12}(?![\w.-])")
HARD_PARTITION = re.compile(r"arn:aws:")
RESOURCE_ID = re.compile(r"\b(vpc|subnet|sg|rtb|igw|nat|eni|vol|snap|ami)-[0-9a-f]{8,17}\b")


def deploy_files():
    """What git would publish from deploy/: tracked files plus untracked ones that are not ignored. A local
    `terraform apply` leaves ignored build output (.build/*.zip, .terraform/) here; that is not a leak."""
    try:
        out = subprocess.run(
            ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "."],
            cwd=DEPLOY, check=True, capture_output=True,
        ).stdout.decode()
        return sorted({(DEPLOY / name).resolve() for name in out.split("\0") if name and (DEPLOY / name).is_file()})
    except (OSError, subprocess.CalledProcessError):  # not a git checkout (e.g. an exported tarball)
        return [p for p in DEPLOY.rglob("*") if p.is_file() and ".terraform" not in p.parts and "__pycache__" not in p.parts]


class DeployStaticTests(unittest.TestCase):
    def test_no_state_plans_variable_files_or_archives_are_committed(self):
        for path in deploy_files():
            if path.name in PLACEHOLDER_OK:
                continue
            self.assertFalse(path.name.endswith(FORBIDDEN_FILES), "not for a public repository: %s" % path.relative_to(IL4))

    def test_gitignore_keeps_state_plans_variables_and_archives_out(self):
        """deploy_files() trusts git's ignore rules, so pin the rules themselves."""
        for name in ("runtime/terraform.tfstate", "runtime/terraform.tfstate.backup", "runtime/x.tfplan",
                     "runtime/terraform.tfvars", "runtime/.build/db_init_lambda.zip", "runtime/.terraform/x"):
            result = subprocess.run(["git", "check-ignore", "-q", "--no-index", "terraform/" + name], cwd=DEPLOY)
            if result.returncode == 128:
                self.skipTest("not a git checkout")
            self.assertEqual(result.returncode, 0, "%s would be committed: fix .gitignore" % name)
        result = subprocess.run(["git", "check-ignore", "-q", "--no-index", "terraform/runtime/terraform.tfvars.example"], cwd=DEPLOY)
        self.assertEqual(result.returncode, 1, "the example variable file must stay committable")

    def test_no_account_network_or_customer_details(self):
        for path in deploy_files():
            if path.suffix not in TEXT_SUFFIXES and path.name not in PLACEHOLDER_OK:
                continue
            text = path.read_text(errors="replace")
            name = str(path.relative_to(IL4))
            self.assertIsNone(FORBIDDEN_WORDS.search(text), "customer/site name in " + name)
            self.assertIsNone(HARD_PARTITION.search(text), "hard-coded arn:aws: (use the partition data source) in " + name)
            if path.name in PLACEHOLDER_OK:
                continue
            self.assertIsNone(ACCOUNT_ID.search(text), "12-digit number (account id?) in " + name)
            self.assertIsNone(RESOURCE_ID.search(text), "AWS resource id in " + name)

    def test_shell_scripts_are_executable_and_strict(self):
        for path in DEPLOY.rglob("*.sh"):
            text = path.read_text()
            self.assertTrue(text.startswith("#!"), path.name)
            self.assertIn("set -", text, path.name)
            self.assertTrue(path.stat().st_mode & 0o111, "%s is not executable" % path.name)

    def test_the_build_recipe_matches_the_github_workflow(self):
        """CodeBuild and GitHub Actions must run the same image steps; both name these build files."""
        workflow = (IL4.parent.parent / ".github" / "workflows" / "il4-container.yml").read_text()
        buildspecs = [p for p in DEPLOY.rglob("buildspec*.yml")]
        for spec in buildspecs:
            text = spec.read_text()
            for needle in ("patch_vendor_jars.py", "smoke_test_image.sh", "refresh_bases.py", "build-dev-artifacts.Dockerfile"):
                self.assertIn(needle, workflow, needle)
                self.assertIn(needle, text, "%s does not run %s" % (spec.name, needle))
            for name in ("patch_vendor_jars.py", "smoke_test_image.sh", "refresh_bases.py", "build-dev-artifacts.Dockerfile"):
                self.assertTrue((IL4 / name).is_file(), name)


if __name__ == "__main__":
    unittest.main()
