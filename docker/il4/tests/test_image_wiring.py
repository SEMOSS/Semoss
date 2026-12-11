"""The renderers, smoke test and vendored-jar patcher only help if the image ships them and the build runs them."""
import pathlib
import re
import unittest

IL4 = pathlib.Path(__file__).resolve().parent.parent
RENDERERS = ("render_system_smss.py", "render_bedrock_models.py", "render_social_properties.py")


class ImageWiringTests(unittest.TestCase):
    def test_renderers_run_in_order_before_tomcat(self):
        entry = (IL4 / "entrypoint.sh").read_text()
        positions = [entry.index("/usr/local/bin/" + name) for name in RENDERERS]
        positions.append(entry.index("exec /opt/tomcat/bin/catalina.sh run"))
        self.assertEqual(positions, sorted(positions))

    def test_dockerfile_installs_every_renderer(self):
        docker = (IL4 / "Dockerfile").read_text()
        for name in RENDERERS:
            self.assertIn("COPY %s /usr/local/bin/%s\n" % (name, name), docker)
        self.assertIn("/opt/tomcat/webapps/Monolith/public_home", docker)  # apps are served from here

    def test_build_context_and_repository_allow_the_files(self):
        for name in RENDERERS:
            self.assertIn("!" + name, (IL4 / ".dockerignore").read_text())
            self.assertIn("!" + name, (IL4 / ".gitignore").read_text())
        for name in ("patch_vendor_jars.py", "smoke_test_image.sh"):  # build-time only: in the repository, not the image
            self.assertIn("!" + name, (IL4 / ".gitignore").read_text())
            self.assertNotIn("!" + name, (IL4 / ".dockerignore").read_text())

    def test_server_xml_asks_for_the_card_on_the_ssl_host_config(self):
        live = re.sub(r"<!--.*?-->", "", (IL4 / "conf" / "server.xml").read_text(), flags=re.S)
        host = re.search(r"<SSLHostConfig\b[^>]*>", live, flags=re.S)
        self.assertTrue(host and "certificateVerification=" in host.group(0))
        self.assertIn("cac.piv.truststore.file", live)
        self.assertNotIn("dod-clientauth", live)


if __name__ == "__main__":
    unittest.main()
