"""conf/jar-scan.properties lets Tomcat skip most of WEB-INF/lib; check_jar_scan.py keeps that safe."""
import importlib.util
import pathlib
import struct
import tempfile
import unittest
import zipfile

IL4 = pathlib.Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location("check_jar_scan", IL4 / "tests" / "check_jar_scan.py")
cjs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cjs)

SKIP_ALL = cjs.SKIP_KEY + "=*.jar\n"


def class_file(strings, super_name="java/lang/Object"):
    """A minimal class file whose constant pool holds the given UTF-8 strings and whose super class is super_name."""
    pool, utf = [], {}
    for text in list(strings) + [super_name, "Example"]:
        pool.append(b"\x01" + struct.pack(">H", len(text.encode())) + text.encode())
        utf[text] = len(pool)
    pool.append(b"\x07" + struct.pack(">H", utf[super_name]))
    super_index = len(pool)
    pool.append(b"\x07" + struct.pack(">H", utf["Example"]))
    this_index = len(pool)
    return (b"\xca\xfe\xba\xbe" + struct.pack(">HHH", 0, 69, len(pool) + 1) + b"".join(pool)
            + struct.pack(">HHHHHHHH", 0x21, this_index, super_index, 0, 0, 0, 0, 0))


def make_jar(directory, name, entries):
    path = pathlib.Path(directory) / name
    with zipfile.ZipFile(path, "w") as jar:
        for entry, data in entries.items():
            jar.writestr(entry, data)
    return path


class PropertiesTests(unittest.TestCase):
    def test_later_definition_wins_and_continuations_join(self):
        props = cjs.parse_properties("a=1\n# c\na=2\nb=x,\\\n  y,\\\nz\n")
        self.assertEqual(props["a"], "2")
        self.assertEqual(cjs.patterns(props["b"]), ["x", "y", "z"])

    def test_scan_list_beats_skip_list(self):
        self.assertTrue(cjs.is_skipped("guava-33.jar", ["*.jar"], ["jersey-*.jar"]))
        self.assertFalse(cjs.is_skipped("jersey-server-3.jar", ["*.jar"], ["jersey-*.jar"]))
        self.assertFalse(cjs.is_skipped("guava-33.jar", ["tomcat-*.jar"], []))


class ClassFactsTests(unittest.TestCase):
    def test_reads_super_class_and_strings(self):
        strings, parent = cjs.class_facts(class_file(["Lx/Y;"], "jakarta/ws/rs/core/Application"))
        self.assertEqual(parent, "jakarta/ws/rs/core/Application")
        self.assertIn("Lx/Y;", strings)

    def test_not_a_class(self):
        self.assertIsNone(cjs.class_facts(b"PK\x03\x04"))


class CheckTests(unittest.TestCase):
    def run_check(self, jars, properties):
        with tempfile.TemporaryDirectory() as tmp:
            lib = pathlib.Path(tmp) / "lib"
            lib.mkdir()
            for name, entries in jars.items():
                make_jar(lib, name, entries)
            props = pathlib.Path(tmp) / "catalina.properties"
            props.write_text(properties)
            return cjs.check(lib, props)

    PLAIN = {"com/x/Plain.class": class_file(["Lcom/x/Other;"])}

    def test_plain_jar_is_skipped_and_fine(self):
        _, skipped, kept, bad = self.run_check({"plain.jar": self.PLAIN}, SKIP_ALL)
        self.assertEqual(([j.name for j in skipped], kept, bad), (["plain.jar"], [], []))

    def test_each_kind_of_servlet_metadata_is_caught_when_skipped(self):
        cases = {
            "frag.jar": {"META-INF/web-fragment.xml": "<web-fragment/>"},
            "sci.jar": {"META-INF/services/jakarta.servlet.ServletContainerInitializer": "x.Y"},
            "servlet.jar": {"a/S.class": class_file(["Ljakarta/servlet/annotation/WebServlet;"])},
            "filter.jar": {"a/F.class": class_file(["Ljakarta/servlet/annotation/WebFilter;"])},
            "listener.jar": {"a/L.class": class_file(["Ljakarta/servlet/annotation/WebListener;"])},
            "handles.jar": {"a/H.class": class_file(["Ljakarta/servlet/annotation/HandlesTypes;"])},
            "path.jar": {"a/P.class": class_file(["Ljakarta/ws/rs/Path;"])},
            "provider.jar": {"a/P.class": class_file(["Ljakarta/ws/rs/ext/Provider;"])},
            "appath.jar": {"a/A.class": class_file(["Ljakarta/ws/rs/ApplicationPath;"])},
            "app.jar": {"a/App.class": class_file([], "jakarta/ws/rs/core/Application")},
        }
        _, _, kept, bad = self.run_check(cases, SKIP_ALL)
        self.assertEqual(sorted(name for name, _ in bad), sorted(cases))
        self.assertEqual(kept, [])

    def test_listed_jar_passes(self):
        jars = {"jersey-server-3.jar": {"a/P.class": class_file(["Ljakarta/ws/rs/Path;"])}}
        _, _, kept, bad = self.run_check(jars, SKIP_ALL + cjs.SCAN_KEY + "=jersey-*.jar\n")
        self.assertEqual((len(kept), bad), (1, []))

    def test_nothing_skipped_means_nothing_to_fix(self):
        jars = {"servlet.jar": {"a/S.class": class_file(["Ljakarta/servlet/annotation/WebServlet;"])}}
        _, skipped, _, bad = self.run_check(jars, "unrelated=1\n")
        self.assertEqual((skipped, bad), ([], []))

    def test_tomcat_own_jars_are_not_flagged(self):
        jars = {"tomcat-catalina-11.jar": {"a/C.class": class_file(["Ljakarta/servlet/annotation/WebServlet;"])}}
        self.assertEqual(self.run_check(jars, SKIP_ALL)[3], [])


class RepositoryFilesTests(unittest.TestCase):
    props = cjs.parse_properties((IL4 / "conf" / "jar-scan.properties").read_text())

    def test_properties_skip_everything_and_scan_a_short_list(self):
        self.assertEqual(cjs.patterns(self.props[cjs.SKIP_KEY]), ["*.jar"])
        scan = cjs.patterns(self.props[cjs.SCAN_KEY])
        self.assertIn("log4j-jakarta-web*.jar", scan)  # the one web-fragment.xml
        self.assertLess(len(scan), 20)

    def test_dockerfile_appends_the_file_and_runs_the_check_without_network(self):
        docker = (IL4 / "Dockerfile").read_text()
        self.assertIn("conf/jar-scan.properties", docker)
        self.assertIn(">> /opt/tomcat/conf/catalina.properties", docker)
        self.assertIn("RUN --network=none /opt/semoss-python/bin/python /opt/python-check/check_jar_scan.py", docker)
        self.assertLess(docker.index("check_jar_scan.py"), docker.index("USER 10001:10001"))

    def test_files_are_allowed_into_the_build_context_and_repository(self):
        for name in ("conf/jar-scan.properties", "tests/check_jar_scan.py"):
            self.assertIn("!" + name, (IL4 / ".dockerignore").read_text())
        self.assertIn("!conf/jar-scan.properties", (IL4 / ".gitignore").read_text())


if __name__ == "__main__":
    unittest.main()
