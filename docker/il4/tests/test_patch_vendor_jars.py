"""Unit tests for patch_vendor_jars.py (offline: synthetic class files and jars, no network).
    python3 -m unittest discover -s tests
"""
import hashlib
import importlib.util
import io
import os
import struct
import tarfile
import tempfile
import unittest
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location("pvj", os.path.join(os.path.dirname(HERE), "patch_vendor_jars.py"))
P = importlib.util.module_from_spec(spec)
spec.loader.exec_module(P)

SRC, DST = "com/fasterxml/jackson/", "org/apache/tinkerpop/shaded/jackson/"


def utf8(s):
    b = s.encode()
    return b"\x01" + struct.pack(">H", len(b)) + b


def make_class(name, extra_utf8=(), with_long=False):
    """A syntactically valid class file: this class extends Object, plus extra Utf8 constants."""
    pool = [utf8(name), b"\x07" + struct.pack(">H", 1), utf8("java/lang/Object"), b"\x07" + struct.pack(">H", 3)]
    if with_long:
        pool.append(b"\x05" + struct.pack(">q", 42))      # a Long takes two constant-pool slots
    pool += [utf8(s) for s in extra_utf8]
    count = 1 + len(pool) + (1 if with_long else 0)
    return (b"\xca\xfe\xba\xbe" + struct.pack(">HHH", 0, 52, count) + b"".join(pool)
            + struct.pack(">HHHHHHHH", 0x21, 2, 4, 0, 0, 0, 0, 0))


def utf8_constants(data):
    count, i, k, out = struct.unpack(">H", data[8:10])[0], 10, 1, []
    while k < count:
        t = data[i]
        if t == 1:
            n = struct.unpack(">H", data[i + 1:i + 3])[0]
            out.append(data[i + 3:i + 3 + n].decode())
            i += 3 + n
        else:
            i += P.SZ[t]
            k += t in (5, 6)
        k += 1
    return out


def jar(entries):
    b = io.BytesIO()
    with zipfile.ZipFile(b, "w", zipfile.ZIP_DEFLATED) as z:
        for n, d in entries.items():
            z.writestr(n, d)
    return b.getvalue()


class Relocation(unittest.TestCase):
    def test_names_descriptors_and_string_literals_are_rewritten(self):
        c = make_class(SRC + "core/JsonParser", [
            "(L" + SRC + "core/JsonFactory;)V", "com.fasterxml.jackson.databind.ext.Thing", "unrelated/Name"], with_long=True)
        rules = [(SRC.rstrip("/").encode(), DST.rstrip("/").encode()),
                 (b"com.fasterxml.jackson", b"org.apache.tinkerpop.shaded.jackson")]
        out = utf8_constants(P.relocate_class(c, rules))
        self.assertIn(DST + "core/JsonParser", out)
        self.assertIn("(L" + DST + "core/JsonFactory;)V", out)
        self.assertIn("org.apache.tinkerpop.shaded.jackson.databind.ext.Thing", out)
        self.assertIn("unrelated/Name", out)
        self.assertFalse([s for s in out if "com/fasterxml" in s or "com.fasterxml" in s])

    def test_everything_but_utf8_is_copied_unchanged_and_the_tail_survives(self):
        c = make_class("a/B", with_long=True)
        self.assertEqual(P.relocate_class(c, [(b"zzz", b"y")]), c)

    def test_rejects_non_class_data(self):
        with self.assertRaises(ValueError):
            P.relocate_class(b"PK\x03\x04not a class", [])

    def test_moved_handles_multi_release_slots_and_skips_other_resources(self):
        z = zipfile.ZipFile(io.BytesIO(jar({
            SRC + "core/A.class": make_class(SRC + "core/A"),
            "META-INF/versions/21/" + SRC + "core/internal/v2_18_11/B.class": make_class(SRC + "core/internal/v2_18_11/B"),
            "META-INF/versions/9/module-info.class": make_class("module-info"),
            "META-INF/services/x": b"junk",
            "META-INF/maven/com.fasterxml.jackson.core/jackson-core/pom.properties": b"version=2.18.11\n",
            "META-INF/versions/": b"",
        })))
        out = P.moved([z], SRC, DST)
        self.assertEqual(sorted(out), [
            "META-INF/maven/com.fasterxml.jackson.core/jackson-core/pom.properties",
            "META-INF/versions/21/" + DST + "core/internal/v2_18_11/B.class",
            DST + "core/A.class"])


class Patching(unittest.TestCase):
    def sources(self):
        return {
            "core": jar({SRC + "core/JsonParser.class": make_class(SRC + "core/JsonParser"),
                         "META-INF/maven/com.fasterxml.jackson.core/jackson-core/pom.properties": b"version=2.18.11\n"}),
            "bind": jar({SRC + "databind/ObjectMapper.class": make_class(SRC + "databind/ObjectMapper", [SRC + "core/JsonParser"]),
                         SRC + "databind/New.class": make_class(SRC + "databind/New"),
                         "META-INF/maven/com.fasterxml.jackson.core/jackson-databind/pom.properties": b"version=2.18.11\n"}),
            "core2": jar({SRC + "core/JsonParser.class": make_class(SRC + "core/JsonParser")}),
            "bind2": jar({SRC + "databind/ObjectMapper.class": make_class(SRC + "databind/ObjectMapper")}),
            "lz4": jar({"net/jpountz/lz4/LZ4Factory.class": make_class("net/jpountz/lz4/LZ4Factory", ["/net/jpountz/util/"]),
                        "net/jpountz/util/windows/amd64/liblz4-java.dll": b"DLL",
                        "net/jpountz/util/linux/amd64/liblz4-java.so": b"SO",
                        "META-INF/maven/at.yawk.lz4/lz4-java/pom.properties": b"version=1.11.4\n"}),
        }

    def gremlin(self):
        return jar({
            "META-INF/MANIFEST.MF": b"Manifest-Version: 1.0\n",
            "org/apache/tinkerpop/gremlin/Other.class": make_class("org/apache/tinkerpop/gremlin/Other"),
            DST + "annotation/JsonProperty.class": make_class(DST + "annotation/JsonProperty"),
            DST + "core/JsonParser.class": make_class(DST + "core/JsonParser"),
            DST + "databind/OldRemoved.class": make_class(DST + "databind/OldRemoved"),
            "META-INF/versions/17/" + DST + "core/internal/v2_18_9/Old.class": make_class("x/Old"),
            "META-INF/versions/21/com/fasterxml/jackson/core/internal/v2_18_9/Stray.class": make_class("x/Stray"),
            "META-INF/versions/": b"",
            "META-INF/maven/com.fasterxml.jackson.core/jackson-core/pom.properties": b"version=2.18.9\n",
            "META-INF/maven/com.fasterxml.jackson.core/jackson-databind/pom.properties": b"version=2.18.9\n",
            "META-INF/maven/com.fasterxml.jackson.core/jackson-annotations/pom.properties": b"version=2.18.9\n",
        })

    def test_gremlin_replaces_core_and_databind_only(self):
        old = self.gremlin()
        new, note = P.patch_gremlin(old, self.sources())
        z, o = zipfile.ZipFile(io.BytesIO(new)), zipfile.ZipFile(io.BytesIO(old))
        names = set(z.namelist())
        self.assertIn(DST + "databind/New.class", names)                     # new class arrives
        self.assertNotIn(DST + "databind/OldRemoved.class", names)           # class gone upstream is gone
        self.assertNotIn("META-INF/versions/17/" + DST + "core/internal/v2_18_9/Old.class", names)
        self.assertNotIn("META-INF/versions/21/com/fasterxml/jackson/core/internal/v2_18_9/Stray.class", names)
        for same in ("META-INF/MANIFEST.MF", "org/apache/tinkerpop/gremlin/Other.class", DST + "annotation/JsonProperty.class",
                     "META-INF/maven/com.fasterxml.jackson.core/jackson-annotations/pom.properties"):
            self.assertEqual(z.read(same), o.read(same), same)
        self.assertIn(b"2.18.11", z.read("META-INF/maven/com.fasterxml.jackson.core/jackson-databind/pom.properties"))
        self.assertIn(b"2.18.11", z.read("META-INF/maven/com.fasterxml.jackson.core/jackson-core/pom.properties"))
        self.assertIn(DST + "core/JsonParser", utf8_constants(z.read(DST + "databind/ObjectMapper.class")))
        self.assertIsNone(z.testzip())

    def test_second_run_changes_nothing(self):
        once, _ = P.patch_gremlin(self.gremlin(), self.sources())
        twice, note = P.patch_gremlin(once, self.sources())
        self.assertEqual(once, twice)
        self.assertIn("already", note)

    def test_databricks_lz4_and_jackson_keep_its_shape(self):
        lz, jk = "com/databricks/client/jdbc42/internal/jpountz/", "com/databricks/client/jdbc42/internal/fasterxml/jackson/"
        old = jar({"com/databricks/Driver.class": make_class("com/databricks/Driver"),
                   lz + "lz4/LZ4Factory.class": make_class(lz + "lz4/LZ4Factory"),
                   lz + "util/windows/amd64/liblz4-java.dll": b"OLD",
                   jk + "core/JsonParser.class": make_class(jk + "core/JsonParser"),
                   jk + "databind/Gone.class": make_class(jk + "databind/Gone"),
                   jk + "annotation/JsonIgnore.class": make_class(jk + "annotation/JsonIgnore"),
                   jk + "datatype/jsr310/JavaTimeModule.class": make_class(jk + "datatype/jsr310/JavaTimeModule"),
                   "META-INF/services/" + jk.replace("/", ".") + "core.JsonFactory": b"svc",
                   "META-INF/maven/at.yawk.lz4/lz4-java/pom.properties": b"version=1.11.1\n",
                   "META-INF/maven/com.fasterxml.jackson.core/jackson-databind/pom.properties": b"version=2.21.5\n",
                   "META-INF/maven/com.fasterxml.jackson.datatype/jackson-datatype-jsr310/pom.properties": b"version=2.21.5\n"})
        src = self.sources()
        src["core2"] = jar({SRC + "core/JsonParser.class": make_class(SRC + "core/JsonParser"),
                            "META-INF/versions/11/" + SRC + "core/Fast.class": make_class(SRC + "core/Fast"),
                            "META-INF/maven/com.fasterxml.jackson.core/jackson-core/pom.properties": b"version=2.21.7\n"})
        src["bind2"] = jar({SRC + "databind/ObjectMapper.class": make_class(SRC + "databind/ObjectMapper"),
                            "META-INF/maven/com.fasterxml.jackson.core/jackson-databind/pom.properties": b"version=2.21.7\n"})
        new, _ = P.patch_databricks(old, src)
        z, o = zipfile.ZipFile(io.BytesIO(new)), zipfile.ZipFile(io.BytesIO(old))
        names = set(z.namelist())
        self.assertEqual(z.read(lz + "util/windows/amd64/liblz4-java.dll"), b"DLL")
        self.assertFalse([n for n in names if n.endswith(".so")])
        self.assertIn(jk + "databind/ObjectMapper.class", names)
        self.assertNotIn(jk + "databind/Gone.class", names)
        self.assertFalse([n for n in names if n.startswith("META-INF/versions/")])   # the shipped jar has none
        for same in ("com/databricks/Driver.class", jk + "annotation/JsonIgnore.class", jk + "datatype/jsr310/JavaTimeModule.class",
                     "META-INF/services/" + jk.replace("/", ".") + "core.JsonFactory",
                     "META-INF/maven/com.fasterxml.jackson.datatype/jackson-datatype-jsr310/pom.properties"):
            self.assertEqual(z.read(same), o.read(same), same)
        self.assertIn(b"1.11.4", z.read("META-INF/maven/at.yawk.lz4/lz4-java/pom.properties"))
        self.assertIn(b"2.21.7", z.read("META-INF/maven/com.fasterxml.jackson.core/jackson-databind/pom.properties"))
        self.assertIn(lz + "util/", utf8_constants(z.read(lz + "lz4/LZ4Factory.class"))[-1])
        again, note = P.patch_databricks(new, src)
        self.assertEqual(again, new)
        self.assertIn("already", note)

    def test_patch_tarball_end_to_end_and_refuses_a_missing_jar(self):
        with tempfile.TemporaryDirectory() as d:
            cache = os.path.join(d, "cache")
            os.makedirs(cache)
            orig, pins = dict(P.PINS), dict(P.PINS)
            for k, data in self.sources().items():
                name = os.path.basename(pins[k][0])
                open(os.path.join(cache, name), "wb").write(data)
                pins[k] = (pins[k][0], hashlib.sha256(data).hexdigest())
            P.PINS = pins
            try:
                tarp = os.path.join(d, "libs.tar.gz")

                def build(members):
                    with tarfile.open(tarp, "w:gz") as t:
                        for n, data in members.items():
                            ti = tarfile.TarInfo(n)
                            ti.size = len(data)
                            t.addfile(ti, io.BytesIO(data))
                build({"m/WEB-INF/lib/gremlin-shaded-3.7.7.jar": self.gremlin(),
                       "m/WEB-INF/lib/databricks-jdbc-2.8.4.jar": jar({"META-INF/maven/at.yawk.lz4/lz4-java/pom.properties": b"version=1.11.1\n"}),
                       "m/WEB-INF/lib/other.jar": b"untouched"})
                P.patch(tarp, cache)
                with tarfile.open(tarp) as t:
                    self.assertEqual(t.extractfile("m/WEB-INF/lib/other.jar").read(), b"untouched")
                    self.assertIn(b"2.18.11", zipfile.ZipFile(t.extractfile("m/WEB-INF/lib/gremlin-shaded-3.7.7.jar")).read(
                        "META-INF/maven/com.fasterxml.jackson.core/jackson-databind/pom.properties"))
                build({"m/WEB-INF/lib/gremlin-shaded-3.7.7.jar": self.gremlin()})
                with self.assertRaises(SystemExit):
                    P.patch(tarp, cache)
                self.assertFalse(os.path.exists(tarp + ".new"))
            finally:
                P.PINS = orig

    def test_a_download_that_does_not_match_its_pin_is_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            open(os.path.join(d, os.path.basename(P.PINS["core"][0])), "wb").write(b"tampered")
            with self.assertRaises(SystemExit):
                P.fetch("core", d)


if __name__ == "__main__":
    unittest.main()
