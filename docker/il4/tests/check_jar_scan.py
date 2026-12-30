"""Fail the image build if Tomcat would skip a jar that carries servlet metadata.

conf/jar-scan.properties makes Tomcat skip almost every jar in WEB-INF/lib when it deploys Monolith. That is only safe
while no skipped jar holds anything Tomcat looks for in a jar at deployment:

  * META-INF/web-fragment.xml
  * META-INF/services/jakarta.servlet.ServletContainerInitializer
  * classes annotated @WebServlet, @WebFilter or @WebListener, or an initializer's @HandlesTypes
  * the JAX-RS types Jersey's initializer asks for: @Path, @Provider, @ApplicationPath, subclasses of Application

Run inside the image (defaults) or point it at another lib directory and catalina.properties.
Exit status 0 = every such jar is scanned, 1 = at least one would be skipped, 2 = nothing to check.
"""
import argparse
import fnmatch
import pathlib
import struct
import sys
import zipfile

SKIP_KEY = "tomcat.util.scan.StandardJarScanFilter.jarsToSkip"
SCAN_KEY = "tomcat.util.scan.StandardJarScanFilter.jarsToScan"

# Tomcat's own jars hold the annotation classes themselves, not uses of them, and stock Tomcat skips them anyway.
FRAMEWORK = ("tomcat-*.jar", "jakarta.servlet-api*.jar", "jakarta.servlet.jsp*.jar", "annotations-api*.jar")

SERVLET_ANNOTATIONS = {
    "Ljakarta/servlet/annotation/WebServlet;": "@WebServlet",
    "Ljakarta/servlet/annotation/WebFilter;": "@WebFilter",
    "Ljakarta/servlet/annotation/WebListener;": "@WebListener",
    "Ljakarta/servlet/annotation/HandlesTypes;": "@HandlesTypes",
}
JAXRS_ANNOTATIONS = {
    "Ljakarta/ws/rs/Path;": "@Path",
    "Ljakarta/ws/rs/ext/Provider;": "@Provider",
    "Ljakarta/ws/rs/ApplicationPath;": "@ApplicationPath",
}
JAXRS_APPLICATION = "jakarta/ws/rs/core/Application"
MARKER_FILES = {
    "META-INF/web-fragment.xml": "web-fragment.xml",
    "META-INF/services/jakarta.servlet.ServletContainerInitializer": "ServletContainerInitializer",
}


def parse_properties(text):
    """java.util.Properties for the cases catalina.properties uses: comments, key=value, trailing-backslash
    continuations. A later definition of a key replaces an earlier one."""
    props, logical = {}, ""
    for raw in text.splitlines():
        line = raw.lstrip()
        if not logical and (not line or line[0] in "#!"):
            continue
        if line.endswith("\\") and (len(line) - len(line.rstrip("\\"))) % 2 == 1:
            logical += line[:-1]
            continue
        logical += line
        key, sep, value = logical.partition("=")
        if sep:
            props[key.strip()] = value.strip()
        logical = ""
    return props


def patterns(value):
    return [p.strip() for p in (value or "").split(",") if p.strip()]


def matches(name, pats):
    return any(fnmatch.fnmatchcase(name, p) for p in pats)


def is_skipped(name, skip, scan):
    """Tomcat's StandardJarScanFilter: a jar in jarsToScan is scanned even when jarsToSkip also matches it."""
    return matches(name, skip) and not matches(name, scan)


def class_facts(data):
    """(utf8 strings, super class name) from a class file's constant pool, or None when it is not a class file."""
    if data[:4] != b"\xca\xfe\xba\xbe":
        return None
    count = struct.unpack(">H", data[8:10])[0]
    pos, utf8, classes = 10, {}, {}
    index = 1
    while index < count:
        tag = data[pos]
        if tag == 1:
            length = struct.unpack(">H", data[pos + 1:pos + 3])[0]
            utf8[index] = data[pos + 3:pos + 3 + length].decode("utf-8", "replace")
            pos += 3 + length
        elif tag == 7:
            classes[index] = struct.unpack(">H", data[pos + 1:pos + 3])[0]
            pos += 3
        elif tag in (8, 16, 19, 20):
            pos += 3
        elif tag == 15:
            pos += 4
        elif tag in (3, 4, 9, 10, 11, 12, 17, 18):
            pos += 5
        elif tag in (5, 6):
            pos += 9
            index += 1
        else:
            return None
        index += 1
    super_index = struct.unpack(">H", data[pos + 4:pos + 6])[0]
    return set(utf8.values()), utf8.get(classes.get(super_index))


def reason_to_scan(path):
    """Why Tomcat has to scan this jar, or None when it has nothing Tomcat looks for."""
    with zipfile.ZipFile(path) as jar:
        names = jar.namelist()
        for entry, label in MARKER_FILES.items():
            if entry in names:
                return label
        wanted = {**SERVLET_ANNOTATIONS, **JAXRS_ANNOTATIONS}
        for entry in names:
            if not entry.endswith(".class"):
                continue
            data = jar.read(entry)
            if b"jakarta/" not in data:  # every marker mentions a jakarta/ name
                continue
            facts = class_facts(data)
            if not facts:
                continue
            strings, parent = facts
            for descriptor, label in wanted.items():
                if descriptor in strings:
                    return "%s in %s" % (label, entry)
            if parent == JAXRS_APPLICATION:
                return "subclass of Application: %s" % entry
    return None


def check(lib, properties_file):
    props = parse_properties(pathlib.Path(properties_file).read_text(encoding="utf-8", errors="replace"))
    skip, scan = patterns(props.get(SKIP_KEY)), patterns(props.get(SCAN_KEY))
    jars = sorted(pathlib.Path(lib).glob("*.jar"))
    skipped = [j for j in jars if is_skipped(j.name, skip, scan)]
    bad, kept = [], []
    for jar in jars:
        if matches(jar.name, FRAMEWORK):
            continue
        reason = reason_to_scan(jar)
        if reason is None:
            continue
        (bad if is_skipped(jar.name, skip, scan) else kept).append((jar.name, reason))
    return jars, skipped, kept, bad


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--lib", default="/opt/tomcat/webapps/Monolith/WEB-INF/lib")
    ap.add_argument("--properties", default="/opt/tomcat/conf/catalina.properties")
    args = ap.parse_args(argv)
    jars, skipped, kept, bad = check(args.lib, args.properties)
    if not jars:
        print("no jars under %s" % args.lib, file=sys.stderr)
        return 2
    print("%d jars, %d skipped by Tomcat, %d scanned" % (len(jars), len(skipped), len(jars) - len(skipped)))
    for name, reason in kept:
        print("  scanned, needed: %s (%s)" % (name, reason))
    for name, reason in bad:
        print("ERROR: %s is skipped but needs scanning (%s); add it to jarsToScan in conf/jar-scan.properties" % (name, reason),
              file=sys.stderr)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
