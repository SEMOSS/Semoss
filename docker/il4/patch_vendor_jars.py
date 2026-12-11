"""Replace the vendored Jackson / lz4 copies inside gremlin-shaded and databricks-jdbc with fixed releases, rewritten to
the same private packages (README 'Vendored jars'). Usage: `patch_vendor_jars.py patch <libraries.tar.gz> [--cache DIR]`. Run by the image build between
the artifact stage and the runtime stage; every download is checked against a pinned SHA-256."""
import hashlib, io, os, struct, sys, tarfile, urllib.request, zipfile

C = "https://repo1.maven.org/maven2/"
PINS = {
    "core": ("com/fasterxml/jackson/core/jackson-core/2.18.11/jackson-core-2.18.11.jar",
             "825fa72dfb9e2f8a642322f1390dbac22c30d15ebd6dc6b3772158821ee124eb"),
    "bind": ("com/fasterxml/jackson/core/jackson-databind/2.18.11/jackson-databind-2.18.11.jar",
             "075ad94a76c3edf83e1972dc26f476361eb6b9d0e260d93fc11105509bc79cab"),
    "core2": ("com/fasterxml/jackson/core/jackson-core/2.21.7/jackson-core-2.21.7.jar",
              "8c5623b98f32d5f7e1287ff61ed50e08ab7b11381e991fff89327faabba42261"),
    "bind2": ("com/fasterxml/jackson/core/jackson-databind/2.21.7/jackson-databind-2.21.7.jar",
              "1290c2795e93e8a6861a6c4d9ff0d844d32f5ea178362cb2721edf5561e828b1"),
    "lz4": ("at/yawk/lz4/lz4-java/1.11.4/lz4-java-1.11.4.jar",
            "58c8e0b813960d2a248e050c353baea73139b48a2ffc55382d42c69707e17325"),
}
JK, JK2, LZ = "2.18.11", "2.21.7", "1.11.4"
SZ = {3: 5, 4: 5, 5: 9, 6: 9, 7: 3, 8: 3, 9: 5, 10: 5, 11: 5, 12: 5, 15: 4, 16: 3, 17: 5, 18: 5, 19: 3, 20: 3}


def tail(n):  # entry name without a META-INF/versions/<N>/ prefix
    return n.split("/", 3)[3] if n.startswith("META-INF/versions/") and n.count("/") >= 3 else n


def relocate_class(d, rules):
    """Rewrite every CONSTANT_Utf8 of a class file by rules [(old, new)] (bytes); the rest is copied unchanged."""
    if d[:4] != b"\xca\xfe\xba\xbe":
        raise ValueError("not a class file")
    n, i, k, out = struct.unpack(">H", d[8:10])[0], 10, 1, [d[:10]]
    while k < n:
        t = d[i]
        if t == 1:
            ln = struct.unpack(">H", d[i + 1:i + 3])[0]
            s = d[i + 3:i + 3 + ln]
            for a, b in rules:
                s = s.replace(a, b)
            out.append(b"\x01" + struct.pack(">H", len(s)) + s)
            i += 3 + ln
        else:
            out.append(d[i:i + SZ[t]])
            i += SZ[t]
            k += t in (5, 6)
        k += 1
    return b"".join(out + [d[i:]])


def moved(zips, src, dst, keep=None, mr=True):
    """{entry: bytes} of the zips' `src` package tree relocated to `dst` (all multi-release slots), plus maven metadata."""
    rules = [(src.rstrip("/").encode(), dst.rstrip("/").encode()),
             (src.rstrip("/").replace("/", ".").encode(), dst.rstrip("/").replace("/", ".").encode())]
    out = {}
    for z in zips:
        for n in z.namelist():
            if n.endswith("/"):
                continue
            base = tail(n)
            pre = n[:len(n) - len(base)]
            if pre and not mr:
                continue
            if base.startswith(src) and (base.endswith(".class") or (keep and base.endswith(keep))):
                b = z.read(n)
                out[pre + dst + base[len(src):]] = relocate_class(b, rules) if base.endswith(".class") else b
            elif n.startswith("META-INF/maven/") and n.endswith(("/pom.properties", "/pom.xml")):
                out[n] = z.read(n)
    return out


def rebuild(jar, drop, add):
    src, buf = zipfile.ZipFile(io.BytesIO(jar)), io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as o:
        for i in src.infolist():
            if i.filename not in add and not drop(i.filename):
                o.writestr(i, src.read(i.filename), compress_type=i.compress_type)
        for n in sorted(add):
            zi = zipfile.ZipInfo(n, (2026, 1, 1, 0, 0, 0))
            zi.compress_type, zi.external_attr = zipfile.ZIP_DEFLATED, 0o644 << 16
            o.writestr(zi, add[n])
    return buf.getvalue()


def version(jar, path):
    try:
        for l in zipfile.ZipFile(io.BytesIO(jar)).read(path).decode().splitlines():
            if l.startswith("version="):
                return l[8:].strip()
    except KeyError:
        pass


def patch_gremlin(jar, s):
    dst = "org/apache/tinkerpop/shaded/jackson/"
    if version(jar, "META-INF/maven/com.fasterxml.jackson.core/jackson-databind/pom.properties") == JK:
        return jar, "already " + JK
    add = moved([zipfile.ZipFile(io.BytesIO(s["core"])), zipfile.ZipFile(io.BytesIO(s["bind"]))], "com/fasterxml/jackson/", dst)

    def drop(n):  # core + databind in every multi-release slot (annotations are not touched), and their maven metadata
        r = tail(n)
        return (r.startswith(("com/fasterxml/jackson/", dst)) and not r.startswith(dst + "annotation/")) or \
            n.startswith(("META-INF/maven/com.fasterxml.jackson.core/jackson-core/",
                          "META-INF/maven/com.fasterxml.jackson.core/jackson-databind/"))
    return rebuild(jar, drop, add), "jackson -> %s (%d entries)" % (JK, len(add))


def patch_databricks(jar, s):
    lz, jk = "com/databricks/client/jdbc42/internal/jpountz/", "com/databricks/client/jdbc42/internal/fasterxml/jackson/"
    todo_lz = version(jar, "META-INF/maven/at.yawk.lz4/lz4-java/pom.properties") != LZ
    todo_jk = version(jar, "META-INF/maven/com.fasterxml.jackson.core/jackson-databind/pom.properties") != JK2
    if not (todo_lz or todo_jk):
        return jar, "already lz4 %s, jackson %s" % (LZ, JK2)
    add = {}
    if todo_lz:  # the shipped jar carries only the Windows native; keep that shape
        add.update(moved([zipfile.ZipFile(io.BytesIO(s["lz4"]))], "net/jpountz/", lz, "windows/amd64/liblz4-java.dll"))
    if todo_jk:  # core + databind only; its annotations and jsr310 module stay, and it ships no multi-release copies
        add.update(moved([zipfile.ZipFile(io.BytesIO(s["core2"])), zipfile.ZipFile(io.BytesIO(s["bind2"]))],
                         "com/fasterxml/jackson/", jk, None, False))

    def drop(n):
        return (todo_lz and n.startswith((lz, "META-INF/maven/at.yawk.lz4/lz4-java/"))) or (todo_jk and (
            (n.startswith(jk) and not n.startswith((jk + "annotation/", jk + "datatype/"))) or n.startswith(
                ("META-INF/maven/com.fasterxml.jackson.core/jackson-core/", "META-INF/maven/com.fasterxml.jackson.core/jackson-databind/"))))
    return rebuild(jar, drop, add), "lz4-java %s, jackson %s (%d entries)" % (LZ, JK2, len(add))


def fetch(k, cache):
    p, want = PINS[k]
    f = cache and os.path.join(cache, os.path.basename(p))
    d = open(f, "rb").read() if f and os.path.exists(f) else urllib.request.urlopen(C + p, timeout=120).read()
    if hashlib.sha256(d).hexdigest() != want:
        raise SystemExit("ERROR: %s does not match its pinned sha256" % p)
    return d


def patch(path, cache=None):
    s, done = {k: fetch(k, cache) for k in PINS}, []
    with tarfile.open(path, "r:gz") as a, tarfile.open(path + ".new", "w:gz") as b:
        for m in a.getmembers():
            d = a.extractfile(m).read() if m.isfile() else None
            for pre, fn in (("gremlin-shaded-", patch_gremlin), ("databricks-jdbc-", patch_databricks)):
                if d is not None and os.path.basename(m.name).startswith(pre) and m.name.endswith(".jar"):
                    d, note = fn(d, s)
                    m.size = len(d)
                    done.append("%s: %s" % (os.path.basename(m.name), note))
            b.addfile(m, io.BytesIO(d) if d is not None else None)
    if len(done) != 2:
        os.remove(path + ".new")
        raise SystemExit("ERROR: gremlin-shaded and databricks-jdbc were not both in the libraries archive: %s" % done)
    os.replace(path + ".new", path)
    print("\n".join("patched " + x for x in done))


if __name__ == "__main__":
    a = sys.argv[1:]
    if len(a) >= 2 and a[0] == "patch":
        patch(a[1], a[a.index("--cache") + 1] if "--cache" in a else None)
    else:
        sys.exit(__doc__)
