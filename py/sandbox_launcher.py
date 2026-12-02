#!/usr/bin/env python3
"""
sandbox_launcher.py -- optional, unprivileged OS-level sandbox for the SEMOSS
Python worker, built from Linux user + mount (+ net) namespaces. This is an
additive launch path (SANDBOX_MODE=NAMESPACE; legacy NSJAIL configs are accepted
by the Java launcher); the existing fakechroot path is unchanged and remains the
default. It needs only *unprivileged* user namespaces (works on GKE Autopilot
under runtimeClassName: gvisor).

----------------------------------------------------------------------------
The two processes
----------------------------------------------------------------------------
This script forks into two long-lived processes:

  1. SUPERVISOR (the original process, stays as Java's child)
     - Keeps the real SEMOSS filesystem visible in its own private mount view.
     - Owns the live "inject-root(s)" (see below) and bind-mounts authorized
       project / asset / insight folders into them on demand.
     - Listens on a Unix-domain control socket for INJECT / REMOVE / PING
       commands that Java sends as the user is granted access to things.

  2. INTERPRETER (the forked child = the actual gaas Python worker)
     - Gets its own mount namespace, pivot_root()s into a minimal throwaway
       root that contains ONLY /usr,/bin,/lib,... + a private /tmp + the SEMOSS
       py/ code -- the rest of the host filesystem simply does not exist here.
     - unshare(NEWNET) -> empty network namespace -> no route off the box.
     - Drops every Linux capability and installs a seccomp filter, then execs
       gaas_tcp_socket_server.py. From this point the worker cannot escalate,
       cannot reach the network, and cannot see another user's files.

----------------------------------------------------------------------------
What is an "inject-root"? (this is the only non-obvious part)
----------------------------------------------------------------------------
The worker is long-lived and holds Python REPL state, but the set of projects
a user may touch grows *during* the session (lazy load + mid-session grants).
We therefore need a way to make a folder appear inside the already-running,
already-locked-down interpreter -- without restarting it.

Linux shared mount propagation does exactly this. An "inject-root" is a
directory that we mark as a SHARED mount in the supervisor and as a SLAVE
mount in the interpreter. Any bind-mount the supervisor later creates *under*
that directory automatically propagates across the namespace boundary and
shows up, live, inside the interpreter -- while everything NOT injected stays
invisible. Removing the bind makes it disappear again.

Why is the inject-root the SEMOSS home (/opt/semosshome)?
Because every path the worker might be granted -- project app-roots, the user's
asset folder, per-insight scratch folders -- lives somewhere under the SEMOSS
home. Making that one directory the inject-root lets us bind ANY of them in at
their real path on demand. (An earlier version used a narrower root and missed
asset / insight paths -- hence "ERR path not under an inject-root".) Note: we do
NOT bind the SEMOSS home itself -- only the individual authorized subfolders,
so users stay isolated from each other.

Run modes:
  --self-test   build the jail, harden, and assert the security properties
                end-to-end with no gaas server (the CI gate)
  (default)     build the jail, exec the gaas worker, and serve the
                INJECT/REMOVE/PING control protocol on --control-socket
"""
import argparse
import ctypes
import errno
import os
import platform
import posixpath
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time

libc = ctypes.CDLL("libc.so.6", use_errno=True)

# ---------------------------------------------------------------------------
# namespace / mount constants
# ---------------------------------------------------------------------------
CLONE_NEWNS = 0x00020000
CLONE_NEWUSER = 0x10000000
CLONE_NEWNET = 0x40000000
CLONE_NEWPID = 0x20000000
PR_SET_PDEATHSIG = 1
SIGKILL = 9

MS_RDONLY = 1
MS_BIND = 0x1000
MS_REMOUNT = 0x20
MS_REC = 0x4000
MS_PRIVATE = 1 << 18
MS_SLAVE = 1 << 19
MS_SHARED = 1 << 20
MS_NOSUID = 2
MS_NODEV = 4
MS_NOEXEC = 8
MS_NOATIME = 1024
MS_NODIRATIME = 2048
MS_STRICTATIME = 1 << 24
ST_RELATIME = 4096  # statvfs f_flag bit; the mount(2) flag is a different value

MNT_DETACH = 2

# ---------------------------------------------------------------------------
# per-architecture syscall numbers (libc symbols are arch-independent, but
# pivot_root / capset / the seccomp blocklist must be looked up by number).
# ---------------------------------------------------------------------------
_MACHINE = platform.machine()
if _MACHINE in ("x86_64", "amd64"):
    AUDIT_ARCH = 0xC000003E
    SYS_pivot_root = 155
    SYS_capset = 126
    _BLOCK = {
        "mount": 165, "umount2": 166, "unshare": 272, "setns": 308,
        "pivot_root": 155, "chroot": 161, "ptrace": 101,
        "process_vm_readv": 310, "process_vm_writev": 311,
        "bpf": 321, "perf_event_open": 298,
        "add_key": 248, "request_key": 249, "keyctl": 250,
        "init_module": 175, "finit_module": 313, "delete_module": 176,
        "kexec_load": 246, "kexec_file_load": 320,
        "name_to_handle_at": 303, "open_by_handle_at": 304,
        "open_tree": 428, "move_mount": 429, "fsopen": 430, "fsconfig": 431,
        "fsmount": 432, "fspick": 433, "mount_setattr": 442,
    }
    SYS_socket = 41
    _IS_X86_64 = True
elif _MACHINE in ("aarch64", "arm64"):
    AUDIT_ARCH = 0xC00000B7
    SYS_pivot_root = 41
    SYS_capset = 91
    _BLOCK = {
        "mount": 40, "umount2": 39, "unshare": 97, "setns": 268,
        "pivot_root": 41, "chroot": 51, "ptrace": 117,
        "process_vm_readv": 270, "process_vm_writev": 271,
        "bpf": 280, "perf_event_open": 241,
        "add_key": 217, "request_key": 218, "keyctl": 219,
        "init_module": 105, "finit_module": 273, "delete_module": 106,
        "kexec_load": 104, "kexec_file_load": 294,
        "name_to_handle_at": 264, "open_by_handle_at": 265,
        "open_tree": 428, "move_mount": 429, "fsopen": 430, "fsconfig": 431,
        "fsmount": 432, "fspick": 433, "mount_setattr": 442,
    }
    SYS_socket = 198
    _IS_X86_64 = False
else:
    AUDIT_ARCH = None  # seccomp disabled on unknown arch (logged loudly)
    SYS_pivot_root = SYS_capset = SYS_socket = None
    _BLOCK = {}
    _IS_X86_64 = False


# ---------------------------------------------------------------------------
# thin syscall wrappers
# ---------------------------------------------------------------------------
def _chk(rc, what):
    if rc != 0:
        e = ctypes.get_errno()
        raise OSError(e, "%s: %s" % (what, os.strerror(e)))


def _mount(src, tgt, fs, flags, data=None):
    return libc.mount(
        src.encode() if src else None,
        tgt.encode(),
        fs.encode() if fs else None,
        ctypes.c_ulong(flags),
        data.encode() if data else None,
    )


def _umount2(tgt, flags):
    return libc.umount2(tgt.encode(), flags)


def _pivot_root(new, old):
    return libc.syscall(SYS_pivot_root, new.encode(), old.encode())


# ---------------------------------------------------------------------------
# user namespace bootstrap (best-effort uid/gid map -- see plan gotchas:
# when caps are already held under gVisor, /proc/self/setgroups is rejected and
# unnecessary, so all of these writes are best-effort).
# ---------------------------------------------------------------------------
def enter_userns():
    uid, gid = os.getuid(), os.getgid()
    if libc.unshare(CLONE_NEWUSER) != 0:
        e = ctypes.get_errno()
        raise OSError(e, "unshare(CLONE_NEWUSER): " + os.strerror(e))
    try:
        with open("/proc/self/setgroups", "w") as f:
            f.write("deny")
    except OSError:
        pass
    for mapfile, val in (("/proc/self/gid_map", "0 %d 1" % gid),
                         ("/proc/self/uid_map", "0 %d 1" % uid)):
        try:
            with open(mapfile, "w") as f:
                f.write(val)
        except OSError as e:
            sys.stderr.write("note: could not write %s (%s) -- continuing "
                             "(already mapped / privileged)\n" % (mapfile, e))


# ---------------------------------------------------------------------------
# minimal jail root
# ---------------------------------------------------------------------------
# system dirs the interpreter needs. NOT /opt -- that holds the SEMOSS home and
# every user's chroot/project data; individual authorized folders are exposed
# only via the inject-roots, never the whole tree.
DEFAULT_RO_PATHS = [
    "/usr", "/bin", "/sbin", "/lib", "/lib64", "/lib32", "/libx32", "/etc",
]
DEV_NODES = ["null", "zero", "full", "random", "urandom", "tty"]

# Opt-in narrowing of the system folders above (--mask-bins / --minimal-etc).
# Off unless asked for: the default jail binds DEFAULT_RO_PATHS whole.
DEFAULT_MASK_BIN_DIRS = [
    "/usr/bin", "/usr/sbin", "/usr/local/bin", "/usr/local/sbin", "/bin", "/sbin",
]
# env: `#!/usr/bin/env` shebangs. sh: subprocess(shell=True) and the worker's
# own CMD handlers. ldconfig: ctypes.util.find_library() shells out to it.
DEFAULT_ALLOW_BINS = ["env", "sh", "ldconfig"]
# Enough for the dynamic loader, user/group lookups, DNS and TLS. Entries are
# relative to /etc and may be files or folders.
DEFAULT_ETC_ALLOW = [
    "ld.so.cache", "nsswitch.conf", "passwd", "group", "hosts", "host.conf",
    "resolv.conf", "gai.conf", "services", "protocols", "localtime",
    "timezone", "ssl/certs", "ssl/openssl.cnf",
]


def _bind(src, tgt, ro, strict=False):
    """Bind `src` at `tgt`. `strict` makes a bind that cannot be made read-only
    fatal even without --require-ro; it is for the worker code every python on
    the server runs, where a writable copy is an escape."""
    # a file source needs a file mount point, and MS_REC only applies to folders
    if os.path.isdir(src):
        os.makedirs(tgt, exist_ok=True)
        rec = MS_REC
    else:
        os.makedirs(os.path.dirname(tgt), exist_ok=True)
        open(tgt, "a").close()
        rec = 0
    _chk(_mount(src, tgt, "", MS_BIND | rec), "bind %s" % src)
    if ro and not _remount_ro(tgt, rec=bool(rec)):
        _ro_failed(tgt, force=strict)


# --require-ro: a bind that cannot be made read-only stops the launch (or the
# inject) instead of only logging a warning. Off by default.
_STRICT_RO = False


def _set_strict_ro(flag):
    global _STRICT_RO
    _STRICT_RO = bool(flag)


def _remount_ro(tgt, rec=True):
    """Remount the bind at `tgt` read-only and return whether it now is.

    A mount inherited into a user namespace has its nosuid/nodev/noexec and
    atime flags locked, and the kernel refuses a remount that changes one. So
    the remount repeats the flags the mount already has. Without that it fails
    on such a mount, and the bind stays read-write: harmless for root-owned
    /usr, but the worker runs as the same uid that owns the shared py/ folder."""
    keep = 0
    try:
        have = os.statvfs(tgt).f_flag
        keep = have & (MS_NOSUID | MS_NODEV | MS_NOEXEC | MS_NOATIME | MS_NODIRATIME)
        if not have & (MS_NOATIME | ST_RELATIME):
            keep |= MS_STRICTATIME  # strictatime; the default would be relatime
    except OSError:
        pass
    _mount("none", tgt, "", MS_BIND | MS_REMOUNT | MS_RDONLY | keep | (MS_REC if rec else 0))
    # judge by the result, not the return code: a filesystem that is already
    # read-only refuses the remount and is read-only all the same
    try:
        return bool(os.statvfs(tgt).f_flag & MS_RDONLY)
    except OSError:
        return False


def _ro_failed(path, force=False):
    msg = "%s could not be made read-only" % path
    if _STRICT_RO or force:
        raise OSError(errno.EROFS, msg + "; refusing to start the sandbox")
    sys.stderr.write("WARNING: %s; code in the jail can modify it "
                     "(--require-ro stops the launch instead)\n" % msg)


def _seal(tgt):
    """Make a tmpfs we built read-only. The interpreter is uid 0 inside its user
    namespace, so it owns the tmpfs and could otherwise write into it."""
    if not _remount_ro(tgt, rec=False):
        _ro_failed(tgt)


def _etc_rel(entry):
    """Normalise an --etc-allow entry (`hosts`, `ssl/certs` or `/etc/hosts`) to a
    path relative to /etc, or None when it would leave /etc."""
    entry = entry.strip()
    if entry.startswith("/etc/"):
        entry = entry[len("/etc/"):]
    rel = posixpath.normpath(entry)
    if not entry or posixpath.isabs(rel) or rel == "." or rel.split("/")[0] == "..":
        return None
    return rel


def _mask_bin_dir(jail, host_dir, allow_bins):
    """Hide `host_dir` inside the jail: an empty read-only tmpfs replaces it and
    only the allowed binaries are bound back in from the host. A name that is a
    symlink on the host (sh -> dash) is bound as its target."""
    tgt = jail + host_dir
    if not os.path.isdir(host_dir):
        return
    # the folder is only in the jail when its parent was bound (/usr, /bin);
    # with --no-default-ro it may have to be created
    os.makedirs(tgt, exist_ok=True)
    _chk(_mount("tmpfs", tgt, "tmpfs", 0, "size=1m,mode=755"), "mask %s" % host_dir)
    for name in allow_bins:
        src = os.path.join(host_dir, name)
        if os.path.isfile(src):
            _bind(src, os.path.join(tgt, name), ro=True)
    _seal(tgt)


def _minimal_etc(jail, etc_allow):
    """Replace /etc inside the jail with an empty read-only tmpfs holding only the
    allowed entries, bound from the host."""
    tgt = jail + "/etc"
    os.makedirs(tgt, exist_ok=True)
    _chk(_mount("tmpfs", tgt, "tmpfs", 0, "size=1m,mode=755"), "tmpfs /etc")
    for entry in etc_allow:
        rel = _etc_rel(entry)
        if rel is None:
            sys.stderr.write("note: ignoring --etc-allow %r (not under /etc)\n" % entry)
            continue
        src = "/etc/" + rel
        if os.path.exists(src):
            _bind(src, tgt + "/" + rel, ro=True)
    _seal(tgt)


def build_jail(jail, ro_paths, rw_paths, inject_roots,
               mask_bin_dirs=None, allow_bins=None, etc_allow=None,
               strict_ro_paths=()):
    """Construct the interpreter's minimal root under `jail` (runs in the
    supervisor, before the fork).

    `inject_roots` are absolute directories that the supervisor will inject
    projects *into* after the interpreter is running; each is created and made
    a SHARED mount so those later binds PROPAGATE across the namespace boundary
    (see the module docstring). Everything not bound here -- the rest of the
    host filesystem, other users' projects, the un-injected contents of the
    inject-roots -- is invisible inside the jail.

    Optional narrowing, off when left None: `mask_bin_dirs` are hidden behind
    an empty tmpfs that holds only the `allow_bins` names; `etc_allow` swaps the
    whole-/etc bind for a tmpfs holding only those /etc entries. A path in
    `strict_ro_paths` that cannot be made read-only stops the build."""
    if etc_allow is not None:
        ro_paths = [p for p in ro_paths if p != "/etc"]
    os.makedirs(jail, exist_ok=True)
    # new root must itself be a mount point for pivot_root
    _chk(_mount(jail, jail, "", MS_BIND), "bind jail->self")

    # Mark the inject-roots SHARED first, so any ro/rw bind that lands under one
    # (e.g. the py-folder and insight-folder live under the SEMOSS home) is
    # inside the shared subtree and later injects there propagate into the
    # interpreter.
    for root in inject_roots:
        tgt = jail + root
        os.makedirs(tgt, exist_ok=True)
        _chk(_mount(tgt, tgt, "", MS_BIND), "bind inject-root->self %s" % root)
        _chk(_mount("none", tgt, "", MS_SHARED), "make-shared inject-root %s" % root)

    for p in ro_paths:
        if os.path.exists(p):
            _bind(p, jail + p, ro=True, strict=p in strict_ro_paths)

    # after the ro binds: the folders being masked must already be in the jail
    for d in (mask_bin_dirs or []):
        _mask_bin_dir(jail, d, allow_bins or [])
    if etc_allow is not None:
        _minimal_etc(jail, etc_allow)

    # tmpfs /tmp (writable scratch)
    tmp = os.path.join(jail, "tmp")
    os.makedirs(tmp, exist_ok=True)
    _chk(_mount("tmpfs", tmp, "tmpfs", 0, "size=512m,mode=1777"), "tmpfs /tmp")

    for p in rw_paths:
        if p and os.path.exists(p):
            _bind(p, jail + p, ro=False)

    # minimal /dev
    dev = os.path.join(jail, "dev")
    os.makedirs(dev, exist_ok=True)
    _chk(_mount("tmpfs", dev, "tmpfs", 0, "mode=755,size=16m"), "tmpfs /dev")
    for node in DEV_NODES:
        host = "/dev/" + node
        if os.path.exists(host):
            tgt = os.path.join(dev, node)
            open(tgt, "w").close()
            if _mount(host, tgt, "", MS_BIND) != 0:
                os.remove(tgt)
    shm = os.path.join(dev, "shm")
    os.makedirs(shm, exist_ok=True)
    _mount("tmpfs", shm, "tmpfs", 0, "mode=1777,size=64m")

    os.makedirs(os.path.join(jail, "oldroot"), exist_ok=True)


def enter_jail(jail, inject_roots, unshare_net, ro_skeleton=False):
    """Run in the interpreter (child): own mount ns, mark inject-roots SLAVE
    (so supervisor injects flow IN but our changes never flow back OUT), pivot
    into the minimal root, detach the old root, optionally drop the network.

    `ro_skeleton` also makes the jail's own folders read-only: its root and the
    empty inject-root skeletons live on the host disk with no quota, so the
    interpreter could otherwise fill it. Only these mounts change, and only in
    this namespace: /tmp, the rw binds and every folder injected later keep
    their own access, and the supervisor still creates mount points in its
    rw view."""
    _chk(libc.unshare(CLONE_NEWNS), "child unshare(CLONE_NEWNS)")
    for root in inject_roots:
        _chk(_mount("none", jail + root, "", MS_SLAVE),
             "child make-slave inject-root %s" % root)
    if ro_skeleton:
        for tgt in [jail] + [jail + root for root in inject_roots]:
            if not _remount_ro(tgt, rec=False):
                _ro_failed(tgt)
    if unshare_net:
        # empty network namespace -> no route off the box.  AF_UNIX still works
        # (it is filesystem-based), which is why the broker<->worker channel
        # must be a Unix domain socket (plan 6d).
        _chk(libc.unshare(CLONE_NEWNET), "child unshare(CLONE_NEWNET)")
    _chk(_pivot_root(jail, os.path.join(jail, "oldroot")), "pivot_root")
    os.chdir("/")
    _chk(_umount2("/oldroot", MNT_DETACH), "detach oldroot")
    try:
        os.rmdir("/oldroot")
    except OSError:
        pass


# ---------------------------------------------------------------------------
# capability drop + seccomp (applied in the interpreter, after the privileged
# setup is done, before any user code runs).
# ---------------------------------------------------------------------------
PR_CAPBSET_DROP = 24
PR_SET_NO_NEW_PRIVS = 38
PR_SET_SECCOMP = 22
PR_CAP_AMBIENT = 47
PR_CAP_AMBIENT_CLEAR_ALL = 4
SECCOMP_MODE_FILTER = 2
_LINUX_CAPABILITY_VERSION_3 = 0x20080522


class _CapHeader(ctypes.Structure):
    _fields_ = [("version", ctypes.c_uint32), ("pid", ctypes.c_int)]


class _CapData(ctypes.Structure):
    _fields_ = [("effective", ctypes.c_uint32),
                ("permitted", ctypes.c_uint32),
                ("inheritable", ctypes.c_uint32)]


def drop_capabilities():
    # clear the bounding set (needs CAP_SETPCAP, which we still hold) so caps
    # cannot be regained across an execve.
    for cap in range(0, 64):
        libc.prctl(PR_CAPBSET_DROP, cap, 0, 0, 0)
    libc.prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0)
    if SYS_capset is not None:
        hdr = _CapHeader(_LINUX_CAPABILITY_VERSION_3, 0)
        data = (_CapData * 2)()  # all zero -> drop effective/permitted/inherit
        libc.syscall(SYS_capset, ctypes.byref(hdr), ctypes.byref(data))
    libc.prctl(PR_CAP_AMBIENT, PR_CAP_AMBIENT_CLEAR_ALL, 0, 0, 0)


# classic BPF building blocks for the seccomp filter
_BPF_LD = 0x00
_BPF_W = 0x00
_BPF_ABS = 0x20
_BPF_JMP = 0x05
_BPF_JEQ = 0x10
_BPF_JGE = 0x30
_BPF_K = 0x00
_BPF_RET = 0x06

SECCOMP_RET_ALLOW = 0x7FFF0000
SECCOMP_RET_KILL_PROCESS = 0x80000000
SECCOMP_RET_ERRNO = 0x00050000
EPERM = 1
EACCES = 13
AF_UNIX = 1

# seccomp_data field offsets
_OFF_NR = 0
_OFF_ARCH = 4
_OFF_ARG0 = 16


class _SockFilter(ctypes.Structure):
    _fields_ = [("code", ctypes.c_uint16), ("jt", ctypes.c_uint8),
                ("jf", ctypes.c_uint8), ("k", ctypes.c_uint32)]


class _SockFprog(ctypes.Structure):
    _fields_ = [("len", ctypes.c_uint16),
                ("filter", ctypes.POINTER(_SockFilter))]


def _stmt(code, k):
    return _SockFilter(code, 0, 0, k)


def _jump(code, k, jt, jf):
    return _SockFilter(code, jt, jf, k)


def _build_seccomp_filter(restrict_inet=True):
    """Default-ALLOW filter that denies a fixed blocklist of escape/privilege
    syscalls with EPERM.

    When restrict_inet is True (the default, used with CLONE_NEWNET) socket()
    is additionally restricted to AF_UNIX only -- this is defence in depth on
    top of the empty netns. When restrict_inet is False (used when the worker
    runs in the host network namespace and needs outbound TCP/UDP), all socket
    families are permitted and only the escape/privilege blocklist applies."""
    prog = []
    # 1. pin the architecture (prevents x32 / i386 number-aliasing bypass)
    prog.append(_stmt(_BPF_LD | _BPF_W | _BPF_ABS, _OFF_ARCH))
    prog.append(_jump(_BPF_JMP | _BPF_JEQ | _BPF_K, AUDIT_ARCH, 1, 0))
    prog.append(_stmt(_BPF_RET | _BPF_K, SECCOMP_RET_KILL_PROCESS))
    # 2. load the syscall number
    prog.append(_stmt(_BPF_LD | _BPF_W | _BPF_ABS, _OFF_NR))
    if _IS_X86_64:
        # kill x32 syscalls (nr | 0x40000000)
        prog.append(_jump(_BPF_JMP | _BPF_JGE | _BPF_K, 0x40000000, 0, 1))
        prog.append(_stmt(_BPF_RET | _BPF_K, SECCOMP_RET_KILL_PROCESS))
    # 3. blocklist -> EPERM
    for nr in sorted(set(_BLOCK.values())):
        prog.append(_jump(_BPF_JMP | _BPF_JEQ | _BPF_K, nr, 0, 1))
        prog.append(_stmt(_BPF_RET | _BPF_K, SECCOMP_RET_ERRNO | EPERM))
    # 4. socket(): when in an empty netns, allow AF_UNIX only (else EACCES).
    #    When the worker shares the host netns (--no-net), skip this rule so
    #    AF_INET/AF_INET6 calls succeed normally.
    if restrict_inet and SYS_socket is not None:
        prog.append(_jump(_BPF_JMP | _BPF_JEQ | _BPF_K, SYS_socket, 0, 3))
        prog.append(_stmt(_BPF_LD | _BPF_W | _BPF_ABS, _OFF_ARG0))
        prog.append(_jump(_BPF_JMP | _BPF_JEQ | _BPF_K, AF_UNIX, 1, 0))
        prog.append(_stmt(_BPF_RET | _BPF_K, SECCOMP_RET_ERRNO | EACCES))
    # 5. default allow
    prog.append(_stmt(_BPF_RET | _BPF_K, SECCOMP_RET_ALLOW))
    return prog


def install_seccomp(restrict_inet=True):
    if AUDIT_ARCH is None:
        sys.stderr.write("WARNING: unknown arch %r -- seccomp filter NOT "
                         "installed\n" % _MACHINE)
        return
    prog = _build_seccomp_filter(restrict_inet=restrict_inet)
    arr = (_SockFilter * len(prog))(*prog)
    fprog = _SockFprog(len(prog), arr)
    # no_new_privs already set in drop_capabilities(); required so an
    # unprivileged process may install a filter.
    rc = libc.prctl(PR_SET_SECCOMP, SECCOMP_MODE_FILTER,
                    ctypes.cast(ctypes.byref(fprog), ctypes.c_void_p), 0, 0)
    if rc != 0:
        e = ctypes.get_errno()
        raise OSError(e, "prctl(PR_SET_SECCOMP): " + os.strerror(e))


def harden(unshare_net_already_done=True):
    """Final, irreversible lockdown of the interpreter.  Call after pivot_root
    and (optional) net unshare, immediately before running user code / exec.

    When unshare_net_already_done is True the worker is in an empty network
    namespace, so socket() is restricted to AF_UNIX only as defence in depth.
    When False the worker shares the host netns and needs AF_INET/AF_INET6."""
    drop_capabilities()
    install_seccomp(restrict_inet=unshare_net_already_done)


# ---------------------------------------------------------------------------
# supervisor inject/remove primitives (run in the supervisor, which still holds
# CAP_SYS_ADMIN-in-userns and can see the backing store).
# ---------------------------------------------------------------------------
def inject(jail, src, dst, mode="rw"):
    """Bind `src` to `jail + dst` so it propagates into the running interpreter
    (where it appears at `dst`). `dst` must live under a shared inject-root.
    Idempotent (mirrors today's Files.exists symlink guard)."""
    tgt = jail + dst
    if os.path.ismount(tgt):
        return  # already injected
    if not os.path.isdir(src):
        raise OSError(2, "no such source to inject: %s" % src)
    os.makedirs(tgt, exist_ok=True)
    _chk(_mount(src, tgt, "", MS_BIND | MS_REC), "inject %s" % dst)
    if mode == "ro" and not _remount_ro(tgt):
        try:
            _ro_failed(dst)
        except OSError:
            _umount2(tgt, MNT_DETACH)
            raise


def remove(jail, dst):
    tgt = jail + dst
    if os.path.ismount(tgt):
        _chk(_umount2(tgt, MNT_DETACH), "remove %s" % dst)


# ===========================================================================
# SELF-TEST -- the EKS/CI gate.  Builds the full jail, hardens, and asserts the
# security properties end-to-end without needing the gaas server.
# ===========================================================================
def _hardening_opts(args):
    """build_jail() keyword arguments for the opt-in narrowing flags; empty when
    none is set, which leaves the jail exactly as it has always been."""
    opts = {}
    if args.mask_bins:
        names = args.allow_bin or DEFAULT_ALLOW_BINS
        opts["mask_bin_dirs"] = DEFAULT_MASK_BIN_DIRS
        opts["allow_bins"] = [n for n in names
                              if n and "/" not in n and n not in (".", "..")]
    if args.minimal_etc:
        opts["etc_allow"] = args.etc_allow or DEFAULT_ETC_ALLOW
    return opts


def _self_test(args):
    print("=== sandbox_launcher self-test (%s) ===" % _MACHINE)
    try:
        enter_userns()
    except OSError as e:
        print("PREREQ NOT MET: cannot create user namespace unprivileged (%s)." % e)
        print("Flip the container seccomp profile / use runtimeClassName: gvisor")
        print("(see docker/SANDBOX_USERNS_TESTING.md). Exiting 0.")
        sys.exit(0)

    _chk(libc.unshare(CLONE_NEWNS), "supervisor unshare(CLONE_NEWNS)")
    _chk(_mount("none", "/", "", MS_REC | MS_PRIVATE), "make-rprivate /")

    _set_strict_ro(args.require_ro)
    work = tempfile.mkdtemp(prefix="sbx-selftest-")
    backing = os.path.join(work, "backing")
    for proj, content in [("projectB", "B_DATA"), ("projectC", "C_DATA"),
                          ("projectD", "D_DATA"),
                          ("otherUser_secret", "SHOULD_NOT_LEAK")]:
        os.makedirs(os.path.join(backing, proj))
        with open(os.path.join(backing, proj, "data.csv"), "w") as f:
            f.write(content)

    jail = os.path.join(work, "jail")
    inject_roots = ["/projects"]
    opts = _hardening_opts(args)
    extra = [os.path.abspath(p) for p in args.extra_ro if p]
    ro_paths = ([] if args.no_default_ro else list(DEFAULT_RO_PATHS)) + extra
    # stands in for the shared py/ folder: owned by this uid, so only the mount
    # mode keeps it unwritable. Outside /tmp, which the jail covers with a tmpfs.
    pyroot = tempfile.mkdtemp(prefix="sbx-selftest-py-",
                              dir="/var/tmp" if os.path.isdir("/var/tmp") else None)
    pyfolder = os.path.join(pyroot, "py")
    os.makedirs(pyfolder)
    with open(os.path.join(pyfolder, "marker"), "w") as f:
        f.write("PY_DATA")
    ro_paths.append(pyfolder)
    # strict, as the real worker code is: a py/ that stays writable fails the test
    build_jail(jail, ro_paths, rw_paths=[], inject_roots=inject_roots,
               strict_ro_paths=[pyfolder], **opts)

    c2p_r, c2p_w = os.pipe()
    p2c_r, p2c_w = os.pipe()
    supervisor_pid = os.getpid()
    if args.pid_ns:
        _chk(libc.unshare(CLONE_NEWPID), "supervisor unshare(CLONE_NEWPID)")
    pid = os.fork()

    # ---------------- interpreter (child) --------------------------------
    if pid == 0:
        os.close(c2p_r)
        os.close(p2c_w)
        if args.pid_ns:
            _chk(libc.prctl(PR_SET_PDEATHSIG, SIGKILL, 0, 0, 0), "prctl(PR_SET_PDEATHSIG)")
        enter_jail(jail, inject_roots, unshare_net=True, ro_skeleton=args.ro_skeleton)
        harden()
        if args.pid_ns:
            _start_init()  # returns in the worker; this process stays as pid 1
        x = 1  # in-memory REPL state; must survive every injection

        def emit(s):
            os.write(c2p_w, (s + "\n").encode())

        emit("READY x=%d" % x)
        buf = b""
        while True:
            ch = os.read(p2c_r, 1)
            if not ch:
                break
            if ch != b"\n":
                buf += ch
                continue
            line = buf.decode()
            buf = b""
            if line == "EXIT":
                emit("BYE")
                os._exit(0)
            elif line == "STATE":
                emit("STATE x=%d" % x)
            elif line == "LIST":
                try:
                    emit("LIST %s" % ",".join(sorted(os.listdir("/projects"))))
                except Exception as ex:
                    emit("LIST_ERR %s" % type(ex).__name__)
            elif line.startswith("READ "):
                p = line[5:]
                try:
                    # sanitise: file contents must never carry newlines into the
                    # line-delimited test protocol (e.g. multi-line /etc files).
                    body = open(p).read().strip().replace("\n", " ").replace("\r", " ")
                    emit("READ_OK %s=%s" % (p, body[:200]))
                except Exception as ex:
                    emit("READ_FAIL %s (%s)" % (p, type(ex).__name__))
            elif line == "PIDS":
                others = 0
                for other in range(1, 65536):
                    if other == os.getpid():
                        continue
                    try:
                        os.kill(other, 0)  # signal 0: existence and permission check only
                        others += 1
                    except OSError:
                        pass
                emit("PIDS pid=%d others=%d" % (os.getpid(), others))
            elif line.startswith("SIGNAL0 "):
                # signal 0 only checks whether the process can be signalled
                rc = libc.kill(int(line[8:]), 0)
                emit("SIGNAL0 rc=%d errno=%d" % (rc, ctypes.get_errno()))
            elif line.startswith("LISTDIR "):
                try:
                    emit("LISTDIR %s" % ",".join(sorted(os.listdir(line[8:]))))
                except Exception as ex:
                    emit("LISTDIR_ERR %s" % type(ex).__name__)
            elif line.startswith("WRITE "):
                try:
                    open(line[6:], "w").close()
                    emit("WRITE_OK")
                except Exception as ex:
                    emit("WRITE_FAIL %s" % type(ex).__name__)
            elif line.startswith("RUN "):
                try:
                    rc = subprocess.run(line[4:].split(), stdout=subprocess.DEVNULL,
                                        stderr=subprocess.DEVNULL).returncode
                    emit("RUN rc=%d" % rc)
                except Exception as ex:
                    emit("RUN_ERR %s" % type(ex).__name__)
            elif line == "EGRESS":
                # AF_INET socket must be refused by seccomp (EACCES); even if it
                # were not, the empty netns has no route.
                try:
                    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                    s.close()
                    emit("EGRESS_OPEN")  # bad
                except OSError as ex:
                    emit("EGRESS_BLOCKED %s" % ex.errno)
            elif line == "UNIX_OK":
                try:
                    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                    s.close()
                    emit("UNIX_OK")
                except OSError as ex:
                    emit("UNIX_FAIL %s" % ex.errno)
            elif line == "BLOCKED_SYSCALL":
                # a blocked privileged syscall must fail with EPERM, not succeed
                rc = libc.unshare(CLONE_NEWNS)
                emit("UNSHARE rc=%d errno=%d" % (rc, ctypes.get_errno()))
            elif line == "NUMPY":
                try:
                    import numpy  # noqa: F401
                    import pandas  # noqa: F401
                    emit("NUMPY_OK")
                except ImportError:
                    emit("NUMPY_ABSENT")
                except Exception as ex:
                    emit("NUMPY_ERR %s" % type(ex).__name__)
            else:
                emit("UNKNOWN %s" % line)
        os._exit(0)

    # ---------------- supervisor (parent, = "Java") ----------------------
    os.close(c2p_w)
    os.close(p2c_r)
    _acc = b""

    def send(cmd):
        os.write(p2c_w, (cmd + "\n").encode())

    def recv():
        nonlocal _acc
        while b"\n" not in _acc:
            chunk = os.read(c2p_r, 4096)
            if not chunk:
                break
            _acc += chunk
        line, _, _acc = _acc.partition(b"\n")
        return line.decode()

    results = []

    def P(ok, msg):
        results.append(ok)
        print(("  [PASS] " if ok else "  [FAIL] ") + msg)

    print("  " + recv())  # READY x=1
    send("STATE")
    P(recv() == "STATE x=1", "interpreter holds in-memory state x=1")

    print("--- hardening: egress, socket policy, syscall blocklist ---")
    send("EGRESS")
    P(recv().startswith("EGRESS_BLOCKED"), "outbound AF_INET socket refused")
    send("UNIX_OK")
    P(recv() == "UNIX_OK", "AF_UNIX socket still works (data channel viable)")
    send("BLOCKED_SYSCALL")
    r = recv()
    P(r.startswith("UNSHARE rc=-1") and "errno=1" in r,
      "unshare() blocked by seccomp (EPERM) -- cannot escape the jail")

    print("--- isolation: backing store & other users are invisible ---")
    send("READ /projects/projectB/data.csv")
    P(recv().startswith("READ_FAIL"), "projectB not visible before injection")
    send("READ %s/otherUser_secret/data.csv" % backing)
    P(recv().startswith("READ_FAIL"), "cannot reach the backing store by path")
    # uid-independent: a host path that is NOT in the bind allowlist simply
    # does not exist inside the jail (host filesystem is hidden).
    send("READ /home/anyuser/.ssh/id_rsa")
    P(recv().startswith("READ_FAIL"), "host paths outside the allowlist are hidden")

    if args.mask_bins:
        print("--- opt-in: binaries masked to the allowlist ---")
        allow = set(opts["allow_bins"])
        for d in DEFAULT_MASK_BIN_DIRS:
            if not os.path.isdir(d):
                continue
            expected = sorted(n for n in allow if os.path.isfile(os.path.join(d, n)))
            send("LISTDIR " + d)
            P(recv() == "LISTDIR " + ",".join(expected),
              "%s lists only the allowed binaries %s" % (d, expected))
        send("WRITE /usr/bin/planted")
        P(recv().startswith("WRITE_FAIL"), "masked /usr/bin is read-only")
        if "ls" not in allow:
            send("RUN /usr/bin/ls /")
            P(recv() == "RUN_ERR FileNotFoundError", "a binary outside the allowlist cannot be run")
        if "sh" in allow and os.path.isfile("/bin/sh"):
            send("RUN /bin/sh -c true")
            P(recv() == "RUN rc=0", "an allowed binary (sh) still runs")

    if args.minimal_etc:
        print("--- opt-in: /etc narrowed to the allowlist ---")
        rels = [_etc_rel(e) for e in opts["etc_allow"]]
        expected = sorted({r.split("/")[0] for r in rels
                           if r and os.path.exists("/etc/" + r)})
        send("LISTDIR /etc")
        P(recv() == "LISTDIR " + ",".join(expected), "/etc lists only the allowed entries %s" % expected)
        if "os-release" not in expected and os.path.exists("/etc/os-release"):
            send("READ /etc/os-release")
            P(recv().startswith("READ_FAIL"), "an /etc file outside the allowlist is hidden")
        send("WRITE /etc/planted")
        P(recv().startswith("WRITE_FAIL"), "minimal /etc is read-only")

    if args.pid_ns:
        print("--- opt-in: worker has its own PID namespace ---")
        send("PIDS")
        P(recv() == "PIDS pid=2 others=1",
          "worker is pid 2 under an init (pid 1) and can signal nothing else")
        send("SIGNAL0 %d" % supervisor_pid)
        P(recv() == "SIGNAL0 rc=-1 errno=%d" % errno.ESRCH,
          "a process outside the jail (stands in for Tomcat) cannot be signalled")

    if args.ro_skeleton:
        print("--- opt-in: the jail's own folders are read-only ---")
        send("WRITE /fill.bin")
        P(recv().startswith("WRITE_FAIL"), "jail root is read-only")
        send("WRITE /projects/fill.bin")
        P(recv().startswith("WRITE_FAIL"), "inject-root skeleton is read-only")
        send("WRITE /tmp/scratch.txt")
        P(recv() == "WRITE_OK", "private /tmp is still writable")

    print("--- shared py/ folder: readable, never writable ---")
    if pyroot.startswith("/tmp/"):
        print("  [SKIP] no folder outside /tmp available for the py/ stand-in")
    else:
        send("READ %s/marker" % pyfolder)
        P(recv() == "READ_OK %s/marker=PY_DATA" % pyfolder, "py/ folder is readable")
        send("WRITE %s/planted" % pyfolder)
        P(recv().startswith("WRITE_FAIL"), "cannot add a file to py/")
        send("WRITE %s/marker" % pyfolder)
        P(recv().startswith("WRITE_FAIL"), "cannot overwrite a file in py/")

    if args.no_default_ro:
        print("--- opt-in: default system folders are not bound ---")
        if "/etc" not in extra and not args.minimal_etc:
            send("LISTDIR /etc")
            P(recv().startswith("LISTDIR_ERR"), "/etc is absent unless listed")
        for path in extra:
            if os.path.isdir(path):
                send("LISTDIR " + path)
                P(recv().startswith("LISTDIR "), "listed base path %s is present" % path)

    print("--- lazy load: inject an authorized project (live) ---")
    inject(jail, os.path.join(backing, "projectB"), "/projects/projectB", "rw")
    send("READ /projects/projectB/data.csv")
    P(recv() == "READ_OK /projects/projectB/data.csv=B_DATA",
      "interpreter reads projectB live after injection")
    if args.ro_skeleton:
        send("WRITE /projects/projectB/out.txt")
        P(recv() == "WRITE_OK",
          "a folder injected rw stays writable under the read-only skeleton")

    print("--- mid-session grant: inject a NEVER-staged project (live) ---")
    inject(jail, os.path.join(backing, "projectC"), "/projects/projectC", "rw")
    send("READ /projects/projectC/data.csv")
    P(recv() == "READ_OK /projects/projectC/data.csv=C_DATA",
      "interpreter reads newly-granted projectC without restart")

    print("--- read-only inject: readable, not writable ---")
    inject(jail, os.path.join(backing, "projectD"), "/projects/projectD", "ro")
    send("READ /projects/projectD/data.csv")
    P(recv() == "READ_OK /projects/projectD/data.csv=D_DATA", "read-only project is readable")
    send("WRITE /projects/projectD/planted")
    P(recv().startswith("WRITE_FAIL"), "read-only project cannot be written")

    send("READ /projects/otherUser_secret/data.csv")
    P(recv().startswith("READ_FAIL"), "un-injected project still invisible")
    send("LIST")
    print("  " + recv() + "  (only injected projects present)")

    print("--- scientific Python imports under seccomp ---")
    send("NUMPY")
    nr = recv()
    P(nr in ("NUMPY_OK", "NUMPY_ABSENT"),
      "numpy/pandas import without SIGSYS (%s)" % nr)

    print("--- state survived every injection ---")
    send("STATE")
    P(recv() == "STATE x=1", "x is STILL 1 -- interpreter never restarted")

    send("EXIT")
    recv()
    os.waitpid(pid, 0)
    shutil.rmtree(work, ignore_errors=True)
    shutil.rmtree(pyroot, ignore_errors=True)

    ok = all(results)
    print("=== %s (%d/%d checks passed) ===" %
          ("ALL PASS" if ok else "FAILURES PRESENT", sum(results), len(results)))
    sys.exit(0 if ok else 1)


# ===========================================================================
# REAL MODE -- build the jail, exec the gaas worker, serve inject/remove on the
# control socket.  (Plumbing is in place; exercised once Java sends commands
# over the UDS channel -- plan steps 6c/6d.)
# ===========================================================================
# How long a stopped supervisor waits for the jail before killing it.
STOP_GRACE_SECONDS = 5.0
_stop_deadline = [None]


def _stop_on_signal(child_pid):
    """In the supervisor (--pid-ns only): a stop signal (Java's Process.destroy
    is SIGTERM) stops the jail instead of only the supervisor. The jail's init
    is the supervisor's child, so the supervisor stays to reap it -- dying first
    would leave init a zombie of whatever adopts it."""
    def stop(signum, _frame):
        if _stop_deadline[0] is None:
            _stop_deadline[0] = time.monotonic() + STOP_GRACE_SECONDS
            try:
                os.kill(child_pid, signal.SIGTERM)
            except OSError:
                pass

    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(sig, stop)


def _jail_exited(child_pid):
    """Reap the jail's child if it has exited; past the stop grace, kill it
    (SIGKILL on a PID namespace's init takes the whole namespace with it)."""
    wpid, _ = os.waitpid(child_pid, os.WNOHANG)
    if wpid == child_pid:
        return True
    if _stop_deadline[0] is not None and time.monotonic() > _stop_deadline[0]:
        try:
            os.kill(child_pid, signal.SIGKILL)
        except OSError:
            pass
    return False


# signals Java (Process.destroy) and an operator may send; PID 1 ignores any
# signal it has no handler for, so init forwards them to the worker
_FORWARDED_SIGNALS = (signal.SIGTERM, signal.SIGINT, signal.SIGHUP,
                      signal.SIGQUIT, signal.SIGUSR1, signal.SIGUSR2)


def _start_init():
    """--pid-ns: make the calling process PID 1 of the jail's PID namespace.
    Forks the worker as its child and returns IN THE WORKER; the caller stays
    behind as init and never returns. Init forwards stop signals to the worker
    (the kernel drops any signal PID 1 has no handler for, so a worker that was
    PID 1 itself would ignore Java's SIGTERM), reaps orphans, and exits with the
    worker's status. When PID 1 exits the kernel kills everything left in the
    namespace."""
    worker = os.fork()
    if worker == 0:
        for sig in _FORWARDED_SIGNALS:
            signal.signal(sig, signal.SIG_DFL)
        return

    def forward(signum, _frame):
        try:
            os.kill(worker, signum)
        except OSError:
            pass

    for sig in _FORWARDED_SIGNALS:
        signal.signal(sig, forward)
    while True:
        try:
            pid, status = os.waitpid(-1, 0)
        except ChildProcessError:
            os._exit(0)
        if pid == worker:
            code = os.waitstatus_to_exitcode(status)
            # stop and reap whatever the worker left behind before leaving, so
            # nothing in the namespace outlives it as a zombie
            try:
                os.kill(-1, signal.SIGKILL)
            except OSError:
                pass
            while True:
                try:
                    os.waitpid(-1, 0)
                except ChildProcessError:
                    break
            os._exit(code if code >= 0 else 128 - code)


def _serve_control(jail, inject_roots, control_sock, child_pid, source_only_roots=()):
    """Supervisor loop: accept line commands from Java and (un)mount projects.
    Protocol (tab-separated, newline-terminated): one reply line per command.
        INJECT\t<rw|ro>\t<abs_path>             -> OK | ERR <msg>
        INJECT\t<rw|ro>\t<abs_path>\t<source>   -> OK | ERR <msg>
        REMOVE\t<abs_path>                      -> OK | ERR <msg>
        PING                                    -> PONG
    `abs_path` is the real project/asset path; it is bound to the same path
    inside the jail (mirroring today's symlink). With a `source`, that folder is
    bound at `abs_path` instead: the read-only copy of a project that a user who
    can only view it gets. After initialization, dynamic mounts are allowed only
    when the canonical source resolves under a configured runtime inject-root,
    normally the SEMOSS home, or under a source-only root, the user's chroot
    folder, and the destination stays under a runtime inject-root."""
    source_roots = _canonical_runtime_roots(list(inject_roots) + list(source_only_roots))
    destination_roots = _destination_runtime_roots(inject_roots)
    if os.path.exists(control_sock):
        os.unlink(control_sock)
    srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    srv.bind(control_sock)
    srv.listen(8)
    srv.settimeout(1.0)
    try:
        while True:
            # exit when the interpreter is gone
            if _jail_exited(child_pid):
                break
            try:
                conn, _ = srv.accept()
            except socket.timeout:
                continue
            with conn:
                data = b""
                while not data.endswith(b"\n"):
                    chunk = conn.recv(4096)
                    if not chunk:
                        break
                    data += chunk
                for raw in data.decode().splitlines():
                    reply = _handle_control(jail, source_roots, destination_roots, raw)
                    conn.sendall((reply + "\n").encode())
    finally:
        srv.close()
        try:
            os.unlink(control_sock)
        except OSError:
            pass


def _under_runtime_root(path, runtime_roots):
    """True iff `path` resolves to one of, or under, a runtime inject root.

    This is deliberately canonical: a path that starts with /opt/semosshome but
    escapes through a symlink or '..' is rejected based on its real target.
    """
    if not os.path.isabs(path):
        return False
    real = os.path.realpath(path)
    for d in runtime_roots:
        try:
            if os.path.commonpath([real, d]) == d:
                return True
        except ValueError:
            continue
    return False


def _under_mount_destination_root(path, destination_roots):
    """True iff the jail destination path stays under a runtime inject root."""
    if not os.path.isabs(path):
        return False
    target = os.path.normpath(path)
    for d in destination_roots:
        try:
            if os.path.commonpath([target, d]) == d:
                return True
        except ValueError:
            continue
    return False


def _canonical_runtime_roots(inject_roots):
    roots = []
    for root in inject_roots:
        if root:
            roots.append(os.path.realpath(root))
    return roots


def _destination_runtime_roots(inject_roots):
    roots = []
    for root in inject_roots:
        if root:
            roots.append(os.path.normpath(root))
    return roots


def _handle_control(jail, source_roots, destination_roots, raw):
    parts = raw.split("\t")
    cmd = parts[0].strip().upper() if parts else ""
    try:
        if cmd == "PING":
            return "PONG"
        if not source_roots or not destination_roots:
            return "ERR no runtime inject roots configured"
        if cmd == "INJECT" and len(parts) >= 3:
            mode = "ro" if parts[1].strip().lower() == "ro" else "rw"
            abs_path = parts[2].strip()
            source = parts[3].strip() if len(parts) >= 4 and parts[3].strip() else abs_path
            if not _under_runtime_root(source, source_roots):
                return "ERR path not under a runtime inject root: %s" % source
            if not _under_mount_destination_root(abs_path, destination_roots):
                return "ERR destination not under a runtime inject root: %s" % abs_path
            inject(jail, source, abs_path, mode)
            return "OK"
        if cmd == "REMOVE" and len(parts) >= 2:
            abs_path = parts[1].strip()
            if not _under_mount_destination_root(abs_path, destination_roots):
                return "ERR destination not under a runtime inject root: %s" % abs_path
            remove(jail, abs_path)
            return "OK"
        return "ERR bad command"
    except OSError as e:
        return "ERR %s" % e


def _real_mode(args):
    _set_strict_ro(args.require_ro)
    try:
        enter_userns()
    except OSError as e:
        sys.stderr.write("FATAL: cannot create user namespace (%s). "
                         "Sandbox unavailable.\n" % e)
        sys.exit(3)

    _chk(libc.unshare(CLONE_NEWNS), "supervisor unshare(CLONE_NEWNS)")
    _chk(_mount("none", "/", "", MS_REC | MS_PRIVATE), "make-rprivate /")

    # rw paths the worker needs that live OUTSIDE the backing store: the gaas
    # code (py_folder, ro), the per-insight scratch folder (rw), and the io dir
    # that carries the worker's data UDS so Java can reach it across namespaces.
    ro = [] if args.no_default_ro else list(DEFAULT_RO_PATHS)
    if args.py_folder:
        ro.append(os.path.abspath(args.py_folder))
    for extra in args.extra_ro:
        if extra:
            ro.append(os.path.abspath(extra))
    rw = []
    if args.insight_folder:
        rw.append(os.path.abspath(args.insight_folder))
    if args.io_dir:
        rw.append(os.path.abspath(args.io_dir))

    # absolute dirs under which projects/assets are injected live (marked shared
    # so mid-session grants propagate into the running interpreter -- normally
    # the SEMOSS home; see the module docstring)
    inject_roots = [p for p in args.inject_root if p]

    # if Java passes --jail-root it also owns cleanup; otherwise we make (and
    # later remove) a throwaway tmpdir ourselves.
    own_jail = not args.jail_root
    jail = args.jail_root or tempfile.mkdtemp(prefix="sbx-jail-")
    # the worker code must really be read-only whatever --require-ro says: every
    # python on the server runs it, so a writable copy here is an escape
    strict_ro = [os.path.abspath(args.py_folder)] if args.py_folder else []
    build_jail(jail, ro, rw, inject_roots, strict_ro_paths=strict_ro,
               **_hardening_opts(args))

    if args.no_default_ro:
        # without the default folders nothing else brings the interpreter in
        exe = args.exec_cmd or sys.executable
        if not os.path.lexists(jail + exe):
            sys.stderr.write("FATAL: %s is not visible in the jail. With --no-default-ro, "
                             "bind its install folder with --extra-ro.\n" % exe)
            sys.exit(3)

    # pass-through args for the gaas server; argparse.REMAINDER keeps the "--"
    # separator, so drop a leading one.
    gaas_args = list(args.gaas)
    if gaas_args and gaas_args[0] == "--":
        gaas_args = gaas_args[1:]

    _unshare_net = not args.no_net
    if args.pid_ns:
        # only children created from here on are in the new PID namespace; the
        # supervisor stays in the pod's, so Java can still signal and wait on it
        _chk(libc.unshare(CLONE_NEWPID), "supervisor unshare(CLONE_NEWPID)")
    child_pid = os.fork()
    if child_pid == 0:
        if args.pid_ns:
            # the kernel kills the rest of the namespace when its pid 1 dies, so
            # tie init's life to the supervisor's: if the supervisor is killed
            # outright (SIGKILL after a stop it ignored), nothing is left behind
            _chk(libc.prctl(PR_SET_PDEATHSIG, SIGKILL, 0, 0, 0), "prctl(PR_SET_PDEATHSIG)")
        enter_jail(jail, inject_roots, unshare_net=_unshare_net,
                   ro_skeleton=args.ro_skeleton)
        harden(unshare_net_already_done=_unshare_net)
        if args.pid_ns:
            _start_init()  # returns in the worker; this process stays as pid 1
        _exec_worker(args, gaas_args)
        os._exit(127)  # unreachable

    if args.pid_ns:
        _stop_on_signal(child_pid)
    try:
        if args.control_socket:
            _serve_control(jail, inject_roots, args.control_socket, child_pid,
                           [p for p in args.inject_source_root if p])
        elif args.pid_ns:
            while not _jail_exited(child_pid):
                time.sleep(0.2)
        else:
            os.waitpid(child_pid, 0)
    finally:
        # best-effort: on a graceful exit drop the jail mounts + skeleton we own.
        # (When Java kills us it owns --jail-root cleanup instead.)
        if own_jail:
            _umount2(jail, MNT_DETACH)
            shutil.rmtree(jail, ignore_errors=True)


def _exec_worker(args, gaas_args):
    """Exec the worker, in the jail and hardened."""
    # node agent code runs in worker_threads, which cannot chdir, so the node
    # worker starts in its insight folder (bound rw at the same absolute path
    # inside the jail) instead of the pivot root "/". With --ro-skeleton "/" is
    # also unwritable, so the python worker starts there too.
    if args.insight_folder and (args.exec_cmd or args.ro_skeleton):
        try:
            os.chdir(os.path.abspath(args.insight_folder))
        except OSError:
            pass
    if args.ro_skeleton:
        # the server's HOME is not passed in and the jail root is read-only, so
        # give libraries that cache under ~ (matplotlib, fontconfig, ...) the
        # jail's private /tmp
        home = os.environ.get("HOME")
        if not home or not os.path.isdir(home) or not os.access(home, os.W_OK):
            os.environ["HOME"] = "/tmp"
    if args.exec_cmd:
        # alternate worker runtime (e.g. the node agent worker); the exec
        # target must be visible inside the jail (DEFAULT_RO_PATHS or an
        # --extra-ro bind)
        exe = args.exec_cmd
        cmd = [exe]
        if args.exec_script:
            cmd.append(args.exec_script)
        cmd += gaas_args
        os.execv(exe, cmd)
    else:
        py = sys.executable
        cmd = [py, os.path.join(args.py_folder or "/usr/lib/semoss/py",
                                "gaas_tcp_socket_server.py")]
        cmd += gaas_args
        os.execv(py, cmd)


# ---------------------------------------------------------------------------
def parse_args():
    p = argparse.ArgumentParser(description="SEMOSS unprivileged Python sandbox")
    p.add_argument("--self-test", action="store_true",
                   help="build the jail, harden, and assert security properties")
    p.add_argument("--jail-root", default="",
                   help="where to build the minimal root (default: a tmpdir)")
    p.add_argument("--control-socket", default="",
                   help="UDS the supervisor listens on for INJECT/REMOVE")
    p.add_argument("--inject-root", action="append", default=[],
                   help="absolute dir under which projects/assets are injected; "
                        "marked a shared mount so mid-session grants propagate "
                        "into the running interpreter (repeatable; normally the "
                        "SEMOSS home)")
    p.add_argument("--inject-source-root", action="append", default=[],
                   help="absolute dir a runtime INJECT may also take its source "
                        "from, such as the user's chroot folder that holds the "
                        "read-only copy of a project; it is never mounted on its "
                        "own and is never a destination (repeatable)")
    p.add_argument("--py-folder", default="",
                   help="SEMOSS py/ folder (gaas server code), bound read-only")
    p.add_argument("--insight-folder", default="",
                   help="per-insight scratch folder, bound read-write")
    p.add_argument("--io-dir", default="",
                   help="dir carrying the worker data UDS (bound read-write)")
    p.add_argument("--no-net", action="store_true",
                   help="do NOT unshare the network (debugging only)")
    p.add_argument("--exec-cmd", default="",
                   help="worker executable to exec instead of the python "
                        "interpreter (e.g. the node binary); the jail build "
                        "and hardening are identical either way")
    p.add_argument("--exec-script", default="",
                   help="worker entry script passed as argv[1] to --exec-cmd")
    p.add_argument("--extra-ro", action="append", default=[],
                   help="additional host dir bound read-only into the jail "
                        "(repeatable; e.g. a NODE_HOME install root)")
    p.add_argument("--no-default-ro", action="store_true",
                   help="do not bind the default system folders (%s); bind only "
                        "the --extra-ro paths, the py folder and the insight "
                        "folder. The worker's Python install must be listed"
                        % ",".join(DEFAULT_RO_PATHS))
    p.add_argument("--pid-ns", action="store_true",
                   help="run the worker in its own PID namespace so it sees and can "
                        "signal only its own processes (default: it shares the "
                        "pod's, and can signal every process of the same uid). A "
                        "small init is pid 1 and the worker its child: init "
                        "forwards stop signals, reaps orphans, and the supervisor "
                        "stops the jail gracefully")
    p.add_argument("--ro-skeleton", action="store_true",
                   help="make the jail's own root and the empty inject-root folders "
                        "read-only for the worker, so it cannot fill the host disk "
                        "under them (/tmp, rw binds and injected folders keep "
                        "their access); the python worker then starts in the "
                        "insight folder and HOME falls back to /tmp")
    p.add_argument("--require-ro", action="store_true",
                   help="fail the launch (or the INJECT) when a bind that should "
                        "be read-only cannot be made so, instead of warning")
    p.add_argument("--mask-bins", action="store_true",
                   help="hide /usr/bin, /usr/sbin, /usr/local/{bin,sbin}, /bin and "
                        "/sbin behind empty read-only folders that hold only the "
                        "--allow-bin names (default: bind them whole)")
    p.add_argument("--allow-bin", action="append", default=[],
                   help="binary name kept visible by --mask-bins (repeatable; "
                        "replaces the default %s)" % ",".join(DEFAULT_ALLOW_BINS))
    p.add_argument("--minimal-etc", action="store_true",
                   help="bind only the --etc-allow entries of /etc instead of all "
                        "of it (default: bind /etc whole)")
    p.add_argument("--etc-allow", action="append", default=[],
                   help="entry of /etc kept by --minimal-etc, relative to /etc "
                        "(repeatable; replaces the default list: %s)"
                        % ",".join(DEFAULT_ETC_ALLOW))
    p.add_argument("gaas", nargs=argparse.REMAINDER,
                   help="args passed through to the worker "
                        "(gaas_tcp_socket_server.py by default)")
    return p.parse_args()


if __name__ == "__main__":
    args = parse_args()
    if args.self_test:
        _self_test(args)
    else:
        _real_mode(args)
