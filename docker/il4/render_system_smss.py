#!/usr/bin/env python3
"""Point SEMOSS's system databases at PostgreSQL, from CUSTOM_<NAME>_* environment variables.

The image ships every system database as an embedded H2 file on the container's own disk.
For each system database whose CUSTOM_<NAME>_CONNECTION_URL is set, rewrite its .smss file to
use PostgreSQL instead. If none are set, nothing changes (H2 stays) - unless
SEMOSS_REQUIRE_POSTGRES=true, in which case the container refuses to start: set that in any
deployment that must keep its data, so a forgotten or misspelled variable cannot quietly leave
the system databases on storage that disappears on restart. If a database is only partly
configured, exit non-zero in every case.
"""
import os
import sys

DB_DIR = os.environ.get("SEMOSS_SYSTEM_DB_DIR", "/opt/semosshome/db")
ENGINE_TYPE = "prerna.engine.impl.rdbms.RDBMSNativeEngine"

# (environment prefix, smss file shipped in the image)
SYSTEM_DATABASES = [
    ("SECURITY", "security.smss"),
    ("LM", "LocalMasterDatabase.smss"),
    ("SCHEDULER", "scheduler.smss"),
    ("THEMES", "themes.smss"),
    ("USER_TRACKING", "UserTrackingDatabase.smss"),
    ("MODEL_INFERENCE_LOGS", "ModelInferenceLogsDatabase.smss"),
    ("PROMPT", "PromptDatabase.smss"),
    ("AUDITLOGS", "AuditLogs.smss"),
]


def fail(message):
    print("render_system_smss: " + message, file=sys.stderr)
    sys.exit(1)


def clean(name, value):
    if "\n" in value or "\r" in value or "\\" in value:
        fail(name + " contains a newline or backslash, which a .smss file cannot hold")
    return value


def render(prefix, filename):
    path = os.path.join(DB_DIR, filename)
    if not os.path.isfile(path):
        fail("expected " + path + " to exist in the image")

    get = lambda suffix: os.environ.get("CUSTOM_%s_%s" % (prefix, suffix), "")
    url = get("CONNECTION_URL")
    if not url:
        return False

    missing = [s for s in ("USERNAME", "PASSWORD") if not get(s)]
    if missing:
        fail("CUSTOM_%s_CONNECTION_URL is set but %s missing" % (
            prefix, ", ".join("CUSTOM_%s_%s" % (prefix, m) for m in missing)))

    overrides = {
        "ENGINE_TYPE": ENGINE_TYPE,
        "RDBMS_TYPE": get("RDBMS_TYPE") or "POSTGRES",
        "DRIVER": get("DRIVER") or "org.postgresql.Driver",
        "SCHEMA": get("SCHEMA") or "public",
        "DATABASE": get("DATABASE"),
        "USERNAME": get("USERNAME"),
        "PASSWORD": get("PASSWORD"),
        "CONNECTION_URL": url,
    }
    for key, value in overrides.items():
        clean(key, value)

    seen = set()
    lines = []
    with open(path) as handle:
        for raw in handle.read().splitlines():
            key = raw.split(None, 1)[0] if raw.strip() and not raw.lstrip().startswith("#") else None
            if key in overrides:
                lines.append("%s\t%s" % (key, overrides[key]))
                seen.add(key)
            else:
                lines.append(raw)
    for key, value in overrides.items():
        if key not in seen:
            lines.append("%s\t%s" % (key, value))

    tmp = path + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as handle:
        handle.write("\n".join(lines) + "\n")
    os.replace(tmp, path)
    print("render_system_smss: %s -> PostgreSQL database '%s' as %s" % (
        filename, overrides["DATABASE"], overrides["USERNAME"]))
    return True


def main():
    rendered = [render(prefix, filename) for prefix, filename in SYSTEM_DATABASES]
    if not any(rendered):
        if os.environ.get("SEMOSS_REQUIRE_POSTGRES", "").lower() == "true":
            fail("SEMOSS_REQUIRE_POSTGRES=true but no CUSTOM_*_CONNECTION_URL is set - refusing to start on embedded H2")
        print("render_system_smss: no CUSTOM_*_CONNECTION_URL set - system databases stay embedded H2")
    elif not all(rendered):
        left = [f for (p, f), done in zip(SYSTEM_DATABASES, rendered) if not done]
        fail("only some system databases are configured for PostgreSQL; still on H2: " + ", ".join(left))


if __name__ == "__main__":
    main()
