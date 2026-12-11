"""Put the image's platform projects into shared object storage before SEMOSS starts.

With SEMOSS_STORAGE_PROVIDER=AWS (or S3) the object store, not the container's disk,
is the source of truth for every project. When a platform app is opened, SEMOSS pulls
its portal from the bucket into the container with a *sync*, and a sync deletes local
files the bucket does not have. Against an empty bucket that removes the app's
portal from the container, publishing fails, and the app answers 404 -- for every
platform app, on every fresh deployment.

This script closes that gap. It uploads each project under /opt/semosshome/project
whose name starts with ``platform__`` (and its ``.smss`` file) to the keys SEMOSS
reads:

  <prefix>/<project id>/<path inside the project>       the project folder
  <prefix>/<project id>-smss/<name>.smss                the project definition

The project id is the part of the folder name after ``platform__``. ``<prefix>`` is
``semoss-project`` (SEMOSS_PROJECT_PREFIX overrides it).

It runs on every start and costs one small read when nothing changed: the image's
platform files are hashed and the hash is kept in the bucket at
``semoss-seed/platform-projects.sha256``. If it matches, nothing is uploaded. If it
differs (a new image, or an empty bucket) the bucket is listed once, files it already
holds with the same size and MD5 are skipped, and the rest are uploaded 16 at a time.
The hash is written last, so a start that dies half way simply repeats. Several
containers starting together upload the same bytes, which is harmless.

Platform projects belong to the image, so a new image replaces them. Files an
administrator added inside a platform project are not deleted, and projects that are
not ``platform__*`` are never touched.

  SEMOSS_STORAGE_PROVIDER         AWS or S3 turns this on; anything else does nothing
  SEMOSS_SEED_PLATFORM_PROJECTS   false to turn it off when the provider is AWS/S3
  S3_BUCKET                       the bucket SEMOSS uses (required)
  S3_REGION                       its region (falls back to AWS_REGION)
  SEMOSS_PROJECT_PREFIX           key prefix for projects (default semoss-project)
  SEMOSS_HOME                     the SEMOSS home (default /opt/semosshome)

Credentials come from the usual AWS chain (the task or pod role); AWS_USE_FIPS_ENDPOINT
is honoured. A failure stops the container: starting without the seed would leave
every platform app broken and let the first open delete its portal.
"""
import hashlib
import os
import re
import sys
from concurrent.futures import ThreadPoolExecutor

PROVIDERS = ("AWS", "S3")
PLATFORM_PREFIX = "platform__"
MARKER_KEY = "semoss-seed/platform-projects.sha256"
UPLOAD_THREADS = 16
DEFAULT_PREFIX = "semoss-project"
BUCKET_PATTERN = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")
REGION_PATTERN = re.compile(r"[a-z]{2}(-[a-z]+)+-[0-9]")
PREFIX_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._/-]{0,200}")
PROJECT_ID_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,200}")


class ConfigurationError(Exception):
    pass


def settings(env):
    """Return the validated settings, or None when this deployment does not use object storage."""
    provider = (env.get("SEMOSS_STORAGE_PROVIDER") or "").strip().upper()
    if provider not in PROVIDERS:
        return None
    if (env.get("SEMOSS_SEED_PLATFORM_PROJECTS") or "true").strip().lower() == "false":
        return None
    bucket = (env.get("S3_BUCKET") or "").strip()
    if not BUCKET_PATTERN.fullmatch(bucket):
        raise ConfigurationError("S3_BUCKET must be set to the bucket name SEMOSS uses for storage")
    region = (env.get("S3_REGION") or env.get("AWS_REGION") or env.get("AWS_DEFAULT_REGION") or "").strip()
    if not REGION_PATTERN.fullmatch(region):
        raise ConfigurationError("S3_REGION (or AWS_REGION) must name the bucket's region")
    prefix = (env.get("SEMOSS_PROJECT_PREFIX") or DEFAULT_PREFIX).strip("/")
    if not PREFIX_PATTERN.fullmatch(prefix) or ".." in prefix.split("/"):
        raise ConfigurationError("SEMOSS_PROJECT_PREFIX is not a usable key prefix")
    home = (env.get("SEMOSS_HOME") or "/opt/semosshome").rstrip("/") or "/"
    return {"bucket": bucket, "region": region, "prefix": prefix, "project_dir": home + "/project"}


def entries(project_dir, prefix):
    """The (key, path) pairs to upload, sorted by key. Symbolic links and special files are skipped."""
    found = []
    for name in sorted(os.listdir(project_dir)):
        if not name.startswith(PLATFORM_PREFIX):
            continue
        path = os.path.join(project_dir, name)
        if os.path.islink(path):
            continue
        if os.path.isdir(path):
            project_id = name[len(PLATFORM_PREFIX):]
            if not PROJECT_ID_PATTERN.fullmatch(project_id):
                raise ConfigurationError("platform project folder %r has an unusable id" % name)
            for directory, subdirectories, files in os.walk(path, followlinks=False):
                subdirectories.sort()
                for file_name in sorted(files):
                    file_path = os.path.join(directory, file_name)
                    if os.path.islink(file_path) or not os.path.isfile(file_path):
                        continue
                    relative = os.path.relpath(file_path, path).replace(os.sep, "/")
                    found.append(("%s/%s/%s" % (prefix, project_id, relative), file_path))
        elif name.endswith(".smss") and os.path.isfile(path):
            project_id = name[len(PLATFORM_PREFIX):-len(".smss")]
            if not PROJECT_ID_PATTERN.fullmatch(project_id):
                raise ConfigurationError("platform project file %r has an unusable id" % name)
            found.append(("%s/%s-smss/%s" % (prefix, project_id, name), path))
    return sorted(found)


def digest(files):
    """One hash for the key names and contents, so any change to the payload changes it."""
    outer = hashlib.sha256()
    for key, path in files:
        inner = hashlib.sha256()
        with open(path, "rb") as handle:
            for block in iter(lambda: handle.read(1024 * 1024), b""):
                inner.update(block)
        outer.update(key.encode("utf-8") + b"\0" + inner.hexdigest().encode("ascii") + b"\n")
    return outer.hexdigest()


def stored_digest(client, bucket):
    try:
        body = client.get_object(Bucket=bucket, Key=MARKER_KEY)["Body"].read()
    except client.exceptions.NoSuchKey:
        return None
    return body.decode("ascii", "replace").strip()


def stored_objects(client, bucket, prefix):
    """{key: (size, etag)} for everything under prefix/."""
    found = {}
    token = None
    while True:
        arguments = {"Bucket": bucket, "Prefix": prefix + "/"}
        if token:
            arguments["ContinuationToken"] = token
        page = client.list_objects_v2(**arguments)
        for item in page.get("Contents", []):
            found[item["Key"]] = (item["Size"], item.get("ETag", "").strip('"'))
        if not page.get("IsTruncated"):
            return found
        token = page["NextContinuationToken"]


def unchanged(path, stored):
    """True when the bucket already holds these bytes. A plain upload's ETag is the MD5 of the content."""
    if stored is None or stored[0] != os.path.getsize(path):
        return False
    md5 = hashlib.md5()  # an object-integrity comparison, not a security use
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            md5.update(block)
    return md5.hexdigest() == stored[1]


def seed(client, bucket, files, current, prefix=DEFAULT_PREFIX):
    """Upload what is missing or different, then the marker. Returns the number of files uploaded."""
    if stored_digest(client, bucket) == current:
        return 0
    existing = stored_objects(client, bucket, prefix)
    missing = [(key, path) for key, path in files if not unchanged(path, existing.get(key))]

    def upload(item):
        key, path = item
        with open(path, "rb") as handle:
            client.put_object(Bucket=bucket, Key=key, Body=handle)

    with ThreadPoolExecutor(max_workers=UPLOAD_THREADS) as pool:
        for _ in pool.map(upload, missing):  # re-raises the first failure
            pass
    client.put_object(Bucket=bucket, Key=MARKER_KEY, Body=(current + "\n").encode("ascii"))
    return len(missing)


def make_client(config):
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3", region_name=config["region"],
        config=Config(retries={"max_attempts": 5, "mode": "standard"}, connect_timeout=10, read_timeout=60))


def main(env=None, client_factory=make_client):
    env = os.environ if env is None else env
    try:
        config = settings(env)
        if config is None:
            print("platform project seed: storage provider is not AWS/S3 (or seeding is off); nothing to do")
            return 0
        files = entries(config["project_dir"], config["prefix"])
        if not files:
            raise ConfigurationError("no platform__* projects under " + config["project_dir"])
        uploaded = seed(client_factory(config), config["bucket"], files, digest(files), config["prefix"])
    except ConfigurationError as error:
        print("platform project seed failed: %s" % error, file=sys.stderr)
        return 1
    except Exception as error:  # an AWS or file error; the message names the operation, never a credential
        print("platform project seed failed: %s: %s" % (type(error).__name__, error), file=sys.stderr)
        return 1
    print("PASS: platform projects in s3://%s/%s/ (%d file(s) uploaded, %d checked)"
          % (config["bucket"], config["prefix"], uploaded, len(files)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
