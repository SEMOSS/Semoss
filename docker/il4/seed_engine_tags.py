"""Validate SEMOSS_ENGINE_TAGS and write the rows EngineTagSeed.java applies.

SEMOSS offers a model in a chat only when the model carries a metadata tag: the
playground lists models tagged ``text-generation``, and the vector and database
pickers list models tagged ``embeddings``. Nothing creates those tags. A model
registered from its .smss file (for example the Bedrock models a deployment defines)
starts with no tags, so on a fresh deployment the chat has no model to select and
creating a room fails with "Cannot read properties of null (reading 'engine_id')".

SEMOSS_ENGINE_TAGS names the tags a deployment wants. It is a JSON list:

  [{"type": "MODEL", "name": "Claude Sonnet 5-5", "tags": ["text-generation"]},
   {"type": "MODEL", "name": "Titan Embed Text V2", "tags": ["embeddings"]}]

``type`` is the engine type (default MODEL) and ``name`` the engine's name exactly as
the catalog shows it.

``prepare FILE`` validates the variable and writes one ``TYPE<TAB>NAME<TAB>TAG`` line
per tag to FILE. It prints what it will apply and exits 1 on a bad value, which stops
the container the same way a bad session-store setting does.

EngineTagSeed then waits, in the background and without delaying SEMOSS, for each
engine to appear in the catalog and gives it the tags -- but only an engine that has
no tag at all. A tag an administrator changed or removed is not put back on a later
start.
"""
import json
import os
import re
import sys

NAME_PATTERN = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_. -]{0,119}")
TAG_PATTERN = re.compile(r"[a-z0-9][a-z0-9_.-]{0,59}")
TYPES = ("MODEL", "DATABASE", "VECTOR", "STORAGE", "FUNCTION")
MAX_ENTRIES = 200


class ConfigurationError(Exception):
    pass


def rows(raw):
    """Return the validated (type, name, tag) rows, or an empty list when nothing is configured."""
    if raw is None or not raw.strip():
        return []
    try:
        data = json.loads(raw)
    except ValueError:
        raise ConfigurationError("SEMOSS_ENGINE_TAGS must be a JSON list")
    if not isinstance(data, list) or len(data) > MAX_ENTRIES:
        raise ConfigurationError("SEMOSS_ENGINE_TAGS must be a JSON list of at most %d entries" % MAX_ENTRIES)
    result = []
    for entry in data:
        if not isinstance(entry, dict):
            raise ConfigurationError("each SEMOSS_ENGINE_TAGS entry must be an object")
        kind = str(entry.get("type", "MODEL")).upper()
        name = entry.get("name")
        tags = entry.get("tags")
        if kind not in TYPES:
            raise ConfigurationError("type must be one of %s, not %r" % (", ".join(TYPES), kind))
        if not isinstance(name, str) or not NAME_PATTERN.fullmatch(name):
            raise ConfigurationError("name %r is not a valid engine name" % (name,))
        if not isinstance(tags, list) or not tags or not all(isinstance(t, str) and TAG_PATTERN.fullmatch(t) for t in tags):
            raise ConfigurationError("tags for %r must be a non-empty list of lowercase tags" % name)
        if len(set(tags)) != len(tags):
            raise ConfigurationError("tags for %r repeat a tag" % name)
        for tag in tags:
            result.append((kind, name, tag))
    return result


def main(argv, env=None):
    env = os.environ if env is None else env
    if len(argv) != 3 or argv[1] != "prepare":
        print("usage: seed_engine_tags.py prepare FILE", file=sys.stderr)
        return 2
    try:
        found = rows(env.get("SEMOSS_ENGINE_TAGS"))
    except ConfigurationError as error:
        print("engine tags: %s" % error, file=sys.stderr)
        return 1
    descriptor = os.open(argv[2], os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
        for kind, name, tag in found:
            handle.write("%s\t%s\t%s\n" % (kind, name, tag))
    names = sorted({name for _, name, _ in found})
    print("engine tags: %d tag(s) for %d engine(s) will be applied once they register" % (len(found), len(names)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
