#!/usr/bin/env python3
"""Apply opt-in login settings to SEMOSS's social.properties from environment variables.

Today there is one: SEMOSS_CAC_ACCESS_KEYS_ALLOWED. SEMOSS refuses to create access keys for a CAC
login unless `cac_access_keys_allowed` is true. Access keys are long-lived credentials that work
without the card, so the image leaves this OFF and a deployment must opt in explicitly. When the
variable is unset nothing is touched. Only "true" or "false" are accepted.
"""
import os
import re
import sys

PATH = os.environ.get("SEMOSS_SOCIAL_PROPERTIES", "/opt/semosshome/social.properties")
SETTINGS = [("SEMOSS_CAC_ACCESS_KEYS_ALLOWED", "cac_access_keys_allowed")]


def fail(message):
    print("render_social_properties: " + message, file=sys.stderr)
    sys.exit(1)


def apply(text, key, value):
    line = "%s\t%s" % (key, value)
    pattern = re.compile(r"^[ \t]*%s(?:[ \t=].*)?$" % re.escape(key), re.MULTILINE)
    if pattern.search(text):
        return pattern.sub(line, text, count=1)
    return text + ("" if text.endswith("\n") else "\n") + line + "\n"


def main():
    wanted = [(env, key, os.environ[env].strip().lower()) for env, key in SETTINGS if os.environ.get(env, "").strip()]
    if not wanted:
        print("render_social_properties: nothing requested - login settings unchanged")
        return
    for env, _, value in wanted:
        if value not in ("true", "false"):
            fail("%s must be 'true' or 'false', got %r" % (env, value))
    if not os.path.isfile(PATH):
        fail("expected %s to exist in the image" % PATH)
    with open(PATH) as handle:
        text = handle.read()
    for env, key, value in wanted:
        text = apply(text, key, value)
        print("render_social_properties: %s = %s" % (key, value))
    tmp = PATH + ".tmp"
    with open(tmp, "w") as handle:
        handle.write(text)
    os.replace(tmp, PATH)


if __name__ == "__main__":
    main()
