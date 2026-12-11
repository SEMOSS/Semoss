#!/usr/bin/env python3
"""Write SEMOSS model-engine .smss files for Amazon Bedrock from the BEDROCK_MODELS environment variable.

Models created in the SEMOSS UI keep their definition file on the container's disk but their
catalog record in the database, so after a task replacement the record points at a file that no
longer exists. Defining the models here instead rewrites the same files, with the same engine ids,
on every start; the database record is created once and then simply re-attaches.

BEDROCK_MODELS is a JSON list such as
  [{"name": "Claude Sonnet 5-5", "model": "us-gov.anthropic.claude-sonnet-5-5", "kind": "llm"},
   {"name": "Titan Embed Text V2", "model": "amazon.titan-embed-text-v2:0", "kind": "embedding"}]
Optional per-entry "temperature": false marks a model that rejects the temperature setting (the
Claude 5.5 models answer "`temperature` is deprecated for this model"); SEMOSS then drops any
temperature a caller supplies instead of letting Bedrock refuse the whole request.
Optional "reasoning": false turns SEMOSS's "thinking" off for a model. SEMOSS's Bedrock client can only send the
older token-budget form of thinking, which the Claude 5.5 models reject ("thinking.type.enabled is not
supported ... use thinking.type.adaptive"); with thinking off, chat works. Turn it back on in the model's
settings once the client speaks adaptive thinking.
Credentials are never written: the client falls back to boto3's default chain (the task role).
"""
import json
import os
import re
import sys
import uuid

MODEL_DIR = os.environ.get("SEMOSS_MODEL_DIR", "/opt/semosshome/model")
REGION = (os.environ.get("BEDROCK_REGION") or os.environ.get("AWS_REGION")
          or os.environ.get("AWS_DEFAULT_REGION") or "")
NAMESPACE = uuid.UUID("6f1c2d0e-5b7a-4c3e-9a11-0b5e4d7f2a90")

NAME_RE = re.compile(r"^[A-Za-z0-9_\- ]{1,60}$")
MODEL_RE = re.compile(r"^[A-Za-z0-9._:\-]{1,200}$")

INIT = {
    "llm": "import genai_client;${VAR_NAME} = genai_client.BedrockClient(modelId = '${MODEL}', region='${AWS_REGION}')",
    "embedding": "import genai_client;${VAR_NAME} = genai_client.BedrockEmbedder(modelId = '${MODEL}', region='${AWS_REGION}')",
}


def fail(message):
    print("render_bedrock_models: " + message, file=sys.stderr)
    sys.exit(1)


def render(entry):
    if not isinstance(entry, dict):
        fail("each BEDROCK_MODELS entry must be an object")
    name = str(entry.get("name", ""))
    model = str(entry.get("model", ""))
    kind = str(entry.get("kind", "llm"))
    if not NAME_RE.match(name):
        fail("invalid name %r (letters, digits, space, - and _ only)" % name)
    if not MODEL_RE.match(model):
        fail("invalid model id %r" % model)
    if kind not in INIT:
        fail("kind for %r must be one of %s" % (name, sorted(INIT)))
    temperature = entry.get("temperature")
    if temperature is not None and not isinstance(temperature, bool):
        fail("temperature for %r must be true or false" % name)
    reasoning = entry.get("reasoning")
    if reasoning is not None and not isinstance(reasoning, bool):
        fail("reasoning for %r must be true or false" % name)

    engine_id = str(uuid.uuid5(NAMESPACE, name))
    var_name = "bedrock_" + engine_id.split("-")[0]
    lines = [
        "#Base Properties",
        "ENGINE\t" + engine_id,
        "ENGINE_ALIAS\t" + name,
        "ENGINE_DISPLAY_NAME\t" + name,
        "ENGINE_TYPE\tprerna.engine.impl.model.BedrockEngine",
        "",
        "MODEL_TYPE\tBEDROCK",
        "MODEL_BRAND\tBEDROCK",
        "MODEL\t" + model,
        "VAR_NAME\t" + var_name,
        "AWS_REGION\t" + REGION,
        "KEEP_INPUT_OUTPUT\ttrue",
        "KEEP_CONVERSATION_HISTORY\ttrue",
        "INIT_MODEL_ENGINE\t" + INIT[kind],
        "PIPELINE\tpipeline.json",
        "MCP_ENABLED\tfalse",
    ]
    if temperature is not None:
        lines.append("TEMPERATURE\t" + ("true" if temperature else "false"))
    if reasoning is not None:
        lines.append("REASONING\t" + ("true" if reasoning else "false"))
    path = os.path.join(MODEL_DIR, "%s__%s.smss" % (name, engine_id))
    tmp = path + ".tmp"
    with open(tmp, "w") as handle:
        handle.write("\n".join(lines) + "\n")
    os.replace(tmp, path)
    print("render_bedrock_models: %s (%s) -> %s" % (name, kind, model))


def main():
    raw = os.environ.get("BEDROCK_MODELS", "").strip()
    if not raw:
        print("render_bedrock_models: BEDROCK_MODELS not set - no Bedrock models defined")
        return
    try:
        entries = json.loads(raw)
    except ValueError as exc:
        fail("BEDROCK_MODELS is not valid JSON: %s" % exc)
    if not isinstance(entries, list) or not entries:
        fail("BEDROCK_MODELS must be a non-empty JSON list")
    if not REGION:
        fail("set BEDROCK_REGION (or AWS_REGION) so the models know where to call")
    if not os.path.isdir(MODEL_DIR):
        fail("model directory %s does not exist" % MODEL_DIR)
    names = [str(e.get("name", "")) if isinstance(e, dict) else "" for e in entries]
    if len(set(names)) != len(names):
        fail("model names must be unique")
    for entry in entries:
        render(entry)


if __name__ == "__main__":
    main()
