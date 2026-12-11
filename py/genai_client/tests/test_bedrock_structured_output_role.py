"""A Bedrock request with structured output must build when the messages carry parts."""

from genai_client.message_builders.bedrock.bedrock_message_builder import (
    BedrockMessageBuilder,
)
from genai_client.message_builders.semoss_base.semoss_message_builder import (
    SEMOSSMessageBuilder,
)
from genai_client.message_builders.semoss_base.semoss_models import ModelSettings

SETTINGS = ModelSettings(model_name="fixture", max_tokens=1024)
SCHEMA = {"type": "object", "properties": {"tables": {"type": "array"}}}


def build(params):
    history = [
        {
            "type": "INPUT_TEXT",
            "io": "INPUT",
            "schemaVersion": 2,
            "parts": [{"type": "TEXT", "text": "Create a table for customers."}],
        }
    ]
    messages = SEMOSSMessageBuilder().build_messages(history, params, SETTINGS)
    assert messages[-1].parts
    return BedrockMessageBuilder().build_messages(messages)


def test_structured_output_with_parts_adds_the_schema_as_a_user_message():
    request = build({"schema": SCHEMA})

    assert request["has_schema"] == SCHEMA
    assert [m["role"] for m in request["messages"]] == ["user", "user"]
    assert '"tables"' in request["messages"][-1]["content"][0]["text"]


def test_parts_without_a_schema_still_build():
    request = build({})

    assert not request["has_schema"]
    assert [m["role"] for m in request["messages"]] == ["user"]
