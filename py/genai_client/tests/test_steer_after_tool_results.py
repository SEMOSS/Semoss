"""Offline checks that a message a person sent while an agent's tools ran reaches
every provider in a legal place: after the batch's last tool result, as the
person's own text, once.

Set SEMOSS_STEER_FIXTURE to the JSON exported by RoomRuntimeContextTest
(-Dsemoss.steerFixture=<path>) to check the actual Java message serialization.
Without it an equivalent built-in history is used.
"""

import copy
import json
import os
from pathlib import Path

import pytest

from genai_client.message_builders.anthropic.anthropic_message_builder import (
    AnthropicMessageBuilder,
)
from genai_client.message_builders.ask_sage_builder.ask_sage_message_builder import (
    AskSageMessageBuilder,
)
from genai_client.message_builders.bedrock.bedrock_message_builder import (
    BedrockMessageBuilder,
)
from genai_client.message_builders.google_genai.google_genai_builder import (
    GoogleGenAIMessageBuilder,
)
from genai_client.message_builders.google_genai.google_interactions_builder import (
    GoogleInteractionsMessageBuilder,
)
from genai_client.message_builders.openai.openai_message_builder import (
    OpenAIMessageBuilder,
)
from genai_client.message_builders.semoss_base.semoss_message_builder import (
    SEMOSSMessageBuilder,
)
from genai_client.message_builders.semoss_base.semoss_models import ModelSettings

SYSTEM = "Stable agent instructions."
STEER = "[sent from the workbench]\nUse the 2026 numbers\n\n[sent from the workbench]\nAnd keep it short"
STATUS = "[SEMOSS runtime status]\n39 remaining\n[/SEMOSS runtime status]"
TOOLS = [
    {
        "name": "ReadFile",
        "description": "Read a file",
        "inputSchema": {
            "type": "object",
            "properties": {"path": {"type": "string"}},
            "required": ["path"],
        },
    }
]
PROVIDERS = [
    "chat-completion",
    "responses",
    "anthropic",
    "bedrock",
    "google",
    "google-interactions",
    "ask-sage",
]


def message(kind, io, parts, **more):
    return {"schemaVersion": 2, "type": kind, "io": io, "parts": parts, **more}


def calls(*ids):
    return message(
        "RESPONSE_TOOL",
        "OUTPUT",
        [
            {
                "type": "TOOL_CALL",
                "toolCall": {
                    "id": id,
                    "name": "ReadFile",
                    "arguments": {"path": id + ".txt"},
                },
            }
            for id in ids
        ],
    )


def results(*ids, text=None, **more):
    parts = [{"type": "SYSTEM", "prompt": SYSTEM}] + [
        {
            "type": "TOOL_RESULT",
            "toolResult": {
                "toolCallId": id,
                "toolName": "ReadFile",
                "output": "output-" + id,
                "toolStatus": "success",
            },
        }
        for id in ids
    ]
    if text:
        parts.append(text)
    return message("INPUT_TOOL_EXEC", "INPUT", parts, **more)


def steered_requests():
    """The request that carries the steer, and the one after the next tool batch."""
    filename = os.environ.get("SEMOSS_STEER_FIXTURE")
    if filename:
        return json.loads(Path(filename).read_text())["requests"]
    first = [
        message(
            "INPUT_TEXT",
            "INPUT",
            [
                {"type": "SYSTEM", "prompt": SYSTEM},
                {"type": "TEXT", "text": "Create slides."},
            ],
        ),
        calls("a", "b"),
        results(
            "a",
            "b",
            text={
                "type": "TEXT",
                "text": STEER,
                "uiText": "Use the 2026 numbers\n\nAnd keep it short",
            },
            # What the room keeps to show the messages; no provider is sent it
            ornaments={
                "agentSteers": [
                    {"runId": "run-0", "text": "Use the 2026 numbers"},
                    {"runId": "run-1", "text": "And keep it short"},
                ]
            },
        ),
    ]
    second = copy.deepcopy(first) + [
        message("RESPONSE_TEXT", "OUTPUT", [{"type": "TEXT", "text": "Next step"}]),
        calls("c"),
        results("c", text={"type": "TEXT", "text": STATUS}),
    ]
    return [first, second]


def plain(value):
    if hasattr(value, "model_dump"):
        return value.model_dump(mode="json", exclude_none=True)
    if isinstance(value, (list, tuple)):
        return [plain(item) for item in value]
    if isinstance(value, dict):
        return {key: plain(item) for key, item in value.items()}
    return value


def provider_messages(provider, history):
    """The conversation a provider is sent, as plain JSON."""
    settings = ModelSettings(model_name="fixture", max_tokens=2000)
    messages = SEMOSSMessageBuilder().build_messages(
        copy.deepcopy(history), {"tools": copy.deepcopy(TOOLS)}, settings
    )
    if provider == "chat-completion":
        return plain(OpenAIMessageBuilder(settings, provider).build_request(messages)["messages"])
    if provider == "responses":
        return plain(OpenAIMessageBuilder(settings, provider).build_request(messages)["input"])
    if provider == "anthropic":
        built = AnthropicMessageBuilder().build_messages(messages, settings, "claude-sonnet-4-5")
        return plain(built.request_config)["messages"]
    if provider == "bedrock":
        return plain(BedrockMessageBuilder().build_messages(messages)["messages"])
    if provider == "google":
        return plain(GoogleGenAIMessageBuilder().build_messages(messages, settings)["messages"])
    if provider == "google-interactions":
        return plain(GoogleInteractionsMessageBuilder().build_messages(messages, settings)["input"])
    request, _ = AskSageMessageBuilder(settings).build_request(messages)
    return plain(request)["message"]


# What follows the assistant's two tool calls on each provider's wire: the kind
# of each item, with "steer" for the one that holds the person's words.
EXPECTED_AFTER_CALLS = {
    "chat-completion": ["tool", "tool", "steer"],
    "responses": ["function_call_output", "function_call_output", "steer"],
    "anthropic": ["tool_result", "tool_result", "steer"],
    "bedrock": ["toolResult", "toolResult", "steer"],
    "google": ["function_response", "function_response", "steer"],
    "google-interactions": ["function_result", "function_result", "steer"],
    # Ask Sage takes text only: the tool results are not part of its conversation
    "ask-sage": ["steer"],
}


def after_calls(provider, sent):
    """The kinds of what the provider reads after the tool calls, in order."""

    def kind(item):
        dumped = json.dumps(item)
        if "Use the 2026 numbers" in dumped:
            # The person's words stand alone: no tool result shares their item
            assert "output-" not in dumped, item
            return "steer"
        for key in ("type", "role"):
            if item.get(key):
                return item[key]
        return next(iter(item))

    if provider == "chat-completion":
        return [kind(m) for m in sent[3:]]
    if provider == "responses":
        return [kind(m) for m in sent[3:]]
    if provider in ("anthropic", "bedrock"):
        assert [m["role"] for m in sent] == ["user", "assistant", "user"]
        return [kind(block) for block in sent[-1]["content"]]
    if provider == "google":
        assert [m["role"] for m in sent] == ["user", "model", "user", "user"]
        return [kind(part) for m in sent[2:] for part in m["parts"]]
    if provider == "google-interactions":
        return [kind(step) for step in sent[3:]]
    assert [m["user"] for m in sent] == ["me", "sage", "me"]
    return [kind(sent[-1])]


@pytest.mark.parametrize("provider", PROVIDERS)
def test_a_steer_follows_the_tool_results_as_the_persons_own_text(provider):
    steered, _ = steered_requests()
    sent = provider_messages(provider, steered)

    assert after_calls(provider, sent) == EXPECTED_AFTER_CALLS[provider]
    serialized = json.dumps(sent)
    # Read once: what the room keeps to show the message is not sent as well
    assert serialized.count("Use the 2026 numbers") == 1
    assert serialized.count("And keep it short") == 1
    assert "agentSteers" not in serialized
    assert "run-0" not in serialized
    # The words are the model's, with the context their sender's screen added
    assert json.dumps(STEER)[1:-1] in serialized


@pytest.mark.parametrize("provider", PROVIDERS)
def test_the_next_request_sends_the_steer_as_it_was(provider):
    steered, later = steered_requests()
    first = provider_messages(provider, steered)
    second = provider_messages(provider, later)

    # Nothing sent before changes, so the provider's cache of the prefix holds
    assert second[: len(first)] == first
    assert len(second) > len(first)
    assert json.dumps(second).count("Use the 2026 numbers") == 1
    assert "39 remaining" in json.dumps(second[len(first):])
