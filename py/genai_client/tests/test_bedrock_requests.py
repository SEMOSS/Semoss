"""The Converse request BedrockClient sends: how each model family is asked to
reason, and how the output maximum fits a context window the prompt shares."""

import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from genai_client.message_builders.semoss_base.semoss_models import ModelSettings
from genai_client.text_generation.bedrock_clients.bedrock_client import BedrockClient
from genai_client.usage_ceiling import PromptCount

CLAUDE = "us.anthropic.claude-sonnet-4-5-20250929-v1:0"
GROK = "us.xai.grok-4.7"
NEW_CLAUDE = "global.anthropic.claude-opus-5-5"
NOVA = "us.amazon.nova-2-lite-v1:0"
WINDOW = 500_000

MESSAGE = json.dumps([{"type": "INPUT_TEXT", "io": "INPUT", "inputPrompt": "hi"}])


def bedrock_client(model_id, prompt_tokens=1_000, estimated=False, **settings):
    client = BedrockClient.__new__(BedrockClient)
    client.model_name = model_id
    client.model_id = model_id
    client.model_settings = ModelSettings(model_name=model_id, **settings)
    client.guardrail_config = None
    client._document_input_processor = SimpleNamespace(
        prepare=lambda messages, *args, **kwargs: messages
    )
    client._count_prompt_tokens = Mock(
        return_value=PromptCount(tokens=prompt_tokens, estimated=estimated)
    )
    client.client = SimpleNamespace(
        converse=Mock(
            return_value={
                "output": {"message": {"content": [{"text": "hello"}]}},
                "stopReason": "end_turn",
                "usage": {"inputTokens": 4, "outputTokens": 2},
            }
        )
    )
    return client


def sent(client, **params):
    """The keyword arguments Converse is called with for one ask."""
    client.ask(message_json=MESSAGE, stream=False, **params)
    client.client.converse.assert_called_once()
    return client.client.converse.call_args.kwargs


# ---------------------------------------------------------------------------
# Reasoning
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "model_id",
    [
        "xai.grok-4.7",
        GROK,
        "global.xai.grok-4.7",
        "arn:aws:bedrock:us-east-1:111122223333:inference-profile/us.xai.grok-4.7",
    ],
)
def test_grok_is_asked_to_reason_by_effort(model_id):
    request = sent(bedrock_client(model_id), thinking=True, effort="high")
    assert request["additionalModelRequestFields"] == {"reasoning_effort": "high"}


@pytest.mark.parametrize(
    "asked,level",
    [
        ("none", "low"),
        ("minimal", "low"),
        ("low", "low"),
        ("medium", "medium"),
        ("high", "high"),
        ("xhigh", "xhigh"),
        ("max", "xhigh"),
    ],
)
def test_every_effort_becomes_a_level_grok_takes(asked, level):
    request = sent(bedrock_client(GROK), thinking=True, effort=asked)
    assert request["additionalModelRequestFields"] == {"reasoning_effort": level}


def effort(level):
    return {"reasoning_effort": level}


def gpt(level):
    return {"reasoning": {"effort": level}}


def nova(level):
    return {"reasoningConfig": {"type": "enabled", "maxReasoningEffort": level}}


def adaptive(level):
    return {"thinking": {"type": "adaptive"}, "output_config": {"effort": level}}


def budget(tokens):
    return {"reasoning_config": {"type": "enabled", "budget_tokens": tokens}}


# What each model is sent for an effort of none, medium and max
@pytest.mark.parametrize(
    "model_id,lowest,medium,highest",
    [
        ("openai.gpt-oss-120b-1:0", effort("low"), effort("medium"), effort("high")),
        (
            "openai.gpt-oss-safeguard-20b",
            effort("low"),
            effort("medium"),
            effort("high"),
        ),
        ("us.openai.gpt-5.5", gpt("none"), gpt("medium"), gpt("xhigh")),
        ("openai.gpt-5.6-sol", gpt("none"), gpt("medium"), gpt("max")),
        ("global.openai.gpt-6-luna", gpt("none"), gpt("medium"), gpt("max")),
        ("openai.gpt-6-astra", gpt("low"), gpt("medium"), gpt("max")),
        ("us.openai.gpt-6.1-sol", gpt("low"), gpt("medium"), gpt("max")),
        ("xai.grok-4.3", effort("none"), effort("medium"), effort("high")),
        (GROK, effort("low"), effort("medium"), effort("xhigh")),
        (
            "nvidia.nemotron-super-3-120b",
            effort("none"),
            effort("medium"),
            effort("high"),
        ),
        ("global.moonshotai.kimi-k3", effort("none"), effort("medium"), effort("max")),
        ("us.zai.glm-5.3", effort("low"), effort("medium"), effort("max")),
        # takes low, high and max
        ("us.zai.glm-5.4", effort("low"), effort("low"), effort("max")),
        (NOVA, nova("low"), nova("medium"), nova("high")),
        (CLAUDE, budget(1_024), budget(8_192), budget(63_999)),
        (
            "us.anthropic.claude-opus-4-6-v1",
            adaptive("low"),
            adaptive("medium"),
            adaptive("max"),
        ),
        (NEW_CLAUDE, adaptive("low"), adaptive("medium"), adaptive("max")),
    ],
)
def test_each_model_is_asked_by_its_own_setting(model_id, lowest, medium, highest):
    for asked, expected in (("none", lowest), ("medium", medium), ("max", highest)):
        request = sent(bedrock_client(model_id), thinking=True, effort=asked)
        assert request["additionalModelRequestFields"] == expected


def test_minimal_effort_still_reasons_on_a_model_that_takes_none():
    request = sent(bedrock_client("openai.gpt-6-sol"), thinking=True, effort="minimal")
    assert request["additionalModelRequestFields"] == gpt("low")


@pytest.mark.parametrize(
    "model_id",
    [
        "moonshot.kimi-k2-thinking",
        "mistral.magistral-small-2509",
        "qwen.qwen3-32b-v1:0",
        "writer.palmyra-x5-v1:0",
        "zai.glm-5",
        "nvidia.nemotron-nano-9b-v2",
        "us.deepseek.r1-v1:0",
    ],
)
def test_a_model_without_a_reasoning_setting_is_sent_none(model_id):
    request = sent(
        bedrock_client(model_id), thinking=True, effort="high", max_tokens=2_048
    )
    assert request["additionalModelRequestFields"] == {}
    assert request["inferenceConfig"] == {"maxTokens": 2_048}


def test_an_id_that_does_not_name_its_model_is_asked_for_a_budget():
    arn = "arn:aws:bedrock:us-east-1:111122223333:application-inference-profile/a1b2c3"
    request = sent(bedrock_client(arn), thinking=True, effort="low")
    assert request["additionalModelRequestFields"] == {
        "reasoning_config": {"type": "enabled", "budget_tokens": 4_096}
    }


NOVA_PARAMS = {"max_tokens": 64_000, "temperature": 0.5, "top_p": 0.9}


def test_nova_is_sent_no_maximum_or_sampling_beside_high_effort():
    request = sent(bedrock_client(NOVA), thinking=True, effort="high", **NOVA_PARAMS)
    assert request["additionalModelRequestFields"] == nova("high")
    assert request["inferenceConfig"] == {}


def test_nova_keeps_its_maximum_and_sampling_at_medium_effort():
    request = sent(bedrock_client(NOVA), thinking=True, effort="medium", **NOVA_PARAMS)
    assert request["inferenceConfig"] == {
        "maxTokens": 64_000,
        "temperature": 0.5,
        "topP": 0.9,
    }


@pytest.mark.parametrize(
    "tokens_left,fields,inference",
    [
        (5_000_000, nova("high"), {}),
        (11_000, nova("medium"), {"maxTokens": 10_000}),
    ],
)
def test_nova_keeps_high_effort_only_when_a_limit_needs_no_maximum(
    tokens_left, fields, inference
):
    request = sent(
        bedrock_client(NOVA, prompt_tokens=1_000),
        thinking=True,
        effort="high",
        max_tokens=64_000,
        usage_ceiling={"tokens": tokens_left, "max_output_tokens": 64_000},
    )
    assert request["additionalModelRequestFields"] == fields
    assert request["inferenceConfig"] == inference


def test_grok_keeps_its_maximum_and_sampling_when_it_reasons():
    request = sent(
        bedrock_client(GROK),
        thinking=True,
        effort="high",
        max_tokens=2_048,
        temperature=0.5,
        top_p=0.9,
    )
    assert request["inferenceConfig"] == {
        "maxTokens": 2_048,
        "temperature": 0.5,
        "topP": 0.9,
    }


@pytest.mark.parametrize("params", [{}, {"thinking": False, "effort": "high"}])
def test_grok_uses_its_own_effort_when_reasoning_is_not_asked_for(params):
    request = sent(bedrock_client(GROK), **params)
    assert request["additionalModelRequestFields"] == {}


@pytest.mark.parametrize(
    "model_id",
    [
        "anthropic.claude-3-7-sonnet-20250219-v1:0",
        "us.anthropic.claude-opus-4-20250514-v1:0",
        "us.anthropic.claude-opus-4-1-20250805-v1:0",
        "global.anthropic.claude-opus-4-5-20251101-v1:0",
        "us.anthropic.claude-sonnet-4-20250514-v1:0",
        "anthropic.claude-haiku-4-5-20251001-v1:0",
    ],
)
def test_claude_before_4_6_thinks_within_a_budget(model_id):
    request = sent(bedrock_client(model_id), thinking=True, effort="low")
    assert request["additionalModelRequestFields"] == budget(4_096)


@pytest.mark.parametrize(
    "model_id,level",
    [
        # 4.6 goes from high to max
        ("us.anthropic.claude-opus-4-6-v1", "high"),
        ("anthropic.claude-sonnet-4-6", "high"),
        ("us.anthropic.claude-opus-4-7", "xhigh"),
        ("anthropic.claude-opus-4-8", "xhigh"),
        ("us.anthropic.claude-sonnet-5", "xhigh"),
        ("anthropic.claude-sonnet-5-5", "xhigh"),
        ("anthropic.claude-haiku-5-5", "xhigh"),
        ("us.anthropic.claude-fable-5", "xhigh"),
        ("anthropic.claude-mythos-5-2", "xhigh"),
        (
            "arn:aws:bedrock:us-east-1:111122223333:"
            "inference-profile/us.anthropic.claude-opus-5",
            "xhigh",
        ),
    ],
)
def test_claude_from_4_6_decides_how_much_to_think(model_id, level):
    request = sent(bedrock_client(model_id), thinking=True, effort="xhigh")
    assert request["additionalModelRequestFields"] == adaptive(level)


def test_claude_keeps_its_maximum_when_it_decides_how_much_to_think():
    request = sent(
        bedrock_client(NEW_CLAUDE), thinking=True, effort="high", max_tokens=2_048
    )
    assert request["inferenceConfig"] == {"maxTokens": 2_048}


SAMPLING = {"temperature": 0, "top_p": 0.9, "top_k": 5}


@pytest.mark.parametrize(
    "model_id,thinking,inference,fields",
    [
        # 4.7 on takes none, with or without reasoning
        (NEW_CLAUDE, False, {}, {}),
        (NEW_CLAUDE, True, {}, adaptive("medium")),
        # the ones before take them while not thinking
        (
            "anthropic.claude-sonnet-4-6",
            False,
            {"temperature": 0, "topP": 0.9},
            {"top_k": 5},
        ),
        ("anthropic.claude-sonnet-4-6", True, {}, adaptive("medium")),
        (CLAUDE, False, {"temperature": 0, "topP": 0.9}, {"top_k": 5}),
        (GROK, False, {"temperature": 0, "topP": 0.9}, {"top_k": 5}),
    ],
)
def test_claude_is_sent_sampling_only_where_it_takes_it(
    model_id, thinking, inference, fields
):
    request = sent(bedrock_client(model_id), thinking=thinking, **SAMPLING)
    assert request["inferenceConfig"] == inference
    assert request["additionalModelRequestFields"] == fields


def test_a_usage_limit_lowers_the_maximum_and_leaves_adaptive_thinking_on():
    request = sent(
        bedrock_client(NEW_CLAUDE, prompt_tokens=1_000),
        thinking=True,
        effort="high",
        max_tokens=64_000,
        usage_ceiling={"tokens": 11_000, "max_output_tokens": 64_000},
    )
    assert request["additionalModelRequestFields"] == adaptive("high")
    assert request["inferenceConfig"] == {"maxTokens": 10_000}


def test_claude_is_asked_to_reason_by_token_budget():
    request = sent(
        bedrock_client(CLAUDE),
        thinking=True,
        effort="medium",
        max_tokens=2_048,
        temperature=0.5,
    )
    assert request["additionalModelRequestFields"] == {
        "reasoning_config": {"type": "enabled", "budget_tokens": 8_192}
    }
    # the maximum has to be above the budget, and sampling is left out
    assert request["inferenceConfig"] == {"maxTokens": 8_192 + 4_096}


# ---------------------------------------------------------------------------
# An output maximum that fills the context window
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("maximum", [WINDOW, WINDOW + 1])
def test_a_maximum_that_fills_the_window_is_not_sent(maximum):
    client = bedrock_client(GROK)
    request = sent(client, max_tokens=maximum, _semoss_context_window=WINDOW)
    assert request["inferenceConfig"] == {}
    # nothing is counted when no usage limit applies
    client._count_prompt_tokens.assert_not_called()


def test_a_maximum_below_the_window_is_sent():
    request = sent(
        bedrock_client(CLAUDE), max_tokens=64_000, _semoss_context_window=200_000
    )
    assert request["inferenceConfig"] == {"maxTokens": 64_000}


def test_a_maximum_is_sent_when_the_window_is_not_known():
    request = sent(bedrock_client(GROK), max_tokens=WINDOW)
    assert request["inferenceConfig"] == {"maxTokens": WINDOW}


def test_the_window_of_the_init_script_is_used_when_the_ask_has_none():
    request = sent(bedrock_client(GROK, context_window=WINDOW), max_tokens=WINDOW)
    assert request["inferenceConfig"] == {}


def test_the_window_never_reaches_the_provider():
    request = sent(bedrock_client(GROK), _semoss_context_window=WINDOW)
    assert "_semoss_context_window" not in json.dumps(request)


def test_a_global_override_that_fills_the_window_is_not_changed():
    override = {"inferenceConfig": {"maxTokens": WINDOW, "temperature": 0.5}}
    client = bedrock_client(GROK, global_param_override=override)
    request = sent(client, _semoss_context_window=WINDOW)
    assert request["inferenceConfig"] == {"temperature": 0.5}
    assert client.model_settings.global_param_override == {
        "inferenceConfig": {"maxTokens": WINDOW, "temperature": 0.5}
    }


# ---------------------------------------------------------------------------
# The same maximum under a usage limit
# ---------------------------------------------------------------------------


def sent_under_limit(client, tokens_left):
    return sent(
        client,
        max_tokens=WINDOW,
        _semoss_context_window=WINDOW,
        usage_ceiling={"tokens": tokens_left, "max_output_tokens": WINDOW},
    )


def test_no_maximum_is_sent_when_the_limit_leaves_more_than_the_window():
    request = sent_under_limit(bedrock_client(GROK, 100_000), 5_000_000)
    assert request["inferenceConfig"] == {}


def test_the_maximum_is_what_the_limit_leaves_after_the_prompt():
    request = sent_under_limit(bedrock_client(GROK, 100_000), 130_000)
    assert request["inferenceConfig"] == {"maxTokens": 30_000}


def test_the_maximum_stays_inside_what_the_prompt_leaves_of_the_window():
    # the limit leaves 450,000 after the prompt, and the window 400,000
    request = sent_under_limit(bedrock_client(GROK, 100_000), 550_000)
    assert request["inferenceConfig"] == {"maxTokens": 400_000}


def test_the_smallest_answer_is_asked_for_when_the_estimate_fills_the_window():
    # an estimate keeps 5% of the limit free: 950,000 less the prompt is 430,000
    client = bedrock_client(GROK, 520_000, estimated=True)
    request = sent_under_limit(client, 1_000_000)
    assert request["inferenceConfig"] == {"maxTokens": 256}


def test_the_prompt_is_counted_once_under_a_limit():
    client = bedrock_client(GROK, 100_000)
    sent_under_limit(client, 130_000)
    client._count_prompt_tokens.assert_called_once()


def test_a_call_that_does_not_fit_the_limit_is_refused():
    client = bedrock_client(GROK, 100_000)
    response = client.ask(
        message_json=MESSAGE,
        stream=False,
        max_tokens=WINDOW,
        _semoss_context_window=WINDOW,
        usage_ceiling={"tokens": 100_100, "max_output_tokens": WINDOW},
    )
    assert response["reason"] == "USAGE_LIMIT_DOES_NOT_FIT"
    client.client.converse.assert_not_called()
