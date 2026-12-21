"""How each model family on Bedrock is asked to reason through Converse.

Converse has no reasoning setting of its own. Each family takes the one its
provider defines, inside additionalModelRequestFields:

* Claude 4.6 on . {"thinking": {"type": "adaptive"}, "output_config": {"effort": "high"}}
* older Claude .. {"reasoning_config": {"type": "enabled", "budget_tokens": 8192}}
* OpenAI GPT .... {"reasoning": {"effort": "high"}}
* Nova 2 ........ {"reasoningConfig": {"type": "enabled", "maxReasoningEffort": "high"}}
* most others ... {"reasoning_effort": "high"}

The levels are the ones on each model's card in the Bedrock user guide, or on
OpenAI's own page for its GPT models. A model with no documented setting, such as
one that always reasons, is sent none.
"""

import re
from typing import Any, Callable, Dict, NamedTuple, Optional, Tuple

from ..semoss_base.reasoning import CANONICAL_EFFORTS, ResolvedReasoning


def _reasoning_effort(level: str) -> Dict[str, Any]:
    return {"reasoning_effort": level}


def _reasoning_block(level: str) -> Dict[str, Any]:
    return {"reasoning": {"effort": level}}


def _claude_adaptive_thinking(level: str) -> Dict[str, Any]:
    return {"thinking": {"type": "adaptive"}, "output_config": {"effort": level}}


def _nova_reasoning_config(level: str) -> Dict[str, Any]:
    return {"reasoningConfig": {"type": "enabled", "maxReasoningEffort": level}}


# The Claude models that think within a token budget, which is every one before
# 4.6: claude-v2, claude-3-5-sonnet-20241022, claude-opus-4-20250514,
# claude-haiku-4-5-20251001. Models from 4.7 on refuse a budget.
_CLAUDE_WITH_BUDGET = (
    r"anthropic\.claude-(v\d|instant|\d|(opus|sonnet|haiku)-4-[0-5])"
)
_CLAUDE_4_6 = r"anthropic\.claude-(opus|sonnet)-4-6"


class _EffortSetting(NamedTuple):
    """The effort setting of one model family."""

    model: str  # pattern found in the model id
    levels: Tuple[str, ...]  # the levels it takes, lowest first
    fields: Callable[[str], Dict[str, Any]]  # the request fields for a level


# The first pattern found in the model id applies, so a model with its own levels
# comes before the rest of its family
_EFFORT_SETTINGS = (
    _EffortSetting(r"openai\.gpt-oss", ("low", "medium", "high"), _reasoning_effort),
    _EffortSetting(
        r"openai\.gpt-5\.[45]",
        ("none", "low", "medium", "high", "xhigh"),
        _reasoning_block,
    ),
    _EffortSetting(
        r"openai\.gpt-(5\.6|6-sol|6-luna)",
        ("none", "low", "medium", "high", "xhigh", "max"),
        _reasoning_block,
    ),
    _EffortSetting(
        r"openai\.gpt-",
        ("low", "medium", "high", "xhigh", "max"),
        _reasoning_block,
    ),
    _EffortSetting(
        r"xai\.grok-4\.3", ("none", "low", "medium", "high"), _reasoning_effort
    ),
    _EffortSetting(
        r"xai\.grok", ("low", "medium", "high", "xhigh"), _reasoning_effort
    ),
    _EffortSetting(
        r"nvidia\.nemotron-(nano|super)-3",
        ("none", "low", "medium", "high"),
        _reasoning_effort,
    ),
    _EffortSetting(
        r"moonshotai\.kimi-k3",
        ("none", "low", "medium", "high", "xhigh", "max"),
        _reasoning_effort,
    ),
    _EffortSetting(
        r"zai\.glm-5\.3",
        ("low", "medium", "high", "xhigh", "max"),
        _reasoning_effort,
    ),
    _EffortSetting(r"zai\.glm-5\.4", ("low", "high", "max"), _reasoning_effort),
    _EffortSetting(
        r"amazon\.nova-2-lite", ("low", "medium", "high"), _nova_reasoning_config
    ),
    _EffortSetting(
        _CLAUDE_4_6, ("low", "medium", "high", "max"), _claude_adaptive_thinking
    ),
    _EffortSetting(
        r"anthropic\.claude-",
        ("low", "medium", "high", "xhigh", "max"),
        _claude_adaptive_thinking,
    ),
)


def reasoning_fields(
    model_id: Optional[str], reasoning: ResolvedReasoning
) -> Dict[str, Any]:
    """The additionalModelRequestFields entries that ask a model to reason.

    model_id is a model id (openai.gpt-oss-120b-1:0), an inference profile
    (us.xai.grok-4.7) or the ARN of either. Empty when the model has no documented
    setting. An id that does not name its model, such as the ARN of an application
    inference profile, is asked for a token budget.
    """
    model = (model_id or "").lower()
    # an id that names its model reads provider.model, after the path of an ARN
    names_its_model = "." in model.rsplit("/", 1)[-1]
    if not names_its_model or re.search(_CLAUDE_WITH_BUDGET, model):
        return {
            "reasoning_config": {"type": "enabled", "budget_tokens": reasoning.budget}
        }
    for setting in _EFFORT_SETTINGS:
        if re.search(setting.model, model):
            return setting.fields(_closest_level(reasoning.effort, setting.levels))
    return {}


def takes_sampling(model_id: Optional[str]) -> bool:
    """Whether a model accepts a temperature, a top_p or a top_k at all. Claude from
    4.7 on refuses a request that has one, whether or not it reasons."""
    model = (model_id or "").lower()
    return "anthropic.claude-" not in model or bool(
        re.search(f"{_CLAUDE_WITH_BUDGET}|{_CLAUDE_4_6}", model)
    )


def _closest_level(effort: str, levels: Tuple[str, ...]) -> str:
    """The level to send for an effort: the effort itself when the model takes it,
    else the highest level below it, else the model's lowest. Only an effort of
    none is sent as none, since that turns reasoning off."""
    if effort in levels:
        return effort
    reasoning_levels = [level for level in levels if level != "none"]
    asked = CANONICAL_EFFORTS.index(effort)
    below = [
        level for level in reasoning_levels if CANONICAL_EFFORTS.index(level) < asked
    ]
    return below[-1] if below else reasoning_levels[0]


def is_nova_high_effort(fields: Any) -> bool:
    """Whether the request fields ask Nova 2 for high effort, which it refuses
    beside a maxTokens, a temperature or a topP."""
    config = fields.get("reasoningConfig") if isinstance(fields, dict) else None
    return isinstance(config, dict) and config.get("maxReasoningEffort") == "high"


def with_nova_medium_effort(fields: Dict[str, Any]) -> Dict[str, Any]:
    """A copy of the request fields that asks Nova 2 for medium effort, the highest
    it takes beside a maxTokens."""
    config = {**fields["reasoningConfig"], "maxReasoningEffort": "medium"}
    return {**fields, "reasoningConfig": config}
