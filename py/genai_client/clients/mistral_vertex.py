"""An OpenAI client for the Mistral models on Google Cloud.

Google serves each Mistral model at an address of its own, with one method for a
whole answer and one for a stream:

    POST https://us-central1-aiplatform.googleapis.com/v1/projects/my-project
         /locations/us-central1/publishers/mistralai/models/mistral-medium-3:rawPredict
         /locations/us-central1/publishers/mistralai/models/mistral-medium-3:streamRawPredict

The models take Mistral's version of the Chat Completions format, and Mistral
refuses a request with a field it does not define:

    {
      "model": "mistral-medium-3",
      "messages": [
        {"role": "user", "content": "What is the weather in Paris?"},
        {"role": "assistant", "content": "", "tool_calls": [
          {"id": "D681PevKs", "type": "function",
           "function": {"name": "get_weather", "arguments": "{\\"city\\": \\"Paris\\"}"}}
        ]},
        {"role": "tool", "tool_call_id": "D681PevKs", "content": "18 C"}
      ],
      "max_tokens": 1000,
      "stream": false
    }

The answer is an OpenAI chat completion:

    {
      "object": "chat.completion",
      "model": "mistral-medium-3",
      "choices": [{
        "index": 0,
        "message": {"role": "assistant", "content": "It is 18 C.", "tool_calls": null},
        "finish_reason": "stop"
      }],
      "usage": {"prompt_tokens": 17, "completion_tokens": 8, "total_tokens": 25}
    }

https://docs.cloud.google.com/vertex-ai/generative-ai/docs/partner-models/mistral
https://docs.mistral.ai/api/endpoint/chat
"""

import hashlib
import re
from typing import Any, Dict, List

from openai import OpenAI, OpenAIError
from openai._models import FinalRequestOptions


class MistralVertex(OpenAI):
    """Sends chat completions to the Mistral models of one Google Cloud region.

    Its base_url ends in /publishers/mistralai/models.
    """

    def _prepare_options(self, options: FinalRequestOptions) -> FinalRequestOptions:
        if options.url != "/chat/completions" or not isinstance(
            options.json_data, dict
        ):
            raise OpenAIError(
                "Mistral models on Google Cloud are called with chat_type 'chat-completion' only."
            )
        request = to_mistral_request(options.json_data)
        model = request["model"]
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._@-]*", model):
            raise OpenAIError(f"'{model}' is not the id of a Mistral model.")

        method = "streamRawPredict" if request.get("stream") else "rawPredict"
        options.url = f"/{model}:{method}"
        # a model id may end in a version (@001), which only the address takes
        request["model"] = model.split("@")[0]
        options.json_data = request
        return super()._prepare_options(options)


def to_mistral_request(request: Dict[str, Any]) -> Dict[str, Any]:
    """The Mistral form of an OpenAI Chat Completions request. The given request is
    left as it is."""
    request = dict(request)
    for openai_name, mistral_name in (
        ("max_completion_tokens", "max_tokens"),
        ("seed", "random_seed"),
    ):
        if openai_name in request:
            request[mistral_name] = request.pop(openai_name)
    # Mistral reports the usage in the last chunk of every stream
    request.pop("stream_options", None)
    request["messages"] = _to_mistral_messages(request.get("messages") or [])
    return request


def _to_mistral_messages(messages: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    mistral_messages: List[Dict[str, Any]] = []
    for message in messages:
        message = dict(message)
        if message.get("tool_calls"):
            message["tool_calls"] = [
                {**call, "id": _to_mistral_tool_id(call["id"])}
                for call in message["tool_calls"]
            ]
        if message.get("tool_call_id"):
            message["tool_call_id"] = _to_mistral_tool_id(message["tool_call_id"])

        # Only the assistant may speak after a tool result. A person can write
        # while an agent's tools run, and that message comes right after them.
        follows_tool = mistral_messages and mistral_messages[-1].get("role") == "tool"
        if follows_tool and message.get("role") == "user":
            mistral_messages.append(
                {"role": "assistant", "content": "Tool results received."}
            )
        mistral_messages.append(message)
    return mistral_messages


def _to_mistral_tool_id(tool_id: str) -> str:
    """The id Mistral takes for a tool call: nine letters or digits. An id another
    model gave earlier in the conversation becomes one, and always the same one, so
    the call and its result still match."""
    if re.fullmatch(r"[a-zA-Z0-9]{9}", tool_id):
        return tool_id
    return hashlib.sha256(tool_id.encode("utf-8")).hexdigest()[:9]
