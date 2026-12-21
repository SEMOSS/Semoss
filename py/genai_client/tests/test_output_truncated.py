"""Unit tests for outputTruncated propagation across AbstractTextGenerationClient.ask()."""

from genai_client.constants import AskModelEngineResponse2
from genai_client.text_generation.abstract_text_generation_client import (
    AbstractTextGenerationClient,
)
from genai_client.usage_ceiling import note_output_stop


class _StubClient(AbstractTextGenerationClient):
    def __init__(self, truncated: bool):
        super().__init__(model_name="stub-model")
        self._truncated = truncated

    def ask_call(self, *args, **kwargs):
        note_output_stop(self._truncated)
        return AskModelEngineResponse2(
            response="Writing it now.",
            prompt_tokens=100,
            response_tokens=16400 if self._truncated else 40,
        )


def test_output_truncated_propagates_without_usage_ceiling():
    out = _StubClient(truncated=True).ask(question="build app")
    assert out.get("outputTruncated") is True
    assert "usageCapped" not in out


def test_output_truncated_omitted_on_normal_stop():
    out = _StubClient(truncated=False).ask(question="build app")
    assert "outputTruncated" not in out
    assert "usageCapped" not in out
