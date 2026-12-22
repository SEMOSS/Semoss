from typing import Any, Callable, Dict, Optional
import traceback, re, json
import openai
from pydantic import BaseModel
from anthropic import APIStatusError, APIConnectionError, APITimeoutError
from botocore.exceptions import ClientError, BotoCoreError

from ..message_builders.semoss_base.document_input import ContextBudgetError
from ..usage_ceiling import (
    UsageLimitDoesNotFitError,
    USAGE_LIMIT_DOES_NOT_FIT,
    DOES_NOT_FIT_CODE,
    DOES_NOT_FIT_ERROR_TYPE,
)

# reason Java checks to compact/fork and retry instead of failing the room
CONTEXT_OVERFLOW = "CONTEXT_OVERFLOW"

# provider wording for "request exceeds the context window" (lowercase)
_CONTEXT_OVERFLOW_PATTERNS = (
    "maximum context length",  # openai / vllm / openai-compatible servers
    "prompt is too long",  # anthropic
    "input is too long",  # bedrock
    "too many input tokens",  # bedrock
    "exceeds the maximum number of tokens",  # google
    "input token count",  # google
)


class AnthropicRefusalError(RuntimeError):
    """Raised when Anthropic returns stop_reason='refusal'."""


class ErrorDetails(BaseModel):
    messageType: str = "ERROR"
    message: str
    error_type: str
    code: int
    client: str
    model: str
    traceback: str
    reason: Optional[str] = None
    # which rule set reason, e.g. "code:context_length_exceeded" or "text:prompt is too long"
    reason_detail: Optional[str] = None


def usage_limit_error_response(
    error: UsageLimitDoesNotFitError, client: str, model: Any
) -> Dict[str, Any]:
    """The USAGE_LIMIT_DOES_NOT_FIT error response of a call with no output, such as
    embeddings or reranking. ``response`` repeats the message, so a caller that
    reads only ``response`` still shows it."""
    details = ModelEngineException(
        error=error, client=client, model=str(model)
    ).parse_error()
    return {**details.model_dump(), "response": details.message}


def provider_error_response(
    error: Exception, client: str, model: Any
) -> Dict[str, Any]:
    """The error response of a call, or of one input, that the provider failed,
    given in place of the result. Java logs the provider's text under a reference
    id and shows the user only the status code, what it means and the reference,
    since the text can name accounts, users, resources and the policies that
    refused the call."""
    return (
        ModelEngineException(error=error, client=client, model=str(model))
        .parse_error()
        .model_dump()
    )


def result_or_provider_error(call: Callable[[], Any], client: str, model: Any) -> Any:
    """Make a call to the provider, giving its error response
    (``provider_error_response``) in place of the result when the call fails. A
    NotImplementedError is raised as it is: the client does not offer the call,
    and its message says so."""
    try:
        return call()
    except NotImplementedError:
        raise
    except Exception as e:
        return provider_error_response(e, client, model)


# where a library's error keeps the HTTP status of the reply, on the error or on
# the response it holds: status_code (requests, httpx), code (Google GenAI,
# urllib) or status
_HTTP_STATUS_ATTRIBUTES = ("status_code", "code", "status")


def _http_status(error: BaseException) -> Optional[int]:
    """The HTTP error status of the reply an error carries, or None when it
    carries none. A success status, as on a reply that could not be read, is not
    one."""
    for source in (error, getattr(error, "response", None)):
        for name in _HTTP_STATUS_ATTRIBUTES:
            value = getattr(source, name, None)
            if isinstance(value, int) and not isinstance(value, bool):
                if 400 <= value <= 599:
                    return int(value)
    return None


def _is_timeout(error: BaseException) -> bool:
    """Whether an error is a timeout, which carries no status: a TimeoutError, or
    an error of a kind named for one, as requests and httpx name theirs."""
    return isinstance(error, TimeoutError) or any(
        "Timeout" in kind.__name__ for kind in type(error).__mro__
    )


class ModelEngineException:
    def __init__(self, error: Any, client: str, model: str):
        self.error = error
        self.client = client
        self.model = model
        self.traceback = traceback.format_exc()

    def parse_error(self) -> ErrorDetails:
        # checked before the provider parsers: the refusal comes from this side,
        # before any provider call, and reads the same for every client
        if isinstance(self.error, UsageLimitDoesNotFitError):
            return self._parse_usage_limit_error()
        details = self._parse_by_client()
        rule = self._context_overflow_rule(details)
        if rule:
            details.reason = CONTEXT_OVERFLOW
            details.reason_detail = rule
        return details

    def _parse_by_client(self) -> ErrorDetails:
        if self.client == "anthropic":
            return self._parse_anthropic_error()
        elif self.client in ["google", "vertex", "gemini"]:
            return self._parse_google_error()
        elif self.client in ["openai", "azure"]:
            return self._parse_openai_error()
        elif self.client == "bedrock":
            return self._parse_bedrock_error()

        # a client named by its class, such as an embedder or a reranker, is read by
        # the kind of error its provider's library raised
        if isinstance(self.error, (ClientError, BotoCoreError)):
            return self._parse_bedrock_error()
        if isinstance(self.error, openai.OpenAIError):
            return self._parse_openai_error()
        if isinstance(
            self.error, (AnthropicRefusalError, APIStatusError, APIConnectionError)
        ):
            return self._parse_anthropic_error()
        # any other library's error is read by the HTTP status it carries
        status = _http_status(self.error)
        if status is not None:
            return self._create_error_details(
                message=str(self.error),
                code=status,
                error_type=type(self.error).__name__,
            )
        if _is_timeout(self.error):
            return self._create_error_details(
                message=str(self.error) or type(self.error).__name__,
                code=504,
                error_type="Timeout",
            )

        # Generic fallback
        return self._create_error_details(
            message=str(self.error),
            code=500,
            error_type="Internal Server Error",
        )

    def _parse_usage_limit_error(self) -> ErrorDetails:
        """A call refused before reaching the provider because its prompt left
        too little of the usage ceiling. Java reads ``reason`` to release the
        call's reservation and raise the usage limit error with ``message``;
        ``reason_detail`` holds the prompt count, output left and need for the log."""
        details = self._create_error_details(
            message=str(self.error),
            code=DOES_NOT_FIT_CODE,
            error_type=DOES_NOT_FIT_ERROR_TYPE,
        )
        details.reason = USAGE_LIMIT_DOES_NOT_FIT
        details.reason_detail = self.error.detail
        return details

    def _context_overflow_rule(self, details: ErrorDetails) -> Optional[str]:
        # structured signals first, provider wording as the fallback
        if isinstance(self.error, ContextBudgetError):
            return "type:ContextBudgetError"
        if getattr(self.error, "code", None) == "context_length_exceeded":
            return "code:context_length_exceeded"  # openai / azure
        if isinstance(self.error, APIStatusError):
            body = self.error.body if isinstance(self.error.body, dict) else {}
            inner = body.get("error")
            if isinstance(inner, dict) and inner.get("type") == "request_too_large":
                return "type:request_too_large"  # anthropic 413, byte limit
        text = f"{details.error_type} {details.message}".lower()
        for pattern in _CONTEXT_OVERFLOW_PATTERNS:
            if pattern in text:
                return f"text:{pattern}"
        return None

    def _parse_google_error(self) -> ErrorDetails:
        """
        Handles Google GenAI errors which often look like:
        400 INVALID_ARGUMENT. {'error': {'code': 400, 'message': '...', 'status': '...'}}
        """
        error_str = str(self.error)
        code = 500
        error_type = "Google API Error"
        message = error_str

        if hasattr(self.error, "code"):
            code = self.error.code() if callable(self.error.code) else self.error.code
        elif getattr(self.error, "status_code", None) is not None:
            # Interactions uses Stainless errors, including non-JSON proxy errors.
            code = self.error.status_code

        try:
            if "{" in error_str:
                json_part = error_str[error_str.find("{") :]
                json_part = json_part.replace("'", '"')
                data = json.loads(json_part)

                inner_error = data.get("error", {})
                if isinstance(inner_error, dict):
                    message = inner_error.get("message", message)
                    code = inner_error.get("code", code)
                    error_type = (
                        inner_error.get("status", "GOOGLE_ERROR")
                        .replace("_", " ")
                        .title()
                    )
        except Exception:
            pass

        clean_message = re.sub(r"^\d+\s+[A-Z_]+\.\s*", "", message)

        return self._create_error_details(
            message=clean_message,
            code=int(str(code)),
            error_type=error_type,
        )

    def _parse_anthropic_error(self) -> ErrorDetails:

        if isinstance(self.error, AnthropicRefusalError):
            return self._create_error_details(
                message="The model refused to complete the request due to safety or policy constraints.",
                code=403,
                error_type="Model Refusal",
            )

        if isinstance(self.error, APIStatusError):
            return self._parse_anthropic_status_error(self.error)

        if isinstance(self.error, APITimeoutError):
            return self._create_error_details(
                message="The request to Anthropic timed out.",
                code=408,
                error_type="Timeout Error",
            )

        if isinstance(self.error, APIConnectionError):
            return self._create_error_details(
                message="Could not connect to Anthropic servers.",
                code=502,
                error_type="Connection Error",
            )

        return self._create_error_details(
            message=str(self.error),
            code=500,
            error_type="Unknown Anthropic Error",
        )

    def _parse_anthropic_status_error(self, error: APIStatusError) -> ErrorDetails:
        """
        Handles any Anthropic error that has an HTTP status code.
        This includes BadRequestError, RateLimitError, InternalServerError, etc.
        """
        status_code = error.status_code
        body = error.body if isinstance(error.body, dict) else {}
        error_inner = body.get("error", {})

        if isinstance(error_inner, dict):
            message = error_inner.get("message", error.message)
            raw_type = error_inner.get("type", "api_error")
            error_type = raw_type.replace("_", " ").title()
        else:
            message = error.message
            error_type = "API Status Error"

        return self._create_error_details(
            message=message,
            code=status_code,
            error_type=error_type,
        )

    def _parse_openai_error(self) -> ErrorDetails:
        if isinstance(self.error, openai.ContentFilterFinishReasonError):
            return self._create_error_details(
                "Request rejected by safety content filter.", 403, "Content Filter"
            )

        if isinstance(self.error, openai.LengthFinishReasonError):
            return self._create_error_details(
                "Model reached maximum output length limit.", 400, "Max Tokens Reached"
            )

        # checked before APIError, which both subclass and which has no status for them
        if isinstance(self.error, openai.APITimeoutError):
            return self._create_error_details(
                "OpenAI request timed out.", 408, "Timeout"
            )

        if isinstance(self.error, openai.APIConnectionError):
            return self._create_error_details(
                "Connection to OpenAI failed.", 502, "Connection Failure"
            )

        if isinstance(self.error, openai.APIError):
            status_code = getattr(self.error, "status_code", 500)

            raw_type = self.error.code or self.error.type or "api_error"
            error_type = str(raw_type).replace("_", " ").title()

            return self._create_error_details(
                message=self.error.message, code=status_code, error_type=error_type
            )

        return self._default_fallback()

    def _parse_bedrock_error(self) -> ErrorDetails:
        """
        Handles AWS Bedrock ClientErrors.
        Structure: ClientError('An error occurred (ExceptionName) ...')
        Metadata lives in error.response['Error']
        """
        message = str(self.error)
        code = 500
        error_type = "Bedrock API Error"

        if isinstance(self.error, ClientError):
            response = self.error.response.get("Error", {})

            raw_code_str = response.get("Code", "BedrockError")
            error_type = raw_code_str.replace("_", " ").title()

            message = response.get("Message", message)

            code = self.error.response.get("ResponseMetadata", {}).get(
                "HTTPStatusCode", 400
            )

        elif isinstance(self.error, BotoCoreError):
            error_type = "AWS Connection Error"
            code = 500

        return self._create_error_details(
            message=message, code=code, error_type=error_type
        )

    def _create_error_details(
        self, message: str, code: int, error_type: str
    ) -> ErrorDetails:
        """Helper to keep the object creation consistent."""
        return ErrorDetails(
            message=message,
            code=code,
            error_type=error_type,
            client=self.client,
            model=self.model,
            traceback=self.traceback,
        )

    def _default_fallback(self) -> ErrorDetails:
        return self._create_error_details(
            message=str(self.error),
            code=500,
            error_type="Internal Server Error",
        )
