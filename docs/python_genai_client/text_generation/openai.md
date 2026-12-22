# OpenAI and Azure OpenAI Text Generation Clients

This document covers the clients designed to interact with OpenAI's language models, both directly via the OpenAI API and through Microsoft's Azure OpenAI Service.

## Decisions API

The exported `genai_client.OpenAiClient` provides a dedicated
`decisions(input=..., questions=..., **options)` method. It calls
`client.decisions.create()` with the configured `model_name` and returns a
JSON-compatible dictionary in the provider's native format: `model`, an ordered
`answers` array, and `usage`. Question names, probabilities, confidence, score
levels, and refusal answers are preserved.

```python
import os
from genai_client import OpenAiClient

client = OpenAiClient(
    api_key=os.environ["OPENAI_API_KEY"],
    model_name="gpt-6-luna",
)
result = client.decisions(
    input="The report download fails for every member of our team.",
    questions=[{
        "name": "urgent",
        "type": "predicate",
        "instructions": "Does this report describe a problem affecting multiple users?",
    }],
)
for answer in result["answers"]:
    if answer["type"] == "refusal":
        print("Declined:", answer["name"])
    else:
        print(answer["name"], answer["probability"])
```

Use OpenAI's native `predicate`, `choice`, and `score` question schemas. `input`
accepts text or native input items, including image parts where supported by the
endpoint. Options such as `prompt_cache_key`, `timeout`, and `extra_headers` pass
directly to the SDK. `max_retries` accepts a nonnegative integer and applies only
to that call. The configured model owns model selection; omit `model` from call
options. A call the provider fails gives the provider's error response, which the
engine shows the user as described in
[model provider errors](../../platform_services/secret_settings.md#model-provider-errors).

For a compatible server, set `endpoint="http://localhost:8080/v1"`, its API key,
and a model name served there. Endpoint capabilities and limits still apply.

`genai_client.AzureOpenAiClient` offers the same `decisions` method, with the
deployment name as `model_name`. It sends the call to the resource's v1 url,
`https://<resource>.openai.azure.com/openai/v1/decisions`, where Azure serves
Decisions, for a resource endpoint and for Foundry's v1 url alike. A client for a
resource endpoint makes its v1 client on the first Decisions call, with the same
API key and options.
This method requires OpenAI Python SDK 3.26.0 or newer; the project's pinned
version satisfies that requirement.

This is a direct Python client operation, separate from `ask()`: chat history,
templates, and generation defaults are not applied. It is also available through
the platform's
[`OpenAIDecisions` Pixel reactor](../../how-to-guides/using_openai_decisions.md),
which uses a registered OpenAI or Azure OpenAI engine's credentials, access
checks, usage limits, and inference logging. The platform's `usage_ceiling` is
checked locally against
the input token and cost budget before calling the provider; it is never sent to
OpenAI. A request that does not fit becomes a platform usage-limit error.
The platform returns a SEMOSS response envelope around
the native result; the direct Python method returns only the native dictionary.
The OpenAI passthrough endpoints and TypeSafe decision router do not expose this
operation. The Azure controller does not expose it.

See the [OpenAI Decisions guide](https://developers.openai.com/api/docs/guides/decisions)
for question schemas and supported inputs.

## Partner models on Google Cloud

Google Cloud serves partner models such as Grok in the OpenAI format. Set
`provider="google"` on `genai_client.OpenAiClient` to reach them with a service
account in place of an API key:

```python
from genai_client import OpenAiClient

client = OpenAiClient(
    provider="google",
    model_name="xai/grok-4.7",
    project="my-project",
    region="global",
    service_account_credentials=service_account,  # the parsed JSON key
    chat_type="responses",
)
```

* `region` is `global`, a multi-region (`us` or `eu`) or a single region. Google
  lists the regions each model is served from.
* `service_account_key_file` takes the path of the key file in place of
  `service_account_credentials`.
* The client signs each request with an access token of the service account and
  renews the token when it expires.
* Use `chat_type="responses"` for a reasoning model. The Responses API takes the
  reasoning effort and counts reasoning tokens in the output tokens.

Mistral models on Google Cloud have an address and a request format of their own.
Add `publisher="mistralai"` to reach them:

```python
client = OpenAiClient(
    provider="google",
    publisher="mistralai",
    model_name="mistral-medium-3",
    project="my-project",
    region="us-central1",
    service_account_credentials=service_account,
    chat_type="chat-completion",
    chat_reasoning_mode="none",
)
```

* Google lists `us-central1` and `europe-west4` as the regions for Mistral.
* `MistralVertex` in `clients/mistral_vertex.py` puts each request in Mistral's
  form. It renames the fields Mistral names differently, such as `max_tokens`, and
  gives every tool call an id in Mistral's format, so a conversation can move to
  Mistral from another model.
* `chat_reasoning_mode="none"` is for a model without a reasoning setting, such as
  Mistral Medium 3.

## `OpenAITextGenerationClient` (from `openai_chat_completion_client.py`)

This class provides a client for OpenAI's chat completion models (e.g., GPT-3.5 Turbo, GPT-4).

*   **Purpose**: It acts as an interface to OpenAI's chat models, handling request construction, API interaction, and response parsing. It standardizes these operations within the SEMOSS `genai_client` framework.
*   **Relationship to Framework**: It extends `AbstractOpenAiClient` (which likely extends `AbstractTextGenerationClient`), inheriting common OpenAI client setup, template management, and model limit considerations. It implements the core `ask_call()` via its `Chat` operation delegate.

### Initialization

The `OpenAITextGenerationClient` (via its parent `AbstractOpenAiClient`) is initialized with:
*   `api_key` (str): The OpenAI API key.
*   `model_name` (str): The specific OpenAI model ID (e.g., "gpt-4", "gpt-3.5-turbo").
*   `base_url` (Optional[str]): For OpenAI-compatible APIs that are not hosted by OpenAI (e.g., local vLLM server, NVIDIA NIMs). If provided, `api_key` might be set to "EMPTY".
*   `timeout` (Optional[float]): Request timeout.
*   `max_retries` (Optional[int]): Number of retries for API calls.
*   `model_type` (Optional[str]): Can be "OPEN_AI" or "VLLM" to adjust for minor API differences, especially for structured output/JSON mode.
*   `use_max_tokens_param` (Optional[bool]): If true, uses `max_tokens` in requests; otherwise, uses `max_completion_tokens`. Defaults to `False`.
*   `**kwargs`: Passed to `AbstractTextGenerationClient` for template and model limit setup.

The constructor initializes `openai.OpenAI` client and instantiates `Instruct` and `Chat` operation classes.

### Key Methods and Functionality

*   **`ask_call(self, **kwargs) -> AskModelEngineResponse`**:
    *   This method is the primary interface for chat-like interactions.
    *   It delegates the actual API call to `self.chat_operation.ask(**kwargs)`.
    *   The `Chat.ask()` method (detailed under `AbstractOpenAiClient` documentation, but core logic resides in `inference_call`) handles:
        *   Preparing the `messages` payload in the format OpenAI expects (list of dictionaries with "role" and "content").
        *   Managing various parameters like `temperature`, `max_tokens` (or `max_completion_tokens`), `top_p`, `stream`, `tools`, `tool_choice`.
        *   Calling `self.client.chat.completions.create()`.
        *   Handling streaming responses by iterating through chunks and concatenating content.
        *   Parsing non-streaming responses, including handling `tool_calls` if present.
        *   Returning an `AskModelEngineResponse` with the text response, token counts, and message type ("CHAT" or "TOOL").

*   **`inference_call(self, prefix: str, **kwargs) -> Tuple[str, int, str]`**: (Defined in `AbstractOpenAiClient` but executed by `OpenAiChatCompletion` instance)
    *   This is a central method used by `Chat.ask()`.
    *   **Structured Output/JSON Mode**: If `schema` is provided in `kwargs`, it calls `_structured_output_call()` to attempt to get JSON output adhering to the schema.
    *   **Tool Handling**: If `tools` are provided, it sets `tool_choice` to "auto" if not specified and disables streaming.
    *   **Parameter Naming**: Calls `resolve_token_param_naming()` to use either `max_tokens` or `max_completion_tokens` based on `use_max_tokens_param`.
    *   **Model-Specific Kwargs**: Calls `_update_model_specific_kwargs()` to adjust parameters for compatibility with specific models like "o1-mini" (e.g., forcing temperature to 1.0, disabling streaming, converting system messages).
    *   Makes the call to `self.client.chat.completions.create()`.
    *   Parses the response, handling both regular text and `tool_calls`.
    *   Returns the final text/tool result, response tokens, and message type.

*   **Structured Output Helpers**:
    *   `_validate_structured_input()`: Validates if a schema is a JSON string, dict, or Pydantic model.
    *   `_create_structured_response_format()`: Creates the `response_format` or `guided_json` parameter based on `model_type` (OpenAI vs. vLLM) and schema type.
    *   `_get_structured_output_response()`: Makes the API call for structured output.
    *   `_structured_output_call()`: Orchestrates the structured output process.

*   **Token Limit Handling**:
    *   `_truncate_by_tokens()`: Truncates messages (oldest non-system first) if total tokens exceed `safe_window`.
    *   `check_token_limits()`: Calculates prompt tokens, truncates if necessary, and adjusts `max_completion_tokens` to fit the model's context window.

*   **Image Handling (`_handle_image_params`)**: (Defined in `AbstractOpenAiClient`)
    *   Formats image inputs (URL or base64) into the structure expected by OpenAI's multimodal chat completion API.

### Interaction with OpenAI API

*   Uses the `openai.OpenAI` client from the official Python SDK.
*   Constructs requests for the `chat.completions.create` endpoint.
*   Handles parameters like `model`, `messages`, `temperature`, `max_tokens`, `stream`, `tools`, `tool_choice`, `response_format`.

## `AzureOpenAITextGenerationClient` (from `azure_openai_chat_completion.py`)

This class provides a client for OpenAI models deployed via Microsoft Azure OpenAI Service.

*   **Purpose**: To enable interaction with OpenAI models using Azure-specific endpoints, API keys, and deployment names, while maintaining a consistent interface with other OpenAI clients.
*   **Relationship to Framework**: It extends `OpenAITextGenerationClient`. This means it inherits most of the functionality for request preparation, response handling, streaming, tool use, and structured output.
*   **Key Differences**:
    *   **Initialization**:
        *   `endpoint` (str): The Azure OpenAI service endpoint URL (e.g., `https://your-resource-name.openai.azure.com/`). **Required.**
        *   `model_name` (str, optional): While passed to the parent, for Azure, the `azure_deployment` name (passed as `deployment_id` in `kwargs` to the parent, or implicitly the `model_name`) is often more critical for identifying the deployed model.
        *   `api_key` (str, default: "EMPTY"): The Azure OpenAI API key.
        *   `api_version` (str, default: "2023-07-01-preview"): The API version for Azure OpenAI.
        *   The constructor calls the parent `OpenAiChatCompletion` constructor, passing along these Azure-specific parameters which are then used in `_get_client`.
    *   **Client Instantiation (`_get_client`)**:
        *   This method is overridden to initialize and return an `openai.AzureOpenAI` client instance.
        *   It uses the `api_key`, `azure_endpoint`, and `api_version` for configuration.
    *   **Tokenizer Initialization (`_get_tokenizer`)**:
        *   It attempts to get a tokenizer for `self.model_name`. If this fails (e.g., if `model_name` is a deployment ID not directly recognized by `tiktoken`), it defaults to using a tokenizer for "gpt-3.5-turbo" (or an `openai_model_name` if provided in `init_args`). This is important because Azure deployment names can be custom.

*   **Leveraging Parent Class**: Most other functionalities (API call logic, streaming, tool handling, structured output, token limit checks) are inherited directly from `OpenAITextGenerationClient` and `AbstractOpenAiClient`. The key change is that these methods will operate using the `AzureOpenAI` client instance.

These clients provide a standardized way to leverage OpenAI and Azure OpenAI models for advanced text generation tasks within SEMOSS, including chat, instruction following, tool use, and structured data extraction.
