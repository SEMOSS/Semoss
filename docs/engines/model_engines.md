# `MODEL` Engines

Model engines in SEMOSS serve as connectors to various machine learning models, including Large Language Models (LLMs), traditional ML models, and embedding generators. They provide a standardized way for the SEMOSS backend to invoke these models for tasks like question answering, text generation, instruction following, and creating vector embeddings. These engines typically extend `prerna.engine.impl.model.AbstractModelEngine` and implement `prerna.engine.api.IModelEngine`.

## Models, rooms, and agents

A model engine supplies generation or embedding capabilities. A `Room` manages persistent conversation and tool-result continuation. An agent WORKSPACE supplies reusable instructions and resources, and the SEMOSS harness manages the model/tool loop. These are separate roles.

See [AskRoom](../pixel/ask_room.md) for a caller-managed turn, [the native harness](../agents/semoss_harness.md) for server-managed execution, and [agent configuration](../agents/agent_configuration.md#model-selection) for model selection precedence. Persistent room and agent services depend on the [model-inference database](../platform_services/internal_databases.md#model-inference-database).

The current [IModelEngine](../../src/prerna/engine/api/IModelEngine.java) includes `askRoom(InputMessage, Room, parameters)` for room-based calls and `getContextWindow()` for context sizing. [AbstractModelEngine](../../src/prerna/engine/impl/model/AbstractModelEngine.java) integrates room persistence and model invocation. The native harness uses room calls for tool continuation and uses the configured context window when deciding whether to compact history.

## Core Concepts for Model Engines

### `prerna.engine.api.IModelEngine` Interface

This interface defines the primary operations supported by model engines:

*   `askRoom(InputMessage inputMessage, Room room, Map<String, Object> parameters)`: Runs a model turn in a persistent room and returns an `AskModelEngineResponse`. Use this entry point for conversation and tool-result continuation.
*   `ask(String question, String context, Insight insight, Map<String, Object> parameters)`: Deprecated compatibility entry point for older callers.
*   `embeddings(List<String> stringsToEmbed, Insight insight, Map<String, Object> parameters)`: Generates numerical vector embeddings for a list of input texts. Returns an `EmbeddingsModelEngineResponse`. `EmbeddingPurposeEnum.toParameters()` gives the parameters that say whether the texts are documents to store or a query that searches them, which some models embed differently.
*   `multiModalEmbeddings(text, image, video, insight, parameters)`: Optional text, image, and video embedding support. The default returns a response indicating that the operation is not implemented.
*   `getModelType()`: Returns a [ModelTypeEnum](../../src/prerna/engine/api/ModelTypeEnum.java), such as `OPEN_AI`, `BEDROCK`, `VERTEX`, `EMBEDDED`, `TEXT_EMBEDDINGS`, `RERANK`, or `MODEL_ROUTER`.
*   `getContextWindow()` and `keepsConversationHistory()`: Expose context sizing and the configured conversation-history behavior.
*   `validateInputModalities(...)`: Validates outbound media where the implementation enforces configured input capabilities.
*   `supportsBatch()` and the batch submission/status/results operations: Optional native provider batch support. Check the capability before using these methods.

### `prerna.engine.api.IRerankEngine` Interface

[IRerankEngine](../../src/prerna/engine/api/IRerankEngine.java) extends `IModelEngine` for models that order documents by how well each one answers a query:

*   `rerank(String query, List<String> documents, Integer topN, Insight insight, Map<String, Object> parameters)`: Returns a `RerankModelEngineResponse` with the best documents first, each by its position in `documents` with its score.

`Utility.getModel` returns a proxy that carries the interface when the engine does, so a caller tells a reranking model from any other with `instanceof IRerankEngine`. A model with an operation of its own follows the same shape: an interface that extends `IModelEngine`, an engine class that implements it, and a `ModelTypeEnum` value that selects the class. `EngineProxyFactory.createGuardedModelEngine` adds each such interface to the proxy, and [EngineProxyFactoryUnitTests](../../test/prerna/engine/impl/pipeline/EngineProxyFactoryUnitTests.java) fails when the proxy does not carry one of the interfaces in `prerna.engine.api` that extend `IModelEngine`.

### `prerna.engine.impl.model.AbstractModelEngine` Class

This abstract class provides a common foundation for most model engine implementations.

*   **Lifecycle and Configuration**:
    *   Loads the SMSS properties in `openEngine(CaseInsensitiveProperties smssProp)`. An engine with opening steps of its own overrides it and calls `super.openEngine(smssProp)` first. The argument and `this.smssProp` are the same object.
    *   Integrates with `prerna.io.connector.secrets.SecretsFactory` and `ISecrets` to securely retrieve API keys or other sensitive credentials defined in the SMSS file or an external secret store.
*   **Usage Tracking and Logging**:
    *   Reads `KEEP_CONVERSATION_HISTORY`; the shared engine base also reads `KEEP_INPUT_OUTPUT`. Persistent room messages and inference usage records are distinct stores; see [internal databases](../platform_services/internal_databases.md#model-inference-database).
    *   If model inference logging is enabled (`Utility.isModelInferenceLogsEnabled()`), it wraps the core model invocation calls (see below) with logic to record interaction details (prompt, response, tokens, timestamps, etc.) to the `ModelInferenceLogsDatabase` via `prerna.engine.impl.model.workers.ModelEngineInferenceLogsWorker`.
*   **Provider Errors**:
    *   When the provider returns an error, the call fails with its status code, what the code means, and a reference, such as `Error code: 403. The model provider denied access. Reference: <id>`. The provider's own text is logged under `Model error <id>`. See [model provider errors](../platform_services/secret_settings.md#model-provider-errors).
*   **Model Usage Limits**:
    *   Every call goes through `prerna.engine.impl.model.ModelUsageRestrictionUtility`, which admits it against the [model usage limits](../model_usage_limits/README.md) that apply to the user, passes what is left to the Python client as `usage_ceiling`, and bills what the call used when it ends. See [enforcement](../model_usage_limits/enforcement.md).
*   **Abstract `*Call` Methods**:
    *   Defines protected abstract methods:
        *   `askCall(InputMessage inputMessage, Insight insight, String roomId, Map<String, Object> parameters)`
        *   `embeddingsCall(...)`
    *   Concrete subclasses implement these methods to interact with the provider or model execution environment. The public `askRoom` and `embeddings` methods apply the shared lifecycle around those calls. The older string-based `askCall` overload is deprecated.
*   **Model Metadata**:
    *   Resolves token limits from security-database model metadata, with legacy SMSS fallback when applicable, and exposes the resulting context window to callers.
    *   Applies configured input modalities, reasoning settings, and other model capabilities when preparing requests.

### Extending for a New Model Provider/Type

To create a new `MODEL` engine for a different provider or a new type of local model:

1.  **Implement `IModelEngine`**.
2.  **Extend `AbstractModelEngine`**: This provides the boilerplate for configuration, logging, and model usage limits.
3.  **Implement Core `*Call` Methods**:
    *   Implement the current `askCall` and `embeddingsCall` signatures, explicitly handling unsupported operations. Add optional multimodal or batch operations only when the provider supports them.
    *   Inside these methods:
        *   Initialize the specific API client for the model service (e.g., using REST clients, provider-specific SDKs).
        *   Retrieve necessary API keys or configurations from `this.smssProp`.
        *   Format the input parameters (question, context, task, hyperparameters) into the request structure expected by the model's API.
        *   Make the actual API call to the model service.
        *   Parse the response from the model service.
        *   Package the parsed response into the appropriate `prerna.engine.impl.model.responses.*ModelEngineResponse` object (e.g., `AskModelEngineResponse`, `EmbeddingsModelEngineResponse`), including details like the actual response content and token counts if available.
4.  **Define `ModelTypeEnum`**: If it's a new category of model, add a corresponding value to `prerna.engine.api.ModelTypeEnum`. The `getModelType()` method in your new engine should return this enum.
5.  **SMSS Configuration**: Define the necessary properties that users will need to set in the `.smss` file for your engine (e.g., API endpoint URL, API key property name, default model variant).
6.  **Verify Agent Compatibility**: For generation engines used by the harness, verify room history, tool-call IDs and results, configured modalities, context sizing, and cancellation/error handling. Register accurate model capabilities so an embedding-only engine is not selected for an agent run. The model pickers of chats, agents, and automations offer the models tagged `text-generation`, and a model created with the Text Generation capability gets that tag. A `DESKTOP_CLI` model gets the tag `desktop-cli` instead.

## Example Implementations

### `prerna.engine.impl.model.OpenAiEngine`

[OpenAiEngine](../../src/prerna/engine/impl/model/OpenAiEngine.java) extends [AbstractPythonModelEngine](../../src/prerna/engine/impl/model/AbstractPythonModelEngine.java). The shared Java implementation invokes a configured Python client; request formatting and provider SDK calls live in `py/genai_client`. `INIT_MODEL_ENGINE` initializes that client, using properties substituted from the engine configuration. Credentials, model names, endpoints, and supported operations depend on the selected client and template. See the [GenAI client documentation](../python_genai_client/README.md).

`OpenAiEngine` and [AzureOpenAiEngine](../../src/prerna/engine/impl/model/AzureOpenAiEngine.java) implement [IOpenAIDecisionsEngine](../../src/prerna/engine/api/IOpenAIDecisionsEngine.java) for the [`OpenAIDecisions` reactor](../how-to-guides/using_openai_decisions.md). Both run the call through [OpenAIDecisionsHelper](../../src/prerna/engine/impl/model/OpenAIDecisionsHelper.java), which checks the input, holds the call to the user's model usage limits, bills it, and records it in the inference logs.

An engine runs each call to its client with `AbstractPythonModelEngine.runClientCall`, which gives back the client's result and throws the usage limit refusal or the [provider error](../platform_services/secret_settings.md#model-provider-errors) a client gives in its place. The ask call returns the error response instead, for `AbstractModelEngine.askRoom` to throw, and keyword extraction runs a local model that raises when it fails. [PythonModelEngineClientCallsUnitTests](../../test/prerna/engine/impl/model/PythonModelEngineClientCallsUnitTests.java) fails when any other method of a Python model engine reads its client's output itself.

### `prerna.engine.impl.model.BedrockEngine`

[BedrockEngine](../../src/prerna/engine/impl/model/BedrockEngine.java) also extends `AbstractPythonModelEngine`. Its initialization template selects the Python provider client and passes the configured model, region, and credentials. Provider-specific request construction is handled by that client. See the [Bedrock client guide](../python_genai_client/text_generation/bedrock.md) and the existing Mantle configuration example below.

#### OpenAI models on Bedrock (Mantle)

AWS exposes OpenAI models on Bedrock through the OpenAI-compatible "Mantle" endpoint at `https://bedrock-mantle.<region>.api.aws/openai/v1`. The Java engine class is still `prerna.engine.impl.model.BedrockEngine` — the only difference is the `INIT_MODEL_ENGINE` template, which routes to `genai_client.OpenAiClient` with `provider='bedrock'` instead of `genai_client.AnthropicClient`.

The Python `OpenAiClient` wraps the standard OpenAI SDK with an httpx auth class that SigV4-signs each request. No separate Bedrock API key is required.

Credentials resolution follows the standard boto3 default chain when `AWS_ACCESS_KEY` / `AWS_SECRET_KEY` are omitted from the .smss: environment variables, `~/.aws/credentials`, AWS SSO, then EC2/ECS/Lambda instance role. Refreshable credentials (EC2 role, assumed role, SSO) auto-renew between requests, so the engine survives credential rotation without restart. `AWS_REGION` similarly falls back to the session's region (env var `AWS_REGION` / `AWS_DEFAULT_REGION` or EC2 instance metadata) if not set in the .smss.

*   **Example SMSS** (Responses API, `openai.gpt-5.4`):

    ```
    #Base Properties
    ENGINE_TYPE         prerna.engine.impl.model.BedrockEngine
    NAME                GPT 5.4 Bedrock
    MODEL_TYPE          BEDROCK
    PROVIDER            bedrock
    MODEL               openai.gpt-5.4
    AWS_REGION          us-east-2
    AWS_ACCESS_KEY      <access-key>
    AWS_SECRET_KEY      <secret-key>
    VAR_NAME            gpt54Model
    CHAT_TYPE           responses
    MAX_TOKENS          4096
    CONTEXT_WINDOW      400000

    INIT_MODEL_ENGINE   import genai_client;${VAR_NAME} = genai_client.OpenAiClient(is_azure=False, api_key='unused', model_name='${MODEL}', provider='${PROVIDER}', aws_region='${AWS_REGION}', aws_access_key='${AWS_ACCESS_KEY}', aws_secret_key='${AWS_SECRET_KEY}', chat_type='${CHAT_TYPE}', max_tokens=${MAX_TOKENS}, context_window=${CONTEXT_WINDOW})
    ```

*   **IAM prerequisites on the principal** (IAM user, EC2 role, or assumed role):
    *   `bedrock-mantle:CreateInference` on the relevant Mantle project resources.
    *   For `openai.gpt-5.4` specifically: an AWS Marketplace subscription to the OpenAI GPT-5.4 listing in the target region (subscribe via the AWS Marketplace console, or grant `aws-marketplace:CreateAgreementRequest` + `aws-marketplace:Subscribe` to let the principal auto-subscribe on first invoke).
    *   The principal does *not* need `bedrock:InvokeModel` for Mantle calls — Mantle is a separate IAM action namespace from the classic Bedrock runtime.

### `prerna.engine.impl.model.DesktopCliModelEngine`

[DesktopCliModelEngine](../../src/prerna/engine/impl/model/DesktopCliModelEngine.java) is a model each person answers with a program on their own computer: a command line program that is signed in to their own account, or a model that Ollama runs there. `MODEL_TYPE` `DESKTOP_CLI` selects it. SEMOSS keeps everything around the call: the room, the guardrails, the usage limits, the tools, and the logs. Only the answer comes from the computer, so chats and agent runs use this model as they use any other.

```properties
ENGINE_TYPE         prerna.engine.impl.model.DesktopCliModelEngine
MODEL_TYPE          DESKTOP_CLI
DESKTOP_CLI         claude
MODEL               claude-sonnet-5-6
```

| Property | Purpose |
| --- | --- |
| `DESKTOP_CLI` | The program that answers: `claude`, `codex` or `ollama` |
| `MODEL` | The model name the program knows, such as `claude-sonnet-5-6`, or `gemma4` for Ollama |
| `MODEL_BRAND` | The brand the catalog shows the model with. Without it, the brand of the program: `CLAUDE` for `claude`, `OPEN_AI` for `codex` and `OLLAMA` for `ollama` |
| `CONTEXT_WINDOW` | How much of a conversation the model reads, in tokens. For Ollama, the context length it runs the model with, which `ollama ps` shows, so that agent runs shorten a long conversation in time. The context window in the model's metadata is used first |
| `KEEP_CONVERSATION_HISTORY` | `true` unless set: each call carries the room's conversation, since the program starts fresh for every call |

`DESKTOP_CLI` leads to the class that asks the program. [DesktopProgram](../../src/prerna/engine/impl/model/desktop/DesktopProgram.java) lists the programs and is the one place where each is matched to its class:

| `DESKTOP_CLI` | Class | How it asks |
| --- | --- | --- |
| `claude` | [ClaudeRunner](../../src/prerna/engine/impl/model/desktop/ClaudeRunner.java) | Starts the `claude` command, through [AbstractCommandRunner](../../src/prerna/engine/impl/model/desktop/AbstractCommandRunner.java) |
| `codex` | [CodexRunner](../../src/prerna/engine/impl/model/desktop/CodexRunner.java) | Starts the `codex` command, through the same class |
| `ollama` | [OllamaRunner](../../src/prerna/engine/impl/model/desktop/OllamaRunner.java) | Sends an HTTP request to Ollama, which is already running |

All three are an [IDesktopRunner](../../src/prerna/engine/impl/model/desktop/IDesktopRunner.java), so nothing else in the engine depends on which program answers. A new program needs a runner and an entry in `DesktopProgram`.

The program runs in one of two places:

- **On the computer SEMOSS runs on**, with `DESKTOP_CLI_RUN_LOCALLY` set to `true` in `RDF_Map.prop`. This is for a server on the computer of the one person who uses it, such as a development setup: every answer is given with the account the program is signed in to there. The engine calls `IDesktopRunner.run` for each call, for chats, agent runs, and scheduled jobs. A command is found on the `PATH` or in the usual install folders, and `CLAUDE_CODE_CLI_PATH` and `CODEX_CLI_PATH` name another place. Ollama is called at `http://localhost:11434`, or where `OLLAMA_URL` says.
- **On each person's own computer**, which is the default. A client there answers the calls of its signed-in session, as described below. Two [sample clients](../development_guides/desktop_model_sample_client/README.md) are small ones to try and to read: a [simple one](../development_guides/desktop_model_sample_client/simple_client.py) and [one that streams](../development_guides/desktop_model_sample_client/streaming_client.py).

With a client, a model call becomes a step in the [DesktopStepRegistry](../../src/prerna/engine/impl/model/desktop/DesktopStepRegistry.java), and the thread that made the call waits for its answer:

1. [DesktopStepRequestWriter](../../src/prerna/engine/impl/model/desktop/DesktopStepRequestWriter.java) writes what the program is asked. For a command line program it is a system prompt with the instructions and the tools, the messages of the conversation with the images and PDF files the program reads, and the JSON schema of the answer when there are tools or the call has a `schema`. Ollama takes the conversation as it is, with the tools, the tool calls and their results.
2. A client of the same signed-in session polls for steps and starts the ones it answers. `IDesktopRunner.describeForClient` writes what it is given. A step belongs to the session its work was started from, and one client has it at a time.
3. The client runs the program with the program's own tools off, or sends the chat call to the Ollama on its computer. It sends the text while the program writes it, and the whole answer when the program is done.
4. [DesktopParsedAnswer](../../src/prerna/engine/impl/model/desktop/DesktopParsedAnswer.java) finds the message and the tool calls in the answer. SEMOSS runs the tools on the server, and their results are in the next step.

A step waits as long as a client of its session is open, for up to 15 minutes. It ends with a message for the person when no client is open, and right away when the chat or run is stopped. Work that has no signed-in session, such as a scheduled job, runs with a model of another type.

Wherever it runs, the program starts fresh for every call and keeps nothing, and the room holds the conversation. Each call carries the room's messages, so rooms never mix, and a room can go on with another model. The messages are sent one by one and read the same in every call, so the program finds the earlier ones in its prompt cache. A conversation that is longer than an Ollama model reads ends with a message that says so, and is never cut without notice.

The answer is streamed wherever the program runs. [DesktopAnswerStream](../../src/prerna/engine/impl/model/desktop/DesktopAnswerStream.java) takes the text as the program writes it and sends it on in the chunks every model streams, followed by the tool calls, the tokens, and the reason the model stopped. A command line program's answer that can call tools is JSON, and only its message is streamed as text. `claude` and Ollama write their answers in parts, and `codex` gives it whole when it is done. A call with the parameter `stream` set to `false` is not streamed.

A call with the parameter `schema`, a JSON schema given as an object or as its JSON text, gets an answer that is one JSON object, which is how a chat gets its follow-up suggestions. `claude` is given the schema with `--json-schema`, `codex` with `--output-schema`, and Ollama with the `format` of the chat call and in the prompt, where the models of its cloud read it. When the call also has tools, the schema describes the final answer, and the model reads it in the prompt. Text around the object is left out, and a model whose final answer holds no JSON object is asked once more.

List every field of an object in the schema's `required`, as `codex` takes only such a schema. A field that can stay empty has a type that allows null, such as `["string", "null"]`.

The token counts come from the program and go to the usage limits and logs like those of any model. The person's own account or computer pays for the call, so a cost is recorded only when the model's metadata lists a price for the serving provider `desktop_cli`.

A model created with this type is tagged `desktop-cli`, which is how a client that can answer steps finds it. The endpoints are in the [Monolith endpoint list](https://github.com/SEMOSS/Monolith/blob/dev/docs/endpoints.md#steps-answered-on-a-persons-computer).

### `prerna.engine.impl.model.EmbeddedModelEngine`

[EmbeddedModelEngine](../../src/prerna/engine/impl/model/EmbeddedModelEngine.java) uses the shared Python engine lifecycle and returns model type `EMBEDDED`. Configure its Python client through `INIT_MODEL_ENGINE`, including the model-specific loading and inference options that client accepts. The shared base handles process startup, the client variable, and Java/Python calls; see [Java–Python communication](../platform_services/java_python_communication.md).

### `prerna.engine.impl.model.TextEmbeddingsEngine`

[TextEmbeddingsEngine](../../src/prerna/engine/impl/model/TextEmbeddingsEngine.java) extends `AbstractRESTModelEngine`. It requires `ENDPOINT` and accepts `BATCH_SIZE` (default `32`). The engine sends batches of text as JSON containing `inputs` and `truncate: true`, then parses a list of embedding vectors. It does not support text generation and should not be selected as an agent's generation model.

### `prerna.engine.impl.model.RerankEngine`

[RerankEngine](../../src/prerna/engine/impl/model/RerankEngine.java) extends `AbstractPythonModelEngine` and implements `IRerankEngine`. `MODEL_TYPE` `RERANK` selects it for every provider, and `INIT_MODEL_ENGINE` makes the provider's client. It orders documents and does not chat or embed, so it should not be selected as an agent's generation model. See the [rerankers](../python_genai_client/rerankers_overview.md).

*   **Example SMSS** (Amazon Rerank on Bedrock):

    ```
    #Base Properties
    ENGINE_TYPE         prerna.engine.impl.model.RerankEngine
    NAME                Amazon Rerank
    MODEL_TYPE          RERANK
    MODEL               amazon.rerank-v1:0
    AWS_REGION          us-west-2
    AWS_ACCESS_KEY      <access-key>
    AWS_SECRET_KEY      <secret-key>
    VAR_NAME            rerankModel

    INIT_MODEL_ENGINE   import genai_client;${VAR_NAME} = genai_client.BedrockReranker(modelId='${MODEL}', access_key='${AWS_ACCESS_KEY}', secret_key='${AWS_SECRET_KEY}', region='${AWS_REGION}')
    ```
