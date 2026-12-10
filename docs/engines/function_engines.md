# `FUNCTION` Engines

Function engines in SEMOSS provide a powerful way to encapsulate custom logic, external API calls, or even other SEMOSS operations (like Reactors) as well-defined, callable functions. These are particularly useful for extending SEMOSS's capabilities, integrating with third-party services, and for use in advanced AI workflows, such as function calling with Large Language Models (LLMs). Function engines typically extend `prerna.engine.impl.function.AbstractFunctionEngine` and implement `prerna.engine.api.IFunctionEngine`.

## Core Concepts for Function Engines

### `prerna.engine.api.IFunctionEngine` Interface

This interface defines the contract for all function engines:

*   `execute(Map<String, Object> parameterValues)`: This is the primary method to invoke the function. It takes a map where keys are parameter names and values are the arguments for those parameters. The method returns an `Object` which is the result of the function's execution.
*   `getFunctionName()`: Returns the unique name of the function this engine represents.
*   `getFunctionDescription()`: Returns a human-readable description of what the function does.
*   `getParameters()`: Returns a `List<FunctionParameter>` objects. Each `FunctionParameter` (from `prerna.engine.impl.function.FunctionParameter`) describes an expected input parameter, including its name, type (e.g., "string", "number", "boolean", "object", "array"), and description.
*   `getRequiredParameters()`: Returns a `List<String>` of parameter names that are mandatory for the function execution.
*   `getFunctionDefintionJson()`: Generates a `org.json.JSONObject` that describes the function's signature (name, description, parameters, and required parameters) in a format often compatible with OpenAI's function/tool specification. This allows LLMs to understand how to call the function.
*   `buildOpenAIFunctionEngineToolMap()`: Returns a `Map<String, Object>` specifically structured for OpenAI's "tool" (function calling) definition.
*   `buildBedrockToolSpec()`: Returns a `Map<String, Object>` structured for AWS Bedrock's tool specification.

### `prerna.engine.impl.function.AbstractFunctionEngine` Class

This abstract class provides a base for concrete function engine implementations.

*   **Metadata Loading**: Its primary responsibility is to load the function's metadata (name, description, parameters, and required parameters) from the engine's SMSS properties file during the `open()` method.
    *   `FUNCTION_NAME`: Property key for the function's name.
    *   `FUNCTION_DESCRIPTION`: Property key for the description.
    *   `FUNCTION_PARAMETERS`: Property key for a JSON string that defines the list of `FunctionParameter` objects (each having `name`, `type`, `description`).
    *   `FUNCTION_REQUIRED_PARAMETERS`: Property key for a JSON string array listing the names of mandatory parameters.
*   **SMSS Configuration**: It expects the function's signature and any other necessary configurations to be defined within the `.smss` file.
*   **Secrets Integration**: Like other abstract engines, it integrates with `SecretsFactory` to load sensitive configurations if needed.

### Extending for a New Function Source

To create a new `FUNCTION` engine:

1.  **Implement `IFunctionEngine`**.
2.  **Extend `AbstractFunctionEngine`**: This is highly recommended to leverage the standardized loading of function metadata from SMSS properties.
3.  **Implement `execute(Map<String, Object> parameterValues)`**: This is the core method where the actual logic of your function resides.
    *   Retrieve and validate input parameters from the `parameterValues` map based on the definitions loaded from SMSS.
    *   Perform the function's action. This could involve:
        *   Calling an external REST API using an HTTP client.
        *   Executing a local script (e.g., Python, R) via `PyTranslator` or `RJavaTranslator`.
        *   Invoking other Java methods or SEMOSS Reactors.
        *   Performing complex calculations or data transformations.
    *   Return the result of the function as an `Object`. This result will be wrapped in `NounMetadata` by the calling Pixel/Reactor.
4.  **Define SMSS Properties**: In the `.smss` file for your new function engine:
    *   Specify `ENGINE_CLASS` as your new engine's class name.
    *   Define `FUNCTION_NAME`, `FUNCTION_DESCRIPTION`.
    *   Define `FUNCTION_PARAMETERS` as a JSON string representing a list of objects, where each object has "name", "type" (e.g., "string", "number", "object", "array", "boolean"), and "description" keys.
    *   Define `FUNCTION_REQUIRED_PARAMETERS` as a JSON string array of required parameter names.
    *   Add any other custom properties your engine needs for its operation (e.g., API endpoints, script paths, default values).
5.  **Define `FunctionTypeEnum`**: Add a new value to `prerna.engine.api.FunctionTypeEnum` for your new function type if it represents a distinct category.

## Example Implementations

### `prerna.engine.impl.function.LocalPythonFunctionEngine`
*   **Purpose**: Enables the execution of specific functions within local Python scripts, making them callable as SEMOSS function engines.
*   **Implementation Highlights**:
    *   The `execute()` method typically uses `prerna.ds.py.PyTranslator` to construct and send a Python command to the Python TCP server. This command would import the specified script and call the target function with the provided parameters.
    *   It handles the translation of input parameters from the Java `Map` to a format suitable for the Python function and translates the Python function's return value back to a Java `Object`.
*   **SMSS Configuration**:
    *   `PYTHON_SCRIPT_PATH`: The file system path to the `.py` script.
    *   `PYTHON_FUNCTION_NAME`: The name of the function to call within the Python script.
    *   `FUNCTION_NAME`, `FUNCTION_DESCRIPTION`, `FUNCTION_PARAMETERS`, `FUNCTION_REQUIRED_PARAMETERS` defining the function's signature as seen by SEMOSS.
    *   `TIMEOUT_SECONDS` (optional): how many seconds a call waits for the function, 24 hours by default and at most. A call that runs past it fails with `TIMEOUT_MESSAGE` (optional) or a default message, and the Python process keeps running.
    *   May also include Python environment details if not globally managed.

### `prerna.engine.impl.function.RESTFunctionEngine`
*   **Purpose**: One reusable REST call. The engine holds *where* the call goes, *how it signs in*, and *what it sends* (method, path, query, headers, body), with `{{placeholders}}` that become the call's parameters. The same engine can be used by the **API Request** automation node, by the `function.execute` node, and by an agent as a tool; each caller only supplies the parameter values.
*   **Implementation Highlights**:
    *   `HttpRequestTemplate` parses and validates the call and renders it for one set of values. Path and query values are percent-encoded, header values cannot contain line breaks, and in a JSON body a placeholder inside quotes inserts escaped text while a bare placeholder inserts a typed value.
    *   Query, header and form-body values are **rows** (`name`, `value`, `enabled`, `description`), as in Bruno or Postman. A disabled row is kept but never sent, and its placeholders are not parameters. A name can repeat in the query. The older plain-object form (`{"name": "value"}`) is still read.
    *   `HttpCallRunner` sends it safely: the call cannot leave the base URL's host, internal addresses are never called (checked on the resolved IP) unless an administrator lists the host in `ALLOWED_INTERNAL_HOSTS`, redirects are not followed, and the response body is capped (1 MB from an automation node, 100 KB from `execute()` for agents). Every HTTP status is returned as a result; only a call that gets no response throws.
    *   `execute()` returns `{status, headers, body, truncated, durationMs}`. Subtype is `REST`; create one with `CreateFunctionEngine` and `FUNCTION_TYPE=REST`, change one with `UpdateRestFunctionEngine` (owner or admin).
    *   **Engines created before templates existed** (`URL`, `HEADERS`, `CONTENT_TYPE`, no `BASE_URL`) still run on the code they always ran on, so nothing about them changes until someone saves them: every argument given goes in the query for GET and HEAD and in the JSON or form body for PUT and POST, the response body comes back as text, a status outside 2xx throws, redirects are followed and the usual URL allow and block lists apply. `GetRestFunctionEngineInfo` shows them in the new shape (`legacy: true`) for the editor; their credential headers (`Authorization`, anything the platform treats as a secret by name) come back with an empty value and `masked: true`. Saving one in the editor replaces the old settings with the new ones, after which it follows the rules above.
*   **SMSS Configuration**:
    *   `BASE_URL` (required): `http(s)://host[/base/path]`, no credentials, query string or fragment.
    *   `AUTH_TYPE`: `none` (default), `bearer`, `basic`, or `api_key`; `AUTH_VALUE`: the secret (a sensitive key, concealed when settings are shown); `AUTH_USERNAME` (basic); `AUTH_HEADER_NAME` (api_key, default `X-Api-Key`).
    *   `HTTP_METHOD` (GET default; GET, POST, PUT, PATCH, DELETE, HEAD, OPTIONS), `REQUEST_PATH` (starts with `/`, may use `{{name}}`), `REQUEST_QUERY` and `REQUEST_HEADERS` (JSON lists of rows; credential headers are rejected), `BODY_TYPE` (`none`, `json`, `form`, `raw`), `REQUEST_BODY` (for `form`, a JSON list of rows), `TIMEOUT_SECONDS` (1 to 120, default 30).
    *   `FUNCTION_PARAMETERS` (optional types and descriptions for the placeholders), `PARAMETER_DEFAULTS` (a JSON object; a parameter without a default is required), plus `FUNCTION_NAME` and `FUNCTION_DESCRIPTION`, which agents see.
    *   Global setting `ALLOWED_INTERNAL_HOSTS` (comma-separated host names): internal hosts a REST engine may call. Empty by default, so internal addresses are blocked.
*   **Safety**: `GetRestFunctionEngineInfo` returns the call's template, parameters, base URL and auth type, never a secret. `UpdateRestFunctionEngine` is owner or admin only, and a stored secret is kept only when the auth type is unchanged. A saved engine is tried with `ExecuteFunctionEngine`, as any function is.

### `prerna.engine.impl.function.AbstractReactorFunctionEngine`
*   **Purpose**: An interesting meta-engine that can wrap an existing SEMOSS Reactor, exposing its functionality as if it were a standard function engine.
*   **Implementation Highlights**:
    *   The `execute()` method would internally instantiate and invoke the specified Reactor, passing the function parameters as nouns to the Reactor.
    *   It translates the `NounMetadata` returned by the Reactor into a simple `Object` to fit the `IFunctionEngine.execute()` signature.
*   **SMSS Configuration**:
    *   `REACTOR_CLASS_NAME`: The fully qualified class name of the SEMOSS Reactor to wrap.
    *   `FUNCTION_NAME`, `FUNCTION_DESCRIPTION`, `FUNCTION_PARAMETERS` (mapping to the Reactor's expected nouns), `FUNCTION_REQUIRED_PARAMETERS`.

## Functions and agent tools

Function engines are one source of executable integrations; native agent tools and project/MCP tools can also expose operations without being function engines. The harness resolves tool schemas and execution policy, while each resource operation enforces its access requirements. A skill can document an integration without automatically attaching or authorizing it.

Use [IFunctionEngine](../../src/prerna/engine/api/IFunctionEngine.java) and the [function implementations](../../src/prerna/engine/impl/function/) for current signatures and configuration. See [the harness tool flow](../agents/semoss_harness.md#tools-and-execution-policy) and [local function examples](../../docker-compose-examples/engines/functions/README.md).
