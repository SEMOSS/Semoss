---
name: mcp
description: Use when creating or calling platform MCP tools, invoking tools with @semoss/sdk, configuring a tool's custom page, passing Playground arguments into that page, returning page results, or handling agent approvals. Covers Python, Pixel/reactor, engine, room, Blocks-cell, Playwright, and remote tool creation; schemas, metadata, catalog updates, SDK contracts, and the Playground iframe bridge. Load app-bootstrap for app initialization, python for managed Python, and agent-run for complete agent lifecycles.
---

# MCP tools, SDK calls, and Playground pages

An MCP tool has a discoverable name, input schema, owning project or engine, execution mode, and optional UI metadata. An app page is the browser UI for that tool; opening the page does not itself mean the backend function has run.

This guide describes the current platform implementation. Read [Creating and maintaining tools](references/creating-tools.md) for Python, Pixel/reactor, engine, room, Blocks-cell, Playwright, and remote MCP authoring. Read [Playground page integration](references/playground-pages.md) when building an embedded page. Load `app-bootstrap` for the complete Insight/authentication lifecycle and `python` for Python runtime paths and imports. Use `smss_get_runtime_var()` for runtime paths inside Python functions.

## Choose the operation

| Intent | API | Who executes or completes the tool? |
| --- | --- | --- |
| Call a tool in the app associated with your Insight | `insight.actions.runMCPTool(name, parameters)` | Executes on the backend; also sends a response to the parent when `Env.TOOL` exists |
| Call a tool in another project/engine, a room tool, or an intermediate tool without completing the embedded page | `insight.actions.run(...)` with `RunMCPTool(...)` | Executes on the backend; no automatic iframe response |
| Return a result already computed by a page in the legacy Playground flow | `actions.sendMCPResponseToRoom(result, status, executedParameters)` | Posts the existing result to the host; does not execute a backend tool |
| Approve/edit a paused RunAgent tool from its custom page | Send the edited arguments through the host bridge; see the page guide | The host resolves the pending action and the backend executes once |
| Resolve a paused agent action from an application that owns the run | `agent.decide(...)` or `decideAgentRunAction(...)` | The backend applies the decision and resumes the run when its pending decisions are satisfied |
| Display an already completed tool | Read `tool.tool_response` | Rendering only; do not run the tool again |

`runMCPTool` is an Insight action, not a top-level SDK export. The supported response method is `sendMCPResponseToRoom`; there is no `sendMCPResponseToPlayground` action. The platform SDK uses Pixel for these calls; it does not expect a hand-written JSON-RPC `tools/call` envelope here.

## Initialize one Insight and preserve its scope

Core APIs come from `@semoss/sdk`; React providers/hooks come from `@semoss/sdk/react`. Use the existing application Insight/provider. Do not create a new Insight for each button click.

```ts
import { Insight } from "@semoss/sdk";

export async function openToolApp(appId: string): Promise<Insight> {
    const insight = new Insight();
    await insight.initialize({ app: appId });
    if (!insight.isReady) {
        const error = insight.error ?? new Error("Authenticate and initialize the app first");
        await insight.destroy();
        throw error;
    }
    return insight;
}
```

Use the actual app ID from the host/project configuration. A published page's injected `Env.APP`, when present, overrides the `app` initialization option. Use an explicitly scoped Pixel call for another owner instead of changing global environment values. Configure the backend and login through `app-bootstrap`; do not put access keys in a published browser bundle.

The owner of a core Insight should `await insight.destroy()` when finished. `InsightProvider` owns cleanup by default. When attaching to an Insight owned by another component, agree on cleanup ownership before enabling destruction on unmount.

All examples below require a ready Insight. `actions.run` sends its Insight ID automatically; when using the lower-level `runPixel`, pass `insight.insightId` explicitly. A missing ID can create a separate, contextless Insight.

## Discover the tool before calling it

Read `GetMCPTools` for the exact name, input schema, and metadata. Do not infer a tool signature from its label or guess a project/engine ID.

```ts
import type { Insight } from "@semoss/sdk";

type ToolDefinition = {
    name: string;
    description?: string;
    inputSchema?: {
        type?: string;
        properties?: Record<string, unknown>;
        required?: string[];
    };
    _meta?: Record<string, unknown>;
};

export async function listTools(insight: Insight, ownerId: string) {
    if (!insight.isReady) throw new Error("Insight is not ready");
    const { pixelReturn } = await insight.actions.run<[{ tools?: ToolDefinition[] }]>(
        `GetMCPTools(engine=${JSON.stringify([ownerId])});`,
    );
    const tools = pixelReturn[0]?.output?.tools;
    return Array.isArray(tools) ? tools : [];
}
```

`project=[...]` is also accepted for a project owner. The output is an object with `tools`, not a bare array. An owner without MCP tools may return an empty object. The current discovery reactor checks edit access; direct execution checks view access. A discovery permission failure does not establish that every callable tool is unavailable.

Keep these identifiers separate:

| Value | Meaning |
| --- | --- |
| Project/engine ID | Owns the tool implementation and catalog |
| Tool name | Exact callable name from the catalog |
| `tool.original_name` | Original function name delivered to an embedded page |
| `tool.name` | Model-facing name; can be prefixed or aliased |
| `tool.id` | One invocation's tool-call ID; not a function name or owner ID |
| `tool.message` | Assistant message containing that call; not the user's text |
| `tool.roomId` | Conversation containing the invocation; not an Insight ID |
| `actionId` | Backend decision record for a paused agent tool; not a tool-call ID |

At the host/catalog layer, `SMSS_ENGINE_ID` is the canonical owner key and `SMSS_PROJECT_ID` is a legacy fallback. Room tools use the reserved owner `__room__`; it is not a project to look up in the catalog.

## Call a tool through the SDK

For the Insight's configured app:

```ts
import type { Insight } from "@semoss/sdk";

export async function summarizeValues(insight: Insight, values: number[]) {
    if (!insight.isReady) throw new Error("Insight is not ready");
    const { output } = await insight.actions.runMCPTool("summarize_values", { values });
    return output;
}
```

Pass a named argument object matching `inputSchema`. Preserve numbers, booleans, arrays, and objects; do not stringify the argument object before passing it to this action. Convert and validate form strings at the UI boundary. Use trusted catalog names, since this convenience helper directly embeds the function name in its Pixel expression.

The return value is `{ output: string }`. Non-string backend output is JSON-stringified by the SDK. A Python function returning `json.dumps(...)` normally produces JSON text; other tools may return plain text or an MCP result containing `content`, `structuredContent`, or `isError`. Parse only according to that tool's contract and validate the resulting value before rendering or treating it as success.

The helper checks for an `MCP_TOOL_EXECUTION` operation but does not validate the business result or inspect a nested `isError`. When `Env.TOOL` is set, it automatically sends the output to the host with status `success` and the supplied parameters. Do not send a second success response. If you need to inspect the result before completion, make multiple intermediate calls, or target a different owner, use the explicit call below instead.

Catch transport/Pixel failures and show them in the page. A successful helper return proves the backend call returned; it does not acknowledge that the parent saved the result. Failure to post to the parent is logged by the helper and does not reject its returned output.

## Explicit project, engine, and room calls

This helper is application code, not an SDK export. It returns the raw output without automatically notifying Playground:

```ts
import type { Insight } from "@semoss/sdk";

export async function callOwnedTool(
    insight: Insight,
    ownerId: string,
    name: string,
    parameters: Record<string, unknown>,
    roomId?: string,
): Promise<unknown> {
    if (!insight.isReady) throw new Error("Insight is not ready");
    if (ownerId === "__room__" && !roomId) throw new Error("Room tools need a room ID");
    const room = roomId ? `, roomId=${JSON.stringify(roomId)}` : "";
    const { pixelReturn } = await insight.actions.run<[unknown]>(
        `RunMCPTool(engine=${JSON.stringify([ownerId])}, ` +
        `function=${JSON.stringify([name])}, ` +
        `paramValues=[${JSON.stringify(parameters)}]${room});`,
    );
    const result = pixelReturn[0];
    if (!result?.operationType?.includes("MCP_TOOL_EXECUTION")) {
        throw new Error("Expected an MCP tool result");
    }
    return result.output;
}
```

`engine` accepts an engine or project owner; `project` is an alias. The Pixel key is `paramValues`, containing one map, not `parameters` or positional arguments. Serialize values with `JSON.stringify` instead of concatenating user input into quoted Pixel strings.

For a room tool, pass `__room__` and its real `roomId`. When using a model-facing alias, include the originating `roomId` so the backend can resolve that room's alias map. Prefer the catalog/original function name when calling a known owner directly; do not strip prefixes yourself. The convenience `runMCPTool` action does not provide a room-ID or owner override.

An `execution: "ask"` catalog setting controls orchestration. A direct `RunMCPTool` call still executes the implementation; it is not an approval request. Use the pending-action API for an existing agent approval.

## Expose a Python tool and its page

In the owning app's `py/mcp_driver.py`, define a top-level, typed function. This complete example computes a small result; replace the implementation with the actual task:

```python
import json
from smssutil import mcp_metadata

@mcp_metadata({
    "execution": "ask",
    "loadingMessage": "Summarizing values...",
    "displayLocation": "sidebar",
    "resourceURI": "/#/mcp/summary",
})
def summarize_values(values: list[float]) -> str:
    """Return the count, total, and mean of a non-empty list of numbers.

    Args:
        values (list[float]): Numbers to summarize, in their original order.
    """
    if not values:
        raise ValueError("Provide at least one value")
    total = sum(values)
    return json.dumps({"count": len(values), "total": total, "mean": total / len(values)})
```

Generate the catalog in the correct project context:

```pixel
MakePythonMCP(project=["<actual-project-id>"]);
GetMCPTools(project=["<actual-project-id>"]);
```

These placeholders must be replaced with the user's actual project ID. Generation requires edit permission. Inspect the generated `inputSchema` and `_meta`; do not assume Python defaults or type annotations translated exactly as intended. Regenerate after changing names, parameters, descriptions, or decorator metadata. Do not hand-edit `mcp/py_mcp.json` as the source of truth. The `python` skill covers runtime helpers and clearing stale app imports.

The [authoring reference](references/creating-tools.md) covers the full Python discovery/schema rules, Pixel metadata shape, each generator's parameters, scope and permissions, and how to update or remove tools. Calling a tool uses the same SDK APIs regardless of whether its implementation is Python, Pixel, or a configured remote MCP.

| Authored metadata | Generated meaning |
| --- | --- |
| `execution: "auto"` | Orchestrator runs it automatically; an optional custom result page can open after success |
| `execution: "ask"` | Interactive execution/approval; the page can receive proposed arguments before execution |
| `execution: "disabled"` | Disabled execution mode; do not treat this as a replacement for authorization |
| `resourceURI: "/#/mcp/summary"` | Route to the tool page in the published app |
| `displayLocation: "inline"` or `"sidebar"` | Where Playground renders the tool UI |
| `displayLocation: "hidden"` | Hidden presentation; does not grant permissions or change the function's arguments |
| `loadingMessage` | Progress text for the tool |

The generator places execution in `_meta.SMSS_MCP_EXECUTION` and UI settings in `_meta.SMSS_MCP_UI`. The route must actually exist in the app. Build/publish the UI using the `build-and-publish` skill; generating MCP metadata does not publish a web page.

For a code app, Playground currently resolves that route as `${Env.MODULE}/public_home/<owner-id>/portals` plus `resourceURI`. A resource beginning `/#/` is a hash-router route; query strings and path parameters are your router's responsibility. Tool arguments arrive through the message bridge, not automatically as URL parameters. Blocks tools use the platform's Blocks viewer route. `system://<package>/<path>` is reserved for UIs shipped with the platform; it is not the normal route for a user-built app. `component://<library>/<view>?<params>` names one of the chat's own views, drawn in the page from the call's arguments and result rather than loaded as a page; the playground provides the `mail` views (`list`, `message`, `compose`) and the `calendar` views (`agenda`, `event`, `event-edit`, `availability`), which the Microsoft and Google mail and calendar reactors declare, with the account as `provider`.

## Passing data between Playground and a page

The full payload and React examples are in [Playground page integration](references/playground-pages.md). The sequence is:

1. Playground receives a tool call with named arguments and resolves the tool's UI metadata.
2. It loads the page in an iframe and posts `SMSS_INIT_TOOL` with the tool-call identity, parameters, room ID, and any completed result.
3. Importing the SDK installs the message listener. The SDK stores the request in `Env.TOOL`; React exposes it as `useInsight().tool`.
4. The page validates inputs, initializes its form from the parameters, and either displays the completed result, returns a page-owned result, or submits arguments for execution/approval.
5. The response action posts `SMSS_EXEC_TOOL` to the parent with the original invocation identity and the final parameters.
6. The host records the legacy tool result or resolves the agent's pending action. The model can then continue using the tool result.

One invocation should have one completion owner. A mount effect is not a safe place for a side-effecting tool call: remounts, restored conversations, and parameter updates can repeat it. Use an explicit user action for an interactive tool, and prevent duplicate submissions while it is pending.

## Agent approvals

The authoritative state is the pending action owned by the agent run. An app that owns an `AgentStore` can resolve the exact action supplied by the backend:

```ts
import type { AgentStore, PendingAgentAction } from "@semoss/sdk";

export async function approveTool(
    agent: AgentStore,
    action: PendingAgentAction,
    editedParameters: Record<string, unknown>,
) {
    return agent.decide(action, "submit", editedParameters);
}
```

`submit` maps unchanged arguments to `approve` and changed arguments to `edit`. Use `reject` to decline. Use `respond` for a tool that expects a supplied answer rather than execution, such as structured user input. The lower-level `decideAgentRunAction` accepts `approve`, `edit`, `reject`, or `respond`; it does not accept `submit`. Load `agent-run` and the SDK's packaged `sdk-chat` guide when implementing the surrounding run lifecycle.

An iframe does not receive an `actionId` in the current `MCPToolRequest`. Let Playground resolve its pending action, as described in the page guide. Do not substitute `tool.id` for an action ID or execute a tool locally before approving the same backend action.

## Troubleshooting

| Symptom | Check |
| --- | --- |
| Tool not listed | Correct owner, edit permission for discovery, regenerated catalog, and room's attached MCP sources |
| Blank/wrong page | Published UI, actual route, `resourceURI`, owner type, and active app ID |
| Page opens without form values | Wait for `SMSS_INIT_TOOL`; read `parameters`, not URL search parameters; see late-message limitation in the page guide |
| Wrong argument types | Match `inputSchema`; convert form strings to numbers/booleans/arrays before submitting |
| Original function cannot be found | Use its original/catalog name; include `roomId` for a room alias |
| Tool runs twice | Remove mount execution; do not combine automatic helper completion with manual completion, or execute before agent approval |
| Model never receives the page result | Correct response action, live `Env.TOOL`, iframe host, original call identity, and host's actual completion state |
| Updated Python still looks old | Regenerate metadata when the contract changed; follow the Python skill's `smss_clear_app_imports()` guidance for cached code |
| Successful transport but failed business result | Inspect the tool's output contract, including error fields and MCP `isError`; the convenience helper does not do this |

Verify with one known input and an observable backend execution count. Test standalone mode, legacy ask, automatic-result display, and RunAgent approval separately when supported by the app. Reopen a completed conversation and confirm that displaying the page does not execute the tool again.

## Maintenance and verification boundary

Contracts were checked against `semoss-ui`'s `libs/sdk/src/stores/insight/insight.store.ts`, `types.ts`, `listener.ts`, React `Insight.context.tsx`, Playground `tools-view.tsx`, `room-content.tsx`, and `stores/message/agent-harness.ts`; and the backend's `RunMCPToolReactor`, `GetMCPToolsReactor`, `MakePythonMCPReactor`, `MCPUtility`, and `py/smssutil.py`. See the page guide for current bridge limitations. Source checks and mocked tests do not prove a deployed page or live model completed an integration.
