---
name: mcp-playground-pages
description: Reference for passing Playground tool arguments into a published page, reading SDK context in React, returning legacy results, submitting RunAgent approvals, and understanding iframe bridge limitations.
---

# Playground page integration

Read the main `mcp` skill for tool discovery, SDK initialization, metadata generation, and direct calls. This reference covers values entering a page, user edits, completed results, and the return path.

## What opens the page

A Python tool can declare `resourceURI: "/#/mcp/summary"` in `@mcp_metadata`. Its generated `_meta.SMSS_MCP_UI` tells Playground which published page to load and whether to show it inline or in the sidebar. Add the owning MCP source to the room, or attach it to the selected agent workspace, so the model can discover the tool.

For an `ask` tool, the custom page can open before execution. For an automatic tool, the current host waits for a successful result before opening its custom result page; while it is running, the default view handles progress. A page opened from completed conversation history must render that result without repeating the operation.

## The request entering the iframe

On iframe load, Playground posts an object with this shape. These IDs are illustrative; preserve the real ones received from the host:

```json
{
  "type": "SMSS_INIT_TOOL",
  "tool": {
    "type": "MCP",
    "message": "<assistant-message-id>",
    "id": "<tool-call-id>",
    "name": "<model-facing-tool-name>",
    "original_name": "summarize_values",
    "roomId": "<room-id>",
    "parameters": { "values": [2, 3, 5] },
    "executedParameters": { "values": [2, 3, 5] }
  }
}
```

The SDK listener stores `event.data.tool` fields in `Env.TOOL`. Read that object in core SDK code or `tool` from `useInsight()` in React. No custom URL encoding is needed for the input values.

| Field | Page use |
| --- | --- |
| `parameters` | Proposed named arguments used to initialize the form |
| `executedParameters` | Latest argument values supplied by the host; prefer these when displaying a completed invocation |
| `tool_response` | Optional string containing a successful prior result; display it instead of executing again |
| `original_name` | Original function name for a direct call to the configured app |
| `name` | Model-facing alias; preserve for correlation rather than treating it as a display label |
| `id`, `message`, `roomId` | Correlation fields supplied by the host and copied into the response by the SDK |

The host currently sends `executedParameters` before execution too, so that field alone is not proof that the tool ran. The host only fills `tool_response` for a successful result. Its string can contain JSON, plain text, or a tool-specific result envelope. Do not assume it is already an object.

Validate `parameters` against the tool's schema before setting form state or executing code. For the numeric example:

```ts
import type { MCPToolRequest } from "@semoss/sdk";

export function readValues(tool: MCPToolRequest): number[] {
    const parameters = tool.executedParameters ?? tool.parameters;
    const values = parameters.values;
    if (!Array.isArray(values) || values.length === 0 ||
        !values.every((value) => typeof value === "number" && Number.isFinite(value))) {
        throw new Error("Expected a non-empty array of finite numbers");
    }
    return [...values];
}
```

Initialize editable fields once for the invocation identified by `roomId`, `message`, and `id`. Preserve the user's edits during unrelated renders and same-invocation metadata refreshes. Reset the form when that identity changes. Keep a pending flag/ref so double clicks cannot submit twice.

## Reading the context in React

This small preview uses the app's published SDK environment. Reuse an existing `InsightProvider` if the app already has one. Replace the preview with the app's own design-system form components for an interactive tool:

```tsx
import { InsightProvider, useInsight } from "@semoss/sdk/react";

function ToolPreview() {
    const { isInitialized, isAuthorized, isReady, error, tool } = useInsight();
    if (error) return <p role="alert">{error.message}</p>;
    if (!isInitialized) return <p>Loading...</p>;
    if (!isAuthorized) return <p>Sign in through the app's login flow.</p>;
    if (!isReady) return <p>Preparing the app...</p>;
    if (!tool) return <p>Open this page from a Playground tool call.</p>;

    const hasResult = typeof tool.tool_response === "string";
    return (
        <section aria-label="Tool details">
            <h2>{tool.original_name || tool.name}</h2>
            <pre>{JSON.stringify(tool.executedParameters ?? tool.parameters, null, 2)}</pre>
            {hasResult && <pre>{tool.tool_response}</pre>}
        </section>
    );
}

export function ToolApp() {
    return <InsightProvider><ToolPreview /></InsightProvider>;
}
```

This demonstrates the initial SDK context. The current provider does not subscribe to changes in `Env.TOOL`; see the late-message limitation below before relying on updates after mount. Treat a missing tool context as a real standalone/loading state, not as permission to execute with invented defaults.

When the request is available during initialization, the SDK normally binds the page's Insight to `tool.roomId`. `disableRoom: true` opts out. If context arrives later and the page needs room-bound work, explicitly bind the existing Insight with `setRoomForInsight(insightId, roomId)` after validating that request. Do not reinitialize the entire Insight in response to every host message.

## Legacy Playground: execute the tool from the page

Use this flow when the page owns execution for a legacy ask tool. After the user reviews the form, pass the final argument values to the backend. The convenience action also forwards the result to the host:

```ts
import { Env, type Insight } from "@semoss/sdk";

export async function runLegacySummary(insight: Insight, editedValues: number[]) {
    if (!insight.isReady) throw new Error("Insight is not ready");
    const tool = Env.TOOL;
    if (!tool) throw new Error("No Playground tool context");
    if (typeof tool.tool_response === "string") return tool.tool_response;
    if (tool.original_name !== "summarize_values") throw new Error("Unexpected tool");
    const { output } = await insight.actions.runMCPTool(
        tool.original_name,
        { values: editedValues },
    );
    return output;
}
```

Wire this to the user's submit action after input validation. It assumes the Insight is associated with the tool's owning app. It completes the current iframe invocation automatically, so it is suitable for its final call. Intermediate calls, calls to another owner, and calls requiring business-result validation before sending success should use the explicit `RunMCPTool` pattern in the main guide, followed by one manual response.

Keep one live invocation per embedded page. The response action reads the current `Env.TOOL` at send time; replacing the page's context while a call is pending can correlate its result with the wrong invocation. Do not navigate to another tool within that iframe during submission.

## Legacy Playground: return a page-owned result

Use this when the page has already computed the result, collected a selection, or finished an explicitly scoped backend call. Do not call the backend again just to report that result:

```ts
import { Env, type Insight } from "@semoss/sdk";

export function completeLegacyPage(
    insight: Insight,
    result: unknown,
    executedParameters: Record<string, unknown>,
) {
    if (!Env.TOOL || typeof window === "undefined" || window.parent === window) {
        throw new Error("This completion requires a Playground iframe");
    }
    const response = typeof result === "string" ? result : JSON.stringify(result);
    if (response === undefined) throw new Error("Provide a serializable result");
    insight.actions.sendMCPResponseToRoom(response, "success", executedParameters);
}
```

Pass the actual edited values as `executedParameters`; they make the recorded invocation and reopened form reflect what the user submitted. For a legacy failure, send a useful error string with status `error`; for user cancellation, use `cancelled`. The default status is `success`. `paused` remains in the SDK type for compatibility, but the host treats it as cancellation; do not use it to keep a form open.

`sendMCPResponseToRoom` sends a browser message. It does not execute Python, persist room records directly, resume a run directly, or await a host acknowledgement. It throws when no tool context exists. Display “Submitted to Playground” rather than claiming the server saved or completed it solely because this method returned. In React, awaiting the wrapped action still does not wait for host persistence.

## RunAgent: submit approval arguments, let the backend execute

For a pending RunAgent tool, Playground owns the `actionId`. Its message handler resolves that action from the incoming tool-call ID and forwards a decision through `AgentStore`. The custom page should send the final arguments when the user approves:

```ts
import { Env, type Insight } from "@semoss/sdk";

export function approvePendingTool(insight: Insight, values: number[]) {
    if (!Env.TOOL) throw new Error("No Playground tool context");
    // Only for a pending RunAgent approval page: the host executes the tool.
    insight.actions.sendMCPResponseToRoom("", "success", { values });
}

export function rejectPendingTool(insight: Insight) {
    if (!Env.TOOL) throw new Error("No Playground tool context");
    insight.actions.sendMCPResponseToRoom("", "cancelled", {});
}
```

Do not execute `runMCPTool` before this approval. Otherwise it can run once in the page and once again when the host approves the pending backend action. The host compares `executedParameters` with the pending arguments to choose approval or edit.

In this pending-action branch, the current host ignores `response` and treats every status other than `cancelled`/legacy `paused` as submission. In particular, an `error` status is not a rejection here. Keep validation failures in the page; send cancellation only when the user rejects the action. This bridge cannot currently return a page-computed replacement result for an arbitrary pending agent tool.

For actual answer submission (`respond`, such as structured user input), the host/run owner must use `agent.decide(action, "respond", answers)` or the raw decision API. The default Playground user-input card supports that route. The generic iframe response does not carry an action ID or an explicit decision kind.

Choose the integration mode explicitly when building the page. The SDK request type alone does not distinguish a legacy ask from a pending RunAgent approval, and the current SDK listener does not retain the host's `_meta`. A page meant to support both needs a verified host contract for that distinction; do not infer it from an empty result or an alias string.

## A complete example round trip

For `summarize_values` with `{ "values": [2, 3, 5] }`:

1. Generate the tool catalog and publish the page at `/#/mcp/summary`.
2. Attach the owner to the Playground room/agent and request this tool.
3. Read the proposed numbers from `tool.parameters`; display an editable form.
4. If the user changes the numbers to `[2, 3, 7]`, validate and submit those numbers.
5. In legacy ask mode, execute once with the legacy helper. In RunAgent approval mode, send the arguments to the host and let the backend execute once.
6. The example function's expected JSON result is `{ "count": 3, "total": 12, "mean": 4.0 }`. Confirm the actual backend result before presenting it as verified.
7. Reopening the successful invocation displays `tool_response` and its final arguments without another execution.

## Current bridge limits

- **Late context and updates:** Playground sends context on iframe load and again when its tool state changes. `Env.update` mutates a plain object; `InsightProvider` reads it during renders but does not subscribe to host messages. A late request or completed result can therefore remain invisible until another render. Apps needing live updates should own a message subscription and React state, install the listener before iframe load/initialization can race it, update state explicitly, and remove the listener on unmount. Do not claim `useInsight().tool` is a live message stream.
- **Metadata:** `MCPToolRequest` declares optional `_meta` and the host sends it, but the current SDK listener copies only selected fields and drops `_meta`. Do not rely on `tool._meta` to determine execution mode. Additional page/host integration is needed if that metadata is essential.
- **Trust boundary:** The current SDK listener accepts the message type without validating origin/source, and the response action posts to `"*"`. Use the existing trusted platform embedding context. A new host or custom listener must define and validate the allowed origin, parent window, payload shape, room, and invocation. Adding a listener alone does not harden the SDK's existing global listener.
- **Completion acknowledgement:** There is no promise linking `postMessage` to a persisted tool result. Inspect the host's final tool state and backend records when testing delivery; do not retry a side-effecting backend tool merely because UI acknowledgement was absent.
- **Approvals:** Pending agent actions use the backend decision path, while ordinary legacy tools use result recording. The generic iframe bridge currently submits arguments for pending actions; it does not provide a general `respond` channel.

These are documentation of current behavior, not claims that the SDK or Playground has been changed by this skill.
