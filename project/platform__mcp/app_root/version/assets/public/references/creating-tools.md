---
name: mcp-creating-tools
description: Create and maintain platform MCP tools from Python functions, Pixel/reactors, engines, room-scoped tools, Blocks notebook cells, Playwright recordings, or remote MCP servers. Covers source layout, schemas, metadata, permissions, generation, merging, deletion, and verification.
---

# Creating and maintaining MCP tools

This is the authoring reference for the `mcp` skill. Use the main guide for SDK calls and `references/playground-pages.md` for published tool pages. All IDs, reactor names, package names, and remote endpoints in the examples must come from the actual target project or engine.

## Choose the source and scope

| Source | Generator/configuration | Where the tools live |
| --- | --- | --- |
| Python functions in an app or engine | `MakePythonMCP` | Owner's `assets/mcp/py_mcp.json` |
| Existing Pixel/reactor operations exposed by an app | `MakePixelMCP` | App's `assets/mcp/pixel_mcp.json` |
| Standard or selected operations for an engine | `MakeEngineMCP` | Engine's `assets/mcp/pixel_mcp.json` |
| Named reactors available to one room | `MakeRoomPixelMCP` | Room's `mcp/pixel_mcp.json` |
| Default engine tools for an engine workbench room | `MakeDefaultRoomToolsForEngine` | Bound room's `mcp/pixel_mcp.json` |
| One saved notebook cell in a Blocks app | `MakeNotebookCellMCP` | App's Python driver and `mcp/py_mcp.json` |
| Saved Playwright recordings | `MakePlaywrightMCP` / `MakeRoomPlaywrightMCP` | Project's or room's `mcp/pixel_mcp.json` |
| An existing external MCP server | `SetRemoteMCP` | Project connection configuration; tools come from the remote server |

Project and engine generation is a persistent change. The project/engine Python, Pixel, engine, notebook-cell, and project Playwright generators write assets and can commit generated changes into the owner's repository and synchronize them to the cluster. Run them in the intended owner context. Room generators write room assets and do not create a project commit.

## Design a callable contract

Give each tool one clear task and a stable, descriptive name. Explain what it does, when it is useful, what each input means, units and limits, and whether it changes data. Return a bounded, serializable result that callers can validate. Keep a name/signature stable once apps or saved conversations depend on it; plan compatibility when changing it.

Choose `auto` for work that can execute without a review form, `ask` when the user should review arguments first, and `disabled` when the orchestrator should not select it. These are orchestration modes. Enforce permissions and input constraints in the implementation; direct tool execution does not become an approval request merely because the catalog says `ask`.

For a backend-only tool, omit the custom page route. For an interactive or result page, declare UI metadata, create that route, and publish the app. Decide whether the page returns a legacy result or submits an agent approval before implementing its submit handler.

## Python: source layout and discovery

Use this layout relative to the owning app/engine's assets folder:

```text
py/
  mcp_driver.py       public tool entry functions
  analysis_helpers.py
mcp/
  py_mcp.json         generated catalog
```

The current generator prefers `py/mcp_driver.py` and falls back to legacy `py/smss_driver.py` when the preferred file is absent. Use the preferred filename for new code.

Discovery reads the driver's top-level synchronous `def` declarations whose names do not start with `_`. A decorator configures metadata; it is not the only discovery condition. Undecorated public functions can also become tools. Keep internal helpers in another module or prefix their driver functions with `_`. Class methods, nested functions, and `async def` are not discovered by this generator; expose a supported top-level wrapper.

The generator may import the driver to inspect decorators. Keep imports and module initialization free of writes, remote calls, expensive computation, and dependence on per-execution paths. Import `smss_get_runtime_var` at module level, then read values inside each tool call. Load the `python` skill for managed runtime behavior and cached imports.

### A complete file-reading tool

This example uses only the standard Python library and platform helpers. The path is relative to the current managed execution folder, not an arbitrary server path:

```python
import csv
import json
from itertools import islice
from pathlib import Path
from smssutil import mcp_metadata, smss_get_runtime_var

@mcp_metadata({
    "execution": "auto",
    "loadingMessage": "Reading CSV preview...",
    "displayLocation": "inline",
})
def preview_csv(file_path: str, row_limit: int) -> str:
    """Read a bounded preview of a CSV file in the active execution folder.

    Args:
        file_path (str): Relative path to an existing UTF-8 CSV file.
        row_limit (int): Maximum rows to return, from 1 through 100.
    """
    if type(row_limit) is not int or not 1 <= row_limit <= 100:
        raise ValueError("row_limit must be an integer from 1 through 100")
    if not isinstance(file_path, str) or not file_path or Path(file_path).is_absolute():
        raise ValueError("Provide a relative CSV file path")
    root_value = smss_get_runtime_var("ROOT")
    if not root_value:
        raise RuntimeError("ROOT is unavailable for this execution")
    root = Path(root_value).resolve()
    source = (root / file_path).resolve()
    if not source.is_relative_to(root) or not source.is_file():
        raise ValueError("The CSV must be an existing file inside the execution folder")
    with source.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        rows = list(islice(reader, row_limit + 1))
        columns = reader.fieldnames or []
    return json.dumps({
        "columns": columns,
        "rows": rows[:row_limit],
        "has_more": len(rows) > row_limit,
    })
```

The extra row tells the caller whether this is a truncated preview; it does not claim a whole-file count. If the tool should read the active app's assets instead, resolve `APP_ROOT` inside the function and validate that context rather than retaining a path from an earlier call.

### What the Python schema generator actually supports

| Python authoring choice | Current generated contract |
| --- | --- |
| `str`, `bool` | JSON string or boolean |
| `int`, `float` | Both map to JSON `number`; validate integrality in the function when required |
| `list[str]`, `list[float]`, nested supported lists | Array with inferred item schema |
| `dict[...]` | Object, without a detailed schema for its keys |
| `Optional[T]`, `Union[...]`, `T \| None`, advanced/custom annotations | Partial inference or fallback; do not assume nullable/union semantics are preserved |
| Python default argument | Still included in generated `required`; a Python default does not make the MCP input optional |
| `*args`, `**kwargs`, keyword-only or positional-only parameters | Not represented by the ordinary argument scan; use simple named positional-or-keyword parameters |
| Return annotation | Does not currently produce an `outputSchema` |

Provide Google-style `Args:` documentation using `parameter (type): description`; the generator uses that for property descriptions. Missing parameter docs produce a fallback description. Add explicit runtime validation for allowed values, required object keys, ranges, and result sizes. Always inspect the generated `inputSchema` before wiring a form or asking a model to use the tool.

### Generate, inspect, and call

For a project owner:

```pixel
MakePythonMCP(project=["<project-id>"], comment=["add: CSV preview tool"]);
GetMCPTools(project=["<project-id>"]);
RunMCPTool(project=["<project-id>"], function=["preview_csv"], paramValues=[{"file_path":"data/example.csv","row_limit":10}]);
```

For a non-project owner, supply `engine=["<engine-id>"]` instead. The generator requires edit access and can enable MCP access for that engine. Explicitly identify the owner when context is ambiguous. `MakePythonMCP` describes existing code; its accepted `model` parameter does not currently turn arbitrary code or `.ipynb` cells into a tool.

## Metadata: Python and Pixel use different input shapes

Python uses short decorator keys:

```python
from smssutil import mcp_metadata

review_metadata = {
    "execution": "ask",
    "resourceURI": "/#/mcp/review",
    "displayLocation": "sidebar",
    "loadingMessage": "Preparing review...",
}
```

Apply this mapping with `@mcp_metadata(...)`; prefer a literal mapping in the decorator when the generator may need its AST fallback. Python defaults to `ask` when execution is omitted or not recognized as `auto`/`disabled`. The Pixel generator's fallback is `auto`, so declare the intended mode instead of assuming the defaults match.

Pixel generators receive `mcpMetadata`, a list aligned by position with the `reactor` list. Each entry uses the generated metadata keys:

```json
{
  "SMSS_MCP_EXECUTION": "ask",
  "SMSS_MCP_UI": {
    "resourceURI": "/#/mcp/review",
    "displayLocation": "sidebar",
    "loadingMessage": "Preparing review..."
  }
}
```

Supply exactly one metadata map per explicitly named reactor. The nested UI object matters: use `"SMSS_MCP_UI": {}` even for backend-only engine metadata overrides, because the current engine generator expects that map when additional metadata is provided. Do not pass Python's short `execution` key directly as Pixel `mcpMetadata`.

## Pixel/reactor tools in an app

Expose an existing reactor by its actual installed name:

```pixel
MakePixelMCP(
  project=["<project-id>"],
  reactor=["<installed-reactor-name>"],
  mcpMetadata=[{
    "SMSS_MCP_EXECUTION":"ask",
    "SMSS_MCP_UI":{"resourceURI":"/#/mcp/review","displayLocation":"sidebar"}
  }],
  comment=["add: review tool"]
);
```

Named reactors resolve through the current Insight's reactor factory. Use the intended app context so custom project reactors are loaded. A `project` argument chooses the catalog destination; do not rely on it to silently repair an unrelated Insight context.

Other supported modes:

```pixel
MakePixelMCP(project=["<project-id>"]);
MakePixelMCP(project=["<project-id>"], package=["<actual.java.package>"]);
```

With neither `reactor` nor `package`, the generator scans the project's compiled reactors. Scanning includes reactors that return non-null `getMcpToolMetadata()`. A package filters that scan to its prefix/subpackages. Explicit reactor names can be combined with a package scan; keep metadata aligned only with the explicit names. Scans can trigger compilation when the project reactor cache is empty.

For a custom Java reactor, define `keysToGet`, `keyRequired`, useful `getReactorDescription()` / `getDescriptionForKey(...)` text, correct property types through the reactor's MCP schema contract, and a valid `NounMetadata` result. Implement `getMcpToolMetadata()` to opt into scans. Its Java map uses flat string keys such as `SMSS_MCP_EXECUTION`, `resourceURI`, `displayLocation`, and `loadingMessage`; `asMcpTool()` builds the nested JSON metadata. Compile/load the reactor before discovery and verify its generated schema with `GetMCPTools`.

Explicit `mcpMetadata` overrides the reactor's own metadata. The generated catalog records `SMSS_FUNCTION_NAME` for the actual reactor. Use the returned tool name when calling it; collision handling can give it a name different from the reactor's simple name.

## Engine tools

Generate the standard tool set for a chosen engine:

```pixel
MakeEngineMCP(engine=["<engine-id>"]);
GetMCPTools(engine=["<engine-id>"]);
```

The current defaults cover model calls; function-engine execution; storage listing, transfer, and deletion; vector listing, querying, embeddings, deletion, and download; and database structure with SQL or SPARQL where supported. Some defaults mutate data. Inspect the resulting set and execution modes before attaching it to an agent.

To choose a smaller set, pass `reactor=[...]` and optional matching `mcpMetadata=[...]`. The engine generator pins the reactor's engine/type argument with an enum and default equal to the selected engine ID. A custom reactor must expose the expected engine/type property; unrelated reactors can fail generation. Function-engine tools can be reshaped around that engine's own name, description, and parameter contract.

This operation requires engine edit permission, can set `MCP_ENABLED`, writes `mcp/pixel_mcp.json`, and commits/synchronizes generated assets. Generating defaults is a full refresh of this generator's tools; generating a named subset preserves other existing tools.

## Room-scoped tools

For explicitly chosen reactors available to one room:

```pixel
MakeRoomPixelMCP(roomId=["<room-id>"], reactor=["<installed-reactor-name>"]);
```

The reactor list is required. Rooms have no project reactor set to scan. An explicit `roomId` is resolved and bound before writing; omitted `roomId` uses the calling Insight's existing folder/context, so ensure that it is already bound to the intended room. This writes that room's `mcp/pixel_mcp.json`, with no project commit.

The complete list passed to `MakeRoomPixelMCP` becomes the set owned by that generator in the room. Repeating it with a shorter list removes its previously generated tools that are no longer named. It preserves tools from other generators, subject to same-name replacement.

For engine-workbench defaults, first bind the Insight to the intended room, then call:

```pixel
MakeDefaultRoomToolsForEngine(engine=["<engine-id>"]);
```

This requires view access to the engine and an already bound room. The resulting tools are filtered by the user's edit permission and pinned to that engine. The call refreshes this generator's room-owned set; it is not an append-only way to accumulate different engines' default sets. It returns a boolean, not a catalog object.

Room tools are routed through owner `__room__` plus the real `roomId`, as shown in the main guide. Do not call `GetMCPTools(project=["__room__"])`; the sentinel is not a cataloged project. Inspect the room's generated file and its loaded toolbox instead.

## Blocks notebook cells

```pixel
MakeNotebookCellMCP(project=["<blocks-project-id>"], cellId=["<saved-cell-id>"]);
```

This supports `BLOCKS` projects only. It transforms one saved cell into a function in `py/mcp_driver.py` and adds its tool definition to `mcp/py_mcp.json`, recording the original `notebook_cell_id`. Existing output for that cell is removed before regeneration. It requires project edit access; optional `model` names an accessible model used by the transformation. Inspect the actual generated function and schema before relying on it.

It does not expose arbitrary cells in a NOTEBOOK app's `public/main.ipynb`. For a normal notebook app, author a supported top-level Python tool explicitly and use `MakePythonMCP`; keep the user's analysis in its notebook unless they request a different arrangement. `MakePythonMCP` no longer performs the old automatic Blocks-notebook transformation.

## Playwright recordings

For supported recordings already saved through the platform's browser tooling:

```pixel
MakePlaywrightMCP(project=["<project-id>"]);
MakeRoomPlaywrightMCP(roomId=["<room-id>"]);
```

These turn recording JSON files into replay tools in the relevant `mcp/pixel_mcp.json`. Input fields come from recorded TYPE steps; inspect the generated schema, including its nested `paramValues`, pinned recording filename, and project/room scope. Both refresh their own complete recording-derived tool sets while preserving other generators' tools. The project version requires edit access and commits generated changes; the room version writes room assets.

Use valid platform recordings rather than inventing an arbitrary Playwright JSON format. The current room generator catches an explicit room-binding failure and can continue using the Insight's existing folder. Bind and verify the intended room first; a successful generation response alone does not prove the requested room was used.

## Remote MCP servers

Connect an existing project to an external MCP server through its owner settings or the supported reactor:

```pixel
SetRemoteMCP(project=["<project-id>"], mcpEndpoint=["https://mcp.example.com/mcp"]);
GetMCPTools(project=["<project-id>"]);
```

Use the user's actual endpoint. This requires project ownership and stores the connection in project configuration, surviving restarts. `mcpAuthScheme` and `mcpAuthToken` are optional; a supplied token uses Bearer by default when the scheme is blank. Configure credentials through the supported owner workflow, not in generated frontend source, tool descriptions, or examples containing real secrets.

The remote connection takes the place of the project's local MCP source. Setting `mcpEndpoint` to an empty string disconnects it, clears the stored auth settings, and falls back to local tools. The change resets the project's cached MCP handler and synchronizes configuration. It does not create a new remote server or copy its tool implementation into the app. Verify discovery and a known call after configuration; accepting the URL is not proof that the server is reachable or compatible.

The SDK still calls the local project/engine owner as described in the main guide. The backend handles the remote MCP transport; browser code should not reconstruct its authentication or call the remote endpoint directly.

## Results, errors, and media

For ordinary Python tools, return a JSON string with a documented shape or intentional plain text. Convert DataFrames, NumPy values, paths, and dates to supported JSON values before serialization. A return annotation does not validate the result. Raise meaningful errors for failed operations; a JSON object such as `{"success":false}` still needs explicit handling by its consumer because the convenience SDK helper does not interpret it as transport failure.

For platform text/image results, use `smssutil.mcp_response`, `mcp_text_part`, and `mcp_image_part`. `mcp_image_part` accepts existing room-relative image paths, or one of `base64_data` / `image_bytes` with `mime_type`; binary inputs are staged under the active runtime root. The helpers validate paths and produce the expected response format. Do not invent a generic image envelope or embed arbitrary server filesystem paths in the tool result. Load `python` for runtime context and `exports` for downloadable files.

Return the information the model and page need without claiming unfinished work succeeded. Tool retries and restored UI can repeat requests, so design state-changing implementations around the application's existing idempotency/transaction contract where needed.

## Regeneration, merging, renaming, and deletion

Generated tools carry `_meta.SMSS_MCP_GENERATOR`. Full refreshes prune stale entries owned by that generator while retaining other generators' tools and hand-authored entries. A newly generated tool with the same name wins over the existing same-name entry, even if another generator wrote it. Avoid collisions rather than treating the ownership marker as a namespace.

| Operation | Refresh behavior |
| --- | --- |
| `MakePythonMCP` | Full refresh of its driver's discovered functions |
| `MakePixelMCP` with no filters | Full refresh of its scanned reactor tools |
| `MakePixelMCP` with names/packages | Partial refresh; tools outside that subset remain |
| `MakeEngineMCP` defaults | Full refresh of that engine generator's set |
| `MakeEngineMCP` with reactor names | Partial refresh |
| `MakeRoomPixelMCP` | Passed names are the full set for this generator in that room |
| Project/room Playwright generators | Full refresh of the recordings they own |

Old unstamped entries are preserved during regeneration unless replaced by name. Removing a function and regenerating does not guarantee every historical hand-authored/unstamped definition disappears. Inspect the resulting catalog instead of deleting the entire JSON file and losing unrelated tools.

To inspect or explicitly remove a Python function from an owner:

```pixel
GetFunctionsInMCPDriver(project=["<project-id>"]);
DeleteFunctionsInMCPDriver(project=["<project-id>"], functionName=["<function-name>"]);
```

Deletion changes both driver source and its Python catalog. It requires edit permission and reports per-file success; inspect those results. Use it only when removal is intended. It is not a cache-refresh command. For code updates that keep the contract, use the Python skill's import-cache guidance; for contract/metadata changes, regenerate and reload the room's tool catalog as well.

## Verify the finished tool

1. Confirm the actual owner, source function/reactor/recording, and intended room or project scope.
2. Generate and inspect the exact tool name, description, input schema, required inputs, owner metadata, execution mode, and optional route.
3. Run one known input in the right Insight context. Check both successful results and invalid-input behavior; inspect business errors inside the payload too.
4. Attach the intended MCP source to the room/agent and verify model discovery. Regeneration alone does not select it for every room.
5. For a custom page, test parameter prefill, edited arguments, cancellation, completion, and reopening completed results without executing again.
6. Verify that regeneration preserved unrelated tools and that committed/generated files match the intended changes.

The examples describe local implementation contracts, not a claim that any project generator or remote endpoint was executed against the user's deployment. Source references are the named reactors under `src/prerna/reactor/agent/mcp`, the Playwright generators, `PixelMCPToolBuilder`, `MCPUtility`, `AbstractReactor.asMcpTool`, and `py/smssutil.py`.
