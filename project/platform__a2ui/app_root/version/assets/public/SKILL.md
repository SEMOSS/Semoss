---
name: a2ui
description: Reference for detailed A2UI 1.0 schemas and examples for Input Forms (ShowUI) and Visual Summaries (RenderUI).
---

# A2UI 1.0 Generative Interfaces in SEMOSS

Use **`ShowUI`** when you need an explicit choice or structured response. The Input Form opens in the chat and the turn pauses until the user submits or dismisses it.
Use **`RenderUI`** for comparative tables, dashboards, and other structured visuals. The Summary opens beside the chat and the run continues.
Use ordinary Markdown text for answers that need no visual structure or form input.

Both tools accept `(title, messages)` using **A2UI 1.0 JSON** and catalog `urn:semoss:a2ui:1`. Never pass HTML, JSX, scripts, A2A payloads, or any function not listed under Functions below.

## Protocol & Design Rules

- **Native tool calls only:** Always invoke `ShowUI` or `RenderUI` via a native tool/function call passing parameters `title` and `messages`. NEVER write raw `{"name":"RenderUI",...}` or raw A2UI JSON directly into your assistant text message.
- **Lead with `Heading`:** Start visual displays with `Heading` (`eyebrow`, `text`, `subtitle`), not a manual stack of separate `Text` components or redundant surface titles.
- **Pick components that fit the task:**
  - KPI strip -> `Grid` (`columns: 2..4`) of `Stat` cards (concise numeric/short `value`, optional `delta` + `trend`, short `caption`), instead of manually building `Card` + `Column` + `Text` + `Badge`.
  - Side-by-side comparison -> `ComparisonTable` (`title`, `options`, `rows: [{feature, values}]`). Use four to six decision-relevant rows, and use `highlight` only when a supplied criterion supports it.
  - Tabular records -> `Table` (`title`, `columns`, `rows`, optional `highlight`) placed directly inside `Column` or `Tabs`—do NOT wrap a `Table` or `ComparisonTable` inside an outer `Card`.
  - Key note / takeaway -> `Callout` (`title`, `text`).
  - Reserve `Card` for interactive forms/controls or genuinely distinct multi-line summary blocks inside a `Grid`/`Row`.
- Every component also accepts `weight` (a flex-grow number) and inputs accept `@checks` (`required`, `regex`, `length`, `numeric`, `email`, combined with `and`/`or`/`not`).
- Supply the complete interface in one call as an ordered array of A2UI 1.0 messages leaving **1 active surface**.
- Give every component a unique `id`. Component IDs must match `[A-Za-z_][A-Za-z0-9_]{0,127}` and form one tree rooted at `"root"`. Use underscores in IDs such as `submit_button`.
- Limits: **<= 32 messages**, **<= 128 components**, **<= 16 depth**, **<= 64 KiB JSON**, `title` **<= 200 chars**.

## Supported Components (`urn:semoss:a2ui:1`)

| Component | Key Properties | Notes |
| --- | --- | --- |
| `Heading` | `text`, optional `eyebrow`, `subtitle`, `level`: `h1`\|`h2`\|`h3` | Clean header stack for dashboards & comparisons |
| `Text` | `text`, optional `variant`: `h1`..`h5`, `body`, `caption` | Literal copy (no Markdown) |
| `Grid` | `children`: `string[]`, optional `columns`: `1`..`4`, `gap`: `xs`\|`sm`\|`md`\|`lg` | Equal-width responsive grid (ideal for `Stat` cards) |
| `Row` / `Column` | `children`: `string[]`, optional `justify`, `align`, `gap`: `xs`\|`sm`\|`md`\|`lg` | Flex layout; `Row` equal-widths direct `Card`/`Stat` children |
| `Stat` | `label`, `value`, optional `delta`, `trend`: `up`\|`down`\|`neutral`, `caption` | Compact KPI card with trend badge & tabular numerals |
| `ComparisonTable` | `options`: `string[]`, `rows`: `{feature, values[]}`[], optional `title`, `highlight`, `highlightBadge` | Side-by-side matrix with optional highlighted column |
| `Table` | `columns`: `{key, label, align?}`[], `rows`: `Record[]`, optional `title`, `highlight`, `highlightBadge` | Structured data table with wrapped cells |
| `Callout` | `text`, optional `title`, `tone`: `default`\|`destructive` | Highlighted rule of thumb / takeaway |
| `Tabs` | `tabs`: `Array<{ title, child: string }>` | Accessible tabbed sections |
| `List` | `children`: `string[]`, optional `direction`, `align` | Vertical/horizontal list |
| `Card` | `child`: component ID | Compact padded panel (`p-4`) |
| `Divider` | optional `axis`: `horizontal` \| `vertical` | Hairline separator |
| `Badge` | `label`, optional `variant`: `default`\|`secondary`\|`destructive`\|`outline` | Small pill tag |
| `Button` | `child` (a `Text` ID), optional `variant`: `primary`\|`default`\|`borderless`, `action` | `action` is `{"event":{"name":...,"context":{...}}}` or `{"functionCall":{"@call":"openUrl","args":{"url":...}}}`; `ShowUI` requires at least 1 `Button` with `action.event` |
| `TextField` | `label`, `value`: `{"@path":...}`, `placeholder?`, `variant`: `shortText`\|`longText`\|`number` | Text / multiline / numeric input |
| `CheckBox` | `label`, `value`: `{"@path":...}` (boolean) | Boolean toggle checkbox |
| `ChoicePicker` | `label`, `options`, `value`: `{"@path":...}` (`string[]`), `variant`, optional `displayStyle`: `chips`, `filterable` | `<=6` radio group; `>6` Select dropdown; `multipleSelection` checkboxes; `chips` shows toggle chips |
| `Slider` | `label`, `value`: `{"@path":...}` (number), `max`, `min?`, `steps?` | Range slider |
| `DateTimeInput` | `label`, `value`: `{"@path":...}`, `enableDate`, `enableTime`, optional `min`, `max` | `YYYY-MM-DD`, `HH:mm`, or ISO 8601 `YYYY-MM-DDTHH:mm[:ss][Z\|+hh:mm]` |
| `Image` | `url`, optional `description`, `fit`, `variant` | Embedded `data:` images and `/` paths show at once; remote `https` images stay hidden until the reader presses "Show media" |
| `Video` / `AudioPlayer` | `url`, optional `description` | Same media rule as `Image`; never autoplay |
| `Icon` | `name` (a named icon such as `mail`, `search`, `check`) | No raw SVG |
| `Modal` | `trigger`: component ID, `content`: component ID | The trigger opens a dialog showing the content |

## Lists from data

`Row`, `Column`, `List`, and `Grid` accept `children: {"path":"/items","componentId":"item_row"}` instead of an id array. The component `item_row` is repeated for each entry of the array at `/items` (at most 200). Inside it, `@path` values without a leading `/` read the entry (`{"@path":"name"}`), and `{"@call":"@index"}` gives its position. Inputs inside a list may bind such relative paths.

## Functions

Use `{"@call":"name","args":{...}}` wherever a value is expected: `formatString` (`${/path}` interpolation), `formatNumber`, `formatCurrency`, `formatDate`, `pluralize`, plus the validators and `and`, `or`, `not`. `openUrl` is only valid as a Button `action.functionCall` and only for `https:`, `http:`, `mailto:`, `tel:`, or `/` paths. Any other function name is rejected.

## Results

When the reader presses a Button with `action.event`, the tool result is `{"version":"1.0","action":{name, surfaceId, sourceComponentId, timestamp, context}}`. A form must send its values: give the Button's `action.event` a `context` that binds each input, e.g. `"context":{"name":{"@path":"/name"}}` (or set `sendDataModel`). Collect values through those `context` bindings. Set `"sendDataModel": true` on `createSurface` only if you need the whole data model: it then arrives as `metadata.a2uiRendererDataModel` = `{"version":"1.0","surfaces":{"<surfaceId>": {...}}}`.

## Example (`RenderUI` Comparison / Dashboard Pattern)

```json
{
  "title": "LangChain vs CrewAI",
  "messages": [
    {
      "version": "1.0",
      "createSurface": {
        "surfaceId": "framework-benchmark",
        "catalogId": "urn:semoss:a2ui:1",
        "components": [
          {"id": "root", "component": "Column", "children": ["hdr", "stats", "matrix"]},
          {"id": "hdr", "component": "Heading", "eyebrow": "Framework Benchmark", "text": "LangChain (+LangGraph) vs CrewAI", "subtitle": "Coordination model, ecosystem breadth, and production readiness."},
          {"id": "stats", "component": "Grid", "columns": 2, "children": ["s_lc", "s_cr"]},
          {"id": "s_lc", "component": "Stat", "label": "LangChain / LangGraph", "value": "Stateful Graphs", "delta": "Control & ecosystem", "trend": "up", "caption": "Fine-grained state, Python + JS/TS, LangSmith observability."},
          {"id": "s_cr", "component": "Stat", "label": "CrewAI", "value": "Role Agents", "delta": "Speed & simplicity", "trend": "up", "caption": "Fast multi-agent prototyping with roles, tasks, and crews."},
          {"id": "matrix", "component": "ComparisonTable", "title": "Direct Feature Comparison", "options": ["LangChain / LangGraph", "CrewAI"], "highlight": "CrewAI", "highlightBadge": "Fastest Setup", "rows": [{"feature": "Primary Abstraction", "values": ["Chains, Runnables, Graphs", "Agents, Tasks, Crews"]}, {"feature": "Languages", "values": ["Python, JS/TS", "Python"]}]}
        ]
      }
    }
  ]
}
```

## Example (`ShowUI` Input Form)

```json
{
  "title": "Add a triage note",
  "messages": [
    {
      "version": "1.0",
      "createSurface": {
        "surfaceId": "triage",
        "catalogId": "urn:semoss:a2ui:1",
        "dataModel": {"notes": ""},
        "components": [
          {"id": "root", "component": "Column", "children": ["notes", "submit_button"]},
          {"id": "notes", "component": "TextField", "label": "Notes", "variant": "longText", "value": {"@path": "/notes"}},
          {"id": "submit_button", "component": "Button", "child": "submit_text", "action": {"event": {"name": "submit", "context": {"notes": {"@path": "/notes"}}}}},
          {"id": "submit_text", "component": "Text", "text": "Submit"}
        ]
      }
    }
  ]
}
```
