# The SEMOSS Agent Harness

The native harness, registered as `semoss`, executes an agent request using SEMOSS rooms, model engines, tools, and resource permissions. It is the default when `RunAgent` omits `harnessType` or passes a blank value.

[SemossAgentHarness](../../src/prerna/reactor/agent/runtime/SemossAgentHarness.java) implements [IAgentHarness](../../src/prerna/reactor/agent/IAgentHarness.java). [AgentRunner](../../src/prerna/reactor/agent/AgentRunner.java) resolves the execution context first; [AgentRunService](../../src/prerna/reactor/agent/run/AgentRunService.java) and its worker own scheduling and durable status.

## What happens during a run

1. **Resolve context.** Load the room's context, authorize the agent workspace, select and authorize the model, resolve the file target, load configuration, and stage attached skills.
2. **Prepare the harness.** Apply default-tool policy, collect explicit and room/workspace tools, expose eligible subagent tools, and compose the system prompt.
3. **Call the model.** Send the user turn through `Room.ask(...)` with model context and tool schemas. Supported current-turn media is included in this initial request.
4. **Execute tools.** Dispatch requested tools, record results, and continue the model. Tool batches can run concurrently; consumers should not assume model-listed tool order guarantees serialized effects.
5. **Pause when needed.** Persist approval-required actions and yield `INPUT_REQUIRED` rather than keeping a tool waiting indefinitely on an HTTP request.
6. **Finish or continue.** A response without more tool calls ends the loop unless configured reflection requests another pass. Cancellation, errors, and limits also end execution.
7. **Persist and clean up.** Tag room messages with the run, report the outcome, run lifecycle cleanup, restore temporary room options, and synchronize configured target assets.

Approval resumption continues from the recorded tool results without adding the original user command a second time. See [run lifecycle](agent_runs.md).

## Prompt composition

The native harness builds a prompt from these sources:

- Platform behavior from [SemossHarnessPrompts](../../src/prerna/reactor/agent/runtime/SemossHarnessPrompts.java).
- Delegation instructions for the subagent tools actually exposed to the run.
- Available skill names, descriptions, and paths discovered in the working directory, unless a toolbox replaces the built-in tools (see [Tools and execution policy](#tools-and-execution-policy)).
- The agent's own files, when it has any (see [Agent files](#agent-files)).
- Resolved agent context: working-directory instructions, workspace/room authored instructions, and selected-engine context when applicable.
- Runtime context, including identifiers and the execution target.
- Specialized workflow instructions when configured, such as the presentation workflow.

The working-directory loader checks `AGENTS.md`, then `CLAUDE.md`, **in that exact directory**. It does not search parent directories. The first readable supported file is used, with a 100 KiB limit. See [AgentsMdLoader](../../src/prerna/reactor/agent/runtime/AgentsMdLoader.java).

Workspace `system_prompt` supplies the authored agent instructions. Nonblank room `instructions` append when `overrideSystemPrompt=false`; true or omitted retains replacement behavior for that authored layer. Neither mode removes the native harness instructions or the skill catalog. The current workbench sends the flag explicitly; see [workbench selection](workbench-default-agents.md#selection-and-saved-conversations).

The available-skills block contains summaries, not every skill's full contents. `LoadSkill` retrieves the relevant instructions and references when needed.

## Optional current time

For the Semoss harness, `AgentConfig.includeCurrentTime` controls server-clock data
in `AgentLoopState.runtimeContext()`. It defaults to true for every
`SYSTEM__COLLABORATION` room and false for other rooms. A boolean
`room.options.runtimeContext.includeCurrentTime` overrides the agent's
`CONFIG_JSON.runtime_context.include_current_time`, which overrides that default.
For example, merge `{"runtimeContext":{"includeCurrentTime":false}}` into a room's
options to disable it, or use true to enable it in an ordinary room. These are
configuration flags, not model parameters; the existing room-options API accepts
them without a frontend change.

The note contains server UTC time, offset-bearing local time, the local date with
year, weekday and timezone. Collaboration resolves the saved profile timezone,
then the authenticated user's timezone, then UTC. Other rooms use the authenticated
user's timezone, then UTC. Profile lookup is read-only and does not create a row.
The timezone is resolved once per run; the clock is captured when generating each
tail note, including initial calls, tool continuations, reflections and resumed
runs. Follow-ups resolve it again. Older messages remain unchanged. The changing
clock is never added to the system prompt, preserving its prefix for caching.

Brain classification runs outside this conversation loop. Both chat and Jev
classification payloads include `currentTime` with `nowUtc`, `localDateTime`,
`today`, `weekday` and `timeZone`. Jev receives structured evaluation state and
retains source-message `at` timestamps; chat receives JSON input. Neither adapter
depends on a room clock note. The batch resolves the owner timezone once and
captures time for each classification. Classifier versions are `chat-v2` and
`jev-v2` to distinguish the new input contract. Score ranges and existing Work
policy are unchanged; old cards are not automatically reclassified.

## Tools and execution policy

[PlatformAgentTools](../../src/prerna/reactor/agent/runtime/PlatformAgentTools.java) resolves the default tool provider and applies workspace policy. [PlatformAgentToolHandlers](../../src/prerna/reactor/agent/runtime/PlatformAgentToolHandlers.java) defines native tool schemas and handlers.

| Tool group | Examples | Notes |
| --- | --- | --- |
| File operations | `ReadFile`, `WriteFile`, `EditFile`, `MultiEdit`, `MoveFile`, `DeleteFile` | Paths resolve within the working target; tool policy can protect configured paths |
| File discovery | `ListDirectory`, `GlobFiles`, `GrepFiles` | Operate on the working target; a pattern that starts with `**/` also finds the files at the top of the folder searched |
| Agent files | `CopyAgentFile` | Copies one of the agent's own files into the working target; offered only when the agent has files |
| Task state | `TodoRead`, `TodoWrite` | Track the agent's task list |
| Skill discovery and loading | `ListSkill`, `LoadSkill` | Load instructions and supporting files on demand |
| Managed code | `ExecutePythonCode`, `ExecuteNodeCode` | Availability depends on runtime settings; state lasts while the worker remains alive |
| Shell operations | `BashCommand` | Optional restricted command handler; consult its current schema and allowlist |
| Resource integrations | Workspace/room MCP tools | Run against configured engines and projects with the caller's access |
| Delegation | Spawn, check, wait, and named subagent tools | Subject to workspace policy and run-tree limits |

### Agent files

An agent's own files are the files in the `public` assets folder of its project, the folder a user with only view access to the agent may read. A run reads them in place and never writes them:

- `ReadFile`, `ListDirectory`, `GlobFiles` and `GrepFiles` take a path that starts with `agent:/`, such as `agent:/guide.pdf`, and name the files they find the same way.
- Every tool that writes refuses an `agent:/` path. `CopyAgentFile` copies a file into the working target, where it can be changed. Shell and managed code see only the working target, so a file is copied before code uses it.
- The prompt names the files, up to 50 of them.
- An upload stores a file under a cleaned name, so `R&D plan.md` is on disk as `R&amp;D plan.md`. When no file has the name a tool was given, the tool looks for the cleaned name, in the working target as well, and its answer shows the name on disk.
- The prompt leaves the files out when a toolbox replaces the built-in tools, since that toolbox's tools do not take `agent:/` paths.
- Nothing else in the agent's project is offered to a run. The CLI harnesses do not have agent files.

### Digital Twins

In **Digital Twin → Skills**, a person can attach up to ten catalog skills to their private chats with their own twin. `WorkSaveMainTwin(skills=["skill-id"])` replaces the selection. Pass `skills=[]` to clear it or omit the key to keep it. The next message uses the saved selection after checking access again. Removing a selection leaves the skill available if the room, agent or assistant settings also supply it. Routines and shared personas have their own settings.

A shared Digital Twin answers about its owner to the people it is shared with, so its run is a guest in the chat of whoever asks it. Its owner chooses its instructions, skills and toolboxes. In a Collaboration room the harness therefore leaves out what any other agent there is given.

- No Collaboration tools (the asker's mail, calendar, Teams, memory, topics, routines and skills), no person lookup, and no subagent tools, since a subagent with no agent of its own would be handed them in its place. `HarnessToolExecutor.twinRefusal` refuses the same tools when they are called by name.
- It starts from the general harness prompt, not the Collaboration assistant's. After its own instructions come the twin's rules (`CollaborationPrompts.twinPrompt`) and the name of the person chatting; their profile, memories and routine preferences are left out, and so are their assistant skills.
- No after-run hook runs: nothing from the chat is reviewed for memories or filed under a topic in the asker's account.

Its own files, its owner's skills and toolboxes, and the chat's working directory work as for any agent. The one Collaboration tool a twin has is `SaveToDigitalTwin`, in its owner's own chat with it. The sharing rules are in the [access guide](../../src/prerna/auth/access/AGENTS.md#digital-twins).

### Provider tools called beside ours

A model's built-in tools, such as web search, run at the provider, and their results come back inside the model's response. The exception is a response that calls one of them together with a tool of ours: the provider then stops without running its own tool and waits. The harness runs our tools and continues with their results alone, with no runtime status after them, because the provider resumes its waiting tool only when our results are all the message holds. The call has no stored result until the next response brings it, so the room's payload check does not count it as unanswered.

### Messages sent while the run works

Before each model call that follows tool results, the harness reads the messages its person sent to the room with `delivery=["steer"]` while it worked. Their words follow the batch's last tool result as text of their own, in place of the runtime status for that one request, and are saved before the model is asked. A routine's unattended run and a presentation workflow read none, and neither does a run with no tool round left. With nothing waiting, the call is unchanged. See [messages sent while a run works](agent_runs.md#messages-sent-while-a-run-works).

`useDefaultAgentTools` and `disabledDefaultTools` control the agent's general built-in tools. Default-tool availability can also be supplied by a deployment-configured MCP project. Explicit resource attachments and their permission checks still matter; a skill does not grant an engine, filesystem, or tool permission.

When a deployment replaces the built-in tools with a toolbox (`AGENT_DEFAULT_TOOLS_MCP_ID`, or `AGENT_DEFAULT_TOOLS_MCP_PROJECT_ID` when that is unset), the prompt leaves out the parts written for the built-in tools: the available-skills block (which points at `LoadSkill`), the [agent files](#agent-files) block (only the built-in read tools take `agent:/` paths) and the runtime context's notes on `BashCommand`, `ExecutePythonCode`, `ExecuteNodeCode` and the file tools. That toolbox's tools are described by their own definitions, even where a name matches a built-in one. Notes on harness-owned tools, such as the presentation workflow's `BuildPptx`, and Collaboration file delivery stay.

Tool execution mode such as `SMSS_MCP_EXECUTION=ask` requires an approval decision; see [MCP tools and `_meta` options](mcp_tools.md) for every tool metadata key, including deferred loading. The executor persists that decision point as a run action. [Tool hooks](../../src/prerna/reactor/agent/IToolHook.java) participate before and after dispatch; run hooks surround the overall harness lifecycle.

## Budgets and limits

[AgentConfig](../../src/prerna/reactor/agent/config/AgentConfig.java) defines these native defaults:

| Limit | Default | Meaning |
| --- | --- | --- |
| `maxTurns` | `30` | Maximum tool-call rounds, not individual tool calls |
| `maxReflections` | `0` | Optional self-review rounds after an answer |
| `max_seconds` in `paramValues` | `0` | No wall-clock cap when zero |
| `max_subagent_depth` | `1` | Root can spawn children; those children cannot spawn another level |
| `max_subagents_per_run` | `10` | Spawn count cap across the root's delegation tree |
| `max_spawns_per_turn` | `5` | Spawn cap for one tool batch |

Workspace `CONFIG_JSON.budgets` caps caller-requested turns, reflections, and time. A caller can request a smaller limit, not enlarge a configured cap. Workspace `spawn_policy` controls delegation depth and counts; a depth of zero disables spawning.

Wall-clock budget checks occur at harness execution boundaries. They are not a universal deadline that can instantly terminate every blocking provider or tool operation. Waiting timeouts are separate from execution limits and do not imply cancellation.

## Context compaction

The native harness monitors active-branch token usage against the model's configured context window. The current trigger is 80%. At eligible boundaries it invokes the existing room compaction operation, then continues from the resulting context.

If the context window is missing or nonpositive, automatic compaction is disabled for that run and logged. An input leaf or unresolved tool calls can make compaction ineligible; errors or unavailable strategies are surfaced by the harness. Compaction changes the context sent to the model, not the identity of the durable run.

## Subagents

The harness synthesizes tools from `CONFIG_JSON.subagents[]` and exposes general spawn/check/wait capabilities while the run remains below its depth limit. Children use their own rooms and durable run IDs, with a parent-run association. The shared run-tree policy bounds total and per-turn spawning.

Completion modes are defined by [SubAgentRunCompletionMode](../../src/prerna/reactor/agent/run/SubAgentRunCompletionMode.java):

| Mode | Parent behavior |
| --- | --- |
| `WAIT` | Parent collects the result through the wait tool; default |
| `POST` | Child completion is posted to the parent room |
| `POST_AND_CONTINUE` | Completion is posted and a new parent-room continuation run is scheduled |

A wait timeout leaves the child running. Delegation also needs a clear task boundary: child work can share target files, so independent rooms are not a guarantee of independent filesystem changes. See [SubAgentDispatcher](../../src/prerna/reactor/agent/subagent/SubAgentDispatcher.java) and [AgentSubAgentRegistry](../../src/prerna/reactor/agent/subagent/AgentSubAgentRegistry.java).

## Lifecycle hooks and alternate harnesses

[IAgentRunHook](../../src/prerna/reactor/agent/IAgentRunHook.java) provides `onRoomCreation`, `beforeRun`, `afterAgentInit`, `afterRun`, and `beforeAgentDeInit`. `beforeRun` can veto execution; failures in the observation/cleanup hooks are logged. Configuration resolves registered hook implementations through [AgentHookRegistry](../../src/prerna/reactor/agent/hooks/AgentHookRegistry.java).

The registry also includes `claude_code` and `github_copilot_py`. Explicit unknown harness names are rejected before run submission. These adapters own different runtime loops: native reflection, tool budgets, media, and event-stream behavior are not automatically portable to them. Canonical event sessions currently cover `semoss` and `claude_code`.

Continue with [agent configuration](agent_configuration.md), [skills](skills/skills_doc.md), and [durable runs](agent_runs.md).
