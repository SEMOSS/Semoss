# Internal Databases and Agent Persistence

SEMOSS separates platform metadata into system databases. They can use embedded or external database configurations; the checked-in Docker examples use PostgreSQL. Resource definitions and startup settings determine the backend, so H2 is not a universal deployment requirement.

## System database responsibilities

| Service | Responsibility |
| --- | --- |
| Local master | Database metadata and semantic/query relationships used by core data services |
| Security | Users, engine/project/insight catalogs, metadata, dependencies, and permissions |
| Scheduler | Scheduled job state |
| Themes | Theme configuration |
| Prompt | Reusable prompts, metadata, and prompt access |
| Model inference | Model records, persistent rooms, agent workspaces, runs, and pending actions |
| User tracking | User activity records |
| Audit logs | Configured audit records |
| Notifications | Notification state where enabled/configured |

[SystemEngineRegistry](../../src/prerna/util/SystemEngineRegistry.java) provides controlled access to internal engines. Core services should use their existing authorized helpers rather than treat these databases as user-created catalog engines.

## Local master and security

[MasterDatabaseUtility](../../src/prerna/masterdatabase/utility/MasterDatabaseUtility.java) and [LocalMasterOwlCreator](../../src/prerna/masterdatabase/utility/LocalMasterOwlCreator.java) define the local-master interaction and schema. Do not infer project permission tables from its name: security catalog and permission behavior belongs to the security services.

[SecurityEngineUtils](../../src/prerna/auth/utils/SecurityEngineUtils.java) and [SecurityProjectUtils](../../src/prerna/auth/utils/SecurityProjectUtils.java) manage engine/project metadata and access. Agent workspaces and skills are projects of types `WORKSPACE` and `SKILL`, so their reusable identity and permissions participate in this catalog.

External connector state also lives in the security database: `GITHUB_APP` holds the configured app, `GITHUB_PROJECT_LINK` maps projects to repositories, `MS_GRAPH_CREDENTIAL` holds the Microsoft sign ins people save for background work, one per Microsoft login (`USER_ID`, and `USER_TYPE`, which is `MICROSOFT`), and `MS_GRAPH_SUBSCRIPTION` holds Microsoft change-notification subscriptions and subscriber credentials. [SecurityExternalConnectorsUtils](../../src/prerna/auth/utils/SecurityExternalConnectorsUtils.java) manages these records. See [Monolith webhooks](../integrations/monolith_webhooks.md) for setup, delivery, and renewal behavior.

## Scheduler database

The scheduler database holds the Quartz job store and the platform's own tables beside it, defined in [SchedulerOwlCreator](../../src/prerna/reactor/scheduler/SchedulerOwlCreator.java).

| Table | Role |
| --- | --- |
| `SMSS_JOB_RECIPES` | One row per scheduled job: the pixel it runs, its schedule, and the id and login type of the login that owns it (`USER_ID`, `USER_TYPE`) |
| `AUTOMATION_RUNS` | One row per Automation run, with the id and login type of the login that started it (`CREATED_BY`, `CREATED_BY_TYPE`); a run no signed in user started is the `system` user with no type |
| `AUTOMATION_RUN_WAITS` | Points where a run waits for input, with the login whose run made the wait (`CREATED_BY`, `CREATED_BY_TYPE`) and the login that resolved it (`RESOLVED_BY`, `RESOLVED_BY_TYPE`) |

`ListAllJobs` lists the jobs one login owns from a user id and an optional `userType`; left out, it lists the jobs of the user id under any login type. At startup, [SchedulerDatabaseUtility](../../src/prerna/reactor/scheduler/SchedulerDatabaseUtility.java) and [AutomationRunStore](../../src/prerna/reactor/automation/run/AutomationRunStore.java) give rows with no login type the type of their id's oldest login in `SMSS_USER` ([LoginTypeFill](../../src/prerna/auth/utils/LoginTypeFill.java)); rows of an id with no login keep none.

## Prompt database

With the integration of GenAI capabilities, managing prompts effectively is crucial.

### Purpose and Schema

*   **Purpose**: To store, categorize, and manage prompts that can be used with various LLMs integrated into SEMOSS. This allows users to save, reuse, and share effective prompts with access control via a `GLOBAL` flag.
*   **Tables**:
    *   `PROMPT`: Stores the core prompt data. Supports versioning — updates create a new row with an incremented `VERSION` and the previous row's `IS_LATEST` is set to `false`.
        *   `ID` (VARCHAR) - Unique prompt identifier (UUID)
        *   `TITLE` (VARCHAR) - Prompt name
        *   `CONTEXT` (CLOB) - The prompt text/template
        *   `VERSION` (INTEGER) - Version number, starting at 0
        *   `INTENT` (VARCHAR) - Optional description of the prompt's purpose
        *   `CREATED_BY` (VARCHAR) - User ID of the login that saved this version
        *   `CREATED_BY_TYPE` (VARCHAR) - Login type of the login that saved this version
        *   `DATE_CREATED` (TIMESTAMP) - Creation timestamp
        *   `IS_LATEST` (BOOLEAN) - Whether this is the current version
        *   `GLOBAL` (BOOLEAN) - Whether the prompt is visible to all users. When `false`, only the login that saved it can see it.
    *   `PROMPTMETA`: Stores tags and arbitrary key-value metadata for prompts. Tags are stored with `METAKEY='tag'`; other metadata uses the actual key name.
        *   `PROMPT_ID` (VARCHAR) — Foreign key to `PROMPT.ID`
        *   `METAKEY` (VARCHAR) — The metadata category (e.g., `"tag"`, `"department"`, `"region"`)
        *   `METAVALUE` (VARCHAR) — The metadata value
        *   `METAORDER` (INTEGER) — Ordering within a given metakey
    *   `PROMPTMETAKEYS`: Registry of the metadata keys a prompt can have (markdown, description, tag, domain, data classification and data restrictions), with the display configuration of each.
        *   `METAKEY` (VARCHAR) — The metadata key name
        *   `SINGLEMULTI` (VARCHAR) — Whether the key accepts single or multiple values
        *   `DISPLAYORDER` (INTEGER) — Display ordering
        *   `DISPLAYOPTIONS` (VARCHAR) — Display configuration
        *   `DEFAULTVALUES` (VARCHAR) — Default values for the key

### Access Control

Prompt visibility and modification are governed by the `GLOBAL` flag and the login that saved the prompt (`CREATED_BY` and `CREATED_BY_TYPE`, its user ID and login type). A prompt belongs to a user when its `CREATED_BY` and `CREATED_BY_TYPE` match one of the user's logins, or when its `CREATED_BY` matches a login's ID and it has no `CREATED_BY_TYPE`.

*   **Listing/Viewing**: Users see prompts where `GLOBAL = true` and the prompts that belong to them. This applies uniformly to regular users and admins.
*   **Updating**: Regular users can only update prompts that belong to them. Admins can update their own prompts or any global prompt, but cannot update another user's non-global prompt.
*   **Deleting**: Same authorization rules as updating.
*   **GetPromptMetaValues**: Restricted to admin users only.

### Java Interaction

*   **`prerna.prompt.PromptUtils.java`**: Core utility class in `src/prerna/prompt/` providing all CRUD operations for prompts. Key methods:
    *   `addPrompt(...)` — Creates a new prompt, inserts tags and metadata, returns the generated UUID.
    *   `editPrompt(...)` — Versions an existing prompt (marks old as not latest, inserts new row) with authorization checks.
    *   `deletePrompt(...)` — Removes a prompt and its metadata from `PROMPT` and `PROMPTMETA` tables after authorization.
    *   `getPrompt(...)` — Retrieves a single prompt by ID with access control, including tags and metadata.
    *   `getPrompts(...)` — Lists prompts with visibility filtering, optional metadata-based filtering, and pagination.
    *   `checkPromptTitle(...)` — Checks if an accessible prompt with the given title exists.
    *   `getAvailableMetaValues(...)` — Returns distinct metadata values with usage counts, grouped by metakey.
    *   `updatePromptMetadata(...)` — Replaces specific metadata fields for a prompt.
*   **Startup**: `PromptUtils` creates the tables, adds the columns an existing table lacks, and gives prompts with no `CREATED_BY_TYPE` the type of their ID's oldest login in `SMSS_USER` ([LoginTypeFill](../../src/prerna/auth/utils/LoginTypeFill.java)).
*   **`prerna.prompt.PromptOwlCreator.java`**: Defines the OWL representation of the prompt database schema.
*   **Reactors** (in `src/prerna/reactor/prompt/`):
    *   `AddPromptReactor` — Creates a prompt, returns the new prompt UUID.
    *   `UpdatePromptReactor` — Updates an existing prompt with authorization.
    *   `DeletePromptReactor` — Deletes a prompt, returns the deleted prompt UUID.
    *   `GetPromptReactor` — Retrieves a single prompt by ID.
    *   `ListPromptReactor` — Lists prompts with filtering and pagination.
    *   `CheckPromptTitleReactor` — Checks title availability.
    *   `GetPromptMetaValuesReactor` — Returns metadata value counts (admin only).

See each reactor class for Pixel usage, parameters, and return types.

## Other tables that record a user

A user is an id and a login type, so these tables keep both:

| Database | Table | User columns |
| --- | --- | --- |
| Notifications | `NOTIFICATION_EVENT` | The login that made the notification (`CREATED_BY`, `CREATED_BY_TYPE`) |
| Themes | `BLOCKS_TABLE` | The login that added the block (`CREATED_BY`, `CREATED_BY_TYPE`) |
| User tracking | `INSIGHT_OPENS` | The user who opened the insight (`USERID`, `TYPE`) |
| Security | `MS_GRAPH_CREDENTIAL` | The Microsoft login the credential belongs to (`USER_ID`, `USER_TYPE`) |

At startup, notifications and blocks with no login type take the type of their id's oldest login in `SMSS_USER` ([LoginTypeFill](../../src/prerna/auth/utils/LoginTypeFill.java)), and Microsoft credentials with no login type take `MICROSOFT`. Insight opens with no login type take the same type on a thread of their own, one user at a time, so startup does not wait for them. Query struct reads for a user, such as the prompt and room lists, use [LoginFilters](../../src/prerna/auth/utils/LoginFilters.java), which matches the id and the login type of the user.

## Model-inference database

The model-inference database supports the persistent AI application, not only usage reporting. It must be initialized for the room, workspace, and durable agent services described in these docs. Its schema is defined in [ModelInferenceLogsOwlCreator](../../src/prerna/engine/impl/model/inferencetracking/ModelInferenceLogsOwlCreator.java).

| Table | Role |
| --- | --- |
| `AGENT` | Model/inference metadata retained by the logging schema, with the author's id and login type (`AUTHOR`, `AUTHOR_TYPE`); distinct from a reusable WORKSPACE agent |
| `MESSAGE` | Inference records, model/room associations, timing, token usage, and the user's id and login type (`USER_ID`, `USER_TYPE`) |
| `FEEDBACK` | Feedback associated with model messages |
| `ROOM` | Conversation identity, the owner's id and login type (`USER_ID`, `USER_TYPE`), project/model associations, options, and serialized `MESSAGES` |
| `WORKSPACE` | Agent identity, the owner's id and login type (`OWNER`, `OWNER_TYPE`), authored prompt, active state, and `CONFIG_JSON`; built-in agents have no owner |
| `WORKSPACE_RESOURCE` | Attached resources such as MCP projects, skills, and prompts |
| `AGENT_RUN` | Run ID, parent run, room/workspace/model/harness, request, progress, status, final output, errors, and the owner's id and login type (`USER_ID`, `USER_TYPE`) |
| `AGENT_RUN_ACTION` | Pending tool action, arguments, decision/execution state, result, and the id and login type of the user who decides it (`USER_ID`, `USER_TYPE`) |
| `GUARDRAIL_HIT` | Guardrail check hits that an engine's hit limits count: the engine, check, action, room, and the user's id and login type |
| `GUARDRAIL_LOCK` | Users locked out of an engine after their hits reached one of its limits: when the lock started and ends, and who cleared it early |

A user is an id and a login type, so every table that records a user keeps both, and every read for a user matches both. At startup, [ModelInferenceLogsUtils](../../src/prerna/engine/impl/model/inferencetracking/ModelInferenceLogsUtils.java) gives rows with no login type their type: a room takes the type its own model calls or agent runs were logged with, an action takes its run's type, and the remaining rows take the type of their id's oldest login in `SMSS_USER` ([LoginTypeFill](../../src/prerna/auth/utils/LoginTypeFill.java)). `MESSAGE` rows take the same type on a thread of their own, so startup does not wait for them: each server types the users in its own random order, a few hundred messages per commit, and a row two servers reach together is typed once. Each `MESSAGE` row typed this way was logged before calls recorded their cost, and is marked `LOGGED_BEFORE_COST`, so usage reports and cost limits still price it at its model's current prices ([cost and prices](../model_usage_limits/cost_and_prices.md)). The log counts the rows filled and the rows whose ids have no login.

### Conversation versus inference records

[RoomMessageStore](../../src/prerna/engine/impl/model/RoomMessageStore.java) treats `ROOM.MESSAGES` as the durable conversation projection. Optional Redis integration provides a hot copy and coordination. The `MESSAGE` inference log serves a different purpose; it is not interchangeable with the room's message tree and tool state.

A room can be associated with an Insight while remaining a separate persisted conversation. Room IDs, Insight IDs, model engine IDs, workspace IDs, and agent run IDs should not be treated as synonyms.

### Workspaces and skills

Workspace setter reactors maintain both resource rows and configuration JSON. [AgentConfigLoader](../../src/prerna/reactor/agent/config/AgentConfigLoader.java) resolves the effective configuration and room additions. Skills themselves remain project assets; the workspace stores references, not a second authoritative copy of the skill body.

[SystemAgentSeeder](../../src/prerna/util/SystemAgentSeeder.java) reconciles built-in workspace definitions after their platform projects are cataloged. It skips seeding when model-inference storage is unavailable. See [agent configuration](../agents/agent_configuration.md) and [skills](../agents/skills/skills_doc.md).

### Durable runs and decisions

[AgentRunStore](../../src/prerna/reactor/agent/run/AgentRunStore.java) persists run lifecycle state. [AgentRunActionStore](../../src/prerna/reactor/agent/run/AgentRunActionStore.java) persists approval/input boundaries. Normal access is scoped to the owning user; specialized automation operations apply their explicit authorization paths.

The persisted state supports status queries and continuation logic. Live stream events remain process-local, and ordinary active user runs retain live credentials on the submitting node. See [run lifecycle and durability](../agents/agent_runs.md).

## Configuration and initialization

The [Compose initialization SQL](../../docker-compose-examples/init.sql) creates example PostgreSQL databases. Matching `CUSTOM_*` connection settings in the [Compose files](../../docker-compose-examples/README.md) point the application at them. Startup services initialize/migrate their own tables through the configured engines.

Database initialization SQL runs only against a fresh PostgreSQL data directory. Changing environment values or `init.sql` does not rewrite an existing volume's contents. Confirm feature flags and database startup logs before investigating missing rooms or system agents.

See [local Docker configuration](../deployment/docker_configuration.md) for local volumes and initialization. For Kubernetes and semoss-artifacts property configuration, use [SEMOSS-deployment](https://github.com/SEMOSS/SEMOSS-deployment).
