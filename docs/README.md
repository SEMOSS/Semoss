# SEMOSS Developer Documentation

Documentation for the SEMOSS core runtime, agents and harnesses, engine integrations, and deployment. Start with the [introduction](00_introduction_to_semoss.md) and [backend architecture](01_backend_architecture_overview.md), or choose the path below that matches your task.

## Getting started

| Task | Guide |
| --- | --- |
| Understand the platform and repositories | [Introduction to SEMOSS](00_introduction_to_semoss.md) |
| Follow a request through the backend | [Backend architecture](01_backend_architecture_overview.md) |
| Run the platform locally | [Semoss Docker examples](../docker-compose-examples/README.md) |
| Run local backend changes | [Java developer onboarding](development_guides/java_developer_onboarding.md) and [Monolith local Docker examples](https://github.com/SEMOSS/Monolith/tree/dev/local-docker-testing/local-docker-compose) |
| Develop the web experience | [semoss-ui](https://github.com/SEMOSS/semoss-ui#readme) |
| Configure Kubernetes or deployment properties | [SEMOSS-deployment](https://github.com/SEMOSS/SEMOSS-deployment) |

## Agents, harnesses, and skills

- [Agents overview](agents/README.md): agents, workspaces, rooms, runs, tools, and skills.
- [The SEMOSS harness](agents/semoss_harness.md): model/tool loop, prompt composition, budgets, compaction, hooks, and delegation.
- [Agent configuration](agents/agent_configuration.md): create a workspace, select models and execution targets, attach tools and skills, and configure limits.
- [Run lifecycle and streaming](agents/agent_runs.md): durable states, asynchronous submission, approvals, cancellation, event polling, and cluster boundaries.
- [MCP tools and `_meta` options](agents/mcp_tools.md): tool sources, execution modes, deferred loading, UI hints, and Pixel vs Python support.
- [Agent skills](agents/skills/skills_doc.md): project-backed skills, authoring, discovery, attachment, staging, and loading.
- [Workbench default agents](agents/workbench-default-agents.md): frontend defaults, saved conversations, and deployment of system agents.
- [PowerPoint visual inspection](agents/pptx-visual-inspection.md): the specialized presentation workflow and validation.
- [Claude Code integration](claude_code/claude_code.md): the alternate `claude_code` harness.
- [AskRoom](pixel/ask_room.md): persistent model turns with caller-managed tool continuation.

## Core concepts

| Concept | Guide |
| --- | --- |
| Pixel language | [Syntax and execution](concepts/pixel_language.md) |
| Reactors | [Reactor framework](concepts/reactor_framework.md) |
| Engines | [Engine abstraction](concepts/engine_abstraction.md) |
| Data and queries | [DataFrames and QueryStructs](concepts/data_frames_and_query_struct.md) |
| Execution context | [The Insight object](concepts/insight_object.md) |
| Projects, agents, and skill packages | [Project types](engines/project_engines.md) |
| Who can use what | [Access and permissions](concepts/access_and_permissions.md) |

## Engine integrations

- [Database engines](engines/database_engines.md)
- [Model engines](engines/model_engines.md)
- [Vector engines](engines/vector_engines.md)
- [Storage engines](engines/storage_engines.md)
- [SharePoint and Teams storage setup](engines/sharepoint_teams_storage_setup.md): the Microsoft 365 steps that give a SharePoint or Teams catalog its access.
- [Function engines](engines/function_engines.md)
- [Guardrail pipelines and hit limits](engines/guardrail_pipelines.md): the checks on any engine's calls, and how many hits close a room or lock a user out.
- [Jev policy guardrail](engines/jev_policy_guardrail.md)
- [Projects](engines/project_engines.md)
- [Supporting engine Docker examples](../docker-compose-examples/engines/README.md)

## Platform services and web integration

- [Internal databases and agent persistence](platform_services/internal_databases.md)
- [Authentication and authorization](platform_services/authentication_and_authorization.md)
- [Secret settings](platform_services/secret_settings.md): which settings are secret, where their values are hidden, and how secrets are kept out of error text and model provider errors.
- [Project reactor sandbox](platform_services/project_reactor_sandbox.md): what a project's custom reactors can use, what the sandbox replaces, and the test that guards each rule.
- [Engine access](platform_services/engine_access.md): the permission every engine and project method needs, how each call is checked, how an engine or a project gives an app, an agent or another engine a delegated permission, and the test that guards each rule. New to it? Start with [access and permissions](concepts/access_and_permissions.md).
- [Model usage limits](model_usage_limits/README.md): token, cost and compute-time limits on model calls, who sets them, and how every call is checked and billed.
- [Java–Python communication](platform_services/java_python_communication.md)
- [Monolith integration and API request flow](integrations/monolith_interaction.md)
- [Monolith endpoints by application](https://github.com/SEMOSS/Monolith/blob/dev/docs/endpoints.md): `/api` engine routes, compatibility APIs, webhooks, health, tokens, and administrator setup.
- [Monolith webhooks and change notifications](integrations/monolith_webhooks.md): GitHub pushes, Microsoft mailbox/calendar subscriptions, callbacks, and delivery diagnostics.
- [Monolith README](https://github.com/SEMOSS/Monolith#readme)

## Development and how-to guides

- [Development guides](development_guides/README.md)
- [Configuration and environment](development_guides/configuration_and_environment.md)
- [Java developer onboarding](development_guides/java_developer_onboarding.md)
- [Sample clients for models answered on your own computer](development_guides/desktop_model_sample_client/README.md): try a `DESKTOP_CLI` model with `claude` or Ollama, with a [simple client](development_guides/desktop_model_sample_client/simple_client.py) or one that [streams](development_guides/desktop_model_sample_client/streaming_client.py).
- [Plan: answering model calls from a person's own computer](development_guides/desktop_model_client_plan.md)
- [How-to index](how-to-guides/README.md)
- [Write a custom reactor](how-to-guides/writing_custom_reactors.md)
- [Interact with databases](how-to-guides/interacting_with_databases.md)
- [Work with frames](how-to-guides/working_with_dataframes.md)
- [Use the NounStore](how-to-guides/using_the_nounstore_effectively.md)
- [Advanced Pixel scripting](how-to-guides/advanced_pixel_scripting.md)
- [TypeSafe / Jev models](how-to-guides/using_typesafe_jev.md)
- [Authenticate with an access key and secret key](how-to-guides/authenticating_with_access_keys.md): sign in from an external service and run a test command with curl, Python, or Java.

## Python integration

The [GenAI client index](python_genai_client/README.md) covers provider clients, embeddings, tokenization, model limits, and generation. See also [reasoning and effort](python_genai_client/reasoning_and_effort.md) and the provider pages for [OpenAI](python_genai_client/text_generation/openai.md), [Anthropic](python_genai_client/text_generation/anthropic.md), [Google](python_genai_client/text_generation/google.md), [Bedrock](python_genai_client/text_generation/bedrock.md), and [Text Generation Inference](python_genai_client/text_generation/textgen.md).

The [Python GAAS tools index](python_gaas_tools/README.md) documents Python access to SEMOSS models, databases, vectors, storage, functions, and server communication. These clients are integration components; the native Java agent harness is documented separately under [agents](agents/README.md).

## Deployment and operations

- [Local Docker setup](cloud_and_cluster/docker_deployment.md)
- [Local Docker configuration](deployment/docker_configuration.md)
- [Sandbox configuration](deployment/sandbox_configuration.md): every sandbox setting in one list, which jail you get, and what each jail's child process inherits
- [OpenShell executor sandbox](deployment/executor_sandbox.md): running user code in a per-session container, the write-back pipeline and change detection, per-space write permissions, and building the image from `py/`
- [Supporting engine examples](../docker-compose-examples/engines/README.md)
- [Cloud and cluster architecture](cloud_and_cluster/README.md)
- [Running several SEMOSS pods on Kubernetes](cloud_and_cluster/kubernetes_operations.md)
- [Central asset storage](cloud_and_cluster/central_cloud_storage.md)
- [Redis and ZooKeeper synchronization](cloud_and_cluster/cluster_synchronization.md)
- [CI/CD workflows](cloud_and_cluster/github_actions_workflows.md)
- [Kubernetes, infrastructure, and semoss-artifacts properties](https://github.com/SEMOSS/SEMOSS-deployment)

## Reading and maintaining these docs

Use the source links and the configuration shipped with your image to resolve version-specific behavior. Pixel examples containing `<...>` are templates: replace the placeholders with accessible resources and run them in an authenticated SEMOSS context.

When changing a reactor, harness, project type, or deployment setting, update the relevant guide and this index. Keep examples aligned with the same revisions of Semoss, Monolith, semoss-ui, and the packaged project assets.
