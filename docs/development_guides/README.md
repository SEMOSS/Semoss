# Development Guides

This section provides guides and information relevant for developers contributing to SEMOSS or seeking to understand its development environment and processes.

## Table of Contents

*   **[SEMOSS Configuration and Environment](./configuration_and_environment.md)**
    *   Core Configuration Files, Build Environment (`pom.xml`), Deployment.
*   **[Java Developer Onboarding Guide](./java_developer_onboarding.md)**
    *   Getting Started, Running Locally, Key Modules, Contributions.

*   **[Plan: answering model calls from a person's own computer](./desktop_model_client_plan.md)**
    *   How a call reaches the laptop, the page client, the helper, local models, the order of the work.
*   **[Sample clients for models answered on your own computer](./desktop_model_sample_client/README.md)**
    *   Two small Python clients for `DESKTOP_CLI` models, a [simple one](./desktop_model_sample_client/simple_client.py) and [one that streams](./desktop_model_sample_client/streaming_client.py), how to try them with `claude` or Ollama, and how they work.

## Agent development

- [Agent configuration](../agents/agent_configuration.md): workspace identity, models, targets, and limits.
- [The SEMOSS harness](../agents/semoss_harness.md): prompts, tools, hooks, and subagents.
- [Run lifecycle](../agents/agent_runs.md): persistence, streaming, approvals, and cancellation.
- [Skill authoring and deployment](../agents/skills/skills_doc.md).

Return to the [documentation index](../README.md) for the full guide map.
