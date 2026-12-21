# SEMOSS: How-To Guides

Welcome to the SEMOSS How-To Guides! This section provides practical, step-by-step instructions and examples to help developers and advanced users leverage the SEMOSS platform effectively from a code perspective. These guides are inspired by the `SEMOSS/backend-training` repository and aim to be extensive and thorough.

The goal is to empower you to build custom components, interact with various parts of the SEMOSS ecosystem, and utilize its full potential.

## Available Guides

Below is a list of available guides. We will be expanding this section over time.

1.  **[Writing Custom Reactors](./writing_custom_reactors.md)**
    *   Understanding the Reactor lifecycle.
    *   Structure of a Reactor Java class.
    *   Handling inputs with `NounStore`.
    *   Producing and returning results.
    *   Deploying and reloading custom Reactor classes.
    *   Pixel integration and examples.

2.  **[Interacting with Databases](./interacting_with_databases.md)**
    *   Overview of database engine configuration.
    *   Performing CRUD (Create, Read, Update, Delete) operations using Pixel.
    *   Querying database metadata.
    *   Examples for different types of data sources.
    *   Best practices for database interactions.

3.  **[Working with DataFrames (Pixel & Java)](./working_with_dataframes.md)**
    *   Creating and manipulating DataFrames.
    *   Common DataFrame operations: filtering, joining, transforming.
    *   Using DataFrames in Reactors.

4.  **[Advanced Pixel Scripting Techniques](./advanced_pixel_scripting.md)**
    *   Loops, conditionals, and variables.
    *   Error handling in Pixel.
    *   Writing reusable Pixel scripts.

5.  **[Using the NounStore Effectively](./using_the_nounstore_effectively.md)**
    *   Role and scope in Pixel and Java Reactors.
    *   Accessing, storing, and retrieving various data types.
    *   Use cases: parameter passing, chaining, intermediate results.
    *   Best practices for NounStore management.

6.  **[Using TypeSafe / Jev Models](./using_typesafe_jev.md)**
    *   Configuring a TypeSafe model engine.
    *   Evaluating Choice, Score, and Noul questions from Pixel or Python.
    *   Structured responses and model usage tracking.

7.  **[Authenticating with an Access Key and Secret Key](./authenticating_with_access_keys.md)**
    *   Signing in from an external service with HTTP Basic auth.
    *   Running a test Pixel command through the REST API.
    *   Examples in curl, Python, and Java.

## Build agents and reusable skills

- [Create and configure an agent workspace](../agents/agent_configuration.md).
- [Submit, inspect, and cancel agent runs](../agents/agent_runs.md).
- [Author and attach a skill package](../agents/skills/skills_doc.md).
- [Understand the native model/tool loop](../agents/semoss_harness.md).

We encourage you to explore these guides to deepen your understanding and enhance your productivity with SEMOSS. If you have suggestions for new how-to topics, please let the development team know.
