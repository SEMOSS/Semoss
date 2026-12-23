# Plan: answering a server's model calls from a person's own computer

A person signs in to a SEMOSS server in the browser, picks a model, and their own computer answers: the `claude` or `codex` command with the subscription it is signed in to there, or a model that Ollama runs there. The server half is in place for all three. This plan covers the client half, which connects the browser page to the program on the computer.

In the examples, the server is `https://semoss.example.com` and the person works on a laptop.

## How a call reaches the laptop

A server cannot open a connection to a laptop, which has no address the server can reach. So the laptop asks for the work, and every request goes from the laptop to the server.

```mermaid
sequenceDiagram
    participant S as SEMOSS server
    participant P as Browser page on the laptop
    participant H as Helper on the laptop
    participant C as claude, codex or Ollama
    P->>S: Runs a chat message or an agent
    Note over S: The model call becomes a step and waits
    P->>S: POST /desktop/steps/poll
    S-->>P: waiting: step 7c1e
    P->>S: POST /desktop/steps/start
    S-->>P: What the program is asked
    P->>H: POST /run on 127.0.0.1
    H->>C: Starts the program, or calls Ollama
    loop While the reply is written
        C-->>H: A part of the text
        H-->>P: The part
        P->>S: POST /desktop/steps/progress
    end
    H-->>P: The whole answer and its tokens
    P->>S: POST /desktop/steps/answer
    Note over S: The model call returns. SEMOSS runs any tools and makes the next step
```

SEMOSS keeps the room, the guardrails, the usage limits, the tools and the logs. The laptop only turns one prompt into one reply.

## What is in place

| Part | What it does |
| --- | --- |
| [DesktopCliModelEngine](../../src/prerna/engine/impl/model/DesktopCliModelEngine.java) | The model type `DESKTOP_CLI`. See [Model engines](../engines/model_engines.md#prernaengineimplmodeldesktopclimodelengine) |
| [DesktopStepRequestWriter](../../src/prerna/engine/impl/model/desktop/DesktopStepRequestWriter.java) | Writes what the program is asked: one text for `claude` and `codex`, and the conversation as it is for Ollama |
| [DesktopProgram](../../src/prerna/engine/impl/model/desktop/DesktopProgram.java) | Lists the programs and matches each to the class that asks it: `ClaudeRunner`, `CodexRunner` or `OllamaRunner` |
| [IDesktopRunner](../../src/prerna/engine/impl/model/desktop/IDesktopRunner.java) | What those classes do. `describeForClient` writes what the client is given. `run` has the server ask the program itself when `DESKTOP_CLI_RUN_LOCALLY` is `true`, for a server on a person's own computer, and needs no client |
| [DesktopStepRegistry](../../src/prerna/engine/impl/model/desktop/DesktopStepRegistry.java) | Holds each waiting step and offers it to the signed-in session its work was started from |
| [DesktopStepResource](https://github.com/SEMOSS/Monolith/blob/dev/src/prerna/semoss/web/services/local/DesktopStepResource.java) | The endpoints under `/Monolith/api/desktop/steps`. See the [endpoint list](https://github.com/SEMOSS/Monolith/blob/dev/docs/endpoints.md#steps-answered-on-a-persons-computer) |
| [DesktopAnswerStream](../../src/prerna/engine/impl/model/desktop/DesktopAnswerStream.java) | Sends the text to the chat while it is written |

One step for `claude`, from the client's side:

```
POST /desktop/steps/poll      {"clientId": "c1"}
  {"waiting": [{"stepId": "7c1e", "jobId": "3f7a", "program": "claude", "model": "claude-sonnet-5-6", "attachments": 0}], "active": []}

POST /desktop/steps/start     {"clientId": "c1", "stepId": "7c1e"}
  {"stepId": "7c1e", "program": "claude", "model": "claude-sonnet-5-6", "effort": null, "stream": true,
   "systemPrompt": "...", "messages": [{"text": "...", "files": []}], "responseSchema": {...}}

POST /desktop/steps/progress  {"clientId": "c1", "stepId": "7c1e", "from": 0, "text": "Looking"}
POST /desktop/steps/progress  {"clientId": "c1", "stepId": "7c1e", "from": 7, "text": " it up."}
POST /desktop/steps/answer    {"clientId": "c1", "stepId": "7c1e", "text": "...", "promptTokens": 900, "responseTokens": 40}
```

The client keeps polling while the program works. That shows the server it is open, and a step that is missing from `active` was stopped, so the client ends the program.

Two [sample clients](./desktop_model_sample_client/README.md) make these calls in a single Python file each, with `claude` or Ollama: [simple_client.py](./desktop_model_sample_client/simple_client.py), and [streaming_client.py](./desktop_model_sample_client/streaming_client.py), which also sends `/progress`. They are the quickest way to see the server half work.

## The design

A browser tab cannot start a program, so something has to be installed on the laptop. The work is split in two:

- **The page is the client.** It polls, starts steps and sends answers. It is already signed in, so its requests carry the session the work was started from, and in a cluster the sticky session takes them to the server that holds the step.
- **A small helper runs the program.** It listens on the laptop's own address, `127.0.0.1`, takes one step at a time from the page and streams back what the program writes. It holds no SEMOSS sign-in and never talks to the server.

### The options

| Option | What it gives | What it takes |
| --- | --- | --- |
| **Page and helper** (this plan) | Chats stay in the browser. The same page code works for every program, and for a desktop app later | A small install, and a one-time pairing of the helper with the server |
| Desktop app that shows SEMOSS in its own window | One install with nothing to pair | An app to build, sign and update for each operating system |
| Terminal client with an access key | Works with no page open | Steps matched to the person instead of the session, and a store the servers of a cluster share |

The first option comes first because the others build on it. A desktop app is the same page with the helper inside, and a terminal client is the helper with a sign-in of its own.

### Between the page and the helper

```
GET  http://127.0.0.1:<port>/status
  {"programs": [{"program": "claude", "ready": true}, {"program": "ollama", "ready": true, "models": ["gemma4"]}]}

POST http://127.0.0.1:<port>/run      the step, as /start returned it
  {"text": "Looking"}
  {"text": " it up."}
  {"answer": {"text": "...", "promptTokens": 900, "responseTokens": 40}}
```

`/run` answers with one JSON object on each line, ending in `answer` or `error`. When the page closes the request, the helper ends the program. A step that was stopped, a closed tab and a lost connection all end the same way.

### What the helper checks

The helper starts programs for a web page, so it decides for itself what it runs:

- It listens on `127.0.0.1` only and refuses a request whose `Host` header names anything else.
- It answers only the servers the person paired it with. Pairing shows a code in the helper, which the person types into the SEMOSS page once. Every later request carries the key the page got for it, and its `Origin` must be that server.
- It knows a fixed list of programs and writes their options itself. A step chooses the program, the model name and the effort, each checked against a pattern. It never chooses an option, a path or a command.
- It starts `claude` and `codex` with the options [ClaudeRunner](../../src/prerna/engine/impl/model/desktop/ClaudeRunner.java) and [CodexRunner](../../src/prerna/engine/impl/model/desktop/CodexRunner.java) use, in an empty temporary folder that is deleted afterwards. The program's own tools are off.
- It uses the sign-in the program already has. It never reads, stores or sends it.
- It runs one step at a time and shows each one: the server, the program and the model.

## Local models with Ollama

Ollama is a small server that listens on the laptop's own address, `http://localhost:11434`. A SEMOSS server elsewhere cannot reach it, and the laptop can, so it is answered through steps like the commands. The model is created with the program `ollama` and the name Ollama knows it by:

```
MODEL_TYPE    DESKTOP_CLI
DESKTOP_CLI   ollama
MODEL         gemma4
```

Its step has everything ready to send. `chat` is the whole body of the call, so the client stays small and a change in how SEMOSS asks needs no new client on any laptop:

```
POST /desktop/steps/start     {"clientId": "c1", "stepId": "9a40"}
  {"stepId": "9a40", "program": "ollama", "model": "gemma4", "stream": true, "chat": {"model": "gemma4", "stream": true, "messages": [...]}}

POST http://localhost:11434/api/chat     chat, as it is
  {"message": {"content": "We had"}, "done": false}
  {"message": {"content": "", "tool_calls": [{"function": {"name": "CountRows", "arguments": {"table": "SALES"}}}]}, "done": false}
  {"message": {"content": ""}, "done": true, "prompt_eval_count": 75, "eval_count": 15}

POST /desktop/steps/answer    {"clientId": "c1", "stepId": "9a40", "text": "We had", "promptTokens": 75, "responseTokens": 15,
                               "toolCalls": [{"name": "CountRows", "arguments": {"table": "SALES"}}]}
```

The client sends each `content` with `/progress` as it arrives, fails the step with the text of an `error` line, and closes the connection when the step is stopped, which stops the model.

There are two ways for the page to reach Ollama:

| Way | What the person does | What it opens |
| --- | --- | --- |
| Straight from the page | Sets `OLLAMA_ORIGINS=https://semoss.example.com` for Ollama and restarts it. Chrome then asks once whether the page may reach the computer | All of Ollama's calls, to every page of that server's address |
| Through the helper | Pairs the helper, as for `claude` | The chat call alone |

The first needs nothing installed besides Ollama, so it is also how the page client is built and tried before there is a helper. `OLLAMA_ORIGINS` names the one server and is never `*`, which would let any website use the models.

A SEMOSS server on the same computer as Ollama needs none of this. A model with the endpoint `http://localhost:11434/v1`, as for any [OpenAI-compatible server](../python_genai_client/text_generation/openai.md), reaches it directly.

## The work, in order

### 1. The page client, with Ollama

- `libs/sdk/src/api/desktop-steps.ts`: the calls to `/desktop/steps/*`.
- A client in the SDK that polls, has a runner answer each step, sends the parts every 0.3 seconds one after the other, and sends the answer or the failure. The runner is an interface: a step goes in, and text and an answer come out.
- The first runner calls Ollama straight from the page.
- It polls every one to two seconds while work the page started is running. It runs in a web worker, since browsers slow the timers of a hidden page. The server counts a client as open for 90 seconds after each poll.

*Done when* a chat and an agent run with tools are answered by a model on the laptop with the text streaming, a reply goes on while the tab is hidden, and stop ends the model's work.

### 2. The helper, with `claude`

- A Node package in `semoss-ui` with the two endpoints above, pairing, and runners for `claude`, then `codex`, then Ollama.
- A second runner for the page client, which passes steps to the helper.

*Done when* the checks of the first step pass with `claude`, closing the request ends the process and removes its folder, and a request from another origin, with a wrong key or with a wrong `Host` is refused.

### 3. The playground

- The model picker asks for the `tag` metadata, so it can tell a model with the tag `desktop-cli` and show whether this computer can answer it.
- Choosing such a model on a computer that cannot answer it yet opens the setup steps for its program.
- The room starts the client when its model or one of its agent's models has the tag.

*Done when* a person with nothing installed gets from choosing the model to a first answer by following the page.

### 4. The catalog

- A card that creates a `DESKTOP_CLI` model, with the program and the model name.
- The server's message for a step that no client takes names the helper and links to its setup.
- A logo for `OLLAMA` models. `MODEL_BRAND` gives a model the logo of its maker.

### 5. Later

- The desktop app, with the page client and the helper inside.
- The terminal client, for work that runs with no page open.
- Streaming for `codex`, through its `app-server` command.

## Checks for the whole path

| Check | Expected |
| --- | --- |
| A chat, then a question about its first answer | The second answer knows the first |
| An agent with a tool | One step for each round, and the tool runs on the server |
| Two rooms at once | Both answer, one step after the other, and neither sees the other's messages |
| An image and a PDF | The answer uses them |
| Stop, a closed tab and a closed helper | The program ends. After a closed tab, another open tab takes the step, or the call ends with a message |
| The same person signed in on two computers | Each computer answers only the work started on it |
| A cluster of two servers | Steps are found, with sticky sessions on |
| Usage limits, guardrails and logs | Applied as for any model, with the program's token counts |
| A long room with a local model | An answer that knows the whole room, or a message that the room is longer than the model reads |
| Chrome, Edge, Firefox and Safari | The page reaches the helper and Ollama, or says which browser does |
