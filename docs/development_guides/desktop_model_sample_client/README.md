# Sample clients for models answered on your own computer

A client answers the calls of a [`DESKTOP_CLI` model](../../engines/model_engines.md#prernaengineimplmodeldesktopclimodelengine) with the `claude` command or the Ollama on your computer. The two here are single Python files with nothing to install, so they are a way to try these models and a place to see how a client talks to SEMOSS:

| Client | The reply in the chat | Read it for |
| --- | --- | --- |
| [simple_client.py](./simple_client.py) | Appears in one piece when it is done | The four calls every client makes, in about 150 lines |
| [streaming_client.py](./streaming_client.py) | Appears while the model writes it | How the text is read from each program and sent on as it comes, and how a stopped chat ends the program |

Both work the same with a server on your computer and with one somewhere else. The client asks the server for work, so nothing has to be opened on your side.

## What you need

- Python 3.
- The `claude` command, signed in, or [Ollama](https://ollama.com) running with a model pulled. `ollama list` shows the models it has.
- A SEMOSS server you can sign in to in the browser. The commands below use one at `http://localhost:8080`.

## Try it

### 1. Let the server wait for a client

In the server's `RDF_Map.prop`, set:

```
DESKTOP_CLI_RUN_LOCALLY	false
```

Restart the server. With `true`, the server asks the program itself and has no steps for a client.

### 2. Create a model

Run one of these pixels. For a model that Ollama runs, `MODEL` is the name `ollama list` shows:

```
CreateModelEngine(catalogName=["My Gemma"], modelDetails=[{"MODEL_TYPE":"DESKTOP_CLI", "DESKTOP_CLI":"ollama", "MODEL":"gemma4", "CAPABILITY":"TEXT_GENERATION", "TAG":"text-generation"}]);
```

For `claude`, it is the model name the command takes:

```
CreateModelEngine(catalogName=["My Claude"], modelDetails=[{"MODEL_TYPE":"DESKTOP_CLI", "DESKTOP_CLI":"claude", "MODEL":"claude-sonnet-5-6", "CAPABILITY":"TEXT_GENERATION", "TAG":"text-generation"}]);
```

The tag `text-generation` puts the model in the playground's model picker.

### 3. Copy your sign-in

A client answers the chats of one signed-in session, so it uses the session of your browser:

1. Sign in to SEMOSS and open the browser's developer tools.
2. On the **Network** tab, choose any request to `/Monolith/api`.
3. Under **Request Headers**, copy the whole value of `Cookie`. It has the format `name=value`, such as `monolith=4F1C...`, and may hold several cookies with `; ` between them.

The list of cookies on the **Application** tab shows the name and the value apart, so write the two together: `monolith=` and then the value. Behind a load balancer, copy the whole header, since another cookie in it leads to the server that has your session.

The cookie is your sign-in. Treat it as a password, and sign out when you are done, which ends it. Each sign-in and each restart of the server makes a new one, so copy it after those.

### 4. Start the client

From this folder, with the name and the value of your cookie:

```sh
SEMOSS_COOKIE='monolith=4F1C...' python3 simple_client.py
```

Or the one that streams:

```sh
SEMOSS_COOKIE='monolith=4F1C...' python3 streaming_client.py
```

On macOS, `SEMOSS_COOKIE="$(pbpaste)"` takes the header you just copied and keeps it out of the shell's history.

The client prints `Waiting for steps, Ctrl-C to stop`. Leave it running. Run one client at a time: a step goes to the first one that takes it.

| Setting | Meaning |
| --- | --- |
| `SEMOSS_COOKIE` | The `Cookie` header of your signed-in browser, in the format `name=value`. Required |
| `SEMOSS_URL` | The server's API address: `http://localhost:8080/Monolith/api` unless set, or for example `https://semoss.example.com/Monolith/api` |
| `OLLAMA_URL` | Where Ollama is: `http://localhost:11434` unless set |

### 5. Ask something

In the same browser, open the playground, choose the model and send a message. The answer appears in the chat, and the terminal shows both sides of it in full: the step as SEMOSS gave it, and the reply as the client sent it.

```
Waiting for steps, Ctrl-C to stop

received from SEMOSS, for ollama gemma4:
{
  "stepId": "b997be26-fa98-4fdd-8689-9e84634dcc12",
  "jobId": "afd6b50f-985a-4860-958c-d2f492e2caad",
  "program": "ollama",
  "model": "gemma4",
  "attachments": 0,
  "stream": true,
  "chat": {
    "model": "gemma4",
    "stream": true,
    "truncate": false,
    "messages": [
      {
        "role": "user",
        "content": "Why do rivers bend? One sentence."
      }
    ]
  }
}

sent to SEMOSS, as answer:
{
  "text": "Rivers bend because the water on the outside of a curve moves faster and wears the bank away.",
  "toolCalls": [],
  "promptTokens": 25,
  "responseTokens": 21
}
```

A step for `claude` has `systemPrompt`, `messages` and `responseSchema` in place of `chat`. `responseSchema` is there when the reply has to be JSON: the model may ask for tools, or the call wants an answer of a certain shape, such as the follow-up suggestions of a chat. Each step holds everything the model reads, so an agent's step also shows its instructions and tools, and an attached file shows as base64 text.

## What to try

| Try | Expect |
| --- | --- |
| A question about the first answer | The second answer knows the first. Each step carries the room's conversation |
| An agent with a tool | One step for each round. The first ends with the tool call, SEMOSS runs the tool, and the next step has its result |
| An image, with an Ollama model that reads images | The answer uses it |
| A long answer | With `streaming_client.py`, the text grows in the chat as the model writes it |
| Stopping the chat while the model answers | The chat ends at once. `streaming_client.py` ends the program within two seconds and says so, also when the model has not written anything yet. `simple_client.py` lets the program finish and prints that its reply was not taken |
| A model name Ollama does not have | The chat shows what Ollama said |
| A question after stopping the client | The chat says that no client is running. It says so 20 seconds after the question, once the client has been quiet for 90 seconds |

## How it works

A client makes these calls, each a `POST` to `/Monolith/api/desktop/steps/`:

| Call | In the code | What it does |
| --- | --- | --- |
| `poll` | `main` | Asks for the steps that wait, and is answered at once. This also shows the server that the client is open, so it goes on while a step is answered. `active` in the reply names the steps this client has, which is how `streaming_client.py` finds the ones that were stopped |
| `start` | `main` | Takes one step and gets everything the program is asked |
| `progress` | `Work.add`, in `streaming_client.py` | Sends the part of the reply that was written since the last one, a few times a second |
| `answer` | `answer` | Sends the whole reply, the tool calls and the token counts |
| `fail` | `answer` | Sends what went wrong, which the person sees in the chat |

Between `start` and `answer`, the client asks the program:

- `ask_ollama` posts the step's `chat` to Ollama. SEMOSS wrote the whole body, and the simple client only turns streaming off in it.
- `ask_claude` runs the command with the step's `systemPrompt`, `messages` and `responseSchema`. The command's own tools are off, and SEMOSS runs the tools the model asks for.

### How the conversation is cached

Every step carries the whole conversation, because the program starts new each time. Claude keeps what it has read in a prompt cache, for an hour with a Claude subscription, and a message that comes from there is not processed again:

- **Each message is a text block of its own.** The cache works by whole blocks, so the earlier messages are found again and only the new ones are added. `claude` takes the blocks as JSON, with `--input-format stream-json`.
- **The token counts show it.** `answer` sends `cacheReadTokens`, the part of the prompt that came from the cache, and `cacheCreationTokens`, the part that was added to it. `promptTokens` is the whole prompt with both included.
- **It starts once the conversation is long enough.** Claude caches prompts from a minimum length on, which depends on the model, so the counts can be 0 in a short chat.

Ollama keeps the last conversation in memory by itself while the model is loaded.

### How often to poll

The server cannot reach your computer, so the client asks for its work again and again. The pause between two polls is `SECONDS_BETWEEN_POLLS`, 1.5 seconds in both clients:

- **It is the longest a new step waits to be found**, and half of it on average. A chat message is one step. An agent makes one for each round of tools, so with 20 rounds the pauses add about 15 seconds to the run.
- **One to two seconds suits most uses.** A shorter pause finds steps sooner and sends more requests. Each poll is small: it names the steps, and `start` returns what they ask.
- **Keep polling while the program works.** A client counts as open for 90 seconds after its last call. After that its step is offered to another client of the session, or the chat ends with a message that no client is running.
- **Polling keeps your session signed in.** Stop the client when you are done with it.

### How the streaming client differs

- **It reads the reply line by line.** Ollama gets the step's `chat` as it is, which asks for a stream, and `claude` runs with `--output-format stream-json`. Both then write one JSON object on each line, and the examples in the code show them.
- **It sends each part with where it belongs.** `from` is how many characters came before the part, counted as Java counts them, so an emoji is two. A part that is sent twice counts once.
- **It still sends the whole reply at the end.** `answer` is what SEMOSS keeps, and the parts are what the person sees until then.
- **It ends the program when the chat is stopped.** The server cannot call the client, so the client finds out from its own calls, whichever comes first:
    - `poll` leaves the step out of `active`. This works while the model still thinks or Ollama loads it, when there is no text to send.
    - `progress` is refused, which comes sooner while the model writes.

  `Work.stop` then ends `claude`, or closes the call to Ollama, which stops the model.

## Building a client of your own

Start from `streaming_client.py`. A client for everyday use adds **files for `claude`**: each message of the step has `files`, the images and PDF files that go with it.

The [Monolith endpoint list](https://github.com/SEMOSS/Monolith/blob/dev/docs/endpoints.md#steps-answered-on-a-persons-computer) has every field, and the [client plan](../desktop_model_client_plan.md) describes the client that runs in the SEMOSS page.
