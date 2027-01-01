"""A small client for DESKTOP_CLI models: it answers their steps with claude or Ollama on this computer.

    poll    is there a step for me?
    start   give it to me
            ... ask claude or Ollama ...
    answer  here is the reply (or fail, here is what went wrong)

The reply reaches the chat in one piece. streaming_client.py, next to this file, sends it while it is written.
It needs Python 3 and nothing else. README.md has the steps to try it.

SEMOSS_COOKIE is the Cookie request header of your signed-in browser, in the format name=value:

    SEMOSS_COOKIE='monolith=4F1C...' python3 simple_client.py
"""

import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
import uuid

SEMOSS = os.environ.get("SEMOSS_URL", "http://localhost:8080/Monolith/api") + "/desktop/steps/"
OLLAMA = os.environ.get("OLLAMA_URL", "http://localhost:11434") + "/api/chat"
COOKIE = os.environ.get("SEMOSS_COOKIE", "").strip()  # the browser's session, so its chats are the ones answered
CLIENT_ID = str(uuid.uuid4())
# poll answers at once, whether or not a step waits, so this is the longest a new step waits to be found. An agent
# makes a step for each round of tools, so it waits once per round. One to two seconds suits most uses
SECONDS_BETWEEN_POLLS = 1.5


class NoRedirect(urllib.request.HTTPRedirectHandler):
    """SEMOSS sends a request that is not signed in to its login page, which is of use to a browser alone."""

    def redirect_request(self, *redirect):
        return None


def post(url, body, headers):
    data = json.dumps(body).encode()
    request = urllib.request.Request(url, data, {"Content-Type": "application/json", **headers})
    try:
        with urllib.request.build_opener(NoRedirect).open(request) as response:
            text = response.read().decode()
    except urllib.error.HTTPError as error:
        text = error.read().decode()
        if text.startswith("{"):
            raise RuntimeError(f"{url} answered {error.code}: {text}") from None
    except urllib.error.URLError as error:
        raise RuntimeError(f"{url} could not be reached: {error.reason}") from None
    if not text.startswith("{"):  # such as the redirect to the login page
        raise RuntimeError(f"{url} did not answer with JSON. For SEMOSS, sign in and copy the cookie again: "
                           "each sign in and each server restart makes a new one")
    return json.loads(text)


def semoss(verb, **body):
    return post(SEMOSS + verb, {"clientId": CLIENT_ID, **body}, {"Cookie": COOKIE})


def show(title, body):
    """Prints a request or a response whole, so the terminal tells everything that goes back and forth."""
    print(f"\n{title}\n{json.dumps(body, indent=2, ensure_ascii=False)}")


def ask_ollama(step):
    # The server wrote the whole body of the chat call; only streaming is turned off here
    reply = post(OLLAMA, {**step["chat"], "stream": False}, {})
    calls = [call["function"] for call in reply["message"].get("tool_calls") or []]
    return {"text": reply["message"]["content"],
            "toolCalls": [{"name": call["name"], "arguments": call["arguments"]} for call in calls],
            "promptTokens": reply.get("prompt_eval_count", 0), "responseTokens": reply.get("eval_count", 0)}


def ask_claude(step):
    if any(message["files"] for message in step["messages"]):
        raise RuntimeError("The sample client sends text to claude. Ask again without the attached file")
    # claude only writes a reply: its own tools are off, and SEMOSS runs the ones it asks for
    command = ["claude", "-p", "--model", step["model"], "--system-prompt", step["systemPrompt"], "--tools", "",
               "--restricted", "--strict-mcp-config", "--disable-slash-commands", "--no-session-persistence",
               "--input-format", "stream-json", "--output-format", "stream-json", "--verbose"]
    if step.get("responseSchema"):  # only when the reply has to be JSON
        command += ["--json-schema", json.dumps(step["responseSchema"])]
    # Each message is a block of its own. claude caches whole blocks, so it finds the earlier messages of the room in
    # its cache. Joined into one text, the conversation would be new to it every time
    content = [{"type": "text", "text": message["text"]} for message in step["messages"]]
    conversation = json.dumps({"type": "user", "message": {"role": "user", "content": content}}) + "\n"
    with tempfile.TemporaryDirectory() as folder:
        done = subprocess.run(command, input=conversation, capture_output=True, text=True, cwd=folder)
    # One JSON object on each line, of which the last sums up the run
    events = [json.loads(line) for line in done.stdout.split("\n") if line.startswith("{")]
    reply = next((event for event in events if event["type"] == "result"), None)
    if not reply:
        raise RuntimeError(done.stderr.strip() or "claude gave no answer")
    if reply["is_error"]:
        raise RuntimeError(reply.get("result") or reply["subtype"])
    structured, usage = reply.get("structured_output"), reply["usage"]
    # claude counts the cached tokens apart from input_tokens. SEMOSS takes the whole prompt, and the cached parts too
    read, written = usage.get("cache_read_input_tokens", 0), usage.get("cache_creation_input_tokens", 0)
    return {"text": json.dumps(structured, ensure_ascii=False) if structured else reply["result"],
            "promptTokens": usage["input_tokens"] + read + written, "responseTokens": usage["output_tokens"],
            "cacheReadTokens": read, "cacheCreationTokens": written}


def answer(step):
    try:
        reply = ask_ollama(step) if step["program"] == "ollama" else ask_claude(step)
        verb = "answer"
    except Exception as error:
        reply = {"message": str(error) or "The step could not be answered"}
        verb = "fail"
    try:
        semoss(verb, stepId=step["stepId"], **reply)
        show(f"sent to SEMOSS, as {verb}:", reply)
    except RuntimeError as error:  # such as a chat that was stopped in the meantime
        print(f"\n{verb} was not taken: {error}")


def main():
    print("Waiting for steps, Ctrl-C to stop")
    while True:
        # The server cannot reach this computer, so the client asks for its work. The cookie decides which steps it is
        # shown: those of its own session. Each poll also tells the server that a client is open here
        for waiting in semoss("poll")["waiting"]:
            if waiting["program"] in ("claude", "ollama"):
                # poll only names the step. start takes it, so no other client answers it, and returns what to ask
                step = semoss("start", stepId=waiting["stepId"])
                show(f"received from SEMOSS, for {step['program']} {step['model']}:", step)
                # On a thread, so the polls go on: a client that stops polling counts as closed
                threading.Thread(target=answer, args=(step,), daemon=True).start()
        time.sleep(SECONDS_BETWEEN_POLLS)


if __name__ == "__main__":
    if "=" not in COOKIE:
        sys.exit("Set SEMOSS_COOKIE to the Cookie request header of a signed-in browser, in the format name=value")
    try:
        main()
    except KeyboardInterrupt:
        print("Stopped")
    except RuntimeError as error:
        sys.exit(str(error))
