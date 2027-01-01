"""A small client for DESKTOP_CLI models that streams: the chat shows the reply while claude or Ollama writes it.

    poll      is there a step for me, and was one of mine stopped?
    start     give it to me
              ... claude or Ollama writes the reply ...
    progress  here is the next part of it, a few times a second
    answer    here is the whole reply (or fail, here is what went wrong)

simple_client.py, next to this file, does the same without progress, and is the one to read first.
It needs Python 3 and nothing else. README.md has the steps to try it.

SEMOSS_COOKIE is the Cookie request header of your signed-in browser, in the format name=value:

    SEMOSS_COOKIE='monolith=4F1C...' python3 streaming_client.py
"""

import http.client
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

SEMOSS = os.environ.get("SEMOSS_URL", "http://localhost:8080/Monolith/api") + "/desktop/steps/"
OLLAMA = os.environ.get("OLLAMA_URL", "http://localhost:11434") + "/api/chat"
COOKIE = os.environ.get("SEMOSS_COOKIE", "").strip()  # the browser's session, so its chats are the ones answered
CLIENT_ID = str(uuid.uuid4())
# poll answers at once, whether or not a step waits, so this is the longest a new step waits to be found. An agent
# makes a step for each round of tools, so it waits once per round. One to two seconds suits most uses
SECONDS_BETWEEN_POLLS = 1.5
SECONDS_BETWEEN_PARTS = 0.3
WORK = {}  # the steps whose program runs, by step id, so a poll can end the ones that were stopped


class Refused(RuntimeError):
    """SEMOSS did not take a call about a step, such as when the chat was stopped or another client has the step."""


class NoRedirect(urllib.request.HTTPRedirectHandler):
    """SEMOSS sends a request that is not signed in to its login page, which is of use to a browser alone."""

    def redirect_request(self, *redirect):
        return None


def semoss(verb, **body):
    request = urllib.request.Request(SEMOSS + verb, json.dumps({"clientId": CLIENT_ID, **body}).encode(),
                                     {"Content-Type": "application/json", "Cookie": COOKIE})
    try:
        response = urllib.request.build_opener(NoRedirect).open(request)
    except urllib.error.HTTPError as error:
        response = error  # a response too, whose body says what went wrong
    except urllib.error.URLError as error:
        raise RuntimeError(f"{SEMOSS} could not be reached: {error.reason}") from None
    with response:
        text = response.read().decode()
    if not text.startswith("{"):  # such as the redirect to the login page
        raise RuntimeError("SEMOSS did not answer with JSON. Sign in and copy the cookie again: "
                           "each sign in and each server restart makes a new one")
    if response.status >= 400:
        raise Refused(f"SEMOSS refused {verb}: {text}")
    return json.loads(text)


def show(title, body):
    """Prints a request or a response whole, so the terminal tells everything that goes back and forth."""
    print(f"\n{title}\n{json.dumps(body, indent=2, ensure_ascii=False)}")


class Work:
    """The work on one step: sends the reply to SEMOSS part by part, and ends the program when the chat is stopped."""

    def __init__(self, step):
        self.step = step
        self.unsent = ""
        self.sent = 0  # how many characters SEMOSS has
        self.last = 0.0
        self.stopped = False
        self.end_program = lambda: None  # ask_ollama and ask_claude put here what ends their program

    def add(self, text):
        """Takes the next text of the reply. The answer still carries the whole reply."""
        self.unsent += text
        if not self.step["stream"] or not self.unsent or time.time() - self.last < SECONDS_BETWEEN_PARTS:
            return
        try:
            semoss("progress", stepId=self.step["stepId"], **{"from": self.sent, "text": self.unsent})
        except Refused:
            # The chat was stopped since the last part. The error leaves ask_ollama or ask_claude, and that ends the
            # program
            self.stopped = True
            raise
        # SEMOSS counts characters as Java does, where some, such as emoji, count as two
        self.sent += len(self.unsent.encode("utf-16-le", "surrogatepass")) // 2
        self.unsent = ""
        self.last = time.time()

    def stop(self):
        """Ends the program from the thread that polls, as the thread that reads the reply waits for the program."""
        self.stopped = True
        self.end_program()


def ask_ollama(step, work):
    """Ollama answers with one JSON object on each line:

    {"message": {"content": "We had"}, "done": false}
    {"message": {"content": "", "tool_calls": [{"function": {"name": "...", "arguments": {}}}]}, "done": false}
    {"message": {"content": ""}, "done": true, "prompt_eval_count": 75, "eval_count": 15}
    """
    text, calls, part = "", [], {}
    url = urllib.parse.urlsplit(OLLAMA)
    connection = (http.client.HTTPSConnection if url.scheme == "https" else http.client.HTTPConnection)(url.netloc)
    try:
        connection.connect()
    except OSError as error:
        raise RuntimeError(f"{OLLAMA} could not be reached: {error}") from None

    call = connection.sock

    def hang_up():
        # Ollama stops the model when its caller is gone. This also wakes the thread that waits for the next line
        try:
            call.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass  # the call is over

    # Set before the call is sent: Ollama says nothing while it loads a model, and a chat can be stopped then too
    work.end_program = hang_up
    try:
        # The server wrote the whole body of the chat call
        connection.request("POST", url.path, json.dumps(step["chat"]), {"Content-Type": "application/json"})
        for line in connection.getresponse():
            part = json.loads(line)
            if "error" in part:
                raise RuntimeError(part["error"])
            text += part["message"]["content"]
            calls += [asked["function"] for asked in part["message"].get("tool_calls") or []]
            work.add(part["message"]["content"])
    finally:
        connection.close()
    if not part.get("done"):  # Ollama marks its last line, so without it the reply is cut short
        raise RuntimeError("Ollama ended before its reply was done")
    return {"text": text, "toolCalls": [{"name": tool["name"], "arguments": tool["arguments"]} for tool in calls],
            "promptTokens": part.get("prompt_eval_count", 0), "responseTokens": part.get("eval_count", 0)}


def ask_claude(step, work):
    """claude writes one JSON object on each line. The parts of the reply come first, and the whole reply last:

    {"type": "stream_event", "event": {"type": "content_block_start", "content_block": {"type": "text"}}}
    {"type": "stream_event", "event": {"type": "content_block_delta", "delta": {"text": "We had"}}}
    {"type": "result", "is_error": false, "result": "We had 42 orders.", "usage": {...}}

    When the step has a responseSchema, the reply is JSON. claude writes it as the input of a tool of its own:

    {"type": "stream_event", "event": {"type": "content_block_start", "content_block": {"name": "StructuredOutput"}}}
    {"type": "stream_event", "event": {"type": "content_block_delta", "delta": {"partial_json": "{\\"message"}}}
    """
    if any(message["files"] for message in step["messages"]):
        raise RuntimeError("The sample client sends text to claude. Ask again without the attached file")
    # claude only writes a reply: its own tools are off, and SEMOSS runs the ones it asks for
    command = ["claude", "-p", "--model", step["model"], "--system-prompt", step["systemPrompt"], "--tools", "",
               "--restricted", "--strict-mcp-config", "--disable-slash-commands", "--no-session-persistence",
               "--input-format", "stream-json", "--output-format", "stream-json", "--verbose",
               "--include-partial-messages"]
    schema = step.get("responseSchema")  # only when the reply has to be JSON
    if schema:
        command += ["--json-schema", json.dumps(schema)]
    # Each message is a block of its own. claude caches whole blocks, so it finds the earlier messages of the room in
    # its cache. Joined into one text, the conversation would be new to it every time
    content = [{"type": "text", "text": message["text"]} for message in step["messages"]]
    conversation = json.dumps({"type": "user", "message": {"role": "user", "content": content}}) + "\n"
    result, in_reply, reply = None, False, ""
    with tempfile.TemporaryDirectory() as folder, tempfile.TemporaryFile("w+") as errors, \
            subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=errors, text=True,
                             cwd=folder) as process:
        work.end_program = process.kill  # its output ends then, and with it the loop below
        try:
            process.stdin.write(conversation)
            process.stdin.close()
            for line in process.stdout:
                event = json.loads(line)
                if event["type"] == "result":
                    result = event
                part = event["event"] if event["type"] == "stream_event" else {"type": None}
                if part["type"] == "content_block_start":
                    block = part["content_block"]
                    in_reply = block.get("name") == "StructuredOutput" if schema else block["type"] == "text"
                    if in_reply:
                        reply = ""  # claude writes JSON again that did not match the schema, and the last one counts
                elif part["type"] == "content_block_delta" and in_reply:
                    text = part["delta"].get("partial_json" if schema else "text", "")
                    reply += text
                    work.add(text)
        finally:
            process.kill()  # does nothing to a claude that is done
        errors.seek(0)
        problem = errors.read().strip()
    if not result:
        raise RuntimeError(problem or "claude gave no answer")
    if result["is_error"]:
        raise RuntimeError(result.get("result") or result["subtype"])
    usage = result["usage"]
    # claude counts the cached tokens apart from input_tokens. SEMOSS takes the whole prompt, and the cached parts too
    read, written = usage.get("cache_read_input_tokens", 0), usage.get("cache_creation_input_tokens", 0)
    # JSON goes back as claude wrote it. SEMOSS adds the end of this text to the parts it has, so both have to be the
    # same, down to the spaces
    return {"text": reply if result.get("structured_output") else result["result"],
            "promptTokens": usage["input_tokens"] + read + written, "responseTokens": usage["output_tokens"],
            "cacheReadTokens": read, "cacheCreationTokens": written}


def answer(step, work):
    try:
        reply = ask_ollama(step, work) if step["program"] == "ollama" else ask_claude(step, work)
        verb = "answer"
    except Exception as error:
        reply = {"message": str(error) or "The step could not be answered"}
        verb = "fail"
    del WORK[step["stepId"]]  # the program is done, so there is nothing left to stop
    if work.stopped:
        # Nobody waits for the reply any more, so there is nothing to send
        print(f"\nThe chat was stopped, so {step['program']} was ended after {work.sent} characters")
        return
    try:
        semoss(verb, stepId=step["stepId"], **reply)
        show(f"sent to SEMOSS, as {verb}, after {work.sent} characters while it was written:", reply)
    except RuntimeError as error:  # such as a chat that was stopped just now
        print(f"\n{verb} was not taken: {error}")


def main():
    print("Waiting for steps, Ctrl-C to stop")
    while True:
        # The server cannot reach this computer, so the client asks for its work. The cookie decides which steps it is
        # shown: those of its own session. Each poll also tells the server that a client is open here
        steps = semoss("poll")
        # active names the steps this client has. One it works on that is missing was stopped in the chat. A refused
        # progress tells that too, but only once the model writes, and it may think for a while first
        for step_id, work in list(WORK.items()):
            if step_id not in steps["active"]:
                work.stop()
        for waiting in steps["waiting"]:
            if waiting["program"] in ("claude", "ollama"):
                # poll only names the step. start takes it, so no other client answers it, and returns what to ask
                try:
                    step = semoss("start", stepId=waiting["stepId"])
                except Refused as error:  # it was stopped, or another client was faster
                    print(f"\n{error}")
                    continue
                show(f"received from SEMOSS, for {step['program']} {step['model']}:", step)
                WORK[step["stepId"]] = work = Work(step)
                # On a thread, so the polls go on: a client that stops polling counts as closed
                threading.Thread(target=answer, args=(step, work), daemon=True).start()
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
