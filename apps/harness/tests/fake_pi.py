"""A stand-in for `pi --mode rpc` that speaks the subset the harness uses. Standard library only.

pi gets no environment to carry a script in, so this reads `fake_pi.json` from its working
directory, a JSON list of steps, and first records how it was started in `fake_pi.start.json`.

- `{"expect": T, "defer": false, "success": true, "data": ...}`: read commands until one of
  type T and answer it (at the next `flush` when deferred); others get a plain success.
- `{"flush": true}`: answer the deferred commands, last first.
- `{"emit": {...}}` writes one event; `{"line": "..."}` writes a raw line.
- `{"tool": {"call_id", "name", "arguments"}}`: a `daimon.tool` dialog request, as the bridge
  sends it; waits for the answer and emits it as `{"type": "fake_reply", ...}`.
- `{"request": {"body": {...}}}`: POST to the provider in `agent/models.json` as pi does (URL,
  auth header); emits `{"type": "fake_request", "status", "body"}`.
- `{"write_session": [entries]}` appends to the `--session` file.
- `{"exit": code}`; `{"hang": {"ignore_term": bool}}` ignores stdin EOF and sleeps.

After the last step every command gets a plain success until stdin closes; then exit 0.
"""

import json
import os
import signal
import sys
import time
import urllib.error
import urllib.request

PATHS = {
    "openai-completions": "/chat/completions",
    "openai-responses": "/responses",
    "anthropic-messages": "/v1/messages?beta=true",
}


def option(name):
    return sys.argv[sys.argv.index(name) + 1]


def write(message):
    sys.stdout.write(json.dumps(message) + "\n")
    sys.stdout.flush()


def answer(command, success=True, data=None):
    response = {"type": "response", "id": command.get("id"), "command": command.get("type")}
    response["success"] = success
    if data is not None:
        response["data"] = data
    write(response)


def read_command():
    line = sys.stdin.readline()
    if not line:
        sys.exit(0)
    return json.loads(line)


def model_request(body):
    with open(os.path.join(os.environ["PI_CODING_AGENT_DIR"], "models.json")) as file:
        provider = json.load(file)["providers"][option("--provider")]
    api = provider["api"]
    headers = {"content-type": "application/json"}
    if api == "anthropic-messages":
        headers["x-api-key"] = provider["apiKey"]
    else:
        headers["authorization"] = "Bearer " + provider["apiKey"]
    request = urllib.request.Request(
        provider["baseUrl"].rstrip("/") + PATHS[api],
        data=json.dumps({"model": option("--model"), **body}).encode(),
        headers=headers,
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def main():
    mask = os.umask(0)
    os.umask(mask)
    start = {
        "argv": sys.argv[1:],
        "env": dict(os.environ),
        "cwd": os.getcwd(),
        "umask": mask,
        "own_session": os.getsid(0) == os.getpid(),
    }
    with open("fake_pi.start.json", "w") as file:
        json.dump(start, file)
    with open("fake_pi.json") as file:
        steps = json.load(file)
    deferred = []
    dialogs = 0
    for step in steps:
        if "expect" in step:
            while (command := read_command()).get("type") != step["expect"]:
                answer(command)
            if step.get("defer"):
                deferred.append(command)
            else:
                answer(command, step.get("success", True), step.get("data"))
        elif "flush" in step:
            while deferred:
                answer(deferred.pop())
        elif "emit" in step:
            write(step["emit"])
        elif "line" in step:
            sys.stdout.write(step["line"] + "\n")
            sys.stdout.flush()
        elif "tool" in step:
            dialogs += 1
            request_id = f"dialog-{dialogs}"
            write(
                {
                    "type": "extension_ui_request",
                    "id": request_id,
                    "method": "input",
                    "title": "daimon.tool",
                    "placeholder": json.dumps(step["tool"]),
                }
            )
            while (command := read_command()).get("id") != request_id:
                answer(command)
            write({**command, "type": "fake_reply"})
        elif "request" in step:
            status, body = model_request(step["request"]["body"])
            write({"type": "fake_request", "status": status, "body": body})
        elif "write_session" in step:
            with open(option("--session"), "a") as file:
                for entry in step["write_session"]:
                    file.write(json.dumps(entry) + "\n")
        elif "exit" in step:
            sys.exit(step["exit"])
        elif "hang" in step:
            if step["hang"].get("ignore_term"):
                signal.signal(signal.SIGTERM, signal.SIG_IGN)
            while True:
                time.sleep(60)
    while True:
        answer(read_command())


if __name__ == "__main__":
    main()
