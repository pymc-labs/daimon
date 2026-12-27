"""A stand-in for `pi --mode rpc` that speaks the subset the harness uses. Standard library only.

pi gets no environment to carry a script in, so this reads `fake_pi.json` next to itself, a
JSON list of steps, or `{"main": [...], "worker": [...]}`: a process given the `delegate` tool
runs `main`, any other `worker`; `{"continued": [...], "fresh": [...]}` picks by whether it
got a session file. `{prompt}` in a step reads as the last prompt's or steer's text. It appends to `fake_pi.log` there, one JSON line each: how it was started
(`{"start": ...}`, with the session, models, bridge and system files as it found them) and each
command it reads. An `abort` is answered after an `agent_settled` event, as pi does.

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


HERE = os.path.dirname(os.path.abspath(sys.argv[0]))


def log(record):
    with open(os.path.join(HERE, "fake_pi.log"), "a") as file:
        file.write(json.dumps(record) + "\n")


def write(message):
    sys.stdout.write(json.dumps(message) + "\n")
    sys.stdout.flush()


def answer(command, success=True, data=None):
    if command.get("type") == "abort":
        write({"type": "agent_settled"})
    response = {"type": "response", "id": command.get("id"), "command": command.get("type")}
    response["success"] = success
    if data is not None:
        response["data"] = data
    write(response)


def read_command():
    line = sys.stdin.readline()
    if not line:
        sys.exit(0)
    command = json.loads(line)
    log({"command": command})
    return command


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
        "pid": os.getpid(),
    }
    files = {
        "session": option("--session"),
        "models": os.path.join(os.environ["PI_CODING_AGENT_DIR"], "models.json"),
        "bridge": os.environ["DAIMON_BRIDGE_MANIFEST"],
        "system": option("--system-prompt"),
    }
    with open(int(os.environ["DAIMON_BRIDGE_TOLD"])) as told:
        told.read()  # as the bridge does: the harness writes two of the files while pi starts
    for name, path in files.items():
        if os.path.exists(path):
            with open(path) as file:
                start[name] = file.read()
    log({"start": start})
    with open(os.path.join(HERE, "fake_pi.json")) as file:
        steps = json.load(file)
    if isinstance(steps, dict):
        tools = {tool["name"] for tool in json.loads(start["bridge"])["tools"]}
        if "fresh" in steps:
            steps = steps["continued" if "session" in start else "fresh"]
        else:
            steps = steps["main" if "delegate" in tools else "worker"]
    deferred = []
    dialogs = 0
    prompt = ""
    for step in steps:
        step = json.loads(json.dumps(step).replace("{prompt}", json.dumps(prompt)[1:-1]))
        if "expect" in step:
            while (command := read_command()).get("type") != step["expect"]:
                answer(command)
            if command["type"] in ("prompt", "steer"):
                prompt = command.get("message", "")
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
