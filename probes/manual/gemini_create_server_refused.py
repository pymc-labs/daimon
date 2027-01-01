"""What does a create answer when its tool server refuses, fails or is slow, and does a run start?

Five creates per case, each in its own environment. The run would write a marker file and call
one tool, so the environment and the server tell of a run that the create did not name. Then the
server behaves, and the same create is sent once more. Makes about 70 small runs and deletes
them; costs a few dollars. Needs what `gemini_loader_runs` names.
Run: uv run python probes/manual/gemini_create_server_refused.py
"""

import json
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import compare
from gemini_loader_runs import Label, Runs, answer_text, error_code, raw, runs, server

PROMPT = (
    "Write the word ok into the new file /workspace/marker.txt. Then call load_part with ticket "
    "start and answer with the closing word only."
)
# Not `close`: it makes Cloud Run replace the stand-in, which then forgets every mode.
REFUSED = ("401", "500")
SLOW = ("slow 5", "slow 15", "slow 30", "slow 60", "slow 120")
EACH = 5
PATIENCE = 420  # how long this probe waits for one create


def listed(client: httpx.Client) -> set[str] | None:
    """Every environment this key holds, other people's too: only ever counted. None when a
    page could not be read."""
    found, token = set(), ""
    for _ in range(50):
        page = client.get(
            "/v1beta/environments",
            params={"page_size": "100"} | ({"page_token": token} if token else {}),
        )
        if page.status_code != 200:
            return None
        found |= {each["id"] for each in page.json().get("environments", [])}
        if not (token := page.json().get("next_page_token", "")):
            break
    return found


def last_used(made: Runs, environment: str) -> str | None:
    """When a run last used it; None when that could not be read."""
    reply = made.client.get(f"/v1beta/environments/{environment}")
    return reply.json().get("last_accessed") if reply.status_code == 200 else None


def trace(made: Runs, environment: str, before: str | None) -> dict[str, bool | None]:
    """Whether a run left a file or moved the time. None: that look could not be read."""
    files = made.client.get(f"/v1beta/environments/{environment}/files/workspace")
    used = last_used(made, environment)
    return {
        "marker": {200: "marker.txt" in files.text, 404: False}.get(files.status_code),
        "used": None if before is None or used is None else used != before,
    }


def shape(reply: httpx.Response) -> dict[str, list[str]] | None:
    """The names in a refusal's body, never a value: nothing else may tell of a run."""
    try:
        body = reply.json()
        return {"body": sorted(body), "error": sorted(body["error"])}
    except (ValueError, KeyError, TypeError):
        return None


def send(made: Runs, label: Label, environment: str) -> tuple[dict[str, object], str | None, float]:
    """One create: what it answered, its run when it named one, and when it was sent."""
    sent = time.time()
    try:
        reply, sent, back = made.start(
            server(label, "load_part"), PROMPT, environment, timeout=PATIENCE
        )
    except httpx.TransportError as error:
        gave_up = {"create": type(error).__name__, "seconds": round(time.time() - sent, 1)}
        return gave_up, None, sent
    names = " ".join(reply.headers).lower()
    row: dict[str, object] = {
        "create": reply.status_code,
        "error": error_code(reply),
        "shape": None if reply.status_code == 200 else shape(reply),
        "seconds": round(back - sent, 1),
        "names a run": '"id"' in reply.text or "v1_" in reply.text or "request-id" in names,
        "retry-after": "retry-after" in names,
        "reports usage": '"usage"' in reply.text,
    }
    return row, reply.json()["id"] if reply.status_code == 200 else None, sent


def finish(made: Runs, label: Label, ident: str) -> dict[str, object]:
    run = made.end(ident)
    return {
        "status": run.get("status"),
        "run error": run.get("error") is not None,
        "result used": label.word("closing") in answer_text(run),
        "steps": len(run.get("steps") or []),
        "total_tokens": (run.get("usage") or {}).get("total_tokens"),
    }


def one(made: Runs, mode: str, sample: int) -> dict[str, object]:
    label, environment = Label([(300, 1)]), made.environment()
    label.mode(mode)
    before = last_used(made, environment)
    row, ident, sent = send(made, label, environment)
    row = {"case": mode, "sample": sample, "sent": round(sent, 1)} | row
    if ident:
        row |= finish(made, label, ident)
        row["after"] = {"end": trace(made, environment, before)}
    else:
        looks, since = {}, time.time()
        for after in (0, 10, 60):
            time.sleep(max(0, since + after - time.time()))
            looks[f"{after} s"] = trace(made, environment, before)
        row["after"] = looks
    events, lead, _ = label.record()
    asked = [round(event["at"] - lead - sent, 1) for event in events]
    methods = [event["method"] for event in events]
    row["server"] = {
        "requests": len(events),
        "by method": {name: methods.count(name) for name in sorted(set(map(str, methods)))},
        "first and last after seconds": [min(asked), max(asked)] if asked else None,
        "listing asked after seconds": [
            at for at, name in zip(asked, methods, strict=True) if name == "tools/list"
        ],
        "tool calls": methods.count("tools/call"),
    }
    if not ident:
        label.mode("normal")
        before = last_used(made, environment)
        second, ident, _ = send(made, label, environment)
        if ident:
            second |= finish(made, label, ident)
        time.sleep(15)  # sleep-ok: a run the first create left behind would still show itself
        second |= trace(made, environment, before)
        # Each run calls the tool once, so this counts the runs both creates started.
        second["tool calls in all"] = len(label.calls())
        row["second create"] = second
    raw({"q": "refused"} | row)
    return row


def look() -> dict[str, object]:
    lost = 0
    with runs() as made:
        there = listed(made.client)
        rows = [one(made, "normal", sample) for sample in (1, 2)]
        for cases in (REFUSED, SLOW):
            with ThreadPoolExecutor(len(cases) * EACH) as pool:
                sends = [
                    pool.submit(one, made, mode, sample)
                    for mode in cases
                    for sample in range(1, EACH + 1)
                ]
                for each in sends:
                    try:
                        rows.append(each.result())
                    except Exception as error:  # one lost sample must not end the others
                        lost += 1
                        raw({"q": "refused", "lost sample": type(error).__name__})
            rows.append(one(made, "normal", 3 + (cases is SLOW)))
        rows.append(one(made, "normal", 5))
        mine = {path.rpartition("/")[2] for path in made.made}
        now = listed(made.client)
        unknown = None if there is None or now is None else len(now - there - mine)
        raw({"q": "refused", "environments nobody here made": unknown})
    return told(rows, lost)


def told(rows: list[dict[str, object]], lost: int) -> dict[str, object]:
    seen: dict[str, object] = {"lost samples": lost}
    for mode in ("normal", *REFUSED, *SLOW):
        some = [row for row in rows if row["case"] == mode]
        refused = [row for row in some if row["create"] != 200]
        begun = [row for row in some if row["create"] == 200]
        seconds = [row["second create"] for row in refused]
        seen[mode] = {
            "creates": dict(sorted(Counter(map(answered, some)).items())),
            "refusals say": sorted({json.dumps(row.get("shape")) for row in refused}),
            "refusals that name a run or usage": sum(
                bool(row.get("names a run") or row.get("reports usage")) for row in refused
            ),
            "looks after a refusal": looked(
                [each for row in refused for each in row["after"].values()]
            ),
            "looks after a run": looked([each["after"]["end"] for each in begun]),
            "second creates": len(seconds),
            "second creates that made one run": sum(
                each.get("result used") is True and each["tool calls in all"] == 1
                for each in seconds
            ),
            "looks after a second create": looked(seconds),
        }
    return seen


def answered(row: dict[str, object]) -> str:
    return f"{row['create']} {row.get('error') or ''}".strip()


def looked(looks: list[dict[str, object]]) -> dict[str, int]:
    """How many looks saw a run, saw none, or could not be read, by both of its traces."""
    seen = {"a run": 0, "no run": 0, "unreadable": 0}
    for each in looks:
        traces = (each["marker"], each["used"])
        seen["a run" if True in traces else "unreadable" if None in traces else "no run"] += 1
    return seen | {"time moved": sum(each["used"] is True for each in looks)}


if __name__ == "__main__":
    compare(__file__, look())
