"""Hourly canary: one tiny real turn per backend, judged by its reply and outcome row.

For each backend, the QA bot asks Daimon "Reply with the single word: done" in that
backend's QA channel and waits for the answer. A backend passes when Daimon answered
"done" in the thread it opened on the question in under `--limit` seconds and, unless
`--no-outcomes`, that thread's single outcome row (read from the database in the
workers VM over IAP) ended `completed` in under `--limit` with models from the
expected provider. With outcome access, the canary waits briefly for detached file
delivery, then checks the thread for attachments, extra text and model availability
notices. The wait does not count toward answer time. Results go to Cloud Logging
as `daimon-canary` (ERROR for a final failure), which an alert policy watches.
Exit status 1 if any backend failed.

With `--wait-for-deploys OWNER/REPO`, staging waits for deploys before asking.
If a deploy overlapped a failed check, it waits again and retries every backend
once. Both waits share 30 minutes. The first results go to INFO. A GitHub lookup
error leaves the original result in charge. `--force-fail` bypasses lookups.

The environment names the deployment, so no cloud or Discord id lives here:
`CANARY_PROJECT` (its Secret Manager holds DISCORD_QA_BOT_TOKEN), `CANARY_BOT_ID`
(Daimon's Discord user), `CANARY_CHANNELS` (JSON, backend to QA channel id), and for
the outcome read `CANARY_ZONE` and `CANARY_WORKERS_VM`. Deploy lookups use
`GITHUB_TOKEN` with Actions read access. Uses only the standard library and
`gcloud`.

    python3 scripts/canary.py                    # every backend
    python3 scripts/canary.py --backend gemini   # one
    python3 scripts/canary.py --no-outcomes      # judge by the reply alone, no VM access
    python3 scripts/canary.py --force-fail       # proves the alert path
"""

from __future__ import annotations

import argparse
import base64
import http.client
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from itertools import count
from typing import Any, cast

PROJECT = os.environ.get("CANARY_PROJECT", "")
ZONE = os.environ.get("CANARY_ZONE", "")
WORKERS_VM = os.environ.get("CANARY_WORKERS_VM", "")
DAIMON_BOT = os.environ.get("CANARY_BOT_ID", "")
API = "https://discord.com/api/v10"
PROMPT = "Reply with the single word: done"

CHANNELS: dict[str, str] = json.loads(os.environ.get("CANARY_CHANNELS") or "{}")
"""QA channels, each bound to one backend's agent."""

MODEL_PREFIXES = {
    "anthropic": ("claude-",),
    "openai": ("gpt-", "o1-", "o3-", "o4-"),
    "gemini": ("gemini-",),
}

CARD_FLAG = 1 << 15
"""Discord's flag on a card (a Components V2 message)."""

PROGRESS = ("thinking", "working", "waiting", "queued")
"""How Daimon's working card's headline starts, before the answer settles."""

DEPLOY_POLL_S = 20
DEPLOY_WAIT_S = 30 * 60
STAGING_DEPLOY = "Deploy to GCP (staging)"
PRODUCTION_DEPLOY = "Deploy to GCP (production)"


class Deploys:
    """Read GitHub Actions without making its availability a canary requirement."""

    def __init__(self, repo: str, token: str) -> None:
        self.api = f"https://api.github.com/repos/{repo}/actions"
        self.token = token
        self.available = True
        self.remaining = DEPLOY_WAIT_S

    def pages(self, path: str, key: str, deadline: float) -> Iterator[dict[str, Any]]:
        for page in count(1):
            timeout = min(10, deadline - time.monotonic())
            if timeout <= 0:
                raise TimeoutError
            request = urllib.request.Request(
                f"{self.api}/{path}&per_page=100&page={page}",
                headers={
                    "Accept": "application/vnd.github+json",
                    "Authorization": f"Bearer {self.token}",
                },
            )
            with urllib.request.urlopen(request, timeout=timeout) as response:
                items = json.load(response)[key]
                has_next = 'rel="next"' in response.headers.get("Link", "")
            yield from items
            if key != "jobs" or not has_next:
                return

    def activity(self, since: float | None, deadline: float) -> Iterator[bool]:
        """Yield False for completed overlaps and True for running deploys."""
        cutoff = datetime.fromtimestamp(time.time() - 86400, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        for workflow, filters in (
            ("ci.yml", "branch=main&event=push"),
            ("deploy.yml", "event=workflow_dispatch"),
        ):
            filters += "&status=in_progress" if since is None else ""
            path = f"workflows/{workflow}/runs?{filters}&created=%3E%3D{cutoff}"
            for run in self.pages(path, "workflow_runs", deadline):
                if run["status"] == "completed" and not self.since(run["updated_at"], since):
                    continue
                jobs = f"runs/{run['id']}/jobs?filter=latest"
                known_environment = False
                for job in self.pages(jobs, "jobs", deadline):
                    name = job["name"]
                    known_environment |= name.startswith((STAGING_DEPLOY, PRODUCTION_DEPLOY))
                    if not name.startswith(STAGING_DEPLOY):
                        continue
                    if job["status"] == "in_progress":
                        yield True
                    elif (
                        job["status"] == "completed"
                        and job["conclusion"] != "skipped"
                        and self.since(job["completed_at"], since)
                    ):
                        yield False

                # The runs API omits dispatch inputs. Infer the environment from the job name.
                if workflow == "deploy.yml" and not known_environment:
                    status = run["status"]
                    if status in ("in_progress", "completed"):
                        yield status == "in_progress"

    @staticmethod
    def since(timestamp: str | None, since: float | None) -> bool:
        if since is None or not timestamp:
            return False
        return datetime.fromisoformat(timestamp).timestamp() >= since

    def wait(self, since: float | None = None) -> bool:
        """Wait for running deploys. Return true for a deploy overlapping the question."""
        if not self.available:
            return False
        now = time.monotonic()
        deadline = now + self.remaining
        # A failed check still needs one overlap lookup when little or no time is left to poll.
        lookup_deadline = max(deadline, now + 10)
        overlapped = False
        try:
            if not self.token:
                raise ValueError("GITHUB_TOKEN is missing")
            while time.monotonic() < lookup_deadline:
                running = False
                for running in self.activity(since, lookup_deadline):
                    overlapped |= since is not None
                    if running:
                        break
                remaining = deadline - time.monotonic()
                if not running or remaining <= 0:
                    break
                since = None  # After finding a deploy, poll only for current activity.
                time.sleep(min(DEPLOY_POLL_S, remaining))
        except (OSError, http.client.HTTPException, ValueError, KeyError, TypeError) as error:
            cause = error.reason if isinstance(error, urllib.error.URLError) else error
            if not isinstance(cause, TimeoutError) or time.monotonic() < lookup_deadline:
                print("Warning: GitHub deploy lookup failed", type(error).__name__, file=sys.stderr)
                self.available = False
                return False
        self.remaining = max(0, deadline - time.monotonic())
        return overlapped


@dataclass
class Check:
    backend: str
    channel: str
    ok: bool = False
    reason: str | None = None
    seconds: float | None = None
    cost_usd: str | None = None
    reply: str | None = None
    model_ids: list[str] | None = None
    recorded_backend: str | None = None
    problem: str | None = None
    sent: str | None = None
    thread: str | None = None
    started: float | None = None


def gcloud(*args: str, stdin: str | None = None) -> str:
    return subprocess.run(
        ["gcloud", *args, f"--project={PROJECT}"],
        input=stdin,
        capture_output=True,
        text=True,
        check=True,
    ).stdout


def qa_token() -> str:
    token = gcloud("secrets", "versions", "access", "latest", "--secret=DISCORD_QA_BOT_TOKEN")
    return token.strip()


class Discord:
    def __init__(self, token: str) -> None:
        self.token = token

    def call(self, method: str, path: str, body: dict[str, object] | None = None) -> object:
        request = urllib.request.Request(
            API + path,
            method=method,
            data=None if body is None else json.dumps(body).encode(),
            headers={
                "Authorization": f"Bot {self.token}",
                "Content-Type": "application/json",
                "User-Agent": "daimon-canary (1.0)",
            },
        )
        for attempt in range(4):
            try:
                with urllib.request.urlopen(request, timeout=20) as response:
                    return json.load(response)
            except urllib.error.HTTPError as error:
                if error.code != 429 or attempt == 3:
                    raise
                time.sleep(float(error.headers.get("Retry-After", "2")))
        raise AssertionError("unreachable")


def words(message: dict[str, object]) -> str:
    """A message's text: its content, or a card's text, which lives in its components."""
    found: list[str] = []

    def walk(items: object) -> None:
        for item in cast(list[object], items) if isinstance(items, list) else ():
            if isinstance(item, dict):
                part = cast(dict[str, object], item)
                if part.get("type") == 10:
                    found.append(str(part.get("content", "")))
                walk(part.get("components"))

    content = str(message.get("content") or "")
    if not content:
        walk(message.get("components"))
    return (content or "\n".join(found)).strip()


def body(text: str) -> str:
    """``text`` without its small `-# ` lines: the agent's name above, the summary under."""
    return "\n".join(line for line in text.split("\n") if not line.startswith("-# ")).strip()


def working(message: dict[str, Any]) -> bool:
    """Daimon's working card, which the answer follows."""
    return body(words(message)).strip("*").lower().startswith(PROGRESS)


def finishing(message: dict[str, Any]) -> bool:
    """The finished card the answer usually lands below: a "Done." box or a bare summary.

    The answer posts below the card, then the card is deleted. A tool-only turn keeps
    its "Done." box, so this is the reply only when nothing follows it in time.
    """
    text = body(words(message))
    boxed = int(str(message.get("flags") or 0)) & CARD_FLAG
    return not text or bool(boxed and text == "Done.")


FINISH_GRACE_S = 20.0
"""How long a finished card may stand alone before the canary judges it as the reply."""


def answered(text: str) -> bool:
    """The requested answer, and nothing else: a failure notice never matches."""
    return body(text).strip(".!*`'\"").lower() == "done"


def ask(discord: Discord, check: Check, label: str, wait_s: float) -> None:
    """Post the canary question and wait for Daimon's settled answer in the thread
    Daimon opens on that message (its id is the message's id)."""
    # The clock starts before the post, so a slow post response counts too.
    started = check.started = time.time()
    sent = discord.call(
        "POST",
        f"/channels/{check.channel}/messages",
        {"content": f"<@{DAIMON_BOT}> {PROMPT} ({label})"},
    )
    assert isinstance(sent, dict)
    check.sent = str(cast(dict[str, object], sent)["id"])
    check.thread = check.sent
    finished_at: float | None = None
    while time.time() - started < wait_s:
        time.sleep(5)
        try:
            replies = discord.call("GET", f"/channels/{check.thread}/messages?limit=50")
        except urllib.error.HTTPError as error:
            if error.code == 404:  # the thread is not open yet
                continue
            raise
        assert isinstance(replies, list)
        shown = [
            reply
            for reply in reversed(cast(list[dict[str, Any]], replies))  # oldest first
            if reply["author"]["id"] == DAIMON_BOT and words(reply) and not working(reply)
        ]
        reply = next((r for r in shown if not finishing(r)), None)
        if reply is None and shown:
            finished_at = finished_at or time.time()
            if time.time() - finished_at >= FINISH_GRACE_S:
                reply = shown[-1]
        if reply is None:
            continue
        text = words(reply)
        check.reply, check.seconds = text[:200], round(time.time() - started, 1)
        if finishing(reply):
            check.problem = "Daimon finished without posting an answer"
        elif not answered(text):
            check.problem = "Daimon's reply is not the requested answer"
        return
    check.problem = f"no answer within {wait_s:.0f} s"


def settled_reply_problem(discord: Discord, thread: str) -> str | None:
    """Check all of Daimon's messages once the turn outcome is committed."""
    path = f"/channels/{thread}/messages?limit=100"
    page = path
    while True:
        response = discord.call("GET", page)
        assert isinstance(response, list)
        replies = cast(list[dict[str, Any]], response)
        for reply in replies:
            if reply["author"]["id"] != DAIMON_BOT:
                continue
            if reply.get("attachments"):
                return "Daimon posted an attachment"
            if working(reply) or finishing(reply):
                continue
            text = words(reply)
            if "isn't available" in body(text).lower().replace("’", "'"):
                return "Daimon reported an unavailable model"
            if not answered(text):
                return "Daimon's reply is not the requested answer"
        if len(replies) < 100:
            return None
        page = f"{path}&before={replies[-1]['id']}"


OUTCOME_SQL = (
    "SELECT o.channel_id, o.thread_id, o.reason, o.duration_ms, "
    "o.cost_usd::text AS cost_usd, o.started_at, o.model_ids, "
    # A slot can move to another provider. Match the generation for this turn's native session.
    "(SELECT b.provider FROM journal_session j JOIN provider_binding b "
    "ON b.binding_id = j.binding_id AND b.tenant_id = j.tenant_id "
    "WHERE j.tenant_id = o.tenant_id AND j.session_id = o.session_id "
    "AND b.binding->'native_refs'->>'session' = o.session_id "
    "ORDER BY b.generation DESC LIMIT 1) AS backend "
    "FROM turn_outcomes o WHERE o.platform = 'discord' AND o.thread_id = ANY(:threads) "
    "ORDER BY o.started_at"
)

QUERY = """
import asyncio, json
from daimon.core.config import load_settings
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
WANTED = json.loads({wanted!r})
SQL = {sql!r}
async def main():
    url = load_settings().database.url
    url = url.get_secret_value() if hasattr(url, "get_secret_value") else str(url)
    engine = create_async_engine(url)
    async with engine.connect() as connection:
        await connection.execute(text("SET TRANSACTION READ ONLY"))
        rows = (await connection.execute(text(SQL), {{"threads": WANTED}})).mappings().all()
    print("CANARY_ROWS " + json.dumps([dict(r) for r in rows], default=str))
asyncio.run(main())
"""


def outcomes(threads: list[str]) -> list[dict[str, object]]:
    """The outcome rows of exactly these canary threads, read in a worker container.
    Thread ids are Discord snowflakes, checked before they leave."""
    assert threads and all(t.isdigit() for t in threads)
    code = base64.b64encode(
        QUERY.format(wanted=json.dumps(threads), sql=OUTCOME_SQL).encode()
    ).decode()
    remote = (
        "sudo docker exec -i $(sudo docker ps -q --filter name=daimon-workers"
        " --filter name=daimon-discord | head -1) "
        f"python -c \"import base64;exec(base64.b64decode('{code}'))\""
    )
    out = gcloud(
        "compute",
        "ssh",
        WORKERS_VM,
        f"--zone={ZONE}",
        "--tunnel-through-iap",
        "--quiet",
        f"--command={remote}",
    )
    for line in out.splitlines():
        if line.startswith("CANARY_ROWS "):
            return json.loads(line.removeprefix("CANARY_ROWS "))
    raise RuntimeError("the outcome query printed no rows line")


def settle(checks: list[Check], wait_s: float = 60.0) -> list[dict[str, object]]:
    """Read until every answered canary turn has its outcome row (it is committed
    after the reply), or `wait_s` passes."""
    threads = [c.thread for c in checks if c.thread is not None]
    if not threads:
        return []
    deadline = time.time() + wait_s
    while True:
        rows = outcomes(threads)
        have = {str(r["thread_id"]) for r in rows}
        pending = [c for c in checks if c.problem is None and c.thread not in have]
        if not pending or time.time() > deadline:
            return rows
        time.sleep(10)


def judge(check: Check, rows: list[dict[str, object]] | None, limit_s: float) -> None:
    """`rows` is None under `--no-outcomes`: the reply alone decides."""
    if check.problem is not None:
        return
    waited_s = check.seconds or 0.0
    if rows is None:
        if waited_s < limit_s:
            check.ok = True
        else:
            check.problem = f"the answer took {waited_s:.0f} s, not under {limit_s:.0f} s"
        return
    mine = [row for row in rows if str(row["thread_id"]) == check.thread]
    if len(mine) != 1:
        check.problem = f"{len(mine)} outcome rows for the canary thread, expected 1"
        return
    row = mine[0]
    check.reason = str(row["reason"])
    check.cost_usd = None if row["cost_usd"] is None else str(row["cost_usd"])
    backend = row.get("backend")
    check.recorded_backend = str(backend) if backend is not None else None
    models = row.get("model_ids")
    model_ids = cast(list[object], models) if isinstance(models, list) else []
    check.model_ids = [str(model) for model in model_ids]
    prefixes = MODEL_PREFIXES.get(check.backend, ())
    duration_s = int(str(row["duration_ms"] or 0)) / 1000
    if row["channel_id"] != check.channel:
        check.problem = "the outcome row names another channel"
    elif check.reason != "completed":
        check.problem = f"the turn ended {check.reason}, not completed"
    elif check.recorded_backend is None:
        check.problem = "the outcome row has no backend for this session"
    elif check.recorded_backend != check.backend:
        check.problem = "the outcome row names another backend"
    elif not model_ids:
        check.problem = "the outcome row recorded no models"
    elif not all(isinstance(model, str) and model.startswith(prefixes) for model in model_ids):
        check.problem = "the outcome row records a model from another provider"
    elif not (duration_s < limit_s and waited_s < limit_s):
        check.problem = (
            f"the answer took {waited_s:.0f} s (turn {duration_s:.0f} s), not under {limit_s:.0f} s"
        )
    else:
        check.ok = True


def report(
    check: Check, env: str, run_url: str | None, *, superseded_by_deploy: bool = False
) -> None:
    payload = {
        "event": "canary.turn",
        "env": env,
        "run_url": run_url,
        **{k: v for k, v in asdict(check).items() if k != "started"},
    }
    if superseded_by_deploy:
        payload["superseded_by_deploy"] = True
    print(json.dumps(payload))
    gcloud(
        "logging",
        "write",
        "daimon-canary",
        json.dumps(payload),
        "--payload-type=json",
        f"--severity={'INFO' if check.ok or superseded_by_deploy else 'ERROR'}",
    )


def run(
    checks: list[Check],
    limit: float,
    wait_s: float,
    read_outcomes: bool,
    *,
    output_settle_s: float = 15.0,
) -> None:
    """Every failure lands on a check, so each backend is still reported."""
    try:
        discord = Discord(qa_token())
    except Exception as error:
        for check in checks:
            check.problem = f"canary setup failed: {type(error).__name__}"
        return
    label = "canary " + datetime.now(UTC).strftime("%H:%MZ")

    def one(check: Check) -> None:
        try:
            ask(discord, check, label, wait_s)
        except Exception as error:
            check.problem = f"asking failed: {type(error).__name__}"

    with ThreadPoolExecutor(len(checks)) as pool:
        list(pool.map(one, checks))
    try:
        rows = settle(checks) if read_outcomes else None
    except Exception as error:
        for check in checks:
            check.problem = check.problem or f"outcome read failed: {type(error).__name__}"
        return
    for check in checks:
        judge(check, rows, limit)
    if rows is None:
        return
    passed = [(check, check.thread) for check in checks if check.ok and check.thread is not None]
    if not passed:
        return
    # Discord can post files from the detached output sweep after the outcome commits.
    time.sleep(output_settle_s)
    for check, thread in passed:
        try:
            check.problem = settled_reply_problem(discord, thread)
        except Exception as error:
            check.problem = f"settled reply read failed: {type(error).__name__}"
        check.ok = check.problem is None


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--backend", action="append", choices=sorted(CHANNELS))
    parser.add_argument("--limit", type=float, default=180.0, help="seconds an answer may take")
    parser.add_argument("--run-url", default=None)
    parser.add_argument("--env", default="staging", help="the environment named in each log entry")
    parser.add_argument(
        "--wait-for-deploys", metavar="OWNER/REPO", help="wait for staging deploys and retry once"
    )
    parser.add_argument(
        "--no-outcomes",
        action="store_true",
        help="judge by the reply alone, for a deployment the canary cannot reach over IAP",
    )
    parser.add_argument(
        "--force-fail",
        action="store_true",
        help="judge against a 0 s limit, so every backend fails and the alert fires",
    )
    args = parser.parse_args()
    if not (PROJECT and DAIMON_BOT and CHANNELS) or not (args.no_outcomes or ZONE and WORKERS_VM):
        parser.error("set the CANARY_* environment variables the docstring names")
    checks = [Check(b, CHANNELS[b]) for b in (args.backend or sorted(CHANNELS))]
    deploys = None
    if args.wait_for_deploys and not args.force_fail:
        deploys = Deploys(args.wait_for_deploys, os.environ.get("GITHUB_TOKEN", ""))
        deploys.wait()
    limit = 0.0 if args.force_fail else args.limit
    read_outcomes = not args.no_outcomes
    while True:
        run(checks, limit, args.limit, read_outcomes)
        failed = any(not check.ok for check in checks)
        retry = False
        if failed and deploys is not None:
            first_question = min((c.started for c in checks if c.started is not None), default=None)
            retry = first_question is not None and deploys.wait(first_question)
        reported = True
        for check in checks:
            try:
                report(check, args.env, args.run_url, superseded_by_deploy=retry)
            except Exception as error:
                label = "superseded " if retry else ""
                failure = f"{check.backend}: {type(error).__name__}"
                print(f"{label}report failed for {failure}", file=sys.stderr)
                reported = False
        if not retry:
            return 0 if reported and not failed else 1
        checks = [Check(check.backend, check.channel) for check in checks]
        deploys = None


if __name__ == "__main__":
    sys.exit(main())
