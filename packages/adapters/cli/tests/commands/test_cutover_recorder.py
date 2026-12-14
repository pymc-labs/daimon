"""`daimon cutover recorder import`: the switch's hand-over of the meeting recorder's sign-ins,
against a strict fake recorder (`daimon.testing.recorder_tools`). A dry run sends nothing; a
real run reads each person's sign-in once, saves it only for the one person with that linked
email, and renews only through the claim-first rule; a second run changes nothing. No
secret reaches the output or a log line. Synthetic workspace, people and tokens."""

from __future__ import annotations

import base64
import json
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from daimon.adapters.cli.commands.cutover import cutover_app
from daimon.core import recorder_handover
from daimon.core.history_copy import RECORDER_KEY, RECORDER_RECONNECT, RECORDER_RENEWING
from daimon.core.key_home import SavedKey, copy_key
from daimon.core.stores import external_ids, space_keys
from daimon.core.stores.external_ids import EMAIL, ExternalId
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.recorder_tools import refused_arguments
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs
from typer.testing import CliRunner

NOW = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
SIGN_IN = "https://signin.bluedothq.com/oauth/token"
WEBHOOK = "whsec_" + base64.b64encode(b"synthetic-signing-key-01234567").decode()
CLI = CliRunner(env={"COLUMNS": "300", "NO_COLOR": "1", "TERM": "dumb"})


def _sign_in(n: int | str, minutes: float, url: str = SIGN_IN) -> dict[str, str]:
    return {
        "access_token": f"access-{n}-0123456789abcdef",
        "refresh_token": f"refresh-{n}-0123456789abcdef",
        "client_id": "client-1",
        "token_url": url,
        "expires_at": (NOW + timedelta(minutes=minutes)).isoformat(),
    }


FILE: dict[str, Any] = {
    "workspace": {
        **_sign_in("ws", 10, "https://auth.bluedothq.com/token"),
        "webhook_secret": WEBHOOK,
    },
    "people": [
        _sign_in(0, 10),  # the recorder fails to answer for it
        _sign_in(1, 10),  # Ana's
        _sign_in(2, 10),  # an email no one here has
        _sign_in(3, 0.25),  # too near its end to be read
        _sign_in(4, 0.75),  # Bo's, due: renewed claim first once saved
    ],
}
WHOSE = {
    "access-1-0123456789abcdef": "Ana@Example.test",
    "access-2-0123456789abcdef": "zed@example.test",
    "access-4-0123456789abcdef": "bo@example.test",
}
SECRETS = (
    WEBHOOK,
    *(v for e in (FILE["workspace"], *FILE["people"]) for k, v in e.items() if "token" in k),
    "renewed-access-4",
    "renewed-refresh-4",
    "ana@example.test",
    "bo@example.test",
    "zed@example.test",
)


@dataclass
class Recorder:
    """The recorder's sign-in host and its tools, strict about each tool's arguments."""

    seen: list[httpx.Request] = field(default_factory=list[httpx.Request])
    renew_status: int = 200
    """What the sign-in host answers a renewal: 400 refuses it, 429 asks to wait."""
    limited: frozenset[str] = frozenset()
    """Access tokens whose reads the recorder answers 429 (asked to wait)."""

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.seen.append(request)
        if request.url.host == "signin.bluedothq.com":
            if self.renew_status != 200:
                return httpx.Response(self.renew_status, headers={"retry-after": "60"})
            answer = {
                "access_token": "renewed-access-4",
                "refresh_token": "renewed-refresh-4",
                "expires_in": 900,
            }
            return httpx.Response(200, json=answer)
        assert request.url.host == "app.bluedothq.com", request.url
        token = request.headers["authorization"].removeprefix("Bearer ")
        if token == "access-0-0123456789abcdef":
            return httpx.Response(500)
        if token in self.limited:
            return httpx.Response(429, headers={"retry-after": "60"})
        body = json.loads(request.content)
        if body["method"] != "tools/call":
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": body.get("id"), "result": {}})
        params = body["params"]
        refused = refused_arguments(params["name"], params["arguments"])
        assert refused is None, refused
        assert params["name"] == "get_current_user"
        result = {"structuredContent": {"id": "u", "email": WHOSE[token]}}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    def client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(self.handler))

    def renewals(self) -> list[bytes]:
        return [r.content for r in self.seen if r.url.host == "signin.bluedothq.com"]

    def sent_with(self, n: int) -> int:
        """Requests of any kind made with sign-in `n`'s access token."""
        bearer = f"Bearer access-{n}-0123456789abcdef"
        return sum(1 for r in self.seen if r.headers.get("authorization") == bearer)

    def read_with(self, n: int) -> int:
        """Tool calls made with sign-in `n`'s access token."""
        bearer = f"Bearer access-{n}-0123456789abcdef"
        return sum(
            1
            for r in self.seen
            if r.headers.get("authorization") == bearer
            and json.loads(r.content).get("method") == "tools/call"
        )


class Lines(list[str]):
    def __call__(self, line: str) -> None:
        self.append(line)


@dataclass
class Place:
    tenant_id: uuid.UUID
    ana: uuid.UUID
    bo: uuid.UUID


async def _place(sessions: async_sessionmaker[AsyncSession]) -> Place:
    async with sessions.begin() as db:
        tenant = await make_tenant(db, workspace_id="900000000000000077")
        people: list[uuid.UUID] = []
        for email in ("ana@example.test", "bo@example.test"):
            account = await make_account(db, tenant=tenant)
            await external_ids.link(
                db, tenant_id=tenant.id, account_id=account.id,
                tie=ExternalId(EMAIL, email, "google_sign_in"),
            )  # fmt: skip
            people.append(account.id)
    return Place(tenant.id, *people)


async def _run(
    sessions: async_sessionmaker[AsyncSession],
    place: Place,
    recorder: Recorder,
    *,
    dry_run: bool,
    out: Lines,
    file: Mapping[str, Any] = FILE,
) -> int:
    return await recorder_handover.run(
        sessions,
        out,
        tenant_id=place.tenant_id,
        given=recorder_handover.parse(file),
        dry_run=dry_run,
        http=recorder.client(),
        now=lambda: NOW,
    )


async def _saved(
    sessions: async_sessionmaker[AsyncSession], place: Place
) -> dict[str, tuple[str, str] | None]:
    async with sessions() as s:
        found: dict[str, tuple[str, str] | None] = {}
        for name, account in (("ana", place.ana), ("bo", place.bo)):
            row = await space_keys.read_person_copy_key(
                s, tenant_id=place.tenant_id, account_id=account, name=RECORDER_KEY
            )
            found[name] = None if row is None else (row.access_token, row.version)
        key = await copy_key(s, place.tenant_id, RECORDER_KEY)
        found["workspace"] = (
            (str(key.values["refresh_token"]), key.version) if isinstance(key, SavedKey) else None
        )
    return found


def _no_secret(lines: list[str], logs: Sequence[Mapping[str, Any]]) -> None:
    shown = "\n".join(lines) + "\n" + "\n".join(repr(e) for e in logs)
    for secret in SECRETS:
        assert secret not in shown.lower() and secret[:12] not in shown


async def test_a_dry_run_sends_nothing_and_writes_nothing(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = schema_sessionmaker
    place = await _place(sessions)
    recorder, out = Recorder(), Lines()
    with capture_logs() as logs:
        assert await _run(sessions, place, recorder, dry_run=True, out=out) == 1
    assert recorder.seen == [], "no read, and no renewal"
    assert await _saved(sessions, place) == {"ana": None, "bo": None, "workspace": None}
    assert out[0] == "workspace: would be saved"
    assert "people[3]: not saved: its access token has ended" in out[4]
    assert out[-1] == (
        "Dry run: 5 people's sign-ins: 0 already saved, 4 to read and match, 1 ended. "
        "Nothing was sent or written."
    )
    _no_secret(out, logs)


async def test_sign_ins_are_saved_by_the_recorder_s_email_once_and_a_second_run_changes_nothing(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """One read per sign-in; one person's failure leaves the others alone; an email no one
    here has saves nothing; a token too near its end sends nothing; a due one is renewed only
    once saved, claim first. Running again sends no renewal, rereads none already saved, and
    writes nothing."""
    sessions = schema_sessionmaker
    place = await _place(sessions)
    recorder, out = Recorder(), Lines()
    with capture_logs() as logs:
        assert await _run(sessions, place, recorder, dry_run=False, out=out) == 1
    assert out[:6] == [
        "workspace: saved",
        "people[0]: not saved: the recorder did not answer",
        "people[1]: saved",
        "people[2]: not saved: the recorder's email for it is no one's linked email here, or "
        "more than one person's",
        "people[3]: not saved: its access token has ended, so it can't be read; nothing was sent",
        "people[4]: saved; it was due and is renewed",
    ]
    assert out[-1] == (
        "Saved 3 sign-ins; 0 already saved, 0 kept as newer, 1 matched no one, 1 ended, "
        "1 failed, 0 not tried. Written: 3."
    )
    # One read each; people[0]'s recorder fails before its call, people[3]'s sends nothing.
    assert [recorder.read_with(n) for n in range(5)] == [0, 1, 1, 0, 1]
    assert recorder.renewals() == [
        b"grant_type=refresh_token&refresh_token=refresh-4-0123456789abcdef&client_id=client-1"
    ]
    first = await _saved(sessions, place)
    assert first["ana"] is not None and first["ana"][0] == "access-1-0123456789abcdef"
    assert first["bo"] is not None and first["bo"][0] == "renewed-access-4"
    assert first["workspace"] is not None and first["workspace"][0] == "refresh-ws-0123456789abcdef"

    again, before = Lines(), len(recorder.seen)
    with capture_logs() as more:
        assert await _run(sessions, place, recorder, dry_run=False, out=again) == 1
    assert again[0] == "workspace: already saved; unchanged"
    assert again[2] == "people[1]: already saved; unchanged"
    assert again[5] == "people[4]: a sign-in that ends later is saved; kept"
    assert again[-1].endswith(" Nothing changed.")
    assert await _saved(sessions, place) == first
    later = recorder.seen[before:]
    assert not [r for r in later if r.url.host == "signin.bluedothq.com"], "no renewal"
    assert recorder.read_with(1) == 1, "found already saved without a call"
    assert recorder.read_with(4) == 2, "renewed since, so read once more to find whose"
    _no_secret(out + again, [*logs, *more])


async def test_the_workspace_s_sign_in_waits_for_a_renewal_and_replaces_a_refused_one(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A workspace sign-in being renewed is left alone; one the recorder refused is replaced
    even when it ends later, keeping its webhook signing secret when the file has none."""
    sessions = schema_sessionmaker
    place = await _place(sessions)
    later = (NOW + timedelta(hours=1)).isoformat()
    file = recorder_handover.parse(
        {"workspace": _sign_in("new", 10, "https://auth.bluedothq.com/token")}
    )
    for mark, outcome in ((RECORDER_RENEWING, "busy"), (RECORDER_RECONNECT, "replaced")):
        async with sessions.begin() as s:
            await space_keys.save_copy_key(
                s,
                tenant_id=place.tenant_id,
                name=RECORDER_KEY,
                values={
                    **_sign_in("old", 0),
                    "expires_at": later,
                    "webhook_secret": WEBHOOK,
                    mark: True,
                },
            )
        said = await recorder_handover.hand_over(
            sessions, place.tenant_id, file, Recorder().client(), dry_run=False
        )
        assert [r.outcome for r in said] == [outcome]
    async with sessions() as s:
        key = await copy_key(s, place.tenant_id, RECORDER_KEY)
    assert isinstance(key, SavedKey)
    assert key.values["access_token"] == "access-new-0123456789abcdef"
    assert key.values["webhook_secret"] == WEBHOOK and RECORDER_RECONNECT not in key.values


@pytest.mark.parametrize("older", [False, True], ids=["saved", "replaced"])
async def test_a_sign_in_the_recorder_refuses_to_renew_after_the_save_counts_as_not_saved(
    schema_sessionmaker: async_sessionmaker[AsyncSession], older: bool
) -> None:
    """The outcome is the state at the end: Bo's due sign-in is saved (or replaces his older
    one), its renewal is refused and the renewal removes it, so the run says not saved, counts
    it as failed, not saved, and exits 1. What the run changed is said apart from that: one
    written (in place of an older one) and removed since, never "Nothing changed.". The exit
    code is the one the command exits with (`run` returns it)."""
    sessions = schema_sessionmaker
    place = await _place(sessions)
    if older:
        async with sessions.begin() as s:
            await space_keys.save_person_copy_key(
                s,
                tenant_id=place.tenant_id,
                account_id=place.bo,
                name=RECORDER_KEY,
                access_token="access-old-0123456789abcdef",
                refresh_token="refresh-old-0123456789abcdef",
                client_id="client-1",
                token_endpoint=SIGN_IN,
                expires_at=NOW + timedelta(minutes=0.5),
            )
    recorder, out = Recorder(renew_status=400), Lines()
    with capture_logs() as logs:
        code = await _run(
            sessions, place, recorder, dry_run=False, out=out, file={"people": [_sign_in(4, 0.75)]}
        )
    assert code == 1
    assert out == [
        "people[0]: not saved: it was saved, then the recorder refused to renew it, so it was "
        "removed; the person signs in again"
        + ("; the older one it replaced is gone too" if older else ""),
        "Saved 0 sign-ins; 0 already saved, 0 kept as newer, 0 matched no one, 0 ended, "
        "1 failed, 0 not tried. Written: 1"
        + (", 1 in place of older ones" if older else "")
        + "; removed since: 1.",
    ]
    assert (await _saved(sessions, place))["bo"] is None
    _no_secret(out, logs)
    assert "-old-" not in "\n".join(out) + repr(logs), "nor the older sign-in's tokens"


@pytest.mark.parametrize("at", ["read", "renewal"])
async def test_a_wait_the_recorder_asks_for_stops_the_run_at_the_read_or_the_renewal(
    schema_sessionmaker: async_sessionmaker[AsyncSession], at: str
) -> None:
    """A 429 at the read of whose a sign-in is (Bo's, not due) or at the renewal of a due one
    stops the run: that entry says what it reached (nothing saved, or saved but not renewed,
    its claim let go), and the next sign-in in the file is not sent anything at all."""
    sessions = schema_sessionmaker
    place = await _place(sessions)
    limited = at == "read"
    recorder = Recorder(
        renew_status=200 if limited else 429,
        limited=frozenset({"access-4-0123456789abcdef"}) if limited else frozenset(),
    )
    file = {"people": [_sign_in(4, 10 if limited else 0.75), _sign_in(1, 10)]}
    out = Lines()
    with capture_logs() as logs:
        assert await _run(sessions, place, recorder, dry_run=False, out=out, file=file) == 1
    first = (
        "not tried: the recorder asked to wait; run again later"
        if limited
        else "saved; it was due, but the recorder asked to wait, so it is not renewed yet; the "
        "copy renews it after"
    )
    assert out[:2] == [f"people[0]: {first}", "people[1]: not tried: the recorder asked to wait; "
                       "run again later"]  # fmt: skip
    assert out[-1].endswith(
        f"0 failed, {2 if limited else 1} not tried."
        + (" Nothing changed." if limited else " Written: 1.")
    )
    assert recorder.sent_with(1) == 0, "nothing sent for the sign-in after the wait"
    assert len(recorder.renewals()) == (0 if limited else 1)
    async with sessions() as s:
        bo = await space_keys.read_person_copy_key(
            s, tenant_id=place.tenant_id, account_id=place.bo, name=RECORDER_KEY
        )
    if limited:
        assert bo is None
    else:
        assert bo is not None and bo.access_token == "access-4-0123456789abcdef"
        assert bo.claimed_at is None, "the claim is let go, so the copy renews it after"
    _no_secret(out, logs)


@pytest.mark.parametrize("whose", ["person", "workspace"])
async def test_a_save_never_writes_over_a_renewal_saved_between_its_read_and_its_insert(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    whose: str,
) -> None:
    """The first read finds nothing; before the insert, another writer (the copy's renewal, or
    a second import) commits a newer sign-in. The insert then writes nothing, the save reads
    again, finds the newer one ending later, and keeps it: the newer tokens stand."""
    sessions = schema_sessionmaker
    place = await _place(sessions)
    newer = {**_sign_in("newer", 60), "token_url": "https://auth.bluedothq.com/token"}
    calls = 0

    async def renewal_lands() -> None:
        async with sessions.begin() as other:
            if whose == "workspace":
                await space_keys.save_copy_key(
                    other, tenant_id=place.tenant_id, name=RECORDER_KEY, values=newer
                )
            else:
                await space_keys.save_person_copy_key(
                    other,
                    tenant_id=place.tenant_id,
                    account_id=place.ana,
                    name=RECORDER_KEY,
                    access_token=newer["access_token"],
                    refresh_token=newer["refresh_token"],
                    client_id="client-1",
                    token_endpoint=SIGN_IN,
                    expires_at=NOW + timedelta(minutes=60),
                )

    read, read_person = copy_key, space_keys.read_person_copy_key
    if whose == "workspace":

        async def first_read_then_renewal(*args: Any) -> Any:
            nonlocal calls
            calls += 1
            found = await read(*args)
            if calls == 1:
                await renewal_lands()
            return found

        monkeypatch.setattr(recorder_handover, "copy_key", first_read_then_renewal)
        file: dict[str, Any] = {"workspace": _sign_in("ws", 10, "https://auth.bluedothq.com/token")}
    else:

        async def first_person_read_then_renewal(*args: Any, **kwargs: Any) -> Any:
            nonlocal calls
            calls += 1
            found = await read_person(*args, **kwargs)
            if calls == 1:
                await renewal_lands()
            return found

        monkeypatch.setattr(space_keys, "read_person_copy_key", first_person_read_then_renewal)
        file = {"people": [_sign_in(1, 10)]}
    said = await recorder_handover.hand_over(
        sessions, place.tenant_id, recorder_handover.parse(file), Recorder().client(),
        dry_run=False, now=lambda: NOW,
    )  # fmt: skip
    assert [r.outcome for r in said] == ["kept"] and calls == 2
    async with sessions() as s:
        if whose == "workspace":
            key = await read(s, place.tenant_id, RECORDER_KEY)
            assert isinstance(key, SavedKey) and key.values["access_token"] == newer["access_token"]
        else:
            row = await read_person(
                s, tenant_id=place.tenant_id, account_id=place.ana, name=RECORDER_KEY
            )
            assert row is not None and row.access_token == newer["access_token"]


@pytest.mark.parametrize(
    ("entry", "key", "value", "said"),
    [
        (("people", 0), "token_url", "https://elsewhere.example.test/t", "people[0]: token_url"),
        (("people", 0), "expires_at", "soon", "people[0]: expires_at"),
        (("people", 0), "expires_at", "0001-01-01T00:00:00+05:00", "people[0]: expires_at"),
        (("workspace", None), "webhook_secret", "plain", "workspace: webhook_secret"),
        (
            ("workspace", None),
            "webhook_secret",
            "whsec_" + "not base64!",
            "workspace: webhook_secret",
        ),
        (("people", 1), "refresh_token", None, "people[1]: refresh_token"),
        (("people", 1), "ana@example.test", "x", "people[1]: has a field that is not part"),
        (("workspace", None), WEBHOOK, True, "workspace: has a field that is not part"),
        ((None, None), "refresh-1-0123456789abcdef", 1, "the file has a field that is not part"),
    ],
    ids=[
        "address",
        "time",
        "time-out-of-range",
        "secret",
        "secret-key",
        "missing",
        "email-as-key",
        "secret-as-key",
        "token-as-top-level-key",
    ],
)
def test_a_bad_file_is_refused_before_anything_by_its_place_never_a_key_or_value(
    tmp_path: Path, entry: tuple[str | None, int | None], key: str, value: object, said: str
) -> None:
    """Each error names the entry's place and, for a known field, its fixed name; an unknown
    key is never repeated, whatever it holds (an email, a signing secret, a token)."""
    given: dict[str, Any] = json.loads(json.dumps(FILE))
    where, n = entry
    row: dict[str, Any] = given if where is None else given[where] if n is None else given[where][n]
    if value is None:
        del row[key]
    else:
        row[key] = value
    path = tmp_path / "sign-ins.json"
    path.write_text(json.dumps(given))
    with capture_logs() as logs:
        result = CLI.invoke(
            cutover_app,
            ["recorder", "import", "--tenant", str(uuid.uuid4()), "--file", str(path)],
        )
    assert result.exit_code == 2 and said in " ".join(result.output.split())
    _no_secret([result.output], logs)


@pytest.mark.parametrize(
    ("text", "said"),
    [
        # Cut inside a person's refresh token: the parser's own message would quote around it.
        (json.dumps(FILE).split("refresh-1-")[0] + "refresh-1-0123456789abc", "not JSON (line 1"),
        # Nested past what the parser takes: it gives up, or reads to the end and says where.
        # Which one depends on the Python build, so only the fixed start is checked here.
        ("[" * 100_000, "not JSON"),
    ],
    ids=["cut-in-a-secret", "nested-too-deep"],
)
def test_a_file_from_standard_input_that_is_not_json_says_where_never_what(
    text: str, said: str
) -> None:
    with capture_logs() as logs:
        result = CLI.invoke(
            cutover_app,
            ["recorder", "import", "--tenant", str(uuid.uuid4()), "--file", "-"],
            input=text,
        )
    assert result.exit_code == 2 and said in " ".join(result.output.split())
    _no_secret([result.output], logs)


def test_a_parser_that_gives_up_on_the_file_gets_the_fixed_line(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def gives_up(_text: str) -> object:
        raise RecursionError("maximum recursion depth exceeded")

    parser = SimpleNamespace(loads=gives_up, JSONDecodeError=json.JSONDecodeError)
    monkeypatch.setattr(recorder_handover, "json", parser)
    with pytest.raises(recorder_handover.FileError, match=r"^not JSON that can be read\.$"):
        recorder_handover.loads("[")
