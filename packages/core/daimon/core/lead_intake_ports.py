"""Bounded Gmail/HubSpot/Discord transports for the native intake coordinator."""

from __future__ import annotations

import base64
import json
import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from types import MappingProxyType
from typing import Any, Final, Literal, cast, overload
from urllib.parse import quote

import httpx
from daimon.core.lead_intake import (
    GMAIL_MESSAGE_ID_PATTERN,
    IntakeConfig,
    LeadDealCandidate,
    LeadProgress,
    LeadSource,
    get_relevant_deals,
    is_gmail_message_id,
    select_matching_opportunity,
    step_posts_in_thread,
)
from daimon.core.lead_intake_service import (
    DealWaiting,
    EffectRequest,
    ReviewRequired,
    VerifiedSource,
)
from daimon.core.lead_source import decode_email, has_registration_request

_DISCORD_LINK = re.compile(
    r"https://(?:\w+\.)?discord(?:app)?\.com/channels/(\d+)/(\d+)(?:/(\d+))?/?"
)
_GMAIL: Final = "https://gmail.googleapis.com/gmail/v1/users/me/"
_GMAIL_TOKEN: Final = "https://oauth2.googleapis.com/token"
#: The same Gmail message-id rule checks both the id and the whole request path.
_MESSAGE: Final = re.compile(rf"messages/{GMAIL_MESSAGE_ID_PATTERN}")
_MODIFY: Final = re.compile(rf"messages/{GMAIL_MESSAGE_ID_PATTERN}/modify")
#: A scan's window in Unix seconds, signed: a window from 1970-01-01 starts `after:-1`.
_WINDOW: Final = re.compile(r"in:anywhere after:-?\d+ before:-?\d+")
_LISTING: Final = (
    frozenset({"q", "includeSpamTrash", "maxResults"}),
    frozenset({"q", "includeSpamTrash", "maxResults", "pageToken"}),
)
#: The one change lead intake makes to a mail: marked read and archived.
_ARCHIVE: Final[Mapping[str, object]] = MappingProxyType({"removeLabelIds": ("INBOX", "UNREAD")})


def _deal_for_post(
    objects: list[dict[str, Any]], *, guild: str, channel: str, post: str
) -> dict[str, Any] | None:
    """The one open deal whose Discord link names this lead's post, if exactly one does.

    The link is the post (`/channels/<guild>/<channel>/<post>`) or its thread, whose id is
    the post's (`/channels/<guild>/<post>`), in this lead's server and sales channel.
    """

    def names_post(link: object) -> bool:
        match = _DISCORD_LINK.fullmatch(str(link or "").strip())
        if match is None or match[1] != guild:
            return False
        if match[3] is None:
            return match[2] == post
        return match[2] == channel and match[3] == post

    linked = [
        r
        for r in objects
        if post
        and names_post(r["properties"].get("discord_lead_thread"))
        and str(r["properties"].get("hs_is_closed")).lower() != "true"
    ]
    return linked[0] if len(linked) == 1 else None


def _message_path(message_id: str) -> str:
    if not is_gmail_message_id(message_id):
        raise ValueError("message_id_invalid")
    return f"messages/{message_id}"


def _allowed(
    method: str, path: str, params: Mapping[str, str], payload: Mapping[str, object] | None
) -> bool:
    """Lead intake's own Gmail requests, and nothing else: the mailbox's address, a listing of
    message ids for a scan's window, one message raw or minimal, and one message marked read
    and archived."""
    if method == "GET" and payload is None:
        if path == "profile":
            return not params
        if path == "messages":
            return (
                frozenset(params) in _LISTING
                and _WINDOW.fullmatch(params["q"]) is not None
                and params["includeSpamTrash"] == "true"
                and params["maxResults"] == "100"
            )
        return _MESSAGE.fullmatch(path) is not None and params in (
            {"format": "raw"},
            {"format": "minimal"},
        )
    return (
        method == "POST"
        and not params
        and _MODIFY.fullmatch(path) is not None
        and payload == _ARCHIVE
    )


def _frozen(value: object) -> object:
    """`value` with every list a tuple and every mapping read-only, so a checked request is
    sent as it was checked."""
    if isinstance(value, Mapping):
        items = cast(Mapping[object, object], value).items()
        return MappingProxyType({k: _frozen(v) for k, v in items})
    if isinstance(value, (list, tuple)):
        return tuple(_frozen(v) for v in cast(list[object], value))
    return value


def _thawed(value: object) -> object:
    """A frozen payload as JSON for the request body."""
    if isinstance(value, Mapping):
        return {k: _thawed(v) for k, v in cast(Mapping[str, object], value).items()}
    if isinstance(value, tuple):
        return [_thawed(v) for v in cast(tuple[object, ...], value)]
    return value


@dataclass(frozen=True)
class _GmailRequest:
    """One request the mailbox may send with lead intake's credential: refused as it is made,
    `ValueError("gmail_request_not_allowed")`, unless it is one of lead intake's own
    (`_allowed`). Its parameters and body are copied read-only, so nothing changes it
    between the check and the send."""

    method: Literal["GET", "POST"]
    path: str
    params: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))
    payload: Mapping[str, object] | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "params", _frozen(self.params))
        if self.payload is not None:
            object.__setattr__(self, "payload", _frozen(self.payload))
        if not _allowed(self.method, self.path, self.params, self.payload):
            raise ValueError("gmail_request_not_allowed")


class _Mailbox:
    """Lead intake's one way into Gmail with its own credential, and only for its own work: the
    mailbox's address, a bounded listing of message ids, one message whole or its labels, and
    one message marked read and archived. The credential goes with a `_GmailRequest` alone, so
    no other request is ever sent with it; a refresh credential goes once to Google's token
    endpoint for an access token.

    `holds`, when given, is awaited before the token refresh and before every Gmail request,
    and refuses by raising: a workflow step's attempt that was cancelled or reclaimed sends
    nothing more."""

    def __init__(
        self,
        client: httpx.AsyncClient,
        token: str,
        refresh: dict[str, str] | None,
        holds: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        self._client = client
        self._token = token
        self._refresh = refresh
        self._holds = holds

    async def _held(self) -> None:
        if self._holds is not None:
            await self._holds()

    async def _send(
        self, request: _GmailRequest, *, missing: bool = False
    ) -> dict[str, Any] | None:
        if self._refresh is not None:
            await self._held()
            refreshed = await self._client.post(
                _GMAIL_TOKEN, data={"grant_type": "refresh_token", **self._refresh}
            )
            refreshed.raise_for_status()
            self._token = str(refreshed.json()["access_token"])
            self._refresh = None
        await self._held()
        response = await self._client.request(
            request.method,
            _GMAIL + request.path,
            headers={"Authorization": f"Bearer {self._token}"},
            json=_thawed(request.payload),
            params=dict(request.params),
        )
        if missing and response.status_code == 404:
            return None
        response.raise_for_status()
        return response.json() if response.content else {}

    async def address(self) -> str:
        profile = await self._send(_GmailRequest("GET", "profile"))
        assert profile is not None
        return str(profile["emailAddress"])

    async def ids(
        self, start: datetime, end: datetime, cursor: str | None
    ) -> tuple[list[str], str | None]:
        params = {
            "q": f"in:anywhere after:{int(start.timestamp()) - 1} before:{int(end.timestamp())}",
            "includeSpamTrash": "true",
            "maxResults": "100",
        }
        if cursor:
            params["pageToken"] = cursor
        page = await self._send(_GmailRequest("GET", "messages", params))
        assert page is not None
        return [str(item["id"]) for item in page.get("messages", [])], page.get("nextPageToken")

    async def message(self, message_id: str) -> dict[str, Any]:
        found = await self._send(_GmailRequest("GET", _message_path(message_id), {"format": "raw"}))
        assert found is not None
        return found

    async def labels(self, message_id: str) -> set[str] | None:
        """The message's labels; None when it is gone. An answer for another message, or with
        labels it cannot read, is `ReviewRequired`: never taken as the mail's own."""
        found = await self._send(
            _GmailRequest("GET", _message_path(message_id), {"format": "minimal"}), missing=True
        )
        if found is None:
            return None
        labels: object = found.get("labelIds", [])
        if (
            found.get("id") != message_id
            or not isinstance(labels, list)
            or not all(isinstance(label, str) for label in cast(list[object], labels))
        ):
            raise ReviewRequired("message_mismatch")
        return set(cast(list[str], labels))

    async def archive(self, message_id: str) -> None:
        await self._send(_GmailRequest("POST", f"{_message_path(message_id)}/modify", {}, _ARCHIVE))


Provider = Literal["hubspot", "discord"]


class HttpIntakePorts:
    """Credentials are coordinator-owned, never mounted in an agent vault. Gmail is reached
    only through the mailbox's own requests (`_Mailbox`); `request` serves HubSpot and Discord.

    No automatic HTTP retries: every create has a committed durable intent and
    uncertain responses return to the coordinator's recovery path.
    """

    def __init__(
        self,
        client: httpx.AsyncClient,
        *,
        gmail_token: str,
        hubspot_token: str,
        discord_token: str,
        gmail_refresh_credentials: dict[str, str] | None = None,
        gmail_holds: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        self.client = client
        self.mailbox = _Mailbox(client, gmail_token, gmail_refresh_credentials, gmail_holds)
        self.tokens = {
            "hubspot": hubspot_token,
            "discord": f"Bot {discord_token}",
        }
        self.hosts = {
            "hubspot": "https://api.hubapi.com/",
            "discord": "https://discord.com/api/v10/",
        }

    @overload
    async def request(
        self,
        provider: Provider,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
        params: dict[str, str] | None = None,
        missing: Literal[False] = False,
    ) -> dict[str, Any]: ...

    @overload
    async def request(
        self,
        provider: Provider,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
        params: dict[str, str] | None = None,
        *,
        missing: Literal[True],
    ) -> dict[str, Any] | None: ...

    async def request(
        self,
        provider: Provider,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
        params: dict[str, str] | None = None,
        missing: bool = False,
    ) -> dict[str, Any] | None:
        if provider not in self.hosts:
            # The mailbox's credential never rides a general request (`_Mailbox`).
            raise ValueError("provider_not_allowed")
        response = await self.client.request(
            method,
            self.hosts[provider] + path,
            headers={
                "Authorization": ("" if provider == "discord" else "Bearer ")
                + self.tokens[provider]
            },
            json=payload,
            params=params,
        )
        if missing and response.status_code == 404:
            return None
        response.raise_for_status()
        return response.json() if response.content else {}

    async def source(
        self, config: IntakeConfig, source: LeadSource, actor_id: str | None
    ) -> VerifiedSource:
        if source.kind == "gmail":
            _message_path(source.message_id)
            address = await self.mailbox.address()
            if address.strip().casefold() != (source.mailbox or "").strip().casefold():
                raise ValueError("mailbox_mismatch")
            message = await self.mailbox.message(source.message_id)
            if message["id"] != source.message_id:
                raise ValueError("message_mismatch")
            if int(message["internalDate"]) < int(config.reconciliation_start.timestamp() * 1000):
                raise ValueError("source_before_activation")
            if address.strip().casefold() != config.gmail_mailbox.casefold():
                raise ValueError("configured_mailbox_mismatch")
            decoded = decode_email(str(message["raw"]))
            # Retain a reconstructed MIME without any attachment payloads.
            raw = base64.urlsafe_b64encode(decoded.text.encode()).decode()
            return VerifiedSource(
                source=source,
                text=decoded.text,
                raw=raw,
                recipients=tuple(decoded.recipients),
                attachments=decoded.attachments,
                has_unread_part_to_hold=decoded.has_unread_part_to_hold,
                sender_name=decoded.sender_name,
                sender_address=decoded.sender_address,
                subject=decoded.subject,
            )
        channel = await self.request("discord", "GET", f"channels/{source.channel_id}")
        if str(channel["id"]) != source.channel_id:
            raise ValueError("source_channel_mismatch")
        if channel.get("guild_id") is None and channel.get("parent_id"):
            channel = await self.request("discord", "GET", f"channels/{channel['parent_id']}")
        if str(channel.get("guild_id")) != config.guild_id:
            raise ValueError("source_guild_mismatch")
        message = await self.request(
            "discord", "GET", f"channels/{source.channel_id}/messages/{source.message_id}"
        )
        if (
            str(message["id"]) != source.message_id
            or str(message["channel_id"]) != source.channel_id
            or str(message["author"]["id"]) != actor_id
            or message["author"].get("bot", False)
            or not has_registration_request(str(message["content"]))
        ):
            raise ValueError("explicit_author_registration_required")
        return VerifiedSource(source=source, text=str(message["content"]))

    async def _require_mailbox(self, config: IntakeConfig, error: type[Exception]) -> None:
        """The Gmail token must still belong to the configured mailbox."""
        if (await self.mailbox.address()).casefold() != config.gmail_mailbox.casefold():
            raise error("configured_mailbox_mismatch")

    async def scan(
        self, config: IntakeConfig, start: datetime, end: datetime, cursor: str | None
    ) -> tuple[list[str], str | None]:
        await self._require_mailbox(config, ValueError)
        return await self.mailbox.ids(start, end, cursor)

    async def _crm_check(self, config: IntakeConfig) -> None:
        portal = await self.request("hubspot", "GET", "account-info/v3/details")
        if str(portal["portalId"]) != config.portal_id:
            raise ReviewRequired("portal_mismatch")
        for kind, name in (
            ("companies", "daimon_company_identity"),
            ("deals", "daimon_intake_identity"),
        ):
            prop = await self.request("hubspot", "GET", f"crm/v3/properties/{kind}/{name}")
            if prop.get("hasUniqueValue") is not True:
                raise ReviewRequired("unique_schema_required")

    async def _objects(self, kind: str, properties: str) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        cursor = ""
        seen: set[str] = set()
        while True:
            page = await self.request(
                "hubspot",
                "GET",
                f"crm/v3/objects/{kind}",
                params={
                    "limit": "100",
                    "properties": properties,
                    **({"after": cursor} if cursor else {}),
                },
            )
            result.extend(cast("list[dict[str, Any]]", page["results"]))
            cursor = str(page.get("paging", {}).get("next", {}).get("after", ""))
            if not cursor:
                return result
            if cursor in seen or len(result) > 100_000:
                raise ValueError("crm_pagination_limit")
            seen.add(cursor)

    async def _associations(self, kind: str, identity: str, target: str) -> set[str]:
        found: set[str] = set()
        after = ""
        seen: set[str] = set()
        while True:
            page = await self.request(
                "hubspot",
                "GET",
                f"crm/v4/objects/{kind}/{identity}/associations/{target}",
                params={"limit": "500", **({"after": after} if after else {})},
            )
            found.update(str(row["toObjectId"]) for row in page.get("results", []))
            after = str(page.get("paging", {}).get("next", {}).get("after", ""))
            if not after:
                return found
            if after in seen:
                raise ValueError("association_cursor_repeated")
            seen.add(after)

    async def _messages(self, channel: str) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        before = ""
        for _ in range(100):
            page = cast(
                "list[dict[str, Any]]",
                await self.request(
                    "discord",
                    "GET",
                    f"channels/{channel}/messages",
                    params={"limit": "100", **({"before": before} if before else {})},
                ),
            )
            result.extend(page)
            if len(page) < 100:
                return result
            before = str(page[-1]["id"])
        raise ReviewRequired("discord_recovery_scan_incomplete")

    async def recover(self, config: IntakeConfig, effect: EffectRequest) -> str | None:
        step, p = effect.step, effect.payload
        if step == "starter_resolution":
            bot = await self.request("discord", "GET", "users/@me")
            matches = [
                m
                for m in await self._messages(p.get("channel") or config.channel_id)
                if str(m["author"]["id"]) == str(bot["id"])
                and str(m.get("content", "")) == p["content"]
                and str(m.get("timestamp", "")) >= p["accepted_at"]
            ]
            if p["selected"]:
                return (
                    p["selected"] if any(str(m["id"]) == p["selected"] for m in matches) else None
                )
            return "absent" if not matches else None
        if step == "thread":
            channel = await self.request("discord", "GET", f"channels/{p['starter']}", missing=True)
            if channel is not None:
                if str(channel.get("parent_id")) != (p.get("channel") or config.channel_id):
                    raise ReviewRequired("thread_parent_mismatch")
                return str(channel["id"])
            return None
        if step == "starter" or step_posts_in_thread(step):
            if p.get("_uncertain") != "True":
                return None
            channel_id = (
                (p.get("channel") or config.channel_id) if step == "starter" else p["thread"]
            )
            bot = await self.request("discord", "GET", "users/@me")
            posted = [
                m
                for m in await self._messages(channel_id)
                if str(m["author"]["id"]) == str(bot["id"])
            ]
            matches = [m for m in posted if str(m.get("nonce", "")) == effect.key[:24]]
            if len(matches) > 1:
                raise ReviewRequired("duplicate_discord_effect")
            if matches:
                return str(matches[0]["id"])
            if step == "starter":
                if p.get("_uncertain_peer") == "True":
                    raise ReviewRequired("starter_candidates_require_human")
                since = datetime.fromisoformat(p["_accepted_at"]) - timedelta(seconds=60)
                claimed = cast("list[str]", json.loads(p.get("_claimed", "[]")))
                matches = [
                    m
                    for m in posted
                    if str(m.get("content", "")).strip() == p["content"].strip()
                    and m.get("timestamp")
                    and datetime.fromisoformat(str(m["timestamp"])) >= since
                    and str(m["id"]) not in claimed
                ]
                if len(matches) == 1:
                    return str(matches[0]["id"])
                raise ReviewRequired("uncertain_write")
            if step.startswith("follow_up:"):
                # A shared thread: its own post is the one with its exact text since it was
                # stored, whatever else the thread holds.
                since = datetime.fromisoformat(p["_accepted_at"]) - timedelta(seconds=60)
                claimed = set(cast("list[str]", json.loads(p.get("_claimed", "[]"))))
                posted = [m for m in posted if str(m["id"]) not in claimed]
                same = [
                    m
                    for m in posted
                    if str(m.get("content", "")) == p["content"]
                    and m.get("timestamp")
                    and datetime.fromisoformat(str(m["timestamp"])) >= since
                ]
                if "after" in p:
                    # A later part has no words of its own: it is the bot's post right after
                    # the part before, or, with its text found anywhere else, a person's call.
                    after = sorted(
                        (m for m in posted if int(m["id"]) > int(p["after"])),
                        key=lambda m: int(m["id"]),
                    )
                    if after and str(after[0].get("content", "")) == p["content"]:
                        return str(after[0]["id"])
                    if same:
                        raise ReviewRequired("uncertain_write")
                elif len(same) > 1:
                    raise ReviewRequired("duplicate_discord_effect")
                elif same:
                    return str(same[0]["id"])
                p["_safe_dossier_absence"] = "True"
                return None
            prefix = cast("list[str]", json.loads(p["_prefix"]))
            ordered = sorted(
                [m for m in posted if m.get("type", 0) == 0], key=lambda m: int(m["id"])
            )
            visible = [str(m.get("content", "")) for m in ordered]
            if visible[: len(prefix)] == prefix:
                return str(ordered[len(prefix) - 1]["id"])
            if visible == prefix[:-1]:
                p["_safe_dossier_absence"] = "True"
                return None
            raise ReviewRequired("dossier_history_review")
        if step == "archive":
            _message_path(p["message"])
            await self._require_mailbox(config, ReviewRequired)
            labels = await self.mailbox.labels(p["message"])
            if labels is None:  # deleted: nothing is left to mark read or archive
                return p["message"]
            return p["message"] if not labels & {"INBOX", "UNREAD"} else None
        await self._crm_check(config)
        if step.startswith("association:"):
            kind = step.split(":")[1]
            return (
                p["target"]
                if p["target"] in await self._associations("deals", p["deal"], kind)
                else None
            )
        kind = {"company": "companies", "contact": "contacts", "deal": "deals"}[step]
        prop = {
            "company": "daimon_company_identity",
            "contact": "email",
            "deal": "daimon_intake_identity",
        }[step]
        value = p["email"] if step == "contact" else effect.key
        selected = p.get("selected")
        if selected:
            approved = await self.request(
                "hubspot",
                "GET",
                f"crm/v3/objects/{kind}/{selected}",
                params={"properties": "hs_is_closed"},
                missing=True,
            )
            if (
                not approved
                or str(approved["id"]) != selected
                or approved.get("archived")
                or str(approved.get("properties", {}).get("hs_is_closed")).lower() == "true"
            ):
                raise ReviewRequired("selected_record_unavailable")
        record = await self.request(
            "hubspot",
            "GET",
            f"crm/v3/objects/{kind}/{quote(value, safe='')}",
            params={"idProperty": prop, "properties": "hs_is_closed"}
            if step == "deal"
            else {"idProperty": prop},
            missing=True,
        )
        if record and selected and str(record["id"]) != selected:
            raise ReviewRequired("approved_selection_conflicts_with_recovery")
        if selected:
            return selected
        if record:
            if record.get("archived") or (
                step == "deal"
                and str(record.get("properties", {}).get("hs_is_closed")).lower() == "true"
            ):
                raise ReviewRequired("closed_or_archived_crm_record")
            return str(record["id"])
        if step == "company":
            objects = await self._objects(kind, "name,domain,hs_additional_domains")
            matches = [
                r
                for r in objects
                if p["domain"]
                in {
                    str(r["properties"].get("domain") or "").casefold().rstrip("."),
                    *str(r["properties"].get("hs_additional_domains") or "").casefold().split(";"),
                }
            ]
            names = [
                r
                for r in objects
                if str(r["properties"].get("name", "")).casefold() == p["name"].casefold()
            ]
            if len(matches) > 1 or (not matches and names):
                raise ReviewRequired(
                    "company_ambiguous. Candidate companies: "
                    + ", ".join(
                        f"{r['properties'].get('name') or ''} ({r['id']})"
                        for r in (matches or names)
                    )
                )
            return str(matches[0]["id"]) if matches else None
        if step == "deal":
            objects = await self._objects(
                kind, "dealname,description,hs_is_closed,discord_lead_thread"
            )
            company = await self._associations("companies", p["company"], "deals")
            contact = await self._associations("contacts", p["contact"], "deals")
            post = p.get("thread_url", "").rstrip("/").rpartition("/")[2]
            own = _deal_for_post(
                objects, guild=config.guild_id, channel=config.channel_id, post=post
            )
            if own is not None:
                # A deal another tool made for this lead's own post is this lead's deal, a
                # separate opportunity or not; the association steps attach its records.
                return str(own["id"])
            if p.get("adopt_only") == "True":
                # That tool makes the deal and has not yet; writing one would make a second.
                return None
            candidates = get_relevant_deals(
                [
                    LeadDealCandidate(
                        id=str(r["id"]),
                        name=str(r["properties"].get("dealname") or ""),
                        description=str(r["properties"].get("description") or ""),
                        is_closed=str(r["properties"].get("hs_is_closed")).lower() == "true",
                        company_ids=[p["company"]] if str(r["id"]) in company else [],
                        contact_ids=[p["contact"]] if str(r["id"]) in contact else [],
                    )
                    for r in objects
                ],
                company_id=p["company"],
                contact_id=p["contact"],
                company_name=p["company_name"],
                company_domain=p["domain"],
                opportunity_description=p["description"],
            )
            if p["separate"] != "True" and any(
                not c.company_ids and not c.contact_ids for c in candidates
            ):
                raise ReviewRequired(
                    "orphan_opportunity_review. Candidate deals: "
                    + ", ".join(f"{c.name} ({c.id})" for c in candidates)
                )
            match = select_matching_opportunity(
                candidates,
                p["description"],
                LeadProgress(separate_opportunity_confirmed=p["separate"] == "True"),
            )
            if match.requires_review:
                raise ReviewRequired(
                    "opportunity_ambiguous. Candidate deals: "
                    + ", ".join(f"{c.name} ({c.id})" for c in candidates)
                )
            if (
                not match.deal_id
                and config.attribution_property
                and (value := p.get("attribution_value"))
            ):
                definition = await self.request(
                    "hubspot",
                    "GET",
                    f"crm/v3/properties/deals/{quote(config.attribution_property, safe='')}",
                    missing=True,
                )
                if not definition or value not in {
                    option["value"]
                    for option in definition.get("options", [])
                    if not option.get("hidden")
                }:
                    raise ReviewRequired(
                        "Attribution is not a valid HubSpot option; review the explicit evidence"
                    )
            return match.deal_id
        return None

    def replay_safe(self, effect: EffectRequest) -> bool:
        # Called only after recover validated portal/schema and read remote state.
        # CRM unique properties/contact email, one thread per starter, label sets
        # and association PUTs provide provider-enforced duplicate prevention.
        if step_posts_in_thread(effect.step):
            return effect.payload.get("_safe_dossier_absence") == "True"
        return effect.step in {
            "company",
            "contact",
            "deal",
            "thread",
            "archive",
        } or effect.step.startswith("association:")

    async def write(self, config: IntakeConfig, effect: EffectRequest) -> str:
        step, p = effect.step, effect.payload
        if step == "starter" or step_posts_in_thread(step):
            channel = (p.get("channel") or config.channel_id) if step == "starter" else p["thread"]
            # Discord's allowlist controls actual pings even for malicious source text. A
            # routed enquiry tags its route's people, never the sales channel's.
            notify = (
                cast("list[str]", json.loads(p["notify"]))
                if "notify" in p
                else list(config.notifier_user_ids)
            )
            payload = dict(
                content=p["content"],
                nonce=effect.key[:24],
                enforce_nonce=True,
                allowed_mentions={"parse": [], "users": [] if step == "starter" else notify},
            )
            # The earlier lead's thread: gone is a person's call, never a new thread.
            if (
                step.startswith("follow_up:")
                and await self.request("discord", "GET", f"channels/{channel}", missing=True)
                is None
            ):
                raise ReviewRequired("earlier_thread_unreachable")
            response = await self.request(
                "discord", "POST", f"channels/{channel}/messages", payload
            )
            return str(response["id"])
        if step == "thread":
            response = await self.request(
                "discord",
                "POST",
                f"channels/{p.get('channel') or config.channel_id}/messages/{p['starter']}/threads",
                {"name": p["title"][:100], "auto_archive_duration": 10080},
            )
            return str(response["id"])
        if step == "archive":
            _message_path(p["message"])
            await self._require_mailbox(config, ReviewRequired)
            # Read and archived: the mail leaves the inbox decided.
            await self.mailbox.archive(p["message"])
            return p["message"]
        await self._crm_check(config)
        if step.startswith("association:"):
            kind = step.split(":")[1]
            await self.request(
                "hubspot",
                "PUT",
                f"crm/v4/objects/deals/{p['deal']}/associations/default/{kind}/{p['target']}",
            )
            if p["target"] not in await self._associations("deals", p["deal"], kind):
                raise ValueError("association_readback_missing")
            return p["target"]
        kind = {"company": "companies", "contact": "contacts", "deal": "deals"}[step]
        if step == "company":
            properties = {
                "name": p["name"],
                "domain": p["domain"],
                "daimon_company_identity": effect.key,
            }
        elif step == "contact":
            properties = {"email": p["email"]}
        else:
            properties = {
                **config.deal_fields,
                "dealname": p["name"],
                "description": p["description"],
                "pipeline": config.pipeline,
                "dealstage": config.stage,
                "daimon_intake_identity": effect.key,
                "discord_lead_thread": p["thread_url"],
            }
        if step == "deal" and p.get("adopt_only") == "True":
            raise DealWaiting("deal_waiting")
        if step == "deal" and config.attribution_property and (value := p.get("attribution_value")):
            properties[config.attribution_property] = value
        response = await self.request(
            "hubspot", "POST", f"crm/v3/objects/{kind}", {"properties": properties}
        )
        # Read back the committed remote identity before declaring success.
        remote_id = str(response["id"])
        await self.request("hubspot", "GET", f"crm/v3/objects/{kind}/{remote_id}")
        return remote_id
