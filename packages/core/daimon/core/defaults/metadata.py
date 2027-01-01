"""MA metadata tagging + display_title construction for the defaults pipeline."""

from __future__ import annotations

import hashlib
import json
import unicodedata
import uuid
from collections.abc import Iterable, Mapping
from typing import Any, Final

from daimon.core.ma_metadata_keys import MA_METADATA_KEY_ACCOUNT as MA_METADATA_KEY_ACCOUNT
from daimon.core.ma_metadata_keys import (
    MA_METADATA_KEY_CHAT_SESSION as MA_METADATA_KEY_CHAT_SESSION,
)
from daimon.core.ma_metadata_keys import MA_METADATA_KEY_MANAGED as MA_METADATA_KEY_MANAGED
from daimon.core.ma_metadata_keys import MA_METADATA_KEY_NAME as MA_METADATA_KEY_NAME
from daimon.core.ma_metadata_keys import MA_METADATA_KEY_TENANT as MA_METADATA_KEY_TENANT

MA_METADATA_KEY_PRIVATE_DM = "daimon_private_dm"
# A routine's session carries the private-DM stamp as "routine:<id>": as with a
# DM, no admin reads it from the hub; its owner still does,
# as any session of theirs (under its channel's seal).
_PRIVATE_ROUTINE_PREFIX = "routine:"


def private_routine_stamp(routine_id: uuid.UUID) -> str:
    return f"{_PRIVATE_ROUTINE_PREFIX}{routine_id}"


def is_private_routine_stamp(value: str) -> bool:
    return value.startswith(_PRIVATE_ROUTINE_PREFIX)


# A coding-tool conversation that can read company data carries it as "person:<account>":
# only that person, signed in to the hub, reads or continues it, never a key.
_PRIVATE_PERSON_PREFIX = "person:"


def private_person_stamp(account_id: uuid.UUID) -> str:
    return f"{_PRIVATE_PERSON_PREFIX}{account_id}"


def is_private_person_stamp(value: str) -> bool:
    return value.startswith(_PRIVATE_PERSON_PREFIX)


# Stamped on a session opened for a channel turn: the channel it runs in, the
# thread under it (when there is one), and -- once any of its turns ran sealed --
# the sealed id that sealed it (the channel, or a thread sealed on its own). The
# transcript tools judge a session against the current seal policy from the
# first two, and keep it inside the recorded seal from the third, so unsealing
# later never opens up a transcript written under the seal.
MA_METADATA_KEY_CHANNEL = "daimon_channel"
MA_METADATA_KEY_THREAD = "daimon_thread"
MA_METADATA_KEY_SEALED = "daimon_sealed"

# Only agent-chat-created sessions can be driven by headless MCP/hub callers.
MA_METADATA_KEY_AGENT_CHAT = "daimon_agent_chat"
# The seeded built-in agent (`defaults/agents/default.yaml`); it answers setup conversations.
BUILTIN_AGENT_NAME = "default"
# Set by an outside release pipeline that publishes the agent: the release's name,
# when it was cut (ISO 8601 with offset) and its https page. Daimon only reads them.
MA_METADATA_KEY_SOURCE_RELEASE = "source_release"
MA_METADATA_KEY_SOURCE_RELEASE_AT = "source_release_at"
MA_METADATA_KEY_SOURCE_RELEASE_URL = "source_release_url"
MA_METADATA_KEY_SPEC_HASH = "daimon_spec_hash"
MA_METADATA_KEY_ISOLATED = "daimon_isolated"
# Stamped on a copy a member made of the agent answering them: they own it, but the
# setup it inherited (prompt, connector URLs) stays an admin's to read, as on the source.
MA_METADATA_KEY_SETUP_HIDDEN = "daimon_setup_hidden"
# Stamped on the copy `set_channel_rule` makes, with the channel it was
# made for, so `archive_channel_copy` archives only such copies.
MA_METADATA_KEY_CHANNEL_COPY = "daimon_isolation_copy"
# Stamped on a reader variant (see `daimon.core.reader_agent`) with the
# source agent's spec-hash-or-fallback fingerprint, so a subsequent publish
# can tell "unchanged source, reuse the variant" from "source moved, update
# it" without re-deriving the whole spec first.
MA_METADATA_KEY_READER_OF = "daimon_reader_of"
# Stamped on a Managed Agents agent converted from a Daimon record, with the
# record's id, so a re-run after a crash adopts it instead of making another.
MA_METADATA_KEY_CONVERTED_FROM = "daimon_converted_from"
# A copy fork_agent made from a chat conversation names the agent it was copied from
# (its MA id) and that conversation (platform, channel, thread). Switching such a copy off its
# source's provider from that conversation hands the conversation to it, in one step
# with the confirmed switch (J1); nothing else reads these.
MA_METADATA_KEY_FORKED_FROM = "daimon_forked_from"
MA_METADATA_KEY_FORKED_IN = "daimon_forked_in"
# Also stamped on a reader variant: the source agent's names (its config name
# and its MA name, newline-separated). A reader answers as its source, so a
# pin on the source holds for the reader too (`daimon.core.agent_pins`).
MA_METADATA_KEY_READER_SOURCE = "daimon_reader_source"
# Stamped on an MA session created for a `BillingExempt` caller, with the
# `ExemptReason` as its value (see `daimon.core.turn.posture`). The usage sweep
# skips a session carrying it: the operator absorbs that usage, it is never
# debited to the tenant named by `daimon_tenant`. Absent on a billed session.
MA_METADATA_KEY_BILLING_EXEMPT = "daimon_billing_exempt"
# The parent channel whose budget the usage sweep attributes a session's spend
# to; for a DM, the channel it was moved from. Apart from `daimon_channel`,
# which drives the seal: a DM is budgeted to a channel it never runs in.
# Absent on MCP sessions and sessions with no channel.
MA_METADATA_KEY_BUDGET_CHANNEL = "daimon_budget_channel"
# The workflow run (and the lane's first step) a session works for: the usage sweep tags
# what it replays with them and rolls the cost up to the run.
MA_METADATA_KEY_WORKFLOW_RUN = "daimon_workflow_run"
MA_METADATA_KEY_WORKFLOW_STEP = "daimon_workflow_step"

# Marks a whole MA workspace as a throwaway one that the test-only workspace
# nuke is allowed to empty. Stamped on a single sentinel agent, never on a
# tenant resource — see `daimon.core.ma.find_workspace_disposable_sentinel`.
MA_METADATA_KEY_WORKSPACE = "daimon_workspace"
MA_METADATA_VALUE_WORKSPACE_DISPOSABLE = "disposable"


# The seeded agent's former name: apply renames it to `BUILTIN_AGENT_NAME` in place
# (the same agent, its `daimon_name` rewritten). Releases from before the rename
# treat a managed `default` as the seeded agent, so a rollback keeps working; this
# code still answers `daimon` with it. Never remove before every deployment has run the rename.
LEGACY_BUILTIN_AGENT_NAME: Final = "daimon"
# Names that mark the built-in agent only when it is managed: a workspace may own one.
BUILTIN_AGENT_NAMES: Final = frozenset({BUILTIN_AGENT_NAME, LEGACY_BUILTIN_AGENT_NAME})


def is_renamed_seeded_agent(metadata: Mapping[str, str]) -> bool:
    """True for a defaults-managed agent named `default`: the seeded agent after its rename."""
    name = unicodedata.normalize("NFKC", metadata.get(MA_METADATA_KEY_NAME, "")).casefold()
    return metadata.get(MA_METADATA_KEY_MANAGED) == "true" and name == BUILTIN_AGENT_NAME


def is_renamed_seeded_record(name: str, metadata: Mapping[str, str] | None) -> bool:
    """`is_renamed_seeded_agent` for a Daimon record, whose name is its own field.

    Releases before the rename rewrote only the record's `name`, not its stored
    `daimon_name`, so the record's `name` is the one judged here.
    """
    return is_renamed_seeded_agent({**(metadata or {}), MA_METADATA_KEY_NAME: name})


# A reader variant's name is its source's name plus this (`daimon.core.reader_agent`).
READER_NAME_SUFFIX: Final = "-reader"


def _fold(name: str) -> str:
    return unicodedata.normalize("NFKC", name).casefold()


def _source_names(source_name: str, source_metadata: Mapping[str, str]) -> set[str]:
    return {_fold(n) for n in (source_name, source_metadata.get(MA_METADATA_KEY_NAME, "")) if n}


def _named_reader_of(metadata: Mapping[str, str], sources: set[str]) -> bool:
    own = _fold(metadata.get(MA_METADATA_KEY_NAME, ""))
    return any(own == f"{source}{READER_NAME_SUFFIX}" for source in sources)


def is_reader_name_of(
    metadata: Mapping[str, str], *, source_name: str, source_metadata: Mapping[str, str]
) -> bool:
    """Whether the agent's `daimon_name` is `<source>-reader`, for one of the source's names."""
    return _named_reader_of(metadata, _source_names(source_name, source_metadata))


def is_reader_variant_of(
    metadata: Mapping[str, str], *, source_name: str, source_metadata: Mapping[str, str]
) -> bool:
    """Whether the agent's stamps make it the source's reader variant.

    `ensure_reader_variant` stamps `daimon_reader_of` on it, in the source's
    tenant, names it `<source>-reader` and lists the source's names in
    `daimon_reader_source`. The name and that list must both match one of the
    source's names (`source_name` or its `daimon_name`). A look-alike name
    without both stamps, a stamp naming another source, or another tenant's
    agent is not its reader. The stamps are not proof that Daimon made it:
    `daimon.core.reader_agent.daimon_made_readers` decides that.
    """
    tenant = metadata.get(MA_METADATA_KEY_TENANT)
    stamped = metadata.get(MA_METADATA_KEY_READER_SOURCE)
    if (
        not metadata.get(MA_METADATA_KEY_READER_OF)
        or not stamped
        or not tenant
        or tenant != source_metadata.get(MA_METADATA_KEY_TENANT)
    ):
        return False
    sources = _source_names(source_name, source_metadata)
    return _named_reader_of(metadata, sources & {_fold(n) for n in stamped.split("\n")})


def reader_name_prefix(name: str) -> str | None:
    """`name` without its `-reader` suffix, folded as agent names compare, or None."""
    folded = _fold(name)
    return folded.removesuffix(READER_NAME_SUFFIX) if folded.endswith(READER_NAME_SUFFIX) else None


def reader_name_source(name: str, agent_names: Iterable[str]) -> str | None:
    """The agent among `agent_names` whose reader variant would be named `name`, or None.

    A name ending in `-reader` whose prefix names no agent here is None: it is free.
    """
    prefix = reader_name_prefix(name)
    if prefix is None:
        return None
    return next((each for each in agent_names if each and _fold(each) == prefix), None)


def forked_in(platform: str | None, channel_id: str | None, thread_id: str | None) -> str:
    """A conversation as `MA_METADATA_KEY_FORKED_IN` records it."""
    return json.dumps([platform, channel_id, thread_id], separators=(",", ":"))


def account_id_from_metadata(raw: str | None) -> uuid.UUID | None:
    """Read the `daimon_account` stamp, treating anything unparseable as absent.

    MA metadata values are free-form strings written by several generations of
    this codebase; a value that is not a uuid means "this agent has no daimon
    account attached", which is exactly what an unstamped agent means too.
    """
    if raw is None:
        return None
    try:
        return uuid.UUID(raw)
    except ValueError:
        return None


def compute_spec_fingerprint(payload: dict[str, Any]) -> str:
    """Stable short digest of a JSON-serializable payload.

    Used by `reconcile_*` to decide whether MA's current shape equals the
    spec we'd write. Stamping this in metadata lets a subsequent reconcile
    skip the MA write entirely when nothing changed, instead of unconditionally
    bumping `agent.version` on every `defaults apply` (which runs on every
    scheduler boot — the L13 idempotency bug).

    The first 16 hex chars of sha256 over JSON with sort_keys=True. Collisions
    at 64 bits are negligible for this use case; false negatives (extra writes)
    are harmless, false positives (missed writes) would matter but are bounded
    by the birthday paradox at 2^32 inputs.
    """
    blob = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:16]


def build_metadata(
    *,
    tenant_id: uuid.UUID,
    name: str,
    account_id: uuid.UUID | None = None,
    managed: bool = False,
    spec_hash: str | None = None,
    isolated: bool = False,
) -> dict[str, str]:
    """Return the MA metadata tag for `(tenant_id, local_name)`.

    Used on every POST to `client.beta.agents.create` and
    `client.beta.environments.create` so LIST-by-client-filter can recover the
    daimon tenant and local name deterministically.

    When `account_id` is provided, stamp `daimon_account=str(account_id)` so
    the roster can be filtered to the invoking user's own agents.
    When `account_id` is `None`, the `daimon_account` key is omitted entirely —
    this preserves the "tenant-scoped / no account" semantics of the seeded
    default agent (everyone's agent).

    When `managed=True`, stamp `daimon_managed="true"` so the sweep pass can
    distinguish defaults-owned resources from user forks. Only the defaults
    reconcile callsites pass `managed=True`; CLI-create paths leave it unset
    so user forks are out of sweep scope.

    When `spec_hash` is provided, stamp `daimon_spec_hash=<hash>` so a
    subsequent reconcile can short-circuit to SKIPPED when MA's current
    metadata already carries the same hash (the L13 idempotency contract).

    When `isolated=True`, stamp `daimon_isolated="true"`. This is the stamp a
    tool reads back off the live MA agent (never the local spec object) to
    decide that a session for it must be created with no vault, no env-file
    mount and no memory store. It is the string `"true"` rather than a bool
    because MA metadata values are strings. Omitted entirely when `False`.
    """
    metadata: dict[str, str] = {
        MA_METADATA_KEY_TENANT: str(tenant_id),
        MA_METADATA_KEY_NAME: name,
    }
    if account_id is not None:
        metadata[MA_METADATA_KEY_ACCOUNT] = str(account_id)
    if managed:
        metadata[MA_METADATA_KEY_MANAGED] = "true"
    if spec_hash is not None:
        metadata[MA_METADATA_KEY_SPEC_HASH] = spec_hash
    if isolated:
        metadata[MA_METADATA_KEY_ISOLATED] = "true"
    return metadata


def agent_metadata_patch(
    held: Mapping[str, str], wanted: Mapping[str, str]
) -> dict[str, str | None]:
    """What an update sends so that an agent holding `held` gets the metadata `wanted`.

    An agent update patches metadata: a key it leaves out is kept, and only None deletes
    one. The isolated mark follows the agent's file both ways, so it is deleted here. Any
    other key that `wanted` lacks is kept: an owner, `daimon_managed`, another writer's key.
    """
    patch: dict[str, str | None] = dict(wanted)
    if MA_METADATA_KEY_ISOLATED in held:
        patch.setdefault(MA_METADATA_KEY_ISOLATED, None)
    return patch


# MA hard-enforced limit on skill display_title length (probed 2026-05-09).
_DISPLAY_TITLE_MAX = 64


def tenant_scoped_display_title(
    *, tenant_id: uuid.UUID, name: str, agent_name: str | None = None
) -> str:
    """Return the canonical tenant-owned skill display_title. THIS IS THE ONLY
    function allowed to produce a tenant-owned skill display_title — use it
    at every create/lookup/dedup/recovery site.

    Prefix is ``f"{str(tenant_id)[:8]}-"`` (9 chars). Body is ``name`` when
    ``agent_name`` is None (seeded shape) or ``f"{agent_name}/{name}"`` (synced shape).

    If prefix + body fits within _DISPLAY_TITLE_MAX (64 chars), return as-is.
    Otherwise truncate: ``f"{prefix}{body[:keep]}~{digest}"`` where ``digest`` is
    the first 4 hex chars of sha256 over the FULL untruncated body, and
    ``keep = 64 - len(prefix) - 5`` (the "~" plus 4 hex chars = 5). The hash is
    over the full body so two long names sharing a long prefix still get distinct
    titles.
    """
    prefix = f"{str(tenant_id)[:8]}-"
    body = name if agent_name is None else f"{agent_name}/{name}"
    full = f"{prefix}{body}"
    if len(full) <= _DISPLAY_TITLE_MAX:
        return full
    digest = hashlib.sha256(body.encode("utf-8")).hexdigest()[:4]
    keep = _DISPLAY_TITLE_MAX - len(prefix) - 5  # 5 = "~" + 4 hex chars
    return f"{prefix}{body[:keep]}~{digest}"


_TENANT_PREFIX_LEN = 9  # f"{str(tenant_id)[:8]}-"
_HEX = frozenset("0123456789abcdef")


def truncated_body_head(body: str) -> str | None:
    """The part `tenant_scoped_display_title` kept of a body it shortened, else None."""
    keep = _DISPLAY_TITLE_MAX - _TENANT_PREFIX_LEN - 5
    shortened = len(body) == keep + 5 and body[keep] == "~" and set(body[keep + 1 :]) <= _HEX
    return body[:keep] if shortened else None


def skill_owner_candidates(
    body: str, *, stored_owner: str | None, agent_names: Iterable[str]
) -> frozenset[str]:
    """The agents a tenant skill may be scoped to; empty for a library skill.

    `stored_owner` (the agent its upload row names) wins. Otherwise the title
    is read: a long `agent/name` body is shortened and may have lost its "/",
    so every known agent whose name the kept part could begin counts too, and a
    caller hiding skills hides on doubt.
    """
    if stored_owner is not None:
        return frozenset({stored_owner})
    owner, sep, _ = body.partition("/")
    owners: set[str] = {owner} if sep else set()
    head = truncated_body_head(body)
    if head is not None:
        owners |= {name for name in agent_names if f"{name}/".startswith(head)}
    return frozenset(owners)


def find_conflicting_skill_body(
    *, existing_bodies: list[str], name: str, agent_name: str | None
) -> str | None:
    """Return the first existing skill body whose MA mount name would collide
    with creating a skill called ``name`` under the given shape, else None.

    MA mounts skills by their internal name (the terminal segment of the
    display_title body), not the full display_title — two distinct skill
    resources with the same terminal name attached to one agent make session
    creation fail with a mount collision. Bodies are tenant-stripped
    display_title bodies (see :func:`strip_tenant_prefix`).

    Rules:
    - Creating a registry skill (``agent_name is None``): any agent-scoped body
      (``"agent/name"``) with the same terminal name conflicts — registry skills
      are attachable to any agent, including that one. An exact registry-shape
      match is NOT a conflict; that is the update-in-place path.
    - Creating an agent-scoped skill: only an exact registry-shape body
      conflicts. Other agents' scoped skills never mount alongside this one.
    """
    for body in existing_bodies:
        is_scoped = "/" in body
        terminal_name = body.rsplit("/", 1)[-1]
        if terminal_name != name:
            continue
        if agent_name is None and is_scoped:
            return body
        if agent_name is not None and not is_scoped:
            return body
    return None


def find_mount_collision(
    *, skill_ids: list[str], body_by_skill_id: dict[str, str]
) -> tuple[str, list[str]] | None:
    """Return ``(mount_name, bodies)`` for the first mount path that two or
    more of ``skill_ids`` would share, else None.

    ``body_by_skill_id`` maps a tenant's custom skill ids to their
    tenant-stripped display_title bodies; ids absent from the map (anthropic
    built-ins, foreign tenants) are skipped — their mounts cannot collide with
    tenant-owned names. The mount name is the body's terminal path segment.
    """
    bodies_by_mount: dict[str, list[str]] = {}
    for skill_id in skill_ids:
        body = body_by_skill_id.get(skill_id)
        if body is None:
            continue
        bodies_by_mount.setdefault(body.rsplit("/", 1)[-1], []).append(body)
    for mount_name, bodies in bodies_by_mount.items():
        if len(bodies) > 1:
            return mount_name, bodies
    return None


def strip_tenant_prefix(*, tenant_id: uuid.UUID, display_title: str) -> str | None:
    """Strip the tenant id-8 prefix from a display_title and return the body.

    Prefix-matches against the KNOWN ``tenant_id`` — never splits on "-" (names
    like ``cli-auth`` contain dashes). Returns the remainder on match, None
    otherwise. None means "not this tenant's skill — filter it out".
    """
    prefix = f"{str(tenant_id)[:8]}-"
    if display_title.startswith(prefix):
        return display_title[len(prefix) :]
    return None
