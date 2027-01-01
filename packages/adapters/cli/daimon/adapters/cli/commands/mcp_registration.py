"""Prepare and compare signed receiver declarations offline."""

from __future__ import annotations

import json
import sys
from contextlib import redirect_stdout
from dataclasses import dataclass
from io import StringIO
from pathlib import Path
from typing import Annotated, TextIO, cast
from uuid import UUID

import click
import typer
from daimon.adapters.cli.commands.cutover.names import tool_name
from daimon.adapters.cli.output import write_all
from daimon.core.config import (
    DoorServer,
    DoorSettings,
    McpIdentitySettings,
    Settings,
    SignedIdentityServer,
    card_refusal,
    load_settings,
    valid_door_workspace,
)
from daimon.core.door_registration import (
    DoorRegistration,
    eligible_door_registrations,
    erasure_destination,
    erasure_receivers,
    personal_registration,
    personal_registrations,
)
from daimon.core.erasure_wire import erasure_request_id
from daimon.core.mcp_server_url import valid_door_url
from daimon.core.stores.erasure_work import ErasureWorkRow
from daimon.core.tool_safety import is_daimon_server
from daimon.core.tool_titles import TITLE_MAX_CHARS
from daimon_door import JsonValue, strict_json
from pydantic import ValidationError
from structlog.testing import capture_logs
from typer.core import TyperCommand

_FILE_READ = "Could not read the reviewed tool file. Check the path and its UTF-8 JSON."
_FILE_SHAPE = (
    "Give a reviewed JSON file with tools, cannot_undo and optional cards, from_apps, "
    "titles and step_tools."
)
_TOOLS = "Invalid tools. List each tool once with read, write, needs_a_person or file_edit."
_WARNINGS = "Invalid cannot_undo. List each irreversible write once."
_FROM_APPS = (
    "Invalid from_apps. When you give it, or list a file_edit, classify every change: a write or "
    "needs_a_person as everyday, sensitive or chat_only, and a file_edit as file. A read may be "
    "file or facts."
)
_TITLES = (
    "Invalid titles. Name a listed tool and give it at most "
    f"{TITLE_MAX_CHARS} Latin letters, digits and plain punctuation."
)
_STEP_TOOLS = (
    "Invalid step_tools. Give each tool, none of them in tools, a name of at most 64 letters, "
    "digits, _, . or -, its kind (read or write), its description and the JSON schema of its "
    "arguments."
)
_STDIN = "Give the deployment choices as one JSON object on standard input."
_DEPLOYMENT_SHAPE = (
    "Invalid deployment choices. Check the required fields and remove unsupported fields."
)
_MEMBERS = "Give one workspace."
_RECEIVER = "Give a valid receiver name, HTTPS address, issuer and public certificate if needed."
_BOOLEAN = "Use true or false for erasure, personal_claims and private_answers."
_SETTINGS = "Could not load deployment settings. Check the configuration. Values are hidden."
_INCOMPLETE = (
    "Could not complete the registration check. Check the configuration. Values are hidden."
)
_NO_REVIEWED_READ = "The reviewed file has no read tools. Check the declaration."
_NAME_IN_USE = "That name is already in use. Choose a new receiver name."
_ORDINARY_SERVER = "That name is an ordinary server. Choose a signed receiver."
_NO_RECEIVER = "No signed receiver has that name. Check the deployment and server name."
_TRUSTED = "Remove this receiver from trusted annotations before continuing."
_COMBINED = (
    "The combined server list is invalid. Check its names, audiences and bearer assignments."
)
_PUBLIC_ADDRESS = "Set a public MCP address without credentials, a query or a fragment."
_NO_SIGNED_READS = (
    "This receiver is unavailable for signed reads. Check its read tools and channel scope."
)
_ADDRESS = (
    "The receiver address conflicts with another connection or cannot be proved distinct. "
    "Choose a new address."
)
_PERMISSION = "An enabled receiver permission has no usable destination. Check the registration."
_PRESERVATION = (
    "This entry would disrupt an existing receiver or its permissions. Choose a different address."
)

_LEGACY_NOTICE = "Some old settings were ignored. Review the original server list."
_SETTINGS_NOTICE = "Some settings produced warnings. Review the deployment configuration."
_REMOVAL_EVENT = "settings.removed_variable_ignored"
_OTHER_RECEIVERS = "Other receivers may already have unavailable permissions or destinations."
_OFFLINE_LIMIT = (
    "The server was not contacted. A live check is still required before installation.\n"
    "This check does not verify service keys, saved connections, agent or Space access, "
    "tool policies, approval or delivery.\n"
    "Signed-read placement requires Discord. The receiver must serve the exact workspace. "
    "No access was enabled."
)

_REQUIRED_CHOICES = {"name", "url", "issuer", "workspaces"}
_ALLOWED_CHOICES = _REQUIRED_CHOICES | {"agents", "ca_certificate", "door"}
_PERMISSIONS = ("erasure", "personal_claims", "private_answers")


class InvalidInput(ValueError):
    pass


class RegistrationRefused(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class ToolDifferences:
    missing: tuple[str, ...]
    extra: tuple[str, ...]
    kinds: tuple[str, ...]
    warnings: tuple[str, ...]
    cards: tuple[str, ...]
    app_uses: tuple[str, ...]
    titles: tuple[str, ...]
    step_tools: tuple[str, ...]
    order_changed: bool


def _write(stream: TextIO | None, text: str) -> bool:
    if stream is None:
        return False
    try:
        write_all(stream.buffer, text.encode("utf-8"))
    except (AttributeError, OSError, ValueError):
        # Missing, closed or failed output streams cannot carry a complete report.
        return False
    return True


def _emit(text: str, *, err: bool = False) -> None:
    if _write(sys.stderr if err else sys.stdout, text):
        return
    if not err:
        _write(sys.stderr, _INCOMPLETE + "\n")
    raise typer.Exit(2) from None


class _HelpBuffer(StringIO):
    """Capture Typer's eager help output without changing terminal detection."""

    def __init__(self, stream: TextIO | None) -> None:
        super().__init__()
        self._stream = stream

    def isatty(self) -> bool:
        return self._stream is not None and not self._stream.closed and self._stream.isatty()


class RegistrationCommand(TyperCommand):
    def parse_args(self, ctx: click.Context, args: list[str]) -> list[str]:
        help_output = _HelpBuffer(sys.stdout)
        try:
            with redirect_stdout(help_output):
                return super().parse_args(ctx, args)
        except click.exceptions.Exit:
            if text := help_output.getvalue():
                _emit(text)
            raise
        except click.UsageError:
            if self.name == "identity-entry":
                _emit("Use daimon mcp identity-entry FILE\n", err=True)
            else:
                _emit("Use daimon mcp identity-check-tools NAME FILE\n", err=True)
            raise typer.Exit(2) from None


def read_reviewed(data: bytes) -> DoorSettings:
    try:
        value = strict_json(data.decode("utf-8"))
    except ValueError:
        raise InvalidInput(_FILE_READ) from None
    required = {"tools", "cannot_undo"}
    if not isinstance(value, dict) or not required <= value.keys() <= required | {
        "cards",
        "from_apps",
        "titles",
        "step_tools",
    }:
        raise InvalidInput(_FILE_SHAPE)
    try:
        return DoorSettings.model_validate(value)
    except ValidationError as error:
        location = error.errors(include_input=False)[0]["loc"]
        if location[:1] == ("tools",):
            raise InvalidInput(_TOOLS) from None
        if location[:1] == ("cannot_undo",):
            raise InvalidInput(_WARNINGS) from None
        if location[:1] == ("titles",):
            raise InvalidInput(_TITLES) from None
        if location[:1] == ("step_tools",):
            raise InvalidInput(_STEP_TOOLS) from None
        if refusal := card_refusal(error):
            raise InvalidInput(refusal) from None
        if location[:1] in ((), ("from_apps",)):
            raise InvalidInput(_FROM_APPS) from None
        raise


def read_deployment_input(data: bytes) -> dict[str, JsonValue]:
    try:
        value = strict_json(data.decode("utf-8"))
    except ValueError:
        raise InvalidInput(_STDIN) from None
    if not isinstance(value, dict):
        raise InvalidInput(_STDIN)
    return value


def compose_entry(
    reviewed: DoorSettings,
    supplied: dict[str, JsonValue],
) -> tuple[DoorServer, dict[str, JsonValue]]:
    if not _REQUIRED_CHOICES <= supplied.keys() <= _ALLOWED_CHOICES:
        raise InvalidInput(_DEPLOYMENT_SHAPE)
    choices = supplied.get("door", {})
    if not isinstance(choices, dict) or choices.keys() - _PERMISSIONS:
        raise InvalidInput(_DEPLOYMENT_SHAPE)

    workspaces = supplied["workspaces"]
    if (
        not isinstance(workspaces, list)
        or len(workspaces) != 1
        or not valid_door_workspace(workspaces[0])
    ):
        raise InvalidInput(_MEMBERS)

    name, url, issuer = supplied["name"], supplied["url"], supplied["issuer"]
    if (
        not isinstance(name, str)
        or is_daimon_server(name)
        or not isinstance(url, str)
        or not valid_door_url(url)
        or not isinstance(issuer, str)
        or not issuer
        or issuer != issuer.strip()
        or ("ca_certificate" in supplied and not isinstance(supplied["ca_certificate"], str))
    ):
        raise InvalidInput(_RECEIVER)
    outer: dict[str, JsonValue] = {
        # `agents` decides nothing now: accepted, and left out of the entry.
        **{key: value for key, value in supplied.items() if key not in ("agents", "door")},
        "auth": "signed",
        "audience": supplied["name"],
        "channel_scoped": False,
    }
    try:
        SignedIdentityServer.model_validate(outer)
    except ValidationError:
        raise InvalidInput(_RECEIVER) from None
    if any(type(value) is not bool for value in choices.values()):
        raise InvalidInput(_BOOLEAN)

    door = {
        "tools": [[name, kind] for name, kind in reviewed.tools],
        "cannot_undo": sorted(reviewed.cannot_undo),
        **reviewed.model_dump(mode="json", include={"cards", "from_apps", "titles", "step_tools"}),
        **{key: True for key, value in choices.items() if value is True},
    }
    element: dict[str, JsonValue] = {**outer, "door": cast("JsonValue", door)}
    try:
        return DoorServer.model_validate(element), element
    except ValidationError:
        raise InvalidInput(_RECEIVER) from None


def proposed_entry(settings: Settings, candidate: DoorServer) -> Settings:
    identity = settings.mcp_identity
    try:
        ordinary, doors = identity.ordinary_servers, identity.doors
    except ValueError:
        raise RegistrationRefused(_COMBINED) from None
    if candidate.name in identity.door_names or any(
        candidate.name == server.name
        or (server.auth == "signed" and candidate.name == server.audience)
        for server in ordinary
    ):
        raise RegistrationRefused(_NAME_IN_USE)
    if candidate.name in settings.tool_safety.trusted_annotations:
        raise RegistrationRefused(_TRUSTED)

    try:
        proposed_identity = McpIdentitySettings.model_validate(
            {
                "servers": [*ordinary, *doors, candidate],
                "bearers": identity.bearers,
            }
        )
        same_ordinary = proposed_identity.ordinary_servers == ordinary
    except ValueError:
        raise RegistrationRefused(_COMBINED) from None
    if (
        not same_ordinary
        or proposed_identity.doors != (*doors, candidate)
        or proposed_identity.bearers.keys() != identity.bearers.keys()
    ):
        raise RegistrationRefused(_COMBINED)
    return settings.model_copy(update={"mcp_identity": proposed_identity})


def check_registration(settings: Settings, target: DoorServer) -> DoorRegistration:
    registration = DoorRegistration.from_declaration(target, settings.mcp.public_url)
    if registration is None:
        raise RegistrationRefused(_PUBLIC_ADDRESS)
    if target.channel_scoped is not False or not any(
        kind == "read" for _, kind in target.door.tools
    ):
        raise RegistrationRefused(_NO_SIGNED_READS)
    if registration not in eligible_door_registrations(settings):
        raise RegistrationRefused(_ADDRESS)
    if target.door.personal_claims is True:
        (workspace,) = tuple(target.workspaces or ())
        platform, _, workspace_id = workspace.partition(":")
        personal = personal_registration(
            settings, platform=platform, workspace_id=workspace_id, server=target.name
        )
        if personal is None or personal.registration != registration:
            raise RegistrationRefused(_PERMISSION)
    if target.door.erasure is True:
        try:
            work = deletion_work(target)
        except ValueError:
            raise RegistrationRefused(_PERMISSION) from None
        if not _captures_deletion_route(settings, work):
            raise RegistrationRefused(_PERMISSION)
        destination = erasure_destination(settings, work=work)
        if not isinstance(destination, tuple) or destination[0] != target:
            raise RegistrationRefused(_PERMISSION)
    return registration


def deletion_work(target: DoorServer) -> ErasureWorkRow:
    workspaces = target.workspaces
    if workspaces is None or len(workspaces) != 1:
        raise ValueError("Invalid deletion workspace.")
    (route,) = erasure_receivers((target,), workspaces=workspaces)
    workspace, server, issuer, origin = route
    account_id = UUID(int=1)
    return ErasureWorkRow(
        request_id=erasure_request_id(
            account_id=account_id,
            workspace=workspace,
            server=server,
            issuer=issuer,
            origin=origin,
        ),
        account_id=account_id,
        workspace=workspace,
        server=server,
        issuer=issuer,
        origin=origin,
        op="preview",
    )


def _captures_deletion_route(settings: Settings, work: ErasureWorkRow) -> bool:
    route = (work.workspace, work.server, work.issuer, work.origin)
    try:
        routes = erasure_receivers(
            settings.mcp_identity.doors, workspaces=frozenset((work.workspace,))
        )
    except ValueError:
        return False
    return route in routes


def preserve_registrations(current: Settings, proposed: Settings) -> None:
    if not set(eligible_door_registrations(current)) <= set(eligible_door_registrations(proposed)):
        raise RegistrationRefused(_PRESERVATION)
    if not set(personal_registrations(current)) <= set(personal_registrations(proposed)):
        raise RegistrationRefused(_PRESERVATION)
    for target in current.mcp_identity.doors:
        if target.door.erasure is not True:
            continue
        try:
            work = deletion_work(target)
        except ValueError:
            continue
        if _captures_deletion_route(current, work) and not _captures_deletion_route(proposed, work):
            raise RegistrationRefused(_PRESERVATION)
        destination = erasure_destination(current, work=work)
        if (
            isinstance(destination, tuple)
            and erasure_destination(proposed, work=work) != destination
        ):
            raise RegistrationRefused(_PRESERVATION)


def registration_differences(
    reviewed: DoorSettings,
    configured: DoorSettings,
) -> ToolDifferences:
    expected = dict(reviewed.tools)
    actual = dict(configured.tools)
    common = expected.keys() & actual.keys()
    # As JSON: `true` is no `1` in a schema.
    step_tools = [
        {
            (n, json.dumps(t.model_dump(mode="json"), sort_keys=True))
            for n, t in d.step_tools.items()
        }
        for d in (reviewed, configured)
    ]
    return ToolDifferences(
        missing=tuple(sorted(expected.keys() - actual.keys())),
        extra=tuple(sorted(actual.keys() - expected.keys())),
        kinds=tuple(sorted(name for name in common if expected[name] != actual[name])),
        warnings=tuple(sorted(reviewed.cannot_undo ^ configured.cannot_undo)),
        cards=tuple(
            sorted(
                name
                for name in reviewed.cards.keys() | configured.cards.keys()
                if reviewed.cards.get(name) != configured.cards.get(name)
            )
        ),
        app_uses=tuple(
            sorted(
                name
                for name in reviewed.from_apps.keys() | configured.from_apps.keys()
                if reviewed.from_apps.get(name) != configured.from_apps.get(name)
            )
        ),
        titles=tuple(
            sorted(
                name
                for name in reviewed.titles.keys() | configured.titles.keys()
                if reviewed.titles.get(name) != configured.titles.get(name)
            )
        ),
        step_tools=tuple(sorted({name for name, _ in step_tools[0] ^ step_tools[1]})),
        order_changed=(expected.keys() == actual.keys() and tuple(expected) != tuple(actual)),
    )


def _read_file(file: Path) -> DoorSettings:
    try:
        data = file.read_bytes()
    except OSError:
        raise InvalidInput(_FILE_READ) from None
    return read_reviewed(data)


def _read_stdin() -> dict[str, JsonValue]:
    try:
        data = sys.stdin.buffer.read()
    except OSError:
        raise InvalidInput(_STDIN) from None
    return read_deployment_input(data)


def _load_deployment_settings() -> tuple[Settings, tuple[str, ...]]:
    try:
        with capture_logs() as events:
            settings = load_settings()
    except Exception as error:
        if isinstance(error, ValidationError) and (refusal := card_refusal(error)):
            raise InvalidInput(f"Could not load deployment settings. {refusal}") from None
        # The settings loader can raise with private deployment values.
        raise InvalidInput(_SETTINGS) from None
    notices: list[str] = []
    if any(event.get("event") == _REMOVAL_EVENT for event in events):
        notices.append(_LEGACY_NOTICE)
    if any(
        event.get("event") != _REMOVAL_EVENT
        and event.get("log_level") in ("warning", "error", "critical")
        for event in events
    ):
        notices.append(_SETTINGS_NOTICE)
    return settings, tuple(notices)


def _configured_target(settings: Settings, name: str) -> DoorServer:
    try:
        ordinary = settings.mcp_identity.ordinary_servers
    except ValueError:
        raise RegistrationRefused(_COMBINED) from None
    if any(server.name == name for server in ordinary):
        raise RegistrationRefused(_ORDINARY_SERVER)
    matches = tuple(door for door in settings.mcp_identity.doors if door.name == name)
    if len(matches) != 1:
        raise RegistrationRefused(_NO_RECEIVER)
    if name in settings.tool_safety.trusted_annotations:
        raise RegistrationRefused(_TRUSTED)
    (target,) = matches
    return target


def _entry_explanation(target: DoorServer, registration: DoorRegistration) -> str:
    declared = target.door
    total = len(declared.tools)
    reads = sum(kind == "read" for _, kind in declared.tools)
    writes = sum(kind == "write" for _, kind in declared.tools)
    restricted = sum(kind == "needs_a_person" for _, kind in declared.tools)
    edits = sum(kind == "file_edit" for _, kind in declared.tools)
    warnings = len(declared.cannot_undo)
    counts = " ".join(
        (
            "Checked 1 tool." if total == 1 else f"Checked {total} tools.",
            "1 only reads." if reads == 1 else f"{reads} only read.",
            "1 makes changes." if writes == 1 else f"{writes} make changes.",
            "1 always needs a person."
            if restricted == 1
            else f"{restricted} always need a person.",
            *(["1 edits a file you allow for 30 minutes."] if edits == 1 else []),
            *([f"{edits} edit files you allow for 30 minutes."] if edits > 1 else []),
        )
    )
    status = {True: "on", False: "off"}
    return "\n".join(
        (
            counts,
            "1 change cannot be undone."
            if warnings == 1
            else f"{warnings} changes cannot be undone.",
            f"Account deletion: {status[declared.erasure]}. "
            f"Personal reads: {status[declared.personal_claims]}. "
            f"Private answer comparison: {status[declared.private_answers]}.",
            f"Registration digest: {registration.digest}",
            "Nothing was stored. Review this entry before adding it to the server list.",
            _OTHER_RECEIVERS,
            _OFFLINE_LIMIT,
        )
    )


def _check_report(
    reviewed: DoorSettings, target: DoorServer, registration: DoorRegistration
) -> tuple[str, int]:
    differences = registration_differences(reviewed, target.door)
    if not (
        differences.missing
        or differences.extra
        or differences.kinds
        or differences.warnings
        or differences.cards
        or differences.app_uses
        or differences.titles
        or differences.step_tools
        or differences.order_changed
    ):
        count = "1 tool" if len(reviewed.tools) == 1 else f"{len(reviewed.tools)} tools"
        return (
            f"Checked {count} against the reviewed file. "
            "All names, kinds, order, warnings, cards, app uses, titles and step tools match.\n"
            f"Registration digest: {registration.digest}\n"
            f"{_OTHER_RECEIVERS}\n"
            f"{_OFFLINE_LIMIT}",
            0,
        )

    def positions(door: DoorSettings) -> dict[str, int]:
        return {name: n for n, name in enumerate([*dict(door.tools), *door.step_tools], 1)}

    reviewed_positions, configured_positions = positions(reviewed), positions(target.door)

    def safe_names(names: tuple[str, ...]) -> str:
        values: list[str] = []
        for name in names:
            if tool_name(name):
                values.append(name)
            elif name in reviewed_positions:
                values.append(f"reviewed tool {reviewed_positions[name]}")
            else:
                values.append(f"configured tool {configured_positions[name]}")
        return json.dumps(list(values), ensure_ascii=True)

    order = "yes" if differences.order_changed else "no"
    return (
        "The configured tools differ from the reviewed file.\n"
        f"Missing from settings: {safe_names(differences.missing)}\n"
        f"Only in settings: {safe_names(differences.extra)}\n"
        f"Changed kinds: {safe_names(differences.kinds)}\n"
        f"Changed warnings: {safe_names(differences.warnings)}\n"
        f"Changed cards: {safe_names(differences.cards)}\n"
        f"Changed app uses: {safe_names(differences.app_uses)}\n"
        f"Changed titles: {safe_names(differences.titles)}\n"
        f"Changed step tools: {safe_names(differences.step_tools)}\n"
        f"Tool order changed: {order}\n"
        "Review the differences and run this check again. Nothing was changed.\n"
        f"{_OFFLINE_LIMIT}",
        1,
    )


def _run_registration(file: Path, *, name: str | None = None) -> None:
    notices: tuple[str, ...] = ()
    explanation = ""
    output = ""
    exit_code = 0
    try:
        reviewed = _read_file(file)
        entry = compose_entry(reviewed, _read_stdin()) if name is None else None
        if not any(kind == "read" for _, kind in reviewed.tools):
            raise RegistrationRefused(_NO_REVIEWED_READ)
        settings, notices = _load_deployment_settings()
        if name is None:
            assert entry is not None
            candidate, element = entry
            proposed = proposed_entry(settings, candidate)
            registration = check_registration(proposed, candidate)
            preserve_registrations(settings, proposed)
            explanation = _entry_explanation(candidate, registration)
            output = json.dumps(
                element,
                sort_keys=True,
                ensure_ascii=False,
                allow_nan=False,
                indent=2,
            )
        else:
            target = _configured_target(settings, name)
            registration = check_registration(settings, target)
            output, exit_code = _check_report(reviewed, target, registration)
    except InvalidInput as error:
        explanation, exit_code = str(error), 2
    except RegistrationRefused as error:
        explanation, exit_code = str(error), 1
    except Exception:
        # Validation and rendering errors can carry private values or partial evidence.
        explanation, exit_code = _INCOMPLETE, 2

    for notice in notices:
        _emit(notice + "\n", err=True)
    if output:
        _emit(output + "\n")
    if explanation:
        _emit(explanation + "\n", err=True)
    if exit_code:
        raise typer.Exit(exit_code) from None


def register_registration_commands(app: typer.Typer) -> None:
    @app.command("identity-entry", cls=RegistrationCommand)
    def identity_entry(  # pyright: ignore[reportUnusedFunction]
        file: Annotated[Path, typer.Argument(help="The reviewed tool file.")],
    ) -> None:
        """Read deployment choices from standard input and print one signed receiver entry."""
        _run_registration(file)

    @app.command("identity-check-tools", cls=RegistrationCommand)
    def identity_check_tools(  # pyright: ignore[reportUnusedFunction]
        name: Annotated[str, typer.Argument(help="The configured receiver name.")],
        file: Annotated[Path, typer.Argument(help="The reviewed tool file.")],
    ) -> None:
        """Compare a configured receiver with its reviewed tool file without contacting it."""
        _run_registration(file, name=name)
