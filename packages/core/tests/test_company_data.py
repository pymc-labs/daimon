from dataclasses import replace

import pytest
from daimon.core.company_data import (
    CompanyConnection,
    company_checked,
    company_instructions,
    company_listing,
)

_HUB = CompanyConnection(
    platform="discord",
    workspace_id="19",
    workspace_name="Workspace 19",
    server="records",
    entrance="hub",
    address="https://hub.example.test/base/personal/discord/mcp-identity/19/records",
    reads=("records_search", "records_get"),
)
_KEY = CompanyConnection(
    platform="discord",
    workspace_id="19",
    workspace_name="Workspace 19",
    server="records",
    entrance="key",
    address="https://app.example.test/base/personal/discord/mcp-identity/19/records",
    reads=("records_search", "records_get"),
)
_HUB_BLOCK = (
    "Workspace 19 (discord:19)\n"
    "records\n"
    "Available tools: records_search, records_get\n"
    "Connection: https://hub.example.test/base/personal/discord/mcp-identity/19/records"
)
_KEY_BLOCK = (
    "Workspace 19 (discord:19)\n"
    "records\n"
    "Available tools: records_search, records_get\n"
    "Connection: https://app.example.test/base/personal/discord/mcp-identity/19/records"
)
_EMPTY = "You have no company-data connections available."
_INTRO = "Connect as yourself to search company data you’re allowed to see."
_ACTIONS = (
    "Use `list_company_data` to see your connections and `check_company_data` to check one.\n"
    "To change company data, ask in a Daimon chat where you can approve it."
)
_PROFILE = "Create a company-data key in Profile. It expires after 30 days. Keep it private."
_SIGN_IN = "When your coding tool asks, sign in with the account you use on this server."


def test_company_listing_names_only_supplied_authorized_connections() -> None:
    other_workspace = CompanyConnection(
        platform="discord",
        workspace_id="2",
        workspace_name="",
        server="files",
        entrance="hub",
        address="https://hub.example.test/base/discord/mcp-identity/2/files",
        reads=("files_open",),
    )
    assert company_listing((other_workspace, _HUB), incomplete=False) == (
        f"{_HUB_BLOCK}\n\n"
        "Server 2 (discord:2)\n"
        "files\n"
        "Available tools: files_open\n"
        "Connection: https://hub.example.test/base/discord/mcp-identity/2/files"
    ), "list the supplied workspaces by literal ID and keep the reviewed read order"
    for fields in (
        {"platform": "other"},
        {"entrance": "other"},
        {"workspace_id": "019"},
        {"workspace_id": 19},
        {"server": "Records"},
        {"server": b"records"},
    ):
        with pytest.raises(ValueError, match="^invalid company-data connection$"):
            replace(_HUB, **fields)


@pytest.mark.parametrize(
    ("connections", "incomplete", "expected"),
    [
        ((), False, _EMPTY),
        ((replace(_HUB, reads=()),), False, _EMPTY),
        ((), True, "Daimon can’t check your access right now. Try again later."),
        ((_HUB,), True, f"{_HUB_BLOCK}\n\nSome connections couldn’t be checked. Try again later."),
    ],
    ids=("empty", "no-reads", "failed", "partial"),
)
def test_company_listing_distinguishes_empty_failed_and_partial(
    connections: tuple[CompanyConnection, ...], incomplete: bool, expected: str
) -> None:
    assert company_listing(connections, incomplete=incomplete) == expected, (
        "the list must distinguish confirmed connections from failed checks"
    )


def test_company_listing_rejects_conflicting_connection_records() -> None:
    for other in (
        replace(_HUB, address="https://other.example.test/discord/mcp-identity/19/records"),
        replace(_HUB, workspace_name="Renamed workspace"),
        replace(_HUB, reads=("records_get", "records_search")),
    ):
        with pytest.raises(ValueError, match="^conflicting company-data connection$"):
            company_listing((_HUB, other), incomplete=False)
    assert (
        company_listing((_HUB, _KEY, _HUB), incomplete=False) == f"{_KEY_BLOCK}\n\n{_HUB_BLOCK}"
    ), "identical records collapse, with the key shown before the hub for a shared identity"


@pytest.mark.parametrize(
    ("connection", "expected"),
    [
        (_HUB, "Connected to records in Workspace 19. You can use records_search, records_get."),
        (replace(_HUB, reads=()), "This company-data connection isn’t available to you."),
    ],
    ids=("verified", "no-reads"),
)
def test_company_checked_describes_only_the_verified_connection(
    connection: CompanyConnection, expected: str
) -> None:
    assert company_checked(connection) == expected, "the check describes the verified reads"


@pytest.mark.parametrize(
    ("connections", "expected"),
    [
        ((_KEY,), f"{_INTRO}\n\n{_KEY_BLOCK}\n\n{_ACTIONS}\n\n{_PROFILE}"),
        ((_HUB,), f"{_INTRO}\n\n{_HUB_BLOCK}\n\n{_ACTIONS}\n\n{_SIGN_IN}"),
        ((replace(_KEY, reads=()), _HUB), f"{_INTRO}\n\n{_HUB_BLOCK}\n\n{_ACTIONS}\n\n{_SIGN_IN}"),
        (
            (_HUB, _KEY),
            f"{_INTRO}\n\n{_KEY_BLOCK}\n\n{_HUB_BLOCK}\n\n{_ACTIONS}\n\n{_PROFILE}\n\n{_SIGN_IN}",
        ),
        ((replace(_HUB, reads=()),), _EMPTY),
    ],
    ids=("key", "hub-with-personal-prefix", "omit-key-without-reads", "both", "neither"),
)
def test_company_instructions_never_contain_a_secret_or_an_agent_selector(
    connections: tuple[CompanyConnection, ...], expected: str
) -> None:
    assert company_instructions(connections) == expected, (
        "show only authorized blocks and their setup steps, with no secret or agent selector"
    )
