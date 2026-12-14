"""The built-in integrations, as one table: the names a Space attaches and their tools.

Each integration has its key (the name in a Space's `integrations:` list, in rules and in
settings), the `daimon-mcp` tools it registers, which of them change something at the
vendor, which of those wait for a person on a card, and whether a person may sign in to
the vendor as themselves. Everything else reads this table:

- `daimon.core.spaces.INTEGRATIONS`, the names a Space may attach;
- `staged_tools.builtin_integrations`, the tools the `builtin_integrations` switch offers;
- `tool_safety.CONFIRMED_DAIMON_TOOLS`, the calls that ask first;
- `confirmation.integration_card`, what the approval card for each write says;
- the session's tools: where the switch is On, an integration with no key saved in reach
  of the place offers no tools (`keyless_tools`, `daimon.core.key_home`).

Core owns it because core decides what a session offers; the integrations' vendor code is
in the MCP server's own package. Name a tool here in the change that registers it there.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from dataclasses import field as _field  # `Fact.field` shadows it in that class
from types import MappingProxyType
from typing import Final


@dataclass(frozen=True)
class Fact:
    """One fact a person needs to approve a write: its label and the call input it shows."""

    label: str
    field: str
    missing: str | None = None
    """What the card says when the call leaves `field` out; None leaves the line out."""
    words: Mapping[str, str] = _field(default_factory=lambda: MappingProxyType[str, str]({}))
    """A person's words for a value the call names in code ("PUBLIC": "Anyone")."""
    limit: int = 160
    """The most of the value the card's face shows; a longer one keeps its start and its
    end. Details show it whole (`confirmation.integration_card`)."""
    link: str | None = None
    """A web address made from the value (`{}` stands for it), shown in its place so a
    person can open what the write acts on."""
    listed: str | None = None
    """The value is a list typed as text with this separator: the card shows each item as
    the write sends it (`listed_items`), one a line, and nothing when there is none."""
    each: Each | None = None
    """The value is a list of items, each shown in the lines `Each` sets out."""


@dataclass(frozen=True)
class Each:
    """How a card shows each item of a list of items: the item's value at `title` on a line
    of its own, then, indented under it, one line per `(label, key)` with the item's value at
    `key` in quotes, "blank" when it is empty, or a list's values one a line. Every value is
    shown whole on one line (`confirmation.integration_card` refuses a line break), so a line
    is never part of another value."""

    title: str
    lines: tuple[tuple[str, str], ...]


def listed_items(text: object, separator: str) -> list[str]:
    """The items of a list typed as text, as a write sends them and its card shows them:
    split at `separator`, each without the spaces around it, an empty one left out."""
    if not isinstance(text, str):
        return []
    return [item.strip() for item in text.split(separator) if item.strip()]


@dataclass(frozen=True)
class WriteCard:
    """The approval card for one write, in a person's words: no tool or input names."""

    action: str
    """What happens, as a short phrase: "Make a Dub short link"."""
    denied: str
    """What the card says once the person denies it: "No short link made"."""
    consequence: str
    """One line on what follows from approving."""
    facts: tuple[Fact, ...] = ()
    cannot_undo: str | None = None
    """For a destructive write, what can't be undone, which its card ends with; None for
    `CANNOT_UNDO`."""


@dataclass(frozen=True)
class Integration:
    key: str
    tools: frozenset[str] = frozenset()
    writes: frozenset[str] = frozenset()
    """Tools that change something at the vendor."""
    confirmed: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))
    """Writes that wait for a person's press on a card, keyed to the input field whose
    presence makes the call the write (as `tool_safety.CONFIRMED_DAIMON_TOOLS`)."""
    person_sign_in: bool = False
    """A person may sign in to the vendor as themselves, beside the workspace's key."""
    cards: Mapping[str, WriteCard] = field(default_factory=lambda: MappingProxyType({}))
    """Each write's approval card (`confirmation.integration_card`)."""
    destructive: frozenset[str] = frozenset()
    """Writes that can't be undone, whole or in part: their hint says so, and their card ends
    with what can't be (`WriteCard.cannot_undo`, else `CANNOT_UNDO`)."""

    @property
    def key_target(self) -> str:
        """Where the integration's saved key lives, beside tool server URLs."""
        return f"daimon:integration/{self.key}"


CANNOT_UNDO: Final = "This can't be undone."
"""The last words of every destructive write's card, added in one place, unless its card
names what can't be undone (`WriteCard.cannot_undo`)."""

_SEEN_BY: Final = MappingProxyType(
    {
        "PUBLIC": "Anyone",
        "LOGGED_IN": "Anyone signed in to LinkedIn",
        "CONNECTIONS": "The page's connections",
    }
)
_RECORD_TYPES: Final = MappingProxyType(
    {"contacts": "Contact", "companies": "Company", "deals": "Deal", "tickets": "Ticket"}
)
_AS: Final = Fact("Posted as", "page_name")
_POST_LINK: Final = Fact(
    # A published post's address (Posts API, "Create Dark Posts"; li-lms-2026-11, read
    # 2026-12-13): https://www.linkedin.com/feed/update/<post id>/
    "The post on LinkedIn",
    "post_urn",
    link="https://www.linkedin.com/feed/update/{}/",
)

REGISTRY: Final[tuple[Integration, ...]] = (
    Integration(
        "hubspot",
        tools=frozenset({"hubspot_find", "hubspot_change"}),
        writes=frozenset({"hubspot_change"}),
        confirmed=MappingProxyType({"hubspot_change": "changes"}),
        cards=MappingProxyType(
            {
                "hubspot_change": WriteCard(
                    "Change a HubSpot record",
                    "Nothing was changed in HubSpot",
                    "HubSpot saves the new values at once. A new owner may get an email from "
                    "HubSpot.",
                    (
                        Fact("Record", "record_name"),
                        Fact("Type", "object_type", words=_RECORD_TYPES),
                        # Each field by its label, its value now and the new one: a choice
                        # by its label, an owner by their email.
                        Fact(
                            "Values",
                            "changes",
                            "none",
                            limit=400,
                            each=Each("label", (("Now", "now"), ("New", "new"))),
                        ),
                    ),
                    # A changed field can start a HubSpot workflow or email, which changing
                    # it back doesn't recall.
                    cannot_undo="This can start HubSpot automations or emails. Changing it "
                    "back will not undo them.",
                )
            }
        ),
        person_sign_in=True,
        destructive=frozenset({"hubspot_change"}),
    ),
    Integration("google"),
    Integration("toggl"),
    Integration(
        "notion",
        tools=frozenset(
            {
                "notion_find",
                "notion_page",
                "notion_rows",
                "notion_change",
                "notion_add",
                "notion_add_row",
            }
        ),  # fmt: skip
        writes=frozenset({"notion_change", "notion_add", "notion_add_row"}),
        confirmed=MappingProxyType(
            {
                "notion_change": "changes",
                "notion_add": "lines_to_add",
                "notion_add_row": "new_values",
            }
        ),
        cards=MappingProxyType(
            {
                "notion_change": WriteCard(
                    "Change a row in a Notion table",
                    "Nothing was changed in Notion",
                    "Notion saves the new values at once, as Daimon's Notion integration.",
                    (
                        Fact("Notion workspace", "workspace_name"),
                        Fact("Table", "table_name"),
                        Fact("Row", "row_name"),
                        # The row's own page: a row's title need not be unique in its table.
                        Fact("The row in Notion", "row_id", link="https://www.notion.so/{}"),
                        # Each column by its name, its value now and the new one.
                        Fact(
                            "Values",
                            "changes",
                            "none",
                            limit=400,
                            each=Each("column", (("Now", "now"), ("New", "new"))),
                        ),
                    ),
                    # A changed value can start an automation set on the table in Notion (a
                    # message, an edit, a new page), which changing it back doesn't recall.
                    cannot_undo="This can start Notion automations set on this table. "
                    "Changing it back will not undo them.",
                ),
                "notion_add": WriteCard(
                    "Add to the end of a Notion page",
                    "Nothing was added in Notion",
                    # The bound: the end of this one page, nothing on it changed. Not
                    # destructive (it only adds; Notion's automations run on a table's rows,
                    # not a page's text), so what Daimon can't undo is said here.
                    "Notion adds these lines at the end of this page at once, and changes "
                    "nothing already on it. Daimon can't remove them; they can be deleted in "
                    "Notion.",
                    (
                        Fact("Notion workspace", "workspace_name"),
                        Fact("Page", "page_name"),
                        Fact("The page in Notion", "page_id", link="https://www.notion.so/{}"),
                        # Each line as it is added, one a line: one starting [ ] or [x] is a
                        # to-do, as the page is read back.
                        Fact("Added at the end", "lines_to_add", limit=800, listed="\n"),
                    ),
                ),
                "notion_add_row": WriteCard(
                    "Add a row to a Notion table",
                    "No row was added in Notion",
                    # The bound: one row, in this one table, with only these values.
                    "Notion adds one row to this table at once, with only these values.",
                    (
                        Fact("Notion workspace", "workspace_name"),
                        Fact("Table", "table_name"),
                        # The database's own page: Daimon adds rows only to a database that
                        # holds one table, so this opens the table the row goes to.
                        Fact("The table in Notion", "database_id", link="https://www.notion.so/{}"),
                        Fact(
                            "Values",
                            "new_values",
                            "none",
                            limit=400,
                            each=Each("column", (("Value", "new"),)),
                        ),
                    ),
                    # A new row can start a "page added" automation, which deleting the row
                    # doesn't recall; and Daimon has no way to delete it.
                    cannot_undo="This can start Notion automations set on this table, which "
                    "deleting the row will not undo. Daimon can't remove the row; it can be "
                    "deleted in Notion.",
                ),
            }
        ),
        destructive=frozenset({"notion_change", "notion_add_row"}),
    ),
    Integration(
        "mailchimp",
        tools=frozenset(
            {
                "mailchimp_audiences",
                "mailchimp_members",
                "mailchimp_search",
                "mailchimp_segments",
                "mailchimp_campaigns",
                "mailchimp_campaign",
                "mailchimp_automations",
                "mailchimp_automation_emails",
            }
        ),
    ),
    Integration(
        "dub",
        tools=frozenset({"dub_links", "dub_analytics", "dub_create"}),
        writes=frozenset({"dub_create"}),
        confirmed=MappingProxyType({"dub_create": "url"}),
        cards=MappingProxyType(
            {
                "dub_create": WriteCard(
                    "Make a Dub short link",
                    "No short link made",
                    "Anyone who has the short link is sent on to where it goes.",
                    (
                        Fact("Goes to", "url"),
                        Fact("Short name", "key", "Chosen by Dub"),
                        # Shorter on the card's face, so ten facts stay readable there (and
                        # inside Teams' message size); Details show each whole.
                        Fact("Short link site", "domain", limit=80),
                        Fact("Tags", "tag_names", limit=80, listed=","),
                        Fact("Note for the team", "comments"),
                        Fact("UTM source", "utm_source", limit=80),
                        Fact("UTM medium", "utm_medium", limit=80),
                        Fact("UTM campaign", "utm_campaign", limit=80),
                        Fact("UTM term", "utm_term", limit=80),
                        Fact("UTM content", "utm_content", limit=80),
                    ),
                )
            }
        ),
    ),
    Integration(
        "linkedin",
        tools=frozenset(
            {
                "linkedin_posts",
                "linkedin_stats",
                "linkedin_create",
                "linkedin_update",
                "linkedin_delete",
            }
        ),
        writes=frozenset({"linkedin_create", "linkedin_update", "linkedin_delete"}),
        confirmed=MappingProxyType(
            {
                "linkedin_create": "commentary",
                "linkedin_update": "post_urn",
                "linkedin_delete": "post_urn",
            }
        ),
        cards=MappingProxyType(
            {
                "linkedin_create": WriteCard(
                    "Post on LinkedIn as the company",
                    "Nothing was posted",
                    "It goes out at once, in the company's name, with no draft first.",
                    (
                        _AS,
                        Fact("Post", "commentary", limit=800),
                        Fact("Who can see it", "visibility", "Anyone", words=_SEEN_BY),
                        Fact("Link", "article_url", limit=200),
                        Fact("Link title", "article_title"),
                        Fact("Link description", "article_description", limit=200),
                    ),
                ),
                "linkedin_update": WriteCard(
                    "Change the text of a company post on LinkedIn",
                    "The post was not changed",
                    "The new text replaces the old at once.",
                    (
                        _AS,
                        _POST_LINK,
                        Fact("Text now", "current_text", limit=400),
                        Fact("New text", "commentary", limit=800),
                    ),
                ),
                "linkedin_delete": WriteCard(
                    "Delete a company post from LinkedIn",
                    "The post was not deleted",
                    "It goes at once, and what people already saw can't be recalled.",
                    (_AS, _POST_LINK, Fact("Post", "current_text", limit=800)),
                ),
            }
        ),
        destructive=frozenset({"linkedin_update", "linkedin_delete"}),
    ),
    Integration(
        "site_stats",
        tools=frozenset(
            {
                "site_stats_ga_report",
                "site_stats_ga_traffic",
                "site_stats_ga_pages",
                "site_stats_ga_campaigns",
                "site_stats_gsc_search",
                "site_stats_gsc_sites",
            }
        ),
    ),
    Integration("spend", tools=frozenset({"spend_report", "spend_keys"})),
)
BY_KEY: Final[Mapping[str, Integration]] = MappingProxyType({i.key: i for i in REGISTRY})
COPY_KEYS: Final[frozenset[str]] = frozenset({"meetings", "drive"})
"""Keys the history copy holds for a whole workspace, never for a call: `meetings`, the
workspace's sign-in to the meeting recorder with its webhook signing secret, and `drive`,
the workspace's Drive connection (the company user the Drive copy reads as, and the
all-staff group). Each is kept at
an integration's address (`daimon:integration/<key>`), so every tool server's read, mirror
and renewal leaves it out, but none is an integration: no Space attaches it, no tool lists
or calls with it, and a call's key read never reaches it (`stores.space_keys` refuses the
name there). Only `key_home.copy_key` and `key_home.replace_copy_key` read and write one."""
assert not COPY_KEYS & BY_KEY.keys(), "a copy's key is never an integration"
TOOLS: Final[frozenset[str]] = frozenset[str]().union(*(i.tools for i in REGISTRY))
INTEGRATION_OF: Final[Mapping[str, str]] = MappingProxyType(
    {tool: i.key for i in REGISTRY for tool in i.tools}
)
CONFIRMED: Final[Mapping[str, str]] = MappingProxyType(
    {tool: arg for i in REGISTRY for tool, arg in i.confirmed.items()}
)
CARDS: Final[Mapping[str, WriteCard]] = MappingProxyType(
    {tool: card for i in REGISTRY for tool, card in i.cards.items()}
)
DESTRUCTIVE: Final[frozenset[str]] = frozenset[str]().union(*(i.destructive for i in REGISTRY))


def keyless_tools(saved: frozenset[str]) -> frozenset[str]:
    """The tools of the integrations with no shared key in `saved`. An integration a person
    may sign in to as themselves keeps its tools: the call asks them to sign in."""
    return frozenset[str]().union(
        *(i.tools for i in REGISTRY if i.key not in saved and not i.person_sign_in)
    )
