"""The tools `daimon.adapters.mcp.tools.web_people` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Args, Described, Part
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "get_web_person",
        "list_agent_web_access",
        "list_web_groups",
        "list_web_people",
        "set_agent_web_access",
        "update_web_person",
    }
)
"""Every tool of this family, as the built servers register them."""


_ACCESS_OFF: Final = OpDecl(
    "configure", "set_agent_web_access_off", NOT_UNDOABLE, destination="target"
)
_ACCESS_ON: Final = OpDecl(
    "configure", "set_agent_web_access_on", NOT_UNDOABLE, destination="target", opens_access=True
)
_PERSON_SUSPEND: Final = OpDecl(
    "configure", "update_web_person_suspend", NOT_UNDOABLE, destination="target"
)
_PERSON_ROLE: Final = OpDecl(
    "configure", "update_web_person_role", NOT_UNDOABLE, destination="target", opens_access=True
)


def web_access_part(args: Args) -> str:
    """`_access_set_impl`: `web=False` turns access off when direct messages are left alone,
    or set to a list that names nobody (`dm_routing`: an empty list admits no one). Any other
    choice of who, groups or direct message access can widen as well as narrow: `on`."""
    if args.get("web") is not False:
        return "on"
    who = args.get("dm_who")
    nobody = who == "listed" and not args.get("dm_user_ids") and not args.get("dm_group_ids")
    return "off" if who is None or nobody else "on"


def web_person_part(args: Args) -> str:
    """`web_admin.change_person`: a call that only suspends is `suspend`. A role, a restore
    (`status="active"`) or no telling is `role`, the part that can open access."""
    if args.get("role") is None and args.get("status") == "suspended":
        return "suspend"
    return "role"


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "get_web_person",
            "Show one person in the web app: their role, status, groups and sign-ins.",
            OpDecl("read", "get_web_person"),
        ),
        family="web_people",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "list_agent_web_access",
            "List which agents can be used in the web app, and who may chat with or message each.",
            OpDecl("read", "list_agent_web_access"),
        ),
        family="web_people",
        today=Today(sealed_exempt="reads"),
        feature="web_awareness",
    ),
    Described(
        tool=ToolDecl(
            "list_web_groups",
            "List the groups people sign in with, and how many people are in each.",
            OpDecl("read", "list_web_groups"),
        ),
        family="web_people",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "list_web_people",
            "List the people in the web app with their role, status and groups.",
            OpDecl("read", "list_web_people"),
        ),
        family="web_people",
        today=Today(sealed_exempt="reads"),
    ),
    # `_access_set_impl` -> `web_admin.set_agent_access` (grants_store.set_grant) and
    # `dm_settings.set_grant`: who may use the agent in web chat (everyone, groups or
    # invited visitors) and who may message it directly.
    Described(
        tool=ToolDecl(
            "set_agent_web_access",
            "Switch an agent's web chat on or off, and choose who may chat with it or message it.",
            _ACCESS_ON,
        ),
        family="web_people",
        today=Today(confirming="agent_id", card="carded"),
        parts=(Part("off", _ACCESS_OFF), Part("on", _ACCESS_ON)),
        pick=web_access_part,
        samples=(
            {"agent_id": "a", "web": False},
            {"agent_id": "a", "web": True, "who": "everyone"},
            {"agent_id": "a", "web": False, "dm_who": "members"},
            {"agent_id": "a", "web": False, "dm_who": "listed"},
            {"agent_id": "a", "web": False, "dm_who": "listed", "dm_user_ids": ["u1"]},
            {"agent_id": "a"},
        ),
        feature="web_awareness",
    ),
    # `_update_impl` -> `web_admin.change_person`: sets a web role, or suspends (and revokes
    # open sign-in links) or restores the person.
    Described(
        tool=ToolDecl(
            "update_web_person",
            "Change a person's role in the web app, or suspend or restore them.",
            _PERSON_ROLE,
        ),
        family="web_people",
        today=Today(confirming="person_id", card="carded", sealed_exempt="tenant"),
        parts=(Part("suspend", _PERSON_SUSPEND), Part("role", _PERSON_ROLE)),
        pick=web_person_part,
        samples=(
            {"person_id": "p", "status": "suspended"},
            {"person_id": "p", "role": "admin"},
            {"person_id": "p", "status": "active"},
            {"person_id": "p"},
        ),
        feature="web_awareness",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
