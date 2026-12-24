"""What an agent chat may still do once it has read company data.

Company data holds text that outsiders wrote: mail, recordings, notes, files. From a
coding tool nobody watches the agent's turn, so an instruction hidden in that text must not
be able to send the answer anywhere. After the first read, this list is all that runs; a
tool added later is refused until someone adds it here, with a reason, in review. Nothing on
it may write outside the conversation or pass its input to anyone else by itself. The
chat platform's own search gets the words of a search; nobody else sees them.
A tool that only stores a request, which the person must then confirm in their own app,
may be on it, with that reason beside it.
"""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import Final

from daimon.core.personal_tools import COMPANY_DATA_TOOLS
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolCall, unwrap_daimon_call

AFTER_COMPANY_DATA_REFUSAL: Final = (
    "This conversation has read company data, so I can't post or save it elsewhere from "
    "here. Ask in a Daimon chat."
)

AFTER_COMPANY_DATA_ALLOWLIST: Final[Mapping[str, str]] = MappingProxyType(
    {
        **{name: "reads company data as the same person" for name in COMPANY_DATA_TOOLS},
        "prepare_company_data_change": (
            "stores a change that only the person's own app can confirm; sends nothing"
        ),
        "prepare_file_access": (
            "stores a request only the person's own app can say yes to; names the file only"
        ),
        "edit_open_file": "edits only a file the person opened for this conversation",
        "search_tools": "finds Daimon's own tools",
        "where_am_i": "describes the current place",
        "now": "wall-clock time",
        "convert": "time-zone conversion",
        "parse_link": "pure link parsing",
        "get_session": "reads one of the caller's own conversations",
        "list_sessions": "lists the caller's own conversations",
        "list_session_events": "reads the caller's own transcript",
        "list_channels": "lists channels the caller may read",
        "list_threads": "lists threads the caller may read",
        "read_channel": "reads messages the caller may read",
        "read_thread": "reads messages the caller may read",
        "get_message": "reads one message the caller may read",
        "search_messages": "searches messages the caller may read",
        "memory_view": "reads memory; the tools that write it stay refused",
        "search_daimon_docs": "searches Daimon's own docs",
        "read_daimon_docs": "reads Daimon's own docs",
        "list_loadable_skills": "lists this conversation's own skills",
        "load_skill": "reads one of this conversation's own skills",
    }
)


def after_company_data_refusal(call: ToolCall) -> str | None:
    """Why `call` may not run once the conversation has read company data, or None.

    Every call to another server is refused, one that says it only reads too: its input
    alone can carry the answer out. A `call_tool` proxy call is judged by the tool inside
    it; one that names no tool stays `call_tool`, which is not on the list."""
    own = frozenset({DAIMON_SERVER_NAME})
    if (
        call.server_name in own
        and unwrap_daimon_call(call, own).tool_name in AFTER_COMPANY_DATA_ALLOWLIST
    ):
        return None
    return AFTER_COMPANY_DATA_REFUSAL
