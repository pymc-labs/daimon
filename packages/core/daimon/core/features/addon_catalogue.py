"""The add-on tools Daimon offers: the one accepted catalogue.

`installed()` (`daimon.core.extend`) is what this image declares. A family whose tool takes a
name Daimon has registered, or a name the tool gate already gives a feature, is not accepted:
nothing may count that name as an add-on's, or the gate could class one of Daimon's own tools
as one. `accepted` is the only reader of `installed()` that decides anything: the MCP server
registers what it returns, and the tool gate's add-on entries come from it.

The registered names are found live, from the server that registers them, so only that
process holds an accepted catalogue. A process that registers no tools (a chat adapter, the
CLI) passes none to the gate, whose add-on entries are then empty, and the server, which
lists and refuses every call, decides there.
"""

from __future__ import annotations

from collections.abc import Iterable

from daimon.core.extend import FamilyDecl, Loaded, installed
from daimon.core.features.tool_gate import GATE_NAMES
from structlog.stdlib import BoundLogger, get_logger

__all__ = ["accepted"]

log: BoundLogger = get_logger(__name__)


def accepted(registered: Iterable[str], found: Loaded | None = None) -> Loaded:
    """The families to offer: what is installed (or ``found``, which a test passes in) less
    every family that claims a name in ``registered`` or in the tool gate's own maps. The
    loader's refusals are kept; each family left out here is logged with the names it takes."""
    loaded = installed() if found is None else found
    taken = frozenset(registered) | GATE_NAMES
    families: list[FamilyDecl] = []
    for family in loaded.families:
        clash = sorted({tool.name for tool in family.tools} & taken)
        if clash:
            log.warning("addon_family_refused", family=family.key, daimon_has=clash)
        else:
            families.append(family)
    owners = {tool.name: family.key for family in families for tool in family.tools}
    return Loaded(tuple(families), loaded.refusals, owners)
