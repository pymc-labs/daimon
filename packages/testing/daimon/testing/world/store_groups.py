"""The store's group roles and how a login of the app holds each: one declaration for the
app's test login (`daimon.testing.world.app_role`) and the demo's seed. It imports no pytest,
so the demo's image can run it."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

type GrantOptions = Literal["INHERIT TRUE", "INHERIT FALSE, SET TRUE"]


@dataclass(frozen=True, slots=True)
class GroupGrant:
    """One group role the app's login is a member of, and how it holds it."""

    group: str
    options: GrantOptions


STORE_GROUPS = (
    GroupGrant("daimon_app", "INHERIT TRUE"),
    GroupGrant("daimon_data_write", "INHERIT TRUE"),
    GroupGrant("daimon_data_read", "INHERIT FALSE, SET TRUE"),
)
"""The store's group roles: the login uses the first two's rights directly, and switches to
the reader's for a read."""
