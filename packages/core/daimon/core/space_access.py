"""What Spaces answer for a place: the hooks the Spaces build fills.

Each hook is None until that build sets it here, and is asked only where the workspace's
`spaces` switch is On (`daimon.core.features.staged.switch_on`); while it is None or the
switch is not On, every caller keeps today's answer.

- `KEY_HOME`: which keys and rules are in reach (`daimon.core.key_home.KeyHome`).
- `SIGNED_ROOM`: the `room` claim of a signed MCP call (`daimon.core.signed_room.SpaceRooms`).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from daimon.core.key_home import KeyHome
    from daimon.core.signed_room import SpaceRooms

KEY_HOME: KeyHome | None = None
SIGNED_ROOM: SpaceRooms | None = None
