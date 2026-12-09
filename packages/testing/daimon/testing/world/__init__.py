"""The made-up test world: its data, the names it may use, and the app's test login.

`WORLD` holds the world's people, roles, rooms, groups and workspace file; `world_file`
writes that file at another revision. `daimon.testing.world.names` holds the made-up names
the world may write. `daimon.testing.world.app_role` sets up the login the app's tests
connect as; the `app_role_engine` fixture of `daimon.testing.pytest_plugin` imports it when
a test asks for it. `daimon.testing.world.store_groups` declares the store's groups that login
joins, and the demo's login too.
"""

from daimon.testing.world.data import (
    WORLD,
    Group,
    JsonValue,
    Origin,
    Person,
    Population,
    Room,
    WorldData,
    world_file,
)

__all__ = [
    "WORLD",
    "Group",
    "JsonValue",
    "Origin",
    "Person",
    "Population",
    "Room",
    "WorldData",
    "world_file",
]
