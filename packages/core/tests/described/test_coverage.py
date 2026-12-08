"""Every tool Daimon's servers register is in one family, and is described once.

Builds both servers once (about 2 s) and reads the family modules; no database.
"""

from collections import Counter
from typing import get_args

from daimon.core.described.families import FAMILIES, LANES, Lane
from daimon.core.described.table import PART_NAMES, TABLE

from .conftest import Registered


def _family_names() -> Counter[str]:
    return Counter(name for family in FAMILIES.values() for name in family.names)


def test_every_registered_tool_has_one_description(registered: Registered) -> None:
    servers = set(registered.main) | set(registered.hub)
    placed = _family_names()
    assert sorted(servers - set(placed)) == [], "a tool in no family: place it"
    assert sorted(set(placed) - servers) == [], "a family names a tool no server registers"
    assert sorted(name for name, count in placed.items() if count > 1) == [], "in two families"
    assert set(TABLE) <= servers, "a description with no tool"
    for module, family in FAMILIES.items():
        missing = family.names - set(TABLE) if family.done else set[str]()
        assert sorted(missing) == [], f"{module} says it is done and leaves tools undescribed"


def test_each_tool_is_in_the_family_of_the_module_that_registers_it(
    registered: Registered,
) -> None:
    """A name both servers register belongs to the main server's module; the hub's family
    holds only the names the hub alone registers."""
    owner = {**registered.hub, **registered.main}
    assert set(registered.hub.values()) == {"hub"}
    assert set(owner.values()) == set(FAMILIES), "a module with no family, or a family with none"
    wrong = {
        name: module
        for module, family in FAMILIES.items()
        for name in family.names
        if owner[name] != module
    }
    assert wrong == {}


def test_each_family_describes_only_its_names() -> None:
    for module, family in FAMILIES.items():
        names = [description.tool.name for description in family.descriptions]
        assert sorted(set(names) - family.names) == [], f"{module} describes another's tool"
        assert len(names) == len(set(names)), f"{module} describes a tool twice"
        assert all(description.family == module for description in family.descriptions)
        if family.done:
            assert set(names) == family.names, f"{module} is done"


def test_every_family_is_in_one_lane() -> None:
    assert set(LANES) == set(get_args(Lane))
    lanes = Counter(module for modules in LANES.values() for module in modules)
    assert set(lanes) == set(FAMILIES), sorted(set(lanes) ^ set(FAMILIES))
    assert sorted(module for module, count in lanes.items() if count > 1) == []


def test_the_parts_of_a_described_tool_carry_its_canonical_names(registered: Registered) -> None:
    servers = set(registered.main) | set(registered.hub)
    assert sorted(set(PART_NAMES) - servers) == [], "parts named for a tool no server registers"
    assert all(len(set(parts)) == len(parts) >= 2 for parts in PART_NAMES.values())
    for name, description in TABLE.items():
        parts = tuple(part.name for part in description.parts)
        assert parts == PART_NAMES.get(name, ()), name
