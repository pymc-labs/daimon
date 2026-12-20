from __future__ import annotations

from collections.abc import Mapping
from copy import deepcopy

from daimon.core.spaces import (
    CARRIED_KEYS,
    _as_read,  # pyright: ignore[reportPrivateUsage]
    _same,  # pyright: ignore[reportPrivateUsage]
)
from daimon_door._json import json_value


def convert_space(
    name: str,
    raw: Mapping[str, object],
    *,
    server: str,
    blocks: Mapping[str, Mapping[str, object]],
) -> dict[str, object]:
    result = dict(raw)
    old: dict[str, object] = {}

    for key in CARRIED_KEYS:
        if key not in result:
            continue
        try:
            old[key] = json_value(result.pop(key))
        except ValueError:
            raise ValueError(
                f'Space "{name}", server "{server}": {key} is not valid JSON. Nothing was written.'
            ) from None

    target = dict(blocks.get(server, {}))

    for key, value in old.items():
        if key in target and not _same(value, target[key]):
            raise ValueError(
                f'Space "{name}", server "{server}": {key} differs. Nothing was written.'
            )

    if any(
        value is not None
        and not _same(
            _as_read(key, value),
            _as_read(key, {} if key == "drive" else []),
        )
        for key, value in old.items()
    ):
        target.update({key: value for key, value in old.items() if key not in target})

    out = {s: dict(block) for s, block in blocks.items()}
    if target:
        out[server] = target

    if out or "mcp_servers" in result:
        result["mcp_servers"] = out if any(out.values()) else list(out)

    return deepcopy(result)
