from __future__ import annotations

from collections.abc import Mapping

from daimon_door import Document, JsonValue, Placed


def withheld_on_read(
    document: Document,
    answer: Mapping[str, JsonValue],
) -> bool:
    place = document.place
    result = answer.get("result")

    if (
        not isinstance(place, Placed)
        or place.own is None
        or "error" in answer
        or not isinstance(result, dict)
        or result.get("isError", False) is not False
    ):
        return False

    meta = result.get("_meta")
    return isinstance(meta, dict) and meta.get("daimon/withheld") is True
