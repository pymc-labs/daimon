"""Keep the registered private argument strict before Pydantic can coerce it."""

from __future__ import annotations


def private_boolean(value: object) -> bool:
    if type(value) is not bool:
        raise ValueError("`private` is true or false. Nothing was changed.")
    return value


def private_switch(value: object) -> bool | None:
    if value is None:
        return None
    return private_boolean(value)
