"""A model select past Slack's 100 options: an `external_select` that Slack fills as the
person types.

Slack sends a `block_suggestion` for each change and takes the options from the answer. The
answer lists the first matches (`daimon.core.model_switch.ModelPicker.limited`) in option
groups by provider. A pick from it arrives as the block action a static select sends, so it
is checked like any other pick.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any, Final

_OTHER: Final = "Other"


def external_model_select(
    *, action_id: str, placeholder: str, initial_option: dict[str, Any] | None = None
) -> dict[str, Any]:
    """The select element; Slack asks for its options with an empty search on opening."""
    element: dict[str, Any] = {
        "type": "external_select",
        "action_id": action_id,
        "placeholder": {"type": "plain_text", "text": f"{placeholder} (type to narrow)"},
        "min_query_length": 0,
    }
    if initial_option is not None:
        element["initial_option"] = initial_option
    return element


def option_groups(options: Iterable[tuple[str | None, dict[str, Any]]]) -> dict[str, Any]:
    """The `block_suggestion` answer: `(provider, option)` pairs in groups, in order."""
    groups: dict[str, list[dict[str, Any]]] = {}
    for group, option in options:
        groups.setdefault(group or _OTHER, []).append(option)
    if not groups:
        return {"options": []}
    return {
        "option_groups": [
            {"label": {"type": "plain_text", "text": label[:75]}, "options": listed}
            for label, listed in groups.items()
        ]
    }
