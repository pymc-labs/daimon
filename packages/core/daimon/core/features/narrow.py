"""A feature resolved from the workspace's own rows alone, for a process that reads main's
feature table only through the data store's view of it (`data.ws_feature_values`).

Only a feature in `NARROW_KEYS` may be resolved this way: one set at the deployment and the
workspace tiers alone, depending on no other feature. For such a feature the workspace's rows
and the settings are everything main's resolver reads, so `resolve_narrow` gives exactly what
main's `resolve_one` gives at the same place. It calls it: there is one rule.

Every call of `resolve_narrow` is in a listed place (a test of the feature contracts reads
them), so a new caller is seen in review.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Final, Literal

from daimon.core.config import Settings
from daimon.core.errors import DaimonError
from daimon.core.features.registry import FeatureSpec
from daimon.core.features.resolver import ResolvedFeature
from daimon.core.features.snapshot import FeaturePlace, resolve_one

#: The features a narrow read may resolve.
NARROW_KEYS: Final = frozenset({"demo_workspace"})
_NARROW_TIERS: Final = frozenset({"deployment", "workspace"})


class NotNarrow(DaimonError, ValueError):
    """A feature that needs more than the workspace's own rows to resolve."""

    code: Literal["not_narrow"] = "not_narrow"


@dataclass(frozen=True, slots=True)
class NarrowFeatureRow:
    """The workspace tier's row of a feature, as the store's view shows it."""

    key: str
    value: str
    locked: bool

    @property
    def tier(self) -> Literal["workspace"]:
        return "workspace"


def resolve_narrow(
    spec: FeatureSpec,
    settings: Settings,
    place: FeaturePlace,
    rows: Iterable[NarrowFeatureRow],
) -> ResolvedFeature:
    """`spec` at `place` from the settings and the workspace's own rows, as main resolves it.
    A spec outside `NARROW_KEYS`, set at another tier or depending on another feature, is
    refused: its answer would need rows this read does not have."""
    if spec.key not in NARROW_KEYS or not set(spec.tiers) <= _NARROW_TIERS or spec.depends_on:
        raise NotNarrow(f"{spec.key} cannot be resolved from the workspace's rows alone")
    return resolve_one(spec, settings, place, [r for r in rows if r.key == spec.key])
