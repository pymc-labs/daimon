"""Executable record: only Discord keeps one current copy of each document.

Every chat platform records the files a turn delivers (`daimon.core.delivery_records`).
Only Discord also takes an older copy off its message (`document_versions`): Slack
cannot change the files on a message, and a Teams channel keeps every version in
SharePoint already. So Slack and Teams deliver each file as before and record it. If
another platform gains folding, update this record rather than delete it.
"""

from __future__ import annotations

from daimon.adapters.discord import output_delivery as discord_delivery
from daimon.adapters.slack import output_delivery as slack_delivery
from daimon.adapters.teams import output_delivery as teams_delivery
from daimon.core.delivery_records import SweepDeliveries
from daimon.core.features.registry import FEATURES


def test_the_feature_is_discords_alone() -> None:
    assert FEATURES["document_versions"].platforms == frozenset({"discord"})
    assert FEATURES["document_versions"].default == "off"


def test_slack_and_teams_record_their_deliveries_and_fold_nothing() -> None:
    for module in (slack_delivery, teams_delivery):
        assert vars(module)["SweepDeliveries"] is SweepDeliveries, module.__name__
        assert "DocumentVersions" not in vars(module), f"{module.__name__} folds nothing"
    assert "DocumentVersions" in vars(discord_delivery), "Discord folds"
