"""Each feature says which of its values open access."""

from daimon.core.features.registry import FEATURES, FeatureSpec


def _specs() -> list[FeatureSpec]:
    return list(FEATURES.values())


def test_a_value_that_opens_access_is_one_of_the_features_values() -> None:
    for spec in _specs():
        assert (spec.opens_access or frozenset()) <= set(spec.values), spec.key


def test_every_setting_says_which_values_open_access() -> None:
    assert sorted(spec.key for spec in _specs() if spec.opens_access is None) == []
