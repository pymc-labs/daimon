"""Who may run an agent's model, in the words people read and state it in."""

from __future__ import annotations

import pytest
from daimon.core.model_hosts import host_options, hosts_words, named_rule, option_rule
from daimon.core.stores.domain import HostRule, ModelHost

KNOWN = (
    ModelHost(slug="acme-ai", name="Acme"),
    ModelHost(slug="zeta-cloud", name="Zeta Cloud", no_retention=True),
)
BOTH = HostRule(only=("acme-ai", "zeta-cloud"))


def test_a_rule_reads_as_names_and_never_as_slugs() -> None:
    assert hosts_words(None, KNOWN) == hosts_words(HostRule(), KNOWN) == "any host"
    assert hosts_words(HostRule(no_retention=True)) == "only hosts that keep no data"
    assert hosts_words(BOTH, KNOWN) == "only Acme and Zeta Cloud"
    held = HostRule(no_retention=True, only=("zeta-cloud", "gone"))
    assert hosts_words(held, KNOWN) == "only Zeta Cloud and 1 other host, while they keep no data"
    assert hosts_words(BOTH) == "only 2 chosen hosts", "unknown hosts are counted"


@pytest.mark.parametrize(
    ("names", "no_data", "now", "rule"),
    [
        (None, None, BOTH, None),
        (["acme", "ZETA CLOUD"], None, None, BOTH),
        (["any"], None, BOTH, HostRule()),
        (["any"], True, BOTH, HostRule(no_retention=True)),
        (None, True, BOTH, HostRule(no_retention=True, only=BOTH.only)),
        (None, False, BOTH, BOTH),
        (
            ["Acme"],
            None,
            HostRule(no_retention=True),
            HostRule(no_retention=True, only=("acme-ai",)),
        ),
    ],
)
def test_what_a_person_leaves_out_never_loosens_the_rule(names, no_data, now, rule) -> None:
    assert named_rule(names, no_data, KNOWN, now) == rule


def test_an_unknown_host_names_the_choices() -> None:
    with pytest.raises(ValueError, match=r"Acme, Zeta Cloud \(keeps no data\)"):
        named_rule(["nobody"], None, KNOWN, None)
    with pytest.raises(ValueError, match="can't be chosen here"):
        named_rule(["Acme"], None, None, None)


def test_a_panels_select_keeps_what_its_label_promises() -> None:
    options = host_options(KNOWN, HostRule(no_retention=True, only=("zeta-cloud",)))
    rules = {option.label: option_rule(option.value, KNOWN) for option in options}
    assert rules == {
        "Any host": HostRule(),
        "Only hosts that keep no data": HostRule(no_retention=True),
        "Only Zeta Cloud, keeps no data": HostRule(no_retention=True, only=("zeta-cloud",)),
        "Only Acme": HostRule(only=("acme-ai",)),
    }
    assert [o.label for o in options if o.chosen] == ["Only Zeta Cloud, keeps no data"]
    assert option_rule("any:gone", KNOWN) is None, "a host no longer listed is not set"
    assert host_options(None, None) == (), "no select where hosts can't be chosen"
