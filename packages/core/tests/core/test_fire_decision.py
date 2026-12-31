"""Provider decisions at the points where a fire has the facts to make them."""

import pytest
from daimon.core.fire.decision import (
    DefaultAgent,
    DmHold,
    FireRoute,
    HostRule,
    JobDeliveryRefused,
    JobRefused,
    JobRuns,
    JobUnknown,
    PrivateProvider,
    ProviderProfile,
    Sandbox,
    Unreadable,
    decide_job,
)


@pytest.mark.parametrize(
    ("facts", "expected"),
    [
        (FireRoute(to_dm=True, native=True), JobRuns(route="dm")),
        (FireRoute(to_dm=False, native=True), JobRuns(route="provider")),
        (FireRoute(to_dm=False, native=False), JobRuns(route="default")),
        (DefaultAgent("agent_abc", "research"), JobRuns()),
        (
            DefaultAgent("dm_agent_abc", "research"),
            JobRefused(
                "backend_unsupported",
                detail="research is one of Daimon's own agents, which Claude can't run. "
                "Switch it to another provider, or clear the Claude pin where it runs.",
            ),
        ),
        (PrivateProvider(native=True), JobRefused("backend_unsupported")),
        (PrivateProvider(native=False), JobRuns()),
        (
            DmHold(True, "channel", "room", "owner", True),
            JobDeliveryRefused("private_job_reports_elsewhere", "claim"),
        ),
        (
            DmHold(False, "dm", "owner", "owner", False),
            JobDeliveryRefused("source_provenance_unknown", "private"),
        ),
        (DmHold(True, "dm", "owner", "owner", True), JobRuns()),
        (ProviderProfile(None), JobRefused("backend_unsupported")),
        (HostRule(held_to_hosts=True), JobRefused("backend_unsupported", cause="host_rule")),
        (HostRule(held_to_hosts=False), JobRuns()),
        (
            Sandbox("openai.persistent_workspace", False, "Turn on sandbox tools."),
            JobRefused("backend_unsupported", detail="Turn on sandbox tools."),
        ),
        (
            Sandbox("openai.persistent_workspace", None, "Turn on sandbox tools."),
            JobUnknown("The saved sandbox choice could not be confirmed."),
        ),
        (
            Unreadable("The owner has no saved account here."),
            JobUnknown("The owner has no saved account here."),
        ),
    ],
)
def test_decide_job(facts, expected):
    assert decide_job(facts) == expected
