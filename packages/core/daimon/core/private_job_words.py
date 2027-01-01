"""The fixed words for saving, running and containing a private job."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Final

ONLY_TO_OWNER: Final = (
    "This is a private job: it reports only to its owner. To send to other people, its owner "
    "can say 'make it a shared job'; it then stops reading their mail and closed rooms."
)
PRIVATE_JOB_CONFIRMATION: Final = (
    "This is a private job: it reads what you can read and reports only to you. "
    "It cannot message other people or use the web."
)
PRIVATE_JOB_HOSTED_CONFIRMATION: Final = (
    "This is a private job: it reads the rooms you can read and reports only to you. "
    "On Gemini it does not read your mail, calendar, tasks or documents. "
    "It cannot message other people or use the web."
)
SHARED_JOB_HINT: Final = (
    "This shared job can message other people, so it cannot read your mail, calendar, tasks, "
    "closed rooms, or named document outlines, sheets and slide outlines. "
    "Say 'make it a private job' to let it use those reads and report only to you."
)
SHARED_JOB_ROOMS_HINT: Final = (
    "This shared job can message other people, so it cannot read closed rooms. "
    "Say 'make it a private job' to let it read those and report only to you."
)
PRIVATE_DESTINATION_REFUSAL: Final = (
    "A private job reports to your private chat; this one posts in {place}."
)
PRIVATE_DESTINATION_UNSET_REFUSAL: Final = (
    "A private job reports to your private chat; this one has no delivery set yet."
)
PRIVATE_PROVIDER_REFUSAL: Final = (
    "A private job needs an agent on Claude; this agent runs elsewhere."
)
PRIVATE_HOSTED_PROVIDER_REFUSAL: Final = (
    "A private job needs an agent on Claude or Gemini; this agent runs elsewhere."
)
PRIVATE_CHAT_REFUSAL: Final = (
    "This private job did not run: Daimon could not open its owner's private chat. "
    "The owner can allow direct messages from this server, then run it again."
)
PRIVATE_CHAT_UNAVAILABLE: Final = (
    "This private job did not run: Daimon could not connect it to its owner's private chat "
    "just now. Run it again, or wait for its next time. If that does not help, tell whoever runs "
    "Daimon."
)
PRIVATE_GATE_REFUSAL: Final = (
    "A private job on Gemini needs Daimon to check each tool call, and that check is off here. "
    "Whoever runs Daimon can turn it on."
)
PRIVATE_PINNED_REFUSAL: Final = (
    "This agent runs on a Gemini setup that an operator fixed by hand, and that setup has no "
    "private jobs. An operator can remove it."
)
PRIVATE_JOB_REFUSALS: Final[Mapping[str, str]] = {
    "private_job_agent_elsewhere": PRIVATE_PROVIDER_REFUSAL,
    "private_job_provider_unsupported": PRIVATE_HOSTED_PROVIDER_REFUSAL,
    "private_job_calls_unchecked": PRIVATE_GATE_REFUSAL,
    "private_job_agent_pinned": PRIVATE_PINNED_REFUSAL,
    "private_job_chat_closed": PRIVATE_CHAT_REFUSAL,
    "private_job_chat_unavailable": PRIVATE_CHAT_UNAVAILABLE,
}
"""Why a private job did not run, as Issues name it, and what its owner reads."""
PRIVATE_JOB_WEB_REFUSAL: Final = (
    "A private job is made in your chat app, not on the web. Ask there."
)
PRIVATE_OWNER_REFUSAL: Final = (
    "Only the owner can make or switch a private job, and only in a chat they started."
)
PRIVATE_JOB_PLATFORM: Final = "discord"
PRIVATE_JOB_PLATFORM_REFUSAL: Final = (
    "This chat app cannot deliver a private job to your private chat. Make it a shared job here."
)
PRIVATE_CONNECTION_TOOL_REFUSAL: Final = (
    "This tool is outside this private job's read list. Ask its owner to use it in their own chat."
)
PRIVATE_CONNECTION_PROOF_REFUSAL: Final = (
    "This run could not confirm the private job's settings, so it cannot use your personal reads. "
    "Ask its owner to run it again."
)


def private_destination_refusal(destination_id: str | None) -> str:
    if destination_id is None:
        return PRIVATE_DESTINATION_UNSET_REFUSAL
    return PRIVATE_DESTINATION_REFUSAL.format(place="another room")


def private_platform_refusal(platform: str) -> str | None:
    """Private delivery is available only through Discord's owner chat."""
    return None if platform == PRIVATE_JOB_PLATFORM else PRIVATE_JOB_PLATFORM_REFUSAL
