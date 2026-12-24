"""Keys and persistence for the tools offered to a chat session."""

from dataclasses import dataclass

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.mcp_identity import PRIVATE_DRAFT
from daimon.core.session_snapshot import SessionSnapshot, hash_mcp_servers
from daimon_door import digest

type ReceiverOfferMarker = tuple[str, str, str]


@dataclass(frozen=True)
class ReceiverOfferKeys:
    servers_hash: str

    @property
    def writes(self) -> str:
        return f"writes:{self.servers_hash}"

    @property
    def draft(self) -> str:
        return digest(f"{self.servers_hash}\n{PRIVATE_DRAFT}")

    def tool(self, name: str) -> str:
        return f"{self.servers_hash}:{name}"

    @property
    def retry_prefix(self) -> str:
        # Older workers keep the tool prefix. Tool names cannot contain a newline.
        return self.tool("\nreceiver-retry:")

    def next_retry(
        self, name: str, registration_digest: str, history: set[ReceiverOfferMarker]
    ) -> ReceiverOfferMarker | None:
        """The original offer is attempt one, including on older sessions."""
        for attempt in (2, 3):
            marker = (name, registration_digest, f"{self.retry_prefix}{attempt}")
            if marker not in history:
                return marker
        return None


def record_receiver_offers(
    snapshot: SessionSnapshot,
    *,
    agent: BetaManagedAgentsAgent,
    markers: tuple[ReceiverOfferMarker, ...] = (),
    invalidated: set[tuple[str, str]] | None = None,
) -> SessionSnapshot:
    """Keep markers for the current agent servers unless explicitly invalidated."""
    history = (*snapshot.receiver_offered, *markers)
    if not history:
        return snapshot
    keys = ReceiverOfferKeys(hash_mcp_servers(agent.mcp_servers))
    legacy = {keys.servers_hash, keys.writes, keys.draft}
    prefix = keys.tool("")
    pruned = tuple(
        dict.fromkeys(
            (name, registration_digest, marker)
            for name, registration_digest, marker in history
            if (marker in legacy or marker.startswith(prefix))
            and (invalidated is None or (name, registration_digest) not in invalidated)
        )
    )
    if pruned == snapshot.receiver_offered:
        return snapshot
    return snapshot.model_copy(update={"receiver_offered": pruned})
