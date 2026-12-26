"""The `authorize` decision table, one row per rule of the formal model.

Each row names the guard it pins from `formal/access_control/AccessControl.tla`
(`G_*`), so a rule that drifts from the model fails here by name. Rows record
the rules as they stand on main. Action-time re-checks are covered where they
happen (`tests/turn/test_reauthorize.py`, the OAuth callback and publish tests).
The channel default and channel environment rows have no guard in the model yet.
"""

from __future__ import annotations

import pytest
from daimon.core.access_policy import (
    CHANNEL_SCOPE_PREFIX,
    AgentRule,
    ChannelRule,
    TenantAccessPolicy,
    attach_automatic_rules,
)
from daimon.core.authz import (
    Action,
    AgentRef,
    Decision,
    OwnDmRead,
    Place,
    SessionFacts,
    Subject,
    Surface,
    authorize,
)
from daimon.core.turn_hold import TurnHold

PINNED = TenantAccessPolicy(agent_channel_pins={"acme": ("C_ACME",)})
NOWHERE = TenantAccessPolicy(agent_channel_pins={"acme": ()})
DISPLAY_PINNED = TenantAccessPolicy(agent_channel_pins={"Acme Display": ("C_ACME",)})
SEALED = TenantAccessPolicy(sealed_channel_ids=("C_SEAL",))
PROTECTED = TenantAccessPolicy(protected_channel_ids=("C_PROT",))
INVOKERS = TenantAccessPolicy(invoker_user_ids=("U_OK",))
OPEN = TenantAccessPolicy()

MEMBER = Subject(is_admin=False, platform_user_id="U_MEM")
ADMIN = Subject(is_admin=True, platform_user_id="U_ADM")
ADMIN_INSIDE = Subject(
    is_admin=True, platform_user_id="U_ADM", origin_channel_ids=frozenset({"C_ACME"})
)
BEARER = Subject(is_admin=True, platform_user_id=None)
TWO_CHANNELS = TenantAccessPolicy(agent_channel_pins={"acme": ("C_ACME", "C_OPS")})
AGENT_KEY_ADMIN = Subject(is_admin=True, platform_user_id="U_ADM", via_agent_key=True)
READER = AgentRef.of("acme-reader", "acme-reader", "acme")
ACME_SEALED = TenantAccessPolicy(sealed_channel_ids=("C_ACME",))
ACME = AgentRef.of("acme", "acme")
ACME_DISPLAY = AgentRef.of("acme-config", "Acme Display", "acme-config")
INSIDE = Place(channel_id="C_ACME", parent_channel_id="C_ACME")
THREAD_INSIDE = Place(channel_id="T1", parent_channel_id="C_ACME")
OUTSIDE = Place(channel_id="C_OTHER", parent_channel_id="C_OTHER")
ISOLATED = TenantAccessPolicy(
    sealed_channel_ids=("C_ACME",),
    isolated_channel_ids=("C_ACME",),
    agent_channel_pins={"acme": ("C_ACME",)},
)
SHARED = AgentRef.of("shared", "shared")
SETUP_ORIGIN = Place(channel_id="T_SETUP", parent_channel_id="C_ACME", setup_thread=True)


def _deny(reason: str) -> Decision:
    return Decision(False, reason)  # pyright: ignore[reportArgumentType]


ALLOW = Decision(True)

ROWS: list[tuple[str, TenantAccessPolicy, dict[str, object], Decision]] = [
    # --- G_pin_turn: a pinned agent runs only in its channels ---
    (
        "G_pin_turn member outside",
        PINNED,
        {"subject": MEMBER, "action": Action.RUN_AGENT, "agent": ACME, "place": OUTSIDE},
        _deny("runs_elsewhere"),
    ),
    (
        "G_pin_turn member inside",
        PINNED,
        {"subject": MEMBER, "action": Action.RUN_AGENT, "agent": ACME, "place": INSIDE},
        ALLOW,
    ),
    (
        "G_pin_turn thread under the pinned channel",
        PINNED,
        {"subject": MEMBER, "action": Action.RUN_AGENT, "agent": ACME, "place": THREAD_INSIDE},
        ALLOW,
    ),
    (
        "G_pin_turn admin in a channel is still held",
        PINNED,
        {"subject": ADMIN, "action": Action.RUN_AGENT, "agent": ACME, "place": OUTSIDE},
        _deny("runs_elsewhere"),
    ),
    (
        "G_pin_turn empty pin list fails closed",
        NOWHERE,
        {"subject": MEMBER, "action": Action.RUN_AGENT, "agent": ACME, "place": INSIDE},
        _deny("runs_elsewhere"),
    ),
    (
        "G_pin_turn unpinned agent runs anywhere",
        PINNED,
        {
            "subject": MEMBER,
            "action": Action.RUN_AGENT,
            "agent": AgentRef.of("other"),
            "place": OUTSIDE,
        },
        ALLOW,
    ),
    (
        "G_pin_offchannel member DM is outside every pin",
        PINNED,
        {"subject": MEMBER, "action": Action.RUN_AGENT, "surface": Surface.DM, "agent": ACME},
        _deny("runs_elsewhere"),
    ),
    # --- admin trust model: admins exempt where only they see the output ---
    (
        "admin trust model: admin DM is pin-exempt",
        PINNED,
        {"subject": ADMIN, "action": Action.RUN_AGENT, "surface": Surface.DM, "agent": ACME},
        ALLOW,
    ),
    (
        "admin trust model: admin hub turn is pin-exempt",
        PINNED,
        {"subject": ADMIN, "action": Action.RUN_AGENT, "surface": Surface.HUB, "agent": ACME},
        ALLOW,
    ),
    (
        "admin trust model: member hub turn is held",
        PINNED,
        {"subject": MEMBER, "action": Action.RUN_AGENT, "surface": Surface.HUB, "agent": ACME},
        _deny("runs_elsewhere"),
    ),
    # --- an approved share lets a member run an agent kept to channels, on the hub only ---
    (
        "shared agent: a member's hub turn passes a pinned agent",
        PINNED,
        {
            "subject": MEMBER,
            "action": Action.RUN_AGENT,
            "surface": Surface.HUB,
            "agent": ACME,
            "shared": True,
        },
        ALLOW,
    ),
    (
        "shared agent: no other surface reads the share",
        PINNED,
        {
            "subject": MEMBER,
            "action": Action.RUN_AGENT,
            "surface": Surface.DM,
            "agent": ACME,
            "shared": True,
        },
        _deny("runs_elsewhere"),
    ),
    (
        "shared agent: a channel turn is still held to the pin",
        PINNED,
        {
            "subject": MEMBER,
            "action": Action.RUN_AGENT,
            "agent": ACME,
            "place": OUTSIDE,
            "shared": True,
        },
        _deny("runs_elsewhere"),
    ),
    (
        "shared agent: an agent key is never exempt",
        PINNED,
        {
            "subject": Subject(platform_user_id="U_MEM", via_agent_key=True),
            "action": Action.RUN_AGENT,
            "surface": Surface.HUB,
            "agent": ACME,
            "shared": True,
        },
        _deny("runs_elsewhere"),
    ),
    (
        "shared agent: a client is refused before the share is read",
        PINNED,
        {
            "subject": Subject(platform_user_id="U_MEM", client=True),
            "action": Action.RUN_AGENT,
            "surface": Surface.HUB,
            "agent": ACME,
            "shared": True,
        },
        _deny("client_requester"),
    ),
    (
        "shared agent: a held turn gets no exemption",
        PINNED,
        {
            "subject": MEMBER,
            "action": Action.RUN_AGENT,
            "surface": Surface.HUB,
            "agent": ACME,
            "hold": TurnHold(platform="discord", channel_id="C_HELD", client=False),
            "shared": True,
        },
        _deny("runs_elsewhere"),
    ),
    (
        "shared agent: a channel's own agent never leaves its channel",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.RUN_AGENT,
            "surface": Surface.HUB,
            "agent": ACME,
            "shared": True,
        },
        _deny("runs_elsewhere"),
    ),
    (
        "shared agent: the role gate above it still holds",
        TenantAccessPolicy(
            agent_rules={"acme": AgentRule(invoker_role_ids=("710000000000000001",))}
        ),
        {
            "subject": MEMBER,
            "action": Action.RUN_AGENT,
            "surface": Surface.HUB,
            "agent": ACME,
            "shared": True,
        },
        _deny("invoker_not_allowed"),
    ),
    # --- G_operator_bypass_closed: no-platform bearers are never exempt ---
    (
        "G_operator_bypass_closed bearer agent chat",
        PINNED,
        {
            "subject": BEARER,
            "action": Action.RUN_AGENT,
            "surface": Surface.AGENT_CHAT,
            "agent": ACME,
        },
        _deny("runs_elsewhere"),
    ),
    (
        "G_operator_bypass_closed bearer on the hub surface",
        PINNED,
        {"subject": BEARER, "action": Action.RUN_AGENT, "surface": Surface.HUB, "agent": ACME},
        _deny("runs_elsewhere"),
    ),
    # --- G_pin_routine(_names) / G_pin_handoff(_names): every name, no admin ---
    (
        "G_pin_routine_names pin on the display name",
        DISPLAY_PINNED,
        {
            "subject": ADMIN,
            "action": Action.RUN_AGENT,
            "surface": Surface.ROUTINE,
            "agent": ACME_DISPLAY,
            "place": Place(),
        },
        _deny("runs_elsewhere"),
    ),
    (
        "G_pin_routine into the pinned channel",
        DISPLAY_PINNED,
        {
            "subject": MEMBER,
            "action": Action.RUN_AGENT,
            "surface": Surface.ROUTINE,
            "agent": ACME_DISPLAY,
            "place": Place(channel_id="C_ACME"),
        },
        ALLOW,
    ),
    (
        "G_pin_handoff_names from a DM origin",
        DISPLAY_PINNED,
        {
            "subject": ADMIN,
            "action": Action.RUN_AGENT,
            "surface": Surface.HANDOFF,
            "agent": ACME_DISPLAY,
            "place": Place.from_origin(parent_channel_id="C_ACME", thread_id="dm:abc"),
        },
        _deny("runs_elsewhere"),
    ),
    # --- G_pin_write / G_pin_write_submit: configuring a pinned agent ---
    (
        "G_pin_write member outside",
        PINNED,
        {"subject": MEMBER, "action": Action.CONFIGURE, "agent": ACME, "place": OUTSIDE},
        _deny("runs_elsewhere"),
    ),
    (
        "G_pin_write member inside",
        PINNED,
        {"subject": MEMBER, "action": Action.CONFIGURE, "agent": ACME, "place": INSIDE},
        ALLOW,
    ),
    (
        "G_pin_write admin anywhere",
        PINNED,
        {"subject": ADMIN, "action": Action.CONFIGURE, "agent": ACME, "place": OUTSIDE},
        ALLOW,
    ),
    (
        "G_pin_write_submit vanished target fails closed",
        PINNED,
        {"subject": MEMBER, "action": Action.CONFIGURE, "agent": AgentRef.unresolved()},
        _deny("agent_unresolved"),
    ),
    (
        "G_pin_write unpinned tenant",
        TenantAccessPolicy(),
        {"subject": MEMBER, "action": Action.CONFIGURE, "agent": AgentRef.unresolved()},
        ALLOW,
    ),
    (
        "member mints nothing, even inside the pin",
        PINNED,
        {"subject": MEMBER, "action": Action.MINT_CODING_TOKEN, "agent": ACME, "place": INSIDE},
        _deny("admin_required"),
    ),
    (
        "owner of the agent mints for it, bound inside a pin",
        PINNED,
        {
            "subject": MEMBER,
            "action": Action.MINT_CODING_TOKEN,
            "agent": ACME,
            "place": INSIDE,
            "owned_by_caller": True,
        },
        ALLOW,
    ),
    (
        "owner of the agent mints unbound",
        TenantAccessPolicy(),
        {
            "subject": MEMBER,
            "action": Action.MINT_CODING_TOKEN,
            "agent": ACME,
            "owned_by_caller": True,
        },
        ALLOW,
    ),
    (
        "a client never mints, even owning the agent",
        PINNED,
        {
            "subject": Subject(is_admin=False, platform_user_id="U_CLIENT", client=True),
            "action": Action.MINT_CODING_TOKEN,
            "agent": ACME,
            "owned_by_caller": True,
        },
        _deny("client_requester"),
    ),
    (
        "an agent key never mints, even for the agent's owner",
        PINNED,
        {
            "subject": Subject(is_admin=False, platform_user_id="U_MEM", via_agent_key=True),
            "action": Action.MINT_CODING_TOKEN,
            "agent": ACME,
            "owned_by_caller": True,
        },
        _deny("admin_required"),
    ),
    (
        "server admin mints unbound, as before",
        PINNED,
        {"subject": ADMIN, "action": Action.MINT_CODING_TOKEN, "agent": ACME},
        ALLOW,
    ),
    (
        "server admin mints bound from inside the channel",
        ACME_SEALED,
        {
            "subject": ADMIN_INSIDE,
            "action": Action.MINT_CODING_TOKEN,
            "agent": ACME,
            "place": INSIDE,
        },
        ALLOW,
    ),
    (
        "server admin outside a sealed channel mints nothing for its agent",
        ACME_SEALED,
        {"subject": ADMIN, "action": Action.MINT_CODING_TOKEN, "agent": ACME, "place": INSIDE},
        Decision(False, "sealed_channel"),
    ),
    # --- channel default: nobody binds a pinned agent outside its pin ---
    (
        "bind default outside the pin, even an admin",
        PINNED,
        {
            "subject": ADMIN,
            "action": Action.BIND_CHANNEL_DEFAULT,
            "agent": ACME,
            "place": Place(channel_id="C_OTHER"),
        },
        _deny("runs_elsewhere"),
    ),
    (
        "bind default under a display-name pin",
        DISPLAY_PINNED,
        {
            "subject": ADMIN,
            "action": Action.BIND_CHANNEL_DEFAULT,
            "agent": ACME_DISPLAY,
            "place": Place(channel_id="C_OTHER"),
        },
        _deny("runs_elsewhere"),
    ),
    (
        "bind default of an agent pinned nowhere",
        NOWHERE,
        {
            "subject": ADMIN,
            "action": Action.BIND_CHANNEL_DEFAULT,
            "agent": ACME,
            "place": Place(channel_id="C_ACME"),
        },
        _deny("runs_elsewhere"),
    ),
    (
        "bind default inside the pin",
        PINNED,
        {
            "subject": MEMBER,
            "action": Action.BIND_CHANNEL_DEFAULT,
            "agent": ACME,
            "place": Place(channel_id="C_ACME"),
        },
        ALLOW,
    ),
    (
        "bind default of an unpinned agent",
        TenantAccessPolicy(),
        {
            "subject": MEMBER,
            "action": Action.BIND_CHANNEL_DEFAULT,
            "agent": ACME,
            "place": Place(channel_id="C_OTHER"),
        },
        ALLOW,
    ),
    # --- pinned sends: a pinned agent posts only inside its pin ---
    (
        "pinned send outside",
        PINNED,
        {"subject": ADMIN, "action": Action.POST, "agent": ACME, "place": OUTSIDE},
        _deny("runs_elsewhere"),
    ),
    (
        "pinned send into the requester's own DM",
        PINNED,
        {
            "subject": ADMIN,
            "action": Action.POST,
            "agent": ACME,
            "place": Place(channel_id="D123", own_dm=True),
        },
        ALLOW,
    ),
    (
        "pinned send by the operator (no executing agent)",
        PINNED,
        {"subject": BEARER, "action": Action.POST, "place": OUTSIDE},
        ALLOW,
    ),
    (
        "pinned send by an unresolved agent fails closed",
        PINNED,
        {
            "subject": MEMBER,
            "action": Action.POST,
            "agent": AgentRef.unresolved(),
            "place": OUTSIDE,
        },
        _deny("agent_unresolved"),
    ),
    (
        "protection holds for everyone",
        PROTECTED,
        {"subject": ADMIN, "action": Action.POST, "place": Place(channel_id="C_PROT")},
        _deny("writers_none"),
    ),
    (
        "pinned DM to someone else",
        PINNED,
        {
            "subject": ADMIN,
            "action": Action.DIRECT_MESSAGE,
            "agent": ACME,
            "recipient_id": "U_OTHER",
        },
        _deny("dm_recipient_not_requester"),
    ),
    (
        "pinned DM to the requester",
        PINNED,
        {"subject": ADMIN, "action": Action.DIRECT_MESSAGE, "agent": ACME, "recipient_id": "U_ADM"},
        ALLOW,
    ),
    # --- G_fork_admin / G_pin_fork ---
    (
        "G_fork_admin member",
        TenantAccessPolicy(),
        {"subject": MEMBER, "action": Action.FORK, "agent": AgentRef.of("other")},
        _deny("admin_required"),
    ),
    (
        "G_fork_own member copies the agent answering their own turn",
        TenantAccessPolicy(),
        {"subject": MEMBER, "action": Action.FORK, "agent": ACME, "answering": True},
        ALLOW,
    ),
    (
        "G_fork_own never with an agent key",
        TenantAccessPolicy(),
        {
            "subject": Subject(platform_user_id="U_MEM", via_agent_key=True),
            "action": Action.FORK,
            "agent": ACME,
            "answering": True,
        },
        _deny("admin_required"),
    ),
    (
        "G_fork_own never with no person behind the call",
        TenantAccessPolicy(),
        {"subject": Subject(), "action": Action.FORK, "agent": ACME, "answering": True},
        _deny("admin_required"),
    ),
    (
        "G_fork_own never another organisation's member",
        TenantAccessPolicy(),
        {
            "subject": Subject(platform_user_id="U_CLIENT", client=True),
            "action": Action.FORK,
            "agent": ACME,
            "answering": True,
        },
        _deny("client_requester"),
    ),
    (
        "G_fork_own never from a held turn",
        TenantAccessPolicy(),
        {
            "subject": MEMBER,
            "action": Action.FORK,
            "agent": ACME,
            "answering": True,
            "hold": TurnHold(platform="slack", channel_id="C_HELD", client=False),
        },
        _deny("admin_required"),
    ),
    (
        "G_fork_own a pinned agent still can't be copied",
        DISPLAY_PINNED,
        {"subject": MEMBER, "action": Action.FORK, "agent": ACME_DISPLAY, "answering": True},
        _deny("agent_has_rule"),
    ),
    (
        "G_pin_fork admin forking a pinned agent",
        DISPLAY_PINNED,
        {"subject": ADMIN, "action": Action.FORK, "agent": ACME_DISPLAY},
        _deny("agent_has_rule"),
    ),
    (
        "G_pin_fork admin forking an unpinned agent",
        DISPLAY_PINNED,
        {"subject": ADMIN, "action": Action.FORK, "agent": AgentRef.of("other")},
        ALLOW,
    ),
    # --- caller gates on a platform turn ---
    (
        "protected reply target refuses the turn",
        PROTECTED,
        {"subject": ADMIN, "action": Action.START_TURN, "place": Place(channel_id="C_PROT")},
        _deny("writers_none"),
    ),
    (
        "invoker allowlist refuses a member",
        INVOKERS,
        {"subject": MEMBER, "action": Action.START_TURN},
        _deny("invoker_not_allowed"),
    ),
    (
        "invoker allowlist exempts an admin",
        INVOKERS,
        {"subject": ADMIN, "action": Action.START_TURN},
        ALLOW,
    ),
    # --- G_seal_session_read and channel reads ---
    (
        "sealed channel read from outside",
        SEALED,
        {"subject": MEMBER, "action": Action.READ_CHANNEL, "place": Place(channel_id="C_SEAL")},
        _deny("not_a_reader"),
    ),
    (
        "sealed channel read from inside",
        SEALED,
        {
            "subject": MEMBER,
            "action": Action.READ_CHANNEL,
            "place": Place(channel_id="T9", parent_channel_id="C_SEAL"),
            "origin_channel_ids": frozenset({"C_SEAL", "T9"}),
        },
        ALLOW,
    ),
    (
        "G_seal_session_read a session stays under every seal after an unseal",
        TenantAccessPolicy(),
        {
            "subject": MEMBER,
            "action": Action.READ_SESSION,
            "session": SessionFacts(channel="C_SEAL", seal_ids=frozenset({"C_SEAL"})),
        },
        _deny("not_a_reader"),
    ),
    (
        "G_seal_session_read inside the thread that sealed it",
        TenantAccessPolicy(),
        {
            "subject": MEMBER,
            "action": Action.READ_SESSION,
            "session": SessionFacts(channel="C1", thread="T1", seal_ids=frozenset({"T1"})),
            "origin_channel_ids": frozenset({"C1", "T1"}),
        },
        ALLOW,
    ),
    (
        "G_seal_session_read a legacy session only inside its thread",
        SEALED,
        {
            "subject": MEMBER,
            "action": Action.READ_SESSION,
            "session": SessionFacts(legacy_thread_id="T7"),
            "origin_channel_ids": frozenset({"C9"}),
        },
        _deny("not_a_reader"),
    ),
    (
        "G_seal_session_read a headless session",
        SEALED,
        {"subject": MEMBER, "action": Action.READ_SESSION, "session": SessionFacts()},
        ALLOW,
    ),
    # --- Agent keys are never exempt as admins, whoever minted them ---
    (
        "G_selfedit_gate admin's agent key configuring a pinned agent",
        PINNED,
        {
            "subject": AGENT_KEY_ADMIN,
            "action": Action.CONFIGURE,
            "surface": Surface.CONFIG,
            "agent": ACME,
        },
        _deny("runs_elsewhere"),
    ),
    (
        "admin_trust admin's agent key on the hub is held to the pin",
        PINNED,
        {
            "subject": AGENT_KEY_ADMIN,
            "action": Action.RUN_AGENT,
            "surface": Surface.HUB,
            "agent": ACME,
        },
        _deny("runs_elsewhere"),
    ),
    (
        "G_fork_admin an admin's agent key cannot fork",
        TenantAccessPolicy(),
        {"subject": AGENT_KEY_ADMIN, "action": Action.FORK, "agent": ACME},
        _deny("admin_required"),
    ),
    # --- G_pin_report_reader: a reader variant carries its source's names ---
    (
        "G_pin_report_reader a pinned agent's reader off-channel",
        PINNED,
        {
            "subject": MEMBER,
            "action": Action.RUN_AGENT,
            "surface": Surface.AGENT_CHAT,
            "agent": READER,
        },
        _deny("runs_elsewhere"),
    ),
    # --- Session reads (G_seal_session_read, admin trust model) ---
    (
        "admin_trust admin never reads another account's sealed channel session from the hub",
        SEALED,
        {
            "subject": ADMIN,
            "action": Action.READ_SESSION,
            "surface": Surface.HUB,
            "session": SessionFacts(channel="C_SEAL", seal_ids=frozenset({"C_SEAL"}), owned=False),
        },
        _deny("not_owner"),
    ),
    (
        "admin_trust admin never reads another member's private DM",
        SEALED,
        {
            "subject": ADMIN,
            "action": Action.READ_SESSION,
            "surface": Surface.HUB,
            "session": SessionFacts(channel="D123", owned=False, private=True),
        },
        _deny("not_owner"),
    ),
    (
        "admin_trust admin reads their OWN sealed DM-shaped session from the hub",
        SEALED,
        {
            "subject": ADMIN,
            "action": Action.READ_SESSION,
            "surface": Surface.HUB,
            "session": SessionFacts(
                channel="D123", owned=True, private=True, seal_ids=frozenset({"C_SEAL"})
            ),
        },
        ALLOW,
    ),
    (
        "admin_trust admin never continues a sealed channel session",
        SEALED,
        {
            "subject": ADMIN,
            "action": Action.CONTINUE_SESSION,
            "surface": Surface.HUB,
            "session": SessionFacts(channel="C_SEAL", seal_ids=frozenset({"C_SEAL"})),
        },
        _deny("not_a_reader"),
    ),
    (
        "G_seal_session_read member never reads another account's session",
        TenantAccessPolicy(),
        {
            "subject": MEMBER,
            "action": Action.READ_SESSION,
            "surface": Surface.HUB,
            "session": SessionFacts(channel="C_OPEN", owned=False),
        },
        _deny("not_owner"),
    ),
    (
        "admin_trust an admin's agent key gets no hub read exemption",
        SEALED,
        {
            "subject": AGENT_KEY_ADMIN,
            "action": Action.READ_SESSION,
            "surface": Surface.HUB,
            "session": SessionFacts(channel="C_SEAL", seal_ids=frozenset({"C_SEAL"}), owned=False),
        },
        _deny("not_owner"),
    ),
    # --- Isolation: an isolated channel's own agents stay in, others stay out ---
    (
        "isolation shared agent inside",
        ISOLATED,
        {"subject": MEMBER, "action": Action.RUN_AGENT, "agent": SHARED, "place": THREAD_INSIDE},
        _deny("own_agents_only"),
    ),
    (
        "isolation own agent inside",
        ISOLATED,
        {"subject": MEMBER, "action": Action.RUN_AGENT, "agent": ACME, "place": THREAD_INSIDE},
        ALLOW,
    ),
    (
        "isolation own agent by its MA name",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.RUN_AGENT,
            "agent": AgentRef.of("alias", "Team Acme", "acme"),
            "place": INSIDE,
        },
        ALLOW,
    ),
    (
        "isolation unresolved agent inside fails closed",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.RUN_AGENT,
            "agent": AgentRef.unresolved(),
            "place": INSIDE,
        },
        _deny("own_agents_only"),
    ),
    (
        "isolation setup thread answers as the built-in",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.RUN_AGENT,
            "agent": SHARED,
            "place": Place(channel_id="T1", parent_channel_id="C_ACME", setup_thread=True),
        },
        ALLOW,
    ),
    (
        "isolation server admin never runs a home agent in web chat, even with web in its rule",
        TenantAccessPolicy(
            channel_rules={"C_ACME": ChannelRule(readers="own", writers="own")},
            agent_rules={"acme": AgentRule(runs_in=("C_ACME", "web"))},
        ),
        {"subject": ADMIN, "action": Action.RUN_AGENT, "surface": Surface.WEB, "agent": ACME},
        _deny("runs_elsewhere"),
    ),
    (
        "isolation server admin never runs a home agent in their own DM",
        ISOLATED,
        {"subject": ADMIN, "action": Action.RUN_AGENT, "surface": Surface.DM, "agent": ACME},
        _deny("runs_elsewhere"),
    ),
    (
        "isolation own agent never posts outside",
        ISOLATED,
        {"subject": ADMIN, "action": Action.POST, "agent": ACME, "place": Place(own_dm=True)},
        _deny("own_agents_only"),
    ),
    (
        "isolation shared agent never posts inside",
        ISOLATED,
        {"subject": MEMBER, "action": Action.POST, "agent": SHARED, "place": THREAD_INSIDE},
        _deny("own_agents_only"),
    ),
    (
        "isolation own agent sends no DM",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.DIRECT_MESSAGE,
            "agent": ACME,
            "recipient_id": "U_MEM",
        },
        _deny("own_agents_only"),
    ),
    (
        "isolation shared agent reads nothing inside",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.READ_CHANNEL,
            "agent": SHARED,
            "place": INSIDE,
            "origin_channel_ids": frozenset({"C_ACME"}),
        },
        _deny("own_agents_only"),
    ),
    (
        "isolation own agent reads inside",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.READ_CHANNEL,
            "agent": ACME,
            "place": INSIDE,
            "origin_channel_ids": frozenset({"C_ACME"}),
        },
        ALLOW,
    ),
    # --- Isolation: a call held to C reads only C and C's sessions ---
    (
        "isolation own agent reads nothing outside",
        ISOLATED,
        {"subject": MEMBER, "action": Action.READ_CHANNEL, "agent": ACME, "place": OUTSIDE},
        _deny("own_agents_only"),
    ),
    (
        "isolation own agent reads a thread inside",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.READ_CHANNEL,
            "agent": ACME,
            "place": THREAD_INSIDE,
            "origin_channel_ids": frozenset({"C_ACME"}),
        },
        ALLOW,
    ),
    (
        "isolation an origin inside holds a shared agent's reads",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.READ_CHANNEL,
            "agent": SHARED,
            "place": OUTSIDE,
            "origin": SETUP_ORIGIN,
        },
        _deny("own_agents_only"),
    ),
    (
        "isolation an origin outside leaves a shared agent's reads alone",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.READ_CHANNEL,
            "agent": SHARED,
            "place": OUTSIDE,
            "origin": OUTSIDE,
        },
        ALLOW,
    ),
    (
        "isolation own agent reads no other channel's session",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.READ_SESSION,
            "agent": ACME,
            "session": SessionFacts(channel="C_OTHER"),
        },
        _deny("own_agents_only"),
    ),
    (
        "isolation own agent reads no DM session",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.CONTINUE_SESSION,
            "agent": ACME,
            "session": SessionFacts(private=True),
        },
        _deny("own_agents_only"),
    ),
    (
        "isolation an origin inside holds a shared agent's session reads",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.READ_SESSION,
            "agent": SHARED,
            "origin": THREAD_INSIDE,
            "session": SessionFacts(channel="C_OTHER"),
        },
        _deny("own_agents_only"),
    ),
    (
        "isolation an admin's hub read through the own agent is not held",
        ISOLATED,
        {
            "subject": ADMIN,
            "action": Action.READ_SESSION,
            "surface": Surface.HUB,
            "agent": ACME,
            "session": SessionFacts(channel="C_OTHER", owned=False),
        },
        ALLOW,
    ),
    (
        "isolation shared agent saves no routine into a thread inside",
        ISOLATED,
        {"subject": MEMBER, "action": Action.SAVE_ROUTINE, "agent": SHARED, "place": THREAD_INSIDE},
        _deny("own_agents_only"),
    ),
    (
        "isolation shared agent is published in no workflow homed inside",
        ISOLATED,
        {"subject": MEMBER, "action": Action.PUBLISH_WORKFLOW, "agent": SHARED, "place": INSIDE},
        _deny("own_agents_only"),
    ),
    (
        "workflow grants are a member's to ask for, never to approve",
        OPEN,
        {"subject": MEMBER, "action": Action.GRANT_WORKFLOW},
        _deny("admin_required"),
    ),
    (
        "workflow grants are never approved with an agent key",
        OPEN,
        {"subject": AGENT_KEY_ADMIN, "action": Action.GRANT_WORKFLOW},
        _deny("admin_required"),
    ),
    (
        "an admin approves workflow grants",
        OPEN,
        {"subject": ADMIN, "action": Action.GRANT_WORKFLOW},
        ALLOW,
    ),
    (
        "isolation shared agent is no channel default inside",
        ISOLATED,
        {"subject": ADMIN, "action": Action.BIND_CHANNEL_DEFAULT, "agent": SHARED, "place": INSIDE},
        _deny("own_agents_only"),
    ),
    # --- Isolation: C's setup thread and the sessions that ran in C ---
    (
        "isolation built-in in the setup thread reads none of the channel's sessions",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.READ_SESSION,
            "agent": SHARED,
            "origin_channel_ids": frozenset({"C_ACME", "T_SETUP"}),
            "session": SessionFacts(channel="C_ACME", thread="T1", seal_ids=frozenset({"C_ACME"})),
        },
        _deny("own_agents_only"),
    ),
    (
        "isolation built-in continues no session of the channel",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.CONTINUE_SESSION,
            "agent": SHARED,
            "origin_channel_ids": frozenset({"C_ACME", "T1"}),
            "session": SessionFacts(channel="C_ACME", thread="T1", seal_ids=frozenset({"T1"})),
        },
        _deny("own_agents_only"),
    ),
    (
        "isolation own agent reads the channel's sessions",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.READ_SESSION,
            "agent": ACME,
            "origin_channel_ids": frozenset({"C_ACME", "T1"}),
            "session": SessionFacts(channel="C_ACME", thread="T1", seal_ids=frozenset({"C_ACME"})),
        },
        ALLOW,
    ),
    (
        "isolation no agent reads a slack thread sealed under the channel",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.READ_SESSION,
            "origin_channel_ids": frozenset({"C_ACME", "C_ACME:1.2"}),
            "session": SessionFacts(seal_ids=frozenset({"C_ACME:1.2"}), channel="C_X"),
        },
        _deny("own_agents_only"),
    ),
    (
        "isolation setup thread holds the built-in to the channel",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.POST,
            "agent": SHARED,
            "place": OUTSIDE,
            "origin": SETUP_ORIGIN,
        },
        _deny("own_agents_only"),
    ),
    (
        "isolation setup thread built-in posts into its own thread",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.POST,
            "agent": SHARED,
            "place": SETUP_ORIGIN,
            "origin": SETUP_ORIGIN,
        },
        ALLOW,
    ),
    (
        "isolation a plain origin inside lets no outside agent post there",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.POST,
            "agent": SHARED,
            "place": THREAD_INSIDE,
            "origin": THREAD_INSIDE,
        },
        _deny("own_agents_only"),
    ),
    (
        "isolation setup thread built-in sends no DM",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.DIRECT_MESSAGE,
            "agent": SHARED,
            "recipient_id": "U_MEM",
            "origin": SETUP_ORIGIN,
        },
        _deny("own_agents_only"),
    ),
    (
        "isolation an own agent creates no agent, even for an admin",
        ISOLATED,
        {"subject": ADMIN, "action": Action.CREATE_AGENT, "agent": ACME},
        _deny("own_agents_only"),
    ),
    (
        "isolation a call from inside creates no agent, whatever agent runs it",
        ISOLATED,
        {"subject": ADMIN, "action": Action.CREATE_AGENT, "agent": SHARED, "origin": SETUP_ORIGIN},
        _deny("own_agents_only"),
    ),
    (
        "isolation an unresolved agent creates no agent",
        ISOLATED,
        {"subject": MEMBER, "action": Action.CREATE_AGENT, "agent": AgentRef.unresolved()},
        _deny("agent_unresolved"),
    ),
    (
        "isolation an outside agent creates agents",
        ISOLATED,
        {"subject": MEMBER, "action": Action.CREATE_AGENT, "agent": SHARED, "origin": OUTSIDE},
        ALLOW,
    ),
    (
        "an unresolved agent creates agents while nothing is isolated",
        PINNED,
        {"subject": MEMBER, "action": Action.CREATE_AGENT, "agent": AgentRef.unresolved()},
        ALLOW,
    ),
    (
        "an agent with a rule publishes only once approved, even for an admin",
        PINNED,
        {"subject": ADMIN, "action": Action.PUBLISH, "agent": ACME, "origin": INSIDE},
        _deny("needs_approval"),
    ),
    (
        "an agent with a rule publishes once approved, even for an admin",
        PINNED,
        {
            "subject": ADMIN,
            "action": Action.PUBLISH,
            "agent": ACME,
            "origin": INSIDE,
            "approved": True,
        },
        ALLOW,
    ),
    (
        "isolation an own agent publishes only once approved, even for an admin",
        ISOLATED,
        {"subject": ADMIN, "action": Action.PUBLISH, "agent": ACME},
        _deny("needs_approval"),
    ),
    (
        "isolation an own agent publishes once approved, even for an admin",
        ISOLATED,
        {"subject": ADMIN, "action": Action.PUBLISH, "agent": ACME, "approved": True},
        ALLOW,
    ),
    (
        "isolation a call from inside publishes only once approved, whatever agent runs it",
        ISOLATED,
        {"subject": ADMIN, "action": Action.PUBLISH, "agent": SHARED, "origin": SETUP_ORIGIN},
        _deny("needs_approval"),
    ),
    (
        "isolation a call from inside publishes once approved, whatever agent runs it",
        ISOLATED,
        {
            "subject": ADMIN,
            "action": Action.PUBLISH,
            "agent": SHARED,
            "origin": SETUP_ORIGIN,
            "approved": True,
        },
        ALLOW,
    ),
    (
        "an unresolved agent publishes nothing while an agent is pinned",
        PINNED,
        {"subject": MEMBER, "action": Action.PUBLISH, "agent": AgentRef.unresolved()},
        _deny("agent_unresolved"),
    ),
    (
        "an unpinned agent publishes from outside",
        ISOLATED,
        {"subject": MEMBER, "action": Action.PUBLISH, "agent": SHARED, "origin": OUTSIDE},
        ALLOW,
    ),
    (
        "a call with no executing agent publishes",
        ISOLATED,
        {"subject": BEARER, "action": Action.PUBLISH},
        ALLOW,
    ),
    (
        "isolation a routine saved in the setup thread stays in the channel",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.SAVE_ROUTINE,
            "agent": SHARED,
            "place": OUTSIDE,
            "origin": SETUP_ORIGIN,
        },
        _deny("own_agents_only"),
    ),
    (
        "isolation a routine saved in the setup thread for the own agent",
        ISOLATED,
        {
            "subject": MEMBER,
            "action": Action.SAVE_ROUTINE,
            "agent": ACME,
            "place": INSIDE,
            "origin": SETUP_ORIGIN,
        },
        ALLOW,
    ),
    (
        "isolation a thread with no known parent fails closed",
        ISOLATED,
        {
            "subject": Subject(),
            "action": Action.RUN_AGENT,
            "surface": Surface.ROUTINE,
            "agent": SHARED,
            "place": Place(channel_id="T9", parent_channel_id="T9", parent_unresolved=True),
        },
        _deny("own_agents_only"),
    ),
    (
        "a thread with no known parent runs while nothing is isolated",
        PINNED,
        {
            "subject": Subject(),
            "action": Action.RUN_AGENT,
            "surface": Surface.ROUTINE,
            "agent": SHARED,
            "place": Place(channel_id="T9", parent_channel_id="T9", parent_unresolved=True),
        },
        ALLOW,
    ),
    # --- Fork: admins only, never a pinned agent ---
    (
        "fork by a member",
        TenantAccessPolicy(),
        {"subject": MEMBER, "action": Action.FORK, "agent": SHARED},
        _deny("admin_required"),
    ),
    (
        "fork of a pinned agent",
        ISOLATED,
        {"subject": ADMIN, "action": Action.FORK, "agent": ACME},
        _deny("agent_has_rule"),
    ),
    (
        "fork of a shared agent by an admin",
        ISOLATED,
        {"subject": ADMIN, "action": Action.FORK, "agent": SHARED},
        ALLOW,
    ),
    # --- channel environments ---
    (
        "server admin sets the workspace default environment",
        ACME_SEALED,
        {"subject": ADMIN, "action": Action.SET_CHANNEL_ENVIRONMENT, "open_network": True},
        ALLOW,
    ),
    (
        "server admin opens the network of a sealed channel from inside it",
        ACME_SEALED,
        {
            "subject": ADMIN_INSIDE,
            "action": Action.SET_CHANNEL_ENVIRONMENT,
            "place": Place(channel_id="C_ACME"),
            "open_network": True,
        },
        ALLOW,
    ),
    (
        "server admin outside a sealed channel cannot open its network",
        ACME_SEALED,
        {
            "subject": ADMIN,
            "action": Action.SET_CHANNEL_ENVIRONMENT,
            "place": Place(channel_id="C_ACME"),
            "open_network": True,
        },
        Decision(False, "sealed_channel"),
    ),
    # --- channel protection and seals: server admins only ---
    (
        "server admin protects or seals any channel",
        SEALED,
        {
            "subject": ADMIN,
            "action": Action.SET_CHANNEL_RULE,
            "place": Place(channel_id="C_OTHER"),
        },
        ALLOW,
    ),
    (
        "server admin archives an isolation copy",
        OPEN,
        {"subject": ADMIN, "action": Action.ARCHIVE_CHANNEL_COPY},
        ALLOW,
    ),
    (
        "an admin's agent key archives no isolation copy",
        OPEN,
        {"subject": AGENT_KEY_ADMIN, "action": Action.ARCHIVE_CHANNEL_COPY},
        _deny("admin_required"),
    ),
    # --- channel budgets: server admins only, never a channel's own admins ---
    # --- channel skills: server admins only, never a channel's own admins ---
]


@pytest.mark.parametrize(
    ("policy", "kwargs", "expected"),
    [pytest.param(policy, kwargs, expected, id=name) for name, policy, kwargs, expected in ROWS],
)
def test_authorize_decision_table(
    policy: TenantAccessPolicy, kwargs: dict[str, object], expected: Decision
) -> None:
    assert authorize(policy, **kwargs) == expected  # pyright: ignore[reportArgumentType]


def test_place_from_origin_maps_a_dm_scope_to_no_channel() -> None:
    assert Place.from_origin(parent_channel_id="C1", thread_id="dm:x") == Place()
    assert Place.from_origin(parent_channel_id="C1", thread_id="T1") == Place(
        channel_id="T1", parent_channel_id="C1"
    )
    assert Place.from_origin(parent_channel_id="C1", thread_id=None) == Place(
        channel_id="C1", parent_channel_id="C1"
    )


def test_a_channel_timer_scope_is_its_parent_channel_for_every_rule() -> None:
    """An unattended channel turn's `ch:` scope is a queue key, not a place."""
    timer = Place.from_origin(parent_channel_id="C_ACME", thread_id=f"{CHANNEL_SCOPE_PREFIX}abc")
    assert timer == INSIDE
    for policy, place in (
        (PINNED, timer),
        (
            PROTECTED,
            Place.from_origin(parent_channel_id="C_PROT", thread_id=f"{CHANNEL_SCOPE_PREFIX}abc"),
        ),
    ):
        normal = Place.from_origin(parent_channel_id=place.parent_channel_id, thread_id=None)
        for action in (Action.RUN_AGENT, Action.START_TURN):
            assert authorize(
                policy, subject=MEMBER, action=action, agent=ACME, place=place
            ) == authorize(policy, subject=MEMBER, action=action, agent=ACME, place=normal)
    assert authorize(PINNED, subject=MEMBER, action=Action.RUN_AGENT, agent=ACME, place=timer)
    assert not authorize(
        PINNED,
        subject=MEMBER,
        action=Action.RUN_AGENT,
        agent=ACME,
        place=Place.from_origin(
            parent_channel_id="C_OTHER", thread_id=f"{CHANNEL_SCOPE_PREFIX}abc"
        ),
    )


@pytest.mark.parametrize("action", [Action.START_TURN, Action.ACT_FOR_CREATOR])
def test_role_gate_requires_current_membership_and_matching_role(action: Action) -> None:
    policy = TenantAccessPolicy(invoker_role_ids=("123",))
    subject = Subject(platform_user_id="U1", verified_membership=True, role_ids=("123",))
    assert authorize(policy, subject=subject, action=action)
    assert not authorize(
        policy, subject=Subject(platform_user_id="U1", role_ids=("123",)), action=action
    )
    assert not authorize(
        policy, subject=Subject(platform_user_id="U1", verified_membership=True), action=action
    )
    assert not authorize(
        policy, subject=Subject(platform_user_id="U1", is_admin=True), action=action
    )


@pytest.mark.parametrize(
    ("name", "metadata", "aliased"),
    [
        ("default", {"daimon_managed": "true", "daimon_name": "default"}, True),
        ("daimon", {"daimon_managed": "true", "daimon_name": "daimon"}, False),
        ("default-reader", {"daimon_reader_of": "h", "daimon_reader_source": "default"}, False),
        ("default", {"daimon_name": "default"}, False),
    ],
    ids=["seeded-renamed", "seeded-unrenamed", "reader", "own-default"],
)
def test_agent_names_when_builtin_name_then_only_the_renamed_seed_takes_the_old_rules(
    name: str, metadata: dict[str, str], aliased: bool
) -> None:
    """A rule on the other built-in name may be a workspace's own agent's."""
    from daimon.core.access_policy import AgentRule, agent_invoker_roles
    from daimon.core.authz import agent_names

    other = "daimon" if name.startswith("default") else "default"
    policy = TenantAccessPolicy(agent_rules={other: AgentRule(invoker_role_ids=("1234",))})
    names = agent_names(name, metadata)
    assert bool(agent_invoker_roles(policy, names)) is aliased, f"{names} under {other}'s rule"


def _reach(*checked: str, platform: str = "discord") -> OwnDmRead:
    return OwnDmRead(platform, frozenset(checked))


#: The room facts made C_SEAL narrow; no admin limited its readers by hand.
NARROW = attach_automatic_rules(
    TenantAccessPolicy(), {"C_SEAL": ChannelRule(readers="inside")}, unknown_narrow=False
)


def _read_limited(
    subject: Subject = MEMBER, policy: TenantAccessPolicy = NARROW, **extra: object
) -> Decision:
    return authorize(
        policy,
        subject=subject,
        action=Action.READ_CHANNEL,
        place=Place(channel_id="C_SEAL"),
        **extra,  # pyright: ignore[reportArgumentType]
    )


def test_own_dm_reach_lets_a_checked_target_past_not_a_reader_and_nothing_else() -> None:
    assert _read_limited(own_dm_read=_reach("C_SEAL")) == ALLOW
    # Every other caller keeps today's answer.
    assert _read_limited().reason == "not_a_reader"
    assert _read_limited(own_dm_read=_reach()).reason == "not_a_reader", "nothing was checked"
    assert _read_limited(own_dm_read=_reach("C_OTHER")).reason == "not_a_reader", "exact target"
    assert _read_limited(own_dm_read=_reach("C_SEAL", platform="slack")).reason == "not_a_reader"
    assert _read_limited(own_dm_read=_reach("C_SEAL", platform="teams")).reason == "not_a_reader"


@pytest.mark.parametrize(
    "subject",
    [
        BEARER,
        AGENT_KEY_ADMIN,
        Subject(platform_user_id="U_MEM", client=True),
    ],
    ids=["no-person", "agent-key", "client"],
)
def test_own_dm_reach_is_for_a_person_never_a_key_or_a_client(subject: Subject) -> None:
    assert not _read_limited(subject, own_dm_read=_reach("C_SEAL"))


def test_own_dm_reach_does_not_lift_a_hold_or_a_limit_an_admin_set_by_hand() -> None:
    held = TurnHold(platform="discord", channel_id="C_HELD", client=False)
    assert not _read_limited(own_dm_read=_reach("C_SEAL"), hold=held)
    # A room an admin sealed keeps its rule, with or without a narrow fact on it.
    reach = _reach("C_SEAL")
    assert _read_limited(policy=SEALED, own_dm_read=reach).reason == "not_a_reader"
    both = attach_automatic_rules(
        SEALED, {"C_SEAL": ChannelRule(readers="inside")}, unknown_narrow=False
    )
    assert _read_limited(policy=both, own_dm_read=reach).reason == "not_a_reader"
    own = TenantAccessPolicy(channel_rules={"C_SEAL": ChannelRule(readers="own", writers="own")})
    assert not _read_limited(policy=own, own_dm_read=reach)
    # A thread under a room sealed by hand follows it.
    thread = authorize(
        SEALED,
        subject=MEMBER,
        action=Action.READ_CHANNEL,
        place=Place(channel_id="T1", parent_channel_id="C_SEAL"),
        own_dm_read=_reach("T1"),
    )
    assert thread.reason == "not_a_reader"


def test_own_dm_reach_reads_a_thread_under_a_narrow_room() -> None:
    def read(checked: str) -> Decision:
        return authorize(
            NARROW,
            subject=MEMBER,
            action=Action.READ_CHANNEL,
            place=Place(channel_id="T1", parent_channel_id="C_SEAL"),
            own_dm_read=_reach(checked),
        )

    assert read("T1") == ALLOW
    assert read("C_SEAL").reason == "not_a_reader", "the thread itself was not checked"


def test_a_reach_latched_turn_posts_only_into_its_own_dm() -> None:
    def post(place: Place) -> Decision:
        return authorize(OPEN, subject=MEMBER, action=Action.POST, place=place, reach_latched=True)

    assert post(Place(channel_id="C_OPEN")).reason == "reach_latched"
    assert post(Place(channel_id="T1", parent_channel_id="C_OPEN")).reason == "reach_latched"
    assert post(Place(channel_id="D1", own_dm=True)) == ALLOW
    unlatched = authorize(
        OPEN, subject=MEMBER, action=Action.POST, place=Place(channel_id="C_OPEN")
    )
    assert unlatched == ALLOW, "a turn that used no reach posts as before"


def test_a_reach_latched_turn_sends_direct_messages_to_its_own_person_only() -> None:
    def send(recipient: str, subject: Subject = MEMBER) -> Decision:
        return authorize(
            OPEN,
            subject=subject,
            action=Action.DIRECT_MESSAGE,
            recipient_id=recipient,
            reach_latched=True,
        )

    assert send("U_OTHER").reason == "reach_latched"
    assert send("U_MEM") == ALLOW
    assert send("U_MEM", BEARER).reason == "reach_latched", "no person to send to"
    unlatched = authorize(
        OPEN, subject=MEMBER, action=Action.DIRECT_MESSAGE, recipient_id="U_OTHER"
    )
    assert unlatched == ALLOW
