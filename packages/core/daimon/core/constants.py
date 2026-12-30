"""Constants for daimon-core."""

from __future__ import annotations

from typing import Final

from daimon.core.pricing import AGENT_MODEL_PRICING

# The Anthropic models the product offers for Prompt & model. Single source of truth:
# `pricing.AGENT_MODEL_PRICING.keys()` — when a model is added or repriced, both
# surfaces update in lockstep. Tool-pinned models (`pricing.TOOL_MODEL_PRICING`)
# are metered but never selectable here.
#
# The model input is free-text, so submission validates against this tuple.
ALLOWED_MODEL_IDS: tuple[str, ...] = tuple(AGENT_MODEL_PRICING.keys())

# Human-readable label for each selectable model, keyed by the same ids as
# `ALLOWED_MODEL_IDS`. Every entry in `pricing.AGENT_MODEL_PRICING` must have
# one here — `models_catalog.claude_model_choices` falls back to the raw id for
# any id missing from this map, and `test_models_catalog` asserts none does.
MODEL_DISPLAY_NAMES: Final[dict[str, str]] = {
    "claude-opus-5-6": "Opus 5.6",
    "claude-opus-5-5": "Opus 5.5",
    "claude-opus-5-5-fast": "Opus 5.5 fast",
    "claude-fable-5-2": "Fable 5.2",
    "claude-opus-5": "Opus 5",
    "claude-opus-4-8": "Opus 4.8",
    "claude-opus-4-7": "Opus 4.7",
    "claude-sonnet-5-6": "Sonnet 5.6",
    "claude-sonnet-5-5": "Sonnet 5.5",
    "claude-sonnet-5": "Sonnet 5",
    "claude-sonnet-4-6": "Sonnet 4.6",
    "claude-haiku-5-5": "Haiku 5.5",
    "claude-haiku-4-5": "Haiku 4.5",
}

# What a new agent gets when the creator does not name a model: every panel
# prefill and every "no model supplied" fallback reads this one value. It used
# to be a bare literal repeated across the Discord panel, the Discord section
# modal and the Slack submit path, which is how three surfaces ended up a
# generation behind `defaults/agents/default.yaml` while each looked correct in
# isolation. Keep it equal to the model that file pins.
DEFAULT_AGENT_MODEL: str = "claude-sonnet-5-5"

# The per-agent skill and MCP-server limits every surface enforces. The setup
# panel (disabling its add controls) and the chat update path (refusing a
# merge that would exceed the cap) both read these two values, so the two
# surfaces cannot disagree.
#
# These are deliberate product caps chosen to sit below the provider's own
# per-agent limits — not a copy of them. The skill cap is what every backend
# carries: the OpenAI skill pins, digests included, sit in bounded agent
# metadata, and `tests/test_skill_cap_backends.py` keeps this many within it. The
# re-runnable probe at `packages/core/tests/contracts/test_skill_cap.py` checks
# the provider accepts that many, because its own limit has moved before.
AGENT_SKILL_CAP: int = 50
# Skills one conversation leaves to the loader (Dynamic, `skill_loading`). They take no
# attached slot, so the provider's limit does not bound them; this does, so the first
# message's list of them and each loader call stay a bounded read.
LOADABLE_SKILL_CAP: Final[int] = 200
AGENT_MCP_CAP: int = 20

# The byte cap on a single key/token value entered through a private form.
MAX_SECRET_VALUE_BYTES: Final[int] = 4096

# The hosted provider drops saved runs after 55 days; leave a five-day margin
# before closing an unresolved delete as left to its retention.
PENDING_DELETE_RETENTION_DAYS_DEFAULT: Final[int] = 60

# How many times the SDK retries a request before giving up. The SDK's own
# default is 2, which retries a 429 twice honouring `retry-after` and then
# raises. That is enough for a burst and not enough for a sustained overage:
# the Skills API is capped per ORG at 100 requests/minute, so a cold defaults
# sweep across every tenant can sit over the line for longer than two retries
# can wait out. Every adapter runtime passes this when constructing its
# client, so a boot-time sweep paces itself instead of failing half-applied.
MA_MAX_RETRIES: int = 8
