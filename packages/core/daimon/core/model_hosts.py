"""Who may run an agent's self-hosted model.

A model gateway passes each request on to one of several hosts. An agent may be held to
some of them (`HostRule`, on its backend revision). Every model request that carries its
conversation reads the rule fresh (`agent_host_rule`) and goes out held to it (`hold_model`),
or not at all: a rule that can't be kept refuses, whatever chose the model.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import agent_backends
from daimon.core.stores.domain import HostRule, ModelHost
from mux.drivers.selfhosted import wire
from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:
    from daimon.core.selfhosted_models import OfferedModel


async def agent_host_rule(
    session: AsyncSession, tenant_id: uuid.UUID, agent_id: str | uuid.UUID | None
) -> HostRule | None:
    """The rule an agent (its record id or its own) states now; None when any host may run it."""
    if not agent_id:
        return None
    if isinstance(agent_id, str):
        agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id)
    revision = await agent_backends.current(session, tenant_id, agent_id)
    return revision.hosts if revision is not None else None


def allowed_hosts(model: OfferedModel, rule: HostRule) -> tuple[ModelHost, ...]:
    """The hosts of `model` that `rule` allows; none when nobody can say who runs it."""
    return tuple(
        host
        for host in model.hosts or ()
        if (host.no_retention or not rule.no_retention)
        and (not rule.only or host.slug in rule.only)
    )


def hold_model(
    model: OfferedModel, rule: HostRule | None
) -> tuple[OfferedModel, wire.HostRule | None]:
    """`model` as the allowed hosts run it, and what the harness is told.

    Hosts differ in price and limits, so the model takes the dearest allowed price: the
    checks before a reply, its limit and the bound on a reported cost all follow.
    """
    from daimon.core.turn.errors import AdmissionDenied  # imports this module

    if rule is None:
        return model, None
    hosts = allowed_hosts(model, rule)
    if not hosts:
        raise AdmissionDenied(reason="backend_unsupported", cause="host_rule")
    into = max(host.input_multiplier for host in hosts)
    out = max(host.output_multiplier for host in hosts)
    price = model.price
    windows = [host.context_window or model.context_window for host in hosts]
    outputs = [host.max_output_tokens or model.max_output_tokens for host in hosts]
    held = replace(
        model,
        price=replace(
            price,
            input=price.input * into,
            output=price.output * out,
            cache_read=price.cache_read * into,
            cache_write=None if price.cache_write is None else price.cache_write * into,
        ),
        context_window=_smaller(model.context_window, windows),
        max_output_tokens=_smaller(model.max_output_tokens, outputs),
    )
    return held, wire.HostRule(
        only=[host.slug for host in sorted(hosts, key=lambda host: host.slug)],
        no_retention=rule.no_retention,
        context_window=held.context_window,
        max_output_tokens=held.max_output_tokens,
    )


def _smaller(listed: int | None, hosts: list[int | None]) -> int | None:
    """The listed limit, or the largest of the hosts' where that is lower."""
    known = [limit for limit in hosts if limit is not None]
    return min(filter(None, (listed, max(known, default=None))), default=None)


NO_DATA_WORDS = "only hosts that keep no data"


def hosts_words(rule: HostRule | None, known: Sequence[ModelHost] | None = None) -> str:
    """Who may run the model, in plain words: "only Acme and Zeta". `known` gives the names;
    a chosen host it lacks is only counted."""
    if rule is None or rule.any_host:
        return "any host"
    if not rule.only:
        return NO_DATA_WORDS
    names = sorted(host.name for host in known or () if host.slug in rule.only)
    if missing := len(rule.only) - len(names):
        names.append(f"{missing} {'other' if names else 'chosen'} host{'s' * (missing > 1)}")
    words = names[0] if len(names) == 1 else ", ".join(names[:-1]) + " and " + names[-1]
    return f"only {words}" + (", while they keep no data" if rule.no_retention else "")


def named_rule(
    names: Sequence[str] | None,
    no_data: bool | None,
    known: Sequence[ModelHost] | None,
    now: HostRule | None,
) -> HostRule | None:
    """The rule a person states by hosts' names ("any" for any host) and whether they must
    keep no data; None when neither is said. The half left out stays as the rule is `now`,
    but "any" alone lifts it all. `ValueError` says which names there are."""
    if names is None and no_data is None:
        return None
    now = now or HostRule()
    if names is None:
        return HostRule(no_retention=bool(no_data), only=now.only)
    asked = [name.strip().casefold() for name in names if name.strip()]
    if asked in ([], ["any"]):
        return HostRule(no_retention=bool(no_data))
    slugs = {key: h.slug for h in known or () for key in (h.slug, h.name.casefold())}
    if not slugs:
        raise ValueError("Who runs that model can't be chosen here.")
    if unknown := [name for name in asked if name not in slugs]:
        offered = ", ".join(
            host.name + (" (keeps no data)" if host.no_retention else "") for host in known or ()
        )
        raise ValueError(f"{', '.join(unknown)} doesn't run that model. Pick from: {offered}.")
    keeps_none = now.no_retention if no_data is None else no_data
    return HostRule(no_retention=keeps_none, only=tuple(slugs[name] for name in asked))


@dataclass(frozen=True)
class HostOption:
    """One entry of a chat panel's host select."""

    label: str
    value: str
    chosen: bool


def host_options(
    known: Sequence[ModelHost] | None, rule: HostRule | None, *, limit: int = 25
) -> tuple[HostOption, ...]:
    """Any host, those that keep no data, or one host by name; none when it can't be chosen.

    A host shown as keeping no data is chosen on that condition."""
    if not known:
        return ()
    rows = [("Any host", HostRule())]
    if any(host.no_retention for host in known):
        rows.append(("Only hosts that keep no data", HostRule(no_retention=True)))
    for host in sorted(known, key=lambda host: (not host.no_retention, host.name)):
        label = f"Only {host.name}" + (", keeps no data" if host.no_retention else "")
        rows.append((label, HostRule(no_retention=host.no_retention, only=(host.slug,))))
    return tuple(
        HostOption(label[:75], _option_value(option), option == (rule or HostRule()))
        for label, option in rows[:limit]
    )


def _option_value(rule: HostRule) -> str:
    return ("no_data" if rule.no_retention else "any") + ":" + ",".join(rule.only)


def option_rule(value: str, known: Sequence[ModelHost] | None) -> HostRule | None:
    """The rule of a picked `host_options` value; None when it is no longer offered."""
    if value not in {option.value for option in host_options(known, None, limit=1000)}:
        return None
    keeps, _, slug = value.partition(":")
    return HostRule(no_retention=keeps == "no_data", only=(slug,) if slug else ())
