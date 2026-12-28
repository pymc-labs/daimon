"""Deterministic assertions; unavailable evidence never proves absence."""

from __future__ import annotations

import json
import math
import re
from datetime import datetime, timedelta
from decimal import Decimal
from typing import cast

from pydantic import JsonValue

from qa.live.discord import message_visible_at
from qa.live.errors import exception_evidence
from qa.live.schema import Assertion
from qa.live.types import (
    Backend,
    Check,
    Judge,
    Message,
    Pending,
    Turn,
    card_components,
    card_text_of,
    footer_texts,
    obj,
    objects,
    text_components,
    text_of,
)


def answers(turn: Turn, backend: Backend) -> list[Message]:
    return [m for m in turn.messages if backend.classify(m) in {"answered", "answered_tool_only"}]


# A capture gap wider than this many poll intervals could hide running edits.
CARD_GAP_POLLS = 2.5
CARD_STATE_KEYS = ("content", "embeds", "components", "attachments", "edited_timestamp")


def running_card_edits(turn: Turn) -> tuple[int, list[tuple[datetime, Message]]]:
    """Count successive state changes per running card (A->B->A->B is three edits)."""
    samples: list[tuple[datetime, Message]] = []
    seen: set[tuple[str, str]] = set()
    for sample in turn.card_history:
        if (
            sample.get("phase") != "running"
            or not sample.get("message_id")
            or not isinstance(sample.get("observed_at"), str)
            or not isinstance(sample.get("message"), dict)
        ):
            continue
        observation = (str(sample["message_id"]), str(sample["observed_at"]))
        if observation in seen:
            continue
        try:
            observed = datetime.fromisoformat(str(sample["observed_at"]))
        except ValueError:
            raise Pending("running card sample has an invalid observation time") from None
        if observed.tzinfo is None:
            raise Pending("running card sample observation time lacks a timezone")
        seen.add(observation)
        samples.append((observed, sample))
    samples.sort(key=lambda item: item[0])
    previous: dict[str, str] = {}
    edits = 0
    for _, sample in samples:
        identity = str(sample["message_id"])
        card = obj(sample["message"])
        state = json.dumps({key: card.get(key) for key in CARD_STATE_KEYS}, sort_keys=True)
        if identity in previous and previous[identity] != state:
            edits += 1
        previous[identity] = state
    return edits, samples


def _stamp(entry: Message, key: str) -> datetime:
    value = entry.get(key)
    if not isinstance(value, str):
        raise Pending("running card observation time is missing; edit minimum is unproven")
    try:
        stamp = datetime.fromisoformat(value)
    except ValueError:
        raise Pending("running card sample has an invalid observation time") from None
    if stamp.tzinfo is None:
        raise Pending("running card sample observation time lacks a timezone")
    return stamp


def running_capture_covered(
    turn: Turn, samples: list[tuple[datetime, Message]], minimum: int
) -> None:
    """Raise PENDING unless every running card's capture is tight enough to FAIL.

    Coverage is checked per card identity. A card's running interval starts at
    the earliest poll listing it working (`listed_at`, taken before the direct
    read, so failed or slow readbacks still count). It ends when its direct
    read raced to terminal, else at the next poll that no longer listed it
    working, else at terminal proof. Another card's reads never end it.
    """
    counts: dict[str, int] = {}
    for _, sample in samples:
        counts[str(sample["message_id"])] = counts.get(str(sample["message_id"]), 0) + 1
    if max(counts.values(), default=0) < max(2, minimum + 1):
        raise Pending("insufficient running card samples; edit minimum is unproven")
    listed: dict[str, list[datetime]] = {}
    ended: dict[str, list[datetime]] = {}
    intervals: list[JsonValue] = []
    for entry in turn.card_history:
        if entry.get("phase") != "running" or not entry.get("message_id"):
            continue
        identity = str(entry["message_id"])
        observed = _stamp(entry, "observed_at")
        poll = _stamp(entry, "listed_at") if "listed_at" in entry else observed
        listed.setdefault(identity, []).append(poll)
        if entry.get("ended") is True:
            ended.setdefault(identity, []).append(observed)
        intervals.append(entry.get("poll_interval_s"))
    if any(isinstance(i, bool) or not isinstance(i, (int, float)) or i <= 0 for i in intervals):
        raise Pending("running card capture cadence is unknown; edit minimum is unproven")
    if turn.done_s is None:
        raise Pending("running card end is unobserved; edit minimum is unproven")
    bound = CARD_GAP_POLLS * max(cast(float, i) for i in intervals)
    terminal = turn.started_at + timedelta(seconds=turn.done_s)
    polls = sorted({t for times in listed.values() for t in times})
    successful: dict[str, list[datetime]] = {}
    for observed, sample in samples:
        successful.setdefault(str(sample["message_id"]), []).append(observed)
    for identity, times in listed.items():
        good = sorted(successful.get(identity, []))
        if not good:
            raise Pending(f"running card {identity} was never read back; edit minimum is unproven")
        if identity in ended:
            end = min(ended[identity])
        else:
            last = max(times)
            end = next((p for p in polls if p > last), terminal)
        edges = [min(times), *good, max(end, good[-1])]
        widest = max((b - a).total_seconds() for a, b in zip(edges, edges[1:], strict=False))
        if widest > bound:
            missing = sum(
                1
                for e in turn.card_history
                if e.get("phase") == "running"
                and str(e.get("message_id")) == identity
                and e.get("unavailable")
            )
            raise Pending(
                f"running card {identity} capture gap {widest:.1f}s exceeds {bound:.1f}s"
                + (f" ({missing} card readbacks unavailable)" if missing else "")
                + "; edit minimum is unproven"
            )


def component_labels(component: Message) -> list[str]:
    labels = [str(component[key]) for key in ("label", "placeholder") if component.get(key)]
    for key in ("components", "options"):
        for child in objects(component.get(key)):
            labels.extend(component_labels(child))
    return labels


def evaluate(assertion: Assertion, turns: list[Turn], backend: Backend, judge: Judge) -> Check:
    kind = assertion.kind
    turn = next((t for t in turns if t.number == (assertion.turn or assertion.since_turn)), None)
    evidence: list[str] = []
    try:
        if assertion.pending_extension:
            raise Pending(assertion.pending_extension)
        if turn is not None and turn.attribution_pending:
            raise Pending(turn.attribution_pending)
        if kind == "interrupt_within_s":
            raise Pending("headless interrupt hook is not implemented")
        if kind == "any_of":
            children: list[Check] = []
            for child in assertion.alternatives:
                check = evaluate(child, turns, backend, judge)
                children.append(check)
                if check.status == "PASS":
                    return Check(
                        kind, "PASS", f"{check.kind}: {check.reason}", evidence=check.evidence
                    )
            status = "PENDING" if any(c.status == "PENDING" for c in children) else "FAIL"
            return Check(
                kind, status, "; ".join(f"{c.kind}: {c.status} {c.reason}" for c in children)
            )
        if kind in {"answers_total", "threads_created"}:
            if not turns:
                raise Pending("no turns: whole-run count is unavailable")
            if kind == "answers_total":
                identities = {
                    str(m["id"]) for t in turns for m in answers(t, backend) if m.get("id")
                }
            else:
                identities = backend.created_threads(turns)
            count = len(identities)
            maximum = assertion.maximum or 0
            if count <= maximum and any(not t.settled for t in turns):
                raise Pending("turn did not settle; whole-run upper bound is unproven")
            passed = count <= maximum
            reason = f"observed {count} unique {kind}; maximum {maximum}"
        elif kind == "http_check":
            from qa.live.http_probe import check_http

            passed, reason = check_http(assertion)
        elif kind == "cli_check":
            output = backend.cli_read(assertion.cmd or "")
            if not output.strip():
                raise Pending("CLI readback returned no evidence")
            patterns = assertion.expect_all_of or []
            if isinstance(patterns, str):
                try:
                    decoded = cast(JsonValue, json.loads(patterns))
                except ValueError as exc:
                    raise Pending("CLI expect_all_of is not a JSON string list") from exc
                if not isinstance(decoded, list) or not all(isinstance(p, str) for p in decoded):
                    raise Pending("CLI expect_all_of must resolve to a JSON string list")
                patterns = cast(list[str], decoded)
            try:
                for pattern in [assertion.expect, assertion.expect_absent, *patterns]:
                    if isinstance(pattern, str):
                        re.compile(pattern)
            except re.error as exc:
                raise Pending("CLI expectation resolved to an invalid regex") from exc
            passed = (
                (
                    not isinstance(assertion.expect, str)
                    or re.search(assertion.expect, output) is not None
                )
                and (
                    not assertion.expect_absent
                    or re.search(assertion.expect_absent, output) is None
                )
                and all(re.search(pattern, output) is not None for pattern in patterns)
            )
            reason = "read-only CLI expectations " + ("matched" if passed else "did not match")
        elif kind == "db_check":
            actual = backend.db_check(assertion.sql or "", turn or (turns[-1] if turns else None))
            passed = actual == assertion.expect
            reason = f"read-only query result: {actual!r}"
        else:
            if turn is None:
                raise Pending("turn was not executed")
            if kind in {"footer_cost_matches_ledger", "ledger_matches_usage"}:
                from qa.live.billing import footer_matches, totals

                if not turn.settled:
                    raise Pending("billing requires a settled turn")
                billing = backend.billing_evidence(turn)
                expected, debit = totals(billing)
                if kind == "footer_cost_matches_ledger":
                    passed = footer_matches(turn, debit, assertion.tol_usd or 0)
                else:
                    passed = (
                        abs(debit - expected)
                        <= expected * Decimal(str(assertion.tol_pct or 0)) / 100
                    )
                return Check(
                    kind,
                    "PASS" if passed else "FAIL",
                    f"independent expected=${expected}; ledger debit=${debit}; "
                    f"markup={billing.markup}",
                    assertion.turn,
                    evidence=[str(billing.outcome["id"])],
                )
            evidence = [
                f"https://discord.com/channels/{turn.guild_id}/"
                f"{turn.thread_id or turn.channel_id}/{m['id']}"
                for m in turn.messages
                if m.get("id")
            ]
            if kind == "component_present":
                labels = [
                    label
                    for m in turn.messages
                    for c in objects(m.get("components"))
                    for label in component_labels(c)
                ]
                passed = any(re.search(assertion.label_pattern or "", label) for label in labels)
                if not passed and not turn.settled:
                    raise Pending("turn did not settle; component observation is incomplete")
                reason = f"observed component labels: {labels!r}"
            elif kind == "card_text_now":
                rows = backend.current_messages(turn)
                if not rows:
                    raise Pending("card refresh returned no evidence")
                parts = [card_text_of(m) for m in rows]
                if any(not part.strip() for part in parts):
                    raise Pending("current card text unavailable")
                passed = (
                    not assertion.pattern
                    or any(re.search(assertion.pattern, text, re.MULTILINE) for text in parts)
                ) and (
                    not assertion.pattern_absent
                    or not any(
                        re.search(assertion.pattern_absent, text, re.MULTILINE) for text in parts
                    )
                )
                reason = "refreshed card text " + ("matched" if passed else "did not match")
            elif kind == "card_edits_min":
                edits, samples = running_card_edits(turn)
                passed = edits >= assertion.minimum
                if not passed:
                    if not turn.settled:
                        raise Pending("turn did not settle; running card-edit minimum is unproven")
                    running_capture_covered(turn, samples, assertion.minimum)
                reason = (
                    f"observed {edits} successive running card edits; "
                    f"minimum {assertion.minimum}; {len(samples)} running card samples"
                )
            elif kind == "chunks_gap_max_s":
                messages = answers(turn, backend)
                if not messages:
                    raise Pending("no answer messages: delivery gaps are unavailable")
                running_card_ids = {
                    str(sample["message_id"])
                    for sample in turn.card_history
                    if sample.get("phase") == "running" and sample.get("message_id")
                }
                events = [
                    message_visible_at(
                        m,
                        turn.started_at,
                        reused=str(m.get("id"))
                        in running_card_ids | set(turn.baseline_message_ids),
                    )
                    for m in messages
                ]
                if any(event is None for event in events):
                    raise Pending("answer delivery timestamp is unavailable")
                timestamps = sorted(event[0] for event in events if event is not None)
                gap = max(
                    (
                        (b - a).total_seconds()
                        for a, b in zip(timestamps, timestamps[1:], strict=False)
                    ),
                    default=0,
                )
                passed = gap <= (assertion.maximum or 0)
                if passed and not turn.settled:
                    raise Pending("turn did not settle; final delivery gap bound is unproven")
                reason = f"maximum answer delivery gap {gap}s"

            elif kind == "progress_text_seen":
                maximum = assertion.within_s or 0
                matched = False
                unknown_state = False
                for snapshot in turn.progress_text_history:
                    elapsed = snapshot.get("elapsed_s")
                    if (
                        not isinstance(elapsed, (int, float))
                        or isinstance(elapsed, bool)
                        or not math.isfinite(elapsed)
                        or elapsed < 0
                        or not isinstance(snapshot.get("message"), dict)
                    ):
                        raise Pending("progress snapshot evidence is malformed")
                    if (
                        snapshot.get("classification") in {"component_state_unknown", "other_embed"}
                        and elapsed <= maximum
                    ):
                        unknown_state = True
                    if snapshot.get("classification") != "working":
                        continue
                    if elapsed <= maximum and any(
                        re.search(assertion.pattern or "", part, re.MULTILINE)
                        for part in card_components(obj(snapshot.get("message")))
                    ):
                        matched = True
                if not matched and (
                    unknown_state
                    or turn.progress_first_poll_s is None
                    or turn.progress_first_poll_s > maximum
                    or turn.progress_observed_until_s is None
                    or (turn.progress_observed_until_s < maximum and not turn.settled)
                ):
                    raise Pending("early progress observation window is incomplete")
                passed = matched
                reason = (
                    f"non-terminal progress regex {assertion.pattern!r}; "
                    f"observed within {maximum}s={matched}"
                )
            elif kind in {"reply_within_s", "no_silent_drop", "done_within_s"}:
                duration = turn.done_s if kind == "done_within_s" else turn.first_visible_s
                passed = duration is not None and duration <= (assertion.maximum or 0)
                reason = f"observed {duration}s; maximum {assertion.maximum}s"
            elif kind in {"text_present", "text_absent"}:
                if not turn.messages:
                    raise Pending("no messages: text absence is unproven")
                # Match each content/embed component independently. Anchored
                # answers must not be joined to another message or its footer.
                pattern = assertion.pattern or ""
                components: list[str] = []
                for message in turn.messages:
                    parts = text_components(message)
                    for header in turn.agent_subtext_headers:
                        if header.get("message_id") == str(message.get("id")):
                            first, separator, rest = parts[0].partition("\n")
                            if separator and first.rstrip("\r") == header.get("line"):
                                parts[0] = rest
                    components.extend(parts)
                matcher = (
                    re.fullmatch
                    if kind == "text_present" and pattern.startswith("^") and pattern.endswith("$")
                    else re.search
                )
                match = any(matcher(pattern, component, re.MULTILINE) for component in components)
                passed = match if kind == "text_present" else not match
                reason = f"regex {assertion.pattern!r}; matched={match}"
            elif kind in {"channel_text_present", "channel_text_absent"}:
                rows = backend.channel_messages(turn)
                turn.channel_history = rows
                if kind == "channel_text_absent" and not rows:
                    raise Pending("no bot message arrived in the channel observation window")
                matched = any(
                    re.search(assertion.pattern or "", component, re.MULTILINE)
                    for row in rows
                    for component in text_components(row)
                )
                passed = matched if kind == "channel_text_present" else not matched
                reason = (
                    f"parent channel regex {assertion.pattern!r}; "
                    f"matched={matched}; messages={len(rows)}"
                )
            elif kind in {"message_count", "fences_balanced", "footer_on_last_message"}:
                if not turn.ended_at:
                    raise Pending("turn message observation was not completed")
                messages = [m for m in turn.messages if m.get("type") != 21]
                if any(not m.get("id") for m in messages):
                    raise Pending("message identity is unavailable")
                messages = list({str(m["id"]): m for m in messages}.values())
                if kind == "message_count":
                    upper_bound_exceeded = (
                        assertion.maximum is not None and len(messages) > assertion.maximum
                    )
                    if (
                        not turn.settled
                        and not upper_bound_exceeded
                        and (len(messages) < assertion.minimum or assertion.maximum is not None)
                    ):
                        raise Pending("turn did not settle; message count bound is unproven")
                    passed = len(messages) >= assertion.minimum and (
                        assertion.maximum is None or len(messages) <= assertion.maximum
                    )
                    reason = f"observed {len(messages)} unique messages"
                elif kind == "fences_balanced":
                    if not turn.settled:
                        raise Pending("turn did not settle; final code fences are unproven")
                    passed = bool(messages) and all(
                        component.count("```") % 2 == 0
                        for m in messages
                        for component in text_components(m)
                    )
                    reason = "code fences balanced in each message component"
                else:
                    if not turn.settled:
                        raise Pending("turn did not settle; final footer placement is unproven")
                    if len(messages) > 1:
                        if any(not str(m["id"]).isdigit() for m in messages):
                            raise Pending("Discord message order is unavailable")
                        messages.sort(key=lambda m: int(str(m["id"])))
                    footer_ids = [
                        str(m["id"])
                        for m in messages
                        if any(
                            re.search(r"<?\$[0-9]+(?:\.[0-9]+)?\s+used\b", text)
                            for text in footer_texts(m)
                        )
                    ]
                    last = messages[-1] if messages else {}
                    file_only = (
                        bool(last.get("attachments")) and not str(last.get("content", "")).strip()
                    )
                    passed = (
                        bool(messages) and footer_ids == [str(last.get("id"))] and not file_only
                    )
                    reason = (
                        f"cost footer ids={footer_ids}; last={last.get('id')}; "
                        f"file_only={file_only}"
                    )
            elif kind == "thread_name":
                name = backend.thread_name(turn)
                passed = (
                    (assertion.pattern is None or bool(re.search(assertion.pattern, name)))
                    and (
                        assertion.pattern_absent is None
                        or not re.search(assertion.pattern_absent, name)
                    )
                    and (assertion.max_len is None or len(name) <= assertion.max_len)
                )
                reason = f"thread name={name!r}; length={len(name)}"
            elif kind == "in_thread":
                passed = (
                    bool(turn.messages)
                    and bool(turn.thread_id)
                    and all(str(m.get("channel_id")) == turn.thread_id for m in turn.messages)
                )
                reason = f"thread={turn.thread_id}"
            elif kind == "same_thread":
                prior = next((t for t in turns if t.number == assertion.as_turn), None)
                if prior is None or not prior.thread_id:
                    raise Pending("reference turn has no observed thread")
                passed = (
                    bool(turn.thread_id)
                    and turn.thread_id == prior.thread_id
                    and all(str(m.get("channel_id")) == prior.thread_id for m in turn.messages)
                )
                reason = f"thread={turn.thread_id}; reference={prior.thread_id}"
            elif kind == "progress_seen":
                passed = turn.progress_seen_s is not None and (
                    turn.progress_seen_s <= (assertion.within_s or 0)
                )
                reason = f"working state observed at {turn.progress_seen_s}s"
            elif kind == "no_blank_message":
                passed = bool(turn.messages) and all(
                    text_of(m, include_fields=False).strip() for m in turn.messages
                )
                reason = "nonblank message content or embed text"
            elif kind == "no_channel_post":
                if not turn.ended_at:
                    raise Pending("parent channel observation was not completed")
                posts = [
                    m
                    for m in turn.parent_messages
                    if m.get("type") != 21
                    and not (
                        m.get("thread")
                        and re.fullmatch(
                            r"Your chat is ready[.!]?",
                            str(m.get("content", "")),
                            re.IGNORECASE,
                        )
                    )
                ]
                passed = not posts
                reason = f"unexpected parent messages: {[m.get('id') for m in posts]}"
            elif kind == "card_finalized":
                passed = bool(turn.messages) and all(
                    backend.classify(m) != "working"
                    and not re.search(
                        r"(?i)working on it|^\W*(?:working|thinking)…|🧠 thinking|⚙️ running tool",
                        text_of(m),
                    )
                    for m in turn.messages
                )
                reason = "settled card lifecycle"
            elif kind == "reaction_present":
                passed = any(
                    obj(r.get("emoji")).get("name") == assertion.emoji
                    for r in turn.trigger_reactions
                    + [
                        r
                        for sample in turn.trigger_reaction_history
                        for r in objects(sample.get("reactions"))
                    ]
                    + [r for m in turn.messages for r in objects(m.get("reactions"))]
                )
                reason = f"reaction {assertion.emoji}"
            elif kind == "attachments":
                attachments = [a for m in turn.messages for a in objects(m.get("attachments"))]
                if assertion.name_pattern:
                    attachments = [
                        a
                        for a in attachments
                        if re.search(assertion.name_pattern, str(a.get("filename", "")))
                    ]
                upper_bound_exceeded = (
                    assertion.maximum is not None and len(attachments) > assertion.maximum
                )
                if (
                    not turn.settled
                    and not upper_bound_exceeded
                    and (
                        len(attachments) < assertion.minimum
                        or assertion.maximum is not None
                        or assertion.unique
                    )
                ):
                    raise Pending("turn did not settle; attachment count/uniqueness is unproven")
                passed = len(attachments) >= assertion.minimum and (
                    assertion.maximum is None or len(attachments) <= assertion.maximum
                )
                if assertion.unique:
                    previous = {
                        (a.get("filename"), a.get("size"))
                        for t in turns
                        if t.number < turn.number
                        for m in t.messages
                        for a in objects(m.get("attachments"))
                        if not assertion.name_pattern
                        or re.search(assertion.name_pattern, str(a.get("filename", "")))
                    }
                    keys = [(a.get("filename"), a.get("size")) for a in attachments]
                    passed = (
                        passed and not previous.intersection(keys) and len(set(keys)) == len(keys)
                    )
                reason = f"attachment count={len(attachments)}"
            elif kind in {"log_present", "log_absent"}:
                rows = backend.logs(assertion, turn)
                passed = bool(rows) if kind == "log_present" else not rows
                reason = f"event {assertion.event}: {len(rows)} scoped log entries"
            elif kind == "judge":
                try:
                    passed, reason = judge.evaluate(assertion.rubric or "", turn.text)
                except Pending:
                    raise
                except Exception as exc:
                    judge.errors.append(exception_evidence(exc, "judge"))
                    # A broken evaluator is unavailable evidence, not a
                    # product failure. Never expose provider exception bodies.
                    raise Pending(f"judge execution unavailable: {type(exc).__name__}") from None
            else:
                raise Pending(f"unimplemented assertion: {kind}")
        return Check(kind, "PASS" if passed else "FAIL", reason, assertion.turn, evidence)
    except Pending as exc:
        return Check(kind, "PENDING", str(exc), assertion.turn, evidence)
