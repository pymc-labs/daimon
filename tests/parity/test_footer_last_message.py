"""The attribution footer ("requested by ...", "from the routine ...") ends the last message.

One rule: `split_fenced` keeps the footer whole and puts it at the end of the last chunk
(a chunk of its own when that has no room), and a note added to the words goes before it
(`before_footer`). Every path that chunks a footer-bearing text calls it. These tests
cover each platform's splitter at every size around its limit, find each footer maker
and each hard-cut chunker in the code, and record the deliberate differences.
"""

import ast
import time
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.adapters.discord.split import split_for_discord_safe
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.tools._outbound import OutgoingPost, TurnScope, prepare_posts
from daimon.adapters.mcp.tools.discord._post_transport import split_message_content
from daimon.adapters.slack.split import split_for_slack_safe
from daimon.adapters.teams.card import TEAMS_LIMIT
from daimon.core.config import OutboundSettings
from daimon.core.message_split import split_fenced
from daimon.core.outbound.mentions import (
    Platform,
    attribution_line,
    before_footer,
    peel_footer,
    render_post,
)
from daimon.core.outbound.reach import ReachPlan
from daimon.core.posted_controls import FOOTER_TEMPLATE, RECEIVED_FOOTER
from daimon.testing.factories import make_tenant

ROOT = Path(__file__).resolve().parents[2]
PLATFORMS: tuple[Platform, ...] = ("discord", "slack", "teams")

# Every way a line is made, per platform.
_LINES = [
    dict(requester_id="42"),
    dict(requester_name="Ann"),
    dict(routine_name="Daily digest"),
    dict(workflow_name="Weekly report"),
]

# Each platform's splitters for a text that carries the footer: (limit, split, bounded).
# Only word-boundary splits promise the limit around a repaired code fence.
_SPLITTERS = {
    "discord": [
        (1900, split_for_discord_safe, False),
        (2000, lambda text: split_fenced(text, 2000, word_boundary=True), True),
        (2000, split_message_content, True),
    ],
    "slack": [
        (11800, split_for_slack_safe, False),
        (11800, lambda text: split_fenced(text, 11800, word_boundary=True), True),
        (3000, lambda text: split_fenced(text, 3000, word_boundary=True), True),  # an ask post
    ],
    "teams": [
        (TEAMS_LIMIT, lambda text: split_fenced(text, TEAMS_LIMIT), False),
        (TEAMS_LIMIT, lambda text: split_fenced(text, TEAMS_LIMIT, word_boundary=True), True),
    ],
}


@pytest.mark.parametrize("platform", PLATFORMS)
@pytest.mark.parametrize("kwargs", _LINES)
def test_peel_footer_when_any_attribution_line_then_found(platform, kwargs):
    line = attribution_line(platform, **kwargs)
    if line is None:  # a Discord id is a tag only on Discord
        pytest.skip("no line here")
    assert peel_footer(f"words\n{line}") == ("words", "\n", line), "every line made is found"


def test_peel_footer_when_a_control_card_footer_then_not_an_attribution():
    for card_footer in (FOOTER_TEMPLATE, RECEIVED_FOOTER):
        assert peel_footer(f"words\n{card_footer}") is None, "card footers are their own line"


@pytest.mark.parametrize("platform", PLATFORMS)
def test_split_when_any_size_then_footer_whole_once_and_last(platform):
    line = attribution_line(platform, routine_name="Daily digest")
    assert line is not None
    for limit, split, _ in _SPLITTERS[platform]:
        for size in range(limit - len(line) - 6, limit + 3):
            body = ("word " * (size // 5 + 1))[:size].rstrip()
            text = render_post(body, platform, attribution=line).text
            chunks = split(text)
            assert sum(chunk.count(line) for chunk in chunks) == 1, f"{platform} {limit} {size}"
            assert chunks[-1].endswith(line), f"{platform} {limit} {size}: on the last message"
            assert all(len(chunk) <= limit for chunk in chunks), f"{platform} {limit} {size}"
            assert len(chunks) > 1 or len(text) <= limit
            assert chunks[-1].strip() != line, f"{platform} {limit} {size}: a button is not alone"


@pytest.mark.parametrize("platform", PLATFORMS)
def test_split_when_one_message_then_footer_ends_it(platform):
    line = attribution_line(platform, requester_name="Ann")
    text = render_post("short", platform, attribution=line).text
    for _, split, _ in _SPLITTERS[platform]:
        assert split(text) == [text], f"{platform}: a single message keeps its footer"


def test_split_when_footer_has_no_room_then_last_message_still_holds_words():
    line = "-# requested by <@42>"
    chunks = split_fenced(f"{'a' * 100}\n{line}", 100)
    assert len(chunks) == 2 and chunks[-1].endswith(f"\n{line}") and len(chunks[-1]) <= 100
    assert chunks[-1] != line, "the footer is never alone, so a button never sits on it alone"


@pytest.mark.parametrize("platform", PLATFORMS)
def test_split_when_fenced_code_then_every_message_fits_and_footer_ends_the_last(platform):
    line = attribution_line(platform, routine_name="Daily digest")
    code = "```python\n" + "x = compute(1, 2)  # note\n" * 260 + "```"
    for limit, split, bounded in _SPLITTERS[platform]:
        if not bounded:
            continue
        for size in range(limit - 80, limit + 3, 7):
            text = render_post(f"{code[:size]}\n```\n{code}", platform, attribution=line).text
            chunks = split(text)
            assert all(len(c) <= limit for c in chunks), f"{platform} {limit} {size}"
            assert chunks[-1].endswith(line), f"{platform} {limit} {size}"
            assert sum(c.count(line) for c in chunks) == 1, f"{platform} {limit} {size}"


def test_peel_footer_when_text_is_made_of_footer_like_lines_or_newlines_then_fast_and_safe():
    lines = ("requested by x\n" * 1266).rstrip()
    assert len(split_fenced(lines, 1900)) > 1, "no recursion on a run of footer-like lines"
    start = time.monotonic()
    assert peel_footer("\n" * 19000 + "x") is None
    assert split_fenced("\n" * 19000 + "requested by x", 1900)[-1].endswith("requested by x")
    assert time.monotonic() - start < 1, "a run of newlines is not quadratic"


def test_before_footer_when_text_has_footer_then_note_goes_before_it():
    line = 'from the routine "Daily"'
    assert before_footer(f"words\n{line}", "\n\nNote.") == f"words\n\nNote.\n{line}"
    assert before_footer("words", "\n\nNote.") == "words\n\nNote."


def test_footer_makers_when_listed_then_each_reaches_a_footer_aware_split():
    """A new `attribution_line` caller must say where its text is chunked."""
    makers = {
        "packages/core/daimon/core/routine_delivery.py": "routine posts: split_fenced in each adapter",
        "packages/core/daimon/core/workflows/delivery.py": "workflow posts: split_fenced in each adapter",
        "packages/adapters/mcp/daimon/adapters/mcp/tools/_outbound.py": "tool posts: split_fenced",
    }
    found = {
        str(path.relative_to(ROOT))
        for path in (ROOT / "packages").rglob("*.py")
        if "tests" not in path.parts
        and "attribution_line(" in path.read_text()
        and path.name != "mentions.py"
    }
    assert found == set(makers), "list every module that makes a footer, with its splitter"


def test_hard_cuts_when_adapters_chunk_text_then_only_answers_without_a_footer():
    """No adapter cuts text at a fixed size, which can cut a footer, except chat answers."""
    answers = {
        "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py",
        "packages/adapters/slack/daimon/adapters/slack/direct_messages.py",
    }  # a model's own answer in a DM: no attribution line is ever added to it
    cuts: set[str] = set()
    for path in (ROOT / "packages/adapters").rglob("*.py"):
        if "tests" in path.parts:
            continue
        for node in ast.walk(ast.parse(path.read_text())):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "range"
                and len(node.args) == 3
                and isinstance(node.args[2], ast.Constant)
                and isinstance(node.args[2].value, int)
                and node.args[2].value >= 1000
            ):
                cuts.add(str(path.relative_to(ROOT)))
    assert cuts == answers, "chunk with split_fenced, which keeps the footer last"


async def test_batch_when_posts_reach_other_places_then_each_carries_the_footer(
    db_session, db_session_factory
):
    """Deliberate: a batch is separate posts in separate places, not one split message."""
    tenant = await make_tenant(db_session, platform="discord", workspace_id="W_FOOT_1")
    await db_session.commit()
    runtime = SimpleNamespace(
        session_factory=db_session_factory,
        settings=SimpleNamespace(outbound=OutboundSettings(), features={}),
        teams_client=None,
    )
    auth = AuthIdentity(
        account_id=uuid.uuid4(), tenant_id=tenant.id, role=cast(Any, "member"), platform="discord"
    )
    scope = TurnScope(
        key=f"turn:{uuid.uuid4()}", kind="live", own_places=frozenset({"home"}), requester_id="42"
    )
    posts = await prepare_posts(
        cast(Any, runtime),
        auth,
        [OutgoingPost(text="a", place="C2"), OutgoingPost(text="b", place="C3")],
        plan=ReachPlan(places=2),
        scope=scope,
    )
    assert [p.text.endswith("-# requested by <@42>") for p in posts] == [True, True]
