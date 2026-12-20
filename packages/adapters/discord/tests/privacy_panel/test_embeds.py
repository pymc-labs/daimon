"""build_post_delete_container + build_deleted_state_container tests."""

from __future__ import annotations

import discord
import pytest
from daimon.adapters.discord.privacy_panel.embeds import (
    build_deleted_state_container,
    build_post_delete_container,
)
from daimon.core.ma import SessionDeletionReport
from daimon.core.purge import AccountPurgeResult, AccountPurgeWithPendingMemory, PurgeReport


def _text_displays(container: discord.ui.Container[discord.ui.LayoutView]) -> list[str]:
    """Collect content from all TextDisplay children in the container."""
    return [item.content for item in container.children if isinstance(item, discord.ui.TextDisplay)]


def _joined_text(container: discord.ui.Container[discord.ui.LayoutView]) -> str:
    return "\n".join(_text_displays(container))


def _make_result(**purge_kwargs: int) -> AccountPurgeResult:
    """Build an AccountPurgeResult with empty sessions and given PurgeReport fields."""
    return AccountPurgeResult(db=PurgeReport(**purge_kwargs))


_MEMORY_WARNING = (
    "We could not confirm deletion of all your personal memories "
    "from Anthropic. Ask the person who runs research-bot to check."
)


@pytest.mark.parametrize("queued", [False, True])
@pytest.mark.parametrize("memory_pending", [False, True])
@pytest.mark.parametrize(
    ("failed", "upstream_error", "transcript_warning"),
    [
        (0, False, None),
        (1, False, "We could not delete 1 chat transcript from Anthropic."),
        (0, True, "We could not confirm deletion of all chat transcripts from Anthropic."),
    ],
)
def test_post_delete_container_reports_saved_receiver_requests(
    queued: bool,
    memory_pending: bool,
    failed: int,
    upstream_error: bool,
    transcript_warning: str | None,
) -> None:
    result_type = AccountPurgeWithPendingMemory if memory_pending else AccountPurgeResult
    result = result_type(
        db=PurgeReport(accounts=1),
        receiver_cleanup_queued=queued,
        sessions=SessionDeletionReport(deleted=2, failed=failed, upstream_error=upstream_error),
    )
    rendered = _joined_text(build_post_delete_container(result, bot_display_name="research-bot"))
    title = (
        "## ⚠ Deletion incomplete"
        if transcript_warning or memory_pending
        else "## ✅ Account deleted"
    )
    assert rendered.splitlines()[0] == title
    assert rendered.count("✓ 2 conversation transcript(s) deleted from Anthropic") == 1
    assert rendered.count(_MEMORY_WARNING) == int(memory_pending)
    if transcript_warning:
        assert (
            rendered.count(
                "Your research-bot account was deleted, but chat transcript deletion is incomplete."
            )
            == 1
        )
        assert rendered.count(transcript_warning) == 1
        if memory_pending:
            assert rendered.index(transcript_warning) < rendered.index(_MEMORY_WARNING)
    else:
        assert rendered.count("Your research-bot account has been deleted.") == 1
        assert rendered.count("You can start again by using research-bot.") == 1
        assert "chat transcript deletion is incomplete" not in rendered
        assert "We could not confirm deletion of all chat transcripts" not in rendered
    receipt = (
        "-# Requests to delete your account records on connected servers were saved. "
        "This receipt confirms local deletion only. You don't need to submit the request again."
    )
    assert rendered.count(receipt) == int(queued)
    if queued:
        assert rendered.index(receipt) < rendered.index("Usage records are retained")
    if memory_pending:
        assert rendered.index(_MEMORY_WARNING) < rendered.index("Usage records are retained")
        if queued:
            assert rendered.index(_MEMORY_WARNING) < rendered.index(receipt)


def test_post_delete_container_has_no_stripe() -> None:
    """No accent colour: "Account deleted" says the outcome."""
    result = AccountPurgeResult(
        db=PurgeReport(
            routines=2,
            principal_links=1,
            cli_principals=0,
            platform_principals=1,
            user_configs=1,
            accounts=1,
        )
    )
    container = build_post_delete_container(result)
    assert container.accent_colour is None, "a Daimon card draws no stripe; the title says it"


def test_post_delete_container_header_starts_with_deleted() -> None:
    """First TextDisplay uses the account deletion title."""
    result = _make_result(accounts=1)
    container = build_post_delete_container(result)
    texts = _text_displays(container)
    assert texts, "Container must have at least one TextDisplay"
    assert texts[0].startswith("## ✅ Account deleted"), (
        f"Post-delete header must name account deletion; got {texts[0]!r}"
    )
    assert (
        "-# Your daimon account has been deleted.\n-# You can start again by using daimon."
        in texts[0]
    )


def test_post_delete_container_checklist_has_dim_rows() -> None:
    """Checklist rows must be -# prefixed (dim)."""
    result = AccountPurgeResult(
        db=PurgeReport(
            routines=2,
            platform_principals=1,
            principal_links=1,
            accounts=1,
        )
    )
    container = build_post_delete_container(result)
    joined = _joined_text(container)
    assert "-# ✓" in joined, f"Post-delete checklist rows must use '-# ✓' prefix; got {joined!r}"
    assert "2 routine" in joined, "2 routines purged should appear"
    assert "1 linked account" in joined, "1 principal purged should appear"
    assert "1 link(s) between your accounts removed" in joined, (
        "1 principal link removed should appear"
    )
    assert "Account removed" in joined, "account-row removal should appear"


def test_post_delete_container_no_pii_beyond_header() -> None:
    """Checklist rows must contain counts only, not the user_name."""
    result = _make_result(accounts=1)
    container = build_post_delete_container(result)
    texts = _text_displays(container)
    # Skip the header TextDisplay; check remaining rows have no user_name
    checklist_texts = "\n".join(texts[1:]) if len(texts) > 1 else ""
    assert "carlos" not in checklist_texts, (
        f"Checklist rows must not contain user_name (counts only, no PII); got {checklist_texts!r}"
    )


def test_post_delete_container_reports_session_transcripts_deleted() -> None:
    """When sessions.deleted > 0 the container reports the count."""
    result = AccountPurgeResult(
        db=PurgeReport(accounts=1),
        sessions=SessionDeletionReport(deleted=3, failed=0),
    )
    container = build_post_delete_container(result)
    joined = _joined_text(container)
    assert "3 conversation transcript(s) deleted" in joined, (
        f"When sessions.deleted > 0, container must report the count; got {joined!r}"
    )


@pytest.mark.parametrize("failed", [1, 3])
def test_post_delete_container_reports_session_transcript_failures(failed: int) -> None:
    result = AccountPurgeResult(
        db=PurgeReport(accounts=1),
        sessions=SessionDeletionReport(deleted=2, failed=failed),
    )
    container = build_post_delete_container(result)
    joined = _joined_text(container)
    noun = "chat transcript" if failed == 1 else "chat transcripts"
    assert "## ⚠ Deletion incomplete" in joined
    assert "Your daimon account was deleted, but chat transcript deletion is incomplete." in joined
    assert f"We could not delete {failed} {noun} from Anthropic." in joined
    assert "You do not need to retry while daimon keeps trying." in joined
    assert "re-run /privacy" not in joined


@pytest.mark.parametrize("failed", [0, 3])
def test_post_delete_container_discloses_upstream_error_without_retry_hint(failed: int) -> None:
    result = AccountPurgeResult(
        db=PurgeReport(accounts=1),
        sessions=SessionDeletionReport(deleted=0, failed=failed, upstream_error=True),
    )
    container = build_post_delete_container(result)
    joined = _joined_text(container)
    assert "## ⚠ Deletion incomplete" in joined
    assert "Your daimon account was deleted, but chat transcript deletion is incomplete." in joined
    assert "We could not confirm deletion of all chat transcripts from Anthropic." in joined
    assert "Ask the person who runs daimon to check and help remove them." in joined
    assert "We could not delete 3 chat transcripts" not in joined


def test_post_delete_container_upstream_error_row_absent_when_clean() -> None:
    """No upstream_error row when the upstream phase completed."""
    result = AccountPurgeResult(
        db=PurgeReport(accounts=1),
        sessions=SessionDeletionReport(deleted=2, failed=0),
    )
    container = build_post_delete_container(result)
    joined = _joined_text(container)
    assert "could not confirm deletion" not in joined, (
        f"clean upstream phase must not render the upstream_error row; got {joined!r}"
    )


def test_post_delete_container_no_retention_legalese() -> None:
    """Container must not contain retention legalese."""
    result = _make_result(accounts=1)
    container = build_post_delete_container(result)
    joined = _joined_text(container).lower()
    for phrase in ("2 year", "2-year", "retention policy", "billing"):
        assert phrase not in joined, (
            f"Post-delete container must not contain retention legalese; found {phrase!r}"
        )


def test_post_delete_container_user_skills_row_renders_when_nonzero() -> None:
    """user_skills checklist row appears when count > 0."""
    result = _make_result(user_skills=3)
    container = build_post_delete_container(result)
    joined = _joined_text(container)
    assert "3 synced skill(s) forgotten" in joined, (
        "When result.db.user_skills > 0, post-delete container must show the user_skills row"
    )


def test_post_delete_container_user_skills_row_absent_when_zero() -> None:
    """D-PREVIEW-FMT-01: user_skills row is suppressed when count == 0."""
    result = _make_result(user_skills=0, accounts=1)
    container = build_post_delete_container(result)
    joined = _joined_text(container)
    assert "synced skill ledger" not in joined, (
        "zero-count user_skills must NOT render a checklist row (D-PREVIEW-FMT-01)"
    )


def test_post_delete_container_carveout_usage_records_always_present() -> None:
    """usage-records retention carve-out is always shown on the post-delete embed."""
    result = _make_result(accounts=1)
    container = build_post_delete_container(result)
    joined = _joined_text(container)
    assert "service integrity" in joined, (
        "Post-delete container must disclose usage-records retention carve-out"
    )


def test_post_delete_container_carveout_ma_skill_files_always_present() -> None:
    """MA skill files carve-out is always shown on the post-delete embed."""
    result = _make_result(accounts=1)
    container = build_post_delete_container(result)
    joined = _joined_text(container)
    assert "Managed Agents" in joined, (
        "Post-delete container must mention Managed Agents in skill-files carve-out"
    )


def test_post_delete_container_carveout_github_grant_always_present() -> None:
    """GitHub-side OAuth grant carve-out is always shown on the post-delete embed."""
    result = _make_result(accounts=1)
    container = build_post_delete_container(result)
    joined = _joined_text(container)
    assert "github.com/settings/applications" in joined, (
        "Post-delete container must direct users to revoke their GitHub OAuth grant"
    )


def test_deleted_state_container_has_no_stripe() -> None:
    container = build_deleted_state_container("carlos")
    assert container.accent_colour is None, "a Daimon card draws no stripe"


def test_deleted_state_container_has_no_account_copy() -> None:
    container = build_deleted_state_container("carlos")
    joined = _joined_text(container)
    assert "You have no daimon account." in joined
    assert "no data on file" not in joined


def test_deleted_state_container_header_no_warning_glyphs() -> None:
    """Deleted-state header must NOT use warning/error glyphs (D-COPY-02)."""
    container = build_deleted_state_container("carlos")
    texts = _text_displays(container)
    assert texts, "Container must have at least one TextDisplay"
    header_text = texts[0]
    assert "⚠" not in header_text and "❌" not in header_text, (
        "Deleted-state header must NOT use warning glyphs per D-COPY-02"
    )


def test_no_account_state_names_the_configured_bot() -> None:
    """The no-account line uses the configured bot name, like every other platform."""
    container = build_deleted_state_container("carlos", bot_display_name="daimon-staging")
    texts = [c.content for c in container.walk_children() if isinstance(c, discord.ui.TextDisplay)]
    assert "You have no daimon-staging account." in texts
