"""Sandbox links in displayed answers."""

import pytest
from daimon.core.turn.reply_links import display_reply_links


@pytest.mark.parametrize(
    ("text", "shown"),
    [
        ("Created [quartz.txt](/workspace/outputs/quartz.txt).", "Created quartz.txt."),
        ("Created [`quartz.txt`](/workspace/outputs/quartz.txt).", "Created `quartz.txt`."),
        ("[source](/root/work/check.py)", "source"),
        (
            f"[report.pdf](/home/harness/sessions/{'0a' * 16}/work/outputs/report.pdf)",
            "report.pdf",
        ),
        ("[report](</mnt/session/outputs/weekly report.md>)", "report"),
        ("[in.csv](/mnt/session/uploads/in.csv) [notes](/tmp/work/notes.md)", "in.csv notes"),
        ("![chart](/workspace/outputs/chart.png)", "chart"),
        ("![](/workspace/outputs/chart.png)", "chart.png"),
        ("![  ](/workspace/outputs/chart.png)", "chart.png"),
        ("[](/workspace/outputs/report.pdf)", "report.pdf"),
        ("[ \t](</mnt/session/outputs/weekly report.md>)", "weekly report.md"),
        ("[](</workspace/outputs/   >)", "outputs"),
        ("![](</workspace/outputs/   >)", "outputs"),
        ("![](</workspace/outputs/chart.png   >)", "chart.png"),
        (
            "[docs](https://example.com) [site](/workspaces/guide)",
            "[docs](https://example.com) [site](/workspaces/guide)",
        ),
        (
            "`[code](/workspace/outputs/a)` [file](/workspace/outputs/a)",
            "`[code](/workspace/outputs/a)` file",
        ),
        (
            "``[code](/workspace/outputs/a)\nstill code`` [file](/workspace/outputs/a)",
            "``[code](/workspace/outputs/a)\nstill code`` file",
        ),
        ("`one\n \n[file](/workspace/outputs/a) `two", "`one\n \nfile `two"),
        (
            "```md\n[code](/workspace/outputs/a)\n```\n[file](/workspace/outputs/a)",
            "```md\n[code](/workspace/outputs/a)\n```\nfile",
        ),
        (
            "```quartz.txt```\nCreated [quartz.txt](/workspace/outputs/quartz.txt).",
            "```quartz.txt```\nCreated quartz.txt.",
        ),
        ("```code``` [quartz.txt](/workspace/outputs/quartz.txt)", "```code``` quartz.txt"),
        ("~~~md\n[code](/root/work/a)", "~~~md\n[code](/root/work/a)"),
        ("[quartz.txt](/workspace/outputs/qu", "[quartz.txt](/workspace/outputs/qu"),
    ],
)
def test_display_reply_links(text: str, shown: str) -> None:
    assert display_reply_links(text) == shown


def test_distinct_unmatched_backtick_runs_leave_later_links_visible() -> None:
    text = "](/workspace/a) " + " ".join("`" * i for i in range(1, 200))
    assert display_reply_links(text + " [file](/workspace/a)") == text + " file"
