import io

import pytest
from daimon.adapters.discord import tables
from daimon.adapters.discord.tables import render_discord_tables
from daimon.testing import table_image_oracle as oracle
from PIL import Image, ImageChops


async def test_wide_table_is_a_readable_bounded_png():
    headers = [f"Column {i} wide heading" for i in range(12)]
    table = "| " + " | ".join(headers) + " |\n"
    table += "| " + " | ".join(["---"] * 12) + " |\n"
    table += "| " + " | ".join(["123.45"] * 12) + " |\n"
    text, files = await render_discord_tables("Before\n" + table + "After", enabled=True)
    assert "Before" in text and "After" in text
    assert "| ---" not in text
    assert len(files) == 1
    image = Image.open(io.BytesIO(files[0].fp.read()))
    assert image.format == "PNG"
    assert image.width <= 2400
    assert image.height >= 98
    assert image.getpixel((0, 0)) == (12, 31, 64)
    assert "table-1.png" not in text and "Table attached" not in text


async def test_table_image_matches_the_oracle_layout():
    source = (
        "| Fruit | Colour | Price |\n|---|---|---|\n| Apple | Red | $1 |\n"
        "| Banana | Yellow | $2 |\n| Orange | Orange | $3 |\n| Pear | Green | $4 |"
    )
    table = oracle._plain_table(source)
    assert table is not None
    reference = oracle._template(table)
    assert reference is not None
    text, files = await render_discord_tables(source, enabled=True)
    assert text == ""
    image = Image.open(io.BytesIO(files[0].fp.read())).convert("RGB")
    assert image.size == reference.size
    assert ImageChops.difference(image, reference).getbbox() is None


async def test_small_table_is_sized_to_its_content():
    _, files = await render_discord_tables("| a | b |\n| --- | --- |\n| 1 | 2 |", enabled=True)
    assert Image.open(io.BytesIO(files[0].fp.read())).width < 400


def test_numeric_cells_align_right_in_left_columns():
    assert tables._aligned("left", "$1,234.50", header=False) == "right"
    assert tables._aligned("left", "12%", header=False) == "right"
    assert tables._aligned("left", "Total", header=False) == "left"
    assert tables._aligned("left", "123", header=True) == "left"


async def test_non_table_text_is_unchanged():
    assert await render_discord_tables("ordinary **answer**") == ("ordinary **answer**", [])


async def test_disabled_rendering_keeps_table_text():
    table = "| A | B |\n| --- | --- |\n| a | b |"
    assert await render_discord_tables(table) == (table, [])


@pytest.mark.parametrize("reference", ["Reference", "[Reference](https://docs.example.com/)"])
async def test_table_links_remain_clickable_beside_the_picture(reference: str):
    address = "https://example.com/guide(v2)?id=a%2Bb@example.com#intro"
    source = (
        f"| Item | Guide | {reference} |\n| --- | --- | --- |\n"
        f"| Atlas | [Read the guide]({address}) | https://example.org/ref |\n"
        "| 12 | [Release notes](https://example.com/notes) | |\n"
        "| 34 | <https://example.org/bare> | |\n"
    )
    text, files = await render_discord_tables("Before\n" + source + "After", enabled=True)
    assert text == (
        f"Before\n- [Atlas](<{address}>) · [Reference](<https://example.org/ref>)\n"
        "- [Release notes](<https://example.com/notes>)\n"
        "- [example.org](<https://example.org/bare>)\nAfter"
    )
    _, image_only = await render_discord_tables(
        source.replace(reference, "Reference", 1)
        .replace(f"[Read the guide]({address})", "Read the guide")
        .replace("[Release notes](https://example.com/notes)", "Release notes"),
        enabled=True,
    )
    assert files[0].fp.read() == image_only[0].fp.read()


async def test_table_link_labels_are_safe_and_targets_are_unique_per_row():
    label = "A [title] with *formatting* and @everyone " + "x" * 80
    source = (
        "| Item | https://wrong.example/heading | Other |\n| --- | --- | --- |\n"
        "| https://wrong.example says hello | [Open](https://right.example/a) | "
        "[Same](https://right.example/a) |\n"
        f"| {label} | [Open](https://right.example/a) | [Extra](https://right.example/b) |\n"
        "| 12 | [www.wrong.example](https://right.example/a) | |"
    )
    text, files = await render_discord_tables(source, enabled=True)
    lines = text.splitlines()
    assert lines[0] == (
        "- [wrong.example](<https://wrong.example>) · [right.example](<https://right.example/a>)"
    )
    assert lines[1] == (
        "- [A \\[title\\] with \\*formatting\\* and @\u200beveryone "
        + "x" * (79 - len("A [title] with *formatting* and @everyone "))
        + "…](<https://right.example/a>) · [Other](<https://right.example/b>)"
    )
    assert lines[2] == "- [right.example](<https://right.example/a>)"
    assert len(files) == 1


@pytest.mark.parametrize(
    ("cell", "label"),
    [
        ("Q4 plan.v2.docx", "Q4 plan.v2.docx"),
        ("invite.ics", "invite.ics"),
        (
            "Invitation: review (ana@team.example)",
            "Invitation: review \\(ana@team.example\\) \\(right.example\\)",
        ),
        ("wrong.example " + "x" * 80, "wrong.example " + "x" * 49 + "… \\(right.example\\)"),
        ("report.pdf (final)", r"report.pdf \(final\)"),
        ("plan.pdf.wrong.example", "right.example"),
        ("wrong.example/plan.pdf", "right.example"),
        ("plan.pdf/login", "right.example"),
        ("notes.md?login=1", "right.example"),
        ("trusted·example", "right.example"),
        ("[trusted․example]", "right.example"),
        ("trusted.c\u034fom", "right.example"),
        ("https∶//trusted‧example", "right.example"),
        ("trusted%2ecom", "right.example"),
        (r"trusted\.com", "right.example"),
        ("user@localhost", "right.example"),
        ("192.168.1.1/admin", "right.example"),
        ("localhost:8080/admin", "right.example"),
        ("Time 10:30, ratio 3:1, decimal 1.5", "Time 10:30, ratio 3:1, decimal 1.5"),
        (
            r"[a](b) **bold** _x_ ~y~ `z` \\path \| <#123>",
            r"\[a\]\(b\) \*\*bold\*\* \_x\_ \~y\~ \`z\` \\path \| \<\#123\>",
        ),
    ],
)
async def test_a_label_never_shows_another_address_than_its_link(cell: str, label: str):
    text, _ = await render_discord_tables(
        f"| File | Link |\n| --- | --- |\n| {cell} | https://right.example/a |", enabled=True
    )
    assert text == f"- [{label}](<https://right.example/a>)"


@pytest.mark.parametrize(
    ("host", "label"), [("аpple.example", "xn--pple-43d.example"), ("é" * 64, "Link")]
)
async def test_table_link_shows_an_ascii_destination_host(host: str, label: str):
    address = f"https://{host}/a"
    text, _ = await render_discord_tables(
        f"| Link |\n| --- |\n| [wrong.example]({address}) |\n| [Log in at wrong.example]({address}) |",
        enabled=True,
    )
    words = "Link" if label == "Link" else f"Log in at wrong.example \\({label}\\)"
    assert text == f"- [{label}](<{address}>)\n- [{words}](<{address}>)"


async def test_table_code_is_not_a_source_of_links():
    table = "| Example |\n| --- |\n| ``https://example.com/` [read](https://example.org/)`` |"
    text, files = await render_discord_tables(table, enabled=True)
    assert text == ""
    assert len(files) == 1
    fenced = f"```markdown\n\n\n{table}\n```"
    text, files = await render_discord_tables(fenced, enabled=True)
    assert text == fenced
    assert files == []


async def test_unsupported_glyphs_preserve_distinct_original_values():
    outputs = []
    for value in ("中文", "日本"):
        table = f"| Value |\n| --- |\n| {value} |\n"
        text, files = await render_discord_tables(table, enabled=True)
        assert text == table
        assert value in text
        assert files == []
        outputs.append(text)
    assert outputs[0] != outputs[1]


async def test_unsupported_header_preserves_table_but_supported_neighbor_renders():
    raw = "| 中文 |\n| --- |\n| 123 |\n"
    supported = "| Value |\n| --- |\n| 456 |\n"
    text, files = await render_discord_tables(raw + "\n" + supported, enabled=True)
    assert raw.rstrip("\n") in text
    assert len(files) == 1


@pytest.mark.parametrize("char", ["x", "é", "\U0001f130"])
@pytest.mark.parametrize("length", [30, 1023, 1024, 1025, 2000])
async def test_attachment_description_is_raw_table_truncated_to_discord_limit(char, length):
    frame = "| Value |\n| --- |\n|  |\n"
    table = frame[:-3] + char * (length - len(frame)) + frame[-3:]
    assert len(table) == length
    _, files = await render_discord_tables(table, enabled=True)
    assert files[0].description == table[:1024]


async def test_render_failure_keeps_raw_table_text():
    table = "| Value | Guide |\n| --- | --- |\n| 中文 | [Open](https://example.com/) |\n"
    assert await render_discord_tables(table, enabled=True) == (table, [])


async def test_closing_a_tables_gap_keeps_blank_lines_in_code():
    source = "a\n\n\n| a | b |\n| --- | --- |\n| 1 | 2 |\n\n\n```\nx\n\n\n\ny\n```\nend"
    text, files = await render_discord_tables(source, enabled=True)
    assert (
        len(files) == 1 and "```\nx\n\n\n\ny\n```" in text and "\n\n\n" not in text.split("```")[0]
    )
