"""Off-thread PNG table renderer using the bundled PyMC Labs Inter faces."""

from __future__ import annotations

import asyncio
import io
import re
import unicodedata
from dataclasses import replace
from functools import cache
from typing import cast
from urllib.parse import unquote, urlsplit

from daimon.adapters.discord.embed import escape_markdown
from daimon.core.fonts import FONT_DIR as _FONTS
from daimon.core.tables import Alignment, MarkdownTable, render_tables
from fontTools.ttLib import TTFont  # pyright: ignore[reportMissingTypeStubs]
from PIL import Image, ImageDraw, ImageFont

import discord

_NUMBER = re.compile(r"[-+−]?[$€£¥]?\d[\d,. ]*(?:%|[kKMBx])?")
_PAD = 12
_FENCE = re.compile(r"(```.*?```)", re.DOTALL)
_BACKTICKS = re.compile(r"`+")
_CELL_MARKUP = re.compile(
    r"(?P<escape>\\[^\w\s])|(?P<code>`+)|"
    r"(?P<markdown>\[(?P<label>(?:\\.|\[[^\[\]]*\]|[^\[\]\\])*)\]\()|"
    r"(?P<angle><(?=https?://))|(?P<bare>https?://)",
    re.IGNORECASE,
)
_URL = re.compile(r"""https?://(?:\[[0-9a-f:.%]+\])?[^\s<>"`\[\]\\]*""", re.IGNORECASE)
# A dotted name reads as an address, unless it ends like a file's.
_ADDRESS_LABEL = re.compile(
    r"://|\bwww\.|(?<![^\s@])[^\s@]+@[^\s@]+|\b(?:[0-9]{1,3}\.){3}[0-9]{1,3}\b|"
    r"\b(?=[\w-]*[^\W\d_])[\w-]+:[0-9]{1,5}\b|[\w-]+(?:\.[\w-]+)*\."
    r"(?!(?:csv|docx?|eml|gif|html?|ics|ipynb|jpe?g|json|md|parquet|pdf|png|pptx?|py|svg|txt|xlsx?|ya?ml)"
    r"(?!\.?[\w/?#-]))[^\W\d_]{2,}\b",
    re.IGNORECASE,
)
_ADDRESS_PUNCTUATION = str.maketrans(
    "\u00b7\u2024\u2027\u3002\uff0e\uff61\ufe52\u2236\u02f8\uff1a\u2044", ".......:::/", "\\"
)


def _looks_like_address(label: str) -> bool:
    probe = unicodedata.normalize("NFKC", unquote(label)).translate(_ADDRESS_PUNCTUATION)
    probe = "".join(char for char in probe if not unicodedata.category(char).startswith("M"))
    return _ADDRESS_LABEL.search(probe) is not None


def _url_end(text: str, start: int, *, angle: bool, bare: bool) -> int:
    match = _URL.match(text, start)
    if match is None:
        return start
    end = match.end()
    if angle:
        return end
    depth = 0
    for index in range(start, end):
        if text[index] == "(":
            depth += 1
        elif text[index] == ")":
            if not depth:
                end = index
                break
            depth -= 1
    if bare:
        while end > start and text[end - 1] in ".,;:!?":
            end -= 1
    return end


def _host(url: str) -> str:
    try:
        return urlsplit(url).hostname or ""
    except ValueError:
        return ""


def _site(url: str) -> str:
    """The link's own host in ASCII, or nothing when a label can't hold or show it."""
    try:
        host = _host(url)
        host = host if host.isascii() else host.encode("idna").decode("ascii")
    except UnicodeError:
        host = ""
    return host if len(host) <= 60 else ""


def _cell_links(cell: str) -> tuple[str, str, list[tuple[str, str]]]:
    """Return image text, text outside links, and the links in source order."""
    drawing: list[str] = []
    outside: list[str] = []
    links: list[tuple[str, str]] = []
    cursor = start = 0
    while match := _CELL_MARKUP.search(cell, cursor):
        cursor = match.end()
        if ticks := match["code"]:
            for closing in _BACKTICKS.finditer(cell, cursor):
                if closing.group() == ticks:
                    cursor = closing.end()
                    break
            continue
        if match["escape"]:
            continue
        markdown = match["markdown"] is not None
        bare = match["bare"] is not None
        angle = match["angle"] is not None or (markdown and cell.startswith("<", cursor))
        url_start = match.start() if bare else cursor + int(markdown and angle)
        end = _url_end(cell, url_start, angle=angle, bare=bare)
        if end == url_start:
            continue
        closing = (">" if angle else "") + (")" if markdown else "")
        url = cell[url_start:end]
        if not cell.startswith(closing, end) or not _host(url):
            continue
        label = match["label"] or ""
        before = cell[start : match.start()]
        outside.append(before)
        cursor = start = end + len(closing)
        drawing.extend((before, label if markdown else cell[match.start() : start]))
        links.append((url, label))
    return "".join((*drawing, cell[start:])), "".join((*outside, cell[start:])), links


def _masked_link(label: str, url: str) -> str:
    label = " ".join(label.split())
    label = "".join(
        char for char in label if not unicodedata.category(char).startswith("C")
    ).strip()
    site = ""
    if not label or _looks_like_address(label):
        # The words stay, with the link's real site after them. An address alone is replaced, and
        # so is a label with "://", which Discord does not make a link.
        site = _site(url)
        words = label if site and " " in label and "://" not in label else ""
        label, site = (words, f" ({site})") if words else (site or "Link", "")
    if len(label) + len(site) > 80:
        label = label[: 79 - len(site)].rstrip() + "…"
    label += site
    label = escape_markdown(label).replace("<", r"\<")
    return f"[{discord.utils.escape_mentions(label)}](<{url}>)"


def _table_links(table: MarkdownTable) -> tuple[MarkdownTable, str]:
    headers = tuple(_cell_links(header)[0] for header in table.headers)
    rows: list[tuple[str, ...]] = []
    lines: list[str] = []
    for row in table.rows:
        cells = [_cell_links(cell) for cell in row]
        rows.append(tuple(drawing for drawing, _, _ in cells))
        row_label = next(
            (
                drawing
                for drawing, outside, _ in cells
                if any(char.isalnum() for char in outside)
                and not _NUMBER.fullmatch(outside.strip())
            ),
            "",
        )
        links: dict[str, str] = {}
        for header, (_, _, cell_links) in zip(headers, cells, strict=True):
            for url, label in cell_links:
                if url not in links:
                    links[url] = _masked_link((header if links else row_label) or label, url)
        if links:
            lines.append("- " + " · ".join(links.values()))
    if not lines:
        return table, ""
    return replace(table, headers=headers, rows=tuple(rows)), "\n".join(lines) + "\n"


def _aligned(alignment: Alignment, cell: str, *, header: bool) -> Alignment:
    """A body cell holding only a number sits right, like a column of figures, unless its
    column is centred or right-aligned already."""
    if alignment == "left" and not header and _NUMBER.fullmatch(cell.strip()):
        return "right"
    return alignment


@cache
def _supported_codepoints(face: str) -> frozenset[int]:
    with TTFont(_FONTS / face) as font:
        cmap = cast(dict[int, str], font.getBestCmap())
        return frozenset(cmap)


def _wrap(text: str, font: ImageFont.FreeTypeFont, width: int) -> list[str]:
    lines: list[str] = []
    current = ""
    for char in text:
        candidate = current + char
        if current and font.getlength(candidate) > width:
            space = candidate.rfind(" ")
            if space > 0:
                lines.append(candidate[:space])
                current = candidate[space + 1 :]
            else:
                lines.append(current)
                current = char
        else:
            current = candidate
    return [*lines, current]


def table_png(table: MarkdownTable) -> bytes:
    """Wrap every cell without clipping; reject excessive pixel allocation."""
    for index, row in enumerate((table.headers, *table.rows)):
        face = "Inter-Bold.ttf" if index == 0 else "Inter-Regular.ttf"
        supported = _supported_codepoints(face)
        if any(ord(char) not in supported for cell in row for char in cell):
            raise ValueError("table contains glyphs unavailable in the bundled font")
    regular = ImageFont.truetype(str(_FONTS / "Inter-Regular.ttf"), 18)
    bold = ImageFont.truetype(str(_FONTS / "Inter-Bold.ttf"), 18)
    cells = (table.headers, *table.rows)
    # Each column is as wide as its longest cell, up to its share of the image.
    limit = min(600, 2400 // len(table.headers))
    widths = [
        min(
            limit,
            int(
                max(
                    (bold if index == 0 else regular).getlength(row[column])
                    for index, row in enumerate(cells)
                )
            )
            + 2 * _PAD
            + 1,
        )
        for column in range(len(table.headers))
    ]
    lefts = [sum(widths[:column]) for column in range(len(widths))]
    wrapped = [
        [
            _wrap(cell, bold if index == 0 else regular, widths[column] - 2 * _PAD)
            for column, cell in enumerate(row)
        ]
        for index, row in enumerate(cells)
    ]
    heights = [max(map(len, row)) * 25 + 24 for row in wrapped]
    total_width, total_height = sum(widths), sum(heights)
    if total_width * total_height > 12_000_000:
        raise ValueError("table image exceeds pixel budget")
    image = Image.new("RGB", (total_width, total_height), "white")
    draw = ImageDraw.Draw(image)
    y = 0
    for index, (row, height) in enumerate(zip(wrapped, heights, strict=True)):
        draw.rectangle(
            (0, y, total_width, y + height),
            fill="#0C1F40" if index == 0 else ("#F7F7F7" if index % 2 else "#FFFFFF"),
        )
        font = bold if index == 0 else regular
        for column, lines in enumerate(row):
            left, width = lefts[column], widths[column]
            alignment = _aligned(table.alignments[column], cells[index][column], header=index == 0)
            for offset, line in enumerate(lines):
                x = left + _PAD
                if alignment == "right":
                    x = left + width - _PAD - font.getlength(line)
                elif alignment == "center":
                    x = left + (width - font.getlength(line)) / 2
                draw.text(
                    (x, y + 12 + offset * 25),
                    line,
                    font=font,
                    fill="#FFFFFF" if index == 0 else "#0C1F40",
                )
        y += height
        draw.line((0, y - 1, total_width, y - 1), fill="#B4E7DD", width=1)
    buffer = io.BytesIO()
    image.save(buffer, format="PNG")
    return buffer.getvalue()


async def render_discord_tables(
    text: str, *, enabled: bool = False
) -> tuple[str, list[discord.File]]:
    async def hook(table: MarkdownTable) -> tuple[bytes, str, str]:
        picture, links = _table_links(table)
        return await asyncio.to_thread(table_png, picture), table.raw, links

    parts = await render_tables(text, hook=hook if enabled else None)
    rendered: list[str] = []
    files: list[discord.File] = []
    for part in parts:
        if isinstance(part, str):
            rendered.append(part)
        else:
            png, raw, links = part
            name = f"table-{len(files) + 1}.png"
            rendered.append(links)
            # Discord caps attachment descriptions (alt text) at 1024 chars.
            files.append(discord.File(io.BytesIO(png), filename=name, description=raw[:1024]))
    text = "".join(rendered)
    if files:  # close the gap each table left, outside code blocks
        parts = _FENCE.split(text)
        text = "".join(
            part if index % 2 else re.sub(r"\n{3,}", "\n\n", part)
            for index, part in enumerate(parts)
        ).strip("\n")
    return text, files
