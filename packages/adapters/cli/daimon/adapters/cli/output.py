"""CLI output delivery and uniform table/JSON rendering."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from contextlib import suppress
from typing import BinaryIO

from pydantic import BaseModel
from rich.console import Console
from rich.table import Table


def write_all(stream: BinaryIO, data: bytes) -> None:
    """Write and flush a command stream, closing it on device failure."""
    try:
        remaining = memoryview(data)
        while remaining:
            written = stream.write(remaining)
            if not written:
                raise OSError("output write made no progress")
            remaining = remaining[written:]
        stream.flush()
    except OSError:
        # A second failed flush during interpreter shutdown would replace the exit code.
        with suppress(OSError):
            stream.close()
        raise


def render_table(
    console: Console,
    rows: Sequence[BaseModel],
    columns: Sequence[str],
) -> None:
    table = Table(show_header=True, header_style="bold")
    for column in columns:
        table.add_column(column)
    for row in rows:
        dumped = row.model_dump(mode="json")
        table.add_row(*(str(dumped.get(c, "")) for c in columns))
    console.print(table)


def render_json(console: Console, rows: Sequence[BaseModel | Mapping[str, object]]) -> None:
    payload = [
        row.model_dump(mode="json") if isinstance(row, BaseModel) else dict(row) for row in rows
    ]
    console.print(json.dumps(payload), soft_wrap=True, highlight=False, markup=False, emoji=False)


def emit_rows(
    console: Console,
    rows: Sequence[BaseModel],
    *,
    columns: Sequence[str],
    as_json: bool,
) -> None:
    if as_json:
        render_json(console, rows)
    else:
        render_table(console, rows, columns)
