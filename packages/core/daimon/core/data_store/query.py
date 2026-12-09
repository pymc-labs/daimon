"""Rows of a query, parsed into a model by column name: the store's one way to read a row."""

from __future__ import annotations

from collections.abc import Mapping

from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection


async def first_row[M: BaseModel](
    conn: AsyncConnection, model: type[M], sql: str, params: Mapping[str, object]
) -> M | None:
    """The first row ``sql`` returns, parsed into ``model`` by column name, or None."""
    row = (await conn.execute(text(sql), dict(params))).first()
    return None if row is None else model.model_validate(row, from_attributes=True)


async def all_rows[M: BaseModel](
    conn: AsyncConnection, model: type[M], sql: str, params: Mapping[str, object]
) -> list[M]:
    """Every row ``sql`` returns, each parsed into ``model`` by column name."""
    result = await conn.execute(text(sql), dict(params))
    return [model.model_validate(row, from_attributes=True) for row in result]
