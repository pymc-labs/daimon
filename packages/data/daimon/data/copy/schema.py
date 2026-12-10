"""A copy worker starts a pass only against the database version it was built for.

The version it was built for is the head of the migrations shipped with its code:
`packages/core/alembic/head.txt`, which CI keeps equal to the chain's one head and the image
copies with `packages/`. The database's version is `alembic_version`, which the store's login,
reading no table of main's, reads through `data.schema_head()` (migration `data_scrub`); a
database from before that function reads as no version. `schema_heads` compares the two, for
the worker before each pass (`Worker.once`) and for a check run by an operator. The check
bounds an out-of-date worker to the pass already in flight: a migration may land during that
pass, the expand and contract rule for migrations makes that safe, and the check stops the
next pass.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Final

import daimon.core
from daimon.core.data_store.query import first_row
from daimon.core.db_transient import sqlstate
from pydantic import BaseModel, ConfigDict
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

#: The migrations' head as shipped beside this code.
HEAD_FILE: Final = Path(daimon.core.__file__).resolve().parents[2] / "alembic" / "head.txt"
#: Postgres's code for a function that does not exist: a database before `data_scrub`.
_NO_FUNCTION: Final = "42883"


def built_head() -> str:
    """The migration head this code was built for."""
    return HEAD_FILE.read_text(encoding="utf-8").strip()


@dataclass(frozen=True, slots=True)
class SchemaHeads:
    """The version a worker was built for and the database's, None when the database is from
    before it could say."""

    built_for: str
    database: str | None

    @property
    def match(self) -> bool:
        return self.database == self.built_for


class _Head(BaseModel):
    model_config = ConfigDict(frozen=True)

    head: str | None


async def schema_heads(engine: AsyncEngine, built_for: str) -> SchemaHeads:
    """The database's version beside ``built_for``, read as the store's login."""
    async with engine.connect() as conn:
        try:
            found = await first_row(conn, _Head, "SELECT data.schema_head() AS head", {})
        except DBAPIError as error:
            if sqlstate(error) != _NO_FUNCTION:
                raise
            found = None
    return SchemaHeads(built_for, None if found is None else found.head)
