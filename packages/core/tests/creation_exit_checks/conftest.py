import os
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from daimon.testing.db import DatabasePreflight, build_test_engine, require_owned_sessionmaker
from sqlalchemy.ext.asyncio import AsyncEngine


@pytest_asyncio.fixture(loop_scope="session")
async def bounded_engine(
    db_preflight: DatabasePreflight, db_engine: AsyncEngine, db_schema: str, request
) -> AsyncIterator[AsyncEngine]:
    engine = build_test_engine(
        db_preflight.url,
        db_schema,
        pool_size=request.param,
        max_overflow=0,
        pool_timeout=0.075,
        pool_pre_ping=True,
    )
    require_owned_sessionmaker(engine)
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest.fixture(autouse=True)
def exit_evidence(request, monkeypatch, record_property):
    from .evidence import BASELINE, EVIDENCE

    ordinary = os.environ.get("DAIMON_EXIT_ORDINARY_BASELINE") == "1"
    observations = []
    recorded = EVIDENCE.set(observations)
    mode = BASELINE.set(ordinary)
    if ordinary:
        from contextlib import nullcontext

        from sqlalchemy.ext.asyncio import async_sessionmaker

        def rebind(source, engine):
            return async_sessionmaker(class_=source.class_, **{**source.kw, "bind": engine})

        async def recover(_factory, action):
            await action()

        replacements = {
            "protect": lambda factory: factory,
            "creation_sessions": nullcontext,
            "on_engine": rebind,
            "finish_door_recovery": recover,
        }
        modules = [request.module]
        if request.module.__name__.endswith(".test_creation_exit_contract"):
            from . import test_recovery

            modules.append(test_recovery)
        for module in modules:
            for name, substitute in replacements.items():
                if hasattr(module, name):
                    monkeypatch.setattr(module, name, substitute)
    try:
        yield
    finally:
        for verdict, detail in observations:
            record_property("boundary", f"{verdict}: {detail}")
        EVIDENCE.reset(recorded)
        BASELINE.reset(mode)
