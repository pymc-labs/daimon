"""Observe the database exits of one receiver creation."""

from __future__ import annotations

import asyncio
import sys
from collections.abc import Awaitable, Callable, Iterator
from contextlib import AbstractAsyncContextManager, contextmanager
from dataclasses import dataclass
from types import TracebackType
from typing import Any, Self, cast

import structlog
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.ext.asyncio import (
    AsyncConnection,
    AsyncEngine,
    AsyncSession,
    AsyncSessionTransaction,
    async_sessionmaker,
)
from sqlalchemy.orm import Session

type Sessions = async_sessionmaker[AsyncSession]
type Triple = tuple[type[BaseException] | None, BaseException | None, TracebackType | None]
type Action = Callable[[], Awaitable[object]]

log = structlog.get_logger(__name__)
_INTERRUPT = (asyncio.CancelledError, KeyboardInterrupt, SystemExit)
_MESSAGE = "receiver database release uncertain"


class ReleaseFailed(BaseException):
    """Cross ordinary helper catches until the creation boundary."""


@dataclass(slots=True)
class _State:
    active: _Session | None = None
    failed: bool = False
    primary: BaseException | None = None
    handling: BaseException | None = None
    interrupt: BaseException | None = None

    def note(self, error: BaseException | None) -> None:
        if self.interrupt is None and isinstance(error, _INTERRUPT):
            self.interrupt = error

    def stop(self, error: BaseException, body: BaseException | None) -> None:
        if self.failed:
            return
        self.failed = True
        for candidate in (self.handling, body, error):
            if candidate is not None and not isinstance(candidate, ReleaseFailed):
                self.primary = candidate
                break
        log.warning("session.door_db_release_failed", error_type=type(error).__name__)

    def check(self) -> None:
        if self.failed:
            raise ReleaseFailed(_MESSAGE) from None

    def ready(self) -> None:
        self.check()
        if self.active is not None:
            raise RuntimeError("creation session still active")


async def _finish(
    state: _State,
    action: Action,
    body: BaseException | None,
    *,
    database: bool,
) -> None:
    state.note(body)

    done: asyncio.Future[None] = asyncio.get_running_loop().create_future()

    async def observe() -> BaseException | None:
        try:
            await action()
        except BaseException as error:
            if database:
                state.stop(error, body)
            return error
        return None

    def notify(_: asyncio.Future[BaseException | None]) -> None:
        if not done.done():
            done.set_result(None)

    operation = observe()
    interrupted = False
    try:
        task = asyncio.create_task(operation)
    except BaseException as error:
        operation.close()
        state.stop(error, body)
        failure = error
    else:
        task.add_done_callback(notify)
        while not task.done():
            try:
                await asyncio.shield(done)
            except _INTERRUPT as error:
                state.note(error)
                interrupted = True

        try:
            failure = task.result()
        except BaseException as error:
            state.stop(error, body)
            failure = error

    if state.failed and state.interrupt is not None:
        raise state.interrupt
    if isinstance(body, _INTERRUPT):
        return
    if interrupted and state.interrupt is not None:
        raise state.interrupt
    if isinstance(failure, _INTERRUPT):
        state.note(failure)
        raise failure
    state.check()
    if failure is not None and (body is None or isinstance(failure, ReleaseFailed)):
        raise failure


async def _commit(state: _State, action: Action) -> None:
    state.check()
    try:
        await action()
    except BaseException as error:
        state.note(error)
        state.stop(error, error)
        raise


class _Sync(Session):
    guard: _State

    def get_bind(self, mapper: object = None, **kw: object) -> Engine | Connection:
        self.guard.check()
        active = self.guard.active
        if active is None or active.sync_session is not self:
            raise RuntimeError("creation session requires an entered context")
        if kw.get("bind") is not None:
            raise TypeError("unsupported creation bind override")
        return super().get_bind(cast(Any, mapper), **cast(dict[str, Any], kw))


class _Session(AsyncSession):
    def __init__(self, *, guard: _State, **kw: object) -> None:
        guard.check()
        super().__init__(sync_session_class=_Sync, **cast(dict[str, Any], kw))
        self.guard = guard
        cast(_Sync, self.sync_session).guard = guard
        self.pending: Triple | None = None

    async def __aenter__(self) -> Self:
        self.guard.ready()
        self.guard.active = self
        try:
            return await super().__aenter__()
        except BaseException as error:
            await self.__aexit__(type(error), error, error.__traceback__)
            raise

    def begin(self) -> AsyncSessionTransaction:
        self.guard.check()
        return _Transaction(self)

    async def commit(self) -> None:
        await _commit(self.guard, super().commit)

    async def rollback(self) -> None:
        self.guard.check()
        await _finish(self.guard, super().rollback, None, database=True)

    async def __aexit__(
        self,
        kind: type[BaseException] | None,
        value: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        original = super().__aexit__
        triple: Triple = self.pending or (kind, value, tb)
        try:
            await _finish(self.guard, lambda: original(*triple), value, database=True)
        finally:
            self.pending = None
            self.guard.active = None


class _Transaction(AsyncSessionTransaction):
    def __init__(self, db: _Session) -> None:
        super().__init__(db)
        self.db = db
        self.alone = False

    async def commit(self) -> None:
        await _commit(self.db.guard, super().commit)

    async def rollback(self) -> None:
        self.db.guard.check()
        await _finish(self.db.guard, super().rollback, None, database=True)

    async def start(self, is_ctxmanager: bool = False) -> AsyncSessionTransaction:
        state = self.db.guard
        state.check()
        if not is_ctxmanager:
            raise TypeError("creation transaction requires an async context")
        if state.active is not self.db:
            state.ready()
            state.active = self.db
            self.alone = True
        try:
            return await super().start(is_ctxmanager=True)
        except BaseException as error:
            triple: Triple = (type(error), error, error.__traceback__)
            try:
                if self.sync_transaction is not None:
                    await self._leave(triple)
                elif self.db.in_transaction():
                    state.note(error)
                    state.stop(error, error)
                    state.check()
            finally:
                if self.alone:
                    await self.db.__aexit__(*triple)
            raise

    async def _leave(self, triple: Triple) -> None:
        if self.db.guard.failed and triple[1] is None:
            stopped = ReleaseFailed(_MESSAGE)
            triple = (ReleaseFailed, stopped, None)
        original = super().__aexit__
        try:
            await _finish(
                self.db.guard,
                lambda: original(*triple),
                triple[1],
                database=True,
            )
        except BaseException:
            if not self.alone:
                self.db.pending = triple
            raise

    async def __aexit__(
        self,
        kind: type[BaseException] | None,
        value: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        try:
            await self._leave((kind, value, tb))
        finally:
            if self.alone:
                self.db.guard.active = None


class _Maker(AbstractAsyncContextManager[AsyncSession]):
    def __init__(self, db: _Session) -> None:
        self.db = db
        self.tx = db.begin()

    async def __aenter__(self) -> AsyncSession:
        await self.db.__aenter__()
        try:
            await self.tx.__aenter__()
        except BaseException as error:
            await self.db.__aexit__(type(error), error, error.__traceback__)
            raise
        return self.db

    async def __aexit__(
        self,
        kind: type[BaseException] | None,
        value: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        try:
            await self.tx.__aexit__(kind, value, tb)
        finally:
            await self.db.__aexit__(kind, value, tb)


class _Factory(async_sessionmaker[AsyncSession]):
    def __init__(self, source: Sessions, state: _State) -> None:
        if type(source) is not async_sessionmaker:
            raise TypeError("unsupported session factory implementation")
        if source.class_ is not AsyncSession:
            raise TypeError("unsupported session transaction implementation")
        options: dict[str, Any] = dict(source.kw)
        if options.get("binds") is not None or options.get("sync_session_class") is not None:
            raise TypeError("unsupported creation binding implementation")
        if not isinstance(options.get("bind"), (AsyncEngine, AsyncConnection)):
            raise TypeError("unsupported creation bind")
        options.pop("sync_session_class", None)
        if options.get("info") is not None:
            options["info"] = dict(options["info"])
        self.source = source
        self.state = state
        super().__init__(class_=_Session, **options)

    def __call__(self, **kw: object) -> _Session:
        self.state.check()
        if any(k in kw for k in ("bind", "binds", "sync_session_class", "guard")):
            raise TypeError("unsupported creation bind override")
        return cast(_Session, super().__call__(guard=self.state, **kw))

    # SQLAlchemy declares a concrete private context type here.
    def begin(  # pyright: ignore[reportIncompatibleMethodOverride]
        self,
    ) -> AbstractAsyncContextManager[AsyncSession]:
        return _Maker(self())


def protect(sessions: Sessions) -> Sessions:
    if isinstance(sessions, _Factory):
        sessions.state.ready()
        return sessions
    return _Factory(sessions, _State())


def is_protected(sessions: Sessions | None) -> bool:
    return isinstance(sessions, _Factory)


def release_failed(sessions: Sessions | None) -> bool:
    return isinstance(sessions, _Factory) and sessions.state.failed


def check_release(sessions: Sessions | None) -> None:
    if isinstance(sessions, _Factory):
        sessions.state.ready()


def check_forward(sessions: Sessions | None) -> None:
    check_release(sessions)
    if isinstance(sessions, _Factory) and sessions.state.interrupt is not None:
        raise sessions.state.interrupt


def ordinary_factory(sessions: Sessions) -> Sessions:
    check_release(sessions)
    return sessions.source if isinstance(sessions, _Factory) else sessions


def on_engine(sessions: Sessions, engine: AsyncEngine) -> Sessions:
    source = ordinary_factory(sessions)
    options: dict[str, Any] = {**source.kw, "bind": engine}
    rebound: Sessions = async_sessionmaker(class_=source.class_, **options)
    return _Factory(rebound, sessions.state) if isinstance(sessions, _Factory) else rebound


@contextmanager
def preserving(sessions: Sessions | None) -> Iterator[None]:
    if not isinstance(sessions, _Factory):
        yield
        return
    state = sessions.state
    state.ready()
    previous = state.handling
    error = sys.exception()
    state.note(error)
    if previous is None:
        state.handling = error
    try:
        yield
    finally:
        state.handling = previous


async def finish_door_recovery(sessions: Sessions, action: Action) -> None:
    if not isinstance(sessions, _Factory):
        raise TypeError("protected creation sessions required")
    with preserving(sessions):
        await _finish(sessions.state, action, sys.exception(), database=False)
    check_forward(sessions)


@contextmanager
def creation_sessions(sessions: Sessions) -> Iterator[Sessions]:
    guarded = protect(sessions)
    if guarded is sessions:
        yield guarded
        check_forward(guarded)
        return
    assert isinstance(guarded, _Factory)
    state = guarded.state
    try:
        try:
            yield guarded
        finally:
            if state.active is not None:
                state.stop(RuntimeError("missing creation exit"), sys.exception())
        check_forward(guarded)
    except BaseException as error:
        state.note(error)
        if state.interrupt is not None:
            error = state.interrupt
            raise error
        if not state.failed:
            raise
        if state.primary is not None:
            raise state.primary from ReleaseFailed(_MESSAGE)
        raise RuntimeError(_MESSAGE) from None
