"""GitHub for one ask: one repository, no right to write code.

Only this holds a token. The worker gets files and text."""

from __future__ import annotations

import asyncio
import io
import re
import tarfile
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final, cast
from urllib.parse import quote

import httpx
from daimon.core.github_app_auth import build_app_jwt, mint_installation_token
from daimon.core.github_rate_limit import (
    GitHubRateLimitError,
    is_rate_limit_response,
    rate_limit_retry_after,
)
from daimon.core.github_user_access import access_level
from pydantic import BaseModel

if TYPE_CHECKING:
    from daimon.core.config import GithubAppSettings

TOKEN_PERMISSIONS: Final[Mapping[str, str]] = {
    "metadata": "read",
    "contents": "read",
    "issues": "write",
    "pull_requests": "write",
}
"""What an ask's token may do. `contents` stays read: Daimon never pushes from here."""
MAX_REPO_BYTES: Final = 60_000_000
MAX_REPO_FILES: Final = 20_000
MAX_ARCHIVE_BYTES: Final = 60_000_000
_API: Final = "https://api.github.com"
_TOKEN_FOR_S: Final = 3000


def passing(error: BaseException) -> bool:
    """Whether GitHub may well answer the same call later."""
    if isinstance(error, httpx.HTTPStatusError):
        return error.response.status_code >= 500
    return isinstance(error, httpx.TransportError | GitHubRateLimitError)


async def _raise(response: httpx.Response) -> None:
    if await is_rate_limit_response(response):
        raise GitHubRateLimitError(rate_limit_retry_after(response))
    response.raise_for_status()


class RepoTooLarge(Exception):
    """The repository is too large to hand to a worker."""


class LineRefused(Exception):
    """GitHub refused a review's line comments."""


class _Account(BaseModel):
    id: int = 0
    login: str = "ghost"


class _Authored(BaseModel):
    """A comment, review or pull request; a deleted account leaves no user."""

    user: _Account | None = None


def _author(item: object) -> _Account:
    return _Authored.model_validate(item).user or _Account(id=0, login="ghost")


@dataclass(frozen=True)
class RepoFile:
    path: str
    data: bytes
    executable: bool = False


@dataclass(frozen=True)
class ChangedFile:
    path: str
    available_in_diff: bool


@dataclass(frozen=True)
class PullRequest:
    number: int
    title: str
    body: str
    head_sha: str
    base_branch: str
    author_id: int
    author_login: str
    default_branch: str
    authors_own_code: bool
    """The commits are on a branch here or in the author's own fork, not in someone else's."""


class RepoClient:
    """GitHub's REST API for one repository, as the App."""

    def __init__(
        self,
        http: httpx.AsyncClient,
        app: GithubAppSettings,
        *,
        installation_id: int,
        repo_full_name: str,
        waits_s: Sequence[float] = (1, 4, 15, 40, 120, 300),
    ) -> None:
        self._waits = waits_s
        self._http, self._app, self._installation = http, app, installation_id
        self.repo = repo_full_name
        self._token, self._until = "", 0.0

    @property
    def bot_login(self) -> str:
        return f"{self._app.app_slug}[bot]"

    async def _headers(self, accept: str) -> dict[str, str]:
        if time.monotonic() >= self._until:
            if self._app.app_id is None or self._app.private_key is None:
                raise ValueError("GitHub reviews need the App's id and private key")
            self._token = await mint_installation_token(
                self._http,
                jwt=build_app_jwt(
                    self._app.private_key.get_secret_value(),
                    self._app.app_id,
                    now=int(time.time()),
                ),
                installation_id=self._installation,
                repository=self.repo.partition("/")[2],
                permissions=TOKEN_PERMISSIONS,
            )
            self._until = time.monotonic() + _TOKEN_FOR_S
        return {
            "Authorization": f"Bearer {self._token}",
            "Accept": accept,
            "X-GitHub-Api-Version": "2022-11-28",
        }

    async def _call(
        self,
        method: str,
        path: str,
        *,
        json: Mapping[str, object] | None = None,
        params: Mapping[str, str | int] | None = None,
        accept: str = "application/vnd.github+json",
        retry: bool = True,
        before_send: Callable[[], Awaitable[None]] | None = None,
    ) -> httpx.Response:
        async def once() -> httpx.Response:
            async def send() -> httpx.Response:
                if before_send is not None:
                    await before_send()
                headers = await self._headers(accept)
                return await self._http.request(
                    method,
                    f"{_API}/repos/{self.repo}/{path}",
                    headers=headers,
                    json=json,
                    params=params,
                    follow_redirects=method == "GET",
                    timeout=60,
                )

            response = await send()
            if response.status_code == 401:  # the token was taken back early
                self._until = 0.0
                response = await send()
            await _raise(response)
            return response

        # A repeated POST could post twice; `_post_once` repeats those.
        return await (self._again(once) if retry and method in ("GET", "PATCH") else once())

    async def _again[T](self, call: Callable[[], Awaitable[T]]) -> T:
        """Repeat a call that is safe to repeat while GitHub is briefly away, or once it
        takes calls again."""
        for wait_s in self._waits:
            try:
                return await call()
            except GitHubRateLimitError as error:
                left = (error.retry_after - datetime.now(UTC)).total_seconds()
                await asyncio.sleep(min(max(left, wait_s), 3600))
            except httpx.HTTPError as error:
                if not passing(error):
                    raise
                await asyncio.sleep(wait_s)
        return await call()

    async def _pages(
        self,
        path: str,
        *,
        retry: bool = True,
        before_send: Callable[[], Awaitable[None]] | None = None,
    ) -> list[dict[str, Any]]:
        found: list[dict[str, Any]] = []
        page = 1
        while True:
            response = await self._call(
                "GET",
                path,
                params={"per_page": 100, "page": page},
                retry=retry,
                before_send=before_send,
            )
            raw: object = response.json()
            if not isinstance(raw, list) or not all(
                isinstance(item, dict) for item in cast(list[object], raw)
            ):
                raise ValueError("GitHub returned an incomplete list")
            got = cast(list[dict[str, Any]], raw)
            found += got
            if len(got) < 100:
                break
            page += 1
        return found

    async def can_push(self, *, user_id: int, login: str) -> bool:
        """GitHub's answer now for this account number. A comment's `author_association` is
        no proof, and a login can change hands."""
        try:
            response = await self._call("GET", f"collaborators/{quote(login, safe='')}/permission")
        except httpx.HTTPStatusError as error:
            if error.response.status_code == 404:
                return False
            raise
        body = cast(dict[str, Any], response.json())
        return _author(body).id == user_id and access_level(body) == "write"

    async def pull_request(self, number: int) -> PullRequest:
        pr = (await self._call("GET", f"pulls/{number}")).json()
        author = _author(pr)
        head_repo, base_repo = pr["head"].get("repo"), pr["base"]["repo"]
        return PullRequest(
            number=number,
            title=pr["title"] or "",
            body=pr["body"] or "",
            head_sha=pr["head"]["sha"],
            base_branch=pr["base"]["ref"],
            author_id=author.id,
            author_login=author.login,
            default_branch=base_repo["default_branch"],
            authors_own_code=head_repo is not None  # None: the fork was deleted
            and (head_repo["id"] == base_repo["id"] or head_repo["owner"]["id"] == author.id != 0),
        )

    async def diff(self, number: int) -> str:
        try:
            return (
                await self._call("GET", f"pulls/{number}", accept="application/vnd.github.diff")
            ).text
        except httpx.HTTPStatusError as error:
            if error.response.status_code == 406:  # GitHub's answer over 20,000 lines
                raise RepoTooLarge from error
            raise

    async def changed_files(self, number: int) -> list[ChangedFile]:
        """GitHub's complete file list, including changes with no commentable lines."""
        files: list[ChangedFile] = []
        for item in await self._pages(f"pulls/{number}/files"):
            path, status, patch = item.get("filename"), item.get("status"), item.get("patch")
            if not isinstance(path, str) or not path:
                raise ValueError("GitHub returned a changed file without its name")
            files.append(
                ChangedFile(
                    path,
                    status not in ("removed", "renamed") and isinstance(patch, str) and bool(patch),
                )
            )
        return files

    async def discussion(self, pr: PullRequest) -> str:
        """The pull request's text and its people's comments, without Daimon's own posts."""
        parts = [f"# {pr.title}", f"By {pr.author_login}, into {pr.base_branch}.", pr.body]
        for path in (f"issues/{pr.number}/comments", f"pulls/{pr.number}/comments"):
            for comment in await self._pages(path):
                login = _author(comment).login
                if login != self.bot_login:
                    parts.append(f"## Comment by {login}\n\n{comment.get('body') or ''}")
        return "\n\n".join(parts)[:200_000]

    async def file(self, path: str, ref: str) -> str:
        """A text file at a branch or commit; empty when there is none."""
        try:
            return (
                await self._call(
                    "GET",
                    f"contents/{quote(path)}",
                    params={"ref": ref},
                    accept="application/vnd.github.raw+json",
                )
            ).text
        except httpx.HTTPStatusError as error:
            if error.response.status_code == 404:
                return ""
            raise

    async def files_at(self, sha: str) -> list[RepoFile]:
        """Every regular file at a commit."""

        async def once() -> bytes:
            raw = bytearray()
            async with self._http.stream(
                "GET",
                f"{_API}/repos/{self.repo}/tarball/{quote(sha, safe='')}",
                headers=await self._headers("application/vnd.github+json"),
                follow_redirects=True,
                timeout=120,
            ) as response:
                await _raise(response)
                async for chunk in response.aiter_bytes():
                    raw += chunk
                    if len(raw) > MAX_ARCHIVE_BYTES:
                        raise RepoTooLarge
            return bytes(raw)

        return await asyncio.to_thread(unpack, await self._again(once))

    async def react(self, comment_path: str) -> None:
        await self._call("POST", f"{comment_path}/reactions", json={"content": "eyes"})

    async def comment(
        self,
        number: int,
        body: str,
        *,
        before_send: Callable[[], Awaitable[None]] | None = None,
    ) -> int:
        made = await self._call(
            "POST", f"issues/{number}/comments", json={"body": body}, before_send=before_send
        )
        return int(made.json()["id"])

    async def edit_comment(
        self,
        comment_id: int,
        body: str,
        *,
        retry: bool = True,
        before_send: Callable[[], Awaitable[None]] | None = None,
    ) -> str:
        edited = await self._call(
            "PATCH",
            f"issues/comments/{comment_id}",
            json={"body": body},
            retry=retry,
            before_send=before_send,
        )
        return str(edited.json()["html_url"])

    async def delete_comment(self, comment_id: int) -> None:
        await self._call("DELETE", f"issues/comments/{comment_id}")

    async def _ours(
        self,
        path: str,
        mark: str,
        before_send: Callable[[], Awaitable[None]] | None = None,
    ) -> str | None:
        for item in await self._pages(path, retry=False, before_send=before_send):
            if _author(item).login == self.bot_login and mark in (item.get("body") or ""):
                return str(item["html_url"])
        return None

    async def _post_once(
        self,
        listed: str,
        path: str,
        body: Mapping[str, object],
        mark: str,
        before_send: Callable[[], Awaitable[None]] | None = None,
    ) -> str:
        """Post, unless a post with this mark is already there: an answer may have been lost."""

        if url := await self._ours(listed, mark, before_send):
            return url
        return str(
            (await self._call("POST", path, json=body, before_send=before_send)).json()["html_url"]
        )

    async def post_review(
        self,
        number: int,
        payload: Mapping[str, object],
        *,
        mark: str,
        before_send: Callable[[], Awaitable[None]] | None = None,
    ) -> str:
        """Post a review once."""
        path = f"pulls/{number}/reviews"
        try:
            return await self._post_once(path, path, payload, mark, before_send)
        except httpx.HTTPStatusError as error:
            if error.response.status_code == 422 and payload.get("comments"):
                raise LineRefused from error
            raise

    async def answer(
        self,
        number: int,
        body: str,
        *,
        mark: str,
        before_send: Callable[[], Awaitable[None]] | None = None,
    ) -> str:
        path = f"issues/{number}/comments"
        return await self._post_once(path, path, {"body": body}, mark, before_send)

    async def reply(
        self,
        number: int,
        comment_id: int,
        body: str,
        *,
        mark: str,
        before_send: Callable[[], Awaitable[None]] | None = None,
    ) -> str:
        """Answer in a line thread, once."""
        path = f"pulls/{number}/comments"
        return await self._post_once(
            path, f"{path}/{comment_id}/replies", {"body": body}, mark, before_send
        )


def unpack(archive: bytes) -> list[RepoFile]:
    """The regular files of GitHub's archive, without its top folder. Links are left out."""
    files: list[RepoFile] = []
    total = 0
    with tarfile.open(fileobj=io.BytesIO(archive), mode="r:gz") as tar:
        for member in tar:
            path = member.name.partition("/")[2]
            if not member.isfile() or not path or not _safe(path):
                continue
            total += member.size
            if total > MAX_REPO_BYTES or len(files) >= MAX_REPO_FILES:
                raise RepoTooLarge
            source = tar.extractfile(member)
            assert source is not None, "a regular file has content"
            files.append(RepoFile(path, source.read(), bool(member.mode & 0o100)))
    return files


def _safe(path: str) -> bool:
    return not path.startswith("/") and not re.search(r"(?:^|/)\.\.(?:/|$)", path)


def pack(files: list[RepoFile]) -> bytes:
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w:gz") as tar:
        for file in files:
            info = tarfile.TarInfo(file.path)
            info.size = len(file.data)
            info.mode = 0o755 if file.executable else 0o644
            info.mtime = int(time.time())
            tar.addfile(info, io.BytesIO(file.data))
    return out.getvalue()
