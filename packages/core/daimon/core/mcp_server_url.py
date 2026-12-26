"""One comparison form for MCP server URLs, so every check agrees on "same server"."""

from __future__ import annotations

import posixpath
import uuid
from urllib.parse import SplitResult, parse_qsl, unquote, urlencode, urlsplit, urlunsplit

import httpx

_DEFAULT_PORTS = {"http": 80, "https": 443}

#: GitHub's hosted MCP server, the URL an agent's `github` server is attached at.
GITHUB_COPILOT_MCP_URL = "https://api.githubcopilot.com/mcp"
#: The deployment's GitHub MCP router route, at the app root beside `/mcp`.
GITHUB_ROUTER_PATH = "/github/mcp"


def canonical_mcp_url(url: str) -> str:
    """Lowercase scheme and host, drop a default port, the fragment and a trailing slash.

    The path and query keep their case: servers may treat them as significant.
    A value that does not parse as a URL only loses its trailing slash.
    """
    try:
        parts = urlsplit(url.strip())
        port = parts.port
    except ValueError:
        return url.strip().rstrip("/")
    scheme = parts.scheme.lower()
    host = (parts.hostname or "").lower()
    if ":" in host:
        host = f"[{host}]"
    if port is not None and port != _DEFAULT_PORTS.get(scheme):
        host = f"{host}:{port}"
    if parts.username or parts.password:
        userinfo = parts.username or ""
        if parts.password:
            userinfo = f"{userinfo}:{parts.password}"
        host = f"{userinfo}@{host}"
    return urlunsplit((scheme, host, parts.path.rstrip("/"), parts.query, ""))


def same_mcp_url(left: str, right: str) -> bool:
    return canonical_mcp_url(left) == canonical_mcp_url(right)


def valid_door_url(url: str) -> bool:
    """A signed receiver endpoint with no userinfo, query or fragment to retain."""
    try:
        parts = urlsplit(url)
        port = parts.port
        remote = httpx.URL(url)
    except (ValueError, httpx.InvalidURL):
        return False
    return (
        parts.scheme == "https"
        and bool(parts.hostname and parts.path and remote.raw_host.rstrip(b"."))
        and (port is None or 1 <= port <= 65535)
        and parts.username is None
        and parts.password is None
        and not any(char in url for char in ("\\", "?", "#"))
        and not any(char.isspace() or ord(char) < 32 or 127 <= ord(char) <= 159 for char in url)
    )


def ascii_mcp_url(url: str) -> str:
    """`canonical_mcp_url` with an internationalised host in its punycode form.

    Two spellings of one host compare equal. A host that will not encode is
    kept as it is, so it matches nothing but itself.
    """
    canonical = canonical_mcp_url(url)
    try:
        parts = urlsplit(canonical)
        host = parts.hostname or ""
        port = parts.port
    except ValueError:
        return canonical
    if not host or host.isascii() or parts.username or parts.password:
        return canonical
    try:
        encoded = host.encode("idna").decode("ascii").lower()
    except UnicodeError:
        return canonical
    netloc = encoded if port is None else f"{encoded}:{port}"
    return urlunsplit(parts._replace(netloc=netloc))


def same_ascii_mcp_url(left: str, right: str) -> bool:
    return ascii_mcp_url(left) == ascii_mcp_url(right)


def github_router_url(public_url: str) -> str:
    """The GitHub MCP router URL for the MCP endpoint URL `public_url` (`…/mcp`).

    A routed session's `github` server and its router credential both use this
    exact string: the managed runtime matches a credential to a server by URL.
    """
    root = public_url.rstrip("/").removesuffix("/mcp").rstrip("/")
    return root + GITHUB_ROUTER_PATH


def session_mcp_url(public_url: str, session_id: str) -> str:
    """A distinct credential slot for one server-minted provider session grant."""
    parts = urlsplit(public_url)
    query = [*parse_qsl(parts.query, keep_blank_values=True), ("daimon_session", session_id)]
    return urlunsplit(parts._replace(query=urlencode(query)))


def is_session_mcp_url(candidate: str, public_url: str) -> bool:
    """Only the real endpoint with one well-formed session selector is trusted.

    The selector conveys no authority; the mounted isolated vault supplies the
    signed credential. Other sessions never mount that vault.
    """
    try:
        parts = urlsplit(candidate)
    except ValueError:
        return False
    query = parse_qsl(parts.query, keep_blank_values=True)
    selectors = [value for key, value in query if key == "daimon_session"]
    if len(selectors) != 1:
        return False
    try:
        uuid.UUID(selectors[0])
    except ValueError:
        return False
    base = urlunsplit(
        parts._replace(query=urlencode([(k, v) for k, v in query if k != "daimon_session"]))
    )
    return same_mcp_url(base, public_url)


def same_mcp_endpoint(candidate: str, public_url: str) -> bool:
    """Conservative exclusion comparison, never a credential-trust predicate.

    Query selectors do not change the HTTP endpoint. Normalize path aliases as
    a proxy/router may, so renamed management servers cannot evade exclusion.
    """

    try:
        left, right = urlsplit(candidate.strip()), urlsplit(public_url.strip())
        # Preserve the ordinary exclusion check's treatment of a zero port as absent.
        return _endpoint(left, left.hostname or "", left.port or None) == _endpoint(
            right, right.hostname or "", right.port or None
        )
    except ValueError:
        return False


def _endpoint(
    parts: SplitResult, hostname: str, port: int | None
) -> tuple[str, str, int | None, str]:
    path = parts.path
    for _ in range(3):
        path = unquote(path)
    path = "/".join(part.split(";", 1)[0] for part in path.replace("\\", "/").split("/"))
    path = posixpath.normpath("/" + path.lstrip("/")).casefold()
    scheme = parts.scheme.lower()
    return (
        scheme,
        hostname.lower().rstrip("."),
        _DEFAULT_PORTS.get(scheme) if port is None else port,
        path,
    )


def is_under_mcp_endpoint(candidate: str, base: str) -> bool:
    """Whether ``candidate`` is a path below ``base``, by the comparison `same_mcp_endpoint`
    makes. An exclusion check too, never a reason to trust a credential."""
    try:
        left, right = urlsplit(candidate.strip()), urlsplit(base.strip())
        *place, path = _endpoint(left, left.hostname or "", left.port or None)
        *base_place, base_path = _endpoint(right, right.hostname or "", right.port or None)
    except ValueError:
        return False
    return place == base_place and path.startswith(base_path.rstrip("/") + "/")


def same_receiver_endpoint(left: str, right: str) -> bool | None:
    """Compare receiver destinations using the HTTP client's hostname. None means unproved."""
    endpoints: list[tuple[str, str, int | None, str]] = []
    try:
        for value in (left.strip(), right.strip()):
            url = httpx.URL(value)
            parts = urlsplit(value)
            if not url.raw_host.rstrip(b".") or url.scheme not in _DEFAULT_PORTS:
                return None
            endpoints.append(_endpoint(parts, url.raw_host.decode("ascii"), parts.port))
    except (httpx.InvalidURL, ValueError):
        return None
    return endpoints[0] == endpoints[1]
