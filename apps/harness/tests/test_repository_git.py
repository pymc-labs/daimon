"""Real git through the repository forwarder: a local TLS server runs `git http-backend`, the
smart HTTP protocol a repository host speaks, and decides by the token whether a push may land.
The tool's git reaches it only as setup configured it; the test's CA is trusted only by the
forwarder, through `SSL_CERT_FILE`, and the token is nowhere the tool can look."""

from __future__ import annotations

import asyncio
import base64
import datetime
import os
import ssl
import subprocess
from pathlib import Path

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
from daimon_harness.repository_forward import RepositoryForwarder
from daimon_harness.workspace_exec import Payload, prepare

WRITE_TOKEN = "ghs_write7f3a9c2e1b"
READ_TOKEN = "ghs_read7f3a9c2e1b"
TOKENS = (WRITE_TOKEN, READ_TOKEN)
BACKEND = (
    Path(subprocess.run(["git", "--exec-path"], capture_output=True, text=True).stdout.strip())
    / "git-http-backend"
)

pytestmark = pytest.mark.skipif(
    not BACKEND.is_file(), reason="git http-backend is not installed with this git"
)


def basic(token: str) -> bytes:
    return b"Basic " + base64.b64encode(f"x-access-token:{token}".encode())


def certificates(folder: Path) -> tuple[Path, Path, Path]:
    """A throwaway CA and a `localhost` certificate it signed: (ca, certificate, key)."""
    now = datetime.datetime.now(datetime.UTC)
    ca_key, key = ec.generate_private_key(ec.SECP256R1()), ec.generate_private_key(ec.SECP256R1())

    def issue(subject: str, public: ec.EllipticCurvePublicKey, ca: bool) -> x509.Certificate:
        builder = (
            x509.CertificateBuilder()
            .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, subject)]))
            .issuer_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "test ca")]))
            .public_key(public)
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - datetime.timedelta(minutes=1))
            .not_valid_after(now + datetime.timedelta(hours=1))
            .add_extension(x509.BasicConstraints(ca=ca, path_length=None), critical=True)
            # Python's TLS checks strictly: key identifiers, and a CA's key usage below.
            .add_extension(x509.SubjectKeyIdentifier.from_public_key(public), critical=False)
            .add_extension(
                x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_key.public_key()),
                critical=False,
            )
        )
        if ca:
            signs = x509.KeyUsage(
                digital_signature=False,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=True,
                encipher_only=False,
                decipher_only=False,
            )
            builder = builder.add_extension(signs, critical=True)
        else:
            names = x509.SubjectAlternativeName([x509.DNSName("localhost")])
            builder = builder.add_extension(names, critical=False)
        return builder.sign(ca_key, hashes.SHA256())

    paths = folder / "ca.pem", folder / "server.pem", folder / "server.key"
    paths[0].write_bytes(issue("test ca", ca_key.public_key(), True).public_bytes(PEM))
    paths[1].write_bytes(issue("localhost", key.public_key(), False).public_bytes(PEM))
    paths[2].write_bytes(
        key.private_bytes(PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    )
    return paths


PEM = serialization.Encoding.PEM


async def read_body(reader: asyncio.StreamReader, headers: dict[str, str]) -> bytes:
    if headers.get("transfer-encoding", "").lower() == "chunked":
        body = b""
        while size := int((await reader.readline()).split(b";")[0], 16):
            body += await reader.readexactly(size)
            await reader.readline()
        await reader.readline()
        return body
    return await reader.readexactly(int(headers.get("content-length", "0")))


class Host:
    """A repository host: `git http-backend` behind TLS. The write token may push, the read
    token may only fetch, no token gets 401. Each request records whether it carried a token
    and every readable process argument or environment that held one while git waited."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.requests: list[tuple[str, bytes | None]] = []
        self.exposed: list[str] = []

    def look_for_tokens(self) -> None:
        for proc in Path("/proc").glob("[0-9]*"):
            for name in ("cmdline", "environ"):
                try:
                    data = (proc / name).read_bytes()
                except OSError:
                    continue
                if any(token.encode() in data for token in TOKENS):
                    self.exposed.append(f"{proc.name}/{name}")

    async def serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        head = (await reader.readuntil(b"\r\n\r\n")).decode()
        start, *lines = head.removesuffix("\r\n\r\n").split("\r\n")
        method, target, _ = start.split(" ")
        path, _, query = target.partition("?")
        fields = (line.partition(":") for line in lines)
        headers = {name.strip().lower(): value.strip() for name, _, value in fields}
        body = await read_body(reader, headers)
        token = headers.get("authorization", "").encode() or None
        self.requests.append((path, token))
        self.look_for_tokens()
        pushing = "git-receive-pack" in path + query
        status, kept, payload = "401 Unauthorized", b"", b""
        if pushing and token == basic(READ_TOKEN):
            status = "403 Forbidden"
        elif token in (basic(WRITE_TOKEN), basic(READ_TOKEN)):
            status, kept, payload = await self.backend(method, path, query, headers, body)
        length = f"Content-Length: {len(payload)}\r\nConnection: close\r\n".encode()
        writer.write(f"HTTP/1.1 {status}\r\n".encode() + length + kept + b"\r\n" + payload)
        await writer.drain()
        writer.close()

    async def backend(
        self, method: str, path: str, query: str, headers: dict[str, str], body: bytes
    ) -> tuple[str, bytes, bytes]:
        """Run the CGI: the status, its other header lines as they are, and the body."""
        env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "GIT_PROJECT_ROOT": str(self.root),
            "GIT_HTTP_EXPORT_ALL": "1",
            "REQUEST_METHOD": method,
            "PATH_INFO": path,
            "QUERY_STRING": query,
            "CONTENT_TYPE": headers.get("content-type", ""),
            "CONTENT_LENGTH": str(len(body)),
            "HTTP_CONTENT_ENCODING": headers.get("content-encoding", ""),
            "GIT_PROTOCOL": headers.get("git-protocol", ""),
            "REMOTE_USER": "x-access-token",  # a known user may push
            "REMOTE_ADDR": "127.0.0.1",
        }
        process = await asyncio.create_subprocess_exec(
            str(BACKEND),
            env=env,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        output, _ = await process.communicate(body)
        cgi_head, _, payload = output.partition(b"\r\n\r\n")
        status, kept = "200 OK", b""
        for field in cgi_head.split(b"\r\n"):
            if field.lower().startswith(b"status:"):
                status = field[7:].strip().decode()
            elif not field.lower().startswith(b"content-length:"):
                kept += field + b"\r\n"
        return status, kept, payload


def git(work: Path, *args: str) -> subprocess.CompletedProcess[str]:
    """git as a tool runs it: its home, no proxy, no token, no prompt."""
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(work),
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_AUTHOR_NAME": "tool",
        "GIT_AUTHOR_EMAIL": "tool@example.com",
        "GIT_COMMITTER_NAME": "tool",
        "GIT_COMMITTER_EMAIL": "tool@example.com",
    }
    return subprocess.run(["git", *args], cwd=work, env=env, capture_output=True, text=True)


def head_of(repository: Path, ref: str = "main") -> str:
    return subprocess.run(
        ["git", "-C", str(repository), "rev-parse", ref], capture_output=True, text=True
    ).stdout.strip()


async def test_real_git_clones_fetches_and_pushes_only_as_the_grant_allows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ca, certificate, key = certificates(tmp_path)
    monkeypatch.setenv("SSL_CERT_FILE", str(ca))  # the forwarder's TLS trusts the test's CA
    monkeypatch.delenv("HARNESS_TOOL_ENV", raising=False)
    root, source = tmp_path / "host" / "owner", tmp_path / "source"
    root.mkdir(parents=True)
    subprocess.run(["git", "init", "-q", "-b", "main", str(source)], check=True)
    (source / "README").write_text("first")
    identity = ["-c", "user.name=test", "-c", "user.email=test@example.com"]
    subprocess.run(["git", "-C", str(source), "add", "README"], check=True)
    subprocess.run(["git", "-C", str(source), *identity, "commit", "-qm", "first"], check=True)
    for name in ("name.git", "name-other.git"):
        subprocess.run(["git", "clone", "-q", "--bare", str(source), str(root / name)], check=True)
    origin = root / "name.git"

    host = Host(tmp_path / "host")
    context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    context.load_cert_chain(certificate, key)
    server = await asyncio.start_server(host.serve, "127.0.0.1", 0, ssl=context)
    url = f"https://localhost:{server.sockets[0].getsockname()[1]}/owner/name"
    work = tmp_path / "work"
    work.mkdir()
    forwarder = RepositoryForwarder()

    async def grant(turn_id: str, token: str, *checkouts: str) -> None:
        """Turn setup as the service runs it: a grant, then the tool home's git config."""
        forwarder.revoke("turn-1")  # the first turn has ended
        payload: Payload = {
            "files": [],
            "forward": await forwarder.grant(turn_id, {url + ".git": token}),
            "repositories": [{"url": url, "path": path, "ref": None} for path in checkouts],
        }
        assert (await asyncio.to_thread(prepare, work, payload))["failed"] == []

    async def run(*args: str) -> subprocess.CompletedProcess[str]:
        return await asyncio.to_thread(git, work, *args)

    checkout = work / "owner/name"
    try:
        async with server:
            monkeypatch.setenv("HOME", str(work))  # setup's own `git config --global`
            monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
            await grant("turn-1", WRITE_TOKEN, "owner/name")
            assert (checkout / "README").read_text() == "first", "cloned at setup"

            (source / "README").write_text("second")
            subprocess.run(["git", "-C", str(source), *identity, "commit", "-qam", "2"], check=True)
            subprocess.run(
                ["git", "-C", str(source), "push", "-q", str(origin), "main"], check=True
            )
            assert (await run("-C", "owner/name", "fetch", "-q")).returncode == 0
            assert head_of(checkout, "origin/main") == head_of(origin), "fetched"

            await run("-C", "owner/name", "merge", "-q", "--ff-only", "origin/main")
            (checkout / "README").write_text("from the tool")
            await run("-C", "owner/name", "commit", "-qam", "tool")
            pushed = await run("-C", "owner/name", "push", "-q", "origin", "HEAD:main")
            assert pushed.returncode == 0, pushed.stderr
            assert head_of(origin) == head_of(checkout, "HEAD"), "the push landed"

            await grant("turn-2", READ_TOKEN)
            (checkout / "README").write_text("read only")
            await run("-C", "owner/name", "commit", "-qam", "refused")
            before = head_of(origin)
            refused = await run("-C", "owner/name", "push", "-q", "origin", "HEAD:main")
            assert refused.returncode != 0 and head_of(origin) == before, "nothing landed"
            assert (await run("-C", "owner/name", "fetch", "-q")).returncode == 0, "may fetch"

            other = await run("ls-remote", url + "-other")
            assert other.returncode != 0, "another repository gets no token"
    finally:
        forwarder.close()

    sent: dict[str, set[bytes | None]] = {}
    for path, token in host.requests:
        sent.setdefault(path.split("/")[2], set()).add(token)
    granted = {basic(WRITE_TOKEN), basic(READ_TOKEN)}
    assert sent == {"name": granted, "name-other": {None}}, "the token only inside the grant"
    assert not host.exposed, f"a token was in a process argument or environment: {host.exposed}"
    readable = [p for p in work.rglob("*") if p.is_file() and not p.is_symlink()]
    assert not [p for p in readable if any(t.encode() in p.read_bytes() for t in TOKENS)]
