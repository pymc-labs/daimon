"""Every built image uses immutable base images and the same uv release."""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest

from scripts.dockerfile_lines import logical_lines

ROOT = Path(__file__).parents[1]
IMAGE_DIGEST = re.compile(r"@sha256:[0-9a-f]{64}$")
UV_IMAGE = re.compile(r"ghcr\.io/astral-sh/uv:([^@]+)@(sha256:[0-9a-f]{64})$")
UV_NAME = re.compile(r"^ghcr\.io/astral-sh/uv(?=[:@]|$)")


def _dockerfiles(root: Path = ROOT) -> tuple[Path, ...]:
    listed = subprocess.run(
        ["git", "-C", str(root), "ls-files", "-co", "--exclude-standard"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.splitlines()
    return tuple(
        root / name
        for name in sorted(set(listed))
        if (root / name).is_file()
        and (
            Path(name).name == "Dockerfile"
            or Path(name).name.endswith((".Dockerfile", ".dockerfile"))
        )
    )


def _is_stage(source: str, stages: set[str]) -> bool:
    pattern = re.escape(source).replace(re.escape("${TARGETARCH}"), "[^/:@]+")
    return any(re.fullmatch(pattern, stage) for stage in stages)


def _image_sources(path: Path) -> list[tuple[int, str]]:
    stages: set[str] = set()
    images: list[tuple[int, str]] = []
    for number, line in logical_lines(path):
        parts = line.split()
        if not parts:
            continue
        instruction = parts[0].upper()
        sources: list[str] = []
        if instruction == "FROM":
            args = parts[1:]
            while args and args[0].startswith("--"):
                args = args[1:]
            if not args:
                continue
            sources.append(args[0])
            if len(args) >= 3 and args[1].upper() == "AS":
                stages.add(args[2])
        elif instruction == "COPY":
            sources.extend(
                part.partition("=")[2] for part in parts[1:] if part.startswith("--from=")
            )
        elif instruction == "RUN":
            for mount in re.findall(r"--mount=([^\s]+)", line, flags=re.IGNORECASE):
                sources.extend(
                    field.partition("=")[2]
                    for field in mount.split(",")
                    if field.startswith("from=")
                )
        images.extend(
            (number, source)
            for source in sources
            if source != "scratch" and not _is_stage(source, stages)
        )
    return images


def _problems(paths: tuple[Path, ...]) -> list[str]:
    problems: list[str] = []
    uv_images: list[tuple[Path, int, str, str]] = []
    for path in paths:
        for number, source in _image_sources(path):
            where = f"{path}:{number}:"
            if not IMAGE_DIGEST.search(source):
                problems.append(f"{where} image source has no digest: {source}")
            if UV_NAME.match(source):
                match = UV_IMAGE.fullmatch(source)
                if match is None:
                    problems.append(f"{where} uv must have tag and digest: {source}")
                else:
                    uv_images.append((path, number, match[1], match[2]))
    if not uv_images:
        problems.append(f"{paths[0]}:1: no tagged uv image found")
    else:
        version, digest = uv_images[0][2:]
        for path, number, other_version, other_digest in uv_images[1:]:
            if other_version != version:
                problems.append(
                    f"{path}:{number}: uv versions differ: {version} and {other_version}"
                )
            if other_digest != digest:
                problems.append(f"{path}:{number}: uv digests differ: {digest} and {other_digest}")
    return problems


def test_all_dockerfile_image_sources_are_pinned_to_one_uv() -> None:
    dockerfiles = _dockerfiles()
    assert dockerfiles and ROOT / "Dockerfile" in dockerfiles
    assert not (problems := _problems(dockerfiles)), problems


def test_dockerfile_discovery_includes_untracked_nonignored_files(tmp_path: Path) -> None:
    subprocess.run(["git", "-C", str(tmp_path), "init", "-q"], check=True)
    (tmp_path / "Dockerfile").touch()
    subprocess.run(["git", "-C", str(tmp_path), "add", "Dockerfile"], check=True)
    (tmp_path / "new.Dockerfile").touch()
    (tmp_path / "new.dockerfile").touch()
    (tmp_path / "ignored.dockerfile").touch()
    (tmp_path / ".gitignore").write_text("ignored.dockerfile\n")
    assert _dockerfiles(tmp_path) == (
        tmp_path / "Dockerfile",
        tmp_path / "new.Dockerfile",
        tmp_path / "new.dockerfile",
    )


@pytest.mark.parametrize(
    ("image_line", "expected"),
    [
        (
            "FROM ghcr.io/astral-sh/uv:0.14.0@sha256:"
            + "a" * 64
            + " AS uvbin\nCOPY --from=uvbin /uv /uv",
            "uv versions differ",
        ),
        (
            "COPY --from=ghcr.io/astral-sh/uv@sha256:" + "a" * 64 + " /uv /uv",
            "uv must have tag and digest",
        ),
        ("COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /uv", "uv must have tag and digest"),
        ("copy \\\n  --from=ghcr.io/astral-sh/uv:0.14.0 /uv /uv", "uv must have tag and digest"),
        (
            "from --platform=$BUILDPLATFORM python:3.12-slim AS builder\nCOPY --from=builder /x /x",
            "python:3.12-slim",
        ),
        ("RUN --mount=type=bind,from=alpine:3,source=/x,target=/x echo ok", "alpine:3"),
        (
            "RUN --mount=type=bind,from=ghcr.io/astral-sh/uv:0.14.0,source=/uv,target=/uv echo ok",
            "uv must have tag and digest",
        ),
        (
            "COPY --from=ghcr.io/astral-sh/uv:0.9.11@sha256:" + "a" * 64 + " /uv /uv",
            "uv digests differ",
        ),
    ],
)
def test_invalid_image_sources_are_reported(tmp_path: Path, image_line: str, expected: str) -> None:
    dockerfile = tmp_path / "Dockerfile"
    dockerfile.write_text(
        "COPY --from=ghcr.io/astral-sh/uv:0.9.11@sha256:"
        + "b" * 64
        + " /uv /uv\n"
        + image_line
        + "\n"
    )
    report = "\n".join(_problems((dockerfile,)))
    assert f"{dockerfile}:2:" in report
    assert expected in report


def test_pinned_platform_stage_and_mount_stage_are_local(tmp_path: Path) -> None:
    dockerfile = tmp_path / "Dockerfile"
    dockerfile.write_text(
        "FROM --platform=$BUILDPLATFORM python:3.12-slim@sha256:" + "a" * 64 + " AS builder\n"
        "COPY --from=builder /x /x\n"
        "RUN --mount=type=bind,from=builder,source=/x,target=/x echo ok\n"
        "COPY --from=ghcr.io/astral-sh/uv:0.9.11@sha256:" + "b" * 64 + " /uv /uv\n"
    )
    assert not (problems := _problems((dockerfile,))), problems
