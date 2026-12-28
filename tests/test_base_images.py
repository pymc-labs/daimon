"""Every built image uses immutable base images and the same uv release."""

from __future__ import annotations

import re
import shlex
import subprocess
from pathlib import Path

import pytest

from scripts.ci.plan import is_dockerfile_name
from scripts.dockerfile_lines import read_dockerfile

ROOT = Path(__file__).parents[1]
IMAGE_DIGEST = re.compile(r"@sha256:[0-9a-f]{64}$")
UV_MENTION = re.compile(r"(?i)(?<![a-z0-9._-])[a-z0-9._:-]+/astral-sh/uv(?=[:@\s,]|$)")
UV_PIN = re.compile(
    r":(?P<version>[0-9]+(?:\.[0-9]+){2})@sha256:(?P<digest>[0-9a-f]{64})(?=[\s,]|$)",
    re.IGNORECASE,
)
FROM_LINE = re.compile(r"^\s*(?:ONBUILD\s+)?FROM\s+(.+)$", re.IGNORECASE)
IMAGE_VALUE = r"""("[^"]+"|'[^']+'|[^,\s]+)"""
COPY_FROM = re.compile(r"--from\s*=\s*" + IMAGE_VALUE, re.IGNORECASE)
MOUNT_OPTION = re.compile(r"""--mount=(?:[^\s"']|"[^"]*"|'[^']*')+""", re.IGNORECASE)
VERB = re.compile(r"^\s*(?:ONBUILD\s+)?([a-z]+)\b", re.IGNORECASE)
STAGE_NAME = re.compile(r"\bAS\s+(\S+)", re.IGNORECASE)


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
        if (root / name).is_file() and is_dockerfile_name(name)
    )


def _is_stage(source: str, stages: set[str]) -> bool:
    pattern = re.escape(source).replace(re.escape("${TARGETARCH}"), "[^/:@]+")
    return any(re.fullmatch(pattern, stage) for stage in stages)


def _image_sources(lines: list[tuple[int, str]]) -> list[tuple[int, str]]:
    stages: set[str] = set()
    images: list[tuple[int, str]] = []
    for number, line in lines:
        sources: list[str] = []
        stage: str | None = None
        if from_line := FROM_LINE.match(line):
            args = from_line[1].split()
            while args and args[0].startswith("--"):
                args = args[1:]
            if args:
                sources.append(args[0])
                if name := STAGE_NAME.search(from_line[1]):
                    stage = name[1]
        if verb := VERB.match(line):
            if verb[1].upper() in {"COPY", "ADD"}:
                sources.extend(match[1].strip("\"'") for match in COPY_FROM.finditer(line))
            elif verb[1].upper() == "RUN":
                for mount in MOUNT_OPTION.finditer(line):
                    options = shlex.shlex(mount[0].partition("=")[2], posix=True)
                    options.whitespace = ","
                    options.whitespace_split = True
                    options.commenters = ""
                    for option in options:
                        name, separator, value = option.partition("=")
                        if separator and name.lower() == "from":
                            sources.append(value)
        images.extend(
            (number, source)
            for source in sources
            if source.lower() != "scratch"
            and not source.isdecimal()
            and not _is_stage(source, stages)
        )
        if stage is not None:
            stages.add(stage)
    return images


def _problems(paths: tuple[Path, ...]) -> list[str]:
    problems: list[str] = []
    uv_images: list[tuple[Path, int, str, str]] = []
    for path in paths:
        directives, lines = read_dockerfile(path)
        for number, key, value in directives:
            if key == "syntax" and not IMAGE_DIGEST.search(value):
                problems.append(f"{path}:{number}: syntax image has no digest: {value}")
            elif key == "escape":
                problems.append(f"{path}:{number}: escape directive is not supported")
        for number, source in _image_sources(lines):
            where = f"{path}:{number}:"
            if not IMAGE_DIGEST.search(source):
                problems.append(f"{where} image source has no digest: {source}")
        uv_lines = lines + [(number, value) for number, key, value in directives if key == "syntax"]
        for number, line in uv_lines:
            for mention in UV_MENTION.finditer(line):
                pin = UV_PIN.match(line, mention.end())
                if pin is None:
                    problems.append(f"{path}:{number}: uv must have tag and digest")
                else:
                    uv_images.append((path, number, pin["version"], pin["digest"].lower()))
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
    (tmp_path / "Dockerfile.dev").touch()
    # Lower-case names live in their own folder: beside the others they would be
    # the same file on a file system that ignores case.
    lower = tmp_path / "lower"
    lower.mkdir()
    (lower / "dockerfile").touch()
    (lower / "dockerfile.dev").touch()
    (lower / "new.dockerfile").touch()
    (tmp_path / "ignored.dockerfile").touch()
    (tmp_path / ".gitignore").write_text("ignored.dockerfile\n")
    assert set(_dockerfiles(tmp_path)) == {
        tmp_path / "Dockerfile",
        tmp_path / "Dockerfile.dev",
        tmp_path / "new.Dockerfile",
        lower / "dockerfile",
        lower / "dockerfile.dev",
        lower / "new.dockerfile",
    }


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
        ("FROM alpine AS alpine", "alpine"),
        ("FROM --platform=$BUILDPLATFORM python AS python", "python"),
        ("COPY \\\n# skipped comment\n  --from=alpine:3 /x /x", "alpine:3"),
        ("# skipped comment \\\nCOPY --from=alpine:3 /x /x", "alpine:3"),
        ("COPY \\   \n  --from=alpine:3 /x /x", "alpine:3"),
        ("FROM\\\n  python:3.12-slim", "python:3.12-slim"),
        ("FROM --platform=$BUILDPLATFORM\\\n  python:3.12-slim", "python:3.12-slim"),
        ("COPY --chmod=755\\\n  --from=alpine:3 /x /x", "alpine:3"),
        ("ONBUILD COPY --from=alpine:3 /x /x", "alpine:3"),
        ("ADD --from=alpine:3 /x /x", "alpine:3"),
        ("ONBUILD RUN --mount=type=bind,from=alpine:3,source=/x,target=/x echo ok", "alpine:3"),
        ("RUN --mount=from=alpine:3 echo ok", "alpine:3"),
        (
            'RUN --mount=type=bind,source="/a b",from=alpine:3,target=/x echo ok',
            "alpine:3",
        ),
        (
            "COPY --from=mirror.gcr.io/astral-sh/uv:0.14.0@sha256:" + "a" * 64 + " /uv /uv",
            "uv versions differ",
        ),
        (
            "COPY --from=GHCR.IO/ASTRAL-SH/UV:0.14.0@sha256:" + "a" * 64 + " /uv /uv",
            "uv versions differ",
        ),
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
    assert re.search(rf"{re.escape(str(dockerfile))}:\d+:", report)
    assert expected in report


def test_pinned_platform_stage_and_mount_stage_are_local(tmp_path: Path) -> None:
    dockerfile = tmp_path / "Dockerfile"
    dockerfile.write_text(
        "FROM --platform=$BUILDPLATFORM python:3.12-slim@sha256:" + "a" * 64 + " AS builder\n"
        "COPY --from=builder /x /x\n"
        "COPY --from=0 /x /x\n"
        "RUN --mount=type=bind,from=builder,source=/x,target=/x echo ok\n"
        "COPY --from=ghcr.io/astral-sh/uv:0.9.11@sha256:" + "b" * 64 + " /uv /uv\n"
    )
    assert not (problems := _problems((dockerfile,))), problems


def test_comment_naming_uv_image_is_not_an_image_reference(tmp_path: Path) -> None:
    dockerfile = tmp_path / "Dockerfile"
    dockerfile.write_text(
        "COPY --from=ghcr.io/astral-sh/uv:0.9.11@sha256:" + "b" * 64 + " /uv /uv\n"
        "# ghcr.io/astral-sh/uv:0.14.0 is a comment\n"
    )
    assert not (problems := _problems((dockerfile,))), problems


@pytest.mark.parametrize(
    ("directive", "expected"),
    [
        ("# syntax=docker/dockerfile:1", "docker/dockerfile:1"),
        ("# escape=", "escape directive"),
    ],
)
def test_unpinned_or_unsupported_leading_directive_is_reported(
    tmp_path: Path, directive: str, expected: str
) -> None:
    dockerfile = tmp_path / "Dockerfile"
    dockerfile.write_text(
        directive + "\nCOPY --from=ghcr.io/astral-sh/uv:0.9.11@sha256:" + "b" * 64 + " /uv /uv\n"
    )
    report = "\n".join(_problems((dockerfile,)))
    assert f"{dockerfile}:1:" in report
    assert expected in report


def test_pinned_syntax_directive_is_accepted(tmp_path: Path) -> None:
    dockerfile = tmp_path / "Dockerfile"
    dockerfile.write_text(
        "# syntax=docker/dockerfile:1@sha256:" + "a" * 64 + "\n"
        "COPY --from=ghcr.io/astral-sh/uv:0.9.11@sha256:" + "b" * 64 + " /uv /uv\n"
    )
    assert not (problems := _problems((dockerfile,))), problems


@pytest.mark.parametrize(
    "shell_command",
    ["RUN echo mail-from=foo", "RUN git format-patch --from=alice"],
)
def test_shell_from_values_are_not_images(tmp_path: Path, shell_command: str) -> None:
    dockerfile = tmp_path / "Dockerfile"
    dockerfile.write_text(
        "COPY --from=ghcr.io/astral-sh/uv:0.9.11@sha256:"
        + "b" * 64
        + " /uv /uv\n"
        + shell_command
        + "\n"
    )
    assert not (problems := _problems((dockerfile,))), problems


def test_from_text_inside_a_quoted_mount_option_is_not_an_image(tmp_path: Path) -> None:
    dockerfile = tmp_path / "Dockerfile"
    dockerfile.write_text(
        "FROM python:3.12-slim@sha256:" + "a" * 64 + " AS builder\n"
        "COPY --from=ghcr.io/astral-sh/uv:0.9.11@sha256:" + "b" * 64 + " /uv /uv\n"
        'RUN --mount=type=bind,source="/a,from=foo",from=builder,target=/x echo ok\n'
    )
    assert not (problems := _problems((dockerfile,))), problems
