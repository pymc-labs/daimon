"""Check one pasted, uploaded or fetched skill and pack it for upload.

Pure: text or bytes in, a `SkillBundle` out. No network, disk or clock, so
every refusal below is a unit test. The shells that fetch a GitHub path or a
chat attachment (`daimon.core.skills.add`) hand their bytes here.

An uploaded archive is untrusted input, so it is unpacked in memory and
refused outright, never silently repaired, when an entry is a symlink, an
absolute path, a `..` climb, encrypted, or over the caps `build_skill_zip`
already enforces, and a damaged one is refused the same way. The packed zip
is byte-deterministic, so the preview's `content_hash` names exactly what a
later confirmation uploads; `confirmation_hash` ties it to one agent.
"""

from __future__ import annotations

import hashlib
import io
import re
import stat
import struct
import zipfile
import zlib
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Final

from daimon.core.defaults.loader import RESERVED_SKILL_SUBSTRINGS, parse_skill_markdown
from daimon.core.errors import DaimonError, DefaultsError
from daimon.core.skill_zip import MAX_FILES, MAX_UNCOMPRESSED_BYTES
from pydantic import BaseModel, ConfigDict

__all__ = [
    "MAX_DESCRIPTION_CHARS",
    "SKILL_NAME_RE",
    "SkillBundle",
    "SkillIngestError",
    "SkillPreview",
    "UPLOAD_SUFFIXES",
    "bundle_from_files",
    "bundle_from_markdown",
    "bundle_from_stored",
    "bundle_from_upload",
    "confirmation_hash",
    "is_script",
    "left_off_reason",
    "require_upload_suffix",
]

SKILL_NAME_RE: Final[re.Pattern[str]] = re.compile(r"^[a-z0-9][a-z0-9-]{0,63}$")
# A stored skill's name can predate that rule; it only has to be a safe folder.
_STORED_NAME_RE: Final[re.Pattern[str]] = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")
#: The provider's own bound on a skill description.
MAX_DESCRIPTION_CHARS: Final[int] = 1024
#: What an uploaded file may be: the SKILL.md itself, or a zip of the folder.
UPLOAD_SUFFIXES: Final[frozenset[str]] = frozenset({".md", ".zip"})

# The provider refuses XML tags in a description; say so before uploading.
_XML_TAG_RE: Final[re.Pattern[str]] = re.compile(r"<\s*/?\s*[A-Za-z][^<>]*>")
_EOCD_SIGNATURE: Final[bytes] = b"PK\x05\x06"
_EOCD_BYTES: Final[int] = 22
_ZIP_COMMENT_MAX: Final[int] = 0xFFFF

_SAFE_PATH_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9._/-]+$")
_ZERO_TS: Final[tuple[int, int, int, int, int, int]] = (1980, 1, 1, 0, 0, 0)
# Archive tools add these beside the real files; they are never part of a skill.
_JUNK_PARTS: Final[frozenset[str]] = frozenset({"__MACOSX", ".DS_Store"})
_SCRIPT_SUFFIXES: Final[frozenset[str]] = frozenset(
    {
        ".bash",
        ".bat",
        ".cjs",
        ".cmd",
        ".dll",
        ".dylib",
        ".exe",
        ".jar",
        ".js",
        ".mjs",
        ".php",
        ".pl",
        ".ps1",
        ".py",
        ".rb",
        ".sh",
        ".so",
        ".ts",
        ".zsh",
    }
)


class SkillIngestError(DaimonError):
    """Why a skill cannot be added, worded for the person adding it."""


class SkillPreview(BaseModel):
    """What a skill holds, shown before anything is uploaded."""

    model_config = ConfigDict(frozen=True)

    name: str
    description: str
    files: list[str]
    scripts: list[str]
    """Files the agent could run: a script suffix, or a `#!` first line."""
    total_bytes: int
    content_hash: str
    """sha256 of the packed zip; a confirmation names it bound to one agent."""


@dataclass(frozen=True)
class SkillBundle:
    preview: SkillPreview
    zip_bytes: bytes


def bundle_from_markdown(text: str) -> SkillBundle:
    """A skill that is only its SKILL.md."""
    return bundle_from_files({"SKILL.md": text.encode("utf-8")})


def require_upload_suffix(filename: str) -> None:
    """Refuse a file that is neither a SKILL.md nor a zip, before it is downloaded."""
    if PurePosixPath(filename.lower()).suffix not in UPLOAD_SUFFIXES:
        raise SkillIngestError(f"{filename}: upload a SKILL.md or a .zip of one skill's folder.")


def confirmation_hash(preview: SkillPreview, *, agent_id: str) -> str:
    """The hash a confirmation names: this content, for this one agent."""
    return hashlib.sha256(f"{agent_id}\n{preview.content_hash}".encode()).hexdigest()


def bundle_from_stored(data: bytes) -> SkillBundle:
    """A stored skill's zip, checked as an upload is, whatever name it was stored under."""
    return bundle_from_files(_read_zip(data), stored=True)


def left_off_reason(error: Exception, fallback: str) -> str:
    """Why a skill was left out: the ingest's own sentence, else `fallback`. Never the text
    of a provider's error."""
    return str(error).rstrip(".") if isinstance(error, SkillIngestError) else fallback


def bundle_from_upload(data: bytes, *, filename: str) -> SkillBundle:
    """A `.md` file is the SKILL.md; a `.zip` is one skill's folder."""
    require_upload_suffix(filename)
    suffix = PurePosixPath(filename.lower()).suffix
    if suffix == ".md":
        try:
            return bundle_from_markdown(data.decode("utf-8"))
        except UnicodeDecodeError as exc:
            raise SkillIngestError(f"{filename} is not UTF-8 text.") from exc
    return bundle_from_files(_read_zip(data))


def bundle_from_files(files: dict[str, bytes], *, stored: bool = False) -> SkillBundle:
    """Check a skill's files (relative posix paths) and pack them.

    A single wrapper folder is dropped, so a zip of `my-skill/` works. The
    root must hold SKILL.md and nothing below it may hold another. `stored` files are
    a skill's that exists already: a copy keeps its name.
    """
    files = {path: body for path, body in files.items() if not _is_junk(path)}
    for path in files:
        _require_safe_path(path)
    files = _strip_wrapper(files)
    if "SKILL.md" not in files:
        raise SkillIngestError("No SKILL.md at the top of the skill.")
    nested = sorted(path for path in files if path != "SKILL.md" and path.endswith("/SKILL.md"))
    if nested:
        raise SkillIngestError(
            f"This holds more than one skill ({', '.join(nested[:5])}); add one at a time."
        )
    if len(files) > MAX_FILES:
        raise SkillIngestError(f"A skill may hold at most {MAX_FILES} files.")
    total = sum(len(body) for body in files.values())
    if total > MAX_UNCOMPRESSED_BYTES:
        raise SkillIngestError(f"A skill may hold at most {MAX_UNCOMPRESSED_BYTES} bytes.")
    name, description = _read_frontmatter(files["SKILL.md"], stored=stored)
    zip_bytes = _pack(files, name=name)
    ordered = sorted(files)
    return SkillBundle(
        preview=SkillPreview(
            name=name,
            description=description,
            files=ordered,
            scripts=[path for path in ordered if is_script(path, files[path])],
            total_bytes=total,
            content_hash=hashlib.sha256(zip_bytes).hexdigest(),
        ),
        zip_bytes=zip_bytes,
    )


def _read_frontmatter(skill_md: bytes, *, stored: bool) -> tuple[str, str]:
    try:
        text = skill_md.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise SkillIngestError("SKILL.md is not UTF-8 text.") from exc
    try:
        spec, _body = parse_skill_markdown(text, source="SKILL.md")
    except DefaultsError as exc:
        raise SkillIngestError(str(exc)) from exc
    name = spec.name
    if stored and not _STORED_NAME_RE.fullmatch(name):
        raise SkillIngestError(f"SKILL.md name {name!r} can't name a folder.")
    if not stored and not SKILL_NAME_RE.fullmatch(name):
        raise SkillIngestError(
            f"SKILL.md name {name!r} must be 1-64 lowercase letters, digits or hyphens, "
            "starting with a letter or digit."
        )
    reserved = next((word for word in RESERVED_SKILL_SUBSTRINGS if word in name), None)
    if reserved is not None and not stored:
        raise SkillIngestError(f"SKILL.md name {name!r} may not contain {reserved!r}.")
    description = spec.description.strip()
    if not description:
        raise SkillIngestError("SKILL.md needs a description saying when to use the skill.")
    if len(description) > MAX_DESCRIPTION_CHARS:
        raise SkillIngestError(
            f"SKILL.md description is {len(description)} characters; the limit is "
            f"{MAX_DESCRIPTION_CHARS}."
        )
    if _XML_TAG_RE.search(description):
        raise SkillIngestError("SKILL.md description may not contain XML tags such as <tag>.")
    return name, description


def _declared_entries(data: bytes) -> int:
    """The entry count the zip's end record declares, read before its directory is parsed."""
    start = data.rfind(_EOCD_SIGNATURE, max(0, len(data) - _EOCD_BYTES - _ZIP_COMMENT_MAX))
    if start < 0 or len(data) - start < _EOCD_BYTES:
        raise SkillIngestError("That file is not a readable zip.")
    # A zip64 archive declares 0xFFFF here, which is over the cap anyway.
    (total,) = struct.unpack_from("<H", data, start + 10)
    return total


def retained_archive_files(
    data: bytes, *, max_uncompressed_bytes: int = MAX_UNCOMPRESSED_BYTES
) -> dict[str, bytes]:
    """Read a retained provider archive without applying new-upload name policy.

    Existing provider skill names can predate that policy. Preserve every file
    while reusing the same bounded archive/path checks; never filter bytes.
    """
    files = _strip_wrapper(
        _read_zip(data, preserve_all=True, max_uncompressed_bytes=max_uncompressed_bytes)
    )
    if "SKILL.md" not in files or len(files) > MAX_FILES:
        raise SkillIngestError("A retained archive needs one complete skill bundle.")
    return files


def bundle_from_retained_archive(
    data: bytes, *, max_uncompressed_bytes: int = MAX_UNCOMPRESSED_BYTES
) -> SkillBundle:
    """Validate retained/seeded bytes without applying new-upload name policy.

    Archive safety and decompression limits still apply. Preserve the archive
    digest so a pinned retained version remains tied to its original bytes.
    """
    files = retained_archive_files(data, max_uncompressed_bytes=max_uncompressed_bytes)
    if any(path != "SKILL.md" and path.endswith("/SKILL.md") for path in files):
        raise SkillIngestError("A retained archive must contain exactly one skill.")
    try:
        spec, _ = parse_skill_markdown(files["SKILL.md"].decode("utf-8"), source="SKILL.md")
    except (UnicodeDecodeError, DefaultsError) as exc:
        raise SkillIngestError("A retained skill needs a readable SKILL.md manifest.") from exc
    if not _STORED_NAME_RE.fullmatch(spec.name):
        raise SkillIngestError("A retained skill name must be a safe mount directory.")
    ordered = sorted(files)
    return SkillBundle(
        preview=SkillPreview(
            name=spec.name,
            description=spec.description.strip(),
            files=ordered,
            scripts=[path for path in ordered if is_script(path, files[path])],
            total_bytes=sum(len(body) for body in files.values()),
            content_hash=hashlib.sha256(data).hexdigest(),
        ),
        zip_bytes=data,
    )


def _read_zip(
    data: bytes,
    *,
    preserve_all: bool = False,
    max_uncompressed_bytes: int = MAX_UNCOMPRESSED_BYTES,
) -> dict[str, bytes]:
    if _declared_entries(data) > MAX_FILES * 2:
        raise SkillIngestError(f"A skill may hold at most {MAX_FILES} files.")
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            return _read_entries(
                archive, preserve_all=preserve_all, max_uncompressed_bytes=max_uncompressed_bytes
            )
    except (zipfile.BadZipFile, NotImplementedError, zlib.error, EOFError) as exc:
        raise SkillIngestError(
            "That zip is damaged or uses a compression that can't be read."
        ) from exc


def _read_entries(
    archive: zipfile.ZipFile,
    *,
    preserve_all: bool = False,
    max_uncompressed_bytes: int = MAX_UNCOMPRESSED_BYTES,
) -> dict[str, bytes]:
    files: dict[str, bytes] = {}
    budget = min(MAX_UNCOMPRESSED_BYTES, max_uncompressed_bytes)
    entries = [info for info in archive.infolist() if not info.is_dir()]
    if len(entries) > MAX_FILES * 2:
        raise SkillIngestError(f"A skill may hold at most {MAX_FILES} files.")
    for info in entries:
        path = info.filename
        if stat.S_ISLNK(info.external_attr >> 16):
            raise SkillIngestError(f"{path} is a symlink; skills may not hold links.")
        if info.flag_bits & 0x1:
            raise SkillIngestError(f"{path} is encrypted.")
        if not preserve_all and _is_junk(path):
            continue
        _require_safe_path(path)
        if path in files:
            raise SkillIngestError(f"{path} appears twice in the zip.")
        # Read at most one byte past the budget: a header can understate
        # the size, and a bomb must stop here, not after it has expanded.
        with archive.open(info) as member:
            body = member.read(budget + 1)
        if len(body) > budget:
            raise SkillIngestError(f"A skill may hold at most {MAX_UNCOMPRESSED_BYTES} bytes.")
        budget -= len(body)
        files[path] = body
    return files


def _require_safe_path(path: str) -> None:
    # The character set already refuses drive letters and backslashes.
    if path.startswith("/") or any(part in ("", ".", "..") for part in path.split("/")):
        raise SkillIngestError(f"{path!r} is not a plain relative path inside the skill.")
    if not _SAFE_PATH_RE.fullmatch(path):
        raise SkillIngestError(
            f"{path!r}: file names may use only letters, digits, '.', '_', '-' and '/'."
        )


def _is_junk(path: str) -> bool:
    return any(part in _JUNK_PARTS or part.startswith("._") for part in path.split("/"))


def _strip_wrapper(files: dict[str, bytes]) -> dict[str, bytes]:
    if "SKILL.md" in files or not files:
        return files
    tops = {path.split("/", 1)[0] for path in files}
    if len(tops) != 1 or any("/" not in path for path in files):
        return files
    prefix = f"{next(iter(tops))}/"
    return {path.removeprefix(prefix): body for path, body in files.items()}


def is_script(path: str, body: bytes) -> bool:
    """Whether a skill file runs: a script suffix or a `#!` first line."""
    return PurePosixPath(path).suffix.lower() in _SCRIPT_SUFFIXES or body.startswith(b"#!")


def _pack(files: dict[str, bytes], *, name: str) -> bytes:
    """Zip under `name/` (the provider requires it to match SKILL.md), byte-for-byte stable."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for path in sorted(files):
            info = zipfile.ZipInfo(filename=f"{name}/{path}", date_time=_ZERO_TS)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = 0
            archive.writestr(info, files[path])
    return buffer.getvalue()
