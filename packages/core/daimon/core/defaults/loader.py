"""Walk `defaults/` and parse each YAML / SKILL.md into a `*Spec`.

Authoring invariants enforced here (before any MA/DB write):
- `defaults/agents/<name>.yaml` must set `name: <name>` matching the filename.
- `defaults/environments/<name>.yaml` — same.
- `defaults/skills/<name>/SKILL.md` must set frontmatter `name: <name>`
  matching the local directory.

Failures surface as `DefaultsError` with a file-pointing message so operators
can jump straight to the broken spec.
"""

from __future__ import annotations

import re
from collections.abc import Collection
from pathlib import Path
from typing import cast

import structlog
import yaml
from daimon.core.errors import DefaultsError
from daimon.core.scope import DeploymentDefault
from daimon.core.specs import (
    AgentSpec,
    EnvironmentSpec,
    SettingsFeature,
    SkillRef,
    SkillSpec,
    SystemConfigSpec,
)
from pydantic import ValidationError

_log = structlog.get_logger(__name__)

# Roots already warned about: every runtime of a process reads the same one.
_MISSING_LOGGED: set[Path] = set()

_FRONTMATTER_RE = re.compile(r"^---\s*\n(?P<frontmatter>.*?)\n---\s*\n(?P<body>.*)$", re.DOTALL)


def _load_yaml(path: Path) -> dict[str, object]:
    try:
        loaded = yaml.safe_load(path.read_text())
    except yaml.YAMLError as err:
        raise DefaultsError(f"{path}: YAML parse error: {err}") from err
    if not isinstance(loaded, dict):
        raise DefaultsError(f"{path}: top-level must be a mapping, got {type(loaded).__name__}")
    return cast(dict[str, object], loaded)


def load_agent_specs(root: Path, *, templates: bool = False) -> list[AgentSpec]:
    """The agents under ``root``; a ``template: true`` file is one only when ``templates``."""
    specs: list[AgentSpec] = []
    for path in sorted(root.glob("*.yaml")):
        data = _load_yaml(path)
        try:
            spec = AgentSpec.model_validate(data)
        except ValidationError as err:
            raise DefaultsError(f"{path}: {err}") from err
        if spec.name != path.stem:
            raise DefaultsError(
                f"{path}: filename stem {path.stem!r} must equal name {spec.name!r}"
            )
        if spec.template == templates:
            specs.append(spec)
    return specs


def load_agent_templates(root: Path) -> list[AgentSpec]:
    """The ``template: true`` agents under ``root``: starting points, never provisioned."""
    return load_agent_specs(root, templates=True)


def load_skill_descriptions(root: Path) -> dict[str, str]:
    """Each shipped skill's frontmatter description by name, from the skills under ``root``."""
    return {
        spec.name: spec.description
        for spec, _body in (load_skill_spec(path) for path in load_skill_paths(root))
    }


def load_platform_skills(
    defaults_root: Path, *, features: Collection[SettingsFeature] | None = None
) -> dict[str, tuple[SkillRef, ...]]:
    """Each default agent's platform-limited skills (`SkillRef.platforms`), by agent name.

    `features` is what this deployment has set up (`Settings.configured_features`):
    a skill that `requires` another is left out. `None` keeps every skill, for
    callers that only need the names.

    Read once per process for admission, which adds them to sessions on those
    platforms. Empty when `defaults_root` has no `agents/` directory, logged once
    per root: a process started outside the checkout would otherwise lose them
    without a word.
    """
    agents_root = defaults_root / "agents"
    if not agents_root.is_dir():
        if defaults_root not in _MISSING_LOGGED:
            _MISSING_LOGGED.add(defaults_root)
            _log.warning("defaults.platform_skills_unread", defaults_root=str(defaults_root))
        return {}
    return {
        spec.name: limited
        for spec in load_agent_specs(agents_root)
        if (
            limited := tuple(
                ref
                for ref in spec.skills
                if ref.platforms is not None
                and (features is None or ref.requires is None or ref.requires in features)
            )
        )
    }


def load_environment_specs(root: Path) -> list[EnvironmentSpec]:
    specs: list[EnvironmentSpec] = []
    for path in sorted(root.glob("*.yaml")):
        data = _load_yaml(path)
        try:
            spec = EnvironmentSpec.model_validate(data)
        except ValidationError as err:
            raise DefaultsError(f"{path}: {err}") from err
        if spec.name != path.stem:
            raise DefaultsError(
                f"{path}: filename stem {path.stem!r} must equal name {spec.name!r}"
            )
        specs.append(spec)
    return specs


def load_skill_paths(root: Path) -> list[Path]:
    """Return the list of skill directory paths under `root`.

    A skill is any direct child directory containing `SKILL.md`. Other
    children are ignored (with no warning — `README.md`, etc. are harmless).
    """
    if not root.exists():
        return []
    paths: list[Path] = []
    for entry in sorted(root.iterdir()):
        if entry.is_dir() and (entry / "SKILL.md").is_file():
            paths.append(entry)
    return paths


RESERVED_SKILL_SUBSTRINGS: tuple[str, ...] = ("anthropic", "claude")


def _assert_skill_name_consistent(skill_dir: Path, spec: SkillSpec, manifest: Path) -> None:
    if spec.name != skill_dir.name:
        raise DefaultsError(
            f"{manifest}: dir name {skill_dir.name!r} must equal frontmatter name {spec.name!r}"
        )
    lowered = spec.name.lower()
    for reserved in RESERVED_SKILL_SUBSTRINGS:
        if reserved in lowered:
            raise DefaultsError(
                f"{manifest}: skill name {spec.name!r} contains reserved "
                f"substring {reserved!r}; MA rejects skill names containing "
                f"'anthropic' or 'claude'. Rename the skill."
            )


def parse_skill_frontmatter(path: Path) -> tuple[SkillSpec, str]:
    """Parse SKILL.md frontmatter from any path; no directory-name enforcement.

    Returns (SkillSpec, body_markdown). Raises DefaultsError on missing/invalid
    frontmatter.
    """
    return parse_skill_markdown(path.read_text(), source=str(path))


def split_frontmatter(content: str) -> tuple[str, str] | None:
    """`(frontmatter, body)` of a SKILL.md, or None without a closed `---` block."""
    match = _FRONTMATTER_RE.match(content)
    return None if match is None else (match.group("frontmatter"), match.group("body"))


def parse_skill_markdown(content: str, *, source: str) -> tuple[SkillSpec, str]:
    """`parse_skill_frontmatter` for text already in hand; `source` names it in errors."""
    parts = split_frontmatter(content)
    if parts is None:
        raise DefaultsError(f"{source}: missing YAML frontmatter (expected leading '---')")
    block, body = parts
    try:
        frontmatter = yaml.safe_load(block)
    except yaml.YAMLError as err:
        raise DefaultsError(f"{source}: frontmatter YAML parse error: {err}") from err
    if not isinstance(frontmatter, dict):
        raise DefaultsError(f"{source}: frontmatter must be a mapping")
    try:
        spec = SkillSpec.model_validate(frontmatter)
    except ValidationError as err:
        raise DefaultsError(f"{source}: {err}") from err
    return spec, body


def load_retired_skill_names(root: Path) -> frozenset[str]:
    """The names in `root/retired.txt` that have no folder: skills the tree stopped shipping.

    One name per line; `#` starts a comment. A name whose folder is there is not retired. A list
    that can't be read retires nothing: every self-hosted reply asks, whatever skills it has, and
    one that misses a skill then fails as for any other missing skill.
    """
    path = root / "retired.txt"
    try:
        if not path.is_file():
            return frozenset()
        names = (line.split("#")[0].strip() for line in path.read_text("utf-8").splitlines())
        return frozenset(name for name in names if name and not (root / name).exists())
    except (OSError, ValueError) as err:
        _log.warning("defaults.retired_skills_unreadable", path=str(path), error=str(err))
        return frozenset()


def load_skill_spec(skill_dir: Path) -> tuple[SkillSpec, str]:
    """Parse `SKILL.md` in `skill_dir`; return `(SkillSpec, body_markdown)`.

    `SkillSpec` allows extra frontmatter keys (skills-design §5.2); they're
    preserved in the model dump but daimon does not interpret them.
    """
    manifest = skill_dir / "SKILL.md"
    spec, body = parse_skill_frontmatter(manifest)
    _assert_skill_name_consistent(skill_dir, spec, manifest)
    return spec, body


def load_system_config(defaults_root: Path) -> SystemConfigSpec | None:
    """Parse `defaults_root/config.yaml` into a `SystemConfigSpec`.

    Returns `None` when the file is absent (a deployment may omit the file to
    keep `--agent` / `--environment` mandatory). Malformed YAML or unknown
    fields raise `DefaultsError` with a file-pointing message, matching the
    other loaders in this module.
    """
    path = defaults_root / "config.yaml"
    if not path.exists():
        return None
    data = _load_yaml(path)
    try:
        return SystemConfigSpec.model_validate(data)
    except ValidationError as err:
        raise DefaultsError(f"{path}: {err}") from err


def parse_deployment_default(defaults_root: Path) -> DeploymentDefault:
    """Parse `defaults_root/config.yaml` into a `DeploymentDefault`.

    Returns `DeploymentDefault()` (both fields `None`) when `config.yaml` is
    absent — callers can always inject the result without a None check.
    Malformed YAML or unknown fields propagate as `DefaultsError`.
    """
    spec = load_system_config(defaults_root)
    if spec is None:
        return DeploymentDefault()
    return DeploymentDefault(
        agent_name=spec.agent_name,
        environment_name=spec.environment_name,
    )
