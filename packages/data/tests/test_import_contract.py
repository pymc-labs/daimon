"""The data package's import contracts bite: each, read from `pyproject.toml`, is run on a
made-up tree that keeps it, then on the same tree with one import planted that breaks it.

The five contracts: the data package imports no provider SDK (a provider is reached through
mux) and no adapter, sits above core, and its store's inner modules are imported only from
inside the store; chat imports the mark writer and nothing else of the data package. Each
case runs `lint-imports` twice, a few tenths of a second each.
"""

from __future__ import annotations

import tomllib
from pathlib import Path
from typing import cast

import pytest
from daimon.testing.import_contracts import Contract, OptionValue, check_contracts

REPO = Path(__file__).resolve().parents[3]
NO_SDK = "The data package imports no provider SDK"
NO_ADAPTER = "The data package imports no adapter"
LAYERS = "The data package sits above core"
PROTECTED = "Only the data store imports its inner modules"
CHAT = "Chat imports only the mark writer of the data package"
#: The store's inner modules, as its folder holds them.
INNER = tuple(sorted(p.stem for p in (REPO / "packages/data/daimon/data/store").glob("[!_]*.py")))
#: The core modules the copy may import though they reach a provider SDK for main's own use:
#: the provider contract's `ignore_imports`, each edge from the copy only.
COPY_REACHES = ("config",)
#: The same for the worker's process (it opens the store and watches its event loop), Server
#: history's rule (the settings and main's feature rule), the mark writer, the Discord connector
#: (Discord's fixed address), and the source commands, the status and the worker's command
#: line (the settings).
SERVICE_REACHES = ("config", "data_store.open", "db", "runtime_health")
DEMO_CHAT_REACHES = ("config", "features.narrow", "features.registry", "features.snapshot")
MARKS_REACHES = ("config",)
DISCORD_REACHES = ("platform_groups",)
SOURCES_REACHES = ("config",)
REACHES = {
    *COPY_REACHES,
    *SERVICE_REACHES,
    *DEMO_CHAT_REACHES,
    *MARKS_REACHES,
    *DISCORD_REACHES,
    *SOURCES_REACHES,
}


def _imports(reaches: tuple[str, ...]) -> str:
    return "".join(f"import daimon.core.{m}\n" for m in reaches)


#: A tree shaped like the real one: the store and its inner modules, core, an adapter, mux
#: and the provider SDKs. The copy, the connector and the source commands import the core
#: modules above, and each imports an SDK. The test world opens a bound read as the store's
#: read module does, the store contract's one `ignore_imports`.
TREE = {
    "daimon/data/copy/store.py": _imports(COPY_REACHES),
    "daimon/data/service.py": _imports(SERVICE_REACHES),
    "daimon/data/status.py": _imports(SOURCES_REACHES),
    "daimon/data/runners.py": _imports(SOURCES_REACHES),
    "daimon/data/demo_chat.py": _imports(DEMO_CHAT_REACHES),
    "daimon/data/marks.py": _imports(MARKS_REACHES),
    "daimon/data/connectors/discord/client.py": _imports(DISCORD_REACHES),
    "daimon/data/sources/plan.py": _imports(SOURCES_REACHES),
    **{f"daimon/core/{m.replace('.', '/')}.py": "import anthropic\n" for m in REACHES},
    "daimon/data/store/__init__.py": "from daimon.data.store import read, write\n",
    **{f"daimon/data/store/{name}.py": "import daimon.core.ids\n" for name in INNER},
    "daimon/data/engine.py": "import daimon.data.store\n",
    "daimon/testing/data_world.py": "import daimon.data.store.read\n",
    "daimon/core/ids.py": "",
    "daimon/adapters/mcp/server.py": "import daimon.data.store\n",
    "daimon/adapters/discord/data_changes.py": "import daimon.data.marks\n",
    "daimon/adapters/discord/bot.py": "import daimon.adapters.discord.data_changes\n",
    "anthropic/__init__.py": "",
    "openai/__init__.py": "",
    "google/genai.py": "",
    "mux/drivers/anthropic.py": "",
}


def _contract(name: str) -> Contract:
    contracts = tomllib.loads((REPO / "pyproject.toml").read_text())["tool"]["importlinter"][
        "contracts"
    ]
    found = [c for c in contracts if c["name"] == name]
    assert len(found) == 1, f"pyproject.toml has no import contract named {name!r}"
    options: dict[str, OptionValue] = {
        key: tuple(cast("list[str]", value)) if isinstance(value, list) else value
        for key, value in found[0].items()
        if key not in {"name", "type"}
    }
    return Contract(name, found[0]["type"], options)


def _names(name: str, key: str) -> tuple[str, ...]:
    value = _contract(name).options[key]
    assert isinstance(value, tuple), f"{name}: {key} is a list of modules"
    return value


def test_the_contracts_cover_the_data_package_every_provider_sdk_and_the_adapters() -> None:
    assert _names(NO_SDK, "source_modules") == ("daimon.data",)
    assert {"anthropic", "openai", "google", "mux.drivers"} <= set(
        _names(NO_SDK, "forbidden_modules")
    )
    assert _names(NO_ADAPTER, "source_modules") == ("daimon.data",)
    assert _names(NO_ADAPTER, "forbidden_modules") == ("daimon.adapters",)
    assert _names(LAYERS, "layers") == ("daimon.data", "daimon.core")
    assert set(_names(PROTECTED, "protected_modules")) == {f"daimon.data.store.{m}" for m in INNER}
    assert _names(PROTECTED, "allowed_importers") == ("daimon.data.store",)


@pytest.mark.parametrize(
    ("name", "module", "planted"),
    [
        (NO_SDK, "daimon/data/store/write.py", "import anthropic\n"),
        (NO_SDK, "daimon/data/engine.py", "import mux.drivers.anthropic\n"),
        (NO_SDK, "daimon/data/copy/worker.py", "import anthropic\n"),
        (NO_SDK, "daimon/data/engine.py", "import daimon.core.config\n"),
        (NO_ADAPTER, "daimon/data/store/read.py", "import daimon.adapters.mcp.server\n"),
        (LAYERS, "daimon/core/ids.py", "import daimon.data.store\n"),
        (PROTECTED, "daimon/data/engine.py", "from daimon.data.store import write\n"),
        (PROTECTED, "daimon/adapters/mcp/server.py", "import daimon.data.store.policy\n"),
        (CHAT, "daimon/adapters/discord/bot.py", "import daimon.data.store\n"),
        (CHAT, "daimon/adapters/discord/bot.py", "from daimon.data import demo_chat\n"),
        # Through a module outside chat that imports the store.
        (CHAT, "daimon/adapters/discord/bot.py", "import daimon.adapters.mcp.server\n"),
    ],
)
def test_a_planted_import_breaks_the_shipped_contract(
    tmp_path: Path, name: str, module: str, planted: str
) -> None:
    """The planted import is in a temporary tree, so no repo file is ever dirty."""
    contract = _contract(name)
    kept = check_contracts(tmp_path / "kept", TREE, [contract])
    assert kept.kept == (name,), "the made-up tree keeps the contract"
    broken = check_contracts(tmp_path / "broken", {**TREE, module: planted}, [contract])
    assert broken.broken == (name,), f"{planted.strip()} in {module} breaks it"


def test_chat_may_import_the_mark_writer_from_any_module_and_reach_further_through_it(
    tmp_path: Path,
) -> None:
    """The chat contract checks chat's own imports: a second module importing the writer
    keeps it, and the writer's own imports (`demo_chat`, core) are its contract's."""
    tree = {
        **TREE,
        "daimon/adapters/discord/bot.py": "import daimon.data.marks\n",
        "daimon/data/marks.py": "import daimon.data.demo_chat\nimport daimon.core.config\n",
    }
    assert check_contracts(tmp_path, tree, [_contract(CHAT)]).kept == (CHAT,)
