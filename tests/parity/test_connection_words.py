"""Chat and the web app use the same words for a connection's settings: the core's labels,
which chat tools and cards show, equal the web app's, read from its source."""

from __future__ import annotations

import re
from collections.abc import Mapping
from pathlib import Path

import pytest
from daimon.core.connections import words

WEB = Path(__file__).resolve().parents[2] / "web" / "src" / "modules" / "integrations"
_ENTRY = re.compile(r'(\w+): "([^"]*)"')


def _labels(file: str, name: str) -> dict[str, str]:
    source = (WEB / file).read_text(encoding="utf-8")
    found = re.search(rf"const {name}: Record<\w+, string> = \{{(.*?)\}}", source, re.DOTALL)
    assert found is not None, f"{file} no longer declares {name}"
    return dict(_ENTRY.findall(found[1]))


@pytest.mark.parametrize(
    ("file", "name", "core"),
    [
        ("connection-words.ts", "SIGN_IN", words.SIGN_IN),
        ("connection-words.ts", "LEVEL", words.LEVEL),
        ("connection-words.ts", "KIND", words.KIND),
        ("connection-words.ts", "SKILLS", words.SKILLS),
        ("connection-words.ts", "STATUS", words.STATUS),
    ],
)
def test_chat_and_the_web_app_use_the_same_words(
    file: str, name: str, core: Mapping[str, str]
) -> None:
    assert _labels(file, name) == dict(core), (
        f"{name} in web/src/modules/integrations/{file} and in connections/words.py differ"
    )
