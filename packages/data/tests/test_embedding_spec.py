"""What an embedding specification is and which embedders are registered, without a database.

A specification's id is the hash of its canonical text, so it moves with every field and with
nothing else; the registry holds only embedders that run on the deployment's own machine.
"""

from __future__ import annotations

import socket
from collections.abc import Mapping
from dataclasses import replace

import pytest
from daimon.data.embedding import REGISTRY, EmbeddingSpec, Setting, embedder_for

SPEC = EmbeddingSpec(
    model="a-model",
    revision="r1",
    width=8,
    settings={
        "pooling": "mean",
        "normalize": True,
        "max_tokens": 256,
        "prefix": "",
        "runtime": "made-up",
    },
)
OTHER_SETTINGS: Mapping[str, Setting] = {
    "pooling": "cls",
    "normalize": False,
    "max_tokens": 512,
    "prefix": "passage: ",
    "runtime": "onnxruntime",
}
#: ``SPEC`` with one field changed, the settings one key at a time.
CHANGED: Mapping[str, EmbeddingSpec] = {
    "model": replace(SPEC, model="another-model"),
    "revision": replace(SPEC, revision="r2"),
    "width": replace(SPEC, width=16),
    **{
        f"settings.{key}": replace(SPEC, settings={**SPEC.settings, key: value})
        for key, value in OTHER_SETTINGS.items()
    },
}


@pytest.mark.parametrize("field", list(CHANGED))
def test_a_spec_id_changes_with_any_field_and_with_nothing_else(field: str) -> None:
    """Each field changed in turn gives another id; the same fields, the settings given in
    another order, give the same one."""
    assert CHANGED[field].id != SPEC.id
    reordered = replace(SPEC, settings=dict(sorted(SPEC.settings.items(), reverse=True)))
    assert reordered.id == SPEC.id
    assert SPEC.id.startswith("e1-") and len(SPEC.id) == len("e1-") + 16


@pytest.mark.parametrize(
    "settings",
    [
        pytest.param({**SPEC.settings, "temperature": 0}, id="another_key"),
        pytest.param({k: v for k, v in SPEC.settings.items() if k != "prefix"}, id="a_key_missing"),
    ],
)
def test_a_spec_takes_exactly_its_five_settings(settings: Mapping[str, Setting]) -> None:
    with pytest.raises(ValueError, match="pooling, normalize, max_tokens, prefix and runtime"):
        replace(SPEC, settings=settings)


async def test_no_registered_embedder_opens_a_network_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each registered embedder is found by its own id and embeds with every connection
    refused, one vector of its specification's width per text. An id not registered has
    none."""

    def refused(*_: object, **__: object) -> None:
        raise AssertionError("an embedder opened a network connection")

    monkeypatch.setattr(socket.socket, "connect", refused)
    monkeypatch.setattr(socket.socket, "connect_ex", refused)
    monkeypatch.setattr(socket, "create_connection", refused)
    assert REGISTRY
    for spec_id, registered in REGISTRY.items():
        assert registered.spec.id == spec_id
        embedder = embedder_for(spec_id)
        assert embedder is not None
        vectors = await embedder.embed(["one", "two"])
        assert [len(v) for v in vectors] == [registered.spec.width] * 2
    assert embedder_for(SPEC.id) is None
