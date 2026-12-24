"""Catch changes to what a person approves and what the receiver reads."""

import itertools
import re
import uuid
from dataclasses import replace
from decimal import Decimal
from typing import cast

import pytest
from daimon.core.door_approval import Decision, decide, decision_id, proof_id, run_id
from daimon.core.door_arguments import edit_words, prepare_arguments, prepare_edit_arguments
from daimon.core.observability import _SECRET_NAME_EXACT, _SECRET_NAME_STEMS, _SECRET_NAME_SUFFIXES
from daimon_door import ToolKind, strict_json
from hypothesis import given
from hypothesis import strategies as st


def test_an_out_of_range_number_does_not_make_an_edit_too_large() -> None:
    with pytest.raises(ValueError) as invalid:
        prepare_edit_arguments("sample", "change", b'{"file":"1AbCdEf","number":1e400}')
    assert (
        edit_words(invalid.value) == "Nothing changed. I can't send this edit exactly as written."
    )


@given(st.dictionaries(st.sampled_from(["α", "é", "w"]), st.integers(), min_size=1))
def test_permutations_preserve_the_face_and_match_every_member(values: dict[str, int]) -> None:
    original = prepare_arguments("sample", "change", {"outer": [values, {}], "empty": []})
    for items in itertools.permutations(values.items()):
        candidate = prepare_arguments("sample", "change", {"empty": [], "outer": [dict(items), {}]})
        decoded = strict_json(candidate.ordered)
        assert isinstance(decoded, dict) and list(decoded) == ["empty", "outer"]
        outer = decoded["outer"]
        assert isinstance(outer, list) and isinstance(outer[0], dict)
        assert list(outer[0].items()) == list(items)
        assert decoded == {"empty": [], "outer": [values, {}]}
        assert candidate.matches(original)
    for key in values:
        changed = values | {key: values[key] + 1}
        assert not original.matches(
            prepare_arguments("sample", "change", {"outer": [changed, {}], "empty": []})
        )


def test_exact_digests_and_scale() -> None:
    args = prepare_arguments("sample", "change", b'{"b":20e-1,"a":1.0,"z":-0.00}')
    assert args.ordered == '{"b":2.0,"a":1.0,"z":-0.00}'
    assert args.comparison == b'["sample","change",{"a":1e0,"b":2e0,"z":0}]'
    assert args.match_hash == "n5AJ0rQ52Pq7SO-Bu1_tx1ebm3MMuXND6-lkkGnWHzc"
    assert args.op == "P3zQpqO8HJ6k3VviMtsTV1JXVwtGNKLkXloWWv_hwZ8"
    assert not args.matches(replace(args, comparison=b'["sample","change",{}]'))
    assert not args.matches(replace(args, match_hash="different"))


@pytest.mark.parametrize(
    ("raw", "ordered", "comparison"),
    [
        (b'{"x":-0}', '{"x":0}', b'["sample","change",{"x":0}]'),
        (b'{"x":1.2300e-3}', '{"x":0.0012300}', b'["sample","change",{"x":123e-5}]'),
        (b'{"x":1e3}', '{"x":1000.0}', b'["sample","change",{"x":1e3}]'),
    ],
)
def test_number_spelling_preserves_fractional_scale(
    raw: bytes, ordered: str, comparison: bytes
) -> None:
    args = prepare_arguments("sample", "change", raw)
    assert args.ordered == ordered, "the stored number preserves fractional scale"
    assert args.comparison == comparison, "equivalent spellings compare by value"


@pytest.mark.parametrize(
    "raw",
    [
        b'{"a":1,"\\u0061":2}',
        b'{"x":"\\ud800"}',
        b'{"x":"\xff"}',
        b'{"x":NaN}',
        b'{"x":1e400}',
        b'{"x":1e-400}',
        b'{"x":9007199254740993.0}',
        pytest.param(b'{"x":1000000000000000100.0}', id="rounded-integral-decimal"),
        pytest.param({"x": 1000000000000000100.0}, id="rounded-integral-float"),
        b'{"x":0.10000000000000001}',
        b'{"x":0e-100000000}',
        b'{"x":{"access_token":"example"}}',
        pytest.param({"x": [{"sessions_access_token": "example"}]}, id="nested-session-token-key"),
        pytest.param({"cache_access_token": "example"}, id="cache-access-token-key"),
        pytest.param({"x": "A\u034fB"}, id="invisible-joiner-value"),
        pytest.param({"pass\u034fword": "example"}, id="invisible-joiner-key"),
        pytest.param({"x": "A\ufe0f"}, id="invisible-variation-selector"),
        {"x": "\u0085"},
        {"\u202e": "x"},
        {"x[0]": "forged path"},
        {"x": "é" * 8001},
        {"x": ["雪" * 8000] * 7},
        b'{"x":' + b"[" * 9 + b"0" + b"]" * 9 + b"}",
        b" " * (128 * 1024) + b"{}",
        b'{"x":1}{}',
        b"[]",
        b"null",
        None,
        {"x": (1,)},
        {"x": Decimal("1.2")},
    ],
)
def test_refuses_unrepresentable_values(raw: object) -> None:
    with pytest.raises(ValueError):
        prepare_arguments("sample", "change", raw)


def _secret_word_spellings(word: str) -> set[str]:
    title = word.capitalize()
    return {
        word,
        word.upper(),
        f"service_{word}_value",
        f"service{title}Value",
        f"Service{title}Value",
        f"service-{word}-value",
        f"service.{word}.value",
        f"service {word} value",
        f"SERVICE_{word.upper()}_VALUE",
        f"service_{word}",
        f"{word}_value",
        f"service{title}",
        f"{title}Value",
        f"HTTP{title}",
        f"service2{title}",
        f"café{title}",
    }


# Only complete alphanumeric vocabulary entries supply words. The logging
# patterns also describe joined spellings and a plural suffix.
_SECRET_WORDS = {name for name in _SECRET_NAME_EXACT if name.isalnum() and len(name) > 1} | set(
    re.findall(r"[a-z]+", (_SECRET_NAME_STEMS + "|" + _SECRET_NAME_SUFFIXES).replace("[_-]?", ""))
)


@pytest.mark.parametrize(
    "key",
    sorted(
        _SECRET_NAME_EXACT
        | {
            key
            for word in _SECRET_WORDS
            for form in {word, word.removesuffix("s") + "s"}
            for key in _secret_word_spellings(form)
        }
    ),
)
@pytest.mark.parametrize("nested", [False, True], ids=["root", "nested"])
def test_secret_argument_names_are_refused(key: str, nested: bool) -> None:
    args = {key: "example"}
    with pytest.raises(ValueError, match="unsafe argument key"):
        prepare_arguments("sample", "change", {"outer": [args]} if nested else args)


@pytest.mark.parametrize(
    ("name", "refused"),
    [
        ("accessToken", True),  # Contains token.
        ("accesstoken", True),  # Contains token without a boundary.
        ("ACCESS_TOKEN", True),  # Contains token after lowercasing.
        ("clientSecret", True),  # Contains secret.
        ("clientsecret", True),  # Contains secret without a boundary.
        ("userPassword", True),  # Contains passw.
        ("passwd", True),  # Matches the exact denylist.
        ("passPhrase", True),  # Joins to passphrase.
        ("pass_phrase", True),  # Joins to passphrase.
        ("api_key", True),  # Joins to apikey.
        ("apiKey", True),  # Joins to apikey.
        ("x-api-key", True),  # Contains apikey.
        ("signingKey", True),  # Joins to signingkey.
        ("signingkey", True),  # Names a signing credential.
        ("privateKeyPem", True),  # Contains privatekey.
        ("SharedAccessSignature", True),  # Contains signature.
        ("sessionToken", True),  # Contains token.
        ("session_id", True),  # Session is a whole word.
        ("sessions_deleted", True),  # Sessions is a whole plural.
        ("auth", True),  # Matches the exact denylist.
        ("authToken", True),  # Contains token.
        ("oauth_code", True),  # Names an OAuth authorization code.
        ("author_name", False),  # Auth is only a prefix of author.
        ("authority", False),  # Auth is only a prefix.
        ("key", True),  # Matches the exact denylist.
        ("keys", True),  # Keys is a whole plural.
        ("key_name", True),  # Key is a whole word.
        ("sort_key", True),  # Key is a whole word.
        ("primaryKey", True),  # Camel case separates Key.
        ("idempotency_key", True),  # Key is a whole word.
        ("keyboard", False),  # Key is only a prefix.
        ("monkey", False),  # Key is only a suffix.
        ("k", True),  # Matches the entire name.
        ("top_k", False),  # k is only one part.
        ("ks", False),  # k has no plural rule.
        ("max_tokens", False),  # Named count.
        ("maxTokens", False),  # Same named count.
        ("cache_access_token", True),  # Contains token outside the count list.
        ("tokenizer", True),  # Contains token.
        ("token_count", True),  # Contains token outside the count list.
        ("secretary", True),  # Contains secret.
        ("design", False),  # Sig is inside a word.
        ("sig", True),  # Matches the exact denylist.
        ("signature_help", True),  # Contains signature.
        ("dsn", True),  # Dsn is a whole word.
        ("cookie_policy", True),  # Contains cookie.
        ("credentials_ref", True),  # Contains credential.
        ("bearer", True),  # Matches bearer.
        ("verifier", True),  # Matches verifier.
        ("code_verifier", True),  # Contains verifier.
        ("passwords", True),
        ("passwordless_login", True),
        ("pass-phrase", True),
        ("authtoken", True),
        ("refreshtoken", True),
        ("sessiontoken", True),
        ("accesskey", True),
        ("oauthState", True),
        ("authorName", False),
        ("k_folds", False),
        ("max-tokens", False),
        ("MAXTOKENS", False),
        ("cache_read_input_tokens", False),
        ("cacheReadInputTokens", False),
        ("CACHE_READ_INPUT_TOKENS", False),
        ("max_tokens_extra", True),
        ("max_to_kens", True),
    ],
)
def test_approval_argument_names(name: str, refused: bool) -> None:
    original = {name: "example"}
    if refused:
        with pytest.raises(ValueError, match="^unsafe argument key$"):
            prepare_arguments("sample", "change", original)
    else:
        assert strict_json(prepare_arguments("sample", "change", original).ordered) == original


@pytest.mark.parametrize("code", [*range(0x20), 0x7F], ids=lambda code: f"U+{code:04X}")
def test_argument_control_characters(code: int) -> None:
    char = chr(code)
    with pytest.raises(ValueError, match="unsafe argument text"):
        prepare_arguments("sample", "change", {f"a{char}b": "example"})
    if char in "\n\t\r":
        # CR is stored as LF after newline normalization, like CRLF.
        args = prepare_arguments("sample", "change", {"text": f"a{char}b"})
        assert strict_json(args.ordered) == {"text": "a\tb" if char == "\t" else "a\nb"}
    else:
        with pytest.raises(ValueError, match="unsafe argument text"):
            prepare_arguments("sample", "change", {"text": f"a{char}b"})


@pytest.mark.parametrize(
    "text",
    [
        "Thank you \u2764\ufe0f all",
        "\u26a1\ufe0f",
        "1\ufe0f\u20e3 first",
        "\U0001f469\u200d\U0001f4bb",
        "\U0001f469\U0001f3fd\u200d\u2695\ufe0f",
        "\U0001f468\u200d\U0001f469\u200d\U0001f467",
        "\U0001f3f3\ufe0f\u200d\U0001f308",
        "a\u00a0b\tc",
    ],
    ids=ascii,
)
def test_ordinary_emoji_and_spaces_stay_exact(text: str) -> None:
    assert strict_json(prepare_arguments("sample", "change", {"x": text}).ordered) == {"x": text}


@pytest.mark.parametrize(
    "text",
    [
        "a\u200db",
        "\u200d\U0001f469",
        "\U0001f469\u200d",
        "\U0001f469\u200da",
        "\U0001f469\u200d\u200d\U0001f4bb",
        "\u2764\ufe0f\ufe0f",
        "\u2764 \ufe0f",
        "1\ufe0f",
        "\U0001f469\u200b\U0001f4bb",
        "\u2764\ufe0f\u202e",
        "\U0001f3f4\U000e0061\U000e007f",
    ],
    ids=ascii,
)
def test_text_a_person_cannot_see_is_refused(text: str) -> None:
    for value in ({"x": text}, {text: "x"}):
        with pytest.raises(ValueError, match="unsafe argument"):
            prepare_arguments("sample", "change", value)


def test_native_values_and_unicode() -> None:
    args = prepare_arguments(
        "sample",
        "change",
        {"max_tokens": 2, "text": "e\u0301\r\n\t\u2028\u2029", "author_name": "example"},
    )
    assert (
        args.ordered
        == '{"max_tokens":2,"text":"e\u0301\\n\\t\\u2028\\u2029","author_name":"example"}'
    )
    assert strict_json(args.ordered) == {
        "max_tokens": 2,
        "text": "e\u0301\n\t\u2028\u2029",
        "author_name": "example",
    }
    assert prepare_arguments("sample", "change").ordered == "{}"
    for first, second in (
        (9007199254740992, 9007199254740993),
        (True, 1),
        (1, "1"),
        ("é", "e\u0301"),
        ([1, 2], [2, 1]),
    ):
        assert not prepare_arguments("sample", "change", {"x": first}).matches(
            prepare_arguments("sample", "change", {"x": second})
        )


def test_large_integer_stays_exact() -> None:
    args = prepare_arguments("sample", "change", b'{"x":1000000000000000100}')
    assert args.ordered == '{"x":1000000000000000100}'
    assert strict_json(args.ordered) == {"x": 1000000000000000100}
    assert args.matches(prepare_arguments("sample", "change", {"x": 1000000000000000100}))


def test_display_boundary_and_quoted_keys() -> None:
    value = "雪" * 8000
    args = prepare_arguments("sample", "change.v2", {'x."y"': value, "max_tokens": 2})
    assert args.ordered == '{"x.\\"y\\"":"' + value + '","max_tokens":2}'
    assert prepare_arguments("sample", "change.v2", args.ordered.encode()) == args


@pytest.mark.parametrize(("server", "tool"), [("Upper", "change"), ("sample", "*"), ("a\n", "b")])
def test_names_follow_registration_and_toolset(server: str, tool: str) -> None:
    with pytest.raises(ValueError):
        prepare_arguments(server, tool)


def test_decision_identity_preserves_unicode() -> None:
    tenant = uuid.UUID("12345678-1234-5678-9234-567812345678")
    run = run_id(tenant, "guild", "parent", "thread", "café")
    assert str(run) == "593019fe-5bd0-559e-8448-60eefc449b1c"
    decision = decision_id("session-é", "use-雪")
    assert decision == '["managed_agents","session-é","use-雪"]'
    assert str(proof_id(tenant, run, decision)) == "a747833f-4d69-57e1-84c4-6a16668d358c"


@pytest.mark.parametrize(
    ("declared", "overrides", "expected"),
    [
        ("write", {"reserved": False, "verified": False}, Decision.ORDINARY),
        ("read", {"verified": False}, Decision.REFUSE),
        ("file_edit", {}, Decision.REFUSE),
        (None, {}, Decision.UNDECLARED),
        (cast("ToolKind", "unknown"), {"automatic": False}, Decision.REFUSE),
        ("needs_a_person", {"denied": True, "explicit_ask": True}, Decision.REFUSE),
        ("write", {"read_only": True, "explicit_ask": True}, Decision.REFUSE),
        ("read", {"read_only": True, "attended_write": False}, Decision.READ),
        ("read", {"explicit_ask": True}, Decision.REFUSE),
        ("read", {"operator_write": True}, Decision.REFUSE),
        ("needs_a_person", {"attended_write": False}, Decision.REFUSE),
        ("needs_a_person", {}, Decision.ASK),
        ("write", {"explicit_ask": True}, Decision.ASK),
        ("write", {}, Decision.AUTOMATIC_UNAVAILABLE),
        ("write", {"automatic": False}, Decision.ASK),
    ],
)
def test_signed_policy_order(
    declared: ToolKind | None, overrides: dict[str, bool], expected: Decision
) -> None:
    facts = {
        "reserved": True,
        "verified": True,
        "denied": False,
        "read_only": False,
        "explicit_ask": False,
        "operator_write": False,
        "attended_write": True,
        "automatic": True,
    }
    assert decide(declared=declared, **(facts | overrides)) is expected
