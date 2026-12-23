from __future__ import annotations

import ast
import json
from collections.abc import Iterator
from pathlib import Path
from unittest.mock import patch

import daimon.adapters.mcp.door_write_protocol as protocol
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from daimon.core.door_arguments import prepare_arguments
from daimon.core.mcp_rpc import MAX_RESPONSE_BYTES
from daimon.core.stores.domain import ProofReceipt
from daimon.core.stores.write_proofs import Success, WriteResolution
from daimon.testing.source_scan import REPO_ROOT, sample_findings
from daimon_door import (
    CardWrite,
    Document,
    Door,
    Identity,
    LiveCaller,
    MemorySpentIds,
    Off,
    Person,
    Refused,
    digest,
    document_text,
    strict_json,
    write_result,
)

SERVER = "sample"
TOOL = "change"
JSON = "application/json"
SSE = "text/event-stream"
PREFIX = b'{"jsonrpc":"2.0","id":'
CALL = b',"method":"tools/call","params":'
PARAMS = b'{"name":"change"'
OK = b'{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"Added."}]}}'
ERROR = b'{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"refused"}}'
REFUSAL = ERROR.replace(b"-32000", b"-32602")
LOST = (WriteResolution.LOST, None)


def _refused(reason: str | None = None) -> tuple[WriteResolution, str | None]:
    return WriteResolution.REFUSED, reason


def _call(raw: bytes | None = None, *, request_id: bytes = b"1") -> bytes:
    arguments = b"" if raw is None else b',"arguments":' + raw
    return PREFIX + request_id + CALL + PARAMS + arguments + b"}}"


def _attempt(body: object, *, server: object = SERVER) -> object:
    try:
        return protocol.parse_write_request(server=server, body=body)
    except Exception as error:
        return error


def _parse(body: bytes, *, server: str = SERVER) -> protocol.WriteRequest:
    admitted = _attempt(body, server=server)
    assert type(admitted) is protocol.WriteRequest
    return admitted


def _invalid(body: object, *, server: object = SERVER) -> None:
    _ordinary_refusal(_attempt(body, server=server))


def _ordinary_refusal(error: object) -> None:
    assert type(error) is ValueError
    assert error.args == ("invalid write request",)
    assert error.__cause__ is None
    assert error.__context__ is None or error.__suppress_context__


def _early(body: object, *, server: object = SERVER) -> None:
    with patch.object(protocol, "prepare_arguments", wraps=prepare_arguments) as prepare:
        _invalid(body, server=server)
    prepare.assert_not_called()


def _before_scalars(body: bytes) -> None:
    with patch.object(protocol, "strict_json", wraps=strict_json) as read:
        _early(body)
    read.assert_not_called()


def _envelope(params: bytes, request_id: bytes = b"1") -> bytes:
    return PREFIX + request_id + CALL + params + b"}"


def _json(value: object) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()


def _result(value: object, *, request_id: int | str = 1) -> bytes:
    return _json({"jsonrpc": "2.0", "id": request_id, "result": value})


def _answer(
    body: bytes = OK,
    *,
    status: int = 200,
    media: str = JSON,
    session: bool = False,
    request_id: int | str = 1,
) -> protocol.WriteAnswer:
    try:
        answer = protocol.classify_write_response(
            request_id=request_id,
            status_code=status,
            content_type=media,
            mcp_session_id_present=session,
            body=body,
        )
    except Exception as error:
        answer = error
    assert type(answer) is tuple
    assert len(answer) == 2
    assert type(answer[0]) in (Success, WriteResolution)
    if type(answer[0]) is WriteResolution:
        assert answer[0] in (WriteResolution.REFUSED, WriteResolution.LOST)
        assert answer[1] is None or (isinstance(answer[1], str))
    return answer


def _before_json(body: bytes) -> None:
    with (
        patch.object(
            json.JSONDecoder,
            "raw_decode",
            autospec=True,
            side_effect=json.JSONDecoder.raw_decode,
        ) as decode,
        patch.object(protocol, "strict_json", wraps=strict_json) as read,
        patch.object(protocol, "prepare_arguments", wraps=prepare_arguments) as prepare,
    ):
        error = _attempt(body)
    decode.assert_not_called()
    read.assert_not_called()
    prepare.assert_not_called()
    _ordinary_refusal(error)


def _before_answer_json(body: bytes, *, media: str = JSON) -> None:
    with patch.object(protocol, "strict_json", wraps=strict_json) as read:
        answer = _answer(body, media=media)
    read.assert_not_called()
    assert answer == LOST


def test_write_request_passes_the_exact_argument_member_bytes() -> None:
    raw = (
        b'{ "b" : 20e-1 , "a" : [1.00, -0.00, {"note":"} \\"arguments\\" : {", "word":"\\u00e9"}] }'
    )

    for body in (
        (
            b' \n{"params":{"arg\\u0075ments" :\t'
            + raw
            + b' \r\n,"name":"change"},"method":"tools/call",'
            b'"id":"\xe9\x9b\xaa","jsonrpc":"2.0"}\t'
        ),
        (
            b'{"id":"\xe9\x9b\xaa","jsonrpc":"2.0","method":"tools/call",'
            b'"params":{"name":"change","arg\\u0075ments" :\n' + raw + b"\t}}"
        ),
    ):
        with patch.object(protocol, "prepare_arguments", wraps=prepare_arguments) as prepare:
            admitted = _parse(body)
        prepare.assert_called_once_with(SERVER, TOOL, raw)
        assert admitted.request_id == "雪"
        assert (admitted.server, admitted.tool) == (SERVER, TOOL)
        assert admitted.arguments == prepare_arguments(SERVER, TOOL, raw)
        assert admitted.arguments.ordered == (
            '{"b":2.0,"a":[1.00,-0.00,{"note":"} \\"arguments\\" : {","word":"é"}]}'
        )

    assert type(admitted).__dataclass_params__.frozen is True
    with pytest.raises(AttributeError):
        admitted.tool = "other"

    for server, tool in (
        ("7-sample", TOOL),
        (SERVER, "Change_2.v-1"),
        ("7" + "-a" * 31, "T_9." * 32),
    ):
        params = b'{"name":' + _json(tool) + b',"arguments":' + raw + b"}"
        with patch.object(protocol, "prepare_arguments", wraps=prepare_arguments) as prepare:
            admitted = _parse(_envelope(params), server=server)
        prepare.assert_called_once_with(server, tool, raw)
        assert (admitted.server, admitted.tool) == (server, tool)
        assert admitted.arguments == prepare_arguments(server, tool, raw)


def test_write_request_distinguishes_omission_empty_object_and_null() -> None:
    with patch.object(protocol, "prepare_arguments", wraps=prepare_arguments) as prepare:
        missing = _parse(_call())
    prepare.assert_called_once_with(SERVER, TOOL)

    with patch.object(protocol, "prepare_arguments", wraps=prepare_arguments) as prepare:
        present = _parse(_call(b"{ \n }"))
    prepare.assert_called_once_with(SERVER, TOOL, b"{ \n }")

    assert missing.arguments == present.arguments
    assert missing.arguments.ordered == "{}"
    _invalid(_call(b"null"))

    assert _parse(_envelope(b'{ "n\\u0061me" : "change" }')).arguments == missing.arguments
    for params in (
        b'{"arg\\u0075ments" : \nnull\t, "name":"change"}',
        b'{"name":"change", "arguments" : \r\nnull }',
        b'{"arguments":null,"n\\u0061me":"change"}',
    ):
        _early(_envelope(params))


def test_write_request_preserves_the_original_id_type() -> None:
    for raw_id, expected in (
        (b"0", 0),
        (b"-1", -1),
        (b"9007199254740993", 9007199254740993),
        (b'"9007199254740993"', "9007199254740993"),
        (b'""', ""),
        (b'"\\u0031"', "1"),
        (b'"\\ud83d\\ude00"', "😀"),
        (b"-0", 0),
    ):
        admitted = _parse(_call(b"{}", request_id=raw_id))
        assert type(admitted.request_id) is type(expected)
        assert admitted.request_id == expected

    digits = b"9" * 640
    for sign, expected in ((b"", 10**640 - 1), (b"-", 1 - 10**640)):
        admitted = _parse(_call(request_id=sign + digits))
        assert type(admitted.request_id) is int
        assert admitted.request_id == expected
        _before_json(_call(request_id=sign + digits + b"9"))

    quoted = b'"' + b"9" * 10_000 + b'"'
    assert _parse(_call(request_id=quoted)).request_id == "9" * 10_000


def test_write_request_refuses_every_other_envelope() -> None:
    base = _call()
    assert _parse(base).request_id == 1

    _early(b"\xff")
    _early(bytearray(base))
    _early(json.loads(base))
    _early(base, server=None)
    _early(base, server=7)
    _early(b"\xef\xbb\xbf" + base)
    _early(base.replace(b'"id":', b'"id":\x0b', 1))
    _early(b"[" + base[1:])
    _early(base.replace(b'"id":', b"id:", 1))
    _early(base.replace(b'"id":', b'"id"=', 1))
    _early(base.replace(b',"id":', b';"id":', 1))
    _early(base + b"x")
    for body in (
        b"",
        b" \t\r\n",
        b"null",
        b"[]",
        b"[" + base + b"]",
        b"1",
        base + base,
        base[:-1] + b",}",
        base.replace(b'"id":', b'"id"', 1),
        base[:-1],
        base.replace(b'"id":1,', b'"id":1 ', 1),
        base.replace(b'"change"', b'"\xc0\xaf"', 1),
    ):
        _early(body)

    root = json.loads(base)
    for key in ("jsonrpc", "id", "method", "params"):
        _before_scalars(_json({k: v for k, v in root.items() if k != key}))
    _before_scalars(_json({**root, "extra": 0}))

    for version in ("1.0", "2.1", 2.0, None):
        _early(_json({**root, "jsonrpc": version}))
    for method in ("ping", "tools/list", "initialize", "notifications/initialized", "other", 1):
        _early(_json({**root, "method": method}))
    for raw_id in (
        b"true",
        b"false",
        b"null",
        b"1.0",
        b"1e0",
        b"{}",
        b"[]",
        b"NaN",
        b"Infinity",
        b"-Infinity",
        b'"\\ud800"',
        b"9" * 10_000,
    ):
        _early(_call(request_id=raw_id))

    for params in (b"null", b"[]", b"0", b"{}", b'{"arguments":{}}'):
        _early(_envelope(params))
    _before_scalars(_envelope(b'{"name":"change","extra":0}'))
    for name in (None, True, 1):
        _early(_envelope(_json({"name": name})))
    for server in ("Upper", "", "-bad", "a" * 64):
        _invalid(base, server=server)
    for name in ("", " change", "change ", "*", "a/b", "a" * 129):
        _invalid(_envelope(_json({"name": name})))

    with patch.object(json.JSONDecoder, "raw_decode", side_effect=RecursionError) as decode:
        _early(base)
    decode.assert_called_once()

    for leaf in (b"0", b"true", b"null", b'""', b"[]", b"{}"):
        raw = b'{"x":' + b"[" * 7 + leaf + b"]" * 7 + b"}"
        assert _parse(_call(raw)).arguments.ordered == raw.decode()

    for leaf in (b"0", b"true", b"null", b'""', b"[]", b"{}"):
        raw = b'{"x":' + b"[" * 8 + leaf + b"]" * 8 + b"}"
        _before_json(_call(raw))

    objects = b'{"x":' * 8 + b"0" + b"}" * 8
    assert _parse(_call(objects)).arguments.ordered == objects.decode()
    _before_json(_call(b'{"x":' + objects + b"}"))

    mixed = b'{"x":' + b'[{"v":' * 3 + b"[0]" + b"}]" * 3 + b"}"
    assert _parse(_call(mixed)).arguments.ordered == mixed.decode()
    _before_json(_call(mixed.replace(b"[0]", b"[[0]]")))

    note = '雪"\\' + "[{" * 2048 + "}]"
    raw = _json({"note": note, "tail": "\\"})
    assert _parse(_call(raw)).arguments.ordered == raw.decode()

    deep = b'{"x":' + b"[" * 2048 + b"0" + b"]" * 2048 + b"}"
    _before_json(_call(deep))
    _before_json(_call(request_id=b"[" * 2048 + b"0" + b"]" * 2048))
    _before_json(base[:-1] + b',"extra":' + deep + b"}")


def test_write_request_refuses_duplicate_members_before_preparation() -> None:
    raw = b'{"rows":[{"x":1},{"x":2}]}'
    assert _parse(_call(raw)).arguments.ordered == raw.decode()
    base = _call(b"{}")
    for old, new in (
        (b'"id":1', b'"id":1,"\\u0069d":1'),
        (b'"jsonrpc":"2.0"', b'"jsonrpc":"1.0","jsonr\\u0070c":"2.0"'),
        (b'"method":"tools/call"', b'"method":null,"m\\u0065thod":"tools/call"'),
        (b'"params":', b'"params":null,"par\\u0061ms":'),
        (b'"name":"change"', b'"name":"change","n\\u0061me":"change"'),
        (b'"arguments":{}', b'"arguments":null,"arg\\u0075ments":{}'),
    ):
        assert base.count(old) == 1
        _before_scalars(base.replace(old, new, 1))

    for raw in (
        b'{"a":1,"\\u0061":2}',
        b'{"rows":[{"x":1,"x":1}]}',
        b'{"rows":[{"\\u0078":1,"x":2}]}',
    ):
        _before_scalars(_call(raw))


def test_write_request_drops_caller_metadata_and_refuses_other_extra_members() -> None:
    raw = b'{"rows":[{"_meta":{"x":1}}],"note":"daimon/arguments"}'
    assert _parse(_call(raw)).arguments.ordered == raw.decode()
    base = _call(b"{}")
    for key in (
        b'"_meta"',
        b'"\\u005fmeta"',
        b'"daimon/audience"',
        b'"daimon/arguments"',
        b'"aud_sha"',
    ):
        for value in (b"null", b"{}", b"false", b'"example"'):
            member = b"," + key + b":" + value
            _before_scalars(base[:-1] + member + b"}")
            with_meta = base[:-2] + member + b"}}"
            if key in (b'"_meta"', rb'"\u005fmeta"'):
                assert _parse(with_meta) == _parse(base)
            else:
                _before_scalars(with_meta)

    for member in (
        rb',"_meta":{},"\u005fmeta":{}',
        rb',"_meta":{"a":1,"\u0061":2}',
        b',"_meta":{"x":NaN}',
        b',"_meta":{"x":}',
    ):
        _before_scalars(base[:-2] + member + b"}}")


def test_write_request_applies_both_byte_bounds() -> None:
    base = _call(b"{}")
    at_limit = base + b" " * (MAX_RESPONSE_BYTES - len(base))
    assert _parse(at_limit).arguments.ordered == "{}"

    for oversized in (at_limit + b" ", b"\xff" + at_limit):
        with patch.object(protocol, "prepare_arguments", wraps=prepare_arguments) as prepare:
            error = _attempt(oversized)
        assert type(error) is protocol.WriteRequestTooLarge
        assert error.args == ("write request too large",)
        assert error.__cause__ is None
        prepare.assert_not_called()

    raw = b"{" + b" " * (128 * 1024 - 2) + b"}"
    assert _parse(_call(raw)).arguments.ordered == "{}"
    over = raw[:-1] + b" }"
    with patch.object(protocol, "prepare_arguments", wraps=prepare_arguments) as prepare:
        _invalid(_call(over))
    prepare.assert_called_once_with(SERVER, TOOL, over)

    base = _call(b"{}", request_id=_json("雪"))
    at_limit = base + b" " * (MAX_RESPONSE_BYTES - len(base))
    assert _parse(at_limit).request_id == "雪"
    assert type(_attempt(at_limit + b" ")) is protocol.WriteRequestTooLarge


def test_write_request_refuses_values_the_receiver_cannot_preserve() -> None:
    assert _parse(_call(b'{"x":0.1}')).arguments.ordered == '{"x":0.1}'

    for raw in (
        b"null",
        b"true",
        b"1",
        b'"object"',
        b"[]",
        b'{"x":NaN}',
        b'{"x":Infinity}',
        b'{"x":-Infinity}',
    ):
        _early(_call(raw))

    for raw in (
        b'{"x":1e400}',
        b'{"x":1e-400}',
        b'{"x":9007199254740993.0}',
        b'{"x":1000000000000000100.0}',
        b'{"x":0.10000000000000001}',
        b'{"x":0e-100000000}',
        b'{"x":"\\ud800"}',
        b'{"x":"\\u0000"}',
        b'{"access_token":"example"}',
        b'{"rows":[{"sessions_access_token":"example"}]}',
        b'{"x[0]":1}',
    ):
        _invalid(_call(raw))

    _invalid(_call(b'{"x":' + b"[" * 9 + b"0" + b"]" * 9 + b"}"))
    _invalid(_call(_json({"x": "a" * 8001})))
    aggregate = _json({"x": ["a" * 8000] * 7})
    assert 48_000 < len(aggregate) < 128 * 1024
    with pytest.raises(ValueError, match="^arguments exceed the display limit$"):
        prepare_arguments(SERVER, TOOL, aggregate)
    with patch.object(protocol, "prepare_arguments", wraps=prepare_arguments) as prepare:
        _invalid(_call(aggregate))
    prepare.assert_called_once_with(SERVER, TOOL, aggregate)
    _invalid(_call(b'{"x":' + b"9" * 10_000 + b"}"))

    digits = b"9" * 640
    for sign in (b"", b"-"):
        raw = b'{"rows":[{"n":' + sign + digits + b"}]}"
        assert _parse(_call(raw)).arguments.ordered == raw.decode()
        over = b'{"rows":[{"n":' + sign + digits + b"9}]}"
        _before_json(_call(over))

    quoted = _json({"n": "9" * 641})
    assert _parse(_call(quoted)).arguments.ordered == quoted.decode()


def test_write_request_keeps_numeric_types_order_and_comparison() -> None:
    args = _parse(_call(b'{"b":20e-1,"a":1.0,"z":-0.00}')).arguments
    assert args.ordered == '{"b":2.0,"a":1.0,"z":-0.00}'
    assert args.comparison == b'["sample","change",{"a":1e0,"b":2e0,"z":0}]'
    assert args.match_hash == "n5AJ0rQ52Pq7SO-Bu1_tx1ebm3MMuXND6-lkkGnWHzc"
    assert args.op == "P3zQpqO8HJ6k3VviMtsTV1JXVwtGNKLkXloWWv_hwZ8"

    reordered = _parse(_call(b'{"z":0,"a":1,"b":2}')).arguments
    assert args.matches(reordered)
    assert args.op != reordered.op

    for left, right in (
        (b'{"x":9007199254740992}', b'{"x":9007199254740993}'),
        (b'{"x":true}', b'{"x":1}'),
        (b'{"x":"1"}', b'{"x":1}'),
        (b'{"x":[1,2]}', b'{"x":[2,1]}'),
    ):
        assert not _parse(_call(left)).arguments.matches(_parse(_call(right)).arguments), (
            left,
            right,
        )
    assert _parse(_call(b'{"x":9007199254740992}')).arguments.ordered == '{"x":9007199254740992}'
    assert _parse(_call(b'{"x":9007199254740993}')).arguments.ordered == '{"x":9007199254740993}'
    assert _parse(_call(b'{"x":1.2300e-3}')).arguments.ordered == '{"x":0.0012300}'
    assert _parse(_call(b'{"x":[{},[]]}')).arguments.ordered == '{"x":[{},[]]}'
    assert _parse(_call(b'{"x":"a\\r\\nb\\rc"}')).arguments.ordered == '{"x":"a\\nb\\nc"}'
    composed = _parse(_call(b'{"x":"\\u00e9"}')).arguments
    decomposed = _parse(_call(b'{"x":"e\\u0301"}')).arguments
    assert composed.ordered == '{"x":"é"}'
    assert decomposed.ordered == '{"x":"e\u0301"}'
    assert not composed.matches(decomposed)

    assert _parse(_call(b'{"x":1e+00000001}')).arguments.ordered == '{"x":10.0}'
    for token in (b"0e9999999", b"0E-9999999"):
        raw = b'{"x":' + token + b"}"
        with patch.object(protocol, "prepare_arguments", wraps=prepare_arguments) as prepare:
            _invalid(_call(raw))
        prepare.assert_called_once_with(SERVER, TOOL, raw)

    for token in (b"0e10000000", b"0E-10000000", b"1e+00010000000"):
        _before_json(_call(b'{"x":' + token + b"}"))


def test_write_request_round_trips_through_the_public_receiver() -> None:
    raw = (
        b'{"n":9007199254740993,"parts":[1.00,{"v":true}],"edge":'
        + b"[" * 7
        + b"9" * 640
        + b"]" * 7
        + b"}"
    )
    admitted = _parse(_call(raw))
    args = admitted.arguments
    assert args.op == digest(f"{SERVER}\n{TOOL}\n{args.ordered}")

    def clock() -> float:
        return 100.0

    door = Door(
        SERVER,
        [Ed25519PrivateKey.generate().public_key()],
        workspace="chat:1",
        spent=MemorySpentIds(clock=clock),
        tools=((TOOL, "needs_a_person"),),
        clock=clock,
    )
    document = Document(
        SERVER,
        LiveCaller(Person("10000000-0000-4000-8000-000000000001")),
        CardWrite("20000000-0000-4000-8000-000000000002", args.op),
        Off(),
    )
    text = document_text(document)
    identity = Identity("request-1", "issuer", 200, digest(text))
    params = {
        "name": TOOL,
        "arguments": {"n": 0},
        "_meta": {"daimon/audience": text, "daimon/arguments": args.ordered},
    }
    call = door.call(identity, params)
    assert call.signed_arguments == args.ordered
    assert call.arguments == strict_json(args.ordered)
    assert call.arguments["n"] == 9007199254740993
    call.arguments["n"] = 0
    assert door.recheck(call, TOOL).arguments["n"] == 9007199254740993
    assert args.ordered == raw.decode()
    edge = door.recheck(call, TOOL).arguments["edge"]
    for _ in range(7):
        assert isinstance(edge, list) and len(edge) == 1
        edge = edge[0]
    assert type(edge) is int
    assert edge == 10**640 - 1

    changed = {**params, "_meta": {**params["_meta"], "daimon/arguments": args.ordered + " "}}
    with pytest.raises(Refused) as refused:
        door.call(identity, changed)
    assert refused.value.code == "different_call"


def test_write_answer_returns_the_existing_success_resolution() -> None:
    result = write_result("Added.")
    assert _answer(_result(result)) == (Success("Added."), result)

    without_flag = {key: value for key, value in result.items() if key != "isError"}
    assert _answer(_result(without_flag)) == (Success("Added."), without_flag)

    assert _answer(_result({"content": []})) == (Success(None), {"content": []})
    assert _answer(_result(write_result(""))) == (Success(""), write_result(""))

    two_texts = {"content": [{"type": "text", "text": "Record"}, {"type": "text", "text": "42"}]}
    assert _answer(_result(two_texts)) == (Success("Record\n42"), two_texts)


def test_write_answer_projects_public_content_and_removes_receiver_links() -> None:
    uri = "https://records.example/42"
    original = {
        "_meta": {"daimon/link": uri, "daimon/withheld": True, "other": "private"},
        "debug": "private",
        "content": [
            {"type": "text", "text": "Record 42", "_meta": {"x": "private"}},
            {"type": "resource_link", "name": "record", "uri": uri, "debug": "private"},
            {"type": "image", "data": "AA==", "mimeType": "image/png", "debug": "private"},
            {"type": "resource", "resource": {"uri": uri, "text": "private"}, "debug": "private"},
            {"type": "audio", "data": "AA==", "mimeType": "audio/wav", "debug": "private"},
        ],
        "structuredContent": {
            "id": 42,
            "rows": [{"value": 7, "_meta": {}, "daimon/link": "private"}],
        },
        "isError": False,
    }
    body = _result(original)

    expected = {
        "content": [
            {"type": "text", "text": "Record 42"},
            {"type": "image", "data": "AA==", "mimeType": "image/png"},
            {"type": "audio", "data": "AA==", "mimeType": "audio/wav"},
        ],
        "structuredContent": {"id": 42, "rows": [{"value": 7}]},
        "isError": False,
    }
    assert _answer(body) == (Success("Record 42"), expected)

    public = _json(_answer(body)[1])
    assert uri.encode() not in public
    assert b"private" not in public
    for block in (original["content"][3], original["content"][1]):
        assert _answer(_result({"content": [block]})) == (Success(None), {"content": []}), block
    ordinary = {"content": [{"type": "text", "text": uri}], "structuredContent": {"id": uri}}
    assert _answer(_result(ordinary)) == (Success(uri), ordinary)

    template = _result({"content": [], "structuredContent": {"x": 0}})
    for token, value in ((b"1e-300", 1e-300), (b"0e-400", 0.0), (b"-0.0", -0.0)):
        body = template.replace(b'"x":0', b'"x":' + token)
        assert _answer(body) == (Success(None), {"content": [], "structuredContent": {"x": value}})

    for token in (b"1e-400", b"-1E-400", b"0.0001e-9999"):
        body = template.replace(b'"x":0', b'"x":' + token)
        assert _answer(body) == LOST, token
        assert _answer(b"data: " + body + b"\n\n", media=SSE) == LOST, token


def test_write_answer_distinguishes_tool_failure_and_uncertainty() -> None:
    assert _answer(_result(write_result("Refused.", outcome="failed"))) == _refused("Refused.")
    assert _answer(_result(write_result("Sent.", outcome="unconfirmed"))) == (
        WriteResolution.LOST,
        "Sent.",
    )

    content = [{"type": "text", "text": "Added."}]
    with_link = {
        "content": content,
        "isError": True,
        "_meta": {"daimon/outcome": "unconfirmed", "daimon/link": "https://records.example/42"},
    }
    assert _answer(_result(with_link)) == (WriteResolution.LOST, "Added.")
    for marker in ("fine", "UNCONFIRMED"):
        result = {"content": content, "isError": True, "_meta": {"daimon/outcome": marker}}
        assert _answer(_result(result)) == _refused("Added."), marker
    assert _answer(_result({"content": content, "isError": True})) == _refused("Added.")
    for expected in ({"content": content, "isError": False}, {"content": content}):
        result = {**expected, "_meta": {"daimon/outcome": "unconfirmed"}}
        assert _answer(_result(result)) == (Success("Added."), expected), expected

    template = _result({"content": [], "isError": True, "_meta": {"n": 0}})
    for token in (b"0e9999999", b"0E-9999999"):
        body = template.replace(b'"n":0', b'"n":' + token)
        assert _answer(body) == _refused(), token
    for token in (b"0e10000000", b"0E-10000000"):
        body = template.replace(b'"n":0', b'"n":' + token)
        _before_answer_json(body)
        _before_answer_json(b"data: " + body + b"\n\n", media=SSE)


@pytest.mark.parametrize("effect", ["changed", "unchanged", "needs_input", "partial"])
def test_the_receiver_says_what_its_tool_did(effect: str) -> None:
    def stated(body: bytes, media: str = JSON) -> protocol.WriteEffect | None:
        _, claimed = protocol.classify_write_response_with_effect(
            request_id=1,
            status_code=200,
            content_type=media,
            mcp_session_id_present=False,
            body=body,
        )
        return claimed

    for wrong in (False, True):
        said = {"content": [], "isError": wrong, "_meta": {"daimon/effect": effect}}
        assert stated(_result(said)) == effect
        assert stated(b"data: " + _result(said) + b"\n\n", SSE) == effect
    for meta in ({}, {"daimon/effect": effect.upper()}, {"daimon/effect": [effect]}, None):
        assert stated(_result({"content": [], "_meta": meta})) is None
    assert stated(OK) is None
    assert stated(ERROR) is None
    assert stated(b"{") is None
    both = b'{"jsonrpc":"2.0","id":1,"error":{},"result":{"_meta":{"daimon/effect":"unchanged"}}}'
    assert stated(both) is None


def test_write_answer_keeps_only_the_public_rpc_refusal_message() -> None:
    assert _answer(ERROR) == LOST
    for code in (-32600, -32601, -32602):
        assert _answer(ERROR.replace(b"-32000", str(code).encode())) == _refused("refused")

    error = {"code": -32602, "message": "refused", "data": {"x": 1}, "_meta": {"x": "private"}}
    root = {"jsonrpc": "2.0", "id": 1, "error": error}
    assert _answer(_json(root)) == _refused("refused")
    assert _answer(ERROR.replace(b"-32000", b"-0")) == LOST
    for bad in (
        {"message": "refused"},
        {**error, "code": True},
        {**error, "code": 1.0},
        {**error, "code": "1"},
        {"code": -32000},
        {**error, "message": None},
        {**error, "message": 1},
        1,
    ):
        assert _answer(_json({**root, "error": bad})) == LOST, bad
    assert _answer(_json({**root, "id": 2})) == LOST

    digits = b"9" * 640
    for sign in (b"", b"-"):
        code = sign + digits
        assert _answer(ERROR.replace(b"-32000", code)) == LOST
        over = ERROR.replace(b"-32000", code + b"9")
        _before_answer_json(over)
        _before_answer_json(b"data: " + over + b"\n\n", media=SSE)

    template = _result({"content": [], "structuredContent": {"n": 0}})
    _before_answer_json(template.replace(b'"n":0', b'"n":' + digits + b"9"))
    _before_answer_json(OK.replace(b'"id":1', b'"id":' + digits + b"9"))


def test_write_answer_limits_definitive_http_refusal_to_the_original_shape() -> None:
    assert _answer(b"{}", status=403) == _refused()

    for body in (b"", b" {", b" {}", b"{ }", b"{}\n", b"null", b'{"error":1}', ERROR, OK):
        assert _answer(body, status=403) == LOST, body
    for media in ("", "text/plain", SSE, "application/json; charset=utf-8"):
        assert _answer(b"{}", status=403, media=media) == LOST, media
    assert _answer(b"{}", status=403, session=True) == LOST
    for original in (True, 1.0, None, [], {}):
        assert _answer(b"{}", status=403, request_id=original) == LOST, original
    assert _answer(b"{}", status=403, request_id="\ud800") == LOST
    assert _answer(b"{}", status=403, request_id=10**10000) == LOST
    for original in (10**640 - 1, 1 - 10**640):
        assert _answer(b"{}", status=403, request_id=original) == _refused()
        body = _result({"content": []}, request_id=original)
        assert _answer(body, request_id=original) == (Success(None), {"content": []})
    for original in (10**640, -(10**640)):
        assert _answer(b"{}", status=403, request_id=original) == LOST
    assert _answer(b"{}", status=403, request_id="9" * 10_000) == _refused()


def test_write_answer_rejects_unexpected_http_and_session_evidence() -> None:
    assert _answer() == (Success("Added."), {"content": [{"type": "text", "text": "Added."}]})

    for status in (101, 201, 202, 204, 301, 302, 307, 308, 400, 401, 404, 409, 429, 500, 502, 503):
        assert _answer(OK, status=status) == LOST, status
        assert _answer(b"{}", status=status) == LOST, status
    for media in ("", "application/problem+json", "text/plain", "application/json; charset=utf-8"):
        assert _answer(OK, media=media) == LOST, media
    assert _answer(OK, session=True) == LOST
    assert _answer(ERROR, session=True) == LOST
    assert _answer(OK, status=True) == LOST
    assert _answer(OK, status=200.0) == LOST
    assert _answer(OK, session=0) == LOST
    assert _answer(bytearray(OK)) == LOST
    assert _answer(OK, media=None) == LOST

    class Media(str):
        pass

    class Entity(bytes):
        pass

    assert _answer(OK, media=Media(JSON)) == LOST
    assert _answer(Entity(OK)) == LOST


def test_write_answer_bounds_the_complete_entity_before_interpretation() -> None:
    at_limit = OK + b" " * (MAX_RESPONSE_BYTES - len(OK))
    assert _answer(at_limit)[0] == Success("Added.")
    assert _answer(at_limit + b" ") == LOST

    snow = _result(write_result("雪"))
    padded = snow + b" " * (MAX_RESPONSE_BYTES - len(snow))
    assert _answer(padded) == (Success("雪"), write_result("雪"))
    assert _answer(padded + b" ") == LOST

    frame = b"data: " + OK + b"\n\n"
    event = b":" + b"a" * (MAX_RESPONSE_BYTES - len(frame) - 2) + b"\n" + frame
    assert len(event) == MAX_RESPONSE_BYTES
    assert _answer(event, media=SSE) == _answer(OK)
    assert _answer(b":" + event, media=SSE) == LOST

    error = REFUSAL + b" " * (MAX_RESPONSE_BYTES - len(REFUSAL))
    assert _answer(error) == _refused("refused")
    assert _answer(error + b" ") == LOST


def test_write_answer_correlates_exact_id_type_and_value() -> None:
    for original in (1, "1", 0, "", -1, 9007199254740993, "雪"):
        body = _result({"content": []}, request_id=original)
        assert _answer(body, request_id=original) == (Success(None), {"content": []}), original
    assert _answer(OK.replace(b'"id":1', b'"id":-0'), request_id=0)[0] == Success("Added.")

    for original, returned in (
        (1, "1"),
        ("1", 1),
        (1, True),
        (1, 1.0),
        (0, False),
        (1, 2),
        (9007199254740993, 9007199254740992),
        ("雪", "雪 "),
    ):
        for member in (
            {"result": {"content": []}},
            {"error": {"code": -32000, "message": "refused"}},
        ):
            body = _json({"jsonrpc": "2.0", "id": returned, **member})
            assert _answer(body, request_id=original) == LOST, (original, body)

    assert _answer(OK.replace(b'"id":1,', b"")) == LOST
    assert _answer(OK.replace(b'"id":1', b'"id":null')) == LOST
    for original in (True, 1.0, "\ud800"):
        assert _answer(OK, request_id=original) == LOST, original
    assert _answer(OK.replace(b'"id":1', b'"\\u0069d":1'))[0] == Success("Added.")


def test_write_answer_refuses_malformed_envelopes_and_public_results() -> None:
    assert _answer(OK)[0] == Success("Added.")

    empty = {"content": []}
    root = {"jsonrpc": "2.0", "id": 1, "result": empty}
    rpc_error = {"code": -32000, "message": "refused"}
    for body in (
        b"",
        b"\xff",
        b"\xef\xbb\xbf" + OK,
        b"{",
        OK + OK,
        b"null",
        b"1",
        b"[" + OK + b"]",
        OK.replace(b'"id":1', b'"id":1,"\\u0069d":1'),
        OK.replace(b'"content":', b'"content":[],"cont\\u0065nt":'),
        _result({"content": [], "_meta": {"a": 1}}).replace(b'"a":1', b'"a":1,"\\u0061":2'),
        OK.replace(b'"text":"Added."', b'"text":"Added.","t\\u0065xt":"Added."'),
        _result({"content": [], "structuredContent": {"a": 1}}).replace(
            b'"a":1', b'"a":1,"\\u0061":2'
        ),
        _json({"id": 1, "result": empty}),
        _json({**root, "jsonrpc": "1.0"}),
        _json({**root, "extra": 0}),
        _json({**root, "error": rpc_error}),
        _json({"jsonrpc": "2.0", "id": 1}),
    ):
        assert _answer(body) == LOST, body

    for result in (None, 1, [], {}, {"content": None}):
        assert _answer(_result(result)) == LOST, result

    uri = "https://records.example/42"
    for block in (
        None,
        {"type": "other"},
        {"type": "text"},
        {"type": "text", "text": 1},
        {"type": "image", "data": 1, "mimeType": "image/png"},
        {"type": "audio", "data": "AA==", "mimeType": None},
        {"type": "resource", "resource": {"uri": uri}},
        {"type": "resource", "resource": {"uri": uri, "text": "a", "blob": "AA=="}},
        {"type": "resource_link", "name": "record"},
        {"type": "resource_link", "name": "record", "uri": uri, "size": True},
        {"type": "resource_link", "name": "record", "uri": uri, "size": -1},
    ):
        assert _answer(_result({"content": [block]})) == LOST, block

    for structured in (None, [], 1):
        assert _answer(_result({**empty, "structuredContent": structured})) == LOST, structured
    for flag in (0, 1, "false", None):
        assert _answer(_result({**empty, "isError": flag})) == LOST, flag
    for metadata in (None, "private", []):
        assert _answer(_result({**empty, "_meta": metadata})) == LOST, metadata

    marked = {"isError": True, "content": None, "_meta": {"daimon/outcome": "unconfirmed"}}
    assert _answer(_result(marked)) == LOST
    assert _answer(_result({"isError": True, "content": None})) == LOST

    for token in (b"NaN", b"Infinity", b"-Infinity", b"1e400", b'"\\ud800"'):
        body = _result({"content": [], "structuredContent": {"x": 0}})
        assert _answer(body.replace(b'"x":0', b'"x":' + token)) == LOST, token
    template = _result({"content": [], "structuredContent": {"x": 0}})
    for leaf in (b"0", b"[]", b"{}"):
        value = b"[" * 7 + leaf + b"]" * 7
        body = template.replace(b'"x":0', b'"x":' + value)
        expected = (Success(None), {"content": [], "structuredContent": {"x": json.loads(value)}})
        assert _answer(body) == expected
        assert _answer(b"data: " + body + b"\n\n", media=SSE) == expected

    for count in (8, 2048):
        value = b"[" * count + b"0" + b"]" * count
        body = template.replace(b'"x":0', b'"x":' + value)
        _before_answer_json(body)
        _before_answer_json(b"data: " + body + b"\n\n", media=SSE)

    data = b"[" * 9 + b"0" + b"]" * 9
    refusal = ERROR[:-2] + b',"data":' + data + b"}}"
    _before_answer_json(refusal)
    _before_answer_json(b"data: " + refusal + b"\n\n", media=SSE)

    note = '雪"\\' + "[{" * 2048 + "}]"
    result = {"content": [], "structuredContent": {"note": note, "tail": "\\"}}
    assert _answer(_result(result)) == (Success(None), result)

    for projected in (
        None,
        {"result": None},
        {"result": {"content": None}},
        {"result": {"content": [None]}},
        {"result": {"content": [{"type": "text", "text": None}]}},
    ):
        with patch.object(protocol, "public_door_answer", return_value=projected) as project:
            assert _answer(OK) == LOST, projected
        project.assert_called_once()


def test_write_answer_accepts_one_complete_event_stream_answer() -> None:
    expected = (Success("Added."), {"content": [{"type": "text", "text": "Added."}]})
    for form in (
        b"data: " + OK + b"\n\n",
        b": keepalive\r\n\r\ndata: " + OK + b"\r\n\r\n",
        b"data:" + OK + b"\r\r",
    ):
        assert _answer(form, media=SSE) == expected, form
    multiline = (
        b'event: message\ndata: {"jsonrpc":"2.0",\ndata: "id":1,"result":{"content":[]}}\n\n'
    )
    assert _answer(multiline, media=SSE) == (Success(None), {"content": []})

    crlf = (
        b'event: message\r\ndata: {"jsonrpc":"2.0",\r\n'
        b'data: "id":1,"result":{"content":[]}}\r\n\r\n'
    )
    assert _answer(crlf, media=SSE) == (Success(None), {"content": []})

    frame = b"data: " + OK + b"\n\n"
    assert _answer(b": before\n" + frame + b": after\n\n", media=SSE) == expected
    assert _answer(b"id: 7\nretry: 0\nevent: message\n" + frame, media=SSE) == expected
    assert _answer(b"data: " + OK + b"\nevent:message\n\n", media=SSE) == expected
    assert _answer(b"data: " + REFUSAL + b"\n\n", media=SSE) == _refused("refused")
    assert _answer(b"data: " + ERROR + b"\n\n", media=SSE) == LOST
    marked = _result(write_result("Sent.", outcome="unconfirmed"))
    assert _answer(b"data: " + marked + b"\n\n", media=SSE) == (WriteResolution.LOST, "Sent.")


def test_write_answer_requires_exactly_one_finished_event() -> None:
    data = b"data: " + OK
    frame = data + b"\n\n"
    error_frame = b"data: " + ERROR + b"\n\n"
    assert _answer(frame, media=SSE)[0] == Success("Added.")

    for bad in (
        frame + error_frame,
        frame + b": keepalive\n",
        frame + b": keepalive",
        b"",
        b": only\n\n",
        b"data:\n\n",
        data,
        data + b"\n",
        frame + b"data: " + ERROR,
        frame + b"data: " + ERROR + b"\n",
        b"data:\n\n" + frame,
        frame + b"data:\n\n",
        b"data\n\n" + frame,
        frame + b"data\n\n",
        b"data\n" + frame,
        frame + b"GARBAGE\n\n",
        frame + ERROR + b"\n\n",
        b"unknown: x\n" + frame,
        b"event: error\n" + frame,
        b"event: endpoint\n" + frame,
        b"event:\n" + frame,
        b"event: message\nevent: message\n" + frame,
        b"id: 1\nid: 2\n" + frame,
        b"retry: 1\nretry: 2\n" + frame,
        b"event: message\n\n" + frame,
        frame + b"id: 1\n\n",
        b"id: a\0b\n" + frame,
        b"retry: -1\n" + frame,
        b"retry:\n" + frame,
        "retry: ١\n".encode() + frame,
        b"\xef\xbb\xbf" + frame,
        b"\xef\xbb\xbf: comment\n" + frame,
        OK + b"\n\n",
        frame.replace(b"Added.", b"Add\ndata: ed."),
        b"data: {\ndata: ]\n\n",
        b":\xff\n" + frame,
    ):
        assert _answer(bad, media=SSE) == LOST, bad

    for bad in (
        b"data\n\n" + error_frame,
        error_frame + OK + b"\n\n",
        b"event: error\n" + error_frame,
    ):
        assert _answer(bad, media=SSE) == LOST, bad


def test_write_answer_validates_the_complete_storable_receipt() -> None:
    text = 'Added "42".\n雪'
    resolution, result = _answer(_result(write_result(text)))
    assert resolution == Success(text)
    assert result == write_result(text)
    assert ProofReceipt(text=text).model_dump() == {"text": text}
    assert _answer(_result(write_result("a\0b"))) == LOST

    overhead = len(_result(write_result("")))
    repeats, remainder = divmod(MAX_RESPONSE_BYTES - overhead, 5)
    long_text = '"雪' * repeats + "a" * remainder
    body = _result(write_result(long_text))
    assert len(body) == MAX_RESPONSE_BYTES
    assert _answer(body) == (Success(long_text), write_result(long_text))
    assert ProofReceipt(text=long_text).text == long_text

    with patch.object(protocol, "ProofReceipt", side_effect=ValueError("rejected")) as receipt:
        assert _answer(OK) == LOST
    receipt.assert_called_once_with(text="Added.")

    with patch.object(protocol, "ProofReceipt", side_effect=ValueError("rejected")) as receipt:
        assert _answer(_result({"content": []})) == LOST
    receipt.assert_called_once_with()


def test_write_answer_matches_every_frozen_receiver_outcome() -> None:
    fixture = REPO_ROOT / "packages/testing/daimon/testing/door_fixtures/card/result-link.json"
    cases = json.loads(fixture.read_text(encoding="utf-8"))["cases"]
    assert len(cases) == 12

    assert cases[0]["card_moves_to"] == "done"
    counts = {"done": 0, "failed": 0, "unconfirmed": 0}
    for case in cases:
        resolution, result = _answer(case["body"].encode(), status=case["http_status"])
        if case["case"] == "a JSON-RPC error":
            # The frozen receiver fixture predates post-send error classification.
            assert json.loads(case["body"])["error"]["code"] == -32000
            assert (resolution, result) == LOST
            counts["unconfirmed"] += 1
            continue
        match case["card_moves_to"]:
            case "done":
                assert resolution == Success("Added."), case["case"]
                assert result == {"content": [{"type": "text", "text": "Added."}]}
            case "failed":
                response = json.loads(case["body"])
                if "error" in response:
                    expected_reason = response["error"]["message"]
                elif "result" in response:
                    expected_reason = "Added."
                else:
                    expected_reason = None
                assert (resolution, result) == _refused(expected_reason), case["case"]
            case "unconfirmed":
                words = "Added." if '"result"' in case["body"] else None
                assert (resolution, result) == (WriteResolution.LOST, words), case["case"]
            case _:
                pytest.fail("unrecognized receiver outcome")
        counts[case["card_moves_to"]] += 1
    assert counts == {"done": 5, "failed": 3, "unconfirmed": 4}

    answer = b'{"jsonrpc":"2.0","id":9,"result":{"content":[]}}'
    stream = b'data: {"jsonrpc":"2.0","id":9,"result":{"content":[]}}\n\n'
    success = (Success(None), {"content": []})
    vectors = (
        ((200, JSON, False, answer), success),
        ((200, SSE, False, stream), success),
        ((200, JSON, True, answer), LOST),
        ((200, "", False, b""), LOST),
        ((200, "application/octet-stream", False, b"\xff\x00"), LOST),
        ((403, JSON, False, b"{}"), _refused()),
        ((502, JSON, False, b"{}"), LOST),
        ((307, "", False, b""), LOST),
        ((204, "", False, b""), LOST),
    )
    for (status, media, session, body), expected in vectors:
        assert (
            _answer(body, status=status, media=media, session=session, request_id=9) == expected
        ), (status, media, session, body)

    mismatch = b'{"jsonrpc":"2.0","id":"1","result":{"content":[]}}'
    assert _answer(mismatch, request_id=1) == LOST


_LEAF = "door_write_protocol"
_MODULE = f"daimon.adapters.mcp.{_LEAF}"


def _protocol_references(tree: ast.Module) -> Iterator[int]:
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            if any(_LEAF in alias.name.split(".") for alias in node.names):
                yield node.lineno
        elif isinstance(node, ast.ImportFrom):
            if _LEAF in (node.module or "").split(".") or any(
                alias.name == _LEAF for alias in node.names
            ):
                yield node.lineno
        elif (
            isinstance(node, ast.Attribute)
            and node.attr == _LEAF
            or (
                isinstance(node, ast.Constant)
                and isinstance(node.value, str)
                and _LEAF in node.value.split(".")
            )
        ):
            yield node.lineno


def _product_sources() -> Iterator[Path]:
    for top in ("packages", "apps", "scripts", "plugin"):
        for path in (REPO_ROOT / top).rglob("*.py"):
            relative = path.relative_to(REPO_ROOT)
            if "tests" in relative.parts or "testing" in relative.parts:
                continue
            yield path


def test_write_protocol_import_scan_recognizes_every_spelling() -> None:
    positive = (
        f"import {_MODULE}",
        f"import {_MODULE} as p",
        f"from {_MODULE} import parse_write_request",
        f"from {_MODULE} import *",
        "from daimon.adapters.mcp import door_write_protocol as p",
        "from . import door_write_protocol",
        "from .door_write_protocol import classify_write_response as classify",
        "def later():\n    from . import door_write_protocol",
        f'import_module("{_MODULE}")',
        f'__import__("{_MODULE}")',
        'import_module(".door_write_protocol", package=package)',
        "adapter.door_write_protocol.parse_write_request()",
    )
    for source in positive:
        assert sample_findings(_protocol_references, source), source

    for source in (
        "from . import door_transport",
        "from . import door_write_transport",
        "from . import personal_protocol",
        "def parse_write_request(): pass",
        "# door_write_protocol",
    ):
        assert sample_findings(_protocol_references, source) == []


def test_write_protocol_has_only_the_approved_send_importer() -> None:
    source = Path(protocol.__file__).resolve()
    files = set(_product_sources())
    assert source in files
    assert source.with_name("door_relay.py") in files
    assert source.with_name("door_transport.py") in files
    assert source.with_name("server.py") in files
    assert (REPO_ROOT / "packages/core/daimon/core/door_arguments.py") in files

    importers: list[tuple[str, int]] = []
    for path in sorted(files - {source}):
        text = path.read_text(encoding="utf-8")
        if _LEAF not in text:
            continue
        for line in _protocol_references(ast.parse(text, filename=str(path))):
            importers.append((path.relative_to(REPO_ROOT).as_posix(), line))
    adapter = "packages/adapters/mcp/daimon/adapters/mcp"
    assert {path for path, _ in importers} == {
        f"{adapter}/door_send.py",
        f"{adapter}/company_data_changes.py",
    }
