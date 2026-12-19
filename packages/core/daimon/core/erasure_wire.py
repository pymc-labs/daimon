from __future__ import annotations

import json
from typing import Literal, cast
from uuid import NAMESPACE_URL, UUID, uuid5

from daimon_door import strict_json

Op = Literal["preview", "erase"]


def erasure_request_id(
    *,
    account_id: UUID,
    workspace: str,
    server: str,
    issuer: str,
    origin: str,
) -> UUID:
    if not isinstance(cast("object", account_id), UUID) or any(
        type(value) is not str or not value or value != value.strip()
        for value in (workspace, server, issuer, origin)
    ):
        raise ValueError("Invalid erasure identity.")

    name = json.dumps(
        [
            "daimon-erasure-v1",
            str(account_id),
            workspace,
            server,
            issuer,
            origin,
        ],
        separators=(",", ":"),
        ensure_ascii=True,
    )
    return uuid5(NAMESPACE_URL, name)


def erasure_body(
    op: Op,
    *,
    account_id: UUID,
    workspace: str,
    server: str,
    issuer: str,
    origin: str,
) -> bytes:
    if op not in ("preview", "erase"):
        raise ValueError("Invalid erasure request.")

    request_id = erasure_request_id(
        account_id=account_id,
        workspace=workspace,
        server=server,
        issuer=issuer,
        origin=origin,
    )
    return json.dumps(
        {
            "v": 1,
            "op": op,
            "request_id": str(request_id),
            "person": {
                "account_id": str(account_id),
                "chat_users": [],
                "emails": [],
                "github_ids": [],
            },
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def check_erasure_answer(body: bytes, *, op: Op) -> None:
    data = strict_json(body.decode("utf-8"))
    if (
        op not in ("preview", "erase")
        or not isinstance(data, dict)
        or set(data) != {"v", "op", "erased", "counts"}
        or type(data["v"]) is not int
        or data["v"] != 1
        or data["op"] != op
        or data["erased"] is not (op == "erase")
        or not isinstance(counts := data["counts"], dict)
        or len(counts) > 64
        or any(type(n) is not int or n < 0 for n in counts.values())
    ):
        raise ValueError("Invalid erasure answer.")
