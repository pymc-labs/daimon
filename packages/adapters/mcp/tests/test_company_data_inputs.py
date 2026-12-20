import pytest
from daimon.core.company_data import CompanyCheck
from fastmcp import Context
from fastmcp.tools import Tool
from pydantic import ValidationError


def test_company_check_input_has_only_workspace_and_server() -> None:
    async def list_company_data(ctx: Context) -> str: ...

    async def check_company_data(
        ctx: Context,
        workspace_id: str,
        server: str,
    ) -> str: ...

    assert Tool.from_function(list_company_data).parameters == {
        "additionalProperties": False,
        "properties": {},
        "type": "object",
    }, "the list tool has no input"
    assert Tool.from_function(check_company_data).parameters == {
        "additionalProperties": False,
        "properties": {"workspace_id": {"type": "string"}, "server": {"type": "string"}},
        "required": ["workspace_id", "server"],
        "type": "object",
    }, "the client must supply just the workspace ID and server name"

    valid = {"workspace_id": "19", "server": "a" * 63}
    assert CompanyCheck.model_validate(valid).model_dump() == valid, (
        "the longest canonical server name must be accepted unchanged"
    )
    for overrides in (
        {"workspace_id": "0"},
        {"workspace_id": "019"},
        {"workspace_id": "T19"},
        {"workspace_id": "١٩"},
        {"workspace_id": "+19"},
        {"workspace_id": "-19"},
        {"workspace_id": " 19 "},
        {"workspace_id": "19%2F2"},
        {"workspace_id": "https://example.test/19"},
        {"workspace_id": 19},
        {"workspace_id": b"19"},
        {"server": " records "},
        {"server": "https://example.test/records"},
        {"server": "records%2Fother"},
        {"server": "-records"},
        {"server": "Records"},
        {"server": ""},
        {"server": "a" * 64},
        {"server": 19},
        {"server": b"records"},
        {"url": "https://example.test/records"},
        {"agent_id": "agent-1"},
        {"platform": "other"},
        {"account": "user-1"},
        {"space": "space-1"},
        {"cursor": "page-1"},
        {"credential": "example-secret"},
        {"entrance": "key"},
    ):
        with pytest.raises(ValidationError) as error:
            CompanyCheck.model_validate(valid | overrides)
        assert error.value.errors()[0]["loc"] == (next(iter(overrides)),), (
            f"reject the invalid check field in {overrides!r}"
        )
