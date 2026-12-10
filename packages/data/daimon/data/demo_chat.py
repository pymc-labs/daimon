"""Server history's switch as the copy and the chat process's mark writer read it: in the statement
that takes a lease, fences a write, draws a token or writes a mark, from the store's view of
main's feature rows, by main's own rule. Outside `daimon.data.copy`, whose package loads the
rate budgets, so the chat process can import it through `daimon.data.marks`.
"""

from __future__ import annotations

from typing import Final

from daimon.core.config import Settings
from daimon.core.features.narrow import NarrowFeatureRow, resolve_narrow
from daimon.core.features.registry import FEATURES
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.ids import TenantId
from pydantic import BaseModel, ConfigDict, TypeAdapter

#: Server history's feature key.
DEMO_CHAT: Final = "server_history"
#: Server history's workspace row, as the store's view of main's features shows it: read in the
#: statement that takes the lease, fences a write or draws a token.
DEMO_CHAT_ROWS: Final = (
    "(SELECT coalesce(json_agg(json_build_object('key', f.key, 'value', f.value, "
    "'locked', f.locked)), '[]'::json)::text FROM data.ws_feature_values f "
    f"WHERE f.key = '{DEMO_CHAT}' AND f.tier = 'workspace')"
)


class _DemoChatRow(BaseModel):
    model_config = ConfigDict(frozen=True)

    key: str
    value: str
    locked: bool


_DEMO_CHAT_JSON: TypeAdapter[list[_DemoChatRow]] = TypeAdapter(list[_DemoChatRow])


def demo_chat_on(settings: Settings, tenant: TenantId, rows_json: str) -> bool:
    """Server history in the workspace, from its row as `DEMO_CHAT_ROWS` reads it and the
    deployment's settings, by main's own rule (`resolve_narrow`)."""
    rows = [
        NarrowFeatureRow(r.key, r.value, r.locked) for r in _DEMO_CHAT_JSON.validate_json(rows_json)
    ]
    place = FeaturePlace(tenant, "discord")
    return resolve_narrow(FEATURES[DEMO_CHAT], settings, place, rows).on
