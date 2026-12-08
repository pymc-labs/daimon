"""The store at its narrowest: one record kind, one write entry, one read entry.

Writes go through ``write_record`` as the store's login, under the write group's row rule
for the workspace the transaction names. Reads go through ``open_read``, which writes the
transaction's read context and switches to the read role, so Postgres itself hides every
row whose access expression the context does not list.

Main's tables that a read's rules need are read through views in `data` (``MAIN_VIEWS``),
each named on its own and showing only the columns those rules read, for the workspace the
transaction names. They stop a query that forgot its filter; they are not a wall against a
process that holds the store's login, which can name any workspace.
"""

from daimon.data.store.install import DataLoginError, check_data_login
from daimon.data.store.read import (
    CHUNKS_VIEW,
    MAIN_VIEWS,
    RECORDS_VIEW,
    Epochs,
    StaleRead,
    Visible,
    current_epochs,
    open_read,
    stale_reads,
    visible_to,
)
from daimon.data.store.roles import reader_role, use_role_prefix
from daimon.data.store.write import (
    CHAT_WINDOW,
    Publication,
    RecordIn,
    RecordKind,
    SourceStatus,
    StoreRefused,
    content_epoch,
    intern,
    write_record,
)

__all__ = [
    "CHAT_WINDOW",
    "CHUNKS_VIEW",
    "MAIN_VIEWS",
    "RECORDS_VIEW",
    "DataLoginError",
    "Epochs",
    "Publication",
    "RecordIn",
    "RecordKind",
    "SourceStatus",
    "StaleRead",
    "StoreRefused",
    "Visible",
    "check_data_login",
    "content_epoch",
    "current_epochs",
    "intern",
    "open_read",
    "reader_role",
    "stale_reads",
    "use_role_prefix",
    "visible_to",
    "write_record",
]
