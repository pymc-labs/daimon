"""The store at its narrowest: one record kind, one write entry, one read entry.

Writes go through ``write_record`` as the store's login, under the write group's row rule
for the workspace the transaction names. Reads go through ``open_read``, which writes the
transaction's read context and switches to the read role, so Postgres itself hides every
row whose access expression the context does not list.

A search ranks only what a read would show: ``rank_text`` by words, and ``rank_vectors`` by
meaning where the migrate step added it (``install_optional``, ``has_vector_search``), each in a
transaction whose read context is open. Embeddings are written after a record is stored
(``embed_pending``).

Each call of a Demo chat tool leaves one read receipt (``CallReceipt``): a read writes it in
its own transaction, after its rows and before its commit (``write_read_receipt``,
``commit_with_receipt``), so nothing read is released without it.

Main's tables that a read's rules need are read through views in `data` (``MAIN_VIEWS``),
each named on its own and showing only the columns those rules read, for the workspace the
transaction names. They stop a query that forgot its filter; they are not a wall against a
process that holds the store's login, which can name any workspace.
"""

from daimon.data.store.embeddings import embed_pending
from daimon.data.store.install import (
    DataLoginError,
    check_data_login,
    check_same_database,
    check_store,
)
from daimon.data.store.policy import FeatureRow, ResolveMode, hold_room_rule, load_room_policy
from daimon.data.store.read import (
    CHUNKS_VIEW,
    MAIN_VIEWS,
    RECORDS_VIEW,
    Epochs,
    StaleRead,
    Visible,
    check_read_context,
    current_epochs,
    hold_readers,
    is_stale,
    open_for,
    open_read,
    sql_state,
    stale_reads,
    visible_to,
)
from daimon.data.store.receipts import (
    CallReceipt,
    Outcome,
    ReceiptItem,
    ReceiptNotWritten,
    Why,
    commit_with_receipt,
    write_read_receipt,
    write_unwritten_receipt,
)
from daimon.data.store.roles import reader_role, use_role_prefix
from daimon.data.store.search import (
    Hit,
    has_vector_search,
    rank_text,
    rank_vectors,
)
from daimon.data.store.search_setup import SearchSetupError, install_optional, migrate_step
from daimon.data.store.write import (
    CHAT_WINDOW,
    Publication,
    RecordIn,
    RecordKind,
    SourceStatus,
    StoredRecord,
    StoreRefused,
    content_epoch,
    delete_records,
    intern,
    replace_record,
    stored_records,
    write_record,
)

__all__ = [
    "CHAT_WINDOW",
    "CHUNKS_VIEW",
    "MAIN_VIEWS",
    "RECORDS_VIEW",
    "CallReceipt",
    "DataLoginError",
    "Epochs",
    "FeatureRow",
    "Hit",
    "Outcome",
    "Publication",
    "ReceiptItem",
    "ReceiptNotWritten",
    "RecordIn",
    "RecordKind",
    "ResolveMode",
    "SearchSetupError",
    "SourceStatus",
    "StaleRead",
    "StoreRefused",
    "StoredRecord",
    "Visible",
    "Why",
    "check_data_login",
    "check_read_context",
    "check_same_database",
    "check_store",
    "commit_with_receipt",
    "content_epoch",
    "current_epochs",
    "delete_records",
    "embed_pending",
    "has_vector_search",
    "hold_readers",
    "hold_room_rule",
    "install_optional",
    "intern",
    "is_stale",
    "load_room_policy",
    "migrate_step",
    "open_for",
    "open_read",
    "rank_text",
    "rank_vectors",
    "reader_role",
    "replace_record",
    "sql_state",
    "stale_reads",
    "stored_records",
    "use_role_prefix",
    "visible_to",
    "write_read_receipt",
    "write_record",
    "write_unwritten_receipt",
]
