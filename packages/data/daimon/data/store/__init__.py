"""The store at its narrowest: one record kind, one write entry, one read entry.

Writes go through ``write_record`` as the store's login, under the write group's row rule
for the workspace the transaction names. Reads go through ``read_for`` (a Discord source,
under main's facts) or ``open_generic``, which write the transaction's read context and switch
to the read role, so Postgres itself hides every row whose access expression the context does
not list.

A day that names people is written under the scrub gate (``hold_gate``), with who it names
(``PersonRef``); a scrub takes the gate exclusively (``take_exclusive``), keeps the person's
key for good (``entomb``) and deletes the words of every day that names them
(``clear_named``).

A search ranks only what a read would show: ``rank_text`` by words, through the one protected
relation, in a transaction whose read context is open; it refuses a request the store will not
run (``SearchRefused``). No search is by meaning: the migrate step makes the previous
release's answer nothing (``install_optional``). Embeddings are written after a record is
stored (``embed_pending``).

Each call of a Server history tool leaves one read receipt (``CallReceipt``): a read writes it in
its own transaction, after its rows and before its commit (``write_read_receipt``,
``commit_with_receipt``), so nothing read is released without it.

Main's tables that a read's rules need are read through views in `data` (``MAIN_VIEWS``),
each named on its own and showing only the columns those rules read, for the workspace the
transaction names. They stop a query that forgot its filter; they are not a wall against a
process that holds the store's login, which can name any workspace.
"""

from daimon.core.data_store.failures import sql_state
from daimon.core.data_store.login import DataLoginError, check_data_login, check_same_database
from daimon.core.data_store.roles import reader_role, use_role_prefix
from daimon.data.store.embeddings import embed_pending
from daimon.data.store.gate import ScrubStale, Tombstones, entomb, hold_gate, take_exclusive
from daimon.data.store.people import (
    ERASURE_DAYS,
    PersonRef,
    PersonRole,
    Unready,
    clear_named,
    unready,
)
from daimon.data.store.policy import (
    FeatureRow,
    ResolveMode,
    hold_room_rule,
    internal_roles_named,
    load_room_policy,
)
from daimon.data.store.read import (
    CHUNKS_VIEW,
    MAIN_VIEWS,
    RECORDS_VIEW,
    RELEASE_INPUTS,
    UNUSABLE_LIMIT,
    Cause,
    Coverage,
    DirectoryMark,
    Epochs,
    FactsAge,
    MainMoved,
    MainState,
    Opened,
    StaleRead,
    Visible,
    check_directory,
    check_read_context,
    check_release,
    coverage,
    current_epochs,
    facts_age,
    fence,
    hold_readers,
    is_stale,
    main_set,
    open_generic,
    read_for,
    stale_reads,
    visible_to,
)
from daimon.data.store.receipts import (
    CallLate,
    CallReceipt,
    Deadline,
    Outcome,
    ReceiptItem,
    ReceiptNotWritten,
    Why,
    commit_with_receipt,
    write_read_receipt,
    write_unwritten_receipt,
)
from daimon.data.store.search import (
    MAX_QUERY,
    Hit,
    SearchRefused,
    rank_text,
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
    stored_record,
    stored_records,
    write_record,
)

__all__ = [
    "ERASURE_DAYS",
    "CHAT_WINDOW",
    "CHUNKS_VIEW",
    "MAIN_VIEWS",
    "MAX_QUERY",
    "RECORDS_VIEW",
    "RELEASE_INPUTS",
    "CallLate",
    "CallReceipt",
    "UNUSABLE_LIMIT",
    "Cause",
    "DataLoginError",
    "Coverage",
    "Deadline",
    "DirectoryMark",
    "Epochs",
    "FactsAge",
    "FeatureRow",
    "Hit",
    "MainMoved",
    "MainState",
    "Opened",
    "Outcome",
    "PersonRef",
    "PersonRole",
    "Publication",
    "ReceiptItem",
    "ReceiptNotWritten",
    "RecordIn",
    "RecordKind",
    "ResolveMode",
    "SearchRefused",
    "ScrubStale",
    "SearchSetupError",
    "SourceStatus",
    "StaleRead",
    "StoreRefused",
    "StoredRecord",
    "Tombstones",
    "Unready",
    "Visible",
    "Why",
    "check_data_login",
    "check_directory",
    "check_read_context",
    "check_release",
    "check_same_database",
    "commit_with_receipt",
    "clear_named",
    "content_epoch",
    "coverage",
    "current_epochs",
    "delete_records",
    "embed_pending",
    "entomb",
    "facts_age",
    "fence",
    "hold_gate",
    "hold_readers",
    "hold_room_rule",
    "install_optional",
    "internal_roles_named",
    "intern",
    "is_stale",
    "load_room_policy",
    "main_set",
    "migrate_step",
    "open_generic",
    "rank_text",
    "read_for",
    "reader_role",
    "replace_record",
    "sql_state",
    "stale_reads",
    "stored_record",
    "stored_records",
    "take_exclusive",
    "unready",
    "use_role_prefix",
    "visible_to",
    "write_read_receipt",
    "write_record",
    "write_unwritten_receipt",
]
