# Privacy session deletion retry

The local account transaction must retain enough information to delete MA sessions after a process dies. `PrivacyDeleteUnsafe` models the former behavior: local deletion commits without a durable target. The two-state counterexample is simply a commit that removes the account while the upstream session still exists.

| Config | Verdict | States | Meaning |
| --- | --- | ---: | --- |
| `PrivacyDeleteSafe` | clean | 49 | A still-live session always has a queued deletion target after local commit. |
| `PrivacyDeleteUnsafe` | violates `LocalDeletionTracked` | 2 | The old commit loses its target immediately. |
| `PrivacyDeleteProgress` | clean | 49 | With fair restarts and eventual successful API calls, the session is deleted. |

Run through `formal/check.sh`; CI pins these counts in `formal/expected.tsv`. The model has one account, one tenant, one upstream session, at most one crash and one transient failure. The crash may occur after upstream deletion and before acknowledgement, or after acknowledgement and before queue removal. On restart, a saved ID is retried; MA 404 counts as gone. Its `queued` state stands for the `privacy_session_deletes` row. `pending` stands for a discovered session ID in its JSON map. This is a scaled-down check of the transaction and retry order, not a proof of complete MA enumeration.

| Model action | Code boundary |
| --- | --- |
| `CommitLocal` | `_purge_account_transaction` in `purge.py` locks the account and inserts the work item with `ensure_work` inside the local purge transaction. |
| `Crash`, `Restart` | Process death and a later scheduler tick; durable rows remain. |
| `RetryPending`, `NoSessions` | `retry_account_session_delete` in `purge.py` retries saved IDs and scans tenants again; an empty scan after acknowledgement permits queue removal. |
| `EnumerationFailure`, `Enumerate` | `delete_sessions_for_account` in `ma.py` lists tenant agents and sessions; `retry_account_session_delete` retains work on an API error. |
| `Remember` | `delete_sessions_for_account` calls the `remember` callback, which commits discovered IDs before MA deletion. |
| `DeleteFailure`, `DeleteSuccess` | `delete_sessions_for_account` counts non-404 status errors; success and 404 both count as deleted. |
| `Acknowledge` | The `forget` callback removes a confirmed deleted ID in its own transaction. |
| `Finish` | `finish_work` clears the work row only after all tenant scans succeed with no failed or pending IDs. |

Only the scheduler's sweep takes the steps from `Enumerate` to `Finish`. The request that deletes the account ends after `CommitLocal`, the vaults and the personal memories. For the model that is the same as a crash after `CommitLocal`, so its states do not change.

Deleting the account's vaults is not modelled. It runs before the steps for sessions, once in the request and again in each sweep until no vault is left. The row holds a "vaults owed" mark in the same JSON map, set in the local transaction and cleared once no vault is left, and `Finish` waits for it as it does for a pending session ID. `packages/core/tests/test_purge_vaults.py` covers that part.

The old commit counterexample is replayed by `test_privacy_delete_can_retry_upstream_after_transient_failure`. Crash and partial-failure cases are replayed by `test_privacy_delete_crash_before_upstream_is_recovered_by_sweep`, `test_privacy_delete_recovers_after_upstream_success_crash`, and `test_privacy_delete_failed_session_stays_queued`. Those tests use an HTTP transport fake; they do not establish that MA always enumerates every relevant session. The model assumes a successful API enumeration is complete, 404 means gone, and a live scheduler eventually runs another tick. Those upstream and scheduling assumptions have not been checked against staging traces.
