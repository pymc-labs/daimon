# Privacy session deletion retry

The local account transaction must retain enough information to delete MA sessions after a process dies. `PrivacyDeleteUnsafe` models the former behavior: local deletion commits without a durable target. The two-state counterexample is simply a commit that removes the account while the upstream session still exists.

| Config | Verdict | States | Meaning |
| --- | --- | ---: | --- |
| `PrivacyDeleteSafe` | clean | 309 | A still-live session, and the conversations kept at OpenAI, always have a queued deletion target after local commit. |
| `PrivacyDeleteUnsafe` | violates `LocalDeletionTracked` | 2 | The old commit loses its target immediately. |
| `PrivacyDeleteEarlyFinish` | violates `NoPrematureFinish` | 19 | The code before the conversations mark: either step clears the row once no key holds anything, which is true before Anthropic's conversations are listed, so the OpenAI step could end the work with them still undeleted. |
| `PrivacyDeleteStranded` | violates `EventuallyFinished` | 409 | The code before the finish was atomic with the last write: removing the last OpenAI entry and `finish_work` were two transactions, so a crash between them left a complete row that no step finds work in. |
| `PrivacyDeleteProgress` | clean | 309 | With fair restarts and eventual successful API calls, the session and the OpenAI conversations are deleted and the row is finished (`EventuallyFinished`). |

Run through `formal/check.sh`; CI pins these counts in `formal/expected.tsv`. The first model, which had `Finish` follow discovery, assumed the listing was done, and so could not see an earlier `Finish` from the OpenAI step. The second let `Finish` run whenever its guard held, which hid the crash between the last removal and the call. The model has one account, one tenant, one upstream session, one set of OpenAI conversations, at most one crash and one transient failure of each kind. The crash may occur after upstream deletion and before acknowledgement, or after acknowledgement and before queue removal. On restart, a saved ID is retried; MA 404 counts as gone. Its `queued` state stands for the `privacy_session_deletes` row. `pending` stands for a discovered session ID in its JSON map. This is a scaled-down check of the transaction and retry order, not a proof of complete MA enumeration.

| Model action | Code boundary |
| --- | --- |
| `CommitLocal` | `_purge_account_transaction` in `purge.py` locks the account and inserts the work item with `ensure_work` inside the local purge transaction. |
| `Crash`, `Restart` | Process death and a later scheduler tick; durable rows remain. |
| `RetryPending`, `NoSessions` | `retry_account_session_delete` in `purge.py` retries saved IDs and scans tenants again; an empty scan after acknowledgement permits queue removal. |
| `EnumerationFailure`, `Enumerate` | `delete_sessions_for_account` in `ma.py` lists tenant agents and sessions; `retry_account_session_delete` retains work on an API error. |
| `Remember` | `delete_sessions_for_account` calls the `remember` callback, which commits discovered IDs before MA deletion. |
| `DeleteFailure`, `DeleteSuccess` | `delete_sessions_for_account` counts non-404 status errors; success and 404 both count as deleted. |
| `Acknowledge` | The `forget` callback removes a confirmed deleted ID in its own transaction. |
| `MarkSessionsDone` | `retry_account_session_delete` sets the `conversations` key to an empty list after every tenant scan succeeded with nothing failed or pending. A row without it is not done, and its next pass lists again. |
| `FinishAfterWrite`, `SweepFinish` | `finish_work` is called only where the code calls it: inside `set_sessions_gone`, `set_vaults_owed` and `remove_provider_session`, in the transaction of the write (`MarkSessionsDone` and `OaiAcknowledge` finish when nothing is left), and by the sweep for a row that is already complete (`SweepFinish`). `FinishAfterWrite` is the earlier code, a second transaction after the last removal; a crash between them (`Crash` clears `fin`) strands the row, which `PrivacyDeleteStranded` replays. A row finishes only with the vaults gone, the `conversations` mark and nothing pending; without the mark `PrivacyDeleteEarlyFinish` replays the early finish. |
| `OaiDeleteFailure`, `OaiDelete` | `retry_account_provider_delete` in `purge.py` deletes each saved OpenAI conversation through `delete_provider_session`; a 404 counts as gone, a failure, a missing key, a keys file or a sign-in vault still there keeps the entry, which names both. A vault that is not the conversation's (another name, or made by another account) is never deleted and counts as nothing left. `oaiGone` stands for the session, its keys file and its vault all gone. When OpenAI does not answer (the driver's deadline or unknown outcome, or a time limit) the pass stops OpenAI for every account (a network failure counts too). Accounts and conversations are tried in random order, so a conversation that is only busy cannot always end the pass first; the model has one account and one conversation set, so order is outside it. It runs whether or not Anthropic has a key, and under its own lock, so neither provider holds back the other. |
| `OaiAcknowledge` | `remove_provider_session` takes the entry out of the `openai` key of the JSON map; `finish_work` waits for that key as for the others. |

`CommitLocal` also saves the OpenAI entries (`add_provider_sessions`), and `ensure_work` clears the `conversations` mark, because nothing names them once the bindings are erased. The OpenAI steps need no enumeration, so they have no `Enumerate` or `Remember`. Gemini stored interactions have no delete and are not modelled.

Only the scheduler's sweep takes the steps from `Enumerate` to `Finish`, and the OpenAI steps. The request that deletes the account ends after `CommitLocal`, the vaults and the personal memories. For the model that is the same as a crash after `CommitLocal`.

Deleting the account's vaults is not modelled. It runs before the steps for sessions, once in the request and again in each sweep until no vault is left. The row holds a "vaults owed" mark in the same JSON map, set in the local transaction and cleared once no vault is left, and `Finish` waits for it as it does for a pending session ID. `packages/core/tests/test_purge_vaults.py` covers that part.

The OpenAI steps are replayed by `packages/core/tests/test_purge_openai.py`: a crash after the commit, a provider that fails and then works, a hang, two sweeps at once, and no key on either side.

The old commit counterexample is replayed by `test_privacy_delete_can_retry_upstream_after_transient_failure`. Crash and partial-failure cases are replayed by `test_privacy_delete_crash_before_upstream_is_recovered_by_sweep`, `test_privacy_delete_recovers_after_upstream_success_crash`, and `test_privacy_delete_failed_session_stays_queued`. Those tests use an HTTP transport fake; they do not establish that MA always enumerates every relevant session. The model assumes a successful API enumeration is complete, 404 means gone, and a live scheduler eventually runs another tick. Those upstream and scheduling assumptions have not been checked against staging traces.
