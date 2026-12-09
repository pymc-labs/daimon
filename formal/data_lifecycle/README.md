# A copied source's lifecycle: retire, resume and purge

`Lifecycle.tla` checks a copied Discord source's lifecycle against the copy's lease: an
operator retires, resumes and purges it, publishes it, a reader reads it, and two copy workers
take the lease, read a day and write it under the fence, with one crash. The copy's own models
are in [`../data_copy/`](../data_copy/README.md); this one meets `CopyLease` only through the
fence, which it models directly, and leaves to `ReadReady` which rooms a published source shows
(`NoUnmarkedSeen` there is why a resume copies from the start).

```sh
FORMAL_CHECK_FILTER=data_lifecycle TLA2TOOLS_JAR=~/.cache/daimon/tla/tla2tools.jar bash formal/check.sh
```

## What can go wrong for a person

1. A worker that read a day before a source was retired writes it afterwards, even once the
   source is resumed, or takes the source again after it was retired: a retired copy keeps
   changing, or a resumed one keeps what it read before.
2. A purge is undone by a resume, the purged source is published again, or a purge runs on a
   source the operator was not shown (it was resumed and retired again in between).
3. A person starts reading a copy that is not published.

## Action to code

| Model action | Code |
| --- | --- |
| `Retire` (`RetireInvalidatesLease`) | `retire` (`packages/data/daimon/data/sources/lifecycle.py`): the work row FOR UPDATE, then the state, `retired`, the lifecycle number and the lease's number, in one transaction |
| `Take` (`TakeChecksLife`), `Expire` | `Store.take` (`packages/data/daimon/data/copy/store.py`): the lease's UPDATE, then the state in a statement of its own; not live rolls the take back |
| `Write`, `Lost` (`FenceChecksLife`) | `Store.fence` (`packages/data/daimon/data/copy/store.py`): the lease's number, then the state; either failing is `LeaseLost` |
| `Resume` | `resume` (`packages/data/daimon/data/sources/lifecycle.py`) only from `retired`, and `reset_progress` (`packages/data/daimon/data/copy/store.py`): the copy starts again from nothing |
| `Confirm`, `PurgeStart` | `purge` without and with `--confirm` (`packages/data/daimon/data/sources/lifecycle.py`): the number shown is the lifecycle number, which a trigger never lets go back (`packages/core/alembic/versions/*_data_lifecycle.py`) |
| `PurgeBatch`, `PurgeDone` | `purge`'s batches through `delete_days` (`packages/data/daimon/data/copy/days.py`), then `_finish` (`packages/data/daimon/data/sources/lifecycle.py`) |
| `Publish` (`PublishChecksLife`) | `publish` (`packages/data/daimon/data/copy/publication.py`): `published` only from `started` |
| `ReadStart` (`ReadChecksLife`) | `data.ctx_acls()` reads only a published source (`packages/core/alembic/versions/*_data_store.py`) |

## Constants and scaling

| Constant | Model | Production |
| --- | --- | --- |
| Days | 2 | years |
| Workers | 2 | any |
| `MaxVer` (Discord edits a day) | 1 | unbounded |
| `MaxOps` (operator commands) | 3 (2 for liveness) | unbounded |
| `MaxEpoch` (leases taken) | 4 | unbounded |
| `MaxCrashes` | 1 (0 for liveness) | unbounded |

## Properties

| Name | Meaning |
| --- | --- |
| `NoWriteAfterRetireOrPurge` | no worker write lands while the source is retired, purging or purged, nor from a worker that took its lease before a retire, even once the source is resumed |
| `PurgeCannotRepublish`, `PurgeIsTerminal`, `PurgedIsEmpty` | once a purge begins the source is never published or resumed, and a purged source stores nothing |
| `NoStaleOverwrite` | a write never stores an older version of a day than is stored |
| `ReadsStartOnlyWhenReadable` | a read starts only on a published source |
| `PurgeOfWhatWasShown` | a purge begins only from the lifecycle number the operator was shown |
| `ReadSpansRetire` (witness) | a read begun before a retire may end after it |
| `PurgeCompletes`, `CanRepublish` | liveness: a begun purge ends; a resumed source can be published again |

## Results (TLC 1.7.4, `-workers 1`)

| Config | Verdict | Distinct states | What it shows |
| --- | --- | --- | --- |
| `Lifecycle` | clean | 1,528,248 | the design: the lease's number moves at retire, take and fence check the state, no lifecycle number in the fence |
| `LifecycleLifeOnly` | violates `NoWriteAfterRetireOrPurge` | 965 | the state checked at take and fence, and no move of the lease's number at retire: a worker reads, the source is retired and resumed, and the worker writes |
| `LifecycleRetireOnlyPublication` | violates `NoWriteAfterRetireOrPurge` | 358 | retire changes only the publication: a worker holding the lease writes after it |
| `LifecycleLeaseOnly` | violates `NoWriteAfterRetireOrPurge` | 513 | retire moves the lease's number, but a take after it is not checked against the state |
| `LifecycleGenOnly` | violates `NoWriteAfterRetireOrPurge` | 501 | the lifecycle number in the fence and no state check at take: a take after retire writes |
| `LifecyclePurgeNotTerminal` | violates `PurgeIsTerminal` | 449 | resume allowed from `purging` |
| `LifecyclePublishAnyState` | violates `PurgeCannotRepublish` | 498 | publish's UPDATE has no state guard |
| `LifecyclePurgeStateOnly` | violates `PurgeOfWhatWasShown` | 36 | purge checks the state, not the number shown |
| `LifecycleReadAnyState` | violates `ReadsStartOnlyWhenReadable` | 9 | a read starts on a retired source |
| `LifecycleReadSpansRetire` | violates `ReadSpansRetire` | 143 | witness: a read begun before a retire ends after it |
| `LifecycleProgress` | clean | 37,164 | liveness: a begun purge ends |
| `LifecycleRepublish` | clean | 37,164 | liveness: a resumed source is published again |

`packages/data/tests/test_source_lifecycle.py` replays the unsafe configs on the real store:
`RetireOnlyPublication` and `LifeOnly` (`test_retire_refuses_a_held_workers_write`),
`LeaseOnly` (`test_a_take_that_waited_on_retire_sees_it`), `PurgeNotTerminal`
(`test_unsafe_resume_from_purging_undoes_it`) and `PurgeStateOnly`
(`test_a_stale_purge_confirmation_is_refused`); a purge killed between batches and run again
ends (`test_purge_names_what_it_deletes_resumes_and_is_terminal`).
`test_publish_keeps_its_lifecycle_guard` and `test_resume_catches_up_before_it_publishes`
(`packages/data/tests/test_room_readiness.py`) replay `PublishAnyState` and `ReadReady`'s
`NoResumeReset`.

## Liveness: assumptions

Weak fairness for a worker's take, read and write, a lost worker's stop, the lease's expiry (a
lease lapses only when its holder is gone, `ExpireOnlyDead`), publication, and a purge's
batches and end: the operator runs the purge again until it ends. Nothing says a purge ends if
the operator never runs it again.

## Assumptions and what is not modelled

- A statement that waits for a row lock re-checks only the rows of the table it updates; a
  joined table keeps the version the statement started with. The model checks the state in one
  atomic step; the code reads it in a statement of its own after the lease's UPDATE, and
  `test_a_take_that_waited_on_retire_sees_it` shows the joined form failing.
- One source, two days, two workers, one crash. A retire during another source's purge, and a
  purge's last step against an approval or a scrub, are not here.
- The purge command's process is not modelled: its state is durable and running it again is
  the same action enabled again.
