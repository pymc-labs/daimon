"""The post step executor: queue the step's post, then wait for the delivery loop to send it.

The post goes through `delivery.queue_deliver`, as a Finish's does, so a test run posts to
its tester only. The step waits as `event` until `runs.sync_children` settles it from the
post: where it landed (`{status, channel, thread, message, link}`), or a failure naming why
it did not go. A step claimed again (a lost worker) waits on the post it already queued; a
retry after a post none of which landed sends that post again.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

from daimon.core.delivery import NOT_SENT
from daimon.core.stores import workflow_deliveries, workflows
from daimon.core.stores.workflow_run_events import NewEvent, append_events
from daimon.core.workflows import delivery, engine
from daimon.core.workflows.endings import ENGINE
from daimon.core.workflows.expressions import ExpressionError
from daimon.core.workflows.runs import Posted, Sessions, StepWork, key_of
from daimon.core.workflows.spec import PostNode


@dataclass(frozen=True)
class PostStepExecutor:
    sm: Sessions
    clock: Callable[[], datetime] = lambda: datetime.now(UTC)

    async def __call__(self, work: StepWork) -> engine.Outcome | Posted:
        node = work.node
        assert isinstance(node, PostNode), "the post executor runs post nodes"
        async with self.sm.begin() as session:
            queued = await workflow_deliveries.post_of_step(session, work.step.id)
            if queued is not None:
                # A retry after a post none of which went sends it again.
                await workflow_deliveries.requeue_delivery(session, queued.id, note=NOT_SENT)
                return Posted(queued.id)
            workflow = await workflows.get_workflow(
                session, tenant_id=work.run.tenant_id, workflow_id=work.run.workflow_id
            )
            assert workflow is not None, "a run outlives no workflow"
            try:
                delivery_id, events = await delivery.queue_deliver(
                    session,
                    run=work.run,
                    workflow=workflow,
                    spec=work.spec,
                    deliver=node,
                    context=work.context,
                    now=self.clock(),
                    kind="post",
                    step_id=work.step.id,
                    step_key=key_of(work.step),
                )
            except ExpressionError as err:
                return engine.Failed("fatal", str(err))
            # The step's own post cuts go in the ledger now: nothing else appends these events.
            await append_events(
                session,
                run_id=work.run.id,
                events=[
                    NewEvent(e.type, e.step, e.data)
                    for e in events
                    if e.type == engine.STEP_WARNING
                ],
                actor=ENGINE,
                at=self.clock(),
            )
        return Posted(delivery_id)
