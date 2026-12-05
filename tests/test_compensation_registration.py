"""A compensation is registered once per registration in the workflow's path."""

import asyncio
from typing import Any

import pytest

from edda.activity import activity
from edda.compensation import compensation, on_failure, register_compensation
from edda.context import WorkflowContext
from edda.replay import ReplayEngine


def _engine(storage: Any, worker_id: str) -> ReplayEngine:
    return ReplayEngine(storage=storage, service_name="test-service", worker_id=worker_id)


async def test_a_replay_does_not_register_a_compensation_again(
    sqlite_storage, create_test_instance
):
    instance_id = "compensation-registered-once"
    await create_test_instance(
        instance_id=instance_id, workflow_name="test_workflow", input_data={}
    )
    undo_runs: list[str] = []
    entries = 0
    first_body_started = asyncio.Event()

    @compensation
    async def undo_once(ctx: WorkflowContext) -> None:
        undo_runs.append("undo")

    @activity
    async def blocking(ctx: WorkflowContext) -> dict:
        nonlocal entries
        entries += 1
        if entries == 1:
            first_body_started.set()
            await asyncio.Event().wait()
        return {}

    async def workflow_func(ctx: WorkflowContext) -> dict:
        await register_compensation(ctx, undo_once, activity_id="charge:1")
        await blocking(ctx)
        raise ValueError("roll back")

    first_run = asyncio.create_task(
        _engine(sqlite_storage, "worker-first").run_new_workflow(
            instance_id, "test_workflow", workflow_func, {}
        )
    )
    await asyncio.wait_for(first_body_started.wait(), timeout=1)
    first_run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first_run
    assert len(await sqlite_storage.get_compensations(instance_id)) == 1

    with pytest.raises(ValueError, match="roll back"):
        await _engine(sqlite_storage, "worker-second").resume_workflow(instance_id, workflow_func)

    assert undo_runs == ["undo"]


async def test_two_registrations_of_one_pair_in_a_run_are_both_kept(
    sqlite_storage, create_test_instance
):
    instance_id = "compensation-registered-twice"
    await create_test_instance(
        instance_id=instance_id, workflow_name="test_workflow", input_data={}
    )
    undo_runs: list[int] = []

    @compensation
    async def undo_amount(ctx: WorkflowContext, amount: int) -> None:
        undo_runs.append(amount)

    async def workflow_func(ctx: WorkflowContext) -> dict:
        await register_compensation(ctx, undo_amount, activity_id="charge:1", amount=1)
        await register_compensation(ctx, undo_amount, activity_id="charge:1", amount=2)
        raise ValueError("roll back")

    with pytest.raises(ValueError, match="roll back"):
        await _engine(sqlite_storage, "worker").run_new_workflow(
            instance_id, "test_workflow", workflow_func, {}
        )

    assert sorted(undo_runs) == [1, 2]


async def test_a_registration_in_the_next_iteration_is_stored(sqlite_storage, create_test_instance):
    instance_id = "compensation-after-recur"
    await create_test_instance(
        instance_id=instance_id, workflow_name="test_workflow", input_data={"n": 0}
    )
    undo_runs: list[int] = []

    @compensation
    async def undo_iteration(ctx: WorkflowContext, n: int) -> None:
        undo_runs.append(n)

    async def workflow_func(ctx: WorkflowContext, n: int = 0) -> dict:
        await register_compensation(ctx, undo_iteration, activity_id="charge:1", n=n)
        if n == 0:
            await ctx.recur(n=1)
        raise ValueError("roll back")

    with pytest.raises(ValueError, match="roll back"):
        await _engine(sqlite_storage, "worker").run_new_workflow(
            instance_id, "test_workflow", workflow_func, {"n": 0}
        )

    assert undo_runs == [1]


async def test_a_non_transactional_activity_registers_its_compensation(
    sqlite_storage, create_test_instance
):
    instance_id = "compensation-non-transactional"
    await create_test_instance(
        instance_id=instance_id, workflow_name="test_workflow", input_data={}
    )
    undo_runs: list[str] = []

    @compensation
    async def undo_plain(ctx: WorkflowContext, order_id: str) -> None:
        undo_runs.append(order_id)

    @activity(transactional=False)
    @on_failure(undo_plain)
    async def reserve(ctx: WorkflowContext, order_id: str) -> dict:
        return {}

    async def workflow_func(ctx: WorkflowContext) -> dict:
        await reserve(ctx, order_id="o-1")
        raise ValueError("roll back")

    with pytest.raises(ValueError, match="roll back"):
        await _engine(sqlite_storage, "worker").run_new_workflow(
            instance_id, "test_workflow", workflow_func, {}
        )

    assert undo_runs == ["o-1"]
