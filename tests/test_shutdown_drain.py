"""Shutdown drain: in-progress runs stop at new work, not inside activities."""

import asyncio
import json
from collections.abc import Awaitable, Callable
from typing import Any

from edda import EddaApp, WorkflowContext, activity, stop_requested, workflow
from edda.channels import publish, receive, subscribe
from edda.children import start_child
from edda.tasks import wait_task


async def _wait_for(predicate: Callable[[], Awaitable[bool]], timeout: float = 5.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if await predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition was not met before the timeout")


async def _history_rows(app: EddaApp, instance_id: str) -> list[dict[str, Any]]:
    return await app.storage.get_history(instance_id)


async def _start_on_resumption(
    app: EddaApp, wf: Any, input_data: dict[str, Any] | None = None
) -> str:
    """Store a first run and let the app's background resumption loop run it."""
    assert app.replay_engine is not None
    instance_id = await app.replay_engine.create_workflow_instance(
        wf.name, wf.func, input_data or {}
    )
    app.wake_resumption()
    return instance_id


async def test_drain_finishes_the_current_activity_and_stops_before_the_next_one(tmp_path):
    first_started = asyncio.Event()
    stop_seen = asyncio.Event()
    release_first = asyncio.Event()
    initial_stop_values: list[bool] = []
    second_runs: list[str] = []

    @activity(transactional=False)
    async def drain_first_activity(ctx: WorkflowContext) -> dict[str, bool]:
        initial_stop_values.append(stop_requested(ctx).is_set())
        first_started.set()
        while not stop_requested(ctx).is_set():
            await asyncio.sleep(0.01)
        stop_seen.set()
        await release_first.wait()
        return {"first": True}

    @activity(transactional=False)
    async def drain_second_activity(ctx: WorkflowContext) -> dict[str, bool]:
        second_runs.append(ctx.instance_id)
        return {"second": True}

    @workflow
    async def drain_two_activities(ctx: WorkflowContext) -> dict[str, bool]:
        first = await drain_first_activity(ctx)
        second = await drain_second_activity(ctx)
        return {**first, **second}

    app = EddaApp(
        service_name="drain-two-activities",
        db_url=f"sqlite:///{tmp_path / 'drain.db'}",
        shutdown_drain_timeout=5.0,
    )
    await app.initialize()
    instance_id = await _start_on_resumption(app, drain_two_activities)
    await asyncio.wait_for(first_started.wait(), timeout=3)

    shutdown = asyncio.create_task(app.shutdown())
    await asyncio.wait_for(stop_seen.wait(), timeout=3)
    await asyncio.sleep(0.05)
    assert not shutdown.done(), "the drain ended while the activity was still working"

    release_first.set()
    await asyncio.wait_for(shutdown, timeout=6)

    history = await _history_rows(app, instance_id)
    completed = [row for row in history if row["event_type"] == "ActivityCompleted"]
    assert [row["activity_id"] for row in completed] == ["drain_first_activity:1"]
    assert second_runs == []
    assert initial_stop_values == [False]

    # shutdown() closes the storage; inspect the same SQLite file through a new app storage.
    check = EddaApp(service_name="drain-check", db_url=f"sqlite:///{tmp_path / 'drain.db'}")
    try:
        await check.storage.initialize()
        instance = await check.storage.get_instance(instance_id)
        assert instance is not None
        assert instance["status"] == "running"
        assert instance["locked_by"] is None
    finally:
        await check.storage.close()


async def test_shutdown_without_a_drain_cancels_the_activity_as_before(tmp_path):
    activity_started = asyncio.Event()
    activity_cancelled = asyncio.Event()
    stop_values: list[bool] = []

    @activity(transactional=False)
    async def cancelled_activity(ctx: WorkflowContext) -> dict[str, bool]:
        stop_values.append(stop_requested(ctx).is_set())
        activity_started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            stop_values.append(stop_requested(ctx).is_set())
            activity_cancelled.set()
            raise
        return {"finished": True}

    @workflow
    async def no_drain_activity(ctx: WorkflowContext) -> dict[str, bool]:
        return await cancelled_activity(ctx)

    app = EddaApp(
        service_name="no-drain-activity",
        db_url=f"sqlite:///{tmp_path / 'no-drain.db'}",
    )
    await app.initialize()
    instance_id = await _start_on_resumption(app, no_drain_activity)
    await asyncio.wait_for(activity_started.wait(), timeout=3)

    await app.shutdown()

    assert activity_cancelled.is_set()
    assert stop_values == [False, True]

    check = EddaApp(service_name="no-drain-check", db_url=f"sqlite:///{tmp_path / 'no-drain.db'}")
    try:
        await check.storage.initialize()
        history = await check.storage.get_history(instance_id)
        assert [row for row in history if row["event_type"] == "ActivityCompleted"] == []
    finally:
        await check.storage.close()


async def test_a_new_activity_and_a_recorded_step_abort_during_the_drain(tmp_path):
    first_started = asyncio.Event()
    release_first = asyncio.Event()
    later_activity_runs: list[str] = []

    @activity(transactional=False)
    async def step_gate_activity(ctx: WorkflowContext) -> dict[str, bool]:
        first_started.set()
        await release_first.wait()
        return {"gate": True}

    @activity(transactional=False)
    async def never_started_activity(ctx: WorkflowContext) -> dict[str, bool]:
        later_activity_runs.append(ctx.instance_id)
        return {"never": True}

    @workflow
    async def drain_new_work(ctx: WorkflowContext) -> dict[str, Any]:
        await step_gate_activity(ctx)
        await publish(ctx, "drain-step-channel", {"published": True})
        await never_started_activity(ctx)
        return {"done": True}

    app = EddaApp(
        service_name="drain-new-work",
        db_url=f"sqlite:///{tmp_path / 'steps.db'}",
        shutdown_drain_timeout=5.0,
    )
    await app.initialize()
    instance_id = await _start_on_resumption(app, drain_new_work)
    await asyncio.wait_for(first_started.wait(), timeout=3)

    shutdown = asyncio.create_task(app.shutdown())
    await asyncio.sleep(0.05)
    release_first.set()
    await asyncio.wait_for(shutdown, timeout=6)

    check = EddaApp(service_name="drain-step-check", db_url=f"sqlite:///{tmp_path / 'steps.db'}")
    try:
        await check.storage.initialize()
        instance = await check.storage.get_instance(instance_id)
        assert instance is not None
        assert instance["status"] == "running"
        assert instance["locked_by"] is None
        history = await check.storage.get_history(instance_id)
        assert [
            row["activity_id"] for row in history if row["event_type"] == "ActivityCompleted"
        ] == ["step_gate_activity:1"]
        messages = await check.storage.channel_messages_after("drain-step-channel", 0)
        assert messages == []
        assert later_activity_runs == []
    finally:
        await check.storage.close()


async def test_a_pending_receive_is_new_work_and_aborts_during_the_drain(tmp_path):
    gate_started = asyncio.Event()
    release_gate = asyncio.Event()

    @activity(transactional=False)
    async def pending_receive_gate(ctx: WorkflowContext) -> dict[str, bool]:
        gate_started.set()
        await release_gate.wait()
        return {"gate": True}

    @workflow
    async def drain_pending_receive(ctx: WorkflowContext) -> dict[str, Any]:
        await subscribe(ctx, "drain-pending-channel", mode="broadcast")
        await pending_receive_gate(ctx)
        message = await receive(ctx, "drain-pending-channel")
        return {"message": message.data}

    app = EddaApp(
        service_name="drain-pending-receive",
        db_url=f"sqlite:///{tmp_path / 'pending-receive.db'}",
        shutdown_drain_timeout=5.0,
    )
    await app.initialize()
    instance_id = await _start_on_resumption(app, drain_pending_receive)
    await asyncio.wait_for(gate_started.wait(), timeout=3)
    await publish(app.storage, "drain-pending-channel", {"pending": True})

    shutdown = asyncio.create_task(app.shutdown())
    await asyncio.sleep(0.05)
    release_gate.set()
    await asyncio.wait_for(shutdown, timeout=6)

    check = EddaApp(
        service_name="drain-pending-check",
        db_url=f"sqlite:///{tmp_path / 'pending-receive.db'}",
    )
    try:
        await check.storage.initialize()
        instance = await check.storage.get_instance(instance_id)
        assert instance is not None
        assert instance["status"] == "running"
        assert instance["locked_by"] is None
        history = await check.storage.get_history(instance_id)
        assert [row for row in history if row["event_type"] == "ChannelMessageReceived"] == []
        messages = await check.storage.channel_messages_after("drain-pending-channel", 0)
        assert len(messages) == 1
    finally:
        await check.storage.close()


async def test_receive_registration_during_the_drain_suspends_the_run(tmp_path):
    gate_started = asyncio.Event()
    release_gate = asyncio.Event()

    @activity(transactional=False)
    async def receive_gate_activity(ctx: WorkflowContext) -> dict[str, bool]:
        gate_started.set()
        await release_gate.wait()
        return {"gate": True}

    @workflow
    async def drain_receive_waiter(ctx: WorkflowContext) -> dict[str, Any]:
        await receive_gate_activity(ctx)
        await subscribe(ctx, "drain-receive-channel", mode="broadcast")
        message = await receive(ctx, "drain-receive-channel")
        return {"message": message.data}

    app = EddaApp(
        service_name="drain-receive",
        db_url=f"sqlite:///{tmp_path / 'receive.db'}",
        shutdown_drain_timeout=5.0,
    )
    await app.initialize()
    instance_id = await _start_on_resumption(app, drain_receive_waiter)
    await asyncio.wait_for(gate_started.wait(), timeout=3)

    shutdown = asyncio.create_task(app.shutdown())
    await asyncio.sleep(0.05)
    release_gate.set()
    await asyncio.wait_for(shutdown, timeout=6)

    check = EddaApp(
        service_name="drain-receive-check", db_url=f"sqlite:///{tmp_path / 'receive.db'}"
    )
    try:
        await check.storage.initialize()
        instance = await check.storage.get_instance(instance_id)
        assert instance is not None
        assert instance["status"] == "waiting_for_message"
        assert instance["locked_by"] is None
    finally:
        await check.storage.close()


async def test_wait_task_registration_during_the_drain_suspends_the_run(tmp_path):
    gate_started = asyncio.Event()
    release_gate = asyncio.Event()

    @activity(transactional=False)
    async def wait_task_gate_activity(ctx: WorkflowContext) -> dict[str, bool]:
        gate_started.set()
        await release_gate.wait()
        return {"gate": True}

    @workflow
    async def drain_task_waiter(ctx: WorkflowContext, task_id: str) -> dict[str, Any]:
        await wait_task_gate_activity(ctx)
        task = await wait_task(ctx, task_id)
        return {"task": task}

    app = EddaApp(
        service_name="drain-wait-task",
        db_url=f"sqlite:///{tmp_path / 'wait-task.db'}",
        shutdown_drain_timeout=5.0,
    )
    await app.initialize()
    task_id = "drain-open-task"
    await app.storage.post_task(task_id, "drain-tasks", json.dumps({"work": 1}))
    instance_id = await _start_on_resumption(app, drain_task_waiter, {"task_id": task_id})
    await asyncio.wait_for(gate_started.wait(), timeout=3)

    shutdown = asyncio.create_task(app.shutdown())
    await asyncio.sleep(0.05)
    release_gate.set()
    await asyncio.wait_for(shutdown, timeout=6)

    check = EddaApp(
        service_name="drain-task-check", db_url=f"sqlite:///{tmp_path / 'wait-task.db'}"
    )
    try:
        await check.storage.initialize()
        instance = await check.storage.get_instance(instance_id)
        assert instance is not None
        assert instance["status"] == "waiting_for_message"
        assert instance["locked_by"] is None
    finally:
        await check.storage.close()


async def test_completion_during_the_drain_still_cancels_a_linked_child(tmp_path):
    parent_gate_started = asyncio.Event()
    release_parent_gate = asyncio.Event()
    child_id = "drain-linked-child"

    @activity(transactional=False)
    async def parent_gate_activity(ctx: WorkflowContext) -> dict[str, bool]:
        parent_gate_started.set()
        await release_parent_gate.wait()
        return {"gate": True}

    @workflow
    async def drain_linked_child(ctx: WorkflowContext) -> dict[str, Any]:
        await subscribe(ctx, "drain-child-mail", mode="direct")
        message = await receive(ctx, "drain-child-mail")
        return {"message": message.data}

    @workflow
    async def drain_linked_parent(ctx: WorkflowContext) -> dict[str, bool]:
        await start_child(ctx, drain_linked_child, {}, instance_id=child_id)
        await parent_gate_activity(ctx)
        return {"done": True}

    app = EddaApp(
        service_name="drain-linked-parent",
        db_url=f"sqlite:///{tmp_path / 'linked.db'}",
        shutdown_drain_timeout=5.0,
    )
    await app.initialize()

    # The parent is a user-started run, so the background resumption loop is
    # free to run the child while the parent is inside its activity.
    parent_task = asyncio.create_task(drain_linked_parent.start())
    await asyncio.wait_for(parent_gate_started.wait(), timeout=3)

    async def child_is_waiting() -> bool:
        child = await app.storage.get_instance(child_id)
        return child is not None and child["status"] == "waiting_for_message"

    await _wait_for(child_is_waiting)

    shutdown = asyncio.create_task(app.shutdown())
    await asyncio.sleep(0.05)
    release_parent_gate.set()
    await asyncio.wait_for(shutdown, timeout=6)
    parent_id = await asyncio.wait_for(parent_task, timeout=1)

    check = EddaApp(service_name="drain-linked-check", db_url=f"sqlite:///{tmp_path / 'linked.db'}")
    try:
        await check.storage.initialize()
        parent = await check.storage.get_instance(parent_id)
        child = await check.storage.get_instance(child_id)
        assert parent is not None and parent["status"] == "completed"
        assert child is not None and child["status"] == "cancelled"
    finally:
        await check.storage.close()


async def test_a_workflow_started_during_shutdown_is_stored_but_not_run_here(tmp_path):
    blocker_started = asyncio.Event()
    stop_seen = asyncio.Event()
    release_blocker = asyncio.Event()
    started_workflow_runs: list[str] = []

    @activity(transactional=False)
    async def shutdown_blocker_activity(ctx: WorkflowContext) -> dict[str, bool]:
        blocker_started.set()
        while not stop_requested(ctx).is_set():
            await asyncio.sleep(0.01)
        stop_seen.set()
        await release_blocker.wait()
        return {"blocker": True}

    @workflow
    async def shutdown_blocker(ctx: WorkflowContext) -> dict[str, bool]:
        return await shutdown_blocker_activity(ctx)

    @workflow
    async def started_during_shutdown(ctx: WorkflowContext) -> dict[str, bool]:
        started_workflow_runs.append(ctx.instance_id)
        return {"ran": True}

    app = EddaApp(
        service_name="start-during-shutdown",
        db_url=f"sqlite:///{tmp_path / 'start.db'}",
        shutdown_drain_timeout=5.0,
    )
    await app.initialize()
    blocker_id = await _start_on_resumption(app, shutdown_blocker)
    await asyncio.wait_for(blocker_started.wait(), timeout=3)

    shutdown = asyncio.create_task(app.shutdown())
    await asyncio.wait_for(stop_seen.wait(), timeout=3)
    new_instance_id = await started_during_shutdown.start()
    assert new_instance_id != blocker_id
    assert started_workflow_runs == []

    instance = await app.storage.get_instance(new_instance_id)
    assert instance is not None
    assert instance["status"] == "running"
    assert instance["locked_by"] is None

    release_blocker.set()
    await asyncio.wait_for(shutdown, timeout=6)
    assert started_workflow_runs == []


async def test_an_app_initialized_again_runs_and_shuts_down_again(tmp_path):
    completions: list[str] = []
    stop_events: list[asyncio.Event] = []

    @activity(transactional=False)
    async def restart_step(ctx: WorkflowContext) -> dict[str, bool]:
        stop_events.append(stop_requested(ctx))
        return {"ok": True}

    @workflow
    async def restartable_workflow(ctx: WorkflowContext) -> dict[str, bool]:
        result = await restart_step(ctx)
        completions.append(ctx.instance_id)
        return result

    db = tmp_path / "restart.db"
    app = EddaApp(
        service_name="restartable-app",
        db_url=f"sqlite:///{db}",
        shutdown_drain_timeout=2.0,
    )

    await app.initialize()
    first_id = await restartable_workflow.start()
    await app.shutdown()
    assert len(stop_events) == 1
    assert stop_events[0].is_set()

    await app.initialize()
    second_id = await restartable_workflow.start()
    assert second_id != first_id
    assert len(completions) == 2
    assert len(stop_events) == 2
    assert stop_events[1] is not stop_events[0]
    assert not stop_events[1].is_set()
    instance = await app.storage.get_instance(second_id)
    assert instance is not None and instance["status"] == "completed"

    await asyncio.wait_for(app.shutdown(), timeout=3)
    assert stop_events[1].is_set()
