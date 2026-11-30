"""Complete port of romancy children_test.go (SEMANTICS §7a)."""

import asyncio
import uuid

import pytest

from edda import (
    ChildWorkflowCancelledError,
    ChildWorkflowFailedError,
    EddaApp,
    InstanceExistsError,
    WorkflowContext,
    execute_child,
    publish,
    receive,
    start_child,
    subscribe,
    workflow,
)
from edda.actors import monitor
from edda.locking import auto_resume_stale_workflows_periodically, new_lock_identity
from edda.workflow import _workflow_registry


@pytest.fixture
async def app(tmp_path):
    app = EddaApp(service_name="children-test", db_url=f"sqlite:///{tmp_path / 'children.db'}")
    await app.initialize()
    yield app
    if app._initialized:
        await app.shutdown()


async def wait_status(app, instance_id, status, timeout=8.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        instance = await app.storage.get_instance(instance_id)
        if instance is not None and instance["status"] == status:
            return instance
        await asyncio.sleep(0.02)
    raise AssertionError(f"{instance_id} did not reach {status}")


async def wait_not_status(app, instance_id, status, duration=0.15):
    await asyncio.sleep(duration)
    instance = await app.storage.get_instance(instance_id)
    assert instance is not None
    assert instance["status"] != status
    return instance


def output(instance):
    return instance["output_data"]["result"]


def rename_workflow(obj, name):
    _workflow_registry.pop(obj.name, None)
    obj.name = name
    _workflow_registry[name] = obj
    return obj


def blocking_child_workflow(channel):
    @workflow
    async def blocking_child(ctx: WorkflowContext, value: str = "x") -> str:
        await subscribe(ctx, channel, mode="broadcast")
        await receive(ctx, channel)
        return "unreachable"

    return rename_workflow(blocking_child, "blocking_child_" + channel.replace("-", "_"))


async def list_instances(app, workflow_name):
    page = await app.storage.list_instances(workflow_name_filter=workflow_name, limit=100)
    return [row for row in page.get("instances", []) if row["workflow_name"] == workflow_name]


async def wait_for_only_instance_of(app, workflow_name, timeout=5.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        rows = await list_instances(app, workflow_name)
        assert len(rows) <= 1, f"more than one instance of {workflow_name}"
        if len(rows) == 1:
            return rows[0]["instance_id"]
        await asyncio.sleep(0.02)
    raise AssertionError(f"no instance of {workflow_name}")


async def test_execute_child_returns_output_promptly(app):
    @workflow
    async def child_exec_echo(ctx: WorkflowContext, value: str) -> str:
        return "child:" + value

    @workflow
    async def child_exec_parent(ctx: WorkflowContext, value: str) -> str:
        return await execute_child(ctx, child_exec_echo, {"value": value})

    started = asyncio.get_running_loop().time()
    parent_id = await child_exec_parent.start(value="seven")
    parent = await wait_status(app, parent_id, "completed")
    assert output(parent) == "child:seven"
    assert asyncio.get_running_loop().time() - started < 5.0


async def test_execute_child_failed_and_cancelled_failed(app):
    @workflow
    async def child_failing(ctx: WorkflowContext, value: str = "x") -> str:
        raise RuntimeError("boom child")

    @workflow
    async def child_failing_parent(ctx: WorkflowContext, value: str = "x") -> str:
        try:
            await execute_child(ctx, child_failing, {"value": value})
        except ChildWorkflowFailedError as error:
            return error.status + "|" + error.message
        return "errors.Is failed"

    parent_id = await child_failing_parent.start(value="x")
    parent = await wait_status(app, parent_id, "completed")
    assert output(parent) == "failed|boom child"


async def test_execute_child_failed_and_cancelled_cancelled(app):
    child_id = "child-cancel-target-" + uuid.uuid4().hex[:8]
    release = "child-cancel-release-" + uuid.uuid4().hex[:8]

    @workflow
    async def child_cancellable(ctx: WorkflowContext, value: str = "x") -> str:
        await subscribe(ctx, release, mode="broadcast")
        await receive(ctx, release)
        return "unreachable"

    @workflow
    async def child_cancellable_parent(ctx: WorkflowContext, value: str = "x") -> str:
        try:
            await execute_child(ctx, child_cancellable, {"value": value}, instance_id=child_id)
        except ChildWorkflowCancelledError as error:
            if error.instance_id == child_id and error.status == "cancelled":
                return "cancelled-ok"
            return "wrong child error"
        return "errors.Is failed"

    parent_id = await child_cancellable_parent.start(value="x")
    await wait_status(app, child_id, "waiting_for_message")
    assert await app.replay_engine.cancel_workflow(child_id, "test cancel")
    parent = await wait_status(app, parent_id, "completed")
    assert output(parent) == "cancelled-ok"


async def test_start_child_results_in_reverse_order(app):
    @workflow
    async def child_reverse_echo(ctx: WorkflowContext, value: str) -> str:
        return "done:" + value

    @workflow
    async def child_reverse_parent(ctx: WorkflowContext) -> str:
        a = await start_child(ctx, child_reverse_echo, {"value": "a"})
        b = await start_child(ctx, child_reverse_echo, {"value": "b"})
        c = await start_child(ctx, child_reverse_echo, {"value": "c"})
        rc = await c.result(ctx)
        rb = await b.result(ctx)
        ra = await a.result(ctx)
        # A repeated result on the same handle is memoized and adds no step.
        assert await c.result(ctx) == rc
        return rc + "," + rb + "," + ra

    parent_id = await child_reverse_parent.start()
    parent = await wait_status(app, parent_id, "completed")
    assert output(parent) == "done:c,done:b,done:a"


async def test_child_result_after_child_already_ended(app):
    from edda import activity

    @activity(transactional=False)
    async def child_delay_before_result(ctx: WorkflowContext) -> str:
        await asyncio.sleep(0.15)
        return "waited"

    @workflow
    async def child_early_echo(ctx: WorkflowContext, value: str) -> str:
        return "early:" + value

    @workflow
    async def child_early_parent(ctx: WorkflowContext, value: str) -> str:
        handle = await start_child(ctx, child_early_echo, {"value": value})
        await child_delay_before_result(ctx)
        return await handle.result(ctx)

    parent_id = await child_early_parent.start(value="done")
    parent = await wait_status(app, parent_id, "completed")
    assert output(parent) == "early:done"


async def test_start_child_replay_starts_exactly_one_child(app):
    release = "child-replay-release-" + uuid.uuid4().hex[:8]

    @workflow
    async def child_replay_wait(ctx: WorkflowContext, value: str = "x") -> str:
        await subscribe(ctx, release, mode="broadcast")
        msg = await receive(ctx, release)
        return "child:" + msg.data

    @workflow
    async def child_replay_sender(ctx: WorkflowContext) -> bool:
        await publish(ctx, release, "released")
        return True

    @workflow
    async def child_replay_parent(ctx: WorkflowContext) -> str:
        return await execute_child(ctx, child_replay_wait, {"value": "x"})

    parent_id = await child_replay_parent.start()
    await wait_status(app, parent_id, "waiting_for_message")
    child_id = await wait_for_only_instance_of(app, "child_replay_wait")
    await wait_status(app, child_id, "waiting_for_message")
    await child_replay_sender.start()
    parent = await wait_status(app, parent_id, "completed")
    assert output(parent) == "child:released"
    assert len(await list_instances(app, "child_replay_wait")) == 1


async def test_start_child_existing_instance_id_is_recorded(app):
    existing_id = "child-existing-id-" + uuid.uuid4().hex[:8]
    release = "child-existing-release-" + uuid.uuid4().hex[:8]

    @workflow
    async def child_existing_echo(ctx: WorkflowContext, value: str) -> str:
        return value

    # The occupant need not run; its row is the pre-existing instance ID.
    await app.storage.upsert_workflow_definition("child_existing_echo", "occupied", "# occupied")
    await app.storage.create_instance(
        existing_id, "child_existing_echo", "occupied", "children-test", {"value": "occupant"}
    )

    @workflow
    async def child_existing_sender(ctx: WorkflowContext) -> bool:
        await publish(ctx, release, "go")
        return True

    @workflow
    async def child_existing_parent(ctx: WorkflowContext) -> str:
        try:
            await start_child(ctx, child_existing_echo, {"value": "x"}, instance_id=existing_id)
        except InstanceExistsError:
            pass
        else:
            return "errors.Is failed"
        await subscribe(ctx, release, mode="broadcast")
        await receive(ctx, release)
        return "exists-ok"

    parent_id = await child_existing_parent.start()
    await wait_status(app, parent_id, "waiting_for_message")
    await child_existing_sender.start()
    parent = await wait_status(app, parent_id, "completed")
    assert output(parent) == "exists-ok"
    rows = await app.storage.list_instances(instance_id_filter=existing_id, limit=20)
    assert len(rows.get("instances", [])) == 1
    history = await app.storage.get_history(parent_id)
    assert any(
        row["event_type"] == "ActivityFailed"
        and row["activity_id"] == "edda.start_child:1"
        and "instance_exists" in str(row["event_data"])
        for row in history
    )


async def test_child_instance_id_with_colon(app):
    child_id = "order:42:charge-" + uuid.uuid4().hex[:8]

    @workflow
    async def child_colon_echo(ctx: WorkflowContext, value: str) -> str:
        return "colon:" + value

    @workflow
    async def child_colon_parent(ctx: WorkflowContext, value: str) -> str:
        return await execute_child(ctx, child_colon_echo, {"value": value}, instance_id=child_id)

    parent_id = await child_colon_parent.start(value="ok")
    parent = await wait_status(app, parent_id, "completed")
    assert output(parent) == "colon:ok"


@pytest.mark.parametrize("detached", [False, True], ids=["linked", "detached"])
async def test_parent_cancelled_cancels_linked_child_but_not_detached(app, detached):
    marker = uuid.uuid4().hex[:8]
    child_id = (
        "detached-child-survives-parent-" if detached else "linked-child-cancelled-with-parent-"
    ) + marker
    release = ("detached-cancel-release-" if detached else "linked-cancel-release-") + marker
    child = blocking_child_workflow(release)

    @workflow
    async def cancel_sender(ctx: WorkflowContext) -> bool:
        await publish(ctx, release, "go")
        return True

    sender_name = "detached_cancel_sender" if detached else "linked_cancel_sender"
    rename_workflow(cancel_sender, sender_name + "_" + marker)

    @workflow
    async def cancel_parent(ctx: WorkflowContext) -> str:
        return await execute_child(
            ctx, child, {"value": "x"}, instance_id=child_id, detached=detached
        )

    parent_id = await cancel_parent.start()
    await wait_status(app, parent_id, "waiting_for_message")
    await wait_status(app, child_id, "waiting_for_message")
    assert await app.replay_engine.cancel_workflow(parent_id, "test cancel")
    if not detached:
        await wait_status(app, child_id, "cancelled", timeout=3.0)
    else:
        await wait_not_status(app, child_id, "cancelled")
        await cancel_sender.start()
        await wait_status(app, child_id, "completed")


async def test_linked_child_cancel_retries_while_its_lock_is_held(app):
    child_id = "linked-child-locked-when-parent-ends-" + uuid.uuid4().hex[:8]
    release = "linked-locked-release-" + uuid.uuid4().hex[:8]
    child = blocking_child_workflow(release)

    @workflow
    async def linked_locked_parent(ctx: WorkflowContext) -> str:
        return await execute_child(ctx, child, {"value": "x"}, instance_id=child_id)

    parent_id = await linked_locked_parent.start()
    await wait_status(app, parent_id, "waiting_for_message")
    await wait_status(app, child_id, "waiting_for_message")

    holder = new_lock_identity("another-worker")
    assert await app.storage.try_acquire_lock(child_id, holder)
    assert await app.replay_engine.cancel_workflow(parent_id, "test cancel")
    await asyncio.sleep(0.2)
    instance = await app.storage.get_instance(child_id)
    assert instance is not None
    assert instance["status"] == "waiting_for_message"

    await app.storage.release_lock(child_id, holder)
    await wait_status(app, child_id, "cancelled", timeout=3.0)


@pytest.mark.parametrize("end_kind", ["completes", "fails"])
async def test_parent_end_cancels_linked_child(app, end_kind):
    marker = uuid.uuid4().hex[:8]
    child_id = f"linked-end-child-{end_kind}-" + marker
    release = f"parent-end-release-{end_kind}-" + marker
    child = blocking_child_workflow("end-release-" + end_kind + "-" + marker)

    @workflow
    async def parent_end_sender(ctx: WorkflowContext) -> bool:
        await publish(ctx, release, "go")
        return True

    @workflow
    async def parent_end(ctx: WorkflowContext) -> str:
        await start_child(ctx, child, {"value": "x"}, instance_id=child_id)
        await subscribe(ctx, release, mode="broadcast")
        await receive(ctx, release)
        if end_kind == "fails":
            raise RuntimeError("parent fails")
        return "parent-done"

    parent_id = await parent_end.start()
    await wait_status(app, child_id, "waiting_for_message")
    await wait_status(app, parent_id, "waiting_for_message")
    await parent_end_sender.start()
    await wait_status(app, child_id, "cancelled", timeout=5.0)


async def test_parent_end_detached_survives_completion(app):
    marker = uuid.uuid4().hex[:8]
    child_id = "detached-end-child-" + marker
    release = "detached-parent-release-" + marker
    child = blocking_child_workflow("detached-end-release-" + marker)

    @workflow
    async def detached_end_sender(ctx: WorkflowContext) -> bool:
        await publish(ctx, release, "go")
        return True

    @workflow
    async def detached_end_parent(ctx: WorkflowContext) -> str:
        await start_child(ctx, child, {"value": "x"}, instance_id=child_id, detached=True)
        await subscribe(ctx, release, mode="broadcast")
        await receive(ctx, release)
        return "done"

    parent_id = await detached_end_parent.start()
    await wait_status(app, child_id, "waiting_for_message")
    await wait_status(app, parent_id, "waiting_for_message")
    await detached_end_sender.start()
    await wait_status(app, parent_id, "completed")
    await wait_not_status(app, child_id, "cancelled")
    assert await app.replay_engine.cancel_workflow(child_id, "test cleanup")


async def test_linked_child_backstop_sweep(app):
    now_id = uuid.uuid4().hex[:8]
    parent_id = "backstop-parent-" + now_id
    child_id = "backstop-child-" + now_id
    await app.storage.upsert_workflow_definition("backstop_wf", "", "")
    for instance_id in (parent_id, child_id):
        await app.storage.create_instance(instance_id, "backstop_wf", "", "children-test", None)
    await app.storage.monitor_actor(parent_id, child_id, f"edda.link.{child_id}:{parent_id}")
    await app.storage.update_instance_status(parent_id, "completed")

    sweeper = asyncio.create_task(
        auto_resume_stale_workflows_periodically(app.storage, app.replay_engine, interval=0)
    )
    try:
        await wait_status(app, child_id, "cancelled", timeout=3.0)
    finally:
        sweeper.cancel()
        await asyncio.gather(sweeper, return_exceptions=True)


async def test_recur_keeps_linked_child_running(app):
    child_id = "recur-linked-child-" + uuid.uuid4().hex[:8]
    release = "recur-child-release-" + uuid.uuid4().hex[:8]
    child = blocking_child_workflow(release)

    @workflow
    async def recur_linked_parent(ctx: WorkflowContext, n: int = 0) -> str:
        if n == 0:
            await start_child(ctx, child, {"value": "x"}, instance_id=child_id)
            await ctx.recur(n=1)
        await subscribe(ctx, "recur-parent-never", mode="broadcast")
        await receive(ctx, "recur-parent-never")
        return "unreachable"

    parent_id = await recur_linked_parent.start(n=0)
    await wait_status(app, parent_id, "waiting_for_message")
    await wait_not_status(app, child_id, "cancelled")
    assert await app.replay_engine.cancel_workflow(parent_id, "test cleanup")
    if not await app.replay_engine.cancel_workflow(child_id, "test cleanup"):
        await wait_status(app, child_id, "cancelled")


async def test_monitor_down_arrives_promptly(app):
    target_id = "monitor-prompt-target-id-" + uuid.uuid4().hex[:8]

    @workflow
    async def monitor_prompt_target(ctx: WorkflowContext) -> str:
        return "done"

    @workflow
    async def monitor_prompt_watcher(ctx: WorkflowContext, target: str) -> str:
        await subscribe(ctx, "monitor-prompt-down", mode="direct")
        await monitor(ctx, target, "monitor-prompt-down")
        msg = await receive(ctx, "monitor-prompt-down")
        return str(msg.data["status"])

    @workflow
    async def monitor_prompt_launcher(ctx: WorkflowContext) -> None:
        await start_child(ctx, monitor_prompt_target, instance_id=target_id, detached=True)

    watcher_id = await monitor_prompt_watcher.start(target=target_id)
    await wait_status(app, watcher_id, "waiting_for_message")
    await monitor_prompt_launcher.start()
    watcher = await wait_status(app, watcher_id, "completed")
    assert output(watcher) == "completed"


async def test_sandboxed_parent_child_is_sandboxed(app):
    child_id = "sandboxed-child-instance-" + uuid.uuid4().hex[:8]

    @workflow
    async def sandboxed_child_echo(ctx: WorkflowContext, value: str) -> str:
        return value

    @workflow
    async def sandboxed_child_parent(ctx: WorkflowContext, value: str) -> str:
        return await execute_child(
            ctx, sandboxed_child_echo, {"value": value}, instance_id=child_id
        )

    parent_id = await sandboxed_child_parent.start(value="ok", sandboxed=True)
    await wait_status(app, parent_id, "completed")
    child = await app.storage.get_instance(child_id)
    assert child is not None
    assert child["sandboxed"] is True
