"""A workflow that a message makes runnable is resumed at once, not at the
resumption loop's next poll, which backs off to half a minute on an idle
worker (NOTIFY wakes it on PostgreSQL only)."""

import asyncio
from typing import Any

import pytest

from edda import EddaApp, workflow
from edda.channels import _wake_waiting_subscribers, publish, receive, subscribe
from edda.context import WorkflowContext
from edda.replay import ReplayEngine


@pytest.mark.asyncio
async def test_wait_that_finds_a_pending_message_wakes_the_resumption_loop(
    sqlite_storage, monkeypatch
):
    """The registration re-checks for pending messages in its transaction and
    registers no wait when one arrived after the receive's own check. The
    instance then stays running with its lock released; without a wake it
    waited for the resumption loop's next poll, which backs off to a minute."""
    wakes: list[int] = []
    engine = ReplayEngine(
        storage=sqlite_storage,
        service_name="pending-wake",
        worker_id="pending-wake-worker",
        wake_resumption=lambda: wakes.append(1),
    )
    original = sqlite_storage.register_channel_receive_and_release_lock

    async def register_after_a_publish(**kwargs: Any) -> bool:
        # A message lands between the receive's check and the registration.
        await sqlite_storage.publish_to_channel(kwargs["channel"], {"n": 1})
        return await original(**kwargs)

    monkeypatch.setattr(
        sqlite_storage, "register_channel_receive_and_release_lock", register_after_a_publish
    )

    async def waiter(ctx: WorkflowContext) -> dict:
        await subscribe(ctx, "pending-wake", mode="broadcast")
        message = await receive(ctx, "pending-wake")
        return {"n": message.data["n"]}

    instance_id = await engine.start_workflow("pending_wake_waiter", waiter, {})

    instance = await sqlite_storage.get_instance(instance_id)
    assert instance is not None
    assert instance["status"] == "running"
    assert instance["locked_by"] is None
    assert wakes == [1]


@pytest.mark.asyncio
async def test_message_both_checks_miss_is_delivered_once_the_wait_commits(
    sqlite_storage, monkeypatch
):
    """The registration's check can run before a publish commits, and the
    publisher's delivery, which needs the instance's lock, can run while the
    run still holds it. Neither then delivers the message; before, it waited
    for the leader's requeue sweep (a minute). A child that ends right after
    it starts raced its parent's wait this way."""
    wakes: list[int] = []
    engine = ReplayEngine(
        storage=sqlite_storage,
        service_name="pending-wake",
        worker_id="pending-wake-worker",
        wake_resumption=lambda: wakes.append(1),
    )
    original = sqlite_storage.register_channel_receive_and_release_lock
    has_pending = sqlite_storage._has_pending_channel_message
    check_runs_first = False

    async def check(*args: Any, **kwargs: Any) -> bool:
        if check_runs_first:
            return False  # the check ran before the publish committed
        return await has_pending(*args, **kwargs)

    async def register_while_a_publish_commits(**kwargs: Any) -> bool:
        nonlocal check_runs_first
        message_id = await sqlite_storage.publish_to_channel(kwargs["channel"], {"n": 1})
        delivered = await sqlite_storage.deliver_channel_message(
            instance_id=kwargs["instance_id"],
            channel=kwargs["channel"],
            message_id=message_id,
            data={"n": 1},
            metadata={},
            worker_id="publisher-worker",
        )
        assert delivered is None  # the run still holds the lock
        check_runs_first = True
        try:
            return await original(**kwargs)
        finally:
            check_runs_first = False

    monkeypatch.setattr(sqlite_storage, "_has_pending_channel_message", check)
    monkeypatch.setattr(
        sqlite_storage,
        "register_channel_receive_and_release_lock",
        register_while_a_publish_commits,
    )

    async def waiter(ctx: WorkflowContext) -> dict:
        await subscribe(ctx, "missed-by-both", mode="broadcast")
        message = await receive(ctx, "missed-by-both")
        return {"n": message.data["n"]}

    instance_id = await engine.start_workflow("missed_by_both_waiter", waiter, {})

    # Delivered once the wait committed: running again with its lock
    # released, and the resumption loop woken to replay into the message.
    instance = await sqlite_storage.get_instance(instance_id)
    assert instance is not None
    assert instance["status"] == "running"
    assert instance["locked_by"] is None
    assert wakes == [1]


@pytest.mark.asyncio
async def test_delivery_to_a_waiting_instance_calls_the_wake(sqlite_storage):
    engine = ReplayEngine(
        storage=sqlite_storage,
        service_name="pending-wake",
        worker_id="pending-wake-worker",
    )

    async def waiter(ctx: WorkflowContext) -> dict:
        await subscribe(ctx, "delivery-wake", mode="broadcast")
        message = await receive(ctx, "delivery-wake")
        return {"n": message.data["n"]}

    instance_id = await engine.start_workflow("delivery_wake_waiter", waiter, {})
    instance = await sqlite_storage.get_instance(instance_id)
    assert instance is not None
    assert instance["status"] == "waiting_for_message"

    wakes: list[str] = []
    message_id = await sqlite_storage.publish_to_channel("delivery-wake", {"n": 1})
    await _wake_waiting_subscribers(
        sqlite_storage,
        "delivery-wake",
        message_id,
        {"n": 1},
        {},
        worker_id="publisher-worker",
        wake=lambda: wakes.append("delivered"),
    )
    instance = await sqlite_storage.get_instance(instance_id)
    assert instance is not None
    assert instance["status"] == "running"
    assert wakes == ["delivered"]

    # Nobody waits any more: nothing is delivered, and nothing is woken.
    message_id = await sqlite_storage.publish_to_channel("delivery-wake", {"n": 2})
    await _wake_waiting_subscribers(
        sqlite_storage,
        "delivery-wake",
        message_id,
        {"n": 2},
        {},
        worker_id="publisher-worker",
        wake=lambda: wakes.append("again"),
    )
    assert wakes == ["delivered"]


@pytest.fixture
async def slow_polling_app(tmp_path):
    """An app whose resumption loop polls every 30 seconds: only a wake
    resumes a workflow within a test's time."""
    app = EddaApp(service_name="wake-test", db_url=f"sqlite:///{tmp_path / 'wake.db'}")
    await app.initialize()
    for task in list(app._background_tasks):
        if task.get_coro().__name__ == "_resume_running_workflows_periodically":
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            app._background_tasks.remove(task)
    app._background_tasks.append(
        asyncio.create_task(app._resume_running_workflows_periodically(interval=30))
    )
    yield app
    await app.shutdown()


async def _wait_status(app: EddaApp, instance_id: str, status: str, timeout: float) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        instance = await app.storage.get_instance(instance_id)
        if instance is not None and instance["status"] == status:
            return
        await asyncio.sleep(0.02)
    raise AssertionError(f"{instance_id} did not reach {status}")


@pytest.mark.parametrize("sender", ["outside", "workflow"])
async def test_message_resumes_a_waiting_workflow_without_a_poll(slow_polling_app, sender):
    """Before, the delivery returned the workflow to running and left it for
    the next poll: a request to an idle worker took about half a minute."""
    app = slow_polling_app

    @workflow
    async def poll_free_waiter(ctx: WorkflowContext) -> int:
        await subscribe(ctx, "poll-free", mode="direct")
        message = await receive(ctx, "poll-free")
        return int(message.data["n"])

    @workflow
    async def poll_free_sender(ctx: WorkflowContext, target: str) -> None:
        await publish(ctx, "poll-free", {"n": 7}, target_instance_id=target)

    instance_id = await poll_free_waiter.start()
    await _wait_status(app, instance_id, "waiting_for_message", timeout=5)
    if sender == "outside":
        await app.send_to_workflow(instance_id, "poll-free", {"n": 7})
    else:
        await poll_free_sender.start(target=instance_id)
    await _wait_status(app, instance_id, "completed", timeout=5)
