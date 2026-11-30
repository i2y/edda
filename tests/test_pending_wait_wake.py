"""A wait that finds its message already pending wakes the resumption loop."""

from typing import Any

import pytest

from edda.channels import receive, subscribe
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
