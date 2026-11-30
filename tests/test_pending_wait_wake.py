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
